// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ouroboros

import (
	"fmt"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// newDeferringLeiosOuroboros returns an Ouroboros whose announcement ledger
// defers header verification until the returned ledger's err is cleared, and
// a function producing a distinct announcement header per slot.
func newDeferringLeiosOuroboros(
	t *testing.T,
) (*Ouroboros, *fakeLeiosAnnouncementLedger, func(slot uint64) []byte) {
	t.Helper()
	probe := newTestOuroborosWithLeiosDB(t)
	header, err := decodeLeiosAnnouncementHeader(
		testDijkstraAnnouncementHeaderRaw(t),
	)
	require.NoError(t, err)
	deferredErr := testLedgerState(t, probe).ValidateChainSelectionHeaderCrypto(header)
	require.True(t, ledger.IsHeaderVerificationDeferred(deferredErr))

	announcementLedger := &fakeLeiosAnnouncementLedger{
		currentSlot: 10_000,
		slotTime:    time.Now().Add(-time.Minute),
		staleness:   ledger.LeiosAnnouncementFreshOCIN,
		err:         deferredErr,
	}
	o := newOuroboros(OuroborosConfig{
		EnableLeios:             true,
		LeiosAnnouncementLedger: announcementLedger,
	})
	headerFor := func(slot uint64) []byte {
		return testDijkstraAnnouncementHeaderRawFor(
			t,
			slot,
			lcommon.NewBlake2b256(
				[]byte(fmt.Sprintf("%032d", slot)),
			),
			1234,
		)
	}
	return o, announcementLedger, headerFor
}

func deferredLeiosAnnouncementsFrom(o *Ouroboros, source string) int {
	o.leiosDeferredMu.Lock()
	defer o.leiosDeferredMu.Unlock()
	count := 0
	for _, announcement := range o.leiosDeferredAnnouncements {
		if announcement.source == source {
			count++
		}
	}
	return count
}

// TestDeferredLeiosAnnouncementsOneSourceCannotFillTheCap shows that the
// shared deferral cap is not monopolized by one connection: a peer offering
// more deferred headers than the cap leaves room for another peer's.
func TestDeferredLeiosAnnouncementsOneSourceCannotFillTheCap(t *testing.T) {
	t.Parallel()

	o, _, headerFor := newDeferringLeiosOuroboros(t)
	for slot := uint64(1); slot <= leiosMaxDeferredAnnouncements+10; slot++ {
		require.Error(t, o.acceptLeiosAnnouncement(headerFor(slot), "peer-a"))
	}
	require.Equal(
		t,
		leiosMaxDeferredAnnouncementsPerSource,
		deferredLeiosAnnouncementsFrom(o, "peer-a"),
		"one source must not hold every deferral slot",
	)

	require.Error(t, o.acceptLeiosAnnouncement(headerFor(5_000), "peer-b"))
	require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, "peer-b"))
}

// TestDeferredLeiosAnnouncementsStayBoundedAndDrain shows that the retained
// set never exceeds the cap however many sources defer, that dropped
// announcements are not retained later, and that a successful retry empties
// the set and frees the capacity for new deferrals.
func TestDeferredLeiosAnnouncementsStayBoundedAndDrain(t *testing.T) {
	t.Parallel()

	o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
	const sources = leiosMaxDeferredAnnouncements + 20
	for slot := uint64(1); slot <= sources; slot++ {
		require.Error(
			t,
			o.acceptLeiosAnnouncement(
				headerFor(slot),
				fmt.Sprintf("peer-%d", slot),
			),
		)
	}
	o.leiosDeferredMu.Lock()
	retained := len(o.leiosDeferredAnnouncements)
	o.leiosDeferredMu.Unlock()
	require.Equal(t, leiosMaxDeferredAnnouncements, retained)

	// A retry that still defers keeps every entry and adds none.
	o.retryDeferredLeiosAnnouncements()
	o.leiosDeferredMu.Lock()
	require.Len(t, o.leiosDeferredAnnouncements, leiosMaxDeferredAnnouncements)
	o.leiosDeferredMu.Unlock()

	// Once verification can proceed, a retry accepts every retained
	// announcement and releases its slot.
	deferredErr := announcementLedger.err
	announcementLedger.err = nil
	o.retryDeferredLeiosAnnouncements()
	o.leiosDeferredMu.Lock()
	require.Empty(t, o.leiosDeferredAnnouncements)
	o.leiosDeferredMu.Unlock()
	o.leiosAnnouncementsMu.Lock()
	require.Len(t, o.leiosAnnouncements, leiosMaxDeferredAnnouncements)
	o.leiosAnnouncementsMu.Unlock()

	// The capacity is reusable.
	announcementLedger.err = deferredErr
	require.Error(t, o.acceptLeiosAnnouncement(headerFor(9_000), "peer-late"))
	require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, "peer-late"))
}

// TestHandleConnClosedEventDropsDeferredLeiosAnnouncements shows that a closed
// connection's deferred announcements do not outlive it and keep consuming the
// shared cap, while another connection's are untouched.
func TestHandleConnClosedEventDropsDeferredLeiosAnnouncements(t *testing.T) {
	t.Parallel()

	o, _, headerFor := newDeferringLeiosOuroboros(t)
	closing := testConnIdWithPort(4001)
	surviving := testConnIdWithPort(4002)
	closingKey := leiosConnectionIdString(closing)
	survivingKey := leiosConnectionIdString(surviving)
	require.Error(t, o.acceptLeiosAnnouncement(headerFor(1), closingKey))
	require.Error(t, o.acceptLeiosAnnouncement(headerFor(2), closingKey))
	require.Error(t, o.acceptLeiosAnnouncement(headerFor(3), survivingKey))

	o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{ConnectionId: closing},
	))

	require.Zero(t, deferredLeiosAnnouncementsFrom(o, closingKey))
	require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, survivingKey))
}

func TestDeferredLeiosAnnouncementsConnectionLifetime(t *testing.T) {
	t.Parallel()
	o, _, headerFor := newDeferringLeiosOuroboros(t)
	connID := testConnIdWithPort(4001)
	source := leiosConnectionIdString(connID)
	oldDone := make(chan any)
	newDone := make(chan any)
	require.Error(
		t,
		o.acceptLeiosAnnouncementInternal(headerFor(1), source, true, oldDone),
	)
	close(oldDone)
	o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{ConnectionId: connID},
	))
	require.Zero(t, deferredLeiosAnnouncementsFrom(o, source))
	require.Error(
		t,
		o.acceptLeiosAnnouncementInternal(headerFor(2), source, true, oldDone),
	)
	require.Equal(
		t,
		0,
		deferredLeiosAnnouncementsFrom(o, source),
		"a post-close insertion must be rejected",
	)
	require.Error(
		t,
		o.acceptLeiosAnnouncementInternal(headerFor(1), source, true, newDone),
	)
	o.HandleConnClosedEvent(
		event.NewEvent(
			connmanager.ConnectionClosedEventType,
			connmanager.ConnectionClosedEvent{ConnectionId: connID},
		),
	)
	require.Equal(
		t,
		1,
		deferredLeiosAnnouncementsFrom(o, source),
		"a delayed close must preserve the replacement connection",
	)
	close(newDone)
	o.retryDeferredLeiosAnnouncements()
	require.Zero(t, deferredLeiosAnnouncementsFrom(o, source))
}

// TestDeferredLeiosAnnouncementRetryReportsFirstReception covers a header
// received while the epoch cache was unavailable: its verification is
// deferred and retried later, and the vote manager must be told the time the
// header first arrived, not the retry time, so a header received within L_hdr
// is not declined as late. Nothing is reported before verification succeeds,
// a second arrival while deferred keeps the first time, and a later copy that
// verifies directly does not override an earlier deferred reception.
func TestDeferredLeiosAnnouncementRetryReportsFirstReception(t *testing.T) {
	t.Parallel()

	o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
	votes := &fakeLeiosVoteHandler{}
	require.NoError(t, o.SetLeiosVotes(votes))
	raw := headerFor(1)

	first := time.Now().Add(-time.Minute)
	require.Error(t, o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, first))
	// The same header offered again while deferred keeps the first stamp.
	require.Error(t, o.acceptLeiosAnnouncementAt(
		raw, "peer-a", true, nil, first.Add(30*time.Minute),
	))
	require.Empty(t, votes.arrivalsSnapshot(), "unverified header must not report")

	// A still-deferring retry reports nothing.
	o.retryDeferredLeiosAnnouncements()
	require.Empty(t, votes.arrivalsSnapshot())

	announcementLedger.err = nil
	o.retryDeferredLeiosAnnouncements()
	arrivals := votes.arrivalsSnapshot()
	require.Len(t, arrivals, 1)
	require.True(
		t,
		arrivals[0].arrivedAt.Equal(first),
		"retry reported %s, want first reception %s",
		arrivals[0].arrivedAt, first,
	)
}

// TestLeiosAnnouncementDirectVerificationKeepsEarlierDeferredReception shows
// that a copy of a header that verifies on arrival reports the earlier time at
// which another peer's still-deferred copy reached the node.
func TestLeiosAnnouncementDirectVerificationKeepsEarlierDeferredReception(
	t *testing.T,
) {
	t.Parallel()

	o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
	votes := &fakeLeiosVoteHandler{}
	require.NoError(t, o.SetLeiosVotes(votes))
	raw := headerFor(1)

	first := time.Now().Add(-time.Minute)
	require.Error(t, o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, first))
	announcementLedger.err = nil
	require.NoError(t, o.acceptLeiosAnnouncement(raw, "peer-b"))
	arrivals := votes.arrivalsSnapshot()
	require.Len(t, arrivals, 1)
	require.True(t, arrivals[0].arrivedAt.Equal(first))
}

// hookedLeiosAnnouncementLedger runs a hook while a header is being validated.
type hookedLeiosAnnouncementLedger struct {
	*fakeLeiosAnnouncementLedger
	onValidate func()
}

func (h *hookedLeiosAnnouncementLedger) ValidateLeiosAnnouncementHeader(
	header gledger.BlockHeader,
) (ledger.LeiosAnnouncementOCINStaleness, error) {
	if hook := h.onValidate; hook != nil {
		h.onValidate = nil
		hook()
	}
	return h.fakeLeiosAnnouncementLedger.ValidateLeiosAnnouncementHeader(header)
}

// TestDeferredLeiosAnnouncementRetryKeepsEntryWhileCopyValidates covers a
// retry that runs while another copy of the same header is being validated:
// the deferred entry and its earlier stamp must survive the retry, so the copy
// that verifies reports that stamp, and a copy that does not verify leaves the
// entry to be retried.
func TestDeferredLeiosAnnouncementRetryKeepsEntryWhileCopyValidates(
	t *testing.T,
) {
	t.Parallel()

	for _, verifies := range []bool{true, false} {
		t.Run(fmt.Sprintf("verifies=%t", verifies), func(t *testing.T) {
			t.Parallel()
			o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
			votes := &fakeLeiosVoteHandler{}
			require.NoError(t, o.SetLeiosVotes(votes))
			raw := headerFor(1)
			first := time.Now().Add(-time.Minute)
			require.Error(
				t,
				o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, first),
			)

			if verifies {
				announcementLedger.err = nil
			}
			o.leiosAnnouncementLedger = &hookedLeiosAnnouncementLedger{
				fakeLeiosAnnouncementLedger: announcementLedger,
				onValidate:                  o.retryDeferredLeiosAnnouncements,
			}
			err := o.acceptLeiosAnnouncement(raw, "peer-b")
			require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, "peer-a"))
			if verifies {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.Empty(t, votes.arrivalsSnapshot())
				announcementLedger.err = nil
			}

			o.retryDeferredLeiosAnnouncements()
			require.Zero(t, deferredLeiosAnnouncementsFrom(o, "peer-a"))
			require.True(t, earliestArrival(t, votes).Equal(first))
		})
	}
}

// TestDeferredLeiosAnnouncementRetryReportsWhileArrivalUnreported covers a
// retry in the window in which a verified copy is recorded but its arrival is
// not reported yet. The header verified, so the retried copy reports its own
// reception at once and its deferred entry goes.
func TestDeferredLeiosAnnouncementRetryReportsWhileArrivalUnreported(
	t *testing.T,
) {
	t.Parallel()

	o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
	votes := &fakeLeiosVoteHandler{}
	require.NoError(t, o.SetLeiosVotes(votes))
	raw := headerFor(1)
	first := time.Now().Add(-time.Minute)
	require.Error(t, o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, first))
	announcementLedger.err = nil
	require.NoError(t, o.acceptLeiosAnnouncement(raw, "peer-b"))

	header, err := decodeLeiosAnnouncementHeader(raw)
	require.NoError(t, err)
	key := string(header.Hash().Bytes())
	// Put the header back in the state between its record and its report:
	// still reserved.
	o.leiosAnnouncementsMu.Lock()
	o.leiosAnnouncementInFlight[key] = &leiosAnnouncementValidation{}
	o.leiosAnnouncementsMu.Unlock()
	reported := len(votes.arrivalsSnapshot())
	o.retryDeferredLeiosAnnouncements()
	require.Zero(t, deferredLeiosAnnouncementsFrom(o, "peer-a"))
	arrivals := votes.arrivalsSnapshot()
	require.Len(t, arrivals, reported+1)
	require.True(t, arrivals[reported].arrivedAt.Equal(first))
}
