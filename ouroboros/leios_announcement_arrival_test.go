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
	"errors"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func (f *fakeLeiosVoteHandler) arrivalsSnapshot() []handledArrival {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]handledArrival(nil), f.arrivals...)
}

// TestLeiosNotifyAnnouncementReportsVerifiedArrival covers
// blinklabs-io/dingo#6462: an accepted LeiosNotify announcement reports when
// its ranking-block header reached this node, so the vote manager can time
// L_hdr from it rather than from the later chainsync admission. A header that
// failed or deferred verification, or carries a stale op-cert counter, must
// not report: the arrival time moves the vote gate.
func TestLeiosNotifyAnnouncementReportsVerifiedArrival(t *testing.T) {
	t.Parallel()
	raw := testDijkstraAnnouncementHeaderRaw(t)
	header, err := decodeLeiosAnnouncementHeader(raw)
	require.NoError(t, err)
	wantEb, _, ok := header.LeiosAnnouncement()
	require.True(t, ok)
	wantRb := lcommon.NewBlake2b256(header.Hash().Bytes())

	newAcceptor := func(
		t *testing.T,
		announcementLedger *fakeLeiosAnnouncementLedger,
	) (*Ouroboros, *fakeLeiosVoteHandler) {
		t.Helper()
		o := newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: announcementLedger,
		})
		votes := &fakeLeiosVoteHandler{}
		require.NoError(t, o.SetLeiosVotes(votes))
		return o, votes
	}
	freshLedger := func() *fakeLeiosAnnouncementLedger {
		return &fakeLeiosAnnouncementLedger{
			currentSlot: 10,
			slotTime:    time.Now().Add(-time.Minute),
			staleness:   ledger.LeiosAnnouncementFreshOCIN,
		}
	}

	t.Run("reports the receipt time of a verified header", func(t *testing.T) {
		t.Parallel()
		announcementLedger := freshLedger()
		o, votes := newAcceptor(t, announcementLedger)
		before := time.Now()
		require.NoError(t, o.acceptLeiosAnnouncement(raw, "peer-a"))
		after := time.Now()
		// A second peer's copy of the same header is already known. It is
		// reported too; the vote manager keeps the earliest arrival.
		require.NoError(t, o.acceptLeiosAnnouncement(raw, "peer-b"))

		arrivals := votes.arrivalsSnapshot()
		require.Len(t, arrivals, 2)
		require.False(t, arrivals[1].arrivedAt.Before(arrivals[0].arrivedAt))
		require.Equal(t, header.SlotNumber(), arrivals[0].slot)
		require.Equal(t, wantRb, arrivals[0].rbHash)
		require.Equal(t, wantEb, arrivals[0].ebHash)
		require.False(t, arrivals[0].arrivedAt.Before(before))
		require.False(t, arrivals[0].arrivedAt.After(after))
		require.Equal(t, 1, announcementLedger.validated)
	})

	t.Run("does not report a header that failed verification", func(t *testing.T) {
		t.Parallel()
		announcementLedger := freshLedger()
		announcementLedger.err = errors.New("invalid VRF proof")
		o, votes := newAcceptor(t, announcementLedger)
		require.Error(t, o.acceptLeiosAnnouncement(raw, "peer-a"))
		require.Empty(t, votes.arrivalsSnapshot())
	})

	t.Run("does not report a header whose verification was deferred", func(t *testing.T) {
		t.Parallel()
		probe := newTestOuroborosWithLeiosDB(t)
		deferredErr := testLedgerState(t, probe).ValidateChainSelectionHeaderCrypto(header)
		require.True(t, ledger.IsHeaderVerificationDeferred(deferredErr))
		announcementLedger := freshLedger()
		announcementLedger.err = deferredErr
		o, votes := newAcceptor(t, announcementLedger)
		require.Error(t, o.acceptLeiosAnnouncement(raw, "peer-a"))
		require.Empty(t, votes.arrivalsSnapshot())
	})

	t.Run("does not report a stale op-cert counter", func(t *testing.T) {
		t.Parallel()
		announcementLedger := freshLedger()
		announcementLedger.staleness = ledger.LeiosAnnouncementStaleOCIN
		o, votes := newAcceptor(t, announcementLedger)
		require.NoError(t, o.acceptLeiosAnnouncement(raw, "peer-a"))
		require.Empty(t, votes.arrivalsSnapshot())
	})
}

// earliestArrival returns the earliest arrival reported for any header.
func earliestArrival(t *testing.T, votes *fakeLeiosVoteHandler) time.Time {
	t.Helper()
	arrivals := votes.arrivalsSnapshot()
	require.NotEmpty(t, arrivals)
	earliest := arrivals[0].arrivedAt
	for _, arrival := range arrivals[1:] {
		if arrival.arrivedAt.Before(earliest) {
			earliest = arrival.arrivedAt
		}
	}
	return earliest
}

// TestLeiosAnnouncementDuplicateKeepsEarliestReception covers two copies of
// one header from different peers where the copy received first reaches the
// validation reservation second. Its reception time must still reach the
// vote manager, whether the other copy is already recorded or still being
// validated, and only once the header has verified.
func TestLeiosAnnouncementDuplicateKeepsEarliestReception(t *testing.T) {
	t.Parallel()
	raw := testDijkstraAnnouncementHeaderRaw(t)
	earlier := time.Now().Add(-2 * time.Second)
	later := earlier.Add(time.Second)
	freshLedger := func() *fakeLeiosAnnouncementLedger {
		return &fakeLeiosAnnouncementLedger{
			currentSlot: 10,
			// Parallel scheduling must not move onset past the saved receptions.
			slotTime:  earlier.Add(-time.Minute),
			staleness: ledger.LeiosAnnouncementFreshOCIN,
		}
	}
	newAcceptor := func(
		t *testing.T,
		announcementLedger LeiosAnnouncementLedger,
	) (*Ouroboros, *fakeLeiosVoteHandler) {
		t.Helper()
		o := newOuroboros(OuroborosConfig{
			EnableLeios:             true,
			LeiosAnnouncementLedger: announcementLedger,
		})
		votes := &fakeLeiosVoteHandler{}
		require.NoError(t, o.SetLeiosVotes(votes))
		return o, votes
	}

	t.Run("after the other copy is recorded", func(t *testing.T) {
		t.Parallel()
		o, votes := newAcceptor(t, freshLedger())
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-b", true, nil, later))
		require.True(t, earliestArrival(t, votes).Equal(later))
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, earlier))
		require.True(t, earliestArrival(t, votes).Equal(earlier))
		// A later copy is reported as well: only the vote manager knows
		// whether it discarded the header since the earlier report, after
		// which a later reception is a new arrival.
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-c", true, nil, later))
		arrivals := votes.arrivalsSnapshot()
		require.True(t, arrivals[len(arrivals)-1].arrivedAt.Equal(later))
		require.True(t, earliestArrival(t, votes).Equal(earlier))
	})

	t.Run("while the other copy is recorded but unreported", func(t *testing.T) {
		t.Parallel()
		o, votes := newAcceptor(t, freshLedger())
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-b", true, nil, earlier))
		header, err := decodeLeiosAnnouncementHeader(raw)
		require.NoError(t, err)
		// Hold the reservation as the copy that verified does between
		// recording the header and reporting its arrival.
		o.leiosAnnouncementsMu.Lock()
		o.leiosAnnouncementInFlight[string(header.Hash().Bytes())] =
			&leiosAnnouncementValidation{}
		o.leiosAnnouncementsMu.Unlock()
		// A recorded copy reports its own reception at once: it may be a new
		// arrival after the vote manager discarded the header, which the
		// holder's older minimum could not stand in for.
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-c", true, nil, later))
		arrivals := votes.arrivalsSnapshot()
		require.True(t, arrivals[len(arrivals)-1].arrivedAt.Equal(later))
	})

	t.Run("while the other copy validates", func(t *testing.T) {
		t.Parallel()
		hooked := &hookedLeiosAnnouncementLedger{
			fakeLeiosAnnouncementLedger: freshLedger(),
		}
		o, votes := newAcceptor(t, hooked)
		hooked.onValidate = func() {
			err := o.acceptLeiosAnnouncementAt(raw, "peer-a", true, nil, earlier)
			require.ErrorIs(t, err, errLeiosAnnouncementInFlight)
			require.Empty(t, votes.arrivalsSnapshot(),
				"an unverified copy must not report")
		}
		require.NoError(t, o.acceptLeiosAnnouncementAt(raw, "peer-b", true, nil, later))
		require.True(t, earliestArrival(t, votes).Equal(earlier))
	})

	t.Run("while the other copy is deferred", func(t *testing.T) {
		t.Parallel()
		o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
		votes := &fakeLeiosVoteHandler{}
		require.NoError(t, o.SetLeiosVotes(votes))
		deferredRaw := headerFor(1)
		o.leiosAnnouncementLedger = &hookedLeiosAnnouncementLedger{
			fakeLeiosAnnouncementLedger: announcementLedger,
			onValidate: func() {
				err := o.acceptLeiosAnnouncementAt(
					deferredRaw, "peer-a", true, nil, earlier,
				)
				require.ErrorIs(t, err, errLeiosAnnouncementInFlight)
			},
		}
		require.Error(t, o.acceptLeiosAnnouncementAt(
			deferredRaw, "peer-b", true, nil, later,
		))
		require.Empty(t, votes.arrivalsSnapshot())
		announcementLedger.err = nil
		o.retryDeferredLeiosAnnouncements()
		require.True(t, earliestArrival(t, votes).Equal(earlier))
	})

	t.Run("while a retry of the other copy defers again", func(t *testing.T) {
		t.Parallel()
		o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
		votes := &fakeLeiosVoteHandler{}
		require.NoError(t, o.SetLeiosVotes(votes))
		deferredRaw := headerFor(1)
		require.Error(t, o.acceptLeiosAnnouncementAt(
			deferredRaw, "peer-b", true, nil, later,
		))
		o.leiosAnnouncementLedger = &hookedLeiosAnnouncementLedger{
			fakeLeiosAnnouncementLedger: announcementLedger,
			onValidate: func() {
				err := o.acceptLeiosAnnouncementAt(
					deferredRaw, "peer-a", true, nil, earlier,
				)
				require.ErrorIs(t, err, errLeiosAnnouncementInFlight)
			},
		}
		o.retryDeferredLeiosAnnouncements()
		require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, "peer-b"))
		require.Empty(t, votes.arrivalsSnapshot())
		announcementLedger.err = nil
		o.retryDeferredLeiosAnnouncements()
		require.True(t, earliestArrival(t, votes).Equal(earlier))
	})

	t.Run("while another copy from a deferred peer validates", func(t *testing.T) {
		t.Parallel()
		o, announcementLedger, headerFor := newDeferringLeiosOuroboros(t)
		votes := &fakeLeiosVoteHandler{}
		require.NoError(t, o.SetLeiosVotes(votes))
		deferredRaw := headerFor(1)
		require.Error(t, o.acceptLeiosAnnouncementAt(
			deferredRaw, "peer-b", true, nil, later,
		))
		o.leiosAnnouncementLedger = &hookedLeiosAnnouncementLedger{
			fakeLeiosAnnouncementLedger: announcementLedger,
			onValidate: func() {
				err := o.acceptLeiosAnnouncementAt(
					deferredRaw, "peer-a", true, nil, earlier,
				)
				require.ErrorIs(t, err, errLeiosAnnouncementInFlight)
			},
		}
		require.Error(t, o.acceptLeiosAnnouncementAt(
			deferredRaw, "peer-b", true, nil, later.Add(time.Second),
		))
		require.Equal(t, 1, deferredLeiosAnnouncementsFrom(o, "peer-b"))
		require.Empty(t, votes.arrivalsSnapshot())
		announcementLedger.err = nil
		o.retryDeferredLeiosAnnouncements()
		require.True(t, earliestArrival(t, votes).Equal(earlier))
	})
}
