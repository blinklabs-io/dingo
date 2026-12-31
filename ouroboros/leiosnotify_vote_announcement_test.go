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
	"bytes"
	"testing"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	"github.com/stretchr/testify/require"
)

// testVoteAnnouncement returns a ranking-block announcement header for slot
// and the ranking-block hash a vote for it carries.
func testVoteAnnouncement(
	t *testing.T,
	slot uint64,
) ([]byte, lcommon.Blake2b256) {
	t.Helper()
	var ebHash lcommon.Blake2b256
	ebHash[0] = byte(slot)
	ebHash[1] = 0xee
	raw := testDijkstraAnnouncementHeaderRawFor(t, slot, ebHash, 1234)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	return raw, header.Hash()
}

func testVoteFor(
	rbHash lcommon.Blake2b256,
	voter uint64,
) *lcommon.LeiosPrototypeVote {
	return &lcommon.LeiosPrototypeVote{
		AnnouncingRbHash: rbHash,
		VoterId:          voter,
		VoteSignature:    make([]byte, lcommon.LeiosBlsSignatureSize),
	}
}

// drainVoteOrder delivers everything queued for connKey and fails the test
// when a vote goes out on the connection before the announcement of its
// ranking block, which the reference node answers with
// ExnLeiosVoteWithoutAnnouncement. It returns the votes and announcements sent.
func drainVoteOrder(
	t *testing.T,
	log *leiosForgedEBLog,
	connKey string,
) (votes []lcommon.LeiosPrototypeVote, announced []lcommon.Blake2b256) {
	t.Helper()
	seen := make(map[lcommon.Blake2b256]struct{})
	for range 10 * leiosEBLogMaxEntries {
		entry, _ := log.next(connKey)
		if entry == nil {
			return votes, announced
		}
		require.NoError(t, entry.deliveryError)
		switch msg := leiosForgedEBOffer(entry).(type) {
		case *oleiosnotify.MsgBlockAnnouncement:
			header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(
				msg.BlockHeaderRaw,
			)
			require.NoError(t, err)
			seen[header.Hash()] = struct{}{}
			announced = append(announced, header.Hash())
		case *oleiosnotify.MsgVotesOffer:
			for _, vote := range msg.PrototypeVotes {
				_, ok := seen[vote.AnnouncingRbHash]
				require.Truef(
					t,
					ok,
					"vote for ranking block %s sent on %s before its announcement",
					vote.AnnouncingRbHash,
					connKey,
				)
				votes = append(votes, vote)
			}
		}
		log.complete(connKey, nil, true)
	}
	require.FailNow(t, "log did not drain")
	return nil, nil
}

// A vote enqueued while its announcement has not yet gone out on a connection
// (for instance a relayed announcement parked until its endorser block is
// cached) must not be sent there. Once the announcement has gone out, votes
// for that ranking block flow.
func TestLeiosVoteNotSentBeforeAnnouncementOnConnection(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("peer", nil, nil)
	raw, rbHash := testVoteAnnouncement(t, 7)

	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 2)})

	votes, announced := drainVoteOrder(t, log, "peer")
	require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
	require.Len(t, votes, 1, "only the vote after the announcement goes out")
	require.Equal(t, uint64(2), votes[0].VoterId)
}

// A connection that opens after an announcement was relayed must still be
// sent that announcement before any later vote for its ranking block, as the
// reference node starts each new peer at the head of its notification log.
func TestLeiosNewConnectionReceivesAnnouncementBeforeVote(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("existing", nil, nil)
	raw, rbHash := testVoteAnnouncement(t, 8)
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	_, announced := drainVoteOrder(t, log, "existing")
	require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)

	log.registerConn("late", nil, nil)
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 3)})

	votes, announced := drainVoteOrder(t, log, "late")
	require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
	require.Len(t, votes, 1)
	require.Equal(t, uint64(3), votes[0].VoterId)

	// A connection seen first through RequestNext, without registerConn,
	// gets the same start.
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 4)})
	votes, announced = drainVoteOrder(t, log, "unregistered")
	require.Equal(t, []lcommon.Blake2b256{rbHash}, announced)
	require.Empty(t, votes, "votes before the connection opened stay unsent")
}

// A new connection gets only retained announcements from before it opened;
// votes and offers from before it opened are not replayed, and an
// announcement past its relay deadline is not retained.
func TestLeiosNewConnectionBackfillsOnlyLiveAnnouncements(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("existing", nil, nil)
	staleRaw, staleHash := testVoteAnnouncement(t, 9)
	liveRaw, liveHash := testVoteAnnouncement(t, 10)
	log.append(leiosForgedEBEntry{
		announcement: staleRaw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	log.append(leiosForgedEBEntry{
		announcement: liveRaw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	log.append(leiosForgedEBEntry{vote: testVoteFor(liveHash, 1)})
	log.append(leiosForgedEBEntry{vote: testVoteFor(staleHash, 1)})
	_, sent := drainVoteOrder(t, log, "existing")
	require.Equal(t, []lcommon.Blake2b256{staleHash, liveHash}, sent)

	// Move the first announcement's deadline into the past directly, so the
	// test does not depend on how long the drain above took.
	log.mu.Lock()
	var expired bool
	for i := range log.items {
		if bytes.Equal(log.items[i].entry.announcement, staleRaw) {
			log.items[i].entry.expiresAt = time.Now().Add(-time.Second)
			expired = true
		}
	}
	log.mu.Unlock()
	require.True(t, expired, "the first announcement is still in the log")

	log.registerConn("late", nil, nil)
	votes, announced := drainVoteOrder(t, log, "late")
	require.Equal(t, []lcommon.Blake2b256{liveHash}, announced)
	require.Empty(t, votes)
}

// The shared transient cap can evict an announcement that a lagging
// connection has not reached while votes for it remain queued. Those votes
// must not then go out on that connection without their announcement.
func TestLeiosTransientEvictionNeverSendsVoteWithoutAnnouncement(
	t *testing.T,
) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("slow", nil, nil)
	raw, rbHash := testVoteAnnouncement(t, 11)
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	log.append(leiosForgedEBEntry{vote: testVoteFor(rbHash, 1)})
	for i := range uint64(leiosEBLogMaxTransientEntries) {
		later, _ := testVoteAnnouncement(t, 12+i)
		log.append(leiosForgedEBEntry{
			announcement: later,
			expiresAt:    time.Now().Add(time.Minute),
		})
	}

	votes, announced := drainVoteOrder(t, log, "slow")
	require.Len(t, announced, leiosEBLogMaxTransientEntries)
	require.NotContains(t, announced, rbHash, "the announcement was evicted")
	require.Empty(t, votes)
}

// markLeiosRbAnnounced records rbHash as announced on connKey, for tests of
// vote delivery that do not exercise the announcement itself. Each ranking
// block gets a slot of its own.
func markLeiosRbAnnounced(
	log *leiosForgedEBLog,
	connKey string,
	rbHash lcommon.Blake2b256,
) {
	log.mu.Lock()
	defer log.mu.Unlock()
	if log.announcedRbs[connKey] == nil {
		log.announcedRbs[connKey] = make(
			map[lcommon.Blake2b256]leiosAnnouncedRb,
		)
	}
	log.announcedRbs[connKey][rbHash] = leiosAnnouncedRb{
		slot:   uint64(len(log.announcedRbs[connKey])),
		expiry: time.Now().Add(time.Hour),
	}
}

// fullCborHeaderLedger reports a chain that names Dijkstra headers by the
// hash of their full CBOR. Every other ProtocolLedger method is unused here.
type fullCborHeaderLedger struct {
	ProtocolLedger
}

func (fullCborHeaderLedger) DijkstraHeaderHashEncoding() lcommon.DijkstraHeaderHashEncoding {
	return lcommon.DijkstraHeaderHashFullCbor
}

// A vote names its ranking block by the chain's header identity, so the gate
// must record announcements under that identity: on a chain that hashes the
// full header CBOR, a vote naming the legacy hash follows the announcement and
// one naming the body-and-signature hash does not.
func TestLeiosVoteGateUsesChainHeaderIdentity(t *testing.T) {
	t.Parallel()
	o := newOuroboros(OuroborosConfig{})
	o.ledgerState = fullCborHeaderLedger{}
	raw, bodyHash := testVoteAnnouncement(t, 12)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	legacyHash := header.LegacyHash()
	require.NotEqual(t, bodyHash, legacyHash)

	o.leiosEBLog.registerConn("peer", nil, nil)
	o.leiosEBLog.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	o.leiosEBLog.append(leiosForgedEBEntry{vote: testVoteFor(bodyHash, 1)})
	o.leiosEBLog.append(leiosForgedEBEntry{vote: testVoteFor(legacyHash, 2)})

	var votes []lcommon.LeiosPrototypeVote
	for {
		entry, _ := o.leiosEBLog.next("peer")
		if entry == nil {
			break
		}
		if entry.vote != nil {
			votes = append(votes, *entry.vote)
		}
		o.leiosEBLog.complete("peer", nil, true)
	}
	require.Len(t, votes, 1)
	require.Equal(t, legacyHash, votes[0].AnnouncingRbHash)
}

// A vote skipped because its announcement was never sent on the connection
// must not let a later vote that the connection itself sent come back to it.
func TestLeiosSkippedVoteDoesNotReturnOriginVote(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("origin", nil, nil)
	_, unannounced := testVoteAnnouncement(t, 12)
	_, rbHash := testVoteAnnouncement(t, 13)
	markLeiosRbAnnounced(log, "origin", rbHash)
	log.append(leiosForgedEBEntry{vote: testVoteFor(unannounced, 1)})
	log.append(leiosForgedEBEntry{
		vote:           testVoteFor(rbHash, 2),
		excludeConnKey: "origin",
	})

	votes, _ := drainVoteOrder(t, log, "origin")
	require.Empty(t, votes)
}

// An announcement whose log entry is evicted while its send is in flight is
// still announced on the connection once the send succeeds, so votes for its
// ranking block are not dropped afterwards.
func TestLeiosEvictedInFlightAnnouncementIsRecordedOnDelivery(t *testing.T) {
	t.Parallel()
	log := newLeiosForgedEBLog()
	log.registerConn("slow", nil, nil)
	raw, rbHash := testVoteAnnouncement(t, 14)
	log.append(leiosForgedEBEntry{
		announcement: raw,
		expiresAt:    time.Now().Add(time.Minute),
	})
	entry, _ := log.next("slow")
	require.NotNil(t, entry)
	require.NotEmpty(t, entry.announcement)

	for range leiosEBLogMaxTransientEntries {
		log.append(leiosForgedEBEntry{announcement: []byte("later")})
	}
	require.False(t, log.ownsReservation("slow", nil), "entry was evicted")

	log.complete("slow", nil, true)
	log.mu.Lock()
	_, recorded := log.announcedRbs["slow"][rbHash]
	log.mu.Unlock()
	require.True(t, recorded, "the delivered announcement is recorded")
}
