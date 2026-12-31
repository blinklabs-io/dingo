// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package ouroboros

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// The relay's vote windows close seven seconds after onset. With no diffusion
// period, a peer disconnects on a vote received more than a minute after that.
const testVoteReceiveLimit = 7*time.Second + time.Minute

// A vote accepted late in its window's grace period is relayed only while the
// peer still accepts it, not for the full relay age.
func TestLeiosLateVoteIsNotSentPastWindowDeadline(t *testing.T) {
	t.Parallel()
	const slot = 7
	raw, rbHash := testVoteAnnouncement(t, slot)
	header, err := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
	require.NoError(t, err)
	ebHash, _, ok := header.LeiosAnnouncement()
	require.True(t, ok)
	for name, tc := range map[string]struct {
		// left is how long before the peer's limit the vote arrives, and
		// wait how long the peer then takes to ask for it.
		left, wait time.Duration
		queued     bool
		sent       bool
	}{
		"read at once":            {10 * time.Second, 0, true, true},
		"read before expiry":      {10 * time.Second, 4 * time.Second, true, true},
		"read at expiry":          {10 * time.Second, 5 * time.Second, true, false},
		"read past limit":         {10 * time.Second, 11 * time.Second, true, false},
		"received in the margin":  {5 * time.Second, 0, false, false},
		"received past the limit": {-time.Second, 0, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				onset := time.Now().Add(tc.left - testVoteReceiveLimit)
				mgr, _, o, votes := newVoteRelay(t, slot, rbHash, onset, 1)
				peer := newVotePeer(t, o)
				markLeiosRbAnnounced(o.leiosEBLog, peer.key, rbHash)
				mgr.ObserveAnnouncement(slot, rbHash, ebHash)
				require.NoError(t, mgr.HandlePrototypeVote("origin", votes[0]))
				synctest.Wait()
				want := uint64(0)
				if tc.queued {
					want = 1
				}
				require.Equal(t, want, o.LeiosVoteEnqueueCount())

				time.Sleep(tc.wait)
				// Another vote behind it shows the peer is being served.
				control := *testVoteFor(rbHash, 9)
				o.EnqueueLeiosPrototypeVote(control, time.Time{})
				peer.read(time.Millisecond)
				time.Sleep(time.Second)
				synctest.Wait()
				expected := []lcommon.LeiosPrototypeVote{control}
				if tc.sent {
					expected = slices.Insert(expected, 0, votes[0])
				}
				require.Equal(t, expected, slices.Concat(peer.messages...))
			})
		})
	}
}

// Every vote of a message is checked against its own deadline.
func TestLeiosVoteBatchDropsVotesPastDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		o := &Ouroboros{leiosEBLog: newLeiosForgedEBLog()}
		peer := newVotePeer(t, o)
		_, rbHash := testVoteAnnouncement(t, 7)
		markLeiosRbAnnounced(o.leiosEBLog, peer.key, rbHash)
		start := time.Now()
		for voter, relayFor := range []time.Duration{
			10 * time.Second, 5 * time.Second, 10 * time.Second,
			5 * time.Second, time.Hour,
		} {
			o.EnqueueLeiosPrototypeVoteFromPeer(
				*testVoteFor(
					rbHash, uint64(voter), // #nosec G115 -- small index
				),
				"origin",
				start.Add(relayFor),
			)
		}
		time.Sleep(5 * time.Second)
		peer.read(time.Millisecond)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Len(t, peer.messages, 1)
		require.Equal(t, []uint64{0, 2, 4}, voterIds(peer.messages[0]))
	})
}

// A vote whose event was delivered only after its deadline is not queued.
func TestLeiosVotePastDeadlineIsNotQueued(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
		o := &Ouroboros{leiosEBLog: log}
		vote := *testVoteFor(rbHash, 1)
		o.EnqueueLeiosPrototypeVote(vote, time.Now())
		o.EnqueueLeiosPrototypeVoteFromPeer(vote, "origin", time.Now())
		require.Zero(t, o.LeiosVoteEnqueueCount())
		require.Zero(t, log.voteCount)
	})
}

// The window's deadline only shortens how long a vote is queued.
func TestLeiosVoteDeadlineDoesNotExtendRelayAge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
		o := &Ouroboros{leiosEBLog: log}
		o.EnqueueLeiosPrototypeVote(
			*testVoteFor(rbHash, 1), time.Now().Add(time.Hour),
		)
		time.Sleep(leiosNotifyRelayVoteAge)
		require.Empty(t, drainVotes(t, log, "peer"))
	})
}

// A vote that expires between its reservation and its send is given up, and
// the votes behind it are still sent.
func TestLeiosReservedVotePastDeadlineIsNotSent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		log, rbHash := newAnnouncedVoteLog(t, "peer", 7)
		o := &Ouroboros{leiosEBLog: log}
		o.EnqueueLeiosPrototypeVote(
			*testVoteFor(rbHash, 1), time.Now().Add(5*time.Second),
		)
		o.EnqueueLeiosPrototypeVote(*testVoteFor(rbHash, 2), time.Time{})
		entry, _ := log.next("peer")
		require.NotNil(t, entry)
		require.Equal(t, uint64(1), entry.vote.VoterId)
		time.Sleep(5*time.Second - time.Nanosecond)
		require.True(t, log.ownsReservation("peer", nil))
		time.Sleep(time.Nanosecond)
		require.False(t, log.ownsReservation("peer", nil))

		log.discardReservation("peer", nil)
		require.Empty(t, log.sentVotes["peer"][7])
		require.Equal(
			t, []uint64{2}, voterIds(drainVotes(t, log, "peer")),
		)
	})
}
