// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package leios

import (
	"testing"
	"testing/synctest"
	"time"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// A peer disconnects on a vote it receives too long after its window, so a vote
// is relayed only until shortly before that, whenever and however the window
// was resolved. A vote too late to relay is still tallied,
// and is not held against the peer that sent it.
func TestVoteManagerBoundsPeerVoteRelayByVoteWindow(t *testing.T) {
	t.Parallel()
	const windowEnd = voteWindowOpens + voteWindowLength
	for arrival, tc := range map[string]struct {
		// at is the arrival's offset from the slot's onset.
		at      time.Duration
		relayed bool
	}{
		"window just closed":       {windowEnd, true},
		"ten seconds before limit": {windowEnd + 50*time.Second, true},
		"last relayable instant": {
			windowEnd + 55*time.Second - time.Nanosecond, true,
		},
		"inside the margin": {windowEnd + 55*time.Second, false},
		"past the limit": {
			windowEnd + time.Minute + time.Nanosecond, false,
		},
		"slot too old to resolve": {voteStoreTTL, false},
	} {
		for resolved, deliver := range map[string]func(
			*testing.T, *peerVoteHarness, lcommon.LeiosPrototypeVote,
		){
			"armed while open": func(
				t *testing.T, h *peerVoteHarness, vote lcommon.LeiosPrototypeVote,
			) {
				h.observe()
				h.at(tc.at - voteWindowOpens)
				require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
			},
			"armed on arrival": func(
				t *testing.T, h *peerVoteHarness, vote lcommon.LeiosPrototypeVote,
			) {
				h.at(tc.at - voteWindowOpens)
				h.observe()
				require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
			},
			"queued inside the window": func(
				t *testing.T, h *peerVoteHarness, vote lcommon.LeiosPrototypeVote,
			) {
				h.at(0)
				require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
				h.at(tc.at - voteWindowOpens)
				h.observe()
			},
			"resolved by the vote": func(
				t *testing.T, h *peerVoteHarness, vote lcommon.LeiosPrototypeVote,
			) {
				h.at(tc.at - voteWindowOpens)
				timing := &failingVoteTiming{
					fakeVoteTiming: onTimeVoteTiming, failures: 1,
				}
				h.mgr.votingParamsProvider = timing
				h.observe()
				require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
			},
		} {
			if arrival == "slot too old to resolve" &&
				(resolved == "armed while open" ||
					resolved == "queued inside the window") {
				// The announcement or the vote itself has expired by then.
				continue
			}
			t.Run(arrival+"/"+resolved, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					h := newPeerVoteHarness(t)
					vote := h.fixture.makePrototypeVote(
						t, peerVoteVoterId, voteWindowRbHash,
					)
					deliver(t, h, vote)

					var want []VoteReceivedEvent
					if tc.relayed {
						want = []VoteReceivedEvent{{
							Vote: vote, OriginConnKey: "conn-a",
							RelayUntil: h.relayUntil(),
						}}
					}
					require.Equal(t, want, h.relayed())
					require.Len(t, h.mgr.VotesByIds([]lcommon.LeiosVoteId{{
						SlotNo: headerArmingRbSlot, VoterId: peerVoteVoterId,
					}}), 1, "tallied")
					h.mgr.mu.Lock()
					defer h.mgr.mu.Unlock()
					count, _ := h.mgr.voteInvalidBudget.Record(
						"conn-a", time.Now(),
					)
					require.Equal(t, 1, count, "nothing was counted before")
				})
			})
		}
	}
}

// A window resolved once is not lost when the announcement is observed again
// while the parameters cannot be read.
func TestVoteManagerKeepsVoteRelayDeadlineOnReobservation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.observe()
		h.mgr.votingParamsProvider = &failingVoteTiming{
			fakeVoteTiming: onTimeVoteTiming, failures: 1,
		}
		h.deliverPeerVote(t, 0, false)
		relayed := h.relayed()
		require.Len(t, relayed, 1)
		require.Equal(t, h.relayUntil(), relayed[0].RelayUntil)
	})
}

// A window resolved for one vote bounds the relay of the votes after it.
func TestVoteManagerKeepsVoteRelayDeadlineResolvedByVote(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.mgr.votingParamsProvider = &failingVoteTiming{
			fakeVoteTiming: onTimeVoteTiming, failures: 1,
		}
		h.deliverPeerVote(t, 0, false)
		require.NoError(t, h.mgr.HandlePrototypeVote(
			"conn-a", h.fixture.makePrototypeVote(
				t, peerVoteVoterId+1, voteWindowRbHash,
			),
		))
		relayed := h.relayed()
		require.Len(t, relayed, 2)
		for _, vote := range relayed {
			require.Equal(t, h.relayUntil(), vote.RelayUntil)
		}
	})
}

func TestVoteManagerBoundsLocalVoteRelayByVoteWindow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		subId, emittedCh := h.fixture.eventBus.Subscribe(VoteEmittedEventType)
		defer h.fixture.eventBus.Unsubscribe(VoteEmittedEventType, subId)
		h.announce()
		h.at(0)
		require.True(t, h.voted())
		select {
		case evt := <-emittedCh:
			require.Equal(
				t, h.relayUntil(), evt.Data.(VoteEmittedEvent).RelayUntil,
			)
		default:
			require.FailNow(t, "no local vote was emitted")
		}
	})
}

// Without vote timing there is no window to bound the relay by.
func TestVoteManagerRelaysPeerVoteWithoutDeadlineWithoutTiming(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.mgr.votingParamsProvider = nil
		vote := h.deliverPeerVote(t, 0, false)
		require.Equal(t, []VoteReceivedEvent{
			{Vote: vote, OriginConnKey: "conn-a"},
		}, h.relayed())
	})
}
