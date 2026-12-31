// Copyright 2026 Blink Labs Software
// SPDX-License-Identifier: Apache-2.0

package leios

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// peerVoteVoterId is a seat the harness does not vote for itself.
const peerVoteVoterId = headerArmingSeatedVoterId + 1

// peerVoteHarness is a voteWindowHarness that records what the manager relays.
type peerVoteHarness struct {
	*voteWindowHarness
	mgr       *VoteManager
	relayedCh <-chan event.Event
}

func newPeerVoteHarness(t *testing.T) *peerVoteHarness {
	t.Helper()
	h := newVoteWindowHarness(t, onTimeVoteTiming, nil)
	subId, relayedCh := h.fixture.eventBus.Subscribe(VoteReceivedEventType)
	t.Cleanup(func() {
		h.fixture.eventBus.Unsubscribe(VoteReceivedEventType, subId)
	})
	return &peerVoteHarness{
		voteWindowHarness: h, mgr: h.fixture.mgr, relayedCh: relayedCh,
	}
}

// at advances the fake clock to offset from the opening of the vote window
// and lets every timer due by then finish.
func (h *peerVoteHarness) at(offset time.Duration) {
	time.Sleep(time.Until(h.onset.Add(voteWindowOpens + offset)))
	synctest.Wait()
}

// relayUntil is when a vote for the harness's announcement stops being
// relayed: five seconds before the reference node's limit with no diffusion
// period.
func (h *peerVoteHarness) relayUntil() time.Time {
	return h.onset.Add(voteWindowOpens + voteWindowLength + 55*time.Second)
}

func (h *peerVoteHarness) relayed() []VoteReceivedEvent {
	synctest.Wait()
	var ret []VoteReceivedEvent
	for {
		select {
		case evt := <-h.relayedCh:
			ret = append(ret, evt.Data.(VoteReceivedEvent))
		default:
			return ret
		}
	}
}

// requireNothingAccepted checks that no vote reached the store that serves
// leios-votes and leios-fetch, the dedup ledger, a tally, or the relay.
func (h *peerVoteHarness) requireNothingAccepted(t *testing.T) {
	t.Helper()
	require.Empty(t, h.relayed(), "relayed over leios-notify")
	h.mgr.mu.Lock()
	defer h.mgr.mu.Unlock()
	require.Empty(t, h.mgr.votesById, "served over leios-fetch")
	require.Empty(t, h.mgr.voteLog, "served over leios-votes")
	require.Empty(t, h.mgr.voteRecords)
	require.Empty(t, h.mgr.tallies)
}

func (h *peerVoteHarness) heldBatch() *heldVoteBatch {
	h.mgr.mu.Lock()
	defer h.mgr.mu.Unlock()
	return h.mgr.heldVotes[voteWindowRbHash]
}

func (h *peerVoteHarness) rejected(reason string) float64 {
	return promtestutil.ToFloat64(
		h.mgr.metrics.votesRejectedTotal.WithLabelValues(reason),
	)
}

// deliverPeerVote hands the vote to the manager at offset from the window's
// opening, before or after its announcement is known.
func (h *peerVoteHarness) deliverPeerVote(
	t *testing.T,
	offset time.Duration,
	queued bool,
) lcommon.LeiosPrototypeVote {
	t.Helper()
	vote := h.fixture.makePrototypeVote(t, peerVoteVoterId, voteWindowRbHash)
	if !queued {
		h.observe()
	}
	h.at(offset)
	require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
	if queued {
		// The announcement arrives later than the vote. The vote is still
		// judged by when it arrived.
		h.at(offset + time.Millisecond)
		h.observe()
	}
	return vote
}

func forDirectAndQueued(
	t *testing.T,
	test func(t *testing.T, queued bool),
) {
	t.Helper()
	for name, queued := range map[string]bool{
		"announcement known": false, "queued for announcement": true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { test(t, queued) })
		})
	}
}

func TestVoteManagerRejectsPeerVoteBeyondClockSkew(t *testing.T) {
	t.Parallel()
	forDirectAndQueued(t, func(t *testing.T, queued bool) {
		h := newPeerVoteHarness(t)
		h.deliverPeerVote(t, -voteClockSkew-time.Nanosecond, queued)
		require.Equal(t, float64(1), h.rejected("too_early"))
		require.Nil(t, h.heldBatch())

		h.at(time.Second)
		h.requireNothingAccepted(t)
	})
}

func TestVoteManagerHoldsEarlyPeerVoteUntilWindowOpens(t *testing.T) {
	t.Parallel()
	for name, offset := range map[string]time.Duration{
		"at the tolerance":     -voteClockSkew,
		"inside the tolerance": -1500 * time.Millisecond,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			forDirectAndQueued(t, func(t *testing.T, queued bool) {
				h := newPeerVoteHarness(t)
				vote := h.deliverPeerVote(t, offset, queued)
				h.requireNothingAccepted(t)

				h.at(-time.Nanosecond)
				h.requireNothingAccepted(t)

				h.at(0)
				require.Equal(t, []VoteReceivedEvent{
					{
						Vote:          vote,
						OriginConnKey: "conn-a",
						RelayUntil:    h.relayUntil(),
					},
				}, h.relayed())
				require.Len(t, h.mgr.VotesByIds([]lcommon.LeiosVoteId{{
					SlotNo: headerArmingRbSlot, VoterId: peerVoteVoterId,
				}}), 1)
				require.Nil(t, h.heldBatch(), "the released batch is forgotten")

				h.at(voteWindowLength)
				require.Empty(t, h.relayed(), "relayed once")
			})
		})
	}
}

func TestVoteManagerRelaysPeerVoteInsideWindowImmediately(t *testing.T) {
	t.Parallel()
	forDirectAndQueued(t, func(t *testing.T, queued bool) {
		h := newPeerVoteHarness(t)
		h.deliverPeerVote(t, 0, queued)
		require.Len(t, h.relayed(), 1)
		require.Nil(t, h.heldBatch())
	})
}

func TestVoteManagerDisconnectsPeerRepeatingTooEarlyVotes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.observe()
		vote := h.fixture.makePrototypeVote(
			t,
			peerVoteVoterId,
			voteWindowRbHash,
		)
		for range voteInvalidPeerLimit - 1 {
			require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
		}
		require.ErrorIs(
			t, h.mgr.HandlePrototypeVote("conn-a", vote), ErrPeerMisbehavior,
		)
	})
}

// A held vote is dropped with its announcement, or with the manager, even
// when its timer has already fired and is waiting for the lock.
func TestVoteManagerDiscardsHeldVotes(t *testing.T) {
	t.Parallel()
	before := ocommon.NewPoint(headerArmingRbSlot-1, make([]byte, 32))
	for name, discard := range map[string]func(*testing.T, *VoteManager){
		"stop": func(t *testing.T, m *VoteManager) {
			require.NoError(t, m.Stop())
		},
		"header invalidation": func(_ *testing.T, m *VoteManager) {
			m.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
				Point: before, Reason: chain.HeaderInvalidationQueueCleared,
			})
		},
		"rollback": func(_ *testing.T, m *VoteManager) {
			m.handleRollback(chain.ChainRollbackEvent{Point: before})
		},
		"epoch transition": func(_ *testing.T, m *VoteManager) {
			m.handleEpochTransition(event.EpochTransitionEvent{
				NewEpoch: headerArmingRbSlot/testSlotsPerEpoch + 2,
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				h := newPeerVoteHarness(t)
				h.deliverPeerVote(t, -time.Second, false)
				batch := h.heldBatch()
				require.NotNil(t, batch)

				discard(t, h.mgr)
				require.Nil(t, h.heldBatch())
				require.False(t, batch.timer.Stop(), "the timer was stopped")

				h.at(0)
				h.mgr.releaseHeldVotes(voteWindowRbHash, batch)
				h.requireNothingAccepted(t)
			})
		})
	}
}

func TestVoteManagerStopCancelsDequeuedHeldVote(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.deliverPeerVote(t, -time.Second, false)
		batch := h.heldBatch()
		require.NotNil(t, batch)
		require.True(t, batch.timer.Stop())
		// Advance the fake clock to the opening without letting the stopped
		// timer fire, dequeue the vote, then stop before acceptPeerVote commits.
		h.at(0)
		held, ok := h.mgr.nextHeldVote(voteWindowRbHash, batch)
		require.True(t, ok)
		require.NoError(t, h.mgr.Stop())
		require.False(t, h.mgr.acceptPeerVote(held))
		h.requireNothingAccepted(t)
	})
}

// The timer of a discarded batch must not release, early or twice, the votes
// held after the same header was admitted again.
func TestVoteManagerHoldsVoteAgainAfterReadmission(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		vote := h.deliverPeerVote(t, -time.Second, false)
		stale := h.heldBatch()
		require.NotNil(t, stale)
		h.mgr.handleChainHeaderInvalidation(chain.ChainHeaderInvalidationEvent{
			Point:    ocommon.NewPoint(headerArmingRbSlot, make([]byte, 32)),
			RbHashes: []lcommon.Blake2b256{voteWindowRbHash},
			Reason:   chain.HeaderInvalidationQueueCleared,
		})
		h.observe()
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-b", vote))
		held := h.heldBatch()
		require.NotNil(t, held)
		require.NotSame(t, stale, held)

		h.mgr.releaseHeldVotes(voteWindowRbHash, stale)
		h.requireNothingAccepted(t)
		h.at(0)
		require.Equal(t, []VoteReceivedEvent{
			{Vote: vote, OriginConnKey: "conn-b", RelayUntil: h.relayUntil()},
		}, h.relayed())
	})
}

// A vote whose announcement is dropped, or whose manager restarts, while its
// signature is being verified must not leave a held vote behind.
func TestVoteManagerDoesNotHoldVoteOvertakenWhileVerifying(t *testing.T) {
	t.Parallel()
	for name, overtake := range map[string]func(*testing.T, *peerVoteHarness){
		"announcement dropped": func(_ *testing.T, h *peerVoteHarness) {
			h.mgr.handleRollback(chain.ChainRollbackEvent{
				Point: ocommon.NewPoint(headerArmingRbSlot-1, make([]byte, 32)),
			})
		},
		"manager restarted": func(t *testing.T, h *peerVoteHarness) {
			require.NoError(t, h.mgr.Stop())
			require.NoError(t, h.mgr.Start(t.Context()))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				h := newPeerVoteHarness(t)
				h.observe()
				h.at(-time.Second)
				h.mgr.mu.Lock()
				record := h.mgr.announcements[voteWindowRbHash]
				lifecycle := h.mgr.lifecycle
				h.mgr.mu.Unlock()
				overtake(t, h)

				require.True(t, h.mgr.holdVote(heldVote{
					vote: h.fixture.makePrototypeVote(
						t, peerVoteVoterId, voteWindowRbHash,
					),
					resolved: resolvedVote{
						slotNo: record.slot, ebHash: record.ebHash,
						voterId: peerVoteVoterId,
					},
					epoch: record.epoch,
				}, record.votesFrom, lifecycle))
				require.Nil(t, h.heldBatch())
			})
		})
	}
}

// Copies of a held vote cost no further verification and are relayed once,
// and a seat cannot hold a second vote for another block of the slot.
func TestVoteManagerHoldsOneVotePerSeat(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		vote := h.deliverPeerVote(t, -time.Second, false)
		batch := h.heldBatch()
		require.NotNil(t, batch)

		// Keep the vote's identity but not its signature: reaching the
		// signature check would reject it.
		replay := vote
		replay.VoteSignature = make([]byte, lcommon.LeiosBlsSignatureSize)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-b", replay))
		require.Zero(t, h.rejected("signature"))

		otherRb := lcommon.NewBlake2b256([]byte("competing-rb"))
		h.mgr.observeAnnouncement(
			headerArmingRbSlot, otherRb,
			lcommon.NewBlake2b256([]byte("competing-eb")), 0, h.onset,
		)
		require.NoError(t, h.mgr.HandlePrototypeVote(
			"conn-b", h.fixture.makePrototypeVote(t, peerVoteVoterId, otherRb),
		))
		require.Equal(t, float64(1), h.rejected("admission"), "equivocation")

		// Another seat joins the same batch and timer.
		other := h.fixture.makePrototypeVote(
			t, peerVoteVoterId+1, voteWindowRbHash,
		)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-b", other))
		require.Same(t, batch, h.heldBatch())
		h.mgr.mu.Lock()
		require.Len(t, batch.votes, 2)
		h.mgr.mu.Unlock()

		h.at(0)
		require.Equal(t, []VoteReceivedEvent{
			{Vote: vote, OriginConnKey: "conn-a", RelayUntil: h.relayUntil()},
			{Vote: other, OriginConnKey: "conn-b", RelayUntil: h.relayUntil()},
		}, h.relayed())
	})
}

func TestVoteManagerDoesNotHoldUnverifiedVote(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.observe()
		h.at(-time.Second)
		vote := h.fixture.makePrototypeVote(
			t,
			peerVoteVoterId,
			voteWindowRbHash,
		)
		vote.VoteSignature = make([]byte, lcommon.LeiosBlsSignatureSize)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
		require.Equal(t, float64(1), h.rejected("signature"))
		require.Nil(t, h.heldBatch())
	})
}

// Each copy of a queued vote is judged by its own arrival, so a copy sent too
// early does not cost the seat its vote.
func TestVoteManagerQueuedEarlyCopyDoesNotSuppressTimelyCopy(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		vote := h.fixture.makePrototypeVote(
			t,
			peerVoteVoterId,
			voteWindowRbHash,
		)
		h.at(-voteClockSkew - time.Millisecond)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-early", vote))
		h.at(-time.Second)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-timely", vote))
		h.observe()
		h.requireNothingAccepted(t)

		h.at(0)
		require.Equal(t, []VoteReceivedEvent{
			{
				Vote:          vote,
				OriginConnKey: "conn-timely",
				RelayUntil:    h.relayUntil(),
			},
		}, h.relayed())
	})
}

// failingVoteTiming fails the given number of lookups, then answers.
type failingVoteTiming struct {
	fakeVoteTiming
	failures int
}

func (f *failingVoteTiming) LeiosVotingParameters(
	epoch uint64,
) (time.Duration, time.Duration, error) {
	if f.failures > 0 {
		f.failures--
		return 0, 0, errors.New("no pparams")
	}
	return f.fakeVoteTiming.LeiosVotingParameters(epoch)
}

// The same holds when the window could not be resolved as the announcement was
// armed: which copy counts is decided once its opening is known.
func TestVoteManagerQueuedEarlyCopyDoesNotSuppressTimelyCopyWithoutTiming(
	t *testing.T,
) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		timing := &failingVoteTiming{
			fakeVoteTiming: onTimeVoteTiming, failures: 1,
		}
		h.mgr.votingParamsProvider = timing
		vote := h.fixture.makePrototypeVote(
			t,
			peerVoteVoterId,
			voteWindowRbHash,
		)
		h.at(-voteClockSkew - time.Millisecond)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-early", vote))
		h.at(-time.Second)
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-timely", vote))
		h.observe()
		require.Zero(t, timing.failures, "arming could not resolve the window")
		require.Zero(t, h.rejected("too_early"))
		h.requireNothingAccepted(t)

		h.at(0)
		require.Equal(t, []VoteReceivedEvent{
			{
				Vote:          vote,
				OriginConnKey: "conn-timely",
				RelayUntil:    h.relayUntil(),
			},
		}, h.relayed())
	})
}

// A vote whose window cannot be resolved is neither relayed nor held against
// the peer, and its window is resolved once the parameters are available.
func TestVoteManagerDropsPeerVoteWithoutTiming(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPeerVoteHarness(t)
		h.mgr.votingParamsProvider = fakeVoteTiming{
			err: errors.New("no pparams"),
		}
		vote := h.deliverPeerVote(t, -time.Second, false)
		for range voteInvalidPeerLimit {
			require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
		}
		assert.Equal(t, float64(voteInvalidPeerLimit+1), h.rejected("timing"))
		h.requireNothingAccepted(t)

		h.mgr.votingParamsProvider = onTimeVoteTiming
		require.NoError(t, h.mgr.HandlePrototypeVote("conn-a", vote))
		h.requireNothingAccepted(t)
		h.at(0)
		require.Len(t, h.relayed(), 1)
	})
}
