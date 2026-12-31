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

package chainselection

import (
	"context"
	"fmt"
	"iter"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const loeTestK = 5

func inertFragmentsFixture(count int) []CandidateFragment {
	fragments := make([]CandidateFragment, count)
	for i := range count - 1 {
		if i%2 == 0 {
			fragments[i] = CandidateFragment{
				baseBlock: 10,
				points: []ocommon.Point{{
					Slot: 1, Hash: []byte{byte(i)},
				}},
			}
		} else {
			fragments[i] = CandidateFragment{
				baseBlock: 9,
				points: []ocommon.Point{
					{Slot: 1, Hash: []byte{0xfe}},
					{Slot: 2, Hash: []byte{byte(i)}},
				},
			}
		}
	}
	fragments[count-1] = CandidateFragment{
		baseBlock: 9,
		points: []ocommon.Point{
			{Slot: 1, Hash: []byte{0xfe}},
			{Slot: 2, Hash: []byte{0xff}},
			{Slot: 3, Hash: []byte{0xfd}},
		},
	}
	return fragments
}

func BenchmarkDropInertImmutableFragments(b *testing.B) {
	for _, count := range []int{50, 200} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			fragments := inertFragmentsFixture(count)
			working := make([]CandidateFragment, count)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				copy(working, fragments)
				if got := dropInertImmutableFragments(working, 10, -1); len(got) != count/2 {
					b.Fatalf("retained %d fragments", len(got))
				}
			}
		})
	}
}

// Not t.Parallel: testing.AllocsPerRun is a process-wide measurement.
func TestDropInertImmutableFragmentsAllocationBound(t *testing.T) {
	const count = 50
	fragments := inertFragmentsFixture(count)
	working := make([]CandidateFragment, count)
	allocs := testing.AllocsPerRun(100, func() {
		copy(working, fragments)
		if got := dropInertImmutableFragments(working, 10, -1); len(got) != count/2 {
			t.Fatal("retained wrong fragment count")
		}
	})
	require.LessOrEqual(t, allocs, float64(25))
	copy(working, fragments)
	kept := dropInertImmutableFragments(working, 10, 0)
	require.Len(t, kept, count/2+1)
	require.Equal(t, fragments[0], kept[0])
	// Entries past the kept prefix are cleared so their point buffers are
	// not kept alive by the caller's backing array.
	for i := len(kept); i < len(working); i++ {
		require.Equal(t, CandidateFragment{}, working[i])
	}
}

func loeTip(prefix string, block uint64) ochainsync.Tip {
	return ochainsync.Tip{
		Point: ocommon.Point{
			Slot: block * 100,
			Hash: []byte(fmt.Sprintf("%s%d", prefix, block)),
		},
		BlockNumber: block,
	}
}

// feedLoEChain delivers blocks from..to one at a time, as chainsync does.
func feedLoEChain(
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	prefix string,
	from, to uint64,
) {
	for block := from; block <= to; block++ {
		cs.UpdatePeerTip(connId, loeTip(prefix, block), nil)
	}
}

// newLoEScenario builds two candidates that agree up to block 10 and then
// fork: A runs to blockA, B to blockB. The local chain is at the fork point.
func newLoEScenario(
	genesis bool,
	blockA, blockB uint64,
) (*ChainSelector, ouroboros.ConnectionId, ouroboros.ConnectionId) {
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   genesis,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, b, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, blockA)
	feedLoEChain(cs, b, "b", 11, blockB)
	// Set after the peers deliver: a local tip within the Genesis window of
	// the best peer would leave Genesis mode, which is the cap's off switch.
	cs.SetLocalTip(loeTip("c", 10))
	return cs, a, b
}

func TestLimitOnEagernessCapsSelectionAtKPastIntersection(t *testing.T) {
	t.Parallel()
	cs, a, _ := newLoEScenario(true, 20, 12)
	require.NotNil(t, cs.SelectBestChain())

	limit := cs.EagernessLimit()
	require.True(t, limit.Active)
	require.True(t, limit.Intersected)
	assert.Equal(t, uint64(1000), limit.Point.Slot)
	assert.Equal(t, uint64(10+loeTestK), limit.BlockNumber)

	tip, ok := cs.SelectedTip()
	require.True(t, ok)
	assert.Equal(t, uint64(10+loeTestK), tip.BlockNumber,
		"selection must stop k past the candidate intersection")
	assert.Equal(t, "a15", string(tip.Point.Hash))
	require.Equal(t, a, *cs.SelectBestChain())
}

func TestLimitOnEagernessDisabledSelectionAdvancesPastLimit(t *testing.T) {
	t.Parallel()
	cs, _, _ := newLoEScenario(false, 20, 12)
	require.NotNil(t, cs.SelectBestChain())

	assert.False(t, cs.EagernessLimit().Active)
	tip, ok := cs.SelectedTip()
	require.True(t, ok)
	assert.Equal(t, uint64(20), tip.BlockNumber,
		"with the cap off the same scenario advances past the limit")
}

func TestLimitOnEagernessSingleCandidateDoesNotWedge(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 40)
	cs.SetLocalTip(loeTip("c", 10))
	require.NotNil(t, cs.SelectBestChain())

	limit := cs.EagernessLimit()
	require.True(t, limit.Active)
	assert.GreaterOrEqual(t, limit.BlockNumber, uint64(40))
	tip, ok := cs.SelectedTip()
	require.True(t, ok)
	assert.Equal(t, uint64(40), tip.BlockNumber)
}

func TestLimitOnEagernessIgnoresStalePendingCandidate(t *testing.T) {
	t.Parallel()

	var current atomic.Uint64
	current.Store(1)
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
		HeaderCryptoVerificationGenerationCurrent: func(generation uint64) bool {
			return generation == current.Load()
		},
	})
	cs.SetLocalTip(loeTip("local", 10))
	connId := newTestConnectionId(81)
	update := PeerTipUpdateEvent{
		ConnectionId:                       connId,
		AdmissionID:                        1,
		Tip:                                loeTip("candidate", 20),
		ObservedTip:                        loeTip("candidate", 20),
		HeaderCryptoVerificationGeneration: 1,
	}
	require.True(t, cs.PreparePeerTipAdmission(update))
	require.Equal(t, uint64(20+loeTestK), cs.EagernessLimit().BlockNumber)

	current.Store(2)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
}

func TestLimitOnEagernessWithoutCommonPointFallsBackToLocalTip(t *testing.T) {
	t.Parallel()
	// A runs far past the fork, so its retained fragment no longer holds the
	// fork point and shares no point with B.
	cs, _, _ := newLoEScenario(true, 40, 12)
	require.NotNil(t, cs.SelectBestChain())

	limit := cs.EagernessLimit()
	require.True(t, limit.Active)
	assert.False(t, limit.Intersected)
	assert.Equal(t, uint64(10+loeTestK), limit.BlockNumber)
	tip, ok := cs.SelectedTip()
	require.True(t, ok)
	assert.LessOrEqual(t, tip.BlockNumber, limit.BlockNumber)
}

func TestLimitOnEagernessCandidatesBeyondLimitKeepIncumbent(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	// The incumbent has the higher connection ID, so the connection-ID
	// tiebreak alone would displace it.
	a := newTestConnectionId(2)
	b := newTestConnectionId(1)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 16)
	cs.SetLocalTip(loeTip("c", 10))
	cs.EvaluateAndSwitch()
	require.Equal(t, a, *cs.GetBestPeer())

	feedLoEChain(cs, b, "c", 1, 10)
	feedLoEChain(cs, b, "b", 11, 19)
	cs.EvaluateAndSwitch()

	limit := cs.EagernessLimit()
	require.True(t, limit.Intersected)
	require.Equal(t, uint64(10+loeTestK), limit.BlockNumber)
	require.Equal(t, a, *cs.GetBestPeer(),
		"candidates equal under the limit must not displace the incumbent")
}

// Two candidates both past the limit still differ in Genesis density, and
// density, not the incumbent, decides between them.
func TestLimitOnEagernessKeepsGenesisDensityPrecedence(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 16)
	cs.SetLocalTip(loeTip("c", 5))
	cs.EvaluateAndSwitch()
	require.Equal(t, a, *cs.GetBestPeer())

	// B forks at block 10 like A but fills consecutive slots, so it is the
	// denser chain in the 3k-slot window; A has one block per 100 slots.
	feedLoEChain(cs, b, "c", 1, 10)
	for block := uint64(11); block <= 19; block++ {
		tip := loeTip("b", block)
		tip.Point.Slot = 1000 + block - 10
		cs.UpdatePeerTip(b, tip, nil)
	}
	cs.EvaluateAndSwitch()

	limit := cs.EagernessLimit()
	require.True(t, limit.Intersected)
	require.Equal(t, uint64(10+loeTestK), limit.BlockNumber)
	require.Equal(t, b, *cs.GetBestPeer(),
		"the denser candidate must win even when both reach the limit")
}

// The limit is a function of the candidate set, not of map iteration order.
// A forks at block 10, C at block 20, and B runs to 20 on the shared chain.
// The Genesis window plus k+1 frontier retains block 10 in every candidate.
func TestLimitOnEagernessIndependentOfCandidateOrder(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	c := newTestConnectionId(3)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 20)
	feedLoEChain(cs, b, "c", 1, 20)
	feedLoEChain(cs, c, "c", 1, 20)
	feedLoEChain(cs, c, "x", 21, 30)
	cs.SetLocalTip(loeTip("c", 5))

	first := cs.EagernessLimit()
	for range 100 {
		require.Equal(t, first, cs.EagernessLimit())
	}
	require.True(t, first.Intersected)
	assert.Equal(t, loeTip("c", 10).Point, first.Point)
	// A and B agreed up to block 10 while C was still short, and the limit
	// stays k past that last common point rather than k past the local tip.
	assert.Equal(t, uint64(10+loeTestK), first.BlockNumber)
}

// awaitAsync runs AwaitEagernessLimit on its own goroutine and reports its
// result on the returned channel.
func awaitAsync(
	ctx context.Context,
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	block uint64,
) <-chan error {
	return awaitAsyncApplied(ctx, cs, connId, block, nil)
}

func awaitAsyncApplied(
	ctx context.Context,
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	block uint64,
	applied func() ochainsync.Tip,
) <-chan error {
	done := make(chan error, 1)
	go func() {
		done <- cs.AwaitEagernessLimit(ctx, connId, block, applied)
	}()
	return done
}

func requireStillBlocked(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("header past the limit was admitted (err=%v)", err)
	case <-time.After(150 * time.Millisecond):
	}
}

func requireAdmitted(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("header within the limit was not admitted")
	}
}

// A and B share one chain, A far ahead. The intersection is B's head, so a
// header of A's more than k past it waits until B catches up.
func TestAwaitEagernessLimitHoldsHeaderPastLimitUntilLimitAdvances(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 20)
	feedLoEChain(cs, b, "c", 1, 12)
	cs.SetLocalTip(loeTip("c", 10))
	require.Equal(t, uint64(12+loeTestK), cs.EagernessLimit().BlockNumber)

	requireAdmitted(t, awaitAsync(t.Context(), cs, a, 12+loeTestK))

	done := awaitAsync(t.Context(), cs, a, 12+loeTestK+1)
	requireStillBlocked(t, done)

	feedLoEChain(cs, b, "c", 13, 13)
	requireAdmitted(t, done)
}

func TestAwaitEagernessLimitAdmitsLoneCandidate(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	feedLoEChain(cs, a, "c", 1, 40)
	cs.SetLocalTip(loeTip("c", 10))
	requireAdmitted(t, awaitAsync(t.Context(), cs, a, 40))
}

// The requester must count as a candidate even when staleness would drop it,
// or a lone peer whose last header lies past localTip+k waits forever.
func TestAwaitEagernessLimitAdmitsLoneStaleRequester(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:       true,
		SecurityParam:     loeTestK,
		StaleTipThreshold: time.Nanosecond,
	})
	a := newTestConnectionId(1)
	feedLoEChain(cs, a, "c", 1, 40)
	cs.SetLocalTip(loeTip("c", 10))
	requireAdmitted(t, awaitAsync(t.Context(), cs, a, 40))
}

func TestAwaitEagernessLimitAdmitsOutsideGenesisMode(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   false,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 40)
	feedLoEChain(cs, b, "c", 1, 12)
	cs.SetLocalTip(loeTip("c", 10))
	requireAdmitted(t, awaitAsync(t.Context(), cs, a, 40))
}

func TestAwaitEagernessLimitReturnsOnContextCancel(t *testing.T) {
	t.Parallel()
	cs, a, _ := newLoEScenario(true, 20, 12)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := awaitAsync(ctx, cs, a, 20)
	requireStillBlocked(t, done)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("wait did not return after cancellation")
	}
}

func TestAwaitEagernessLimitRejectsUntrackedSenderAtEntry(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	require.ErrorIs(
		t,
		cs.AwaitEagernessLimit(
			t.Context(),
			newTestConnectionId(1),
			1,
			nil,
		),
		ErrEagernessPeerUntracked,
	)
}

func TestAwaitEagernessLimitAllowsUntrackedSenderWhenInactive(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		SecurityParam: loeTestK,
	})
	require.NoError(t, cs.AwaitEagernessLimit(
		t.Context(),
		newTestConnectionId(1),
		1,
		nil,
	))
}

// Once the candidates have shared a point, a later loss of that point from a
// window must not hand the limit to the applied ledger tip: that tip follows
// the selected peer's blocks, so the cap would move with the chain it bounds.
// The applied tip only matters through the immutable tip it implies, which is
// still at the shared point here.
func TestAwaitEagernessLimitIgnoresAppliedTipOnceAnchored(t *testing.T) {
	t.Parallel()
	var applied atomic.Uint64
	applied.Store(10)
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	appliedTip := func() ochainsync.Tip {
		return loeTip("c", applied.Load())
	}
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, b, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 40)
	feedLoEChain(cs, b, "b", 11, 12)
	cs.SetLocalTip(loeTip("c", 10))
	require.False(t, cs.EagernessLimit().Intersected)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)

	applied.Store(10 + loeTestK)
	assert.False(t, cs.withinEagernessLimit(a, 40, appliedTip))
	assert.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
}

// B is not paused, so its window slides past the fork point while A waits.
// The cap must stay where the candidates last agreed.
func TestAwaitEagernessLimitHoldsWhenCompetitorWindowDropsForkPoint(
	t *testing.T,
) {
	t.Parallel()
	cs, a, b := newLoEScenario(true, 16, 20)
	appliedTip := func() ochainsync.Tip { return loeTip("c", 15) }
	require.False(t, cs.withinEagernessLimit(a, 16, appliedTip))

	feedLoEChain(cs, b, "b", 21, 21)
	assert.False(t, cs.withinEagernessLimit(a, 16, appliedTip),
		"a competitor's window passing the fork point released the cap")
	assert.False(t, cs.withinEagernessLimit(a, 60, appliedTip))
	assert.True(t, cs.withinEagernessLimit(a, 15, appliedTip))
	feedLoEChain(cs, b, "b", 22, 40)
	assert.False(t, cs.withinEagernessLimit(a, 16, appliedTip))
}

func TestAwaitEagernessLimitReleasesWhenCompetitorRemoved(t *testing.T) {
	t.Parallel()
	cs, a, b := newLoEScenario(true, 16, 20)
	done := awaitAsync(t.Context(), cs, a, 16)
	requireStillBlocked(t, done)
	cs.RemovePeer(b)
	requireAdmitted(t, done)
}

func TestAwaitEagernessLimitRejectsHeaderWhenSenderIsRemoved(t *testing.T) {
	t.Parallel()
	cs, sender, _ := newLoEScenario(true, 16, 20)
	done := awaitAsync(t.Context(), cs, sender, 16)
	requireStillBlocked(t, done)
	require.Eventually(t, func() bool {
		return cs.EagernessPaused(sender)
	}, 10*time.Second, time.Millisecond)

	cs.RemovePeer(sender)
	select {
	case err := <-done:
		require.ErrorIs(t, err, ErrEagernessPeerUntracked)
	case <-time.After(2 * time.Second):
		t.Fatal("removed eagerness waiter did not return")
	}
}

func pausedWaiters(cs *ChainSelector, connId ouroboros.ConnectionId) int {
	cs.mutex.RLock()
	defer cs.mutex.RUnlock()
	return cs.peerTips[connId].eagernessPaused
}

func (cs *ChainSelector) withinEagernessLimit(
	connId ouroboros.ConnectionId,
	blockNumber uint64,
	appliedTip func() ochainsync.Tip,
) bool {
	within, tracked := cs.eagernessAdmissionStatus(
		context.Background(), connId, blockNumber, appliedTip,
	)
	return !tracked || within
}

// Two forks both paused at the limit send no tips. The pause must not age
// either into staleness, or each drops out of the other's candidate set and
// both are released with no new evidence.
func TestAwaitEagernessLimitPauseDoesNotAgePeersStale(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cs := NewChainSelector(ChainSelectorConfig{
			GenesisMode:       true,
			SecurityParam:     loeTestK,
			StaleTipThreshold: time.Second,
		})
		a := newTestConnectionId(1)
		b := newTestConnectionId(2)
		feedLoEChain(cs, a, "c", 1, 10)
		feedLoEChain(cs, b, "c", 1, 10)
		feedLoEChain(cs, a, "a", 11, 16)
		feedLoEChain(cs, b, "b", 11, 16)
		cs.SetLocalTip(loeTip("c", 10))
		require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)

		for i, connId := range []ouroboros.ConnectionId{a, b} {
			prefix := "a"
			if connId == b {
				prefix = "b"
			}
			tip := loeTip(prefix, 17)
			require.True(t, cs.PreparePeerTipAdmission(PeerTipUpdateEvent{
				ConnectionId: connId,
				AdmissionID:  uint64(i + 1),
				Tip:          tip,
				ObservedTip:  tip,
			}))
		}

		doneA := awaitAsync(t.Context(), cs, a, 16)
		doneB := awaitAsync(t.Context(), cs, b, 16)
		synctest.Wait()
		require.Equal(t, 1, pausedWaiters(cs, a))
		require.Equal(t, 1, pausedWaiters(cs, b))

		time.Sleep(10 * time.Second)
		cs.cleanupStalePeers()
		assert.Equal(t, 2, cs.PeerCount(),
			"a paused peer was removed as very stale")
		assert.False(t, cs.withinEagernessLimit(a, 16, nil))
		assert.False(t, cs.withinEagernessLimit(b, 16, nil))
		requireStillBlocked(t, doneA)
		requireStillBlocked(t, doneB)
	})
}

// A requester that the selection view excludes still counts for its own
// header, but its fragment is not one the live candidates share. When it is
// the only fragment, its head must not become the recorded anchor, or live
// candidates that later stop overlapping fall back to a point they never
// shared.
func TestEagernessAnchorIgnoresExcludedRequesterHead(t *testing.T) {
	t.Parallel()
	var liveForks atomic.Bool
	liveForks.Store(true)
	var requesterLive atomic.Bool
	requesterLive.Store(true)
	requester := newTestConnectionId(3)
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
		ConnectionLive: func(connId ouroboros.ConnectionId) bool {
			if connId == requester {
				return requesterLive.Load()
			}
			return liveForks.Load()
		},
	})
	feedLoEChain(cs, requester, "s", 1, 30)
	requesterLive.Store(false)
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, b, "c", 1, 10)
	feedLoEChain(cs, a, "a", 11, 40)
	feedLoEChain(cs, b, "b", 11, 12)
	cs.SetLocalTip(loeTip("c", 10))
	before := cs.EagernessLimit()
	require.True(t, before.Active)
	require.False(t, before.Intersected)
	require.Equal(t, uint64(10+loeTestK), before.BlockNumber)

	liveForks.Store(false)
	require.True(t, cs.withinEagernessLimit(requester, 30, nil),
		"the excluded requester is its own candidate")
	liveForks.Store(true)

	after := cs.EagernessLimit()
	assert.Equal(t, before.BlockNumber, after.BlockNumber,
		"the excluded requester's head became the shared anchor")
	assert.Equal(t, before.Point, after.Point)
}

// containsPoint finds a retained point at either end of the fragment and in
// between, and rejects an absent slot and a same-slot point with another hash.
func TestCandidateFragmentContainsPoint(t *testing.T) {
	t.Parallel()
	var points []ocommon.Point
	for block := uint64(1); block <= 9; block++ {
		points = append(points, loeTip("c", block).Point)
	}
	f := CandidateFragment{points: points, baseBlock: 1}
	for _, block := range []uint64{1, 2, 5, 8, 9} {
		assert.True(
			t,
			f.containsPoint(loeTip("c", block).Point),
			"block %d",
			block,
		)
	}
	assert.False(t, f.containsPoint(loeTip("x", 5).Point))
	assert.False(t, f.containsPoint(loeTip("c", 10).Point))
	assert.False(t, f.containsPoint(loeTip("c", 0).Point))
	assert.False(t, f.containsPoint(ocommon.Point{Slot: 450, Hash: []byte("c4")}))
	assert.False(t, CandidateFragment{}.containsPoint(loeTip("c", 1).Point))
}

// Candidates shared a point once, then one peer's fragment stayed behind while
// the local chain advanced past it. A fragment that ends below the immutable
// tip cannot take part in a selection, so it must not keep the limit at the
// stale shared point.
func TestLimitOnEagernessFragmentBelowImmutableTipReleasesStaleAnchor(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, b, "c", 1, 10)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
	feedLoEChain(cs, a, "a", 11, 40)
	feedLoEChain(cs, b, "b", 11, 12)
	cs.SetLocalTip(loeTip("c", 10))
	appliedTip := func() ochainsync.Tip { return loeTip("a", 38) }

	assert.True(t, cs.withinEagernessLimit(a, 40+loeTestK, appliedTip),
		"the limit stayed at the anchor the local chain had left behind")
	assert.False(t, cs.withinEagernessLimit(a, 40+loeTestK+1, appliedTip))
}

// A fragment that is still within k of the local tip but shares no point with
// the others keeps the limit from falling below the immutable tip.
func TestLimitOnEagernessFallbackNeverFallsBelowImmutableTip(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 10)
	feedLoEChain(cs, b, "c", 1, 10)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
	feedLoEChain(cs, a, "a", 11, 40)
	feedLoEChain(cs, b, "b", 11, 36)
	cs.SetLocalTip(loeTip("c", 10))
	appliedTip := func() ochainsync.Tip { return loeTip("a", 38) }

	assert.True(t, cs.withinEagernessLimit(a, 38, appliedTip),
		"the limit fell below the applied immutable tip plus k")
	assert.False(t, cs.withinEagernessLimit(a, 39, appliedTip),
		"a fragment sharing no point with the others must still hold the cap")
}

// Candidates that still retain their fork point intersect there even when it
// is below the immutable tip. The limit must not fall below the immutable tip
// on that path either, or it would sit below the applied tip.
func TestLimitOnEagernessIntersectionNeverFallsBelowImmutableTip(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	b := newTestConnectionId(2)
	feedLoEChain(cs, a, "c", 1, 20)
	feedLoEChain(cs, b, "c", 1, 20)
	feedLoEChain(cs, a, "a", 21, 30)
	feedLoEChain(cs, b, "b", 21, 25)
	cs.SetLocalTip(loeTip("c", 10))
	appliedTip := func() ochainsync.Tip { return loeTip("a", 30) }

	assert.True(t, cs.withinEagernessLimit(a, 30, appliedTip),
		"the limit fell below the applied immutable tip plus k")
	assert.False(t, cs.withinEagernessLimit(a, 31, appliedTip))
}

func TestLimitOnEagernessForcedSenderDoesNotAdmitOldPeer(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	sender := newTestConnectionId(1)
	oldPeer := newTestConnectionId(2)
	feedLoEChain(cs, sender, "sender", 1, 40)
	feedLoEChain(cs, oldPeer, "old", 1, 12)
	cs.SetLocalTip(loeTip("base", 10))
	cs.SetConnectionEligible(sender, false)

	peerTips := cs.peerTips
	require.NotNil(t, peerTips[sender])
	require.NotNil(t, peerTips[oldPeer])
	orderedPeers := func(order []ouroboros.ConnectionId) iter.Seq2[ouroboros.ConnectionId, *PeerChainTip] {
		return func(yield func(ouroboros.ConnectionId, *PeerChainTip) bool) {
			for _, connId := range order {
				if !yield(connId, peerTips[connId]) {
					return
				}
			}
		}
	}
	include := sender
	// The sender's forced inclusion must not leak into the old peer's filter,
	// regardless of the order in which the selector visits candidates.
	for _, order := range [][]ouroboros.ConnectionId{
		{sender, oldPeer},
		{oldPeer, sender},
	} {
		limit := cs.computeEagernessLimitFromPeersLocked(
			&include,
			loeTip("sender", 38),
			orderedPeers(order),
		)
		require.True(t, limit.Intersected)
		assert.Equal(t, uint64(40+loeTestK), limit.BlockNumber)
		assert.Equal(t, loeTip("sender", 40).Point, limit.Point)
	}
}

// A candidate on the local chain whose fragment stopped at the immutable tip
// shares no point with the candidates that kept delivering. It remembers the
// last shared point, so the limit sits k past that point until the applied tip
// reaches it. At that moment the stalled head equals the immutable tip, which
// bounds nothing: it is a prefix of the local chain, and a competing chain
// that ends there forks more than k back. Counting it pinned the limit at the
// applied tip, where nothing can ever raise it.
func TestLimitOnEagernessFrozenFragmentAtImmutableTipReleasesLimit(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	frozen := newTestConnectionId(1)
	live1 := newTestConnectionId(2)
	live2 := newTestConnectionId(3)
	feedLoEChain(cs, frozen, "c", 1, 10)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
	// The others deliver the same chain, starting past the frozen head.
	feedLoEChain(cs, live1, "c", 11, 40)
	feedLoEChain(cs, live2, "c", 20, 45)

	// Control: while the frozen head is above the immutable tip it holds the
	// limit at k past itself.
	applied := func(block uint64) func() ochainsync.Tip {
		return func() ochainsync.Tip { return loeTip("c", block) }
	}
	assert.True(t, cs.withinEagernessLimit(live1, 10+loeTestK, applied(14)))
	assert.False(t, cs.withinEagernessLimit(live1, 10+loeTestK+1, applied(14)))

	// Applied at the limit: the frozen head is now the immutable tip.
	atLimit := applied(10 + loeTestK)
	assert.True(t, cs.withinEagernessLimit(live1, 10+loeTestK+1, atLimit),
		"a fragment ending at the immutable tip pinned the limit")
	assert.True(t, cs.withinEagernessLimit(live1, 20+loeTestK, atLimit))
	assert.False(t, cs.withinEagernessLimit(live1, 41+loeTestK, atLimit),
		"the live candidates' own intersection must still bound the limit")
}

// A fragment ending at the immutable tip that is a strict prefix of another
// candidate's fragment bounds nothing, so it must not pin the limit at the
// applied tip. A fork that shares a point with the other candidate without
// being its prefix still does (see
// TestLimitOnEagernessIntersectionNeverFallsBelowImmutableTip).
func TestLimitOnEagernessPrefixFragmentAtImmutableTipReleasesLimit(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	stalled := newTestConnectionId(1)
	live := newTestConnectionId(2)
	feedLoEChain(cs, stalled, "c", 1, 10)
	feedLoEChain(cs, live, "c", 1, 40)
	appliedTip := func() ochainsync.Tip { return loeTip("c", 10+loeTestK) }

	assert.True(t, cs.withinEagernessLimit(live, 40+loeTestK, appliedTip),
		"a prefix of the live candidate pinned the limit at the applied tip")
	assert.False(t, cs.withinEagernessLimit(live, 41+loeTestK, appliedTip))
}

// Two candidates stalled at the same immutable-tip head share that point
// with each other but with no live candidate. Neither bounds a selection, so
// their agreement must not pin the limit at the applied tip.
func TestLimitOnEagernessTwoFrozenFragmentsAtImmutableTipReleaseLimit(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	frozen1 := newTestConnectionId(1)
	frozen2 := newTestConnectionId(2)
	live1 := newTestConnectionId(3)
	live2 := newTestConnectionId(4)
	feedLoEChain(cs, frozen1, "c", 1, 10)
	feedLoEChain(cs, frozen2, "c", 1, 10)
	require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)
	feedLoEChain(cs, live1, "c", 11, 40)
	feedLoEChain(cs, live2, "c", 20, 45)
	appliedTip := func() ochainsync.Tip { return loeTip("c", 10+loeTestK) }

	assert.True(t, cs.withinEagernessLimit(live1, 10+loeTestK+1, appliedTip),
		"frozen fragments agreeing at the immutable tip pinned the limit")
	assert.False(t, cs.withinEagernessLimit(live1, 41+loeTestK, appliedTip))
}

// A fork that diverged before the immutable tip and stopped exactly at it
// shares no retained point with the live candidates. Switching to it needs a
// rollback past k, so it must not pin the limit at the applied tip.
func TestLimitOnEagernessDisjointForkAtImmutableTipReleasesLimit(
	t *testing.T,
) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	fork := newTestConnectionId(1)
	live1 := newTestConnectionId(2)
	live2 := newTestConnectionId(3)
	feedLoEChain(cs, fork, "f", 1, 10)
	feedLoEChain(cs, live1, "c", 11, 40)
	feedLoEChain(cs, live2, "c", 20, 45)
	appliedTip := func() ochainsync.Tip { return loeTip("c", 10+loeTestK) }

	assert.True(t, cs.withinEagernessLimit(live1, 10+loeTestK+1, appliedTip),
		"a fork deeper than k pinned the limit at the applied tip")
	assert.False(t, cs.withinEagernessLimit(live1, 41+loeTestK, appliedTip))
}
