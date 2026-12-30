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
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type standoffFixture struct {
	cs          *ChainSelector
	mu          sync.Mutex
	disconnects []GenesisDensityDisconnect
}

func newStandoffFixture() *standoffFixture {
	f := &standoffFixture{}
	f.cs = NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
		// Wider than the slots k blocks span, as 3k/f is on a real network,
		// so the Genesis Density Disconnector cannot yet prove either fork
		// sparser.
		GenesisWindowSlots: 1000,
		OnGenesisDensityDisconnect: func(d GenesisDensityDisconnect) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.disconnects = append(f.disconnects, d)
		},
	})
	return f
}

// evaluate runs one evaluation after the Genesis density rate limit.
func (f *standoffFixture) evaluate() []GenesisDensityDisconnect {
	time.Sleep(2 * GenesisDensityEvaluationInterval)
	f.mu.Lock()
	f.disconnects = nil
	f.mu.Unlock()
	f.cs.EvaluateAndSwitch()
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]GenesisDensityDisconnect(nil), f.disconnects...)
}

// standoffBaseSlot keeps every delivered slot far enough past the local tip
// that the selector stays in Genesis mode for the fixture's window.
const standoffBaseSlot = 100_000

func standoffTip(prefix string, block, slot uint64) ochainsync.Tip {
	tip := loeTip(prefix, block)
	tip.Point.Slot = slot
	return tip
}

// feedStandoff delivers blocks from..to, block n at slot(n).
func feedStandoff(
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	prefix string,
	from, to uint64,
	slot func(block uint64) uint64,
) {
	for block := from; block <= to; block++ {
		cs.UpdatePeerTip(connId, standoffTip(prefix, block, slot(block)), nil)
	}
}

// feedStandoffLinked is feedStandoff for a fork after parent, each header
// naming the previous one as its parent.
func feedStandoffLinked(
	t *testing.T,
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	parent ochainsync.Tip,
	prefix string,
	to uint64,
	slot func(block uint64) uint64,
) {
	t.Helper()
	prevHash := parent.Point.Hash
	for block := parent.BlockNumber + 1; block <= to; block++ {
		tip := standoffTip(prefix, block, slot(block))
		require.True(t, cs.updatePeerTipObservedLinked(
			connId,
			tip,
			tip,
			nil,
			PraosTiebreakerViewFromTip(
				tip,
				nil,
				PraosTiebreakerConfigUnknown(),
			),
			deliveredLink{prevHash: prevHash},
		))
		prevHash = tip.Point.Hash
	}
}

// sharedSlot places the common prefix, which ends at block 10.
func sharedSlot(block uint64) uint64 { return standoffBaseSlot + block*100 }

// sparseSlot continues a fork at one block per 100 slots.
func sparseSlot(block uint64) uint64 { return standoffBaseSlot + block*100 }

// denseSlot continues a fork after block 10 at one block per slot.
func denseSlot(block uint64) uint64 { return sharedSlot(10) + block - 10 }

// advanceStreaming delivers one block while the peer still advertises a tip
// further ahead, as a peer mid-stream does.
func advanceStreaming(
	t *testing.T,
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	prefix string,
	block uint64,
	slot func(block uint64) uint64,
) {
	t.Helper()
	observed := standoffTip(prefix, block, slot(block))
	advertised := standoffTip(prefix, block+2, slot(block+2))
	require.True(t, cs.updatePeerTipObserved(connId, advertised, observed, nil))
}

func markIdle(t *testing.T, cs *ChainSelector, connId ouroboros.ConnectionId) {
	t.Helper()
	peerTip := cs.GetPeerTip(connId)
	require.NotNil(t, peerTip)
	cs.SetPeerIdling(connId, peerTip.ObservedTip.Point)
}

// hold pauses connId at the limit for the rest of the test.
func hold(t *testing.T, cs *ChainSelector, connId ouroboros.ConnectionId) {
	t.Helper()
	t.Cleanup(cs.pauseEagerness(connId))
}

// Two forks that both run more than k past their fork point each pause at the
// limit, so neither can show the window-wide density the Genesis Density
// Disconnector needs. The denser fork must win even when the sparse one is the
// incumbent, and the sparse one is removed so the limit can move.
func TestLimitOnEagernessStandoffRemovesSparserFork(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		sparse := newTestConnectionId(1)
		dense := newTestConnectionId(2)
		feedStandoff(f.cs, sparse, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, sparse, "s", 11, 16, sparseSlot)
		f.evaluate()
		require.Equal(t, sparse, *f.cs.GetBestPeer())

		feedStandoff(f.cs, dense, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, dense, "d", 11, 16, denseSlot)
		require.Equal(t, uint64(10+loeTestK), f.cs.EagernessLimit().BlockNumber)
		hold(t, f.cs, sparse)
		hold(t, f.cs, dense)

		got := f.evaluate()
		require.Len(t, got, 1, "the standoff must remove exactly one fork")
		assert.Equal(t, sparse, got[0].ConnectionId)
		assert.Equal(t, dense, got[0].DominatingConnectionId)
		assert.True(t, got[0].EagernessStandoff)
		assert.Empty(t, f.evaluate(), "the surviving fork is never removed")
	})
}

// Forks that branch exactly at each peer's session intersection share no
// delivered header, yet the standoff must still compare them from that point.
func TestLimitOnEagernessStandoffRemovesSparserForkAtSessionIntersection(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		sparse := newTestConnectionId(1)
		dense := newTestConnectionId(2)
		intersection := standoffTip("c", 10, sharedSlot(10))
		advertised := standoffTip("adv", 1_000, sharedSlot(1_000))
		intersectSession(f.cs, sparse, intersection, advertised)
		intersectSession(f.cs, dense, intersection, advertised)
		feedStandoffLinked(t, f.cs, sparse, intersection, "s", 16, sparseSlot)
		f.evaluate()
		require.Equal(t, sparse, *f.cs.GetBestPeer())

		feedStandoffLinked(t, f.cs, dense, intersection, "d", 16, denseSlot)
		require.Equal(t, uint64(10+loeTestK), f.cs.EagernessLimit().BlockNumber)
		hold(t, f.cs, sparse)
		hold(t, f.cs, dense)

		got := f.evaluate()
		require.Len(t, got, 1, "the standoff must remove exactly one fork")
		assert.Equal(t, sparse, got[0].ConnectionId)
		assert.Equal(t, dense, got[0].DominatingConnectionId)
		assert.Equal(t, intersection.Point, got[0].Intersection)
	})
}

// A fork still streaming below the limit may yet be denser, so the other
// fork's pause alone decides nothing.
func TestLimitOnEagernessStandoffWaitsForEveryCandidateToPause(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		sparse := newTestConnectionId(1)
		dense := newTestConnectionId(2)
		feedStandoff(f.cs, sparse, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, sparse, "s", 11, 16, sparseSlot)
		feedStandoff(f.cs, dense, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, dense, "d", 11, 13, denseSlot)
		advanceStreaming(t, f.cs, dense, "d", 14, denseSlot)
		hold(t, f.cs, sparse)

		assert.Empty(t, f.evaluate())
	})
}

// Equal density leaves nothing to decide on but transport, which is the same
// order the selector uses: the incumbent stays.
func TestLimitOnEagernessStandoffTieKeepsIncumbent(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		a := newTestConnectionId(1)
		b := newTestConnectionId(2)
		feedStandoff(f.cs, a, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, a, "a", 11, 16, sparseSlot)
		f.evaluate()
		require.Equal(t, a, *f.cs.GetBestPeer())
		feedStandoff(f.cs, b, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, b, "b", 11, 16, sparseSlot)
		hold(t, f.cs, a)
		hold(t, f.cs, b)

		got := f.evaluate()
		require.Len(t, got, 1)
		assert.Equal(t, b, got[0].ConnectionId)
	})
}

func TestEagernessPausedReflectsHeldStream(t *testing.T) {
	t.Parallel()
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: loeTestK,
	})
	a := newTestConnectionId(1)
	feedLoEChain(cs, a, "c", 1, 10)
	require.False(t, cs.EagernessPaused(a))
	require.False(t, cs.EagernessPaused(newTestConnectionId(9)),
		"an untracked peer is never held")

	release := cs.pauseEagerness(a)
	assert.True(t, cs.EagernessPaused(a))
	release()
	assert.False(t, cs.EagernessPaused(a))
}

// A peer that delivered all of a short dead fork and went idle is a candidate
// that holds the limit at its fork point while an honest peer is still
// streaming a denser chain. The honest peer is held at the limit, not allowed
// to run past it, and is released once the idle peer ages out because only an
// idle peer is ever aged out: a held one is exempt.
func TestLimitOnEagernessIdleDeadForkHoldsHonestPeerUntilStale(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		cs := NewChainSelector(ChainSelectorConfig{
			GenesisMode:        true,
			SecurityParam:      loeTestK,
			GenesisWindowSlots: 1000,
			StaleTipThreshold:  time.Minute,
		})
		dead := newTestConnectionId(1)
		honest := newTestConnectionId(2)
		feedStandoff(cs, dead, "c", 1, 10, sharedSlot)
		feedStandoff(cs, dead, "x", 11, 12, sparseSlot)
		feedStandoff(cs, honest, "c", 1, 10, sharedSlot)
		feedStandoff(cs, honest, "h", 11, 15, denseSlot)
		require.Equal(t, uint64(10+loeTestK), cs.EagernessLimit().BlockNumber)

		requireAdmitted(t, awaitAsync(t.Context(), cs, honest, 15))
		done := awaitAsync(t.Context(), cs, honest, 16)
		requireStillBlocked(t, done)
		synctest.Wait()
		require.True(t, cs.EagernessPaused(honest))

		// The honest peer keeps reporting while held up; the dead one is silent.
		time.Sleep(2 * time.Minute)
		cs.UpdatePeerTip(honest, standoffTip("h", 15, denseSlot(15)), nil)
		requireAdmitted(t, done)
	})
}

// BenchmarkEagernessLimit measures the limit computation that runs under the
// selector's write lock on every tip update: fifty peers with full 2k+1
// fragments at mainnet k that agree on all but their last blocks.
func BenchmarkEagernessLimit(b *testing.B) {
	const k = 2160
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:   true,
		SecurityParam: k,
		// Keeps the selector in Genesis mode from the first header.
		GenesisWindowSlots: 1,
	})
	for p := 1; p <= 50; p++ {
		connId := newTestConnectionId(p)
		for block := uint64(1); block <= 2*k+1; block++ {
			prefix := "c"
			if block > 2*k-3 {
				prefix = fmt.Sprintf("p%d-", p)
			}
			cs.UpdatePeerTip(connId, loeTip(prefix, block), nil)
		}
	}
	if l := cs.EagernessLimit(); !l.Active || !l.Intersected {
		b.Fatalf("limit not exercised: %+v", l)
	}
	b.ResetTimer()
	for b.Loop() {
		cs.mutex.Lock()
		cs.computeEagernessLimitLocked(nil, cs.localTip)
		cs.mutex.Unlock()
	}
}

func BenchmarkEagernessAnchorUnchanged(b *testing.B) {
	cs, _, _ := newLoEScenario(true, 20, 12)
	if limit := cs.EagernessLimit(); !limit.Intersected {
		b.Fatalf("limit not exercised: %+v", limit)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cs.mutex.Lock()
		cs.computeEagernessLimitLocked(nil, cs.localTip)
		cs.mutex.Unlock()
	}
}

func TestEagernessAnchorUnchangedAllocations(t *testing.T) {
	cs, _, _ := newLoEScenario(true, 20, 12)
	if limit := cs.EagernessLimit(); !limit.Intersected {
		t.Fatalf("limit not exercised: %+v", limit)
	}
	allocs := testing.AllocsPerRun(100, func() {
		cs.mutex.Lock()
		cs.computeEagernessLimitLocked(nil, cs.localTip)
		cs.mutex.Unlock()
	})
	if allocs > 10 {
		t.Fatalf("unchanged anchor allocated on recomputation: %.0f allocations", allocs)
	}
}

// A peer that delivered a short dead fork and went idle stays live on
// keepalive traffic, so it never ages out. It must not hold the honest peer at
// the limit until the stall recycler removes it: the honest peer is held with
// more than k blocks offered, the idle one has fewer, and upstream's idling
// rule removes the idle one.
func TestLimitOnEagernessIdleDeadForkIsRemovedWhileKeepaliveTouches(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		f.cs.config.StaleTipThreshold = time.Minute
		dead := newTestConnectionId(1)
		honest := newTestConnectionId(2)
		feedStandoff(f.cs, dead, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, dead, "x", 11, 12, sparseSlot)
		markIdle(t, f.cs, dead)
		feedStandoff(f.cs, honest, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, honest, "h", 11, 16, denseSlot)
		hold(t, f.cs, honest)

		// Keepalive pongs arrive every 50s, inside the 60s staleness threshold.
		var got []GenesisDensityDisconnect
		for range 20 {
			time.Sleep(50 * time.Second)
			f.cs.TouchPeerActivity(dead)
			got = append(got, f.evaluate()...)
		}
		require.Len(t, got, 1, "the idle dead fork must be removed exactly once")
		assert.Equal(t, dead, got[0].ConnectionId)
		assert.Equal(t, honest, got[0].DominatingConnectionId)
		assert.False(t, got[0].EagernessStandoff,
			"explicit idling is classified by the provable rule")
	})
}

// A peer whose advertised tip is ahead of what it has delivered is still
// streaming, not idle, and decides nothing against it.
func TestLimitOnEagernessStreamingForkIsNotRemovedByHeldPeer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		slow := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 16, denseSlot)
		feedStandoff(f.cs, slow, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, slow, "s", 11, 11, sparseSlot)
		advanceStreaming(t, f.cs, slow, "s", 12, sparseSlot)
		hold(t, f.cs, held)

		assert.Empty(t, f.evaluate())
	})
}

// An idle peer with more blocks in the Genesis window than the held one is not
// removed: the held fork is provably sparser, and it is the one that goes.
func TestLimitOnEagernessIdleDenserForkIsNotRemovedByHeldPeer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		idle := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, idle, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, idle, "d", 11, 14, denseSlot)
		markIdle(t, f.cs, idle)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "s", 11, 16, func(b uint64) uint64 {
			return sharedSlot(10) + (b-10)*300
		})
		hold(t, f.cs, held)

		got := f.evaluate()
		require.Len(t, got, 1)
		assert.Equal(t, held, got[0].ConnectionId)
		assert.Equal(t, idle, got[0].DominatingConnectionId)
		assert.False(t, got[0].EagernessStandoff, "removed by the provable rule")
	})
}

// A peer that stopped at an older tip on the held peer's own chain is a prefix,
// not a competing fork, so the density disconnector leaves it undecided.
func TestLimitOnEagernessIdlePrefixDoesNotTriggerForkStandoff(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		f.cs.config.StaleTipThreshold = time.Minute
		behind := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, behind, "c", 1, 10, sharedSlot)
		markIdle(t, f.cs, behind)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 16, denseSlot)
		hold(t, f.cs, held)

		for range 20 {
			time.Sleep(50 * time.Second)
			f.cs.TouchPeerActivity(behind)
			assert.Empty(t, f.evaluate())
		}
	})
}

// A peer behind on the held peer's chain that is still streaming toward its
// advertised tip is not idle, and decides nothing.
func TestLimitOnEagernessStreamingPrefixPeerIsNotRemovedByHeldPeer(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		behind := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, behind, "c", 1, 9, sharedSlot)
		advanceStreaming(t, f.cs, behind, "c", 10, sharedSlot)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 16, denseSlot)
		hold(t, f.cs, held)

		assert.Empty(t, f.evaluate())
	})
}

// The idling rule removes an idle peer only for a rival with at least as many
// blocks in the Genesis window. A held fork whose window is still incomplete
// is skipped by the provable comparison, so the idle rule must compare the
// counts itself: here the idle fork has 8 window blocks and the held fork 6,
// spanning 600 of the 1000 window slots.
func TestLimitOnEagernessIdleDenserForkIsKeptWhenHeldWindowIncomplete(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		idle := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, idle, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, idle, "d", 11, 18, denseSlot)
		markIdle(t, f.cs, idle)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "s", 11, 16, sparseSlot)
		hold(t, f.cs, held)

		assert.Empty(t, f.evaluate(),
			"the denser idle fork was removed by a sparser held fork")
	})
}

// The same incomplete-window shape with the counts reversed still removes the
// idle peer: the held fork has at least as many window blocks.
func TestLimitOnEagernessSparserIdleForkIsRemovedWhenHeldWindowIncomplete(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		idle := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, idle, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, idle, "d", 11, 14, sparseSlot)
		markIdle(t, f.cs, idle)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 16, sparseSlot)
		hold(t, f.cs, held)

		got := f.evaluate()
		require.Len(t, got, 1)
		assert.Equal(t, idle, got[0].ConnectionId)
		assert.Equal(t, held, got[0].DominatingConnectionId)
		assert.False(t, got[0].EagernessStandoff,
			"explicit idling is classified by the provable rule")
		assert.Equal(t, uint64(6), got[0].DominatingDensity)
		assert.Equal(t, uint64(4), got[0].MaxDensity)
	})
}

// Equal window counts satisfy "at least as many", so the idle peer goes.
func TestLimitOnEagernessEquallyDenseIdleForkIsRemovedWhenHeldWindowIncomplete(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		idle := newTestConnectionId(1)
		held := newTestConnectionId(2)
		feedStandoff(f.cs, idle, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, idle, "d", 11, 16, denseSlot)
		markIdle(t, f.cs, idle)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 16, sparseSlot)
		hold(t, f.cs, held)

		got := f.evaluate()
		require.Len(t, got, 1)
		assert.Equal(t, idle, got[0].ConnectionId)
		assert.False(t, got[0].EagernessStandoff,
			"explicit idling is classified by the provable rule")
		assert.Equal(t, got[0].DominatingDensity, got[0].MaxDensity)
	})
}

// A connection parked by the catch-up band is waiting for the ledger, not held
// at the Limit on Eagerness, and its paused header was never verified. Its
// fork, here one block deep, must not enter the standoff comparison, though
// the pause still keeps it from being aged out as stale.
func TestCatchUpBandPauseDoesNotEnterEagernessStandoff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newStandoffFixture()
		held := newTestConnectionId(1)
		parked := newTestConnectionId(2)
		feedStandoff(f.cs, held, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, held, "h", 11, 11, denseSlot)
		feedStandoff(f.cs, parked, "c", 1, 10, sharedSlot)
		feedStandoff(f.cs, parked, "p", 11, 11, sparseSlot)
		hold(t, f.cs, held)
		t.Cleanup(f.cs.pauseCatchUpBand(parked))

		assert.Empty(t, f.evaluate(),
			"a catch-up band pause is not a standoff at the limit")
		assert.True(t, f.cs.EagernessPaused(parked),
			"a parked connection is still exempt from the stall recycler")

		time.Sleep(3 * f.cs.config.StaleTipThreshold)
		f.cs.mutex.RLock()
		stale := f.cs.isPeerTipStale(f.cs.peerTips[parked])
		f.cs.mutex.RUnlock()
		assert.False(t, stale,
			"a parked connection sends no tips, so its silence is not staleness")
		f.cs.cleanupStalePeers()
		assert.NotNil(t, f.cs.GetPeerTip(parked),
			"a parked connection is not removed as very stale")
	})
}
