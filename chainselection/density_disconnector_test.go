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
	"math/big"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gddFixture drives a Genesis-mode selector with k=40, a configured 120-slot
// window. Peers share a block at slot 10; the window under
// comparison is therefore (10, 130].
type gddFixture struct {
	cs          *ChainSelector
	mu          sync.Mutex
	disconnects []GenesisDensityDisconnect
}

func newGDDFixture(t *testing.T, genesis bool) *gddFixture {
	t.Helper()
	return newGDDFixtureWindow(t, genesis, 120)
}

// newGDDFixtureWindow is newGDDFixture with an explicit GenesisWindowSlots;
// zero leaves it unset.
func newGDDFixtureWindow(
	t *testing.T,
	genesis bool,
	windowSlots uint64,
) *gddFixture {
	t.Helper()
	f := &gddFixture{}
	f.cs = NewChainSelector(ChainSelectorConfig{
		GenesisMode:        genesis,
		SecurityParam:      40,
		GenesisWindowSlots: windowSlots,
		OnGenesisDensityDisconnect: func(d GenesisDensityDisconnect) {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.disconnects = append(f.disconnects, d)
		},
	})
	return f
}

// evaluate runs one selector evaluation after the rate-limit interval has
// elapsed. Header delivery can itself trigger an evaluation, which would
// otherwise leave the explicit one inside the interval.
func (f *gddFixture) evaluate() {
	time.Sleep(2 * GenesisDensityEvaluationInterval)
	f.cs.EvaluateAndSwitch()
}

func (f *gddFixture) disconnected() []ouroboros.ConnectionId {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]ouroboros.ConnectionId, 0, len(f.disconnects))
	for _, d := range f.disconnects {
		out = append(out, d.ConnectionId)
	}
	return out
}

// deliver feeds one delivered header per slot to a peer. Block numbers count
// up from the peer's previous header so the plausibility checks accept the
// sequence. advertisedSlot is the slot of the tip the peer advertises; 0 means
// a tip far beyond anything delivered, which also keeps the selector from
// leaving Genesis mode on the first headers.
func (f *gddFixture) deliver(
	t *testing.T,
	connId ouroboros.ConnectionId,
	advertisedSlot uint64,
	slots ...uint64,
) {
	t.Helper()
	for _, slot := range slots {
		var block uint64 = 1
		if pt := f.cs.peerTips[connId]; pt != nil {
			block = pt.ObservedTip.BlockNumber + 1
		}
		obs := genesisTip(slot, fmt.Sprintf("h%d", slot), block)
		if advertisedSlot == 0 {
			advertisedSlot = 1_000_000
		}
		adv := genesisTip(advertisedSlot, "adv", block+1)
		require.True(t, f.cs.updatePeerTipObserved(connId, adv, obs, nil))
	}
}

// intersectSession registers a peer the way a new chainsync session does: the
// MsgRollBackward to the point FindIntersect agreed on, before any header.
func intersectSession(
	cs *ChainSelector,
	connId ouroboros.ConnectionId,
	intersection ochainsync.Tip,
	advertised ochainsync.Tip,
) {
	cs.HandlePeerRollbackEvent(event.NewEvent(
		PeerRollbackEventType,
		PeerRollbackEvent{
			ConnectionId: connId,
			Point:        intersection.Point,
			Tip:          advertised,
		},
	))
}

// deliverFrom feeds one header per slot starting at block number first, each
// naming the previous one as its parent and the first naming parent.
func (f *gddFixture) deliverFrom(
	t *testing.T,
	connId ouroboros.ConnectionId,
	parent ochainsync.Tip,
	slots ...uint64,
) {
	t.Helper()
	first := parent.BlockNumber + 1
	adv := genesisTip(1_000_000, "adv", first+uint64(len(slots)))
	prevHash := parent.Point.Hash
	for i, slot := range slots {
		obs := genesisTip(slot, fmt.Sprintf("h%d", slot), first+uint64(i))
		require.True(t, f.cs.updatePeerTipObservedLinked(
			connId,
			adv,
			obs,
			nil,
			PraosTiebreakerViewFromTip(
				obs,
				nil,
				PraosTiebreakerConfigUnknown(),
			),
			deliveredLink{prevHash: prevHash},
		))
		prevHash = obs.Point.Hash
	}
}

func slotRange(from, to uint64) []uint64 {
	out := make([]uint64, 0, to-from+1)
	for s := from; s <= to; s++ {
		out = append(out, s)
	}
	return out
}

func TestGDDDisconnectsProvablySparserPeer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, sparse := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		// Sparse peer: 2 blocks in (10,130], head past the window end, so its
		// window is complete and cannot gain density. Its blocks sit after the
		// dense peer's, so the intersection stays at slot 10.
		f.deliver(t, sparse, 0, 10, 60, 100, 200)

		f.evaluate()

		assert.Equal(t, []ouroboros.ConnectionId{sparse}, f.disconnected())
	})
}

// Forks that branch exactly where each peer's chainsync session intersected
// share no delivered header. The intersection still anchors both candidate
// fragments, so the sparser fork is provably sparser.
func TestGDDDisconnectsSparserForkBranchingAtSessionIntersection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, sparse := corrConn(1), corrConn(2)
		intersection := genesisTip(10, "h10", 10)
		advertised := genesisTip(1_000_000, "adv", 1_000)
		intersectSession(f.cs, dense, intersection, advertised)
		intersectSession(f.cs, sparse, intersection, advertised)
		f.deliverFrom(t, dense, intersection, slotRange(11, 50)...)
		f.deliverFrom(t, sparse, intersection, 60, 100, 200)

		f.evaluate()

		assert.Equal(t, []ouroboros.ConnectionId{sparse}, f.disconnected())
	})
}

// The session intersection is placed one block below the first header, so it
// anchors the frontier only when that header names it as its parent. A header
// whose parent was withheld from selection, or a boundary block that repeats
// its parent's block number, would misnumber it.
func TestSessionAnchorRequiresFirstHeaderToNameIt(t *testing.T) {
	t.Parallel()
	intersection := genesisTip(10, "h10", 10)
	tests := []struct {
		name      string
		observed  ochainsync.Tip
		link      deliveredLink
		wantBase  uint64
		wantFirst string
	}{
		{
			name:      "child",
			observed:  genesisTip(11, "h11", 11),
			link:      deliveredLink{prevHash: []byte("h10")},
			wantBase:  10,
			wantFirst: "h10",
		},
		{
			name:      "grandchild",
			observed:  genesisTip(12, "h12", 12),
			link:      deliveredLink{prevHash: []byte("h11")},
			wantBase:  12,
			wantFirst: "h12",
		},
		{
			name:     "boundary",
			observed: genesisTip(11, "ebb", 10),
			link: deliveredLink{
				prevHash: []byte("h10"),
				boundary: true,
			},
			wantBase:  10,
			wantFirst: "ebb",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				f := newGDDFixture(t, true)
				conn := corrConn(1)
				advertised := genesisTip(1_000_000, "adv", 1_000)
				intersectSession(f.cs, conn, intersection, advertised)
				require.True(t, f.cs.updatePeerTipObservedLinked(
					conn,
					advertised,
					tc.observed,
					nil,
					PraosTiebreakerViewFromTip(
						tc.observed,
						nil,
						PraosTiebreakerConfigUnknown(),
					),
					tc.link,
				))
				f.cs.mutex.RLock()
				defer f.cs.mutex.RUnlock()
				peerTip := f.cs.peerTips[conn]
				require.NotNil(t, peerTip)
				require.NotEmpty(t, peerTip.observedPoints)
				assert.Equal(t, tc.wantBase, peerTip.observedPointBaseBlock)
				assert.Equal(
					t,
					tc.wantFirst,
					string(peerTip.observedPoints[0].Hash),
				)
			})
		})
	}
}

// A rollback of a tracked peer past its retained frontier empties it, and the
// rollback point anchors the frontier the next header starts.
func TestSessionAnchorAfterTrackedRollbackOutsideFrontier(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		conn := corrConn(1)
		intersection := genesisTip(10, "h10", 10)
		advertised := genesisTip(1_000_000, "adv", 1_000)
		intersectSession(f.cs, conn, intersection, advertised)
		f.deliverFrom(t, conn, intersection, slotRange(11, 20)...)

		rollback := genesisTip(5, "h5", 5)
		intersectSession(f.cs, conn, rollback, advertised)
		f.deliverFrom(t, conn, rollback, 6)

		f.cs.mutex.RLock()
		defer f.cs.mutex.RUnlock()
		peerTip := f.cs.peerTips[conn]
		require.NotNil(t, peerTip)
		require.Len(t, peerTip.observedPoints, 2)
		assert.Equal(t, uint64(5), peerTip.observedPointBaseBlock)
		assert.Equal(t, "h5", string(peerTip.observedPoints[0].Hash))
		assert.Equal(t, "h6", string(peerTip.observedPoints[1].Hash))
	})
}

// The origin carries no hash, so a session that intersects there has no
// anchor and its frontier starts at the first delivered header.
func TestSessionAnchorSkipsOrigin(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		conn := corrConn(1)
		advertised := genesisTip(1_000_000, "adv", 1_000)
		intersectSession(f.cs, conn, ochainsync.Tip{}, advertised)
		f.cs.mutex.RLock()
		peerTip := f.cs.peerTips[conn]
		require.NotNil(t, peerTip)
		assert.False(t, peerTip.sessionAnchorSet)
		f.cs.mutex.RUnlock()

		f.deliverFrom(t, conn, genesisTip(0, "genesis", 0), 1)

		f.cs.mutex.RLock()
		defer f.cs.mutex.RUnlock()
		require.Len(t, peerTip.observedPoints, 1)
		assert.Equal(t, uint64(1), peerTip.observedPointBaseBlock)
		assert.Equal(t, "h1", string(peerTip.observedPoints[0].Hash))
	})
}

func TestGDDKeepsPeerWithIncompleteWindow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, slow := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		// One block in the window so far, but its head (60) is short of the
		// window end (130) and it advertises a tip far ahead: up to 70 more blocks
		// may still arrive, so it is not provably sparser than 40.
		f.deliver(t, slow, 0, 10, 60)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

// A peer whose window is incomplete is only disconnected for a rival offering
// more than k headers after the intersection, as in ouroboros-consensus
// densityDisconnect. Here the slow peer can gain at most 5 more blocks before
// the window end (130), so the dense peer's 40 exceed its upper bound of 6,
// but 40 headers is not more than k=40.
func TestGDDKeepsIncompletePeerAgainstRivalWithinK(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, slow := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		f.deliver(t, slow, 0, 10, 125)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

func TestGDDDisconnectsIncompletePeerAgainstRivalBeyondK(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, slow := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 51)...)...)
		f.deliver(t, slow, 0, 10, 125)

		f.evaluate()

		assert.Equal(t, []ouroboros.ConnectionId{slow}, f.disconnected())
	})
}

// Without a configured window the selector falls back to 3k slots, not 3k/f.
// At k=40 that window averages 6 honest blocks, so a peer on an honest short
// fork can show a complete window of 1 block against a rival's 2. Only a real
// Genesis window makes that comparison meaningful.
func TestGDDInactiveWithoutConfiguredWindow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixtureWindow(t, true, 0)
		rival, peer := corrConn(1), corrConn(2)
		f.deliver(t, rival, 0, 10, 11, 12)
		// 1 block in (10,130], head past the window end: complete.
		f.deliver(t, peer, 0, 10, 60, 200)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

// The same 1-versus-2 shape over a full 3k/f window, where the peer's head
// genuinely passes the window end, is upstream's lb0 == ub0 case and still
// disconnects.
func TestGDDDisconnectsCompleteSparsePeerOverGenesisWindow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		window := GenesisWindowSlotsForParams(40, big.NewRat(1, 20))
		require.Equal(t, uint64(2400), window)
		f := newGDDFixtureWindow(t, true, window)
		rival, peer := corrConn(1), corrConn(2)
		f.deliver(t, rival, 0, 10, 11, 12)
		// 1 block in (10,2410], head past the window end: complete.
		f.deliver(t, peer, 0, 10, 60, 2500)

		f.evaluate()

		assert.Equal(t, []ouroboros.ConnectionId{peer}, f.disconnected())
	})
}

// A window derived without k or without a positive f is no Genesis window,
// so a selector configured from it reports nothing even for a complete
// sparse peer that a configured window would disconnect.
func TestGDDInactiveWithoutGenesisParams(t *testing.T) {
	t.Parallel()
	for name, window := range map[string]uint64{
		"zero k":     GenesisWindowSlotsForParams(0, big.NewRat(1, 20)),
		"nil f":      GenesisWindowSlotsForParams(40, nil),
		"zero f":     GenesisWindowSlotsForParams(40, new(big.Rat)),
		"negative f": GenesisWindowSlotsForParams(40, big.NewRat(-1, 20)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				f := newGDDFixtureWindow(t, true, window)
				dense, sparse := corrConn(1), corrConn(2)
				f.deliver(
					t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...,
				)
				// 2 blocks, head past any window up to 6990 slots: complete.
				f.deliver(t, sparse, 0, 10, 60, 100, 7000)

				f.evaluate()

				assert.Empty(t, f.disconnected())
			})
		})
	}
}

func TestGDDNeverDisconnectsLastPeer(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		only := corrConn(1)
		f.deliver(t, only, 0, 10, 60, 100, 200)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

func TestGDDKeepsLaggingPeerOnSameChain(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		ahead, behind := corrConn(1), corrConn(2)
		f.deliver(t, ahead, 0, append([]uint64{1000}, slotRange(1001, 1040)...)...)
		// The lagging peer is a strict prefix of the other chain and sits at its
		// own tip (it advertises its head): it forks nowhere, so although it can
		// gain no further density it must not be treated as sparse.
		f.deliver(t, behind, 1002, 1000, 1001, 1002)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

func TestGDDInactiveOutsideGenesisMode(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, false)
		dense, sparse := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		f.deliver(t, sparse, 0, 10, 60, 100, 200)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

func TestGDDReportsEachPeerOnce(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, sparse := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		f.deliver(t, sparse, 0, 10, 60, 100, 200)

		f.evaluate()
		f.evaluate()

		assert.Len(t, f.disconnected(), 1)
	})
}

// Evaluation is rate limited: a peer that becomes provably sparser inside the
// rate-limit interval is only reported once the interval has elapsed.
func TestGDDEvaluationIsRateLimited(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, late := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{10}, slotRange(11, 50)...)...)
		f.deliver(t, late, 0, 10, 60)

		// First evaluation runs (late is undecidable) and starts the interval.
		f.cs.EvaluateAndSwitch()
		require.Empty(t, f.disconnected())

		// late's window completes; the interval has not elapsed.
		f.deliver(t, late, 0, 200)
		time.Sleep(GenesisDensityEvaluationInterval / 2)
		f.cs.EvaluateAndSwitch()
		assert.Empty(t, f.disconnected(), "evaluated again inside the interval")

		time.Sleep(GenesisDensityEvaluationInterval)
		f.cs.EvaluateAndSwitch()
		assert.Equal(t, []ouroboros.ConnectionId{late}, f.disconnected())
	})
}

// A peer that has delivered everything up to its advertised tip is not
// thereby complete: its tip can still move forward. Treating it as unable to
// gain density would let any denser fork, honest or fabricated ahead of
// local ledger verification, disconnect honest peers sitting at their own
// tip on a short fork.
func TestGDDKeepsPeerAtAdvertisedTipOnShortFork(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		dense, waiting := corrConn(1), corrConn(2)
		f.deliver(t, dense, 0, append([]uint64{1000}, slotRange(1001, 1040)...)...)
		// One block in (1000,1120], at its advertised tip (1050), but no
		// MsgAwaitReply has arrived. Slots start at 1000 so the advertised tip does
		// not end Genesis mode.
		f.deliver(t, waiting, 1050, 1000, 1050)

		f.evaluate()

		assert.Empty(t, f.disconnected())
	})
}

func TestGDDUsesIdlingBoundOnlyAfterAwaitReply(t *testing.T) {
	t.Parallel()

	t.Run("advertised tip equality is not idling", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			f := newGDDFixture(t, true)
			dense, waiting := corrConn(1), corrConn(2)
			f.deliver(
				t,
				dense,
				0,
				append([]uint64{1000}, slotRange(1001, 1041)...)...,
			)
			f.deliver(t, waiting, 1050, 1000, 1050)
			f.cs.peerTips[waiting].Tip = cloneObservedTip(
				f.cs.peerTips[waiting].ObservedTip,
			)

			f.evaluate()

			assert.Empty(t, f.disconnected())
		})
	})

	t.Run("await reply proves the lower bound", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			f := newGDDFixture(t, true)
			dense, idling := corrConn(1), corrConn(2)
			f.deliver(
				t,
				dense,
				0,
				append([]uint64{1000}, slotRange(1001, 1041)...)...,
			)
			f.deliver(t, idling, 1050, 1000, 1050)
			point := f.cs.GetPeerTip(idling).ObservedTip.Point
			f.cs.SetPeerIdling(idling, point)

			f.evaluate()

			assert.Equal(t, []ouroboros.ConnectionId{idling}, f.disconnected())
		})
	})
}

func TestPeerIdlingTracksAwaitReplyFrontier(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		peer := corrConn(1)
		f.deliver(t, peer, 0, 10)
		point10 := f.cs.GetPeerTip(peer).ObservedTip.Point
		f.cs.SetPeerIdling(peer, point10)
		require.True(t, f.cs.peerTips[peer].isIdling())

		f.deliver(t, peer, 0, 11)
		require.False(t, f.cs.peerTips[peer].isIdling())

		// A delayed AwaitReply notification for the old frontier cannot mark the
		// advanced peer idle.
		f.cs.SetPeerIdling(peer, point10)
		assert.False(t, f.cs.peerTips[peer].isIdling())

		point11 := f.cs.GetPeerTip(peer).ObservedTip.Point
		f.cs.SetPeerIdling(peer, point11)
		require.True(t, f.cs.peerTips[peer].isIdling())
		f.cs.peerTips[peer].ApplyRollback(point10, genesisTip(20, "adv", 20))
		assert.False(t, f.cs.peerTips[peer].isIdling())
	})
}

func TestDensityCandidatesAreInCanonicalOrder(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newGDDFixture(t, true)
		x, y, z := corrConn(1), corrConn(2), corrConn(3)
		for _, connId := range []ouroboros.ConnectionId{z, x, y} {
			f.deliver(t, connId, 0, 1000)
		}

		want := []ouroboros.ConnectionId{x, y, z}
		for range 32 {
			f.cs.mutex.Lock()
			candidates := f.cs.densityCandidatesLocked()
			f.cs.mutex.Unlock()
			got := make([]ouroboros.ConnectionId, 0, len(candidates))
			for _, candidate := range candidates {
				got = append(got, candidate.connId)
			}
			assert.Equal(t, want, got)
		}
	})
}

// Density is compared at each pair's own intersection, so "sparser than"
// is not transitive: X loses to Y and Z at slot 1000, while Z beats Y at their
// later fork (1010). Every peer then has a rival in the same pass, and a pass
// that let an already-reported peer serve as a rival would disconnect all
// three.
func TestGDDKeepsOnePeerWhenDensityIsCyclic(t *testing.T) {
	t.Parallel()
	orders := [][]int{
		{0, 1, 2}, {0, 2, 1}, {1, 0, 2},
		{1, 2, 0}, {2, 0, 1}, {2, 1, 0},
	}
	for _, order := range orders {
		t.Run(fmt.Sprint(order), func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				f := newGDDFixture(t, true)
				x, y, z := corrConn(1), corrConn(2), corrConn(3)
				shared := slotRange(1001, 1010)
				feeds := []func(){
					func() {
						f.deliver(t, x, 0,
							append([]uint64{1000}, slotRange(1101, 1120)...)...)
					},
					func() {
						yslots := append([]uint64{1000}, shared...)
						yslots = append(yslots, slotRange(1011, 1021)...)
						f.deliver(t, y, 0, append(yslots, 1200)...)
					},
					func() {
						zslots := append([]uint64{1000}, shared...)
						zslots = append(zslots, slotRange(1031, 1039)...)
						f.deliver(t, z, 0,
							append(zslots, slotRange(1121, 1130)...)...)
					},
				}
				for _, index := range order {
					feeds[index]()
				}

				f.evaluate()

				assert.Equal(t, []ouroboros.ConnectionId{x, y}, f.disconnected())
				assert.NotContains(t, f.disconnected(), z)
			})
		})
	}
}
