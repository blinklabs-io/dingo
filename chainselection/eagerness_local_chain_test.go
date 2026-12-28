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
	"bytes"
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loeLocalChain resolves the "c" chain of loeTip up to tip as the node's own
// chain, the way the ledger's primary chain lookup does.
func loeLocalChain(tip uint64) func(ocommon.Point) (uint64, bool) {
	return func(point ocommon.Point) (uint64, bool) {
		if !bytes.HasPrefix(point.Hash, []byte("c")) {
			return 0, false
		}
		block, err := strconv.ParseUint(string(point.Hash[1:]), 10, 64)
		if err != nil || block > tip || point.Slot != block*100 {
			return 0, false
		}
		return block, true
	}
}

// newLoELocalChainScenario leaves peer behind with a window ending at block
// 16 of the local chain, and peer fresh re-intersected at the local tip,
// block 20, holding that point and the header after it. The two windows share no
// point. The saved anchor is set to block 10 directly: in the field it froze
// there because some pair among many candidates kept sharing no point, which
// a two-peer test cannot hold for every intermediate step.
func newLoELocalChainScenario(
	t *testing.T,
	resolve func(ocommon.Point) (uint64, bool),
) (*ChainSelector, ouroboros.ConnectionId) {
	t.Helper()
	return newLoELocalChainScenarioWith(t, ChainSelectorConfig{
		LocalPointBlockNumber: resolve,
	}, true)
}

// newLoELocalChainScenarioWith builds the scenario on cfg. Without linked the
// fresh peer's header does not name its parent, so its window holds only
// block 21, above the local tip.
func newLoELocalChainScenarioWith(
	t *testing.T,
	cfg ChainSelectorConfig,
	linked bool,
) (*ChainSelector, ouroboros.ConnectionId) {
	t.Helper()
	cfg.GenesisMode = true
	cfg.SecurityParam = loeTestK
	cs := NewChainSelector(cfg)
	behind := newTestConnectionId(1)
	fresh := newTestConnectionId(2)
	feedLoEChain(cs, behind, "c", 1, 16)
	cs.SetLocalTip(loeTip("c", 20))
	cs.HandlePeerRollbackEvent(event.NewEvent(
		PeerRollbackEventType,
		PeerRollbackEvent{
			ConnectionId: fresh,
			Point:        loeTip("c", 20).Point,
			Tip:          loeTip("c", 30),
		},
	))
	header := loeTip("c", 21)
	var link deliveredLink
	if linked {
		link.prevHash = loeTip("c", 20).Point.Hash
	}
	require.True(t, cs.updatePeerTipObservedLinked(
		fresh,
		loeTip("c", 30),
		header,
		nil,
		PraosTiebreakerViewFromTip(header, nil, PraosTiebreakerConfigUnknown()),
		link,
	))
	anchor := loeTip("c", 10)
	cs.setEagernessAnchor(&eagernessAnchor{
		point:       anchor.Point,
		blockNumber: anchor.BlockNumber,
	})
	return cs, fresh
}

// A peer a few blocks behind on the local chain and a peer re-intersected at
// the local tip are on one chain even when their bounded windows share no
// point: the reference node's candidate fragments both run back to the
// immutable tip along the local chain, so they intersect at the head of the
// one behind. The limit must be k past that point, not k past the last point
// the windows happened to share, which the local chain has outgrown and which
// would hold the next block indefinitely.
func TestLimitOnEagernessJoinsWindowsThroughLocalChain(t *testing.T) {
	t.Parallel()
	cs, fresh := newLoELocalChainScenario(t, loeLocalChain(20))

	assert.True(t, cs.withinEagernessLimit(fresh, 21, nil),
		"the header after the local tip was held although every candidate "+
			"is on the local chain")
	assert.True(t, cs.withinEagernessLimit(fresh, 16+loeTestK, nil))
	assert.False(t, cs.withinEagernessLimit(fresh, 16+loeTestK+1, nil),
		"the limit is k past the head of the peer behind")
}

// Without a way to resolve points on the local chain, windows that share no
// point are not known to be on one chain, and the limit keeps its fallback.
func TestLimitOnEagernessDisjointWindowsWithoutLocalChainKeepFallback(
	t *testing.T,
) {
	t.Parallel()
	cs, fresh := newLoELocalChainScenario(t, nil)

	assert.False(t, cs.withinEagernessLimit(fresh, 21, nil))
}

// A window whose head is off the local chain is a fork, not a peer behind,
// so it still holds the limit.
func TestLimitOnEagernessForkHeadOffLocalChainHolds(t *testing.T) {
	t.Parallel()
	cs, fresh := newLoELocalChainScenario(t, loeLocalChain(15))

	assert.False(t, cs.withinEagernessLimit(fresh, 21, nil))
}

// The local-chain lookup also answers for queued headers above the applied
// tip, which a later queue can replace without the applied tip changing. Only
// answers at or below the applied tip may join windows.
func TestLimitOnEagernessIgnoresLocalChainAnswersAboveTip(t *testing.T) {
	t.Parallel()
	cs, fresh := newLoELocalChainScenarioWith(t, ChainSelectorConfig{
		LocalPointBlockNumber: loeLocalChain(21),
	}, false)

	assert.False(t, cs.withinEagernessLimit(fresh, 21, nil),
		"a window joined only through a point above the applied tip")
}

// The lookups read the ledger, so they must not run while a header-crypto
// generation is pinned: a slow lookup would hold back the generation's
// publication.
func TestLimitOnEagernessLooksUpWithoutGenerationPin(t *testing.T) {
	t.Parallel()
	var pinned, lookups, pinnedLookups atomic.Int32
	resolve := loeLocalChain(20)
	cs, fresh := newLoELocalChainScenarioWith(t, ChainSelectorConfig{
		CurrentHeaderCryptoVerificationGeneration: func() uint64 { return 1 },
		PinHeaderCryptoVerificationGeneration: func(uint64) (func(), bool) {
			pinned.Add(1)
			return func() { pinned.Add(-1) }, true
		},
		LocalPointBlockNumber: func(point ocommon.Point) (uint64, bool) {
			lookups.Add(1)
			if pinned.Load() != 0 {
				pinnedLookups.Add(1)
			}
			return resolve(point)
		},
	}, true)

	assert.True(t, cs.withinEagernessLimit(fresh, 21, nil))
	assert.Positive(t, lookups.Load())
	assert.Zero(t, pinnedLookups.Load(),
		"a local-chain lookup ran with a generation pinned")
}

// A cache that has never seen a tip must still record answers: the local tip
// is the origin until the first one is set.
func TestLocalChainJoinsAtOriginTip(t *testing.T) {
	t.Parallel()
	var joins localChainJoins
	var origin ochainsync.Tip
	point := loeTip("c", 0).Point

	_, ok := joins.lookup(point, origin)
	assert.False(t, ok)
	wanted := joins.takeWanted(origin.Point)
	require.Len(t, wanted, 1)
	joins.record(origin.Point, wanted, []uint64{0}, []bool{true})
	number, ok := joins.lookup(point, origin)
	assert.True(t, ok, "a lookup answered at block 0 was dropped")
	assert.Zero(t, number)
}

// A lookup that fails, as a storage read error does, is retried once its
// answer expires, so a transient failure does not hold the limit for as long
// as the tip stays put.
func TestLimitOnEagernessRetriesFailedLocalChainLookup(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var failing atomic.Bool
		failing.Store(true)
		resolve := loeLocalChain(20)
		cs, fresh := newLoELocalChainScenarioWith(t, ChainSelectorConfig{
			LocalPointBlockNumber: func(point ocommon.Point) (uint64, bool) {
				if failing.Load() {
					return 0, false
				}
				return resolve(point)
			},
		}, true)

		require.False(t, cs.withinEagernessLimit(fresh, 21, nil))
		failing.Store(false)
		time.Sleep(localJoinRetryAfter)
		assert.True(t, cs.withinEagernessLimit(fresh, 21, nil),
			"a failed lookup was never retried at the same tip")
	})
}

// Answers looked up for one applied tip are not used to measure once the
// applied tip has moved during the lookups: the captured tip may no longer be
// on the local chain.
func TestLimitOnEagernessRemeasuresOnlyAtTheSameAppliedTip(t *testing.T) {
	t.Parallel()
	cs, fresh := newLoELocalChainScenario(t, loeLocalChain(20))
	var reads atomic.Int32
	appliedTip := func() ochainsync.Tip {
		if reads.Add(1) == 1 {
			return loeTip("c", 20)
		}
		return loeTip("x", 20)
	}

	assert.False(t, cs.withinEagernessLimit(fresh, 21, appliedTip),
		"the limit was measured from an applied tip that had moved")
}

// A cancelled wait looks nothing up.
func TestLimitOnEagernessCancelledWaitSkipsLookups(t *testing.T) {
	t.Parallel()
	var lookups atomic.Int32
	resolve := loeLocalChain(20)
	cs, fresh := newLoELocalChainScenario(t, func(
		point ocommon.Point,
	) (uint64, bool) {
		lookups.Add(1)
		return resolve(point)
	})
	lookups.Store(0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	within, tracked := cs.eagernessAdmissionStatus(ctx, fresh, 21, nil)
	assert.True(t, tracked)
	assert.False(t, within)
	assert.Zero(t, lookups.Load())
}
