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
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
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
	cs := NewChainSelector(ChainSelectorConfig{
		GenesisMode:           true,
		SecurityParam:         loeTestK,
		LocalPointBlockNumber: resolve,
	})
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
	require.True(t, cs.updatePeerTipObservedLinked(
		fresh,
		loeTip("c", 30),
		header,
		nil,
		PraosTiebreakerViewFromTip(header, nil, PraosTiebreakerConfigUnknown()),
		deliveredLink{prevHash: loeTip("c", 20).Point.Hash},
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
