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
	"testing"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A tracked peer that rolls back to a point outside its delivered-header
// history, and whose block number the local chain cannot supply, has an
// unknown delivered frontier, not a frontier at block 0. Its advertised tip
// still bounds what it can deliver, so it is selectable exactly when that tip
// is within k of the local tip.
func TestTrackedPeerRollbackToUnknownBlockIsNotImplausiblyBehind(t *testing.T) {
	t.Parallel()
	const k = 10
	const localBlock = 1000
	for _, tc := range []struct {
		name       string
		advertised uint64
		selectable bool
	}{
		{"advertised far ahead", 5000, true},
		{"advertised exactly k behind", localBlock - k, true},
		{"advertised far behind", localBlock - k - 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cs := NewChainSelector(ChainSelectorConfig{SecurityParam: k})
			local := ochainsync.Tip{
				Point:       ocommon.Point{Slot: localBlock, Hash: []byte("local")},
				BlockNumber: localBlock,
			}
			cs.SetLocalTip(local)
			conn := newTestConnectionId(1)
			require.True(t, cs.UpdatePeerTip(conn, local, nil))

			cs.HandlePeerRollbackEvent(newRollbackEvent(
				conn,
				ocommon.Point{Slot: 990, Hash: []byte("queued-header")},
				ochainsync.Tip{
					Point:       ocommon.Point{Slot: 9000, Hash: []byte("network")},
					BlockNumber: tc.advertised,
				},
			))

			require.False(t, cs.peerTips[conn].AwaitingFirstHeader())
			require.Equal(t, uint64(0), cs.peerTips[conn].SelectionTip().BlockNumber)
			best := cs.SelectBestChain()
			if tc.selectable {
				require.NotNil(t, best, "unknown frontier must not read as block 0")
				assert.Equal(t, conn, *best)
			} else {
				assert.Nil(t, best)
			}
		})
	}
}

// The exemption covers only an unknown block number. A rollback whose block
// number the local chain resolves, and a header delivered after the rollback,
// each give the peer a real frontier that is measured against k again.
func TestTrackedPeerKnownFrontierFarBehindStaysUnselectable(t *testing.T) {
	t.Parallel()
	const k = 10
	const localBlock = 1000
	rollbackTo := ocommon.Point{Slot: 990, Hash: []byte("resolved")}
	advertised := ochainsync.Tip{
		Point:       ocommon.Point{Slot: 9000, Hash: []byte("network")},
		BlockNumber: 5000,
	}
	newSelector := func(
		resolve func(ocommon.Point) (uint64, bool),
	) (*ChainSelector, ochainsync.Tip) {
		cs := NewChainSelector(ChainSelectorConfig{
			SecurityParam:         k,
			LocalPointBlockNumber: resolve,
		})
		local := ochainsync.Tip{
			Point:       ocommon.Point{Slot: localBlock, Hash: []byte("local")},
			BlockNumber: localBlock,
		}
		cs.SetLocalTip(local)
		return cs, local
	}

	t.Run("rollback point resolved to a block far behind", func(t *testing.T) {
		t.Parallel()
		cs, local := newSelector(func(ocommon.Point) (uint64, bool) {
			return 3, true
		})
		conn := newTestConnectionId(1)
		require.True(t, cs.UpdatePeerTip(conn, local, nil))
		cs.HandlePeerRollbackEvent(newRollbackEvent(conn, rollbackTo, advertised))
		require.Equal(t, uint64(3), cs.peerTips[conn].SelectionTip().BlockNumber)
		assert.Nil(t, cs.SelectBestChain())
	})

	t.Run("header delivered after the rollback far behind", func(t *testing.T) {
		t.Parallel()
		cs, local := newSelector(nil)
		conn := newTestConnectionId(1)
		require.True(t, cs.UpdatePeerTip(conn, local, nil))
		cs.HandlePeerRollbackEvent(newRollbackEvent(conn, rollbackTo, advertised))
		require.NotNil(t, cs.SelectBestChain())
		require.True(t, cs.updatePeerTipObserved(
			conn, advertised, ochainsync.Tip{
				Point:       ocommon.Point{Slot: 100, Hash: []byte("far-behind")},
				BlockNumber: 20,
			}, nil,
		))
		assert.Nil(t, cs.SelectBestChain())
	})
}

// Repeating a rollback to the same unresolved point must not turn its unknown
// block number into a delivered frontier at block 0: the peer stays measured
// by its advertised tip rather than being skipped as implausibly behind.
func TestRepeatedRollbackToUnknownBlockKeepsFrontierUnknown(t *testing.T) {
	t.Parallel()
	const k = 10
	const localBlock = 1000
	cs := NewChainSelector(ChainSelectorConfig{SecurityParam: k})
	local := ochainsync.Tip{
		Point:       ocommon.Point{Slot: localBlock, Hash: []byte("local")},
		BlockNumber: localBlock,
	}
	cs.SetLocalTip(local)
	conn := newTestConnectionId(1)
	require.True(t, cs.UpdatePeerTip(conn, local, nil))
	point := ocommon.Point{Slot: 990, Hash: []byte("queued-header")}
	advertised := ochainsync.Tip{
		Point:       ocommon.Point{Slot: 9000, Hash: []byte("network")},
		BlockNumber: 5000,
	}

	for range 2 {
		cs.HandlePeerRollbackEvent(newRollbackEvent(conn, point, advertised))
		require.True(t, cs.peerTips[conn].frontierUnknown())
		require.Equal(t, uint64(0), cs.peerTips[conn].SelectionTip().BlockNumber)
		best := cs.SelectBestChain()
		require.NotNil(t, best, "unknown frontier must not read as block 0")
		assert.Equal(t, conn, *best)
	}
}

// An incumbent whose frontier is unknown after a rollback has no delivered
// head to micro-fork from, so a peer with a real delivered frontier must be
// able to take the pipeline from it.
func TestUnknownFrontierIncumbentDoesNotPinOutDeliveredChallenger(
	t *testing.T,
) {
	t.Parallel()
	const k = 10
	cs := NewChainSelector(ChainSelectorConfig{
		SecurityParam:             k,
		DisableEventSubscriptions: true,
	})
	local := ochainsync.Tip{
		Point:       ocommon.Point{Slot: 1, Hash: []byte("local")},
		BlockNumber: 1,
	}
	cs.SetLocalTip(local)
	rollbackConn := newTestConnectionId(1)
	deliveredConn := newTestConnectionId(2)
	require.True(t, cs.UpdatePeerTip(rollbackConn, local, nil))
	cs.HandlePeerRollbackEvent(newRollbackEvent(
		rollbackConn,
		ocommon.Point{Slot: 1, Hash: []byte("unresolved")},
		ochainsync.Tip{
			Point:       ocommon.Point{Slot: 4, Hash: []byte("advertised")},
			BlockNumber: 4,
		},
	))
	incumbent := cs.GetPeerTip(rollbackConn)
	require.NotNil(t, incumbent)
	require.False(t, incumbent.awaitingFirstHeader)
	require.True(t, incumbent.frontierUnknown())
	best := cs.GetBestPeer()
	require.NotNil(t, best)
	require.Equal(t, rollbackConn, *best)

	require.True(t, cs.UpdatePeerTip(
		deliveredConn,
		ochainsync.Tip{
			Point:       ocommon.Point{Slot: 2, Hash: []byte("delivered")},
			BlockNumber: 2,
		},
		nil,
	))
	cs.EvaluateAndSwitch()

	best = cs.GetBestPeer()
	require.NotNil(t, best)
	assert.Equal(t, deliveredConn, *best)
}
