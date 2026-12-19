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

package ledger

import (
	"testing"

	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A slot battle leaves the local chain on the preferred block B. The active
// peer, still mid-reorganisation from the losing block A, rolls back to the
// common ancestor one block below B. The peer offers a chain no longer than
// ours, so Praos never shrinks the selected chain for it: the rollback must
// not be applied, otherwise a header replayed for A extends the shortened
// chain and the node follows the losing block.
func TestHandleEventChainsyncRollbackKeepsPreferredForkTip(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		// peerTip returns the tip the peer advertises with the rollback.
		peerTip func(f *behindPeerFixture) ochainsync.Tip
	}{
		{
			name: "peer still on the losing block at the same height",
			peerTip: func(f *behindPeerFixture) ochainsync.Tip {
				local := f.tipAtDepth(0)
				return ochainsync.Tip{
					Point: ocommon.NewPoint(
						local.Point.Slot,
						testHashBytes("losing-block-a"),
					),
					BlockNumber: local.BlockNumber,
				}
			},
		},
		{
			name: "peer already on the preferred block",
			peerTip: func(f *behindPeerFixture) ochainsync.Tip {
				return f.tipAtDepth(0)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newBehindPeerFixture(t)
			localTip := f.ls.chain.Tip()
			localHeaderTip := f.ls.chain.HeaderTip()

			// The common ancestor is one block below the preferred tip,
			// well inside the security parameter.
			err := f.ls.handleEventChainsyncRollback(
				ChainsyncEvent{
					ConnectionId: f.connId,
					Point:        f.pointAtDepth(1),
					Tip:          tc.peerTip(f),
				},
				nil,
			)
			require.NoError(t, err)

			assert.Equal(
				t,
				localTip,
				f.ls.chain.Tip(),
				"a peer offering no longer a chain must not shrink ours",
			)
			assert.Equal(t, localHeaderTip, f.ls.chain.HeaderTip())
			assert.Equal(t, SyncingChainsyncState, f.ls.chainsyncState)
			f.requireNoResyncEvent(t)
		})
	}
}

// Control: a peer advertising a longer chain than ours still gets its
// rollback applied, so the guard does not stop a real reorganisation.
func TestHandleEventChainsyncRollbackStillAppliedForLongerPeer(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	local := f.tipAtDepth(0)

	err := f.ls.handleEventChainsyncRollback(
		ChainsyncEvent{
			ConnectionId: f.connId,
			Point:        f.pointAtDepth(1),
			Tip: ochainsync.Tip{
				Point: ocommon.NewPoint(
					local.Point.Slot+10,
					testHashBytes("longer-competing-chain-tip"),
				),
				BlockNumber: local.BlockNumber + 1,
			},
		},
		nil,
	)
	require.NoError(t, err)

	assert.Equal(
		t,
		f.pointAtDepth(1),
		f.ls.chain.Tip().Point,
		"a rollback toward a longer peer chain must still be applied",
	)
}
