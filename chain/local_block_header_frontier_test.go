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

package chain_test

import (
	"context"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestAddLocalBlockIfHeaderCurrentFrontier pins the adoption-time frontier
// recheck: a local block extending the selected tip is admitted while at most
// one verified peer header (a block in flight, at or before the local block's
// slot) is queued past the tip, and refused once the frontier is further
// ahead or its slot has not been reached.
func TestAddLocalBlockIfHeaderCurrentFrontier(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		headers    []*MockBlock
		localSlot  uint64
		wantAdmit  bool
		wantQueued int
	}{
		{"no header queued", nil, 61, true, 0},
		{"one block in flight", testBlocks[3:4], 61, true, 0},
		{"one block in flight at the local slot", testBlocks[3:4], 60, true, 0},
		{"two blocks in flight", testBlocks[3:5], 61, false, 2},
		{"in-flight header slot not reached", testBlocks[3:4], 59, false, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cm, err := chain.NewManager(context.Background(), nil, nil)
			require.NoError(t, err)
			c := cm.PrimaryChain()
			for _, b := range testBlocks[:3] {
				require.NoError(t, c.AddBlock(context.Background(), b, nil))
			}
			for _, h := range tc.headers {
				require.NoError(
					t,
					c.AddVerifiedBlockHeader(context.Background(), h),
				)
			}
			local := &MockBlock{
				MockBlockNumber: testBlocks[3].MockBlockNumber,
				MockSlot:        tc.localSlot,
				MockHash:        testHashPrefix + "00ff",
				MockPrevHash:    testBlocks[2].MockHash,
			}

			err = c.AddLocalBlockIfHeaderCurrent(
				context.Background(),
				local,
				func(ledger.BlockHeader, ledger.Block) bool { return false },
			)
			if !tc.wantAdmit {
				require.ErrorIs(t, err, chain.ErrBlockAddNotAdmitted)
				require.Equal(t, tc.wantQueued, c.HeaderCount())
				require.Equal(
					t,
					testBlocks[2].Hash().Bytes(),
					c.Tip().Point.Hash,
				)
				return
			}
			require.NoError(t, err)
			require.Equal(t, local.Hash().Bytes(), c.Tip().Point.Hash)
			require.Equal(t, tc.wantQueued, c.HeaderCount())
		})
	}
}

// TestAddLocalBlockIfHeaderCurrentInFlightSelection pins the hand-off of the
// in-flight peer block to chain selection. Local admission compares the
// queued peer header with the local block before it can discard that header.
// When the peer is preferred the local block is refused and the peer header
// stays queued, so its body, delivered afterwards, becomes the tip. When it is
// not, the local block is admitted and the body delivered afterwards no longer
// fits, so it does not displace the selected local block.
func TestAddLocalBlockIfHeaderCurrentInFlightSelection(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		peerPreferred bool
	}{
		{"peer preferred", true},
		{"local preferred or tied", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			cm, err := chain.NewManager(ctx, nil, nil)
			require.NoError(t, err)
			c := cm.PrimaryChain()
			for _, b := range testBlocks[:3] {
				require.NoError(t, c.AddBlock(ctx, b, nil))
			}
			peer := testBlocks[3]
			require.NoError(t, c.AddVerifiedBlockHeader(ctx, peer))
			local := &MockBlock{
				MockBlockNumber: peer.MockBlockNumber,
				MockSlot:        peer.MockSlot + 1,
				MockHash:        testHashPrefix + "00ff",
				MockPrevHash:    testBlocks[2].MockHash,
			}
			var compared int
			err = c.AddLocalBlockIfHeaderCurrent(
				ctx,
				local,
				func(queued ledger.BlockHeader, candidate ledger.Block) bool {
					compared++
					require.Equal(
						t,
						peer.Hash().Bytes(),
						queued.Hash().Bytes(),
					)
					require.Equal(
						t,
						local.Hash().Bytes(),
						candidate.Hash().Bytes(),
					)
					return tc.peerPreferred
				},
			)
			require.Equal(t, 1, compared)

			// The peer body arrives after local admission was decided.
			bodyErr := c.AddBlockWithPoint(
				ctx,
				peer,
				ocommon.NewPoint(peer.SlotNumber(), peer.Hash().Bytes()),
				nil,
			)
			if tc.peerPreferred {
				require.ErrorIs(t, err, chain.ErrBlockAddNotAdmitted)
				require.ErrorIs(t, err, chain.ErrLocalBlockNotPreferred)
				require.NoError(t, bodyErr)
				require.Equal(t, peer.Hash().Bytes(), c.Tip().Point.Hash)
				require.Equal(t, 0, c.HeaderCount())
				return
			}
			require.NoError(t, err)
			var notFit chain.BlockNotFitChainTipError
			require.True(t, errors.As(bodyErr, &notFit), "got %v", bodyErr)
			require.Equal(t, local.Hash().Bytes(), c.Tip().Point.Hash)
			require.Equal(t, 0, c.HeaderCount())
		})
	}
}

// TestAddLocalBlockIfHeaderCurrentInFlightWithoutSelection keeps the
// in-flight admission fail closed when the caller supplies no chain selection
// for the queued peer header.
func TestAddLocalBlockIfHeaderCurrentInFlightWithoutSelection(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cm, err := chain.NewManager(ctx, nil, nil)
	require.NoError(t, err)
	c := cm.PrimaryChain()
	for _, b := range testBlocks[:3] {
		require.NoError(t, c.AddBlock(ctx, b, nil))
	}
	require.NoError(t, c.AddVerifiedBlockHeader(ctx, testBlocks[3]))
	local := &MockBlock{
		MockBlockNumber: testBlocks[3].MockBlockNumber,
		MockSlot:        testBlocks[3].MockSlot,
		MockHash:        testHashPrefix + "00ff",
		MockPrevHash:    testBlocks[2].MockHash,
	}
	err = c.AddLocalBlockIfHeaderCurrent(ctx, local, nil)
	require.ErrorIs(t, err, chain.ErrBlockAddNotAdmitted)
	require.NotErrorIs(t, err, chain.ErrLocalBlockNotPreferred)
	require.Equal(t, 1, c.HeaderCount())
}
