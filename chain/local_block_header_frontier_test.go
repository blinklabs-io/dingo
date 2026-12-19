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
	"testing"

	"github.com/blinklabs-io/dingo/chain"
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

			err = c.AddLocalBlockIfHeaderCurrent(context.Background(), local)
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
