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
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// committedRewardRows serves account output pages from a sorted slice.
type committedRewardRows struct {
	RewardDerivedReader
	rows []*models.RewardAccountOutput
}

func (c committedRewardRows) RewardAccountOutputRowsAfter(
	_ uint64,
	after *models.RewardAccountOutput,
	limit int,
	_ *uint64,
) ([]*models.RewardAccountOutput, error) {
	var out []*models.RewardAccountOutput
	for _, r := range c.rows {
		if after == nil || accountOutputLess(r, after) > 0 {
			out = append(out, r)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (c committedRewardRows) RewardAccountOutputRows(
	uint64, *uint64,
) ([]*models.RewardAccountOutput, error) {
	return c.rows, nil
}

func pagedRewardRow(i int, amount uint64) *models.RewardAccountOutput {
	return &models.RewardAccountOutput{
		Epoch: 6, StakingKey: []byte{byte(i)}, PoolKeyHash: []byte{1},
		RewardType: "member", Amount: types.Uint64(amount),
	}
}

// A page of the epoch's outputs is the committed page with the staged rows
// inside its range merged in: a staged row replaces the committed one under
// its key, a staged row past the page waits for a later page, and every row
// is returned once whatever the page size.
func TestRewardDerivedViewPagesCommittedAndStagedRows(t *testing.T) {
	t.Parallel()
	var committed []*models.RewardAccountOutput
	for i := 1; i <= 20; i += 2 {
		committed = append(committed, pagedRewardRow(i, 1))
	}
	staged := []*models.RewardAccountOutput{
		pagedRewardRow(3, 99),  // replaces a committed row
		pagedRewardRow(4, 98),  // between committed rows
		pagedRewardRow(30, 97), // past every committed row
		{Epoch: 8, StakingKey: []byte{5}, PoolKeyHash: []byte{1}, RewardType: "member"},
	}
	v := rewardDerivedView{
		r: committedRewardRows{rows: committed},
		st: rewardDerivedStaged{changes: []RewardDerivedChange{{
			Kind: RewardDerivedAccounts, Epoch: 6, Accounts: staged,
		}}},
	}
	whole, err := v.accounts(6, nil)
	require.NoError(t, err)
	require.Len(t, whole, 12)

	for _, limit := range []int{1, 2, 3, 5, 10, 11, 12, 13} {
		var got []*models.RewardAccountOutput
		var after *models.RewardAccountOutput
		for {
			page, err := v.accountsAfter(6, after, limit)
			require.NoError(t, err)
			if len(page) == 0 {
				break
			}
			require.True(t, slices.IsSortedFunc(page, accountOutputLess))
			got = append(got, page...)
			after = page[len(page)-1]
		}
		require.Equal(t, whole, got, "limit %d", limit)
	}
}
