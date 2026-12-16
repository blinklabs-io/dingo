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

package sqlstore

import (
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// Reading an epoch's account outputs after a position, a page at a time,
// returns the rows GetRewardAccountOutputs does, in pool order, with a pool's
// outputs split across pages and no other epoch's rows. Each page seeks the
// epoch-and-pool index from the position, with no sort of the epoch's rows.
func TestGetRewardAccountOutputsAfterPagesTheEpoch(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	var outputs []*models.RewardAccountOutput
	for epoch := uint64(3); epoch <= 4; epoch++ {
		for i := range 11 {
			for pool := range 2 {
				for _, kind := range []string{"leader", "member"} {
					outputs = append(outputs, &models.RewardAccountOutput{
						Epoch:         epoch,
						CredentialTag: uint8(i % 2), //nolint:gosec // 0 or 1
						StakingKey:    bytesRepeat(byte(0x40+i), 28),
						PoolKeyHash:   bytesRepeat(byte(0x30+pool), 28),
						RewardType:    kind,
						Amount:        types.Uint64(uint64(i) + 1),
						Spendable:     i%3 != 0,
						CapturedSlot:  epoch*100 - 50,
						BoundarySlot:  epoch * 100,
					})
				}
			}
		}
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	want, err := store.GetRewardAccountOutputs(3, nil)
	require.NoError(t, err)
	require.Len(t, want, 44)
	mark := len(recorder.snapshot())

	for _, limit := range []int{1, 3, 4, 43, 44, 45} {
		var got []*models.RewardAccountOutput
		var after *models.RewardAccountOutput
		ended := false
		for range len(want) + 1 {
			page, err := store.GetRewardAccountOutputsAfter(
				3, after, limit, nil,
			)
			require.NoError(t, err)
			if len(page) == 0 {
				ended = true
				break
			}
			require.LessOrEqual(t, len(page), limit)
			got = append(got, page...)
			after = page[len(page)-1]
		}
		require.True(t, ended, "limit %d: paging did not end", limit)
		require.ElementsMatch(t, want, got, "limit %d", limit)
		for i := 1; i < len(got); i++ {
			require.True(t, outputBefore(got[i-1], got[i]), "limit %d", limit)
		}
	}
	var paged int
	for _, statement := range recorder.snapshot()[mark:] {
		if !strings.Contains(statement, "FROM reward_account_output") {
			continue
		}
		paged++
		args := make([]any, strings.Count(statement, "?"))
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.Contains(t, plan,
			"SEARCH reward_account_output USING INDEX "+
				"idx_reward_account_output_epoch_pool_cred_type",
			"statement: %s", statement)
		require.NotContains(t, plan, "TEMP B-TREE", "statement: %s", statement)
	}
	require.Positive(t, paged)
	none, err := store.GetRewardAccountOutputsAfter(3, nil, 0, nil)
	require.NoError(t, err)
	require.Empty(t, none)
	other, err := store.GetRewardAccountOutputsAfter(9, nil, 10, nil)
	require.NoError(t, err)
	require.Empty(t, other)
}

func outputBefore(a, b *models.RewardAccountOutput) bool {
	if string(a.PoolKeyHash) != string(b.PoolKeyHash) {
		return string(a.PoolKeyHash) < string(b.PoolKeyHash)
	}
	if a.CredentialTag != b.CredentialTag {
		return a.CredentialTag < b.CredentialTag
	}
	if string(a.StakingKey) != string(b.StakingKey) {
		return string(a.StakingKey) < string(b.StakingKey)
	}
	return a.RewardType < b.RewardType
}
