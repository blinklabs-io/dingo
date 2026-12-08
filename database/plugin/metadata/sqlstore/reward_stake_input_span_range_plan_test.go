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

// TestStakeInputPoolRangeReadSeeksThePoolRange reads one pool range of a delta
// epoch whose spans include closed ones. A plan that ranges over last_epoch
// alone walks every span still current at the epoch for each range, so a
// boundary reading its pools chunk by chunk costs chunks times delegators.
func TestStakeInputPoolRangeReadSeeksThePoolRange(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	inputs := func(epoch uint64, stake uint64) []*models.RewardStakeInput {
		var ret []*models.RewardStakeInput
		for pool := range 4 {
			for cred := range 5 {
				ret = append(ret, &models.RewardStakeInput{
					Epoch: epoch, PoolKeyHash: deltaPoolKey(pool),
					StakingKey: deltaCredKey(pool*10 + cred),
					Stake:      types.Uint64(stake + uint64(cred)),
					Registered: true, CapturedSlot: epoch * 100,
					BoundarySlot: epoch*100 + 10,
				})
			}
		}
		return ret
	}
	for epoch := uint64(1); epoch <= 3; epoch++ {
		require.NoError(t, store.SaveRewardStakeInputSet(epoch, inputs(epoch, epoch*1000), nil))
	}

	start := len(recorder.snapshot())
	got, err := store.GetRewardStakeInputsInPoolKeyHashRange(
		2, deltaPoolKey(1), deltaPoolKey(2), nil,
	)
	require.NoError(t, err)
	require.Len(t, got, 10)
	for _, input := range got {
		require.Equal(t, uint64(2), input.Epoch)
	}

	statements := recorder.snapshot()[start:]
	args := recorder.boundArgs()[start:]
	var read string
	var readArgs []any
	for i, query := range statements {
		if strings.Contains(query, "FROM reward_stake_input_span") &&
			strings.Contains(query, "pool_key_hash >= ?") && args[i] != nil {
			read, readArgs = query, args[i]
		}
	}
	require.NotEmpty(t, read, "no pool-range span read recorded")
	plan := explainQueryPlan(t, store, read, readArgs...)
	require.Contains(t, plan,
		"idx_reward_stake_input_span_last_pool_first (last_epoch=? AND pool_key_hash>? AND pool_key_hash<?)",
		plan)
}
