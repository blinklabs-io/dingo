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
	"math"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// TestEpochStakesPoolCountSeeksThePool counts one pool's stake rows in a
// delta epoch, as the pool history does for every epoch it lists. A plan that
// ranges over last_epoch walks every span still current at the epoch, so each
// count costs the whole stake distribution rather than the pool's own rows.
func TestEpochStakesPoolCountSeeksThePool(t *testing.T) {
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
	rows, total, err := store.GetEpochStakes(2, deltaPoolKey(1), 1, math.MaxInt, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Equal(t, 5, total)

	statements := recorder.snapshot()[start:]
	args := recorder.boundArgs()[start:]
	var count string
	var countArgs []any
	for i, query := range statements {
		if strings.HasPrefix(query, "SELECT COUNT(*) FROM reward_stake_input_span") &&
			strings.Contains(query, "pool_key_hash = ?") && args[i] != nil {
			count, countArgs = query, args[i]
		}
	}
	require.NotEmpty(t, count, "no pool count of the span table recorded")
	plan := explainQueryPlan(t, store, count, countArgs...)
	require.Contains(t, plan,
		"idx_reward_stake_input_span_pool_first_last (pool_key_hash=? AND first_epoch<?)",
		plan)
}
