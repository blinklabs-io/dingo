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

	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/stretchr/testify/require"
)

func rewardProvenanceAt(
	t *testing.T,
	ls *LedgerState,
	epoch uint64,
	maxSupply uint64,
) (*epochengine.RewardProvenance, error) {
	t.Helper()
	txn := ls.db.Transaction(t.Context(), false)
	defer txn.Release()
	return ls.engine().RewardProvenance(
		t.Context(), txn, epoch, maxSupply,
	)
}

func TestRewardProvenanceIsTheRoundTheEpochCalculates(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	poolKey, rewardAccount, member := seedDelayedRewardRound(t, db)

	// Epoch 3 calculates the round the boundary into epoch 4 applies, which
	// credits the owner a 46,283 leader reward.
	provenance, err := rewardProvenanceAt(t, ls, 3, 100_010_000)
	require.NoError(t, err)
	require.Equal(t, uint64(100_000_000), provenance.Pots.Reserves)
	require.Equal(t, uint64(10_000), provenance.Result.TotalCirculation)
	require.Equal(t, uint64(1_000), provenance.Snapshot.TotalActiveStake)
	require.Len(t, provenance.Snapshot.Pools, 1)
	pool := provenance.Snapshot.Pools[0]
	require.Equal(t, poolKey, pool.ID[:])
	require.Equal(t, uint64(10), pool.BlocksProduced)
	stakes := map[string]uint64{}
	for _, delegator := range pool.Delegators {
		stakes[string(delegator.Credential.Hash[:])] = delegator.Stake
	}
	require.Equal(t, map[string]uint64{
		string(rewardAccount): 500, string(member): 500,
	}, stakes)
	require.Len(t, provenance.Result.PoolRewards, 1)
	require.Equal(t, uint64(46_283), provenance.Result.PoolRewards[0].LeaderReward)

	// The maximum supply given replaces the genesis value.
	larger, err := rewardProvenanceAt(t, ls, 3, 200_000_000)
	require.NoError(t, err)
	require.Equal(t, uint64(100_000_000), larger.Result.TotalCirculation)
	require.NotEqual(t,
		provenance.Result.PoolRewards[0].PoolReward,
		larger.Result.PoolRewards[0].PoolReward,
	)
}

func TestRewardProvenanceNeedsEveryInput(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	seedDelayedRewardRound(t, db)
	// Epoch 4 would read epoch 4's pots, which nothing captured.
	_, err := rewardProvenanceAt(t, ls, 4, 100_010_000)
	require.ErrorIs(t, err, epochengine.ErrRewardProvenanceUnavailable)
}

func TestRewardsProvenanceQueryIsNotAnsweredWithoutItsInputs(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	seedDelayedRewardRound(t, db)
	// Only epoch 3's round has its inputs, and the tip is not in epoch 3.
	_, err := ls.Query(
		t.Context(),
		&RewardsProvenanceQuery{MaxLovelaceSupply: 100_010_000},
		QueryPoint{},
	)
	require.ErrorIs(t, err, ErrQueryNotAnswered)
	require.ErrorContains(t, err, "no ADA pots or reward snapshot")
}
