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

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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
	require.ErrorContains(t, err, "no ADA pots for epoch")
}

func TestRewardProvenanceWithoutItsEpochRowsIsUnavailable(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	// Epoch 5 calculates from epoch 3's snapshot, epoch 4's blocks and
	// parameters, and epoch 5's pots. The pots and the snapshot are held, but
	// no epoch row says what epoch 4 was.
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch: 5, Reserves: 100_000_000, CapturedSlot: 500,
	}, nil))
	require.NoError(t, seedDB(t, db).SaveRewardSnapshot(&models.RewardSnapshot{
		Epoch: 3, SnapshotType: "mark", CapturedSlot: 300, BoundarySlot: 300,
		ProtocolVersion: 7,
	}, nil))
	_, err := rewardProvenanceAt(t, ls, 5, 100_010_000)
	require.ErrorIs(t, err, epochengine.ErrRewardProvenanceUnavailable)
	require.ErrorIs(t, err, epochengine.ErrRewardParametersMissing)
}

func TestRewardProvenanceOfABootstrapRoundHasNoPools(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	pparams, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		NOpt: 10, A0: rewardCalcRat(1, 2), Rho: rewardCalcRat(1, 100),
		Tau: rewardCalcRat(0, 1), Decentralization: rewardCalcRat(0, 1),
		ProtocolMajor: 7,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ShelleyEraDesc.Id, 1, 100, nil,
	))
	require.NoError(t, seedDB(t, db).SetPParams(
		pparams, 0, 0, eras.ShelleyEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch: 0, Reserves: 100_000_000,
	}, nil))
	// The genesis distribution the boundary pays the round from.
	require.NoError(t, seedDB(t, db).SaveRewardSnapshot(&models.RewardSnapshot{
		Epoch: 0, SnapshotType: "mark", TotalActiveStake: 1_000,
		ProtocolVersion: 7,
	}, nil))
	provenance, err := rewardProvenanceAt(t, ls, 0, 100_010_000)
	require.NoError(t, err)
	require.Empty(t, provenance.Snapshot.Pools)
	require.Zero(t, provenance.Snapshot.TotalActiveStake)
	require.Equal(t, uint64(100_000_000), provenance.Pots.Reserves)
}

func TestRewardProvenanceOfABootstrapRoundOnASeededGenesis(t *testing.T) {
	t.Parallel()
	ls, db := newRewardCalculationTestLedger(t)
	// Shelley from the first epoch and Conway at genesis: genesis seeds the
	// go snapshot, and the boundary pays the round from it.
	ls.config.CardanoNodeConfig.TestShelleyHardForkAtEpoch = new(uint64)
	pparams, err := cbor.Encode(mithrilRewardConwayPParams())
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	require.NoError(t, seedDB(t, db).SetPParams(
		pparams, 0, 0, eras.ConwayEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch: 0, Reserves: 100_000_000,
	}, nil))
	require.NoError(t, seedDB(t, db).SaveRewardSnapshot(&models.RewardSnapshot{
		Epoch: 0, SnapshotType: "mark", TotalActiveStake: 1_000,
		ProtocolVersion: 10,
	}, nil))
	provenance, err := rewardProvenanceAt(t, ls, 0, 100_010_000)
	require.NoError(t, err)
	require.Equal(t, uint64(1_000), provenance.Snapshot.TotalActiveStake)
}

// The first Shelley round of a network that starts in Byron has a Byron
// performance epoch; provenance reads it as the boundary does, from the first
// Shelley epoch with an empty snapshot.
func TestRewardProvenanceOfTheFirstShelleyRoundAfterByron(t *testing.T) {
	t.Parallel()
	const (
		firstShelley = uint64(4)
		epochLength  = 21_600
	)
	ls, db := newRewardCalculationTestLedger(t)
	for epoch := range firstShelley {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch*epochLength, epoch, nil, nil, nil, nil,
			eras.ByronEraDesc.Id, 1, epochLength, nil,
		))
	}
	require.NoError(t, seedDB(t, db).SetEpoch(
		firstShelley*epochLength, firstShelley, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, epochLength, nil,
	))
	pparams, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		NOpt: 10, A0: rewardCalcRat(1, 2), Rho: rewardCalcRat(3, 1000),
		Tau: rewardCalcRat(1, 5), Decentralization: rewardCalcRat(1, 1),
		ProtocolMajor: 2,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		pparams, firstShelley*epochLength, firstShelley,
		eras.ShelleyEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch: firstShelley, Reserves: 100_000_000,
		CapturedSlot: firstShelley * epochLength,
	}, nil))
	provenance, err := rewardProvenanceAt(t, ls, firstShelley, 100_010_000)
	require.NoError(t, err)
	require.Empty(t, provenance.Snapshot.Pools)
	// d = 1 makes eta 1: floor(3/1000 * reserves), a fifth of it to the
	// treasury, as the boundary applies.
	require.Equal(t, uint64(300_000), provenance.Result.Incentives)
	require.Equal(t, uint64(60_000), provenance.Result.TreasuryTax)
}
