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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// On a network that starts in Byron, the update built during the first
// Shelley epoch is applied at the next boundary with empty block counts. With
// d >= 0.8 eta is 1, so reserves pay out floor(rho * reserves) and the
// treasury takes floor(tau * that); nothing is distributed to pools.
func TestApplyStakeRewardsAppliesFirstShelleyRoundOnByronStart(t *testing.T) {
	t.Parallel()

	const (
		byronEpochs  = 4
		firstShelley = uint64(byronEpochs)
		reserves     = uint64(100_000_000)
		epochLength  = 21_600
		// floor(1/5 * floor(3/1000 * reserves))
		treasuryShare = uint64(60_000)
	)

	ls, db := newRewardCalculationTestLedger(t)

	for epoch := range uint64(byronEpochs) {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch*epochLength, epoch, nil, nil, nil, nil,
			eras.ByronEraDesc.Id, 1, epochLength, nil,
		))
	}
	require.NoError(t, seedDB(t, db).SetEpoch(
		firstShelley*epochLength, firstShelley, nil, nil, nil, nil,
		eras.ShelleyEraDesc.Id, 1, epochLength, nil,
	))
	pparamsCbor, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		NOpt:             10,
		A0:               rewardCalcRat(1, 2),
		Rho:              rewardCalcRat(3, 1000),
		Tau:              rewardCalcRat(1, 5),
		Decentralization: rewardCalcRat(1, 1),
		ProtocolMajor:    2,
	})
	require.NoError(t, err)
	require.NoError(t, seedDB(t, db).SetPParams(
		pparamsCbor, firstShelley*epochLength, firstShelley,
		eras.ShelleyEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SetNetworkState(
		0, reserves, firstShelley*epochLength, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch:        firstShelley,
		Reserves:     types.Uint64(reserves),
		CapturedSlot: firstShelley * epochLength,
	}, nil))
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyStakeRewards(
			context.Background(), txn, firstShelley+1,
			(firstShelley+1)*epochLength,
			false,
		)
	}))
	settleRewardCredits(t, ls)

	state, err := seedDB(t, db).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, treasuryShare, uint64(state.Treasury))
	require.Equal(t, reserves-treasuryShare, uint64(state.Reserves))
}

// The round after the first Shelley one reads its stake snapshot from the
// last Byron epoch, which never captures one. cardano-ledger opens Shelley
// with empty snapshots (translateToShelleyLedgerState), so the round runs on
// an empty Go snapshot: with d >= 0.8 reserves still pay out and the treasury
// takes its share, and nothing is distributed to pools.
func TestApplyStakeRewardsAppliesByronSnapshotRoundOnByronStart(t *testing.T) {
	t.Parallel()

	const (
		byronEpochs  = 4
		firstShelley = uint64(byronEpochs)
		potsEpoch    = firstShelley + 1
		newEpoch     = firstShelley + 2
		reserves     = uint64(100_000_000)
		epochLength  = 21_600
		// floor(1/5 * floor(3/1000 * reserves))
		treasuryShare = uint64(60_000)
	)

	ls, db := newRewardCalculationTestLedger(t)

	for epoch := range uint64(byronEpochs) {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch*epochLength, epoch, nil, nil, nil, nil,
			eras.ByronEraDesc.Id, 1, epochLength, nil,
		))
	}
	pparamsCbor, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		NOpt:             10,
		A0:               rewardCalcRat(1, 2),
		Rho:              rewardCalcRat(3, 1000),
		Tau:              rewardCalcRat(1, 5),
		Decentralization: rewardCalcRat(1, 1),
		ProtocolMajor:    2,
	})
	require.NoError(t, err)
	for _, epoch := range []uint64{firstShelley, potsEpoch} {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch*epochLength, epoch, nil, nil, nil, nil,
			eras.ShelleyEraDesc.Id, 1, epochLength, nil,
		))
		require.NoError(t, seedDB(t, db).SetPParams(
			pparamsCbor, epoch*epochLength, epoch,
			eras.ShelleyEraDesc.Id, nil,
		))
	}
	require.NoError(t, seedDB(t, db).SetNetworkState(
		0, reserves, potsEpoch*epochLength, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch:        potsEpoch,
		Reserves:     types.Uint64(reserves),
		CapturedSlot: potsEpoch * epochLength,
	}, nil))
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyStakeRewards(
			context.Background(), txn, newEpoch,
			newEpoch*epochLength,
			false,
		)
	}))
	settleRewardCredits(t, ls)

	state, err := seedDB(t, db).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, treasuryShare, uint64(state.Treasury))
	require.Equal(t, reserves-treasuryShare, uint64(state.Reserves))
}
