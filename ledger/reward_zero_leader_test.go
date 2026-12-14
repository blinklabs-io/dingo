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
	"bytes"
	"context"
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/rewards"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// applyZeroLeaderRound applies a round of three pools to a fresh ledger:
// pool A made blocks and missed its pledge, pool B met its pledge and made no
// block, and pool C made blocks and met its pledge. A's reward account is a
// member of C.
func applyZeroLeaderRound(
	t *testing.T,
	reserves uint64,
) (*LedgerState, *database.Database) {
	t.Helper()

	ls, db := newRewardCalculationTestLedger(t)

	const (
		newEpoch            = uint64(4)
		rewardSnapshotEpoch = uint64(1)
		performanceEpoch    = uint64(2)
		potsEpoch           = uint64(3)
		boundarySlot        = uint64(400)
	)
	poolA, poolB, poolC := rewardCalcHash(0x11), rewardCalcHash(0x44),
		rewardCalcHash(0x66)
	rewardA, rewardB, rewardC := rewardCalcHash(0x22), rewardCalcHash(0x55),
		rewardCalcHash(0x77)
	memberA := rewardCalcHash(0x33)

	pparamsCbor, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
		NOpt:             10,
		A0:               rewardCalcRat(1, 2),
		Rho:              rewardCalcRat(1, 100),
		Tau:              rewardCalcRat(0, 1),
		Decentralization: rewardCalcRat(0, 1),
		ProtocolMajor:    7,
	})
	require.NoError(t, err)
	for _, epoch := range []struct{ slot, id uint64 }{
		{0, 1}, {100, performanceEpoch}, {200, potsEpoch},
	} {
		require.NoError(t, seedDB(t, db).SetEpoch(
			epoch.slot, epoch.id, nil, nil, nil, nil,
			eras.ShelleyEraDesc.Id, 1, 100, nil,
		))
	}
	for i, pool := range [][]byte{poolA, poolA, poolA, poolC, poolC} {
		var poolID lcommon.PoolKeyHash
		copy(poolID[:], pool)
		require.NoError(t, fxMintBlock(t, db, context.Background(),
			poolID, uint64(i)+1, 140+uint64(i), nil,
		))
	}
	require.NoError(t, seedDB(t, db).SetPParams(
		pparamsCbor, 100, performanceEpoch, eras.ShelleyEraDesc.Id, nil,
	))
	require.NoError(t, seedDB(t, db).SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch:        potsEpoch,
		Reserves:     types.Uint64(reserves),
		CapturedSlot: 300,
	}, nil))
	require.NoError(t, seedDB(t, db).SaveRewardSnapshot(&models.RewardSnapshot{
		Epoch:            rewardSnapshotEpoch,
		SnapshotType:     "mark",
		TotalActiveStake: 2_500,
		TotalPoolCount:   3,
		TotalDelegators:  4,
		CapturedSlot:     100,
		BoundarySlot:     100,
		ProtocolVersion:  7,
	}, nil))
	poolInput := func(
		pool, rewardAccount []byte,
		pledge, delegated, owner, delegators uint64,
	) *models.RewardPoolInput {
		return &models.RewardPoolInput{
			Epoch:          rewardSnapshotEpoch,
			PoolKeyHash:    pool,
			RewardAccount:  rewardAccount,
			Margin:         &types.Rat{Rat: big.NewRat(1, 10)},
			Pledge:         types.Uint64(pledge),
			Cost:           10,
			DelegatedStake: types.Uint64(delegated),
			OwnerStake:     types.Uint64(owner),
			DelegatorCount: delegators,
			CapturedSlot:   100,
			BoundarySlot:   100,
		}
	}
	require.NoError(t, seedDB(t, db).SaveRewardPoolInputs(
		[]*models.RewardPoolInput{
			poolInput(poolA, rewardA, 600, 1_000, 0, 1),
			poolInput(poolB, rewardB, 500, 500, 500, 1),
			poolInput(poolC, rewardC, 500, 1_000, 500, 2),
		}, nil,
	))
	stakeInput := func(
		pool, key []byte, stake uint64, owner bool,
	) *models.RewardStakeInput {
		return &models.RewardStakeInput{
			Epoch:        rewardSnapshotEpoch,
			PoolKeyHash:  pool,
			StakingKey:   key,
			Stake:        types.Uint64(stake),
			Owner:        owner,
			Registered:   true,
			CapturedSlot: 100,
			BoundarySlot: 100,
		}
	}
	require.NoError(t, seedDB(t, db).SaveRewardStakeInputs(
		[]*models.RewardStakeInput{
			stakeInput(poolA, memberA, 1_000, false),
			stakeInput(poolB, rewardB, 500, true),
			stakeInput(poolC, rewardC, 500, true),
			stakeInput(poolC, rewardA, 500, false),
		}, nil,
	))
	for _, key := range [][]byte{poolA, poolB, poolC} {
		pool := models.Pool{PoolKeyHash: key}
		require.NoError(t, fxImportPool(t, db, context.Background(), nil,
			&pool,
			&models.PoolRegistration{PoolID: pool.ID, PoolKeyHash: key},
		))
	}
	for i, account := range []struct{ key, pool []byte }{
		{rewardA, poolC}, {memberA, poolA}, {rewardB, poolB}, {rewardC, poolC},
	} {
		require.NoError(t, seedCreateAccount(t, db, context.Background(), nil,
			&models.Account{
				StakingKey: account.key,
				Pool:       account.pool,
				Active:     true,
			},
		))
		rewardCalcSeedStakeCert(t, db, uint(i)+1, account.key, 0, 250,
			uint(lcommon.CertificateTypeStakeRegistration),
		)
	}

	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		return ls.engine().ApplyStakeRewards(
			context.Background(), txn, newEpoch, boundarySlot, false,
		)
	}))
	settleRewardCredits(t, ls)
	return ls, db
}

// A pool that made blocks but missed its pledge earns nothing, yet the ledger
// still records its leader reward at zero and the account reward history
// lists it. A pool without blocks records none, and a zero member reward is
// never recorded. The zero row moves no balance or pot.
func TestApplyStakeRewardsKeepsZeroLeaderReward(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
	)
	poolA, poolC := rewardCalcHash(0x11), rewardCalcHash(0x66)
	rewardA, rewardB, rewardC := rewardCalcHash(0x22), rewardCalcHash(0x55),
		rewardCalcHash(0x77)
	memberA := rewardCalcHash(0x33)
	_, db := applyZeroLeaderRound(t, 100_000_000)

	// Balances and pots are those of the positive rewards alone.
	for key, want := range map[string]uint64{
		string(rewardA): 18_745,
		string(rewardB): 0,
		string(rewardC): 22_920,
		string(memberA): 0,
	} {
		account, err := seedDB(t, db).GetAccountByCredential(
			context.Background(), 0, []byte(key), false, nil,
		)
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Equal(t, want, uint64(account.Reward))
	}
	state, err := seedDB(t, db).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Equal(t, uint64(100_000_000-18_745-22_920), uint64(state.Reserves))
	require.Zero(t, uint64(state.Treasury))
	pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
	require.NoError(t, err)
	require.NotNil(t, pots)
	require.Equal(t, uint64(500_000), uint64(pots.Rewards))

	outputs, err := seedDB(t, db).GetRewardAccountOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	type outputKey struct{ account, pool, kind string }
	amounts := make(map[outputKey]uint64, len(outputs))
	for _, output := range outputs {
		require.True(t, output.Spendable)
		require.False(t, output.Guarded)
		amounts[outputKey{
			string(output.StakingKey), string(output.PoolKeyHash),
			output.RewardType,
		}] = uint64(output.Amount)
	}
	require.Equal(t, map[outputKey]uint64{
		{string(rewardA), string(poolA), "leader"}: 0,
		{string(rewardA), string(poolC), "member"}: 18_745,
		{string(rewardC), string(poolC), "leader"}: 22_920,
	}, amounts)

	// Copied to an IndexerDB, the rows are what the Blockfrost account reward
	// history pages, in its order: earned epoch, then leader before member.
	indexer, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	require.NoError(t, indexer.Metadata().SaveRewardAccountOutputs(
		outputs, nil,
	))
	history, err := indexer.GetRewardAccountOutputsByCredential(
		context.Background(), 0, rewardA, 100, 0, "asc", nil,
	)
	require.NoError(t, err)
	require.Len(t, history, 2)
	require.Equal(t, rewardSnapshotEpoch, history[0].Epoch)
	require.Equal(t, string(rewards.RewardTypeLeader), history[0].RewardType)
	require.Equal(t, poolA, history[0].PoolKeyHash)
	require.Zero(t, uint64(history[0].Amount))
	require.Equal(t, string(rewards.RewardTypeMember), history[1].RewardType)
	require.Equal(t, poolC, history[1].PoolKeyHash)
}

// With empty reserves and no fees the round has nothing to distribute, and
// the calculator returns no per-pool results. The ledger (mkPoolRewardInfo)
// still records a leader reward of zero for every pool that made a block.
func TestApplyStakeRewardsKeepsZeroLeaderRewardsOfEmptyRound(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
	)
	poolA, poolC := rewardCalcHash(0x11), rewardCalcHash(0x66)
	rewardA, rewardB, rewardC := rewardCalcHash(0x22), rewardCalcHash(0x55),
		rewardCalcHash(0x77)
	memberA := rewardCalcHash(0x33)
	_, db := applyZeroLeaderRound(t, 0)

	for _, key := range [][]byte{rewardA, rewardB, rewardC, memberA} {
		account, err := seedDB(t, db).GetAccountByCredential(
			context.Background(), 0, key, false, nil,
		)
		require.NoError(t, err)
		require.NotNil(t, account)
		require.Zero(t, uint64(account.Reward))
	}
	state, err := seedDB(t, db).GetNetworkState(nil)
	require.NoError(t, err)
	require.NotNil(t, state)
	require.Zero(t, uint64(state.Reserves))
	require.Zero(t, uint64(state.Treasury))
	pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
	require.NoError(t, err)
	require.NotNil(t, pots)
	require.Zero(t, uint64(pots.Rewards))

	outputs, err := seedDB(t, db).GetRewardAccountOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	type outputKey struct{ account, pool, kind string }
	got := make(map[outputKey]uint64, len(outputs))
	for _, output := range outputs {
		require.True(t, output.Spendable)
		require.False(t, output.Guarded)
		got[outputKey{
			string(output.StakingKey), string(output.PoolKeyHash),
			output.RewardType,
		}] = uint64(output.Amount)
	}
	require.Equal(t, map[outputKey]uint64{
		{string(rewardA), string(poolA), "leader"}: 0,
		{string(rewardC), string(poolC), "leader"}: 0,
	}, got)
}

// The chunked precompute keeps the zero leader reward as the monolithic
// calculation does, and the boundary still reuses the precomputed rows.
func TestChunkedRewardPrecomputeKeepsZeroLeaderReward(t *testing.T) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
	)
	// Every fixture pool mints a block; raising one pool's pledge above its
	// owner stake leaves it a zero reward.
	seed := func() (*LedgerState, *database.Database, []byte, []byte) {
		ls, db := seedMultiPoolRewardPrecomputeFixture(t, 3, 2, 7)
		inputs, err := seedDB(t, db).GetRewardPoolInputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		require.NotEmpty(t, inputs)
		inputs[0].Pledge = inputs[0].OwnerStake + 1
		require.NoError(t, seedDB(t, db).SaveRewardPoolInputs(
			inputs[:1], nil,
		))
		return ls, db, inputs[0].PoolKeyHash, inputs[0].RewardAccount
	}
	requireZeroLeader := func(
		db *database.Database, pool, rewardAccount []byte,
	) {
		outputs, err := seedDB(t, db).GetRewardAccountOutputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		var leaders, members int
		for _, output := range outputs {
			if !bytes.Equal(output.PoolKeyHash, pool) {
				continue
			}
			switch rewards.RewardType(output.RewardType) {
			case rewards.RewardTypeLeader:
				leaders++
				require.Equal(t, rewardAccount, output.StakingKey)
				require.Zero(t, uint64(output.Amount))
			case rewards.RewardTypeMember:
				members++
			}
		}
		require.Equal(t, 1, leaders)
		require.Zero(t, members)
	}

	monolithic, monolithicDB, pool, rewardAccount := seed()
	writeTxn := monolithicDB.Transaction(context.Background(), true)
	require.NoError(t, writeTxn.Do(func(txn *database.Txn) error {
		app, ok, err := monolithic.engine().CalculateStakeRewardApplication(
			context.Background(),
			txn, newEpoch, capturedSlot, boundarySlot, true,
		)
		require.NoError(t, err)
		require.True(t, ok)
		return monolithic.engine().ApplyStakeRewardApplication(
			context.Background(), txn, app, boundarySlot,
		)
	}))
	requireZeroLeader(monolithicDB, pool, rewardAccount)

	chunked, chunkedDB, _, _ := seed()
	require.NoError(t, chunked.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	requireZeroLeader(chunkedDB, pool, rewardAccount)
	require.Equal(t,
		snapshotRewardPrecomputeOutputs(
			t, monolithicDB, rewardSnapshotEpoch, potsEpoch,
		),
		snapshotRewardPrecomputeOutputs(
			t, chunkedDB, rewardSnapshotEpoch, potsEpoch,
		),
	)

	readTxn := chunked.ledgerDB().Begin(context.Background(), false)
	defer readTxn.Release()
	require.NoError(t, chunked.ledgerDB().Run(readTxn, func(txn ledgerdb.Txn) error {
		app, ok, err := chunked.engine().PrecomputedStakeRewardApplication(
			context.Background(), txn, newEpoch, boundarySlot,
		)
		require.NoError(t, err)
		require.True(t, ok, "the boundary must reuse the precomputed rows")
		require.NotNil(t, app)
		return nil
	}))
}

func TestPrecomputedRewardOutputsAcceptZeroLeaderRow(t *testing.T) {
	t.Parallel()

	pool, account := rewardCalcHash(0x11), rewardCalcHash(0x22)
	for _, tc := range []struct {
		kind rewards.RewardType
		ok   bool
	}{
		{rewards.RewardTypeLeader, true},
		{rewards.RewardTypeMember, false},
	} {
		ok, err := epochengine.PrecomputedRewardOutputsComplete(
			[]*models.RewardPoolOutput{{PoolKeyHash: pool}},
			[]*models.RewardAccountOutput{{
				PoolKeyHash: pool,
				StakingKey:  account,
				RewardType:  string(tc.kind),
			}},
			false,
		)
		require.NoError(t, err)
		require.Equal(t, tc.ok, ok, tc.kind)
	}
}

// The chunked precompute of a round with nothing to distribute, which visits
// no pool, keeps the same zero leader rewards as the monolithic calculation.
func TestChunkedRewardPrecomputeKeepsZeroLeaderRewardsOfEmptyRound(
	t *testing.T,
) {
	t.Parallel()

	const (
		rewardSnapshotEpoch = uint64(1)
		potsEpoch           = uint64(3)
		newEpoch            = rewardSnapshotEpoch + 3
		capturedSlot        = uint64(200)
		boundarySlot        = uint64(1_200)
		poolCount           = 3
	)
	seed := func() (*LedgerState, *database.Database) {
		ls, db := seedMultiPoolRewardPrecomputeFixture(t, poolCount, 2, 7)
		pots, err := seedDB(t, db).GetRewardAdaPots(potsEpoch, nil)
		require.NoError(t, err)
		require.NotNil(t, pots)
		pots.Reserves, pots.Fees = 0, 0
		require.NoError(t, seedDB(t, db).SaveRewardAdaPots(pots, nil))
		return ls, db
	}
	// Every fixture pool mints a block, so each reward account has exactly
	// one zero leader row and nothing else.
	requireZeroLeaders := func(db *database.Database) {
		inputs, err := seedDB(t, db).GetRewardPoolInputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		want := make(map[string]string, len(inputs))
		for _, input := range inputs {
			want[string(input.PoolKeyHash)] = string(input.RewardAccount)
		}
		outputs, err := seedDB(t, db).GetRewardAccountOutputs(
			rewardSnapshotEpoch, nil,
		)
		require.NoError(t, err)
		got := make(map[string]string, len(outputs))
		for _, output := range outputs {
			require.Equal(t, string(rewards.RewardTypeLeader), output.RewardType)
			require.Zero(t, uint64(output.Amount))
			require.True(t, output.Spendable)
			got[string(output.PoolKeyHash)] = string(output.StakingKey)
		}
		require.Len(t, want, poolCount)
		require.Equal(t, want, got)
	}

	monolithic, monolithicDB := seed()
	writeTxn := monolithicDB.Transaction(context.Background(), true)
	require.NoError(t, writeTxn.Do(func(txn *database.Txn) error {
		app, ok, err := monolithic.engine().CalculateStakeRewardApplication(
			context.Background(),
			txn, newEpoch, capturedSlot, boundarySlot, true,
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.Zero(t, app.EffectiveRewards)
		require.Zero(t, app.Unspendable)
		return monolithic.engine().ApplyStakeRewardApplication(
			context.Background(), txn, app, boundarySlot,
		)
	}))
	requireZeroLeaders(monolithicDB)

	chunked, chunkedDB := seed()
	require.NoError(t, chunked.runChunkedStakeRewardPrecompute(
		newEpoch, capturedSlot, boundarySlot,
	))
	requireZeroLeaders(chunkedDB)
	require.Equal(t,
		snapshotRewardPrecomputeOutputs(
			t, monolithicDB, rewardSnapshotEpoch, potsEpoch,
		),
		snapshotRewardPrecomputeOutputs(
			t, chunkedDB, rewardSnapshotEpoch, potsEpoch,
		),
	)

	// A reward account deregistered before the boundary makes the boundary
	// recheck its zero row, which has no pool output to correct.
	inputs, err := seedDB(t, chunkedDB).GetRewardPoolInputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	deregistered := inputs[0].RewardAccount
	fxStakeCert(t, chunkedDB, 1, 0, deregistered, 500, false)
	rewardCalcSetAccountActiveByCredential(t, chunkedDB, 0, deregistered, false)
	boundaryTxn := chunked.ledgerDB().Begin(context.Background(), true)
	require.NoError(t, chunked.ledgerDB().Run(boundaryTxn, func(txn ledgerdb.Txn) error {
		app, ok, err := chunked.engine().BoundaryStakeRewardApplication(
			chunked.lifecycleContext(), txn, newEpoch, boundarySlot,
		)
		require.NoError(t, err)
		require.True(t, ok)
		require.Zero(t, app.EffectiveRewards)
		require.Zero(t, app.Unspendable)
		require.Equal(t, app.AvailableRewards, app.Undistributed)
		return nil
	}))

	outputs, err := seedDB(t, chunkedDB).GetRewardAccountOutputs(
		rewardSnapshotEpoch, nil,
	)
	require.NoError(t, err)
	require.Len(t, outputs, poolCount)
	for _, output := range outputs {
		require.Equal(t,
			!bytes.Equal(output.StakingKey, deregistered), output.Spendable,
		)
	}
}

// The precompute validators accept the zero leader rows of a round with
// nothing to distribute, which has no pool outputs, and still refuse a zero
// row whose pool output is missing from a round that has pool outputs.
func TestPrecomputedValidatorsAcceptEmptyRoundZeroLeaderRows(t *testing.T) {
	t.Parallel()

	pool, other := rewardCalcHash(0x31), rewardCalcHash(0x32)
	row := &models.RewardAccountOutput{
		PoolKeyHash: pool,
		StakingKey:  rewardCalcHash(0x33),
		RewardType:  string(rewards.RewardTypeLeader),
	}
	elsewhere := []*models.RewardPoolOutput{{PoolKeyHash: other}}
	for _, tc := range []struct {
		name        string
		poolOutputs []*models.RewardPoolOutput
		ok          bool
	}{
		{"round with no pool outputs", nil, true},
		{"round with another pool's output", elsewhere, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ok, err := epochengine.PrecomputedRewardOutputsComplete(
				tc.poolOutputs, []*models.RewardAccountOutput{row}, false,
			)
			require.NoError(t, err)
			require.Equal(t, tc.ok, ok, "outputs complete")
			require.Equal(t, tc.ok, epochengine.PrecomputedRewardAccountAmountsMatchInputs(
				nil, tc.poolOutputs, nil,
				[]*models.RewardAccountOutput{row}, rewards.Parameters{},
			), "amounts match inputs")
		})
	}
}
