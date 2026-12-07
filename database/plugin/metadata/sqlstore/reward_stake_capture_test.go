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
	"bytes"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

func captureCred(i int) []byte { return bytes.Repeat([]byte{0xc0 + byte(i)}, 28) }

func capturePool(i int) []byte { return bytes.Repeat([]byte{0xd0 + byte(i)}, 28) }

func sortedRefs(refs []models.StakeCredentialRef) []string {
	out := make([]string, 0, len(refs))
	for _, ref := range refs {
		out = append(out, ref.MapKey())
	}
	slices.Sort(out)
	return out
}

// runStakeCaptureScenario drives the capture bookkeeping of one store: what a
// capture begun after a stored set reads, how a delta write stores it, and
// when the base stops being usable.
func runStakeCaptureScenario(t *testing.T, store *Store) {
	t.Helper()
	pool := func(i int) []byte { return capturePool(i) }
	for i := range 6 {
		require.NoError(t, store.ImportAccount(&models.Account{
			StakingKey: captureCred(i), Pool: pool(i % 2), AddedSlot: 10,
			Active: true,
		}, nil))
		require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
			Address: []byte("addr_capture"),
			TxId:    bytes.Repeat([]byte{byte(i + 1)}, 32), StakingKey: captureCred(i),
			Amount: types.Uint64(1000 * uint64(i+1)), AddedSlot: 20,
		}))
	}
	input := func(epoch uint64, i, poolIndex int, stake uint64) *models.RewardStakeInput {
		return &models.RewardStakeInput{
			Epoch: epoch, PoolKeyHash: pool(poolIndex), StakingKey: captureCred(i),
			Stake: types.Uint64(stake), Registered: true, CapturedSlot: 99,
			BoundarySlot: 100,
		}
	}

	// With no stored set the first capture has no base.
	base, err := store.BeginRewardStakeCapture(1, 0, nil)
	require.NoError(t, err)
	require.Nil(t, base)
	first := []*models.RewardStakeInput{}
	for i := range 6 {
		first = append(first, input(1, i, i%2, 1000*uint64(i+1)))
	}
	require.NoError(t, store.SaveRewardStakeInputSet(1, first, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(1, true, nil, nil))

	// Changes after the capture began: one credential gains stake, a new one
	// registers on the first pool, and a new unregistered one holds stake.
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		Address: []byte("addr_capture"),
		TxId:    bytes.Repeat([]byte{0x77}, 32), StakingKey: captureCred(2),
		Amount: 500, AddedSlot: 30,
	}))
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: captureCred(6), Pool: pool(0), AddedSlot: 31, Active: true,
	}))
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		Address: []byte("addr_capture"),
		TxId:    bytes.Repeat([]byte{0x78}, 32), StakingKey: captureCred(6),
		Amount: 7000, AddedSlot: 31,
	}))
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: captureCred(7), Pool: pool(0), AddedSlot: 32, Active: false,
	}))
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		Address: []byte("addr_capture"),
		TxId:    bytes.Repeat([]byte{0x79}, 32), StakingKey: captureCred(7),
		Amount: 800, AddedSlot: 32,
	}))

	base, err = store.BeginRewardStakeCapture(2, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, base)
	require.Equal(t, uint64(1), base.BaseEpoch)
	dirty := slices.Clone(base.Dirty)
	require.Equal(t, sortedRefs([]models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, captureCred(2)),
		models.NewStakeCredentialRef(0, captureCred(6)),
	}), sortedRefs(dirty), "an unregistered credential has no stake input")
	totals := map[string]models.RewardPoolLiveStake{}
	for _, entry := range base.Pools {
		totals[string(entry.PoolKeyHash)] = entry
	}
	require.Equal(t, models.RewardPoolLiveStake{
		PoolKeyHash: pool(0), Stake: 1000 + 3500 + 5000 + 7000, Delegators: 4, Funded: 4,
	}, totals[string(pool(0))])
	require.Equal(t, models.RewardPoolLiveStake{
		PoolKeyHash: pool(1), Stake: 2000 + 4000 + 6000, Delegators: 3, Funded: 3,
	}, totals[string(pool(1))])

	rows, err := store.GetLiveStakeInputsForCredentials(dirty, 0, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	var write []*models.RewardStakeInput
	for _, row := range rows {
		row.Epoch, row.CapturedSlot, row.BoundarySlot = 2, 199, 200
		write = append(write, row)
	}
	require.NoError(t, store.SaveRewardStakeInputDelta(2, 199, 200, write, dirty, nil, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(2, true, nil, nil))
	got, err := store.GetRewardStakeInputs(2, nil)
	require.NoError(t, err)
	byCred := map[string]*models.RewardStakeInput{}
	for _, row := range got {
		byCred[string(row.StakingKey)] = row
	}
	require.Len(t, got, 7)
	require.Equal(t, types.Uint64(3500), byCred[string(captureCred(2))].Stake)
	require.Equal(t, pool(0), byCred[string(captureCred(6))].PoolKeyHash)
	require.Equal(t, types.Uint64(2000), byCred[string(captureCred(1))].Stake)
	earlier, err := store.GetRewardStakeInputs(1, nil)
	require.NoError(t, err)
	require.Len(t, earlier, 6, "the earlier epoch is unchanged")
	require.Equal(t, uint64(2), mustCount(t, store, "reward_stake_input_epoch"))

	// A capture of an epoch with a set stored above it, and one after a full
	// write of a set, have no usable base.
	base, err = store.BeginRewardStakeCapture(2, 0, nil)
	require.NoError(t, err)
	require.Nil(t, base)
	_, err = store.BeginRewardStakeCapture(3, 0, nil)
	require.NoError(t, err)
	require.NoError(t, store.SaveRewardStakeInputSet(3, []*models.RewardStakeInput{
		input(3, 1, 1, 1000),
	}, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(3, true, nil, nil))
	base, err = store.BeginRewardStakeCapture(4, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, base)
	require.NoError(t, store.SaveRewardStakeInputSet(4, []*models.RewardStakeInput{
		input(4, 1, 1, 1000),
	}, nil))
	err = store.SaveRewardStakeInputDelta(4, 1, 2, nil, nil, nil, nil)
	require.ErrorIs(t, err, ErrRewardStakeCaptureUnusable)

	// A full write of the set a capture finalized takes its base away.
	require.NoError(t, store.FinalizeRewardStakeCapture(4, true, nil, nil))
	require.NoError(t, store.SaveRewardStakeInputSet(4, []*models.RewardStakeInput{
		input(4, 1, 1, 2000),
	}, nil))
	base, err = store.BeginRewardStakeCapture(5, 0, nil)
	require.NoError(t, err)
	require.Nil(t, base)
}

func TestRewardStakeCaptureSQLite(t *testing.T) {
	t.Parallel()
	runStakeCaptureScenario(t, newManagementTestStore(t))
}

func mustCount(t *testing.T, store *Store, table string) uint64 {
	t.Helper()
	var n uint64
	require.NoError(t, store.readDB.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
	return n
}

// A rewrite of reward_live_stake rows that names no credential leaves no dirty
// set to read, so the next capture reads every credential.
func TestRewardStakeCaptureBaseEndsAtBulkRewrite(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	require.NoError(t, store.CreateAccount(nil, &models.Account{
		StakingKey: captureCred(0), Pool: capturePool(0), AddedSlot: 10, Active: true,
	}))
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		Address: []byte("addr_capture"), TxId: bytes.Repeat([]byte{1}, 32),
		StakingKey: captureCred(0), Amount: 100, AddedSlot: 20,
	}))
	_, err := store.BeginRewardStakeCapture(1, 0, nil)
	require.NoError(t, err)
	require.NoError(t, store.SaveRewardStakeInputSet(1, []*models.RewardStakeInput{{
		Epoch: 1, PoolKeyHash: capturePool(0), StakingKey: captureCred(0),
		Stake: 100, Registered: true, CapturedSlot: 1, BoundarySlot: 2,
	}}, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(1, true, nil, nil))
	base, err := store.BeginRewardStakeCapture(2, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, base, "the set just stored is a usable base")
	require.NoError(t, store.SaveRewardStakeInputDelta(2, 3, 4, nil, nil, nil, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(2, true, nil, nil))

	require.NoError(t, store.RebuildRewardLiveStake(50, nil))
	base, err = store.BeginRewardStakeCapture(3, 0, nil)
	require.NoError(t, err)
	require.Nil(t, base)
}

func TestSaveRewardStakeInputDeltaRejectsNilInput(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	err := store.SaveRewardStakeInputDelta(
		2, 1, 2, []*models.RewardStakeInput{nil}, nil, nil, nil,
	)
	require.ErrorContains(t, err, "input is nil")
}
