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

const (
	fullCredentialIndex     = "idx_reward_account_output_credential_epoch"
	unfoldedCredentialIndex = "idx_reward_account_output_credential_unfolded"
)

// The deferred-index cycle of an IndexerDB catch-up drops the full credential
// index and keeps the partial one of unfolded rows; the rebuild restores the
// full index.
func TestDeferredCycleDropsOnlyTheFullRewardCredentialIndex(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)

	require.NoError(t, store.DropDeferredIndexes())
	missing, err := store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Contains(t, missing, fullCredentialIndex)
	require.NotContains(t, missing, unfoldedCredentialIndex)
	var kept int
	require.NoError(t, store.readDB.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`,
		unfoldedCredentialIndex,
	).Scan(&kept))
	require.Equal(t, 1, kept, "the partial index stays resident")

	require.NoError(t, store.BuildDeferredIndexes())
	missing, err = store.MissingDeferredIndexes()
	require.NoError(t, err)
	require.Empty(t, missing)
}

// MySQL has no partial index to serve the unfolded reads, so its one
// credential index is never dropped.
func TestMySQLKeepsTheRewardCredentialIndexResident(t *testing.T) {
	t.Parallel()
	require.False(t, MySQLDialect().CanDropIndex(
		fullCredentialIndex, "reward_account_output"))
	require.True(t, SQLiteDialect().CanDropIndex(
		fullCredentialIndex, "reward_account_output"))
	require.True(t, PostgresDialect().CanDropIndex(
		fullCredentialIndex, "reward_account_output"))
}

// With the full credential index dropped, the read of folded credits by
// credential must not run once per batch of credentials, each of which would
// search the credited rounds' epochs for its credentials. The rounds are read
// once and filtered in memory, and the result is the one the index gives.
func TestHistoricalRewardsWithoutFullCredentialIndexReadFoldedCreditsOnce(
	t *testing.T,
) {
	t.Parallel()
	const credentials = 1000
	store, recorder := newRecordingSQLiteStore(t)
	ensureWatermark(t, store)
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))
	selected := make(map[historicalRewardKey]struct{}, credentials)
	pool := bytesRepeat(0x31, 28)
	outputs := make([]*models.RewardAccountOutput, 0, credentials)
	for i := range credentials {
		key := bytesRepeat(0x40, 28)
		key[26], key[27] = byte(i), byte(i>>8)
		require.NoError(t, store.CreateAccount(nil, &models.Account{
			StakingKey: key, Active: true, Reward: types.Uint64(1000),
		}))
		selected[historicalRewardKey{tag: 0, key: string(key)}] = struct{}{}
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch: 5, StakingKey: key, PoolKeyHash: pool, RewardType: "member",
			Amount: types.Uint64(uint64(1 + i%50)), Spendable: true,
			CapturedSlot: 500, BoundarySlot: 500,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	// Fold two of every three credits: a folded credit reached account.reward
	// without a journal row, and the read must take it back out.
	_, err := store.writeDB.Exec(
		`UPDATE reward_account_output SET folded = (amount % 3 <> 0)`)
	require.NoError(t, err)

	read := func() map[historicalRewardKey]uint64 {
		t.Helper()
		ret, err := store.historicalRewardsAtBoundary(
			t.Context(), store.writeDB, 499, 0, selected,
		)
		require.NoError(t, err)
		return ret
	}
	unjournaledReads := func(from int) int {
		var n int
		for _, statement := range recorder.snapshot()[from:] {
			if strings.Contains(statement,
				"SELECT rao.credential_tag, rao.staking_key, rao.amount, rao.boundary_slot") {
				n++
			}
		}
		return n
	}

	mark := len(recorder.snapshot())
	withIndex := read()
	require.Equal(t, 3, unjournaledReads(mark),
		"with the index each batch of 400 credentials searches it")

	_, err = store.writeDB.Exec(`DROP INDEX ` + fullCredentialIndex)
	require.NoError(t, err)
	mark = len(recorder.snapshot())
	without := read()
	require.Equal(t, 1, unjournaledReads(mark),
		"without the index the credited rounds are read once, not per batch")
	require.Equal(t, withIndex, without)

	var folded, taken int
	for ref, reward := range without {
		require.Contains(t, selected, ref)
		if reward < 1000 {
			taken++
		}
		if reward != 1000 {
			folded++
		}
	}
	require.Len(t, without, credentials, "folded %d", folded)
	require.Positive(t, taken, "folded credits are taken back out of the reward")
}
