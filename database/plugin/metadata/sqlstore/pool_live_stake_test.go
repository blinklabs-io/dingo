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
	"context"
	"database/sql"
	"math"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// requirePoolLiveStakeMatchesRows checks every pool_live_stake row against
// the sums recomputed from reward_live_stake and the pending credits, column
// by column. A pool with no delegators may keep a row of zeros.
func requirePoolLiveStakeMatchesRows(t testing.TB, store *Store) {
	t.Helper()
	ctx := context.Background()
	want, err := store.poolLiveStakeShares(ctx, store.writeDB, "1 = 1", nil)
	require.NoError(t, err)
	rows, err := store.writeDB.QueryContext(ctx, `
SELECT pool_key_hash, utxo_stake, reward_stake, pending_reward, delegators,
       funded
FROM pool_live_stake`)
	require.NoError(t, err)
	got := make(map[string]poolLiveStakeChange)
	for rows.Next() {
		var pool []byte
		var c poolLiveStakeChange
		require.NoError(t, rows.Scan(
			&pool, &c.utxo, &c.reward, &c.pending, &c.delegators, &c.funded,
		))
		if !c.zero() {
			got[string(pool)] = c
		}
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	expected := make(map[string]poolLiveStakeChange)
	for _, key := range want.order {
		if c := want.byPool[key]; !c.zero() {
			expected[key] = c
		}
	}
	require.Equal(t, expected, got, "pool_live_stake rows")
	requirePoolFundedMatchesRows(t, store, got)
}

// requirePoolFundedMatchesRows counts, straight from the reward_live_stake
// rows, the registered delegators of each pool with a positive utxo_stake or
// a positive reward_stake and compares them with the stored funded column.
func requirePoolFundedMatchesRows(
	t testing.TB,
	store *Store,
	stored map[string]poolLiveStakeChange,
) {
	t.Helper()
	rows, err := store.writeDB.Query(`
SELECT pool_key_hash, utxo_stake, reward_stake FROM reward_live_stake
WHERE registered = TRUE AND pool_key_hash IS NOT NULL
  AND LENGTH(pool_key_hash) > 0`)
	require.NoError(t, err)
	defer rows.Close()
	positive := func(raw sql.NullString) bool {
		if !raw.Valid || raw.String == "" {
			return false
		}
		value, err := parseUint64("funded component", raw.String)
		require.NoError(t, err)
		return value > 0
	}
	want := make(map[string]int64)
	for rows.Next() {
		var pool []byte
		var utxo, reward sql.NullString
		require.NoError(t, rows.Scan(&pool, &utxo, &reward))
		if positive(utxo) || positive(reward) {
			want[string(pool)]++
		}
	}
	require.NoError(t, rows.Err())
	for pool, c := range stored {
		require.Equal(t, want[pool], c.funded, "funded of pool %x", []byte(pool))
	}
	for pool, funded := range want {
		require.Equal(t, funded, stored[pool].funded, "funded of pool %x", []byte(pool))
	}
}

// requirePoolLiveStakeMatchesScan checks the maintained per-pool rows and the
// network totals read from them against the account scans they replace:
// GetStakeByPools and GetRewardBalanceByPools for every pool an account or a
// row names, summed over the active pools for the totals.
func requirePoolLiveStakeMatchesScan(
	t *testing.T,
	store *Store,
	stage string,
) {
	t.Helper()
	requirePoolLiveStakeMatchesRows(t, store)
	rows, err := store.writeDB.Query(`
SELECT pool FROM account WHERE pool IS NOT NULL
UNION SELECT pool_key_hash FROM pool_live_stake`)
	require.NoError(t, err)
	var pools [][]byte
	for rows.Next() {
		var pool []byte
		require.NoError(t, rows.Scan(&pool))
		pools = append(pools, pool)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())

	utxo, delegators, err := store.GetStakeByPools(pools, nil)
	require.NoError(t, err, stage)
	rewards, err := store.GetRewardBalanceByPools(pools, nil)
	require.NoError(t, err, stage)
	got, gotDelegators, err := store.GetPoolLiveStakes(pools, nil)
	require.NoError(t, err, stage)
	for _, pool := range pools {
		key := string(pool)
		require.Equal(t, utxo[key]+rewards[key], got[key],
			"%s: live stake of pool %x", stage, pool)
		require.Equal(t, delegators[key], gotDelegators[key],
			"%s: delegators of pool %x", stage, pool)
	}

	active, err := store.GetActivePoolKeyHashes(nil)
	require.NoError(t, err, stage)
	activeUtxo, _, err := store.GetStakeByPools(active, nil)
	require.NoError(t, err, stage)
	activeRewards, err := store.GetRewardBalanceByPools(active, nil)
	require.NoError(t, err, stage)
	var wantUtxo, wantRewards uint64
	for _, pool := range active {
		wantUtxo += activeUtxo[string(pool)]
		wantRewards += activeRewards[string(pool)]
	}
	totalUtxo, err := store.GetActivePoolStakeTotal(nil)
	require.NoError(t, err, stage)
	require.Equal(t, wantUtxo, totalUtxo, "%s: network UTxO stake", stage)
	totalRewards, err := store.GetActivePoolRewardBalanceTotal(nil)
	require.NoError(t, err, stage)
	require.Equal(t, wantRewards, totalRewards, "%s: network rewards", stage)
}

// TestPoolLiveStakeMatchesAccountScan drives every writer of the per-pool
// rows through a workload -- registration, delegation, payments,
// redelegation, withdrawals, reward credits, a credited round with folds and
// claims, deregistration, pool retirement, a rollback and a rebuild -- and
// after each step requires the rows and the network totals to equal the
// account scans.
func TestPoolLiveStakeMatchesAccountScan(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	w := newStakeWorkload(t, store, 32, 4)
	// The last pool never registers, so the totals must leave it out.
	for _, pool := range w.pools[:3] {
		seedActivePool(t, store, pool)
	}
	seedPoolTip(t, store)
	check := func(stage string) {
		t.Helper()
		requirePoolLiveStakeMatchesScan(t, store, stage)
	}
	sum := func(column string) int64 {
		t.Helper()
		var total int64
		require.NoError(t, store.writeDB.QueryRow(
			`SELECT COALESCE(SUM(`+column+`), 0) FROM pool_live_stake`,
		).Scan(&total))
		return total
	}

	w.register(8)
	check("register")
	w.epochBoundary(1)
	check("reward credit")
	require.Positive(t, w.syncBlocks(4, 14))
	check("payments, redelegations and withdrawals")
	rollbackSlot := w.slot

	ctx := context.Background()
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 1, BoundarySlot: w.slot + 1},
		nil,
	))
	check("credited round")
	require.Positive(t, sum("pending_reward"))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 1, BoundarySlot: w.slot + 1},
		nil,
	))
	check("re-credited round")
	require.NoError(t, store.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{{
			StakingKey:   w.creds[2].stake.Bytes(),
			PoolKeyHash:  w.creds[2].pool,
			RewardType:   "leader",
			Epoch:        1,
			Amount:       types.Uint64(555),
			Spendable:    true,
			CapturedSlot: w.slot,
			BoundarySlot: w.slot,
		}},
		nil,
	))
	check("output saved into a credited round")
	w.slot += 2
	require.Positive(t, w.syncBlocks(3, 14))
	check("redelegations with pending credits")

	pending := sum("pending_reward")
	claimed, err := store.ClaimUnfoldedRewardCredits(1, 5, nil)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	check("claim")
	require.Less(t, sum("pending_reward"), pending)
	require.NoError(t, store.FoldPendingRewardAccountOutputs(
		0, w.creds[10].stake.Bytes(), nil,
	))
	check("fold pending")
	_, err = store.ClaimPendingRewardCreditsForCredential(
		0, w.creds[11].stake.Bytes(), nil,
	)
	require.NoError(t, err)
	check("claim credential")
	require.NoError(t, store.FoldRewardAccountOutputs(
		[]uint64{1}, 0, w.creds[12].stake.Bytes(), nil,
	))
	check("fold epochs")

	delegators := sum("delegators")
	w.block(func(txn types.Txn) {
		for _, c := range w.creds[20:24] {
			w.apply(txn, stakeTxSpec{
				outputs:     []*stakeWorkloadCred{c},
				deregister:  true,
				outputValue: 1_000_000,
			})
		}
	})
	check("deregistration")
	require.Equal(t, delegators-4, sum("delegators"))

	require.NoError(t, store.ClearDelegationsToRetiredPool(
		w.pools[0], w.slot, nil,
	))
	check("pool retirement")
	_, retired, err := store.GetPoolLiveStakes(w.pools[:1], nil)
	require.NoError(t, err)
	require.Zero(t, retired[string(w.pools[0])])

	txn := store.Transaction(ctx)
	require.NoError(t, store.DeleteRewardStateAfterSlot(rollbackSlot, txn))
	require.NoError(t, store.DeleteAccountRewardsAfterSlot(rollbackSlot, txn))
	require.NoError(t, store.RestoreAccountStateAtSlot(rollbackSlot, txn))
	require.NoError(t, store.DeleteCertificatesAfterSlot(rollbackSlot, txn))
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(rollbackSlot, txn))
	require.NoError(t, store.DeleteUtxosAfterSlot(rollbackSlot, txn))
	require.NoError(t, txn.Commit())
	check("rollback")

	require.NoError(t, store.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{{
			StakingKey:   w.creds[1].stake.Bytes(),
			PoolKeyHash:  w.pools[1],
			RewardType:   "member",
			Epoch:        7,
			Amount:       types.Uint64(777),
			Spendable:    true,
			CapturedSlot: w.slot,
			BoundarySlot: w.slot,
		}},
		nil,
	))
	require.NoError(t, store.SetPendingRewardCreditRounds(
		[]models.RewardCreditRound{{SnapshotEpoch: 7, BoundarySlot: w.slot}},
		nil,
	))
	check("replaced credited rounds")
	require.NoError(t, store.DeleteRewardOutputsForEpoch(7, nil))
	check("credited outputs deleted")

	require.NoError(t, store.RebuildRewardLiveStake(w.slot, nil))
	check("rebuild")
}

// TestPoolLiveStakeRangeRebuildMovesShares rebuilds reward_live_stake in key
// ranges of one credential, from running totals, over rows whose pools no
// longer match their accounts, and requires each committed range to leave
// the per-pool rows equal to the rows.
func TestPoolLiveStakeRangeRebuildMovesShares(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	store.rewardLiveStakeBatchSize = 1
	w := newStakeWorkload(t, store, 6, 2)
	w.register(6)
	requirePoolLiveStakeMatchesRows(t, store)
	_, err := store.writeDB.Exec(
		`UPDATE account SET pool = ? WHERE pool = ?`, w.pools[1], w.pools[0],
	)
	require.NoError(t, err)
	batches := 0
	require.NoError(t, store.rebuildRewardLiveStakeInBatches(
		w.slot,
		func(fn func(types.Txn) error) error {
			txn := store.Transaction(context.Background())
			if err := fn(txn); err != nil {
				_ = txn.Rollback()
				return err
			}
			return txn.Commit()
		},
		func(int64) error {
			batches++
			requirePoolLiveStakeMatchesRows(t, store)
			return nil
		},
	))
	require.Greater(t, batches, 1)
	_, delegators, err := store.GetPoolLiveStakes(w.pools, nil)
	require.NoError(t, err)
	require.EqualValues(t, 6, delegators[string(w.pools[1])])
	require.Zero(t, delegators[string(w.pools[0])])
}

// TestActivePoolTotalsReadNoAccounts proves the network totals read the
// per-pool rows: neither query plan touches account or reward_live_stake.
func TestActivePoolTotalsReadNoAccounts(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	conn, err := store.writeDB.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	for _, columns := range [][]string{
		{"pls.utxo_stake"}, {"pls.reward_stake", "pls.pending_reward"},
	} {
		plan := connQueryPlan(t, conn, store.poolLiveStakeTotalsQuery(columns),
			int64(1), int64(1), int64(1))
		require.Contains(t, plan, "SEARCH pls USING PRIMARY KEY")
		for _, table := range []string{
			" account", "reward_live_stake", "reward_account_output",
		} {
			require.NotContains(t, strings.ToLower(plan), table, plan)
		}
	}
}

// TestPoolLiveStakeFollowsImportedAccountWriters proves the account writers
// that restore an import baseline or deactivate stale accounts move their
// credentials' shares between pools in the same transaction.
func TestPoolLiveStakeFollowsImportedAccountWriters(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	w := newStakeWorkload(t, store, 8, 3)
	for _, pool := range w.pools {
		seedActivePool(t, store, pool)
	}
	seedPoolTip(t, store)
	w.register(8)
	requirePoolLiveStakeMatchesScan(t, store, "register")

	moved, dropped := w.creds[0], w.creds[1]
	target := w.pools[0]
	if string(target) == string(moved.pool) {
		target = w.pools[1]
	}
	baseline := w.slot + 1
	for _, row := range []struct {
		cred   *stakeWorkloadCred
		pool   []byte
		active bool
	}{{moved, target, true}, {dropped, nil, false}} {
		_, err := store.writeDB.Exec(`
INSERT INTO account_import_baseline (
    credential_tag, staking_key, pool, drep, drep_type, active, added_slot,
    deposit_amount
) VALUES (0, ?, ?, NULL, 0, ?, ?, NULL)`,
			row.cred.stake.Bytes(), row.pool, row.active, baseline,
		)
		require.NoError(t, err)
	}
	restored, err := store.RestoreImportedAccountStates(baseline, nil)
	require.NoError(t, err)
	require.Equal(t, 2, restored)
	requirePoolLiveStakeMatchesScan(t, store, "restore")

	require.NoError(t, store.DeactivateAccounts(nil, []models.StakeCredentialRef{
		models.NewStakeCredentialRef(0, w.creds[2].stake.Bytes()),
		models.NewStakeCredentialRef(0, w.creds[3].stake.Bytes()),
	}, baseline+1))
	requirePoolLiveStakeMatchesScan(t, store, "deactivate")
}

// TestGetActivePoolStakeTotalRejectsTotalPastUint64 proves per-pool rows that
// each fit in int64 but sum past uint64 are an error rather than a wrapped or
// failed sum, on SQLite as on the wide-sum dialects.
func TestGetActivePoolStakeTotalRejectsTotalPastUint64(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	for i := range 3 {
		pool := []byte(strings.Repeat(string(rune('a'+i)), 28))
		seedActivePool(t, store, pool)
		_, err := store.writeDB.Exec(`
INSERT INTO pool_live_stake (
    pool_key_hash, utxo_stake, reward_stake, pending_reward, delegators
) VALUES (?, ?, ?, ?, 1)`,
			pool, int64(math.MaxInt64), int64(math.MaxInt64),
			int64(math.MaxInt64),
		)
		require.NoError(t, err)
	}
	seedPoolTip(t, store)

	_, err := store.GetActivePoolStakeTotal(nil)
	require.ErrorContains(t, err, "outside uint64")
	_, err = store.GetActivePoolRewardBalanceTotal(nil)
	require.ErrorContains(t, err, "outside uint64")
}
