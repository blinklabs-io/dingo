//go:build dingo_db_integration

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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPostgresFoldRewardCredits(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	requireFoldRewardCredits(
		t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema), false,
	)
}

func TestPostgresFoldRewardCreditsSharedTxn(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	requireFoldRewardCredits(
		t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema), true,
	)
}

func TestPostgresFoldClaimLocksReadRows(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	requireFoldClaimLocksReadRows(
		t, newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLFoldClaimLocksReadRows(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	requireFoldClaimLocksReadRows(
		t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}

func TestMySQLFoldRewardCredits(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	requireFoldRewardCredits(
		t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database), false,
	)
}

func TestMySQLFoldRewardCreditsSharedTxn(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	requireFoldRewardCredits(
		t, newIntegrationSQLStore(t, "mysql", dsn, "mysql", database), true,
	)
}

// requireFoldRewardCredits folds the shared fixture and requires the pool
// rows to equal the sums recomputed from the credential rows, no credit left
// unfolded, and the account balances to sum to the credits journaled.
func requireFoldRewardCredits(t *testing.T, store *Store, inTxn bool) {
	t.Helper()
	seedFoldFixture(t, store, 40)
	require.Equal(t, 8, foldRound(t, store, 7, inTxn))
	requirePoolLiveStakeMatchesRows(t, store)
	var unfolded int
	require.NoError(t, store.writeDB.QueryRow(store.dialect.Rebind(
		`SELECT COUNT(*) FROM reward_account_output WHERE NOT folded`,
	)).Scan(&unfolded))
	require.Zero(t, unfolded)
	var journal, accounts int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM account_reward_delta WHERE NOT withdrawal`,
	).Scan(&journal))
	require.Equal(t, 54, journal)
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM account WHERE CAST(reward AS DECIMAL(30,0)) > 0`,
	).Scan(&accounts))
	require.Equal(t, 40, accounts)
	var credited, balances string
	require.NoError(t, store.writeDB.QueryRow(`
SELECT COALESCE(SUM(CAST(amount AS DECIMAL(30,0))), 0)
FROM account_reward_delta WHERE NOT withdrawal`).Scan(&credited))
	require.NoError(t, store.writeDB.QueryRow(`
SELECT COALESCE(SUM(CAST(reward AS DECIMAL(30,0))), 0)
FROM account`).Scan(&balances))
	require.NotEqual(t, "0", credited)
	require.Equal(t, credited, balances, "account balances differ from credits")
}

// requireFoldClaimLocksReadRows claims a round in an open transaction and
// requires the account and reward_live_stake rows of the claimed credentials
// to be locked against other transactions. The credit reuses the claim's
// reads and writes balances computed from them, so a row another transaction
// could change before the credit would lose that change.
func requireFoldClaimLocksReadRows(t *testing.T, store *Store) {
	t.Helper()
	w := seedFoldFixture(t, store, 40)
	txn := store.Transaction(context.Background())
	defer func() { _ = txn.Rollback() }()
	claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 1_000, txn)
	require.NoError(t, err)
	require.Len(t, claimed, 54)

	other, err := store.writeDB.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	defer func() { _ = other.Rollback() }()
	for _, table := range []string{"account", "reward_live_stake"} {
		rows, err := other.Query(
			`SELECT staking_key FROM ` + table +
				` WHERE credential_tag = 0 FOR UPDATE SKIP LOCKED`,
		)
		require.NoError(t, err)
		unlocked := make(map[string]struct{})
		for rows.Next() {
			var key []byte
			require.NoError(t, rows.Scan(&key))
			unlocked[string(key)] = struct{}{}
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		exposed := 0
		for _, c := range w.creds {
			if _, ok := unlocked[string(c.stake.Bytes())]; ok {
				exposed++
			}
		}
		require.Zero(
			t, exposed,
			"%s rows of claimed credentials another transaction can lock",
			table,
		)
	}
}
