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
// unfolded, and every credit in an account balance.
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
}
