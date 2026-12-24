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
	"database/sql"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

func testSpendSlotIndex(t *testing.T, store *Store) {
	t.Helper()
	// The rollback un-spend and the spent-output history read the spend rows
	// by slot: the output at index i is spent at slot i, and index 0 is live.
	for i, spendSlot := range []int{0, 3, 7} {
		producer := fixtureIdentityRow(t, store, 0, []byte{byte(i + 1)})
		_, err := store.writeDB.Exec(store.dialect.Rebind(
			"INSERT INTO utxo (tx_id, output_idx, credential_tag, "+
				"staking_key, added_slot, amount, payment_script) "+
				"VALUES (?, ?, 0, ?, 1, '100', FALSE)",
		), producer, spendSlot, []byte{9})
		require.NoError(t, err)
	}
	_, err := store.writeDB.Exec(
		"INSERT INTO utxo_spend (utxo_id, slot) " +
			"SELECT id, output_idx FROM utxo WHERE output_idx > 0",
	)
	require.NoError(t, err)
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(5, nil))
	var spent []int64
	rows, err := store.writeDB.Query("SELECT slot FROM utxo_spend")
	require.NoError(t, err)
	for rows.Next() {
		var slot int64
		require.NoError(t, rows.Scan(&slot))
		spent = append(spent, slot)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, []int64{3}, spent, "only the output spent after slot 5 is un-spent")
	history, err := store.GetUtxosWithHistory(&models.UtxoHistoryQuery{
		MatchAllAddresses: true,
		Status:            models.UtxoHistoryStatusSpent,
		Limit:             10,
	}, nil)
	require.NoError(t, err)
	require.Len(t, history, 1)
	requireSpendRangeUsesIndex(t, store)
}

// requireSpendRangeUsesIndex plans the rollback un-spend and stake-reference
// statements over a table with many live rows and a few spent ones: both must
// range over idx_utxo_spend_slot.
func requireSpendRangeUsesIndex(t *testing.T, store *Store) {
	t.Helper()
	// Each output names its own producer's identity row.
	transaction := store.dialect.QuoteIdentifier("transaction")
	var seed []string
	if store.dialect.Name() == "postgres" {
		seed = []string{
			"INSERT INTO " + transaction + " (hash) " +
				"SELECT decode(lpad(to_hex(g), 64, '0'), 'hex') " +
				"FROM generate_series(1, 50000) g",
			"INSERT INTO utxo (tx_id, output_idx, credential_tag, " +
				"staking_key, added_slot, amount, payment_script) " +
				"SELECT t.id, 100, 0, " +
				"decode(lpad(to_hex(g % 997), 56, '0'), 'hex'), g, '100', FALSE " +
				"FROM generate_series(1, 50000) g JOIN " + transaction +
				" t ON t.hash = decode(lpad(to_hex(g), 64, '0'), 'hex')",
			"INSERT INTO utxo_spend (utxo_id, slot) " +
				"SELECT id, added_slot FROM utxo " +
				"WHERE output_idx = 100 AND added_slot % 50 = 0",
		}
	} else {
		const series = "WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL " +
			"SELECT n + 1 FROM g WHERE n < 50000) "
		seed = []string{
			"SET SESSION cte_max_recursion_depth = 100000",
			"INSERT INTO " + transaction + " (hash) " + series +
				"SELECT UNHEX(LPAD(HEX(n), 64, '0')) FROM g",
			"INSERT INTO utxo (tx_id, output_idx, credential_tag, " +
				"staking_key, added_slot, amount, payment_script) " +
				series + "SELECT t.id, 100, 0, " +
				"UNHEX(LPAD(HEX(n % 997), 56, '0')), n, '100', FALSE FROM g JOIN " +
				transaction + " t ON t.hash = UNHEX(LPAD(HEX(n), 64, '0'))",
			"INSERT INTO utxo_spend (utxo_id, slot) " +
				"SELECT id, added_slot FROM utxo " +
				"WHERE output_idx = 100 AND added_slot % 50 = 0",
		}
	}
	for _, statement := range seed {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err)
	}
	for _, analyze := range []string{"utxo", "utxo_spend"} {
		statement := "ANALYZE TABLE " + analyze
		if store.dialect.Name() == "postgres" {
			statement = "ANALYZE " + analyze
		}
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err)
	}

	// The slot is bound as a literal, as a custom plan sees it: a generic
	// plan cannot know that the range is selective.
	explain := func(statement string) string {
		t.Helper()
		ctx := t.Context()
		conn, err := store.writeDB.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		rows, err := conn.QueryContext(ctx,
			"EXPLAIN "+strings.Replace(statement, "?", "49000", 1))
		require.NoError(t, err)
		defer rows.Close()
		columns, err := rows.Columns()
		require.NoError(t, err)
		var out []string
		for rows.Next() {
			cells := make([]sql.NullString, len(columns))
			dest := make([]any, len(columns))
			for i := range cells {
				dest[i] = &cells[i]
			}
			require.NoError(t, rows.Scan(dest...))
			for _, cell := range cells {
				out = append(out, cell.String)
			}
		}
		require.NoError(t, rows.Err())
		return strings.Join(out, " | ")
	}
	for name, statement := range map[string]string{
		"un-spend":    utxoUnspendAfterSlotQuery,
		"stake sweep": utxoStakeRefsDeletedAfterSlotQuery,
	} {
		require.Contains(t, explain(statement), "idx_utxo_spend_slot", name)
	}
}

func TestPostgresSpendSlotIndex(t *testing.T) {
	t.Parallel()
	dsn, schema := newPostgresIntegrationSchema(t)
	testSpendSlotIndex(
		t,
		newIntegrationSQLStore(t, "pgx", dsn, "postgres", schema),
	)
}

func TestMySQLSpendSlotIndex(t *testing.T) {
	t.Parallel()
	dsn, database := newMySQLIntegrationDatabase(t)
	testSpendSlotIndex(
		t,
		newIntegrationSQLStore(t, "mysql", dsn, "mysql", database),
	)
}
