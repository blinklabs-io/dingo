//go:build dingo_extra_plugins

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

package migrations_test

import (
	"database/sql"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

func TestUtxoSpendRowsMigrationOnPostgres(t *testing.T) {
	t.Parallel()
	exerciseUtxoSpendRows(t, newPostgresAssetSplitEngine(t, "dingo_spend_rows"))
}

func TestUtxoSpendRowsMigrationOnMySQL(t *testing.T) {
	t.Parallel()
	exerciseUtxoSpendRows(t, newMySQLAssetSplitEngine(t, "dingo_spend_rows"))
}

// exerciseUtxoSpendRows upgrades a database whose outputs carry their spend in
// deleted_slot and spent_at_tx_id, on a real server: every spent output gets a
// spend row across several batches, the columns and their indexes are gone,
// the holdings survive, and a replay of the finished migration is a no-op.
func exerciseUtxoSpendRows(t *testing.T, e *assetSplitEngine) {
	t.Helper()
	index := slices.IndexFunc(e.registry, func(m migrations.Migration) bool {
		return m.Name == "utxo-spend-rows"
	})
	require.GreaterOrEqual(t, index, 1)
	e.run(t, e.registry[:index])

	transaction := `"transaction"`
	if e.dialect == "mysql" {
		transaction = "`transaction`"
	}
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := e.db.Exec(e.query(query), args...)
		require.NoError(t, err, query)
	}
	exec(`INSERT INTO `+transaction+` (hash) VALUES (?), (?)`,
		[]byte{1}, []byte{2})
	var producer, spender int64
	require.NoError(t, e.db.QueryRow(e.query(
		`SELECT id FROM `+transaction+` WHERE hash = ?`), []byte{1}).Scan(&producer))
	require.NoError(t, e.db.QueryRow(e.query(
		`SELECT id FROM `+transaction+` WHERE hash = ?`), []byte{2}).Scan(&spender))
	// Outputs 0, 2 and 4 are spent with a spender, 6 is spent with none, 1
	// and 3 are live.
	for i, row := range []struct {
		deleted int64
		spender any
	}{
		{40, spender}, {0, nil}, {41, spender}, {0, nil}, {42, spender},
		{0, nil}, {43, nil},
	} {
		exec(`INSERT INTO utxo (tx_id, output_idx, added_slot, deleted_slot,
    spent_at_tx_id, amount) VALUES (?, ?, 5, ?, ?, '1')`,
			producer, i, row.deleted, row.spender)
	}
	exec(`INSERT INTO asset_identity (policy_id, name) VALUES (?, ?)`,
		[]byte{0xaa}, []byte{})
	exec(`INSERT INTO asset_holding (utxo_id, asset_id, amount, deleted_slot)
SELECT u.id, i.id, '1', u.deleted_slot FROM utxo u, asset_identity i
WHERE u.output_idx IN (0, 1, 2)`)

	// Two outputs per batch, so the ranges split the spent rows.
	e.registry[index].BatchSize = 2
	e.run(t, e.registry[:index+1])

	rows, err := e.db.Query(`
SELECT u.output_idx, s.slot, s.spender_tx_id
FROM utxo_spend s JOIN utxo u ON u.id = s.utxo_id ORDER BY u.output_idx`)
	require.NoError(t, err)
	defer rows.Close()
	type spend struct {
		output  int64
		slot    int64
		spender sql.NullInt64
	}
	var got []spend
	for rows.Next() {
		var s spend
		require.NoError(t, rows.Scan(&s.output, &s.slot, &s.spender))
		got = append(got, s)
	}
	require.NoError(t, rows.Err())
	named := sql.NullInt64{Int64: spender, Valid: true}
	require.Equal(t, []spend{
		{0, 40, named}, {2, 41, named}, {4, 42, named},
		{6, 43, sql.NullInt64{}},
	}, got)

	for _, column := range [][2]string{
		{"utxo", "deleted_slot"}, {"utxo", "spent_at_tx_id"},
		{"asset_holding", "deleted_slot"},
	} {
		require.False(t, e.columnExists(t, column[0], column[1]), "%v", column)
	}
	for _, name := range []string{
		"idx_utxo_spent_at_tx_id", "idx_utxo_deleted_staking_amount",
		"idx_utxo_staking_deleted_amount", "idx_utxo_deleted_payment_script",
		"idx_utxo_live_datum_hash",
	} {
		require.False(t, e.indexExists(t, "utxo", name), name)
	}
	for _, name := range []string{
		"idx_utxo_staking_amount", "idx_utxo_payment_script_amount",
		"idx_utxo_datum_hash", "idx_utxo_tx_id_output_idx",
	} {
		require.True(t, e.indexExists(t, "utxo", name), name)
	}
	require.True(t, e.indexExists(t, "utxo_spend", "idx_utxo_spend_slot"))
	require.True(t, e.indexExists(t,
		"utxo_spend", "idx_utxo_spend_spender_tx_id"))
	require.True(t, e.indexExists(t,
		"asset_holding", "idx_asset_holding_asset_id"))
	var holdings int
	require.NoError(t, e.db.QueryRow(
		`SELECT COUNT(*) FROM asset_holding`).Scan(&holdings))
	require.Equal(t, 3, holdings)

	// An interrupted contract phase reruns whole.
	exec(`UPDATE schema_migrations SET phase = 'contract', dirty = ?,
completed_at = NULL WHERE version = ?`, true, e.registry[index].Version)
	e.run(t, e.registry[:index+1])
	require.True(t, e.indexExists(t, "utxo_spend", "idx_utxo_spend_slot"))
}
