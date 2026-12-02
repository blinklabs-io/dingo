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
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// TestUtxoSpendRowsMigrationMovesSpentState upgrades a database whose outputs
// carry their spend in deleted_slot and spent_at_tx_id: every spent output
// gets a utxo_spend row with its slot and spender across several batches,
// live outputs get none, the columns and their indexes are gone from the
// rebuilt utxo table, and the rows, ids and holdings that hang off the table
// survive the rebuild.
func TestUtxoSpendRowsMigrationMovesSpentState(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	// Later migrations follow this one; run the registry only through it.
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "utxo-spend-rows"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	// Outputs 10, 12 and 14 are spent with a spender, 16 is spent with none,
	// 11 and 13 are live, 15 has a NULL deleted_slot.
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash) VALUES (1, x'01'), (2, x'02')`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot,
    spent_at_tx_id, amount, created_slot)
VALUES (10, 1, 0, 5, 40, 2, '100', 5), (11, 1, 1, 5, 0, NULL, '101', 5),
       (12, 1, 2, 5, 41, 2, '102', 5), (13, 1, 3, 5, 0, NULL, '103', 5),
       (14, 1, 4, 5, 42, 2, '104', 5), (15, 1, 5, 5, NULL, NULL, '105', 5),
       (16, 1, 6, 5, 43, NULL, '106', 5)`,
		// Two outputs created and deleted again leave the id sequence ahead of
		// the highest id the table holds.
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, amount)
VALUES (17, 1, 7, 5, '107'), (18, 1, 8, 5, '108')`,
		`DELETE FROM utxo WHERE id IN (17, 18)`,
		`INSERT INTO asset_identity (id, policy_id, name) VALUES (1, x'aa', x'')`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
VALUES (10, 1, '1'), (11, 1, '2'), (12, 1, '3'), (15, 1, '4')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	// Two outputs per batch, so the ranges split the spent rows and the run
	// needs several batches before the swap.
	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	var liveIDs string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT group_concat(id, ',') FROM (
    SELECT u.id FROM utxo u
    WHERE NOT EXISTS (SELECT 1 FROM utxo_spend s WHERE s.utxo_id = u.id)
    ORDER BY u.id
)`).Scan(&liveIDs))
	require.Equal(t, "11,13", liveIDs, "legacy unknown outputs stay out of live queries")

	type spend struct {
		utxoID  int64
		spender sql.NullInt64
		slot    sql.NullInt64
	}
	rows, err := db.QueryContext(ctx,
		`SELECT utxo_id, spender_tx_id, slot FROM utxo_spend ORDER BY utxo_id`)
	require.NoError(t, err)
	defer rows.Close()
	var got []spend
	for rows.Next() {
		var s spend
		require.NoError(t, rows.Scan(&s.utxoID, &s.spender, &s.slot))
		got = append(got, s)
	}
	require.NoError(t, rows.Err())
	two := sql.NullInt64{Int64: 2, Valid: true}
	require.Equal(t, []spend{
		{10, two, sql.NullInt64{Int64: 40, Valid: true}},
		{12, two, sql.NullInt64{Int64: 41, Valid: true}},
		{14, two, sql.NullInt64{Int64: 42, Valid: true}},
		{15, sql.NullInt64{}, sql.NullInt64{}},
		{16, sql.NullInt64{}, sql.NullInt64{Int64: 43, Valid: true}},
	}, got)

	var columns, indexes string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT group_concat(name, ',') FROM (
    SELECT name FROM pragma_table_info('utxo') ORDER BY cid)`).Scan(&columns))
	require.Equal(t, "id,tx_id,output_idx,collateral_return_for_tx_id,"+
		"payment_key,staking_key,credential_tag,datum_hash,amount,"+
		"payment_script,added_slot,created_slot,created_block_index,cbor_offset",
		columns)
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT group_concat(name, ',') FROM (
    SELECT name FROM sqlite_master
    WHERE type = 'index' AND tbl_name IN ('utxo', 'utxo_spend', 'asset_holding')
      AND name LIKE 'idx_%' ORDER BY name)`).Scan(&indexes))
	require.Equal(t, "idx_asset_holding_asset_id,idx_utxo_added_slot,"+
		"idx_utxo_collateral_return_for_tx_id,idx_utxo_created_position,"+
		"idx_utxo_datum_hash,idx_utxo_payment_key,"+
		"idx_utxo_payment_script_amount,idx_utxo_spend_slot,"+
		"idx_utxo_spend_spender_tx_id,idx_utxo_staking_amount,"+
		"idx_utxo_staking_key,idx_utxo_tx_id_output_idx", indexes)

	var outputs, holdings, holdingColumns int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM utxo`).Scan(&outputs))
	require.Equal(t, 7, outputs)
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM asset_holding`).Scan(&holdings))
	require.Equal(t, 4, holdings, "the rebuild must not cascade into holdings")
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM pragma_table_info('asset_holding')`).Scan(&holdingColumns))
	require.Equal(t, 3, holdingColumns)

	// The id sequence continues where the replaced table left off.
	result, err := db.ExecContext(ctx, `
INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (1, 9, 6, '109')`)
	require.NoError(t, err)
	id, err := result.LastInsertId()
	require.NoError(t, err)
	require.EqualValues(t, 19, id)

	// A spend row goes with its output.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, `PRAGMA foreign_keys = ON`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `DELETE FROM utxo WHERE id = 10`)
	require.NoError(t, err)
	var remaining int
	require.NoError(t, conn.QueryRowContext(ctx, `
SELECT COUNT(*) FROM utxo_spend WHERE utxo_id = 10`).Scan(&remaining))
	require.Zero(t, remaining)
}

// TestUtxoSpendRowsMigrationCarriesCborOffsets upgrades a database that still
// holds its CBOR entries in utxo_offset and has spent outputs: the entries
// move into cbor_offset, and the rebuilt utxo table keeps them for spent and
// live outputs alike while the spent state moves into utxo_spend.
func TestUtxoSpendRowsMigrationCarriesCborOffsets(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	offsets := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "indexer-cbor-offset-columns"
	})
	spends := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "utxo-spend-rows"
	})
	require.GreaterOrEqual(t, offsets, 0)
	require.Equal(t, offsets+1, spends, "utxo-spend-rows must follow the offsets")
	registry = registry[:spends+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, offsets)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	// Output 10 is spent, 11 is live, 12 is spent and has no entry.
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash) VALUES (1, x'01'), (2, x'02')`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot,
    spent_at_tx_id, created_slot)
VALUES (10, 1, 0, 5, 40, 2, 5), (11, 1, 1, 5, 0, NULL, 5),
       (12, 1, 2, 5, 41, 2, 5)`,
		`INSERT INTO utxo_offset (tx_id, output_idx, data)
VALUES (x'01', 0, x'a0'), (x'01', 1, x'a1')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	rows, err := db.QueryContext(ctx,
		`SELECT id, cbor_offset FROM utxo ORDER BY id`)
	require.NoError(t, err)
	defer rows.Close()
	got := map[int64][]byte{}
	for rows.Next() {
		var id int64
		var data []byte
		require.NoError(t, rows.Scan(&id, &data))
		got[id] = data
	}
	require.NoError(t, rows.Err())
	require.Equal(t, map[int64][]byte{
		10: {0xa0}, 11: {0xa1}, 12: nil,
	}, got)
	var spent int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM utxo_spend`).Scan(&spent))
	require.Equal(t, 2, spent)
}
