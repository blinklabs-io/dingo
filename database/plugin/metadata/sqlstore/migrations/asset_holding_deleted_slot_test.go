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

// TestAssetHoldingDeletedSlotBackfillCopiesSpendState covers the upgrade of a
// database whose holdings predate the column: every holding takes its
// output's deleted_slot, spent and live, across several batches, and the
// asset index is replaced by the (asset_id, deleted_slot) one.
func TestAssetHoldingDeletedSlotBackfillCopiesSpendState(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	// Later migrations follow this one; run the registry only through it.
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "asset-holding-deleted-slot"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	// Outputs 10, 12 and 14 are spent, 11 and 13 live, 15 has a NULL
	// deleted_slot; 10 and 11 hold two assets each.
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash) VALUES (1, x'01')`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot)
VALUES (10, 1, 0, 5, 40), (11, 1, 1, 5, 0), (12, 1, 2, 5, 41),
       (13, 1, 3, 5, 0), (14, 1, 4, 5, 42), (15, 1, 5, 5, NULL),
       (16, 1, 6, 5, 43)`,
		`INSERT INTO asset_identity (id, policy_id, name)
VALUES (1, x'aa', x''), (2, x'bb', x'01')`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
VALUES (10, 1, '1'), (10, 2, '2'), (11, 1, '3'), (11, 2, '4'),
       (12, 1, '5'), (13, 1, '6'), (14, 2, '7'), (15, 1, '8')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	// Two holdings per batch, so the ranges split one output's holdings
	// from the next and the run needs several batches.
	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	rows, err := db.QueryContext(ctx, `
SELECT h.utxo_id, h.asset_id, h.deleted_slot, u.deleted_slot
FROM asset_holding h JOIN utxo u ON u.id = h.utxo_id
ORDER BY h.utxo_id, h.asset_id`)
	require.NoError(t, err)
	defer rows.Close()
	type holding struct {
		utxoID, assetID int64
		deletedSlot     sql.NullInt64
	}
	var got []holding
	for rows.Next() {
		var h holding
		var utxoDeleted sql.NullInt64
		require.NoError(t, rows.Scan(
			&h.utxoID, &h.assetID, &h.deletedSlot, &utxoDeleted,
		))
		require.Equal(t, utxoDeleted, h.deletedSlot,
			"holding %d/%d", h.utxoID, h.assetID)
		got = append(got, h)
	}
	require.NoError(t, rows.Err())
	slot := func(v int64) sql.NullInt64 {
		return sql.NullInt64{Int64: v, Valid: true}
	}
	require.Equal(t, []holding{
		{10, 1, slot(40)}, {10, 2, slot(40)},
		{11, 1, slot(0)}, {11, 2, slot(0)},
		{12, 1, slot(41)}, {13, 1, slot(0)}, {14, 2, slot(42)},
		{15, 1, sql.NullInt64{}},
	}, got)

	var columns string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT group_concat(name, ',') FROM (
    SELECT name FROM pragma_index_info('idx_asset_holding_asset_deleted')
    ORDER BY seqno
)`).Scan(&columns))
	require.Equal(t, "asset_id,deleted_slot,utxo_id", columns)
	var dropped int
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'index' AND name = 'idx_asset_holding_asset_id'`,
	).Scan(&dropped))
	require.Zero(t, dropped)
}
