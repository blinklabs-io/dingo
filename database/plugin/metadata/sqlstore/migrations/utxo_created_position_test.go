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

// TestUtxoCreatedPositionBackfillStampsCreationPosition covers the upgrade
// that adds utxo.created_slot and created_block_index: an output takes its
// producer's application slot and block index, or its added_slot and 0 when
// the producer was never applied, as for an imported output whose producer
// sits at an earlier slot than the anchor it was added at. The backfill runs
// in batches smaller than the table so its cursor is exercised.
func TestUtxoCreatedPositionBackfillStampsCreationPosition(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	// Later migrations follow this one; run the registry only through it.
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "utxo-created-position"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]
	last := registry[index]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash)
VALUES (1, x'01'), (2, x'02'), (3, x'03')`,
		// Producer 1 applied with its outputs; producer 2 applied at slot
		// 30 after its output was imported at anchor slot 90; producer 3
		// never applied.
		`INSERT INTO applied_transaction (tx_id, slot, block_index)
VALUES (1, 40, 3), (2, 30, 6)`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot)
VALUES (10, 1, 0, 40, 0), (11, 1, 1, 40, 55), (12, 2, 0, 90, 0),
       (13, 3, 4, 90, 0)`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	last.BatchSize = 1
	registry[len(registry)-1] = last
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	type position struct{ slot, blockIndex int64 }
	read := func(utxoID int64) position {
		var p position
		require.NoError(t, db.QueryRowContext(ctx,
			`SELECT created_slot, created_block_index FROM utxo WHERE id = ?`,
			utxoID,
		).Scan(&p.slot, &p.blockIndex))
		return p
	}
	require.Equal(t, position{40, 3}, read(10))
	require.Equal(t, position{40, 3}, read(11))
	require.Equal(t, position{30, 6}, read(12))
	require.Equal(t, position{90, 0}, read(13))

	var definition string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master
WHERE type = 'index' AND name = 'idx_utxo_created_position'`,
	).Scan(&definition))
	require.Contains(t, definition,
		"(`created_slot`, `created_block_index`, `output_idx`, `tx_id`)")
}

// TestNativeSQLMigrationsKeepTheirBackfill checks that a migration whose
// PostgreSQL or MySQL statements are native SQL rather than translated from
// SQLite still carries the backfill the SQLite registry gives it. The
// utxo-created-position expand adds its columns with no fill, so without the
// backfill every existing output keeps a NULL creation position on those
// engines. MySQL alone skips the partial-index backfills, since it has no
// partial indexes.
func TestNativeSQLMigrationsKeepTheirBackfill(t *testing.T) {
	t.Parallel()
	sqlite, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	backfilled := make(map[string]string, len(sqlite))
	for _, migration := range sqlite {
		if migration.Backfill != nil {
			backfilled[migration.Name] = migration.BackfillRevision
		}
	}
	require.Contains(t, backfilled, "utxo-created-position")
	for dialect, load := range map[string]func() ([]migrations.Migration, error){
		"postgres": migrations.PostgresRegistry,
		"mysql":    migrations.MySQLRegistry,
	} {
		registry, err := load()
		require.NoError(t, err)
		for _, migration := range registry {
			revision, want := backfilled[migration.Name]
			switch migration.Name {
			case "utxo-spender-partial-indexes",
				"utxo-staking-partial-indexes",
				"utxo-spent-staking-index":
				if dialect == "mysql" {
					want = false
				}
			}
			require.Equal(t, want, migration.Backfill != nil,
				"%s %s backfill", dialect, migration.Name)
			if want {
				require.Equal(t, revision, migration.BackfillRevision,
					"%s %s backfill revision", dialect, migration.Name)
			}
		}
	}
}
