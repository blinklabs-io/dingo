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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The aggregate migration runs after every migration that shapes the utxo and
// utxo_spend rows it scans. Only the dictionary migrations, which keep those
// rows and the columns it reads, are chained after it.
func TestScriptLockedSupplyMigrationRunsAfterTheUtxoShapingMigrations(t *testing.T) {
	t.Parallel()
	for dialect, load := range map[string]func() ([]migrations.Migration, error){
		"sqlite":   migrations.SQLiteRegistry,
		"postgres": migrations.PostgresRegistry,
		"mysql":    migrations.MySQLRegistry,
	} {
		registry, err := load()
		require.NoError(t, err)
		position := -1
		for i := range registry {
			if registry[i].Name == "script-locked-supply-aggregate" {
				position = i
			}
		}
		require.GreaterOrEqual(t, position, 0, dialect)
		var after []string
		for _, migration := range registry[position+1:] {
			after = append(after, migration.Name)
		}
		require.Equal(t, []string{
			"utxo-edge-clustered",
			"asset-mint-burn-ids",
			"utxo-address-dictionary",
			"block-nonce-clustered",
			"utxo-credential-dictionary",
			"pool-opcert-clustered",
			"reward-account-output-natural-key",
		}, after, dialect)
	}
}

// The migration seeds the aggregate with the lovelace of the live script
// outputs (a zero total included), at the newest slot the store's tip, outputs and spends record,
// leaves every utxo and utxo_spend row alone, and drops the index the scan
// used.
func TestScriptLockedSupplyMigrationSeedsAggregate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		withScript bool
		withTip    bool
	}{
		{true, true}, {false, true}, {true, false},
	} {
		name := fmt.Sprintf("script_outputs=%v/tip=%v", tc.withScript, tc.withTip)
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			registry, err := migrations.SQLiteRegistry()
			require.NoError(t, err)
			last := registryPosition("script-locked-supply-aggregate") - 1
			// The dictionary migrations chained after the aggregate rebuild
			// the rows it leaves alone, so the run ends at the aggregate.
			registry = registry[:last+1]
			path := filepath.Join(t.TempDir(), "metadata.sqlite")
			migrations.SeedMigratedPrefix(t, path, last)
			db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			ctx := context.Background()
			_, ok := indexSQL(t, db, "idx_utxo_payment_script_amount")
			require.True(t, ok)

			if tc.withTip {
				_, err = db.ExecContext(ctx,
					"INSERT INTO tip (hash, slot, block_number) VALUES (x'01', 4242, 7)")
				require.NoError(t, err)
			}
			// Output 10 and 11 are live script outputs, 12 is a script
			// output spent at slot 90, 13 is spent with no slot, 14 is a key
			// output and 15 has no payment_script.
			rows := `
(10, 1, 0, 10, '5000000', TRUE),
(11, 1, 1, 10, '9000000000000000', TRUE),
(12, 1, 2, 10, '7000000', TRUE),
(13, 1, 3, 10, '8000000', TRUE),
(14, 1, 4, 10, '3000000', FALSE),
(15, 1, 5, 10, '11000000', NULL)`
			if !tc.withScript {
				rows = `
(12, 1, 2, 10, '7000000', TRUE),
(13, 1, 3, 10, '8000000', TRUE),
(14, 1, 4, 10, '3000000', FALSE),
(15, 1, 5, 10, '11000000', NULL)`
			}
			for _, statement := range []string{
				`INSERT INTO "transaction" (id, hash) VALUES (1, x'01'), (2, x'02')`,
				`INSERT INTO utxo (id, tx_id, output_idx, added_slot, amount,
    payment_script) VALUES ` + rows,
				`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (12, 2, 90), (13, NULL, NULL)`,
			} {
				_, err := db.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			want := uint64(9_000_000_000_000_000 + 5_000_000)
			if !tc.withScript {
				want = 0
			}
			before := dumpUtxoRows(t, db)

			run := func() {
				runner := migrations.Runner{
					DB:       db,
					Dialect:  "sqlite",
					Registry: registry,
					Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
				}
				require.NoError(t, runner.Run(ctx))
			}
			run()

			var count int
			require.NoError(t, db.QueryRowContext(
				ctx, "SELECT COUNT(*) FROM script_locked_supply",
			).Scan(&count))
			// A total of zero is seeded too: with no row, a rollback below
			// the seed slot would trim nothing and skip the rebuild, and
			// outputs spent before the migration would read as zero after
			// being restored.
			require.Equal(t, 1, count)
			var slot, total int64
			require.NoError(t, db.QueryRowContext(
				ctx, "SELECT slot, total FROM script_locked_supply",
			).Scan(&slot, &total))
			require.Equal(t, want, uint64(total))
			if tc.withTip {
				require.EqualValues(t, 4242, slot)
			} else {
				// With no tip row the seed sits at the newest slot any
				// utxo or spend row records, so a rollback below it
				// drops the seed and rebuilds by scan.
				require.EqualValues(t, 90, slot)
			}
			_, ok = indexSQL(t, db, "idx_utxo_payment_script_amount")
			require.False(t, ok)
			require.Equal(t, before, dumpUtxoRows(t, db))

			run()
			var again int
			require.NoError(t, db.QueryRowContext(
				ctx, "SELECT COUNT(*) FROM script_locked_supply",
			).Scan(&again))
			require.Equal(t, count, again)
		})
	}
}

func dumpUtxoRows(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`
SELECT u.id, u.added_slot, u.amount, u.payment_script, s.spender_tx_id, s.slot
FROM utxo u LEFT JOIN utxo_spend s ON s.utxo_id = u.id ORDER BY u.id`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id, added int64
		var amount string
		var script, spender, slot sql.NullInt64
		require.NoError(t, rows.Scan(&id, &added, &amount, &script, &spender, &slot))
		out = append(out, fmt.Sprint(id, added, amount, script, spender, slot))
	}
	require.NoError(t, rows.Err())
	return out
}
