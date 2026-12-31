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
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The table is clustered on its natural key: no surrogate id, and no unique
// index holding a second copy of the key.
func TestRewardAccountOutputStoresNaturalKeyOnce(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(context.Background()))

	var withoutRowid bool
	require.NoError(t, db.QueryRow(`SELECT wr FROM pragma_table_list
WHERE schema = 'main' AND name = 'reward_account_output'`).Scan(&withoutRowid))
	require.True(t, withoutRowid,
		"reward_account_output is a rowid table beside a unique natural-key index")
	var copies int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*)
FROM pragma_index_list('reward_account_output')
WHERE "unique" = 1 AND origin <> 'pk'`).Scan(&copies))
	require.Zero(t, copies, "a unique index repeats the natural key")

	// Every entry of an index of a WITHOUT ROWID table carries the whole
	// primary key, so only the credential reads may have one over every row.
	rows, err := db.Query(`SELECT name FROM
pragma_index_list('reward_account_output')
WHERE origin <> 'pk' AND partial = 0 ORDER BY name`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var whole []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		whole = append(whole, name)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"idx_reward_account_output_credential_epoch"},
		whole, "an index over every row holds another copy of the key")
}

// The copy is stopped after its first batch and resumed: every row must arrive
// once, through batches that end inside an epoch, and the secondary indexes
// must come back. A pending deferred-index rebuild keeps its index dropped.
func TestRewardAccountOutputNaturalKeyMigrationKeepsRows(t *testing.T) {
	t.Parallel()
	for _, deferredRebuild := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred=%t", deferredRebuild), func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "metadata.sqlite")
			position := registryPosition("reward-account-output-natural-key")
			migrations.SeedMigratedPrefix(t, path, position-1)
			db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })

			for i := range 120 {
				staking, pool := make([]byte, 28), make([]byte, 28)
				staking[0], pool[0] = byte(i), byte(i%7)
				// The empty pool hash sorts before every other.
				if i%11 == 0 {
					pool = []byte{}
				}
				_, err := db.Exec(`
INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					staking, pool, []string{"leader", "member"}[i%2], i%3, i%2,
					fmt.Sprint(1000+i), i%5 != 0, i%4 == 0, i, 2*i, i%3 == 0,
				)
				require.NoError(t, err)
			}
			if deferredRebuild {
				_, err := db.Exec(
					`DROP INDEX idx_reward_account_output_credential_epoch`)
				require.NoError(t, err)
				_, err = db.Exec(
					`INSERT INTO sync_state (sync_key, value) VALUES (?, '1')`,
					deferred.SyncStateKey)
				require.NoError(t, err)
			}
			before := rewardOutputRows(t, db)
			require.Len(t, before, 120)

			registry, err := migrations.SQLiteRegistry()
			require.NoError(t, err)
			interrupted := slices.Clone(registry)
			migration := &interrupted[position-1]
			migration.BatchSize = 8
			backfill := migration.Backfill
			stopped := errors.New("stopped")
			batches := 0
			migration.Backfill = func(
				ctx context.Context, batch migrations.Batch,
			) (migrations.BatchResult, error) {
				if batches++; batches > 2 {
					return migrations.BatchResult{}, stopped
				}
				return backfill(ctx, batch)
			}
			runner := migrations.Runner{
				DB:       db,
				Dialect:  "sqlite",
				Registry: interrupted,
				Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
			}
			require.ErrorIs(t, runner.Run(ctx), stopped)

			migration.Backfill = backfill
			require.NoError(t, runner.Run(ctx))
			require.NoError(t, runner.Run(ctx), "replaying is a no-op")
			require.Equal(t, before, rewardOutputRows(t, db))

			var missing, slots int
			require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM (
SELECT DISTINCT captured_slot, epoch FROM reward_account_output
EXCEPT SELECT captured_slot, epoch FROM reward_account_output_slot)`,
			).Scan(&missing))
			require.Zero(t, missing, "a rollback would miss these outputs")
			require.NoError(t, db.QueryRow(
				`SELECT COUNT(*) FROM reward_account_output_slot`,
			).Scan(&slots))
			require.Equal(t, 120, slots)

			want := []string{
				"idx_reward_account_output_credential_epoch",
				"idx_reward_account_output_credential_unfolded",
				"idx_reward_account_output_pending_round",
			}
			if deferredRebuild {
				want = slices.Delete(want, 0, 1)
			}
			var indexes []string
			for _, name := range rewardOutputIndexNames(t, db) {
				if !strings.HasPrefix(name, "sqlite_autoindex_") {
					indexes = append(indexes, name)
				}
			}
			require.Equal(t, want, indexes)
		})
	}
}

// rewardOutputRows renders every column but the surrogate id, in natural-key
// order.
func rewardOutputRows(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`
SELECT format('%d %s %d %s %s %s %d %d %d %d %d', epoch, hex(pool_key_hash),
    credential_tag, hex(staking_key), reward_type, amount, spendable, guarded,
    captured_slot, boundary_slot, folded)
FROM reward_account_output
ORDER BY epoch, pool_key_hash, credential_tag, staking_key, reward_type`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var ret []string
	for rows.Next() {
		var row string
		require.NoError(t, rows.Scan(&row))
		ret = append(ret, row)
	}
	require.NoError(t, rows.Err())
	return ret
}
