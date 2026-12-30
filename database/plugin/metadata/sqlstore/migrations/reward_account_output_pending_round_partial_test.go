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
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

const (
	pendingRoundIndex     = "idx_reward_account_output_pending_round"
	pendingRoundMigration = "reward-account-output-pending-round-partial-index"
	unfoldedPredicate     = "`spendable` = TRUE AND `guarded` = FALSE AND `folded` = FALSE"
)

// TestRewardAccountOutputPendingRoundIndexBecomesPartial upgrades a database
// holding reward outputs in every flag state. The index is rebuilt over the
// unfolded credits only, the table is untouched, and the index holds one entry
// per unfolded credit.
func TestRewardAccountOutputPendingRoundIndexBecomesPartial(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == pendingRoundMigration
	})
	require.GreaterOrEqual(t, index, 0)

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	definition, ok := indexSQL(t, db, pendingRoundIndex)
	require.True(t, ok)
	require.NotContains(t, definition, "WHERE")

	var unfolded int
	for i := range 400 {
		key := make([]byte, 28)
		key[0], key[27] = byte(i), byte(i>>8)
		pool := make([]byte, 28)
		spendable, guarded, folded := i%5 != 0, i%11 == 3, i%3 != 0
		if spendable && !guarded && !folded {
			unfolded++
		}
		_, err := db.Exec(`
INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES (?, ?, 'member', ?, ?, ?, ?, ?, 100, 200, ?)`,
			key, pool, 1+i%4, i%2, fmt.Sprint(1000+i), spendable, guarded,
			folded,
		)
		require.NoError(t, err)
	}
	require.Positive(t, unfolded)
	require.Less(t, unfolded, 400)
	before := rewardOutputRowDigest(t, db)

	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry[:index+1],
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))
	require.NoError(t, runner.Run(ctx), "replaying the upgrade is a no-op")

	require.Equal(t, before, rewardOutputRowDigest(t, db))
	definition, ok = indexSQL(t, db, pendingRoundIndex)
	require.True(t, ok)
	require.Contains(t, definition, "WHERE "+unfoldedPredicate)
	require.Contains(t, definition,
		"(`spendable`, `guarded`, `folded`, `epoch`)")

	var integrity string
	require.NoError(t, db.QueryRow("PRAGMA integrity_check").Scan(&integrity))
	require.Equal(t, "ok", integrity, "the index matches the table")

	// Every entry sits in a leaf cell of the index tree, so the count of
	// cells is the count of indexed rows.
	var entries int
	require.NoError(t, db.QueryRow(
		`SELECT COALESCE(SUM(ncell), 0) FROM dbstat
WHERE name = ? AND pagetype = 'leaf'`, pendingRoundIndex,
	).Scan(&entries))
	require.Equal(t, unfolded, entries,
		"the index holds only the unfolded credits")
}

// MySQL has no partial indexes, so it keeps the index over every row;
// PostgreSQL gets the same partial index as SQLite.
func TestRewardAccountOutputPendingRoundPartialIndexProviders(t *testing.T) {
	t.Parallel()
	find := func(registry func() ([]migrations.Migration, error), dialect string) migrations.SQL {
		t.Helper()
		all, err := registry()
		require.NoError(t, err)
		for _, migration := range all {
			if migration.Name == pendingRoundMigration {
				return migration.SQL[dialect]
			}
		}
		require.Failf(t, "migration not registered", "%s", dialect)
		return migrations.SQL{}
	}
	require.Empty(t, find(migrations.MySQLRegistry, "mysql").Expand)
	postgres := strings.Join(find(migrations.PostgresRegistry, "postgres").Expand, "\n")
	require.Contains(t, postgres, `DROP INDEX IF EXISTS "`+pendingRoundIndex+`"`)
	require.Contains(t, postgres, `CREATE INDEX IF NOT EXISTS "`+pendingRoundIndex+`"`)
	require.Contains(t, postgres, `("spendable", "guarded", "folded", "epoch")`)
	require.Contains(t, postgres, `WHERE "spendable" = TRUE AND "guarded" = FALSE AND "folded" = FALSE`)
	require.NotContains(t, postgres, "`")
}
