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
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

const pendingRoundPartialIndexName = "reward-pending-round-partial-index"

func pendingRoundPartialIndexMigration(
	t *testing.T,
	registry []migrations.Migration,
) migrations.Migration {
	t.Helper()
	for _, migration := range registry {
		if migration.Name == pendingRoundPartialIndexName {
			return migration
		}
	}
	t.Fatal("pending round partial-index migration missing")
	return migrations.Migration{}
}

func TestPendingRoundPartialIndexMigrationPerDialect(t *testing.T) {
	t.Parallel()
	sqlite, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	postgres, err := migrations.PostgresRegistry()
	require.NoError(t, err)
	mysql, err := migrations.MySQLRegistry()
	require.NoError(t, err)

	sqliteSQL := pendingRoundPartialIndexMigration(t, sqlite).SQL["sqlite"]
	require.Len(t, sqliteSQL.Expand, 1)
	require.Len(t, sqliteSQL.Contract, 1)
	require.Contains(t, sqliteSQL.Expand[0], "WHERE `spendable` = TRUE")
	require.Contains(t, sqliteSQL.Contract[0],
		"idx_reward_account_output_pending_round")

	postgresSQL := pendingRoundPartialIndexMigration(t, postgres).SQL["postgres"]
	require.Len(t, postgresSQL.Expand, 2)
	require.Len(t, postgresSQL.Contract, 1)
	require.Contains(t, postgresSQL.Expand[0],
		"DROP INDEX CONCURRENTLY IF EXISTS")
	require.Contains(t, postgresSQL.Expand[1],
		"CREATE INDEX CONCURRENTLY")
	require.Contains(t, postgresSQL.Expand[1],
		"WHERE \"spendable\" = TRUE")
	require.Contains(t, postgresSQL.Contract[0],
		"DROP INDEX CONCURRENTLY IF EXISTS")

	mysqlSQL := pendingRoundPartialIndexMigration(t, mysql).SQL["mysql"]
	require.Empty(t, mysqlSQL.Expand)
	require.Empty(t, mysqlSQL.Contract)
}

func TestPendingRoundPartialIndexMigrationKeepsRowsAndReplays(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	migration := pendingRoundPartialIndexMigration(t, registry)
	migration.After = 1 // Run the shipped migration against this compact schema.
	runner := migrations.Runner{
		DB: db, Dialect: "sqlite",
		Registry: []migrations.Migration{
			{
				Version:          1,
				Name:             "test-initial",
				BackfillRevision: "none",
				SQL: map[string]migrations.SQL{
					"sqlite": {Expand: []string{
						`CREATE TABLE reward_account_output (
                        id INTEGER PRIMARY KEY, spendable BOOLEAN,
                        guarded BOOLEAN, folded BOOLEAN, epoch INTEGER)`,
						`INSERT INTO reward_account_output VALUES
                        (1, TRUE, FALSE, FALSE, 3),
                        (2, TRUE, FALSE, TRUE, 3),
                        (3, FALSE, FALSE, FALSE, 3),
                        (4, TRUE, TRUE, FALSE, 3)`,
						`CREATE INDEX idx_reward_account_output_pending_round
                        ON reward_account_output(spendable, guarded,
                        folded, epoch)`,
					}},
				},
			},
			migration,
		},
		Locker: migrations.NewProcessLocker(),
	}
	require.NoError(t, runner.Run(context.Background()))
	require.NoError(t, runner.Run(context.Background()))

	var definition string
	require.NoError(t, db.QueryRow(`SELECT sql FROM sqlite_master
        WHERE type='index' AND name='idx_reward_account_output_pending_unfolded'`).Scan(&definition))
	require.Contains(t, definition, "WHERE")
	require.ErrorIs(t, db.QueryRow(`SELECT sql FROM sqlite_master
        WHERE type='index' AND name='idx_reward_account_output_pending_round'`).Scan(&definition),
		sql.ErrNoRows)
	var count int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM reward_account_output`).Scan(&count))
	require.Equal(t, 4, count)
	rows, err := db.Query(`SELECT id FROM reward_account_output
        INDEXED BY idx_reward_account_output_pending_unfolded
        WHERE spendable=TRUE AND guarded=FALSE AND folded=FALSE`)
	require.NoError(t, err)
	defer rows.Close()
	var ids []int
	for rows.Next() {
		var id int
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []int{1}, ids)
}
