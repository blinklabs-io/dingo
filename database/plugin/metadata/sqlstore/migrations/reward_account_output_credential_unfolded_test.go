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
	credentialUnfoldedIndex     = "idx_reward_account_output_credential_unfolded"
	credentialUnfoldedMigration = "reward-account-output-credential-unfolded-index"
)

// TestRewardAccountOutputCredentialUnfoldedIndex upgrades a database holding
// reward outputs in every flag state. The partial credential index is added
// over the unfolded rows only, the full credential index and the table are
// untouched, and replaying the upgrade is a no-op.
func TestRewardAccountOutputCredentialUnfoldedIndex(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == credentialUnfoldedMigration
	})
	require.GreaterOrEqual(t, index, 0, "migration is registered")

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	_, ok := indexSQL(t, db, credentialUnfoldedIndex)
	require.False(t, ok)

	var unfolded int
	for i := range 400 {
		key := make([]byte, 28)
		key[0], key[27] = byte(i), byte(i>>8)
		pool := make([]byte, 28)
		folded := i%3 != 0
		if !folded {
			unfolded++
		}
		_, err := db.Exec(`
INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES (?, ?, 'member', ?, ?, ?, ?, ?, 100, 200, ?)`,
			key, pool, 1+i%4, i%2, fmt.Sprint(1000+i), i%5 != 0, i%11 == 3,
			folded,
		)
		require.NoError(t, err)
	}
	require.Positive(t, unfolded)
	require.Less(t, unfolded, 400)
	before := rewardOutputRowDigest(t, db)
	full, ok := indexSQL(t, db, "idx_reward_account_output_credential_epoch")
	require.True(t, ok)

	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry[:index+1],
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))
	require.NoError(t, runner.Run(ctx), "replaying the upgrade is a no-op")

	require.Equal(t, before, rewardOutputRowDigest(t, db))
	definition, ok := indexSQL(t, db, credentialUnfoldedIndex)
	require.True(t, ok)
	definition = strings.Join(strings.Fields(definition), " ")
	require.Contains(t, definition, "WHERE NOT `folded`")
	require.Contains(t, definition,
		"(`credential_tag`, `staking_key`, `epoch`, `pool_key_hash`, `reward_type`)")
	kept, ok := indexSQL(t, db, "idx_reward_account_output_credential_epoch")
	require.True(t, ok, "the full credential index stays")
	require.Equal(t, full, kept)

	var integrity string
	require.NoError(t, db.QueryRow("PRAGMA integrity_check").Scan(&integrity))
	require.Equal(t, "ok", integrity, "the index matches the table")

	// An index tree keeps entries in its interior cells as well as its
	// leaves, so the cells of every page are the indexed rows.
	var entries int
	require.NoError(t, db.QueryRow(
		`SELECT COALESCE(SUM(ncell), 0) FROM dbstat
WHERE name = ? AND pagetype IN ('leaf', 'internal')`, credentialUnfoldedIndex,
	).Scan(&entries))
	require.Equal(t, unfolded, entries,
		"the index holds only the unfolded rows")
}

// MySQL has no partial indexes and keeps its one credential index over every
// row; PostgreSQL gets the same partial index as SQLite.
func TestRewardAccountOutputCredentialUnfoldedIndexProviders(t *testing.T) {
	t.Parallel()
	find := func(registry func() ([]migrations.Migration, error), dialect string) migrations.SQL {
		t.Helper()
		all, err := registry()
		require.NoError(t, err)
		for _, migration := range all {
			if migration.Name == credentialUnfoldedMigration {
				return migration.SQL[dialect]
			}
		}
		require.Failf(t, "migration not registered", "%s", dialect)
		return migrations.SQL{}
	}
	require.Empty(t, find(migrations.MySQLRegistry, "mysql").Expand)
	postgres := strings.Join(find(migrations.PostgresRegistry, "postgres").Expand, "\n")
	postgres = strings.Join(strings.Fields(postgres), " ")
	require.Contains(t, postgres, `CREATE INDEX IF NOT EXISTS "`+credentialUnfoldedIndex+`"`)
	require.Contains(t, postgres,
		`("credential_tag", "staking_key", "epoch", "pool_key_hash", "reward_type")`)
	require.Contains(t, postgres, `WHERE NOT "folded"`)
	require.NotContains(t, postgres, "`")
}
