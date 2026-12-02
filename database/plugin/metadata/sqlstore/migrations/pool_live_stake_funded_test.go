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

// TestPoolLiveStakeFundedBackfillCountsPositiveStake upgrades a database
// holding reward_live_stake rows (one whose two amounts sum past int64) through pool-live-stake and
// pool-live-stake-funded and checks each pool's funded count: the registered
// delegated rows whose utxo_stake plus reward_stake is positive, an empty
// amount counting as zero. One pool per batch exercises the cursor.
func TestPoolLiveStakeFundedBackfillCountsPositiveStake(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	poolIndex := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "pool-live-stake"
	})
	fundedIndex := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "pool-live-stake-funded"
	})
	require.GreaterOrEqual(t, poolIndex, 0)
	require.Greater(t, fundedIndex, poolIndex)
	registry = registry[:fundedIndex+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, poolIndex)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	_, err = db.ExecContext(ctx, `
INSERT INTO reward_live_stake (
    credential_tag, staking_key, pool_key_hash, utxo_stake, reward_stake,
    total_stake, registered, updated_slot
) VALUES
    (0, x'01', x'a1', '1000', '7', '1007', 1, 1),
    (0, x'02', x'a1', '', '0', '0', 1, 1),
    (0, x'03', x'a1', '', '3', '3', 1, 1),
    (0, x'04', x'a2', '0', '0', '0', 1, 1),
    (0, x'05', x'a3', '500', '0', '500', 1, 1),
    (0, x'06', x'a3', '9000', '9', '9009', 0, 1),
    (0, x'07', NULL, '8000', '8', '8008', 1, 1),
    (0, x'08', x'a4', '4611686018427387904', '4611686018427387904', '9223372036854775808', 1, 1)`)
	require.NoError(t, err)

	for _, index := range []int{poolIndex, fundedIndex} {
		migration := registry[index]
		migration.BatchSize = 1
		registry[index] = migration
	}
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	got := make(map[string][2]int64)
	rows, err := db.QueryContext(ctx,
		`SELECT hex(pool_key_hash), delegators, funded FROM pool_live_stake`)
	require.NoError(t, err)
	for rows.Next() {
		var pool string
		var counts [2]int64
		require.NoError(t, rows.Scan(&pool, &counts[0], &counts[1]))
		got[pool] = counts
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, map[string][2]int64{
		"A1": {3, 2},
		"A2": {1, 0},
		"A3": {1, 1},
		"A4": {1, 1},
	}, got)
}
