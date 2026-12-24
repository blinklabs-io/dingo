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

// TestPoolLiveStakeBackfillSumsExistingRows upgrades a database holding
// reward_live_stake rows and reward credits and checks each pool's row: the
// registered rows delegated to it, with empty amounts as zero, plus the
// spendable, unguarded, unfolded credits of credited rounds of those
// credentials. One pool per batch exercises the cursor.
func TestPoolLiveStakeBackfillSumsExistingRows(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "pool-live-stake"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	for _, statement := range []string{
		// Pool a1: two registered delegators, one with an empty UTxO total.
		// Pool a2: one registered delegator; an unregistered row and a row
		// with no pool count nowhere.
		`INSERT INTO reward_live_stake (
    credential_tag, staking_key, pool_key_hash, utxo_stake, reward_stake,
    total_stake, registered, updated_slot
) VALUES
    (0, x'01', x'a1', '1000', '7', '1007', 1, 1),
    (0, x'02', x'a1', '', '3', '3', 1, 1),
    (1, x'03', x'a2', '500', '0', '500', 1, 1),
    (0, x'04', x'a2', '9000', '9', '9009', 0, 1),
    (0, x'05', NULL, '8000', '8', '8008', 1, 1)`,
		`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot)
VALUES (5, 100)`,
		`INSERT INTO reward_account_output (
    staking_key, pool_key_hash, reward_type, epoch, credential_tag, amount,
    spendable, guarded, captured_slot, boundary_slot, folded
) VALUES
    (x'01', x'a1', 'member', 5, 0, '40', 1, 0, 90, 100, 0),
    (x'01', x'a1', 'leader', 5, 0, '11', 1, 0, 90, 100, 1),
    (x'01', x'a2', 'member', 5, 0, '13', 1, 1, 90, 100, 0),
    (x'02', x'a1', 'member', 5, 0, '17', 0, 0, 90, 100, 0),
    (x'02', x'a1', 'member', 6, 0, '19', 1, 0, 90, 100, 0),
    (x'03', x'a2', 'member', 5, 1, '2', 1, 0, 90, 100, 0),
    (x'03', x'a2', 'member', 5, 0, '23', 1, 0, 90, 100, 0),
    (x'04', x'a2', 'member', 5, 0, '29', 1, 0, 90, 100, 0)`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	last := registry[index]
	last.BatchSize = 1
	registry[index] = last
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	type sums struct{ utxo, reward, pending, delegators int64 }
	got := make(map[string]sums)
	rows, err := db.QueryContext(ctx, `
SELECT hex(pool_key_hash), utxo_stake, reward_stake, pending_reward, delegators
FROM pool_live_stake`)
	require.NoError(t, err)
	for rows.Next() {
		var pool string
		var row sums
		require.NoError(t, rows.Scan(
			&pool, &row.utxo, &row.reward, &row.pending, &row.delegators,
		))
		got[pool] = row
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, map[string]sums{
		"A1": {utxo: 1000, reward: 10, pending: 40, delegators: 2},
		"A2": {utxo: 500, reward: 0, pending: 2, delegators: 1},
	}, got)
}
