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

package migrations

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDatumIndexerProfileRegistryIsRestricted(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"sqlite", "postgres", "mysql"} {
		t.Run(dialect, func(t *testing.T) {
			t.Parallel()
			registry, err := IndexerProfileRegistry("datum_index", dialect)
			require.NoError(t, err)
			require.Len(t, registry, 2)
			require.Equal(t, int64(1), registry[0].Version)
			require.Equal(t, int64(2), registry[1].Version)
			require.Contains(t, strings.Join(registry[1].SQL[dialect].Expand, "\n"), "datum_occurrence")
			statements := strings.ToLower(strings.Join(
				registry[0].SQL[dialect].Expand,
				"\n",
			))
			for _, table := range datumProfileTables {
				require.Contains(t, statements, table)
			}
			// The unique index behind uni_datum_hash serves every lookup,
			// so the redundant index the full schema drops is never created.
			require.NotContains(t, statements, "idx_datum_hash")
			for _, table := range []string{
				"address_transaction", "transaction", "utxo",
			} {
				require.NotContains(t, statements, "create table if not exists `"+table+"`")
				require.NotContains(t, statements, `create table if not exists "`+table+`"`)
			}
		})
	}
}

func TestIndexerProfileRegistryRejectsUnknownProfile(t *testing.T) {
	t.Parallel()
	_, err := IndexerProfileRegistry("future", "sqlite")
	require.ErrorContains(t, err, `unknown IndexerDB profile "future"`)
}

func TestDatumOccurrenceUpgradeRebuildsDerivedProgress(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	registry, err := IndexerProfileRegistry("datum_index", "sqlite")
	require.NoError(t, err)
	runner := Runner{
		DB: db, Dialect: "sqlite", Registry: registry[:1],
		Locker: NewProcessLocker(),
	}
	ctx := t.Context()
	require.NoError(t, runner.Run(ctx))
	for _, statement := range []string{
		"INSERT INTO datum (hash, raw_datum, added_slot) VALUES (x'01', x'02', 30)",
		"INSERT INTO backfill_checkpoint (phase, last_slot, completed) VALUES ('datum_index/v1', 30, 1)",
		"INSERT INTO sync_state (sync_key, value) VALUES ('storage_feature/datum_index/v1/floor', '30'), ('other', 'keep')",
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err)
	}
	runner.Registry = registry
	require.NoError(t, runner.Run(ctx))
	require.NoError(t, runner.Run(ctx))
	for _, query := range []string{
		"SELECT COUNT(*) FROM datum",
		"SELECT COUNT(*) FROM datum_occurrence",
		"SELECT COUNT(*) FROM backfill_checkpoint WHERE phase = 'datum_index/v1'",
		"SELECT COUNT(*) FROM sync_state WHERE sync_key = 'storage_feature/datum_index/v1/floor'",
	} {
		var count int
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&count))
		require.Zero(t, count, query)
	}
	var other string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT value FROM sync_state WHERE sync_key = 'other'").Scan(&other))
	require.Equal(t, "keep", other)
}
