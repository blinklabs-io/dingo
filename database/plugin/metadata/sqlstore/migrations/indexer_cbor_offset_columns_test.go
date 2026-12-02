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

// TestIndexerCborOffsetColumnsMoveEntriesIntoRows covers the upgrade of an
// IndexerDB that kept its CBOR entries in utxo_offset and transaction_offset:
// each entry lands in the cbor_offset column of its row across several
// batches, a row without an entry stays NULL, an entry without a row is
// dropped, and the tables are removed.
func TestIndexerCborOffsetColumnsMoveEntriesIntoRows(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "indexer-cbor-offset-columns"
	})
	require.GreaterOrEqual(t, index, 0, "the migration is not registered")
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()
	// Output 13 and transaction 3 have no entry; the entries of hashes ff and
	// fe belong to no row.
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash)
VALUES (1, x'01'), (2, x'02'), (3, x'03')`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot)
VALUES (10, 1, 0, 5, 0), (11, 1, 1, 5, 0), (12, 2, 0, 5, 0), (13, 3, 0, 5, 0)`,
		`INSERT INTO applied_transaction (tx_id, slot)
VALUES (1, 5), (2, 5), (3, 5)`,
		`INSERT INTO utxo_offset (tx_id, output_idx, data)
VALUES (x'01', 0, x'a0'), (x'01', 1, x'a1'), (x'02', 0, x'a2'),
       (x'ff', 0, x'bb')`,
		`INSERT INTO transaction_offset (hash, data)
VALUES (x'01', x'b1'), (x'02', x'b2'), (x'fe', x'cc')`,
	} {
		_, err := db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	// Two rows per batch, so each table needs several batches.
	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	collect := func(query string) map[int64][]byte {
		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		got := map[int64][]byte{}
		for rows.Next() {
			var id int64
			var data []byte
			require.NoError(t, rows.Scan(&id, &data))
			got[id] = data
		}
		require.NoError(t, rows.Err())
		return got
	}
	require.Equal(t, map[int64][]byte{
		10: {0xa0}, 11: {0xa1}, 12: {0xa2}, 13: nil,
	}, collect(`SELECT id, cbor_offset FROM utxo`))
	require.Equal(t, map[int64][]byte{
		1: {0xb1}, 2: {0xb2}, 3: nil,
	}, collect(`SELECT tx_id, cbor_offset FROM applied_transaction`))

	var tables int
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'table' AND name IN ('utxo_offset', 'transaction_offset')`,
	).Scan(&tables))
	require.Zero(t, tables)
}
