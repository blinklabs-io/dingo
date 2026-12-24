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
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/blake2b"
)

// Redeemers stored before redeemer_data existed are named by the hash of
// their data, across batches, so a datum lookup finds them too.
func TestRedeemerDataBackfill(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(registry, func(m migrations.Migration) bool {
		return m.Name == "redeemer-data-hash-index"
	})
	require.GreaterOrEqual(t, index, 0)
	registry = registry[:index+1]

	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	migrations.SeedMigratedPrefix(t, path, index)
	db, err := sql.Open("sqlite", "file:"+path+"?"+testDBPragmas)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()

	for id := 1; id <= 2; id++ {
		_, err := db.ExecContext(ctx,
			`INSERT INTO "transaction" (id, hash) VALUES (?, ?)`,
			id, bytes.Repeat([]byte{byte(id)}, 32))
		require.NoError(t, err)
	}
	redeemers := []struct {
		tx, tag, index int
		data           []byte
	}{
		{1, 0, 0, []byte{0x01}},
		{1, 1, 0, []byte{0xd8, 0x79, 0x80}},
		{2, 0, 0, []byte{0x01}}, // the same data in another transaction
		{2, 0, 1, []byte{0x9f, 0x02, 0xff}},
		{2, 3, 4, []byte{0x40}},
	}
	for i, r := range redeemers {
		_, err := db.ExecContext(ctx, `
INSERT INTO redeemer (id, transaction_id, tag, "index", data, ex_units_memory, ex_units_cpu)
VALUES (?, ?, ?, ?, ?, 1, 1)`, i+1, r.tx, r.tag, r.index, r.data)
		require.NoError(t, err)
	}

	// The writer may already have stored a row for a redeemer, as a node
	// running this release does for blocks it applies before the backfill
	// reaches them. The backfill must leave such a row as it is.
	written := bytes.Repeat([]byte{0xee}, 32)
	_, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS `redeemer_data` "+
		"(`transaction_id` integer NOT NULL,`tag` integer NOT NULL,"+
		"`index` integer NOT NULL,`hash` blob NOT NULL,"+
		"PRIMARY KEY (`transaction_id`,`tag`,`index`))")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx,
		`INSERT INTO redeemer_data (transaction_id, tag, "index", hash) VALUES (1, 0, 0, ?)`,
		written)
	require.NoError(t, err)

	registry[index].BatchSize = 2
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry,
		Locker:   migrations.NewFileLocker(path + ".migrate.lock"),
	}
	require.NoError(t, runner.Run(ctx))

	for i, r := range redeemers {
		hash := blake2b.Sum256(r.data)
		want := hash[:]
		if i == 0 {
			want = written
		}
		var stored []byte
		require.NoError(t, db.QueryRowContext(ctx, `
SELECT hash FROM redeemer_data
WHERE transaction_id = ? AND tag = ? AND "index" = ?`,
			r.tx, r.tag, r.index).Scan(&stored))
		require.Equal(t, want, stored)
	}
	var rows int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM redeemer_data`).Scan(&rows))
	require.Equal(t, len(redeemers), rows)

	var plan string
	hash := blake2b.Sum256([]byte{0x40})
	require.NoError(t, db.QueryRowContext(ctx,
		`EXPLAIN QUERY PLAN SELECT transaction_id FROM redeemer_data WHERE hash = ?`,
		hash[:]).Scan(new(int), new(int), new(int), &plan))
	require.Contains(t, plan, "idx_redeemer_data_hash")
}
