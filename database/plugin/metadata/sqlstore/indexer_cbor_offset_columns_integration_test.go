//go:build dingo_db_integration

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

package sqlstore

import (
	"context"
	"database/sql"
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

// The entry backfill joins the entry tables to the transaction identity by
// hash, a blob column, and pages two tables by integer key, so run it against
// rows on each real backend.
func TestPostgresIndexerCborOffsetColumnsUpgradeIntegration(t *testing.T) {
	dsn, schema := newPostgresIntegrationSchema(t)
	registry, err := migrations.PostgresRegistry()
	require.NoError(t, err)
	exerciseIndexerCborOffsetColumnsUpgrade(
		t, "pgx", dsn, PostgresDialect(), schema, registry,
	)
}

func TestMySQLIndexerCborOffsetColumnsUpgradeIntegration(t *testing.T) {
	dsn, database := newMySQLIntegrationDatabase(t)
	registry, err := migrations.MySQLRegistry()
	require.NoError(t, err)
	exerciseIndexerCborOffsetColumnsUpgrade(
		t, "mysql", dsn, MySQLDialect(), database, registry,
	)
}

func exerciseIndexerCborOffsetColumnsUpgrade(
	t *testing.T,
	driver, dsn string,
	dialect Dialect,
	lockNamespace string,
	registry []migrations.Migration,
) {
	t.Helper()
	db, err := OpenDB(driver, dsn, dialect.Name(), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	index := -1
	for i, migration := range registry {
		if migration.Name == "indexer-cbor-offset-columns" {
			index = i
		}
	}
	require.GreaterOrEqual(t, index, 0, "the migration is not registered")
	registry[index].BatchSize = 2
	run := func(versions []migrations.Migration) {
		t.Helper()
		runner := migrations.Runner{
			DB:       db,
			Dialect:  dialect.Name(),
			Registry: versions,
			Locker:   integrationMigrationLocker(dialect.Name(), lockNamespace),
		}
		require.NoError(t, runner.Run(context.Background()))
	}
	run(registry[:index])

	ctx := context.Background()
	tx := dialect.QuoteIdentifier("transaction")
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, dialect.Rebind(query), args...)
		require.NoError(t, err, query)
	}
	hashes := [][]byte{{0x01}, {0x02}, {0x03}}
	for _, hash := range hashes {
		exec(`INSERT INTO `+tx+` (hash) VALUES (?)`, hash)
	}
	// Output 3/0 and transaction 3 have no entry; the entries of hashes ff
	// and fe belong to no row.
	for _, output := range []struct {
		hash []byte
		idx  int
	}{{hashes[0], 0}, {hashes[0], 1}, {hashes[1], 0}, {hashes[2], 0}} {
		exec(`INSERT INTO utxo (tx_id, output_idx, added_slot, deleted_slot)
SELECT id, ?, 5, 0 FROM `+tx+` WHERE hash = ?`, output.idx, output.hash)
	}
	for _, hash := range hashes {
		exec(`INSERT INTO applied_transaction (tx_id, slot)
SELECT id, 5 FROM `+tx+` WHERE hash = ?`, hash)
	}
	for _, entry := range []struct {
		hash []byte
		idx  int
		data []byte
	}{
		{hashes[0], 0, []byte{0xa0}}, {hashes[0], 1, []byte{0xa1}},
		{hashes[1], 0, []byte{0xa2}}, {[]byte{0xff}, 0, []byte{0xbb}},
	} {
		exec(`INSERT INTO utxo_offset (tx_id, output_idx, data) VALUES (?, ?, ?)`,
			entry.hash, entry.idx, entry.data)
	}
	for _, entry := range []struct{ hash, data []byte }{
		{hashes[0], []byte{0xb1}}, {hashes[1], []byte{0xb2}},
		{[]byte{0xfe}, []byte{0xcc}},
	} {
		exec(`INSERT INTO transaction_offset (hash, data) VALUES (?, ?)`,
			entry.hash, entry.data)
	}

	run(registry[:index+1])

	collect := func(query string) map[string]string {
		t.Helper()
		rows, err := db.QueryContext(ctx, query)
		require.NoError(t, err)
		defer rows.Close()
		got := map[string]string{}
		for rows.Next() {
			var hash, data []byte
			var idx sql.NullInt64
			require.NoError(t, rows.Scan(&hash, &idx, &data))
			got[fmt.Sprintf("%x/%d", hash, idx.Int64)] = hex.EncodeToString(data)
		}
		require.NoError(t, rows.Err())
		return got
	}
	require.Equal(t, map[string]string{
		"01/0": "a0", "01/1": "a1", "02/0": "a2", "03/0": "",
	}, collect(`SELECT t.hash, u.output_idx, u.cbor_offset
FROM utxo AS u JOIN `+tx+` AS t ON t.id = u.tx_id`))
	require.Equal(t, map[string]string{
		"01/0": "b1", "02/0": "b2", "03/0": "",
	}, collect(`SELECT t.hash, NULL, a.cbor_offset
FROM applied_transaction AS a JOIN `+tx+` AS t ON t.id = a.tx_id`))

	for _, table := range []string{"utxo_offset", "transaction_offset"} {
		var count int
		require.NoError(t, db.QueryRowContext(ctx, dialect.Rebind(
			cborOffsetTableQuery(dialect.Name()),
		), table).Scan(&count))
		require.Zero(t, count, "%s is dropped", table)
	}
}
