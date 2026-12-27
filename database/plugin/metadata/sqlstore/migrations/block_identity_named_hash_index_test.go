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
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/stretchr/testify/require"
)

const namedBlockHashIndexMigration = "block-identity-named-hash-index"

func namedBlockHashIndexAt(t *testing.T, registry []migrations.Migration) int {
	t.Helper()
	for i, migration := range registry {
		if migration.Name == namedBlockHashIndexMigration {
			return i
		}
	}
	t.Fatalf("migration %s is not registered", namedBlockHashIndexMigration)
	return 0
}

// The upgrade moves a populated table's uniqueness to a named index, keeping
// the row ids and the autoincrement high-water mark that
// applied_transaction.block_id relies on.
func TestBlockIdentityNamedHashIndexUpgradeKeepsRows(t *testing.T) {
	t.Parallel()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	index := namedBlockHashIndexAt(t, registry)
	db, upgrade := identityUpgradeDB(t)
	upgrade(0, index)
	_, err = db.Exec(
		"INSERT INTO block_identity (id, hash) VALUES (3, x'aa'), (7, x'bb')")
	require.NoError(t, err)
	_, err = db.Exec(
		"UPDATE sqlite_sequence SET seq = 50 WHERE name = 'block_identity'")
	require.NoError(t, err)

	upgrade(0, index+1)

	require.Equal(t, 1, queryInt(t, db,
		"SELECT COUNT(*) FROM block_identity WHERE id = 3 AND hash = x'aa'"))
	require.Equal(t, 1, queryInt(t, db,
		"SELECT COUNT(*) FROM block_identity WHERE id = 7 AND hash = x'bb'"))
	_, err = db.Exec("INSERT INTO block_identity (hash) VALUES (x'cc')")
	require.NoError(t, err)
	require.Equal(t, 51, queryInt(t, db,
		"SELECT id FROM block_identity WHERE hash = x'cc'"))
	_, err = db.Exec("INSERT INTO block_identity (hash) VALUES (x'aa')")
	require.ErrorContains(t, err, "UNIQUE constraint failed")
	_, err = db.Exec("DROP INDEX idx_block_identity_hash")
	require.NoError(t, err, "uniqueness is the named index's")
	_, err = db.Exec("INSERT INTO block_identity (hash) VALUES (x'aa')")
	require.NoError(t, err, "no table constraint is left")
}
