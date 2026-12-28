//go:build dingo_extra_plugins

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

	"github.com/stretchr/testify/require"
)

// exerciseNamedBlockHashIndex upgrades a populated block_identity on a real
// server, replays the migration as after a crash, and checks that the named
// index is the only thing holding the hash unique.
func exerciseNamedBlockHashIndex(t *testing.T, e *assetSplitEngine) {
	t.Helper()
	index := namedBlockHashIndexAt(t, e.registry)
	e.run(t, e.registry[:index])
	insert := e.query("INSERT INTO block_identity (hash) VALUES (?)")
	_, err := e.db.Exec(insert, []byte{0xaa})
	require.NoError(t, err)

	e.run(t, e.registry[:index+1])
	_, err = e.db.Exec(e.query(`
UPDATE schema_migrations SET phase = 'expand', dirty = ?, completed_at = NULL
WHERE version = ?`), true, e.registry[index].Version)
	require.NoError(t, err)
	e.run(t, e.registry[:index+1])

	require.True(
		t,
		e.indexExists(t, "block_identity", "idx_block_identity_hash"),
	)
	_, err = e.db.Exec(insert, []byte{0xaa})
	require.Error(t, err, "a block hash is held once")
	drop := "DROP INDEX idx_block_identity_hash"
	if e.dialect == "mysql" {
		drop += " ON block_identity"
	}
	_, err = e.db.Exec(drop)
	require.NoError(t, err)
	_, err = e.db.Exec(insert, []byte{0xaa})
	require.NoError(t, err, "no table constraint is left")
}

func TestBlockIdentityNamedHashIndexAppliesOnPostgres(t *testing.T) {
	t.Parallel()
	exerciseNamedBlockHashIndex(
		t, newPostgresAssetSplitEngine(t, "dingo_named_block_hash"))
}

func TestBlockIdentityNamedHashIndexAppliesOnMySQL(t *testing.T) {
	t.Parallel()
	exerciseNamedBlockHashIndex(
		t, newMySQLAssetSplitEngine(t, "dingo_named_block_hash"))
}
