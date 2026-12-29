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
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

// sharedPrefixAddresses returns n distinct addresses longer than MySQL's
// 255-byte index prefix that agree on their first 255 bytes.
func sharedPrefixAddresses(n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = append(bytes.Repeat([]byte{0x61}, 255), byte('a'+i), byte(i))
	}
	return out
}

// The address dictionary names each distinct address by one id, including
// addresses that share a 255-byte prefix.
func TestEnsureAddressesKeepsAddressesThatShareAPrefixApart(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	addresses := sharedPrefixAddresses(3)

	ids, err := ensureAddresses(
		t.Context(),
		newDialectQueryer(store.writeDB, store.dialect.Name()),
		nil, addresses, store.dialect.ParameterLimit(),
	)
	require.NoError(t, err)
	seen := map[int64]struct{}{}
	for _, address := range addresses {
		id, ok := ids[string(address)]
		require.True(t, ok)
		seen[id] = struct{}{}
	}
	require.Len(t, seen, len(addresses), "each address has its own id")
	var rows int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM address`).Scan(&rows))
	require.Equal(t, len(addresses), rows)
}

// A dictionary whose unique key sees only a prefix of its values, as MySQL's
// does on a BLOB column indexed by a prefix, drops the second of two values
// that share it: the insert is ignored. ensure must not hand the caller a map
// that lacks the value, whose zero id the caller would store as a reference to
// no row.
func TestEnsureFailsWhenTheDictionaryKeyMergesTwoValues(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	for _, statement := range []string{
		`CREATE TABLE prefix_keyed (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    address BLOB NOT NULL UNIQUE
)`,
		// INSERT IGNORE on a unique key over the first 255 bytes.
		`CREATE TRIGGER prefix_keyed_ignore BEFORE INSERT ON prefix_keyed
WHEN EXISTS (
    SELECT 1 FROM prefix_keyed
    WHERE substr(address, 1, 255) = substr(NEW.address, 1, 255)
)
BEGIN SELECT RAISE(IGNORE); END`,
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	prefixKeyed := dictionary{
		name: "PrefixKeyed", table: "prefix_keyed", column: "address",
		insertColumns: "address", insertRow: "(?)",
	}

	ids, err := prefixKeyed.ensure(
		t.Context(),
		newDialectQueryer(store.writeDB, store.dialect.Name()),
		nil, sharedPrefixAddresses(2), store.dialect.ParameterLimit(),
	)
	require.Error(t, err, "a value the dictionary could not key is an error")
	require.Nil(t, ids)
}
