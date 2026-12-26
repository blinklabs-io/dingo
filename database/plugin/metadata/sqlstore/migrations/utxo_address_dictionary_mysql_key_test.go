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
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// uniqueKeyClause matches a UNIQUE or PRIMARY KEY clause and captures its
// column list, including any prefix lengths such as `address`(255).
var uniqueKeyClause = regexp.MustCompile(
	`(?is)(?:UNIQUE(?:\s+KEY)?|PRIMARY\s+KEY)\s*(?:` + "`[^`]+`" +
		`\s*)?\(((?:[^()]|\(\s*[0-9]+\s*\))*)\)`,
)

var prefixLength = regexp.MustCompile(`\(\s*[0-9]+\s*\)`)

// mysqlMigrationStatements returns the statements MySQL runs for the named
// migration, expand phase then contract phase.
func mysqlMigrationStatements(t *testing.T, name string) []string {
	t.Helper()
	registry, err := cachedMySQLRegistry()
	require.NoError(t, err)
	for _, migration := range registry {
		if migration.Name != name {
			continue
		}
		sql := migration.SQL["mysql"]
		return append(append([]string{}, sql.Expand...), sql.Contract...)
	}
	require.Failf(t, "migration not found", "%s", name)
	return nil
}

// MySQL indexes a BLOB column by a prefix, and the translator gives a unique
// key over one a prefix of 255 bytes. A dictionary keyed that way holds two
// distinct values that share their first 255 bytes as one: INSERT IGNORE drops
// the second, and the backfill's join on the full value then finds no row for
// it, so the row counts stop reconciling. The address dictionary's identity
// key must cover the whole address.
func TestUtxoAddressDictionaryMySQLKeyCoversTheFullAddress(t *testing.T) {
	t.Parallel()
	var table string
	for _, statement := range mysqlMigrationStatements(
		t, "utxo-address-dictionary",
	) {
		if strings.HasPrefix(statement, "CREATE TABLE IF NOT EXISTS `address` ") {
			table = statement
		}
	}
	require.NotEmpty(t, table, "the migration creates the address dictionary")

	unique := uniqueKeyClause.FindAllStringSubmatch(table, -1)
	var keys []string
	for _, match := range unique {
		if strings.Contains(match[0], "PRIMARY") {
			continue
		}
		keys = append(keys, match[1])
	}
	require.NotEmpty(t, keys, "the address dictionary needs a unique key")
	for _, columns := range keys {
		require.Falsef(t, prefixLength.MatchString(columns),
			"a unique key over %s keys a prefix of the value:\n%s",
			columns, table)
	}
}
