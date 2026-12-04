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
	"testing"

	"github.com/stretchr/testify/require"
)

// MySQL has no partial indexes: the open-span index must not reach it as a
// CREATE INDEX ... WHERE, which MySQL rejects at startup. PostgreSQL keeps the
// partial index.
func TestBoundaryReadPartialIndexesSkipMySQL(t *testing.T) {
	t.Parallel()
	find := func(registry func() ([]Migration, error), dialect string) SQL {
		t.Helper()
		migrations, err := registry()
		require.NoError(t, err)
		for _, migration := range migrations {
			if migration.Name == boundaryReadPartialIndexesSchemaRelease {
				return migration.SQL[dialect]
			}
		}
		require.Failf(t, "migration not registered", "%s", dialect)
		return SQL{}
	}
	require.Empty(t, find(MySQLRegistry, "mysql").Expand)
	postgres := find(PostgresRegistry, "postgres").Expand
	require.Len(t, postgres, 1)
	require.Contains(t, postgres[0], "idx_reward_stake_input_span_open")
	require.Contains(t, postgres[0], "WHERE")
}
