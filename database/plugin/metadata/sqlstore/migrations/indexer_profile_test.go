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
			require.Len(t, registry, 1)
			require.Equal(t, int64(1), registry[0].Version)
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
