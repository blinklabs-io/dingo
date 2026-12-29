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
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// The cached address and credential ids match the table on PostgreSQL and
// MySQL: a rolled back transaction and a rolled back savepoint publish none,
// and a committed id is served without a row of its own being re-inserted.
// The address list holds values longer than MySQL's key prefix, which share
// a prefix and so are keyed by their hash.
func TestDictionaryIDCacheOnEngines(t *testing.T) {
	t.Parallel()
	for _, engine := range []string{"postgres", "mysql"} {
		t.Run(engine, func(t *testing.T) {
			t.Parallel()
			store := newAssetIntegrationStore(t, engine)
			for _, tc := range dictionaryCases {
				keys := dictionaryKeys(0x71, tc.width, 6)
				if tc.dict.table == "address" {
					for i := range 3 {
						keys = append(keys, append(
							bytes.Repeat([]byte{0x72}, 300), byte(i),
						))
					}
				}
				cache := tc.dict.cache(store)

				rolledBack := store.Transaction(context.Background())
				ensureDictionaryInTxn(t, store, rolledBack, tc.dict, keys)
				require.NoError(t, rolledBack.Rollback())
				_, cached := cache.get(nil, string(keys[0]))
				require.False(t, cached, "%s: rolled back id cached", tc.name)

				other := store.Transaction(context.Background())
				ensureDictionaryInTxn(t, store, other, tc.dict,
					dictionaryKeys(0x73, tc.width, 4))
				require.NoError(t, other.Commit())

				txn := store.Transaction(context.Background()).(*sqlTxn) //nolint:forcetypeassert
				require.NoError(t, txn.SavePoint("dictionary"))
				ensureDictionaryInTxn(t, store, txn, tc.dict, keys[:3])
				require.NoError(t, txn.RollbackTo("dictionary"))
				_, cached = cache.get(nil, string(keys[0]))
				require.False(t, cached, "%s: savepoint id cached", tc.name)
				ids := ensureDictionaryInTxn(t, store, txn, tc.dict, keys)
				require.NoError(t, txn.Commit())
				require.Len(t, ids, len(keys))
				requireDictionaryOracle(t, store, tc.dict, ids)

				for key, id := range ids {
					got, ok := cache.get(nil, key)
					require.True(t, ok, "%s: committed id not cached", tc.name)
					require.Equal(t, id, got)
				}
				again := store.Transaction(context.Background())
				require.Equal(t, ids, ensureDictionaryInTxn(
					t, store, again, tc.dict, keys,
				))
				require.NoError(t, again.Commit())
			}
		})
	}
}
