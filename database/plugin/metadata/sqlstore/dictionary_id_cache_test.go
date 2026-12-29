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
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// dictionaryCases are the dictionaries whose ids the store caches.
var dictionaryCases = []struct {
	name       string
	dict       dictionary
	selectText string
	width      int
}{
	{"address", addressDictionary, "SELECT id, address FROM address", 57},
	{"credential", credentialDictionary, "SELECT id, hash FROM credential", 28},
}

func dictionaryKeys(prefix byte, width, n int) [][]byte {
	keys := make([][]byte, 0, n)
	for i := range n {
		key := bytesRepeat(prefix, width)
		copy(key, fmt.Sprintf("k%04d", i))
		keys = append(keys, key)
	}
	return keys
}

func dictionarySelects(recorder *statementRecorder, marker string) int {
	count := 0
	for _, execution := range recorder.executions() {
		if strings.Contains(execution.query, marker) {
			count++
		}
	}
	return count
}

func ensureDictionaryInTxn(
	t *testing.T,
	store *Store,
	txn types.Txn,
	dict dictionary,
	keys [][]byte,
) map[string]int64 {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	ids, err := dict.ensure(
		ctx, db, store, keys, store.dialect.ParameterLimit(),
	)
	require.NoError(t, err)
	return ids
}

// requireDictionaryOracle checks every id against the table itself.
func requireDictionaryOracle(
	t *testing.T,
	store *Store,
	dict dictionary,
	ids map[string]int64,
) {
	t.Helper()
	for key, id := range ids {
		var got int64
		require.NoError(t, store.writeDB.QueryRowContext(
			context.Background(),
			store.dialect.Rebind(
				"SELECT id FROM "+dict.table+" WHERE "+dict.column+" = ?",
			),
			[]byte(key),
		).Scan(&got), "%s key %x has no committed row", dict.table, key)
		require.Equal(t, got, id, "%s key %x", dict.table, key)
	}
}

func TestDictionarySecondWriteIssuesNoSelect(t *testing.T) {
	t.Parallel()
	for _, tc := range dictionaryCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			keys := dictionaryKeys(0x61, tc.width, 40)

			first := store.Transaction(context.Background())
			want := ensureDictionaryInTxn(t, store, first, tc.dict, keys)
			require.NoError(t, first.Commit())
			before := dictionarySelects(recorder, tc.selectText)
			require.NotZero(t, before)

			second := store.Transaction(context.Background())
			got := ensureDictionaryInTxn(t, store, second, tc.dict, keys)
			require.NoError(t, second.Commit())

			require.Equal(t, want, got)
			require.Equal(t, before,
				dictionarySelects(recorder, tc.selectText),
				"a second write of committed keys must not select them")
		})
	}
}

func TestResolveUtxoParamsSecondWriteIssuesNoCredentialSelect(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	payment := bytesRepeat(0x11, 28)
	staking := bytesRepeat(0x22, 28)
	resolve := func() utxoInsertParams {
		txn := store.Transaction(context.Background())
		db, ctx, err := store.dbFromTxn(txn)
		require.NoError(t, err)
		params := utxoInsertParams{PaymentKey: payment, StakingKey: staking}
		require.NoError(t, store.resolveUtxoParams(
			ctx, db, []*utxoInsertParams{&params},
		))
		require.NoError(t, txn.Commit())
		return params
	}
	first := resolve()
	before := dictionarySelects(recorder, "SELECT id, hash FROM credential")
	require.NotZero(t, before)
	second := resolve()
	require.Equal(t, first, second)
	require.Equal(t, before,
		dictionarySelects(recorder, "SELECT id, hash FROM credential"))
}

func TestDictionaryKeepsNoIdsFromRolledBackTransaction(t *testing.T) {
	t.Parallel()
	for _, tc := range dictionaryCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordingSQLiteStore(t)
			keys := dictionaryKeys(0x62, tc.width, 12)

			rolledBack := store.Transaction(context.Background())
			ensureDictionaryInTxn(t, store, rolledBack, tc.dict, keys)
			require.NoError(t, rolledBack.Rollback())

			// Another row takes the id the rolled back insert held.
			other := store.Transaction(context.Background())
			ensureDictionaryInTxn(t, store, other, tc.dict,
				dictionaryKeys(0x63, tc.width, 5))
			require.NoError(t, other.Commit())

			next := store.Transaction(context.Background())
			ids := ensureDictionaryInTxn(t, store, next, tc.dict, keys)
			require.NoError(t, next.Commit())
			require.Len(t, ids, len(keys))
			requireDictionaryOracle(t, store, tc.dict, ids)
		})
	}
}

func TestDictionaryKeepsNoIdsFromRolledBackSavepoint(t *testing.T) {
	t.Parallel()
	for _, tc := range dictionaryCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordingSQLiteStore(t)
			kept := dictionaryKeys(0x64, tc.width, 3)
			undone := dictionaryKeys(0x65, tc.width, 3)

			txn := store.Transaction(context.Background()).(*sqlTxn) //nolint:forcetypeassert
			ensureDictionaryInTxn(t, store, txn, tc.dict, kept)
			require.NoError(t, txn.SavePoint("dictionary"))
			ensureDictionaryInTxn(t, store, txn, tc.dict, undone)
			require.NoError(t, txn.RollbackTo("dictionary"))
			// A key inserted after the rollback takes the undone id.
			ensureDictionaryInTxn(t, store, txn, tc.dict,
				dictionaryKeys(0x66, tc.width, 3))
			ids := ensureDictionaryInTxn(
				t, store, txn, tc.dict, append(kept, undone...),
			)
			require.NoError(t, txn.Commit())
			require.Len(t, ids, len(kept)+len(undone))
			requireDictionaryOracle(t, store, tc.dict, ids)

			// The published ids are the committed ones.
			again := store.Transaction(context.Background())
			require.Equal(t, ids, ensureDictionaryInTxn(
				t, store, again, tc.dict, append(kept, undone...),
			))
			require.NoError(t, again.Commit())
		})
	}
}

func TestDictionaryCachedIdsMatchTheTableAcrossBatches(t *testing.T) {
	t.Parallel()
	for _, tc := range dictionaryCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			all := dictionaryKeys(0x67, tc.width, 60)
			for batch := range 6 {
				// Each batch repeats keys of the earlier ones and adds new.
				keys := append(
					append([][]byte{}, all[:batch*10]...),
					all[batch*10:(batch+1)*10]...,
				)
				txn := store.Transaction(context.Background())
				ids := ensureDictionaryInTxn(t, store, txn, tc.dict, keys)
				require.NoError(t, txn.Commit())
				require.Len(t, ids, len(keys))
				requireDictionaryOracle(t, store, tc.dict, ids)
			}
			// Every key now comes from the cache.
			before := dictionarySelects(recorder, tc.selectText)
			txn := store.Transaction(context.Background())
			ids := ensureDictionaryInTxn(t, store, txn, tc.dict, all)
			require.NoError(t, txn.Commit())
			requireDictionaryOracle(t, store, tc.dict, ids)
			require.Equal(t, before,
				dictionarySelects(recorder, tc.selectText))
		})
	}
}

// The datum dictionary's rows are deleted on rollback, so its ids are never
// kept past the transaction that resolved them.
func TestDatumDictionaryIsNotCached(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	const marker = "SELECT id, hash FROM datum"
	hashes := dictionaryKeys(0x68, 32, 5)

	first := store.Transaction(context.Background())
	ensureDictionaryInTxn(t, store, first, datumDictionary, hashes)
	require.NoError(t, first.Commit())
	before := dictionarySelects(recorder, marker)

	_, err := store.writeDB.ExecContext(
		context.Background(), "DELETE FROM datum WHERE added_slot >= 0",
	)
	require.NoError(t, err)

	second := store.Transaction(context.Background())
	ids := ensureDictionaryInTxn(t, store, second, datumDictionary, hashes)
	require.NoError(t, second.Commit())
	require.Greater(t, dictionarySelects(recorder, marker), before)
	requireDictionaryOracle(t, store, datumDictionary, ids)
}

// pendingIDCount is the number of transactions holding unpublished ids.
func pendingIDCount(c *idCache[string]) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// The address transaction rebuild writes through its own transactions, not
// a sqlTxn, so it publishes or drops what each one resolved itself.
func TestAddressTransactionRebuildLeavesNoPendingIds(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	ctx := context.Background()
	result, err := testutil.ExecTransactionInsert(store.writeDB, `
INSERT INTO "transaction" (hash, block_hash, slot, type, block_index, valid)
VALUES (?, ?, 10, 0, 0, TRUE)`,
		bytesRepeat(0x51, 32), bytesRepeat(0x52, 32))
	require.NoError(t, err)
	id, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = store.writeDB.ExecContext(ctx, `
INSERT INTO address_transaction_rebuild_source (transaction_id) VALUES (?)`,
		id)
	require.NoError(t, err)

	payment := bytesRepeat(0x53, 28)
	require.NoError(t, store.RebuildAddressTransactionIndex(ctx,
		func(context.Context, models.Transaction) (
			[]models.AddressTransaction, error,
		) {
			return []models.AddressTransaction{{PaymentKey: payment}}, nil
		},
	))
	require.Zero(t, pendingIDCount(store.credentialIDs),
		"a committed rebuild batch leaves no pending ids")
	cached, ok := store.credentialIDs.get(nil, string(payment))
	require.True(t, ok, "a committed rebuild batch publishes its ids")
	requireDictionaryOracle(t, store, credentialDictionary,
		map[string]int64{string(payment): cached})
}

// A consensus copy replaces the destination's dictionary rows with the
// source's, so ids the destination cached before the copy are dropped.
func TestConsensusCopyDropsCachedDictionaryIds(t *testing.T) {
	t.Parallel()
	source, _ := newManagementTestStoreWithRawDB(t)
	dest, _ := newManagementTestStoreWithRawDB(t)
	ctx := context.Background()
	for _, tc := range dictionaryCases {
		key := bytesRepeat(0x71, tc.width)
		// The destination numbers key after a row the source lacks.
		txn := dest.Transaction(ctx)
		destIDs := ensureDictionaryInTxn(t, dest, txn, tc.dict,
			[][]byte{bytesRepeat(0x70, tc.width), key})
		require.NoError(t, txn.Commit())
		txn = source.Transaction(ctx)
		sourceIDs := ensureDictionaryInTxn(t, source, txn, tc.dict,
			[][]byte{key})
		require.NoError(t, txn.Commit())
		require.NotEqual(t, destIDs[string(key)], sourceIDs[string(key)],
			"%s ids must differ for the copy to matter", tc.name)
	}

	require.NoError(t, source.CopyConsensusStateTo(ctx, dest, nil))

	for _, tc := range dictionaryCases {
		key := bytesRepeat(0x71, tc.width)
		txn := dest.Transaction(ctx)
		ids := ensureDictionaryInTxn(t, dest, txn, tc.dict, [][]byte{key})
		require.NoError(t, txn.Commit())
		requireDictionaryOracle(t, dest, tc.dict, ids)
	}
}

// Reset replaces the store's tables, so ids cached before it are dropped.
func TestResetDropsCachedDictionaryIds(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	ctx := context.Background()
	for _, tc := range dictionaryCases {
		key := bytesRepeat(0x72, tc.width)
		txn := store.Transaction(ctx)
		ensureDictionaryInTxn(t, store, txn, tc.dict, [][]byte{key})
		require.NoError(t, txn.Commit())
	}
	// A reset that leaves the key numbered after a row it did not have.
	store.reset = func(ctx context.Context) error {
		for _, tc := range dictionaryCases {
			if _, err := store.writeDB.ExecContext(ctx,
				"DELETE FROM "+tc.dict.table,
			); err != nil {
				return err
			}
			if _, err := store.writeDB.ExecContext(ctx, store.dialect.Rebind(
				"INSERT INTO "+tc.dict.table+" ("+tc.dict.column+
					") VALUES (?), (?)",
			), bytesRepeat(0x73, tc.width), bytesRepeat(0x74, tc.width),
			); err != nil {
				return err
			}
		}
		return nil
	}
	require.NoError(t, store.Reset(ctx))

	for _, tc := range dictionaryCases {
		txn := store.Transaction(ctx)
		ids := ensureDictionaryInTxn(t, store, txn, tc.dict,
			[][]byte{bytesRepeat(0x72, tc.width)})
		require.NoError(t, txn.Commit())
		requireDictionaryOracle(t, store, tc.dict, ids)
	}
}
