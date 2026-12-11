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

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// requireCborOffsetColumns drives the entries of an IndexerDB through store:
// an output and a transaction written with an entry hold it in their rows, a
// conflicting insert and a write set or clear it on an existing row, an absent
// row has none, and the tables that held the entries are gone.
func requireCborOffsetColumns(t *testing.T, store *Store) {
	t.Helper()
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)

	hash := bytes.Repeat([]byte{0x61}, 32)
	txOffset := bytes.Repeat([]byte{0xa1}, 52)
	utxoOffset := bytes.Repeat([]byte{0xa2}, 52)
	_, _, err = store.insertTransactionUnbatched(
		ctx, db, hash, nil, nil, 10, 0, "0", "0", "0", 0, true, txOffset,
	)
	require.NoError(t, err)
	output := func(idx uint32, offset []byte) *models.Utxo {
		return &models.Utxo{
			TxId: hash, OutputIdx: idx, AddedSlot: 10, Amount: 1,
			Address:    []byte{0x0a, 0x0b},
			CborOffset: offset,
		}
	}
	_, err = store.insertUtxoModelChecked(ctx, db, output(0, utxoOffset), true)
	require.NoError(t, err)
	// Output 1 is stored by an import first, with no entry, and the replay
	// that conflicts with it carries one.
	_, err = store.insertUtxoModelChecked(ctx, db, output(1, nil), true)
	require.NoError(t, err)
	got, found, err := store.GetUtxoCborOffset(txn, hash, 1)
	require.NoError(t, err)
	require.False(t, found, "an output stored without an entry has none")
	require.Empty(t, got)
	created, err := store.insertUtxoModelChecked(ctx, db, output(1, utxoOffset), true)
	require.NoError(t, err)
	require.False(t, created)

	for _, idx := range []uint32{0, 1} {
		got, found, err = store.GetUtxoCborOffset(txn, hash, idx)
		require.NoError(t, err)
		require.True(t, found, "output %d", idx)
		require.Equal(t, utxoOffset, got, "output %d", idx)
	}
	got, found, err = store.GetTransactionCborOffset(txn, hash)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, txOffset, got)

	// The batch read returns the entry of each requested output with one,
	// and leaves out an unrequested sibling, an absent row and an unknown
	// transaction.
	entries, err := store.GetUtxoCborOffsets(txn, []models.UtxoId{
		{Hash: hash, Idx: 1},
		{Hash: hash, Idx: 7},
		{Hash: bytes.Repeat([]byte{0x63}, 32), Idx: 0},
	})
	require.NoError(t, err)
	require.Equal(t, []models.UtxoCborEntry{
		{Hash: hash, Idx: 1, Data: utxoOffset},
	}, entries)
	entries, err = store.GetUtxoCborOffsets(txn, []models.UtxoId{
		{Hash: hash, Idx: 0}, {Hash: hash, Idx: 1}, {Hash: hash, Idx: 0},
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []models.UtxoCborEntry{
		{Hash: hash, Idx: 0, Data: utxoOffset},
		{Hash: hash, Idx: 1, Data: utxoOffset},
	}, entries)
	entries, err = store.GetUtxoCborOffsets(txn, nil)
	require.NoError(t, err)
	require.Empty(t, entries)

	raw := []byte{0x82, 0x01, 0x02}
	require.NoError(t, store.SetUtxoCborOffset(txn, hash, 0, raw))
	got, found, err = store.GetUtxoCborOffset(txn, hash, 0)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, raw, got)
	require.NoError(t, store.SetUtxoCborOffset(txn, hash, 0, nil))
	_, found, err = store.GetUtxoCborOffset(txn, hash, 0)
	require.NoError(t, err)
	require.False(t, found, "a cleared entry is absent")
	entries, err = store.GetUtxoCborOffsets(txn, []models.UtxoId{
		{Hash: hash, Idx: 0}, {Hash: hash, Idx: 1},
	})
	require.NoError(t, err)
	require.Equal(t, []models.UtxoCborEntry{
		{Hash: hash, Idx: 1, Data: utxoOffset},
	}, entries, "a cleared entry is not returned")
	require.NoError(t, store.SetTransactionCborOffset(txn, hash, nil))
	_, found, err = store.GetTransactionCborOffset(txn, hash)
	require.NoError(t, err)
	require.False(t, found)

	missing := bytes.Repeat([]byte{0x62}, 32)
	require.NoError(t, store.SetUtxoCborOffset(txn, missing, 0, raw))
	require.NoError(t, store.SetTransactionCborOffset(txn, missing, raw))
	_, found, err = store.GetUtxoCborOffset(txn, missing, 0)
	require.NoError(t, err)
	require.False(t, found, "a write does not create the row it describes")
	_, found, err = store.GetTransactionCborOffset(txn, missing)
	require.NoError(t, err)
	require.False(t, found)

	for _, table := range []string{"utxo_offset", "transaction_offset"} {
		var count int
		require.NoError(t, db.QueryRowContext(ctx, store.dialect.Rebind(
			cborOffsetTableQuery(store.dialect.Name()),
		), table).Scan(&count))
		require.Zero(t, count, "%s is dropped", table)
	}
}

func cborOffsetTableQuery(dialect string) string {
	switch dialect {
	case "postgres":
		return `SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema = current_schema() AND table_name = ?`
	case "mysql":
		return `SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_name = ?`
	}
	return `SELECT COUNT(*) FROM sqlite_master
WHERE type = 'table' AND name = ?`
}

func TestCborOffsetColumnsSQLite(t *testing.T) {
	t.Parallel()
	requireCborOffsetColumns(t, newMigratedSQLiteStore(t))
}
