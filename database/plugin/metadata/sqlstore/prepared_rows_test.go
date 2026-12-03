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
	"unsafe"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// TestReplayBatchWritesPreparedRows pins that a replay batch writes the rows
// prepared for the transaction it applies instead of deriving them again,
// naming the transaction's row id, and that rows prepared for another
// transaction are ignored. The prepared rows are altered after preparation
// so that only rows taken from them can carry the alteration.
func TestReplayBatchWritesPreparedRows(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x61)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	locator := store.payloads.(types.PayloadLocator)
	setter, ok := acc.(types.PreparedRowsSetter)
	require.True(t, ok, "the batch accumulator takes prepared rows")

	// prepare prepares the transaction seed names for the position slot
	// names, so that only the hash tells another transaction's rows apart.
	prepare := func(seed byte, spent []byte, slot uint64) *preparedTransaction {
		tx, _ := spenderOf(t, seed, spent, 0)
		rows := store.PrepareTransactionRows(tx, slot, 0, locator, nil)
		p, ok := rows.(*preparedTransaction)
		require.True(t, ok, "got %T", rows)
		require.Len(t, p.produced, 1)
		p.produced[0].Amount = 7
		p.content.add(plutusDataShape, []byte{0xd8, seed}, int64(0))
		return p
	}

	first, firstPoint := spenderOf(t, 1, stored, 0)
	setter.SetPreparedRows(prepare(1, stored, firstPoint.Slot))
	require.NoError(t, store.SetTransactionBatchedHistorical(
		first, firstPoint, 0, nil, true, true, acc, txn, 0,
	))
	firstHash := bytes.Repeat([]byte{1}, 32)
	second, secondPoint := spenderOf(t, 2, firstHash, 0)
	setter.SetPreparedRows(prepare(3, firstHash, secondPoint.Slot))
	require.NoError(t, store.SetTransactionBatchedHistorical(
		second, secondPoint, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, store.FlushBatch(acc, txn))

	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	amountOf := func(seed byte) string {
		var amount string
		require.NoError(t, db.QueryRowContext(ctx, `
SELECT amount FROM utxo
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)
  AND output_idx = 0`, bytes.Repeat([]byte{seed}, 32)).Scan(&amount))
		return amount
	}
	require.Equal(t, "7", amountOf(1),
		"the batch derived the output row the transaction's prepared rows hold")
	require.Equal(t, "1000000", amountOf(2),
		"the batch wrote rows prepared for another transaction")

	var firstID, dataTxID int64
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT id FROM "transaction" WHERE hash = ?`, firstHash,
	).Scan(&firstID))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT transaction_id FROM plutus_data WHERE data = ?`,
		[]byte{0xd8, 1},
	).Scan(&dataTxID))
	require.Equal(t, firstID, dataTxID,
		"a prepared detail row must name the transaction's row id")
	var foreign int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM plutus_data WHERE data = ?`, []byte{0xd8, 3},
	).Scan(&foreign))
	require.Zero(t, foreign,
		"the batch wrote detail rows prepared for another transaction")
}

func TestUtxoModelSizeBytesTracksRetainedRow(t *testing.T) {
	t.Parallel()
	row := models.Utxo{
		TxId:       make([]byte, 32),
		Address:    make([]byte, 57),
		PaymentKey: make([]byte, 28),
		Assets: []models.Asset{
			{PolicyId: make([]byte, 28), Name: make([]byte, 4)},
			{PolicyId: make([]byte, 28), Name: make([]byte, 8)},
		},
	}
	// A row holds its struct, each asset's struct and every byte slice
	// they reference, so the estimate cannot fall below their sum.
	retained := int64(unsafe.Sizeof(models.Utxo{})) +
		2*int64(unsafe.Sizeof(models.Asset{})) +
		32 + 57 + 28 + 2*28 + 4 + 8
	require.GreaterOrEqual(t, utxoModelSizeBytes(&row), retained)
}

func TestUtxoModelSizeBytesChargesAliasedCborAtLength(t *testing.T) {
	t.Parallel()
	// Cbor views the decoded block buffer, so its capacity runs to the end
	// of a buffer the block budget already counts.
	block := make([]byte, 1<<20)
	row := models.Utxo{Cbor: block[:64:len(block)]}
	bare := utxoModelSizeBytes(&models.Utxo{})
	require.Equal(t, bare+64, utxoModelSizeBytes(&row))
}
