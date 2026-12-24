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

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// outputTableRows lists every output with its row id, producer, content,
// position, spend and address row, in row id order.
func outputTableRows(t *testing.T, store *Store) []string {
	t.Helper()
	rows, err := store.writeDB.Query(`
SELECT u.id || ' ' || hex(t.hash) || ':' || u.output_idx || ' ' ||
    u.amount || ' ' || hex(pc.hash) || ' ' || u.added_slot || ' ' ||
    COALESCE(u.created_slot, '-') || ' ' ||
    COALESCE(u.created_block_index, '-') || ' ' ||
    COALESCE(s.slot, '-') || ' ' || COALESCE(hex(ad.address), '-')
FROM utxo u
JOIN "transaction" t ON t.id = u.tx_id
LEFT JOIN credential pc ON pc.id = u.payment_key_id
LEFT JOIN utxo_spend s ON s.utxo_id = u.id
LEFT JOIN utxo_address a ON a.utxo_id = u.id
LEFT JOIN address ad ON ad.id = a.address_id
ORDER BY u.id`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var row string
		require.NoError(t, rows.Scan(&row))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}

// spendChain applies four transactions, each spending the previous one's
// output and the first a stored output, and then applies the second one
// again.
func spendChain(
	t *testing.T,
	spent []byte,
	apply func(lcommon.Transaction, ocommon.Point),
) {
	t.Helper()
	for seed := byte(1); seed <= 4; seed++ {
		tx, point := spenderOf(t, seed, spent, 0)
		apply(tx, point)
		spent = bytes.Repeat([]byte{seed}, 32)
	}
	tx, point := spenderOf(t, 2, bytes.Repeat([]byte{1}, 32), 0)
	apply(tx, point)
}

// TestBatchWritesOutputsTogether pins that a replay batch writes the outputs
// of the transactions it applies for the first time together, and that the
// rows, their ids, spends and address rows match the per-transaction path,
// including a transaction the batch applies twice.
func TestBatchWritesOutputsTogether(t *testing.T) {
	t.Parallel()
	perRow := newAPIModeSQLiteStore(t, nil)
	spendChain(t, seedLiveOutput(t, perRow, 0x57), func(
		tx lcommon.Transaction, point ocommon.Point,
	) {
		require.NoError(t, perRow.SetTransaction(
			tx, point, 0, nil, true, nil, 0,
		))
	})

	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	stored := seedLiveOutput(t, store, 0x57)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	spendChain(t, stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	})
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	// The four first applications write their outputs in one statement;
	// only the second application of a transaction inserts its own.
	require.Equal(t, uint64(1), histogramSampleCount(
		t, reg, "insert", "InsertReplayUtxoBatch",
	), "a batch must write its new outputs together")
	require.Equal(t, uint64(1), histogramSampleCount(
		t, reg, "insert", "InsertUtxoIfAbsentResult",
	)+histogramSampleCount(t, reg, "insert", "InsertUtxoBatch"),
		"only the second application inserts outputs on its own")
	want := outputTableRows(t, perRow)
	require.Len(t, want, 5)
	require.Equal(t, want, outputTableRows(t, store))
}

// TestBatchOutputsAreVisibleInsideTheBatch pins that a read of utxo inside a
// replay batch sees the outputs the batch queued. The read names no spend
// state, so the queued spend does not write the outputs on its own.
func TestBatchOutputsAreVisibleInsideTheBatch(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x58)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	tx, point := spenderOf(t, 1, stored, 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var amount string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT amount FROM utxo
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)
  AND output_idx = 0`, bytes.Repeat([]byte{1}, 32)).Scan(&amount),
		"a queued output must be visible to the batch")
	require.Equal(t, "1000000", amount)
	require.NoError(t, store.FlushBatch(acc, txn))
}

// TestBatchOutputsRollBackToASavepoint pins that a rollback to a savepoint
// drops the outputs queued after it and that the next output takes the
// first id the rollback freed.
func TestBatchOutputsRollBackToASavepoint(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x59)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	tx, point := spenderOf(t, 1, stored, 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, txn.(*sqlTxn).SavePoint("kept"))
	tx, point = spenderOf(t, 2, bytes.Repeat([]byte{1}, 32), 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, txn.(*sqlTxn).RollbackTo("kept"))
	tx, point = spenderOf(t, 3, bytes.Repeat([]byte{1}, 32), 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	rows := outputTableRows(t, store)
	require.Len(t, rows, 3)
	require.Regexp(t, "^3 0303", rows[2])
}
