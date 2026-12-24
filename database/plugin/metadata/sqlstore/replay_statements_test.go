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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// edgeTx builds a transaction with one output that spends spend and names
// collateral and references.
func edgeTx(
	t *testing.T,
	seed byte,
	spend models.UtxoId,
	collateral, references []models.UtxoId,
) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	inputs := func(refs []models.UtxoId) []lcommon.TransactionInput {
		out := make([]lcommon.TransactionInput, 0, len(refs))
		for _, ref := range refs {
			input, err := mockledger.NewSimpleTransactionInput(ref.Hash, ref.Idx)
			require.NoError(t, err)
			out = append(out, input)
		}
		return out
	}
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{seed}, 28),
		nil,
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(addr.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	txID := bytes.Repeat([]byte{seed}, 32)
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID).
		WithInputs(inputs([]models.UtxoId{spend})...).
		WithOutputs(output).
		WithValid(true)
	tx.WithCollateral(inputs(collateral)...)
	tx.WithReferenceInputs(inputs(references)...)
	return tx, ocommon.Point{Slot: 100 + uint64(seed), Hash: txID}
}

// edgeChain applies three transactions that name a stored output and outputs
// the batch created as collateral and reference inputs, one of them twice
// and one that does not exist, and then applies the second one again.
func edgeChain(
	t *testing.T,
	stored []byte,
	apply func(lcommon.Transaction, ocommon.Point),
) {
	t.Helper()
	ref := func(seed byte) models.UtxoId {
		return models.UtxoId{Hash: bytes.Repeat([]byte{seed}, 32)}
	}
	storedRef := models.UtxoId{Hash: stored}
	missing := ref(0x7f)
	tx1, p1 := edgeTx(t, 1, missing, nil, []models.UtxoId{storedRef})
	tx2, p2 := edgeTx(t, 2, ref(1),
		[]models.UtxoId{storedRef, ref(1)},
		[]models.UtxoId{ref(1), storedRef, missing, ref(1)},
	)
	tx3, p3 := edgeTx(t, 3, ref(2),
		[]models.UtxoId{ref(2)},
		[]models.UtxoId{ref(1)},
	)
	apply(tx1, p1)
	apply(tx2, p2)
	apply(tx3, p3)
	apply(tx2, p2)
}

// edgeTableRows lists the collateral and reference edges by the output and
// the transaction they name, in row order.
func edgeTableRows(t *testing.T, store *Store) []string {
	t.Helper()
	var out []string
	for _, table := range []string{
		utxoCollateralEdgeTable, utxoReferenceEdgeTable,
	} {
		rows, err := store.writeDB.Query(`
SELECT '` + table + ` ' || hex(p.hash) || ':' || u.output_idx || ' ' || hex(n.hash)
FROM ` + table + ` e
JOIN utxo u ON u.id = e.utxo_id
JOIN "transaction" p ON p.id = u.tx_id
JOIN "transaction" n ON n.id = e.tx_id
ORDER BY e.tx_id, e.utxo_id`)
		require.NoError(t, err)
		for rows.Next() {
			var row string
			require.NoError(t, rows.Scan(&row))
			out = append(out, row)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	return out
}

// TestBatchWritesEdgesTogether pins that a replay batch writes the collateral
// and reference edges of its transactions when the batch is written, as the
// per-transaction path writes them, without an edge statement per
// transaction and without writing the batch's queued outputs early for one.
func TestBatchWritesEdgesTogether(t *testing.T) {
	t.Parallel()
	perRow := newAPIModeSQLiteStore(t, nil)
	edgeChain(t, seedLiveOutput(t, perRow, 0x58), func(
		tx lcommon.Transaction, point ocommon.Point,
	) {
		require.NoError(t, perRow.SetTransaction(
			tx, point, 0, nil, true, nil, 0,
		))
	})

	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	stored := seedLiveOutput(t, store, 0x58)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	edgeChain(t, stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	})
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	require.Zero(t, histogramSampleCount(
		t, reg, "insert", "InsertUtxoReferenceBatch",
	), "a batch must not write edges per transaction")
	// The three first applications' outputs are written in one flush, as
	// statements of two rows and one; an edge statement per transaction
	// would write each transaction's output on its own.
	require.Equal(t, uint64(2), histogramSampleCount(
		t, reg, "insert", "InsertReplayUtxoBatch",
	), "an edge must not write the batch's outputs early")
	want := edgeTableRows(t, perRow)
	require.Len(t, want, 7)
	require.Equal(t, want, edgeTableRows(t, store))
	require.Equal(t, outputTableRows(t, perRow), outputTableRows(t, store))
}

// TestBatchEdgesAreVisibleInsideTheBatch pins that a statement naming an
// edge table inside a replay batch sees the edges the batch queued.
func TestBatchEdgesAreVisibleInsideTheBatch(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x59)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	edgeChain(t, stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	})
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	for table, want := range map[string]int{
		utxoCollateralEdgeTable: 3,
		utxoReferenceEdgeTable:  4,
	} {
		var count int
		require.NoError(t, db.QueryRowContext(
			ctx, "SELECT COUNT(*) FROM "+table,
		).Scan(&count))
		require.Equal(t, want, count, "%s rows inside the batch", table)
	}
	require.NoError(t, store.FlushBatch(acc, txn))
}

// TestReplayOutputStatementsHaveBoundedTexts writes batches of every output
// count from one to twelve in one write transaction. The output insert must
// take its texts from a bounded set of row counts, so each is parsed once
// per transaction however many counts the batches hold.
func TestReplayOutputStatementsHaveBoundedTexts(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingAPIStore(t)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })

	mark := len(recorder.snapshot())
	seed := byte(1)
	for outputs := 1; outputs <= 12; outputs++ {
		acc := store.NewBatchAccumulator()
		bindTestPayloads(t, store, acc)
		for range outputs {
			tx, point := spenderOf(t, seed, bytes.Repeat([]byte{0x7e}, 32), uint32(seed))
			seed++
			require.NoError(t, store.SetTransactionBatchedHistorical(
				tx, point, 0, nil, true, true, acc, txn, 0,
			))
		}
		require.NoError(t, store.FlushBatch(acc, txn))
		acc.Reset()
	}
	texts := make(map[string]int)
	for _, query := range recorder.snapshot()[mark:] {
		if strings.HasPrefix(query, "-- name: InsertReplayUtxoBatch ") {
			texts[query]++
		}
	}
	require.NotEmpty(t, texts, "no replay output insert was issued")
	// Start prepared the sequence read, which each flush's next output
	// takes its row id from.
	require.Zero(t, countStatements(recorder.snapshot()[mark:], func(q string) bool {
		return q == utxoSequenceSQL
	}), "utxo sequence read must use the cached statement")
	// One, two, four and eight rows cover every count up to twelve.
	require.LessOrEqual(t, len(texts), 4,
		"replay output insert has a text per row count")
	for query, n := range texts {
		require.Equal(t, 1, n, "statement parsed %d times: %s", n, query)
	}
}

// TestDRepPowerReadsReuseTransactionStatements reads the DRep power of
// every credential count from one to twelve twice in one write transaction.
// The reads must take their texts from a bounded set of list sizes and each
// must be parsed once per transaction.
func TestDRepPowerReadsReuseTransactionStatements(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingAPIStore(t)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)

	mark := len(recorder.snapshot())
	for range 2 {
		for n := 1; n <= 12; n++ {
			refs := make([]models.StakeCredentialRef, 0, n)
			for i := range n {
				refs = append(refs, models.NewStakeCredentialRef(0, powerKey(i)))
			}
			_, _, err := store.drepPower().readAccountPowers(ctx, db, refs)
			require.NoError(t, err)
		}
	}
	texts := make(map[string]int)
	for _, query := range recorder.snapshot()[mark:] {
		if strings.Contains(query, "FROM account a") ||
			strings.Contains(query, "FROM reward_account_output") {
			texts[query]++
		}
	}
	require.NotEmpty(t, texts, "no DRep power read was issued")
	// Lists of one, two, four, eight and sixteen cover every count up to
	// twelve, for each of the two reads.
	require.LessOrEqual(t, len(texts), 2*5,
		"DRep power read has a text per credential count")
	for query, n := range texts {
		require.Equal(t, 1, n, "statement parsed %d times: %s", n, query)
	}
}
