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
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// TestBatchResolvesEachBlockIdentityOnce pins that a batch resolves a
// block's identity row once, however many of its transactions it applies,
// and that every transaction still refers to that row.
func TestBatchResolvesEachBlockIdentityOnce(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	_, block := witnessTx(t, 1, 1)
	for seed := byte(1); seed <= 4; seed++ {
		tx, _ := witnessTx(t, seed, 1)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, block, uint32(seed), nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	statements := histogramSampleCount(t, reg, "select", "GetBlockIdentityID") +
		histogramSampleCount(t, reg, "insert", "InsertBlockIdentity")
	require.LessOrEqual(t, statements, uint64(1),
		"one block's identity must be resolved once per batch")
	require.NoError(t, txn.Commit())
	got, err := store.GetTransactionsByBlockHash(block.Hash, nil)
	require.NoError(t, err)
	require.Len(t, got, 4)

	// A later batch applying more of the block's transactions finds the
	// stored identity row through the conflicting insert.
	txn = store.Transaction(context.Background())
	acc = store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	for seed := byte(5); seed <= 6; seed++ {
		tx, _ := witnessTx(t, seed, 1)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, block, uint32(seed), nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	got, err = store.GetTransactionsByBlockHash(block.Hash, nil)
	require.NoError(t, err)
	require.Len(t, got, 6)
}

// seedLiveOutput stores output 0 of a transaction hashed seed, live, paid
// to a payment key derived from seed.
func seedLiveOutput(t *testing.T, store *Store, seed byte) []byte {
	t.Helper()
	hash := bytes.Repeat([]byte{seed}, 32)
	_, err := store.writeDB.Exec(
		`INSERT INTO utxo (tx_id, output_idx, credential_tag, added_slot, amount,
    payment_key, payment_script)
VALUES (?, 0, 0, 1, '1000000', ?, FALSE)`,
		testutilTransactionID(t, store, hash),
		bytes.Repeat([]byte{seed}, 28),
	)
	require.NoError(t, err)
	return hash
}

// TestBatchWritesSpendsTogether pins that a batch writes the spends of its
// transactions together at FlushBatch, resolving a spend of an output the
// batch created without reading it back, and records every spend.
func TestBatchWritesSpendsTogether(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	stored := seedLiveOutput(t, store, 0x50)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	// Each transaction spends the previous one's output; the first spends
	// the stored output.
	spent := stored
	for seed := byte(1); seed <= 4; seed++ {
		tx, point := spenderOf(t, seed, spent, 0)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
		spent = bytes.Repeat([]byte{seed}, 32)
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	statements := histogramSampleCount(t, reg, "select", "GetUtxoSpendLookup") +
		histogramSampleCount(t, reg, "insert", "InsertUtxoSpends")
	require.LessOrEqual(t, statements, uint64(2),
		"a batch's spends must be looked up and written together")
	require.NoError(t, txn.Commit())

	spent = stored
	for seed := byte(1); seed <= 4; seed++ {
		slot, spender, found := spendRowOf(t, store, spent, 0)
		require.True(t, found, "spend by transaction %d", seed)
		require.Equal(t, int64(100+int(seed)), slot)
		require.Equal(t, bytes.Repeat([]byte{seed}, 32), spender)
		spent = spender
	}
	_, _, found := spendRowOf(t, store, spent, 0)
	require.False(t, found, "the last output stays live")
}

// TestBatchRefusesADoubleSpend pins that a queued spend still refuses a
// second spend of the same output, whether the batch created the output or
// found it stored and already spent.
func TestBatchRefusesADoubleSpend(t *testing.T) {
	t.Parallel()
	t.Run("in the batch", func(t *testing.T) {
		t.Parallel()
		store := newAPIModeSQLiteStore(t, nil)
		stored := seedLiveOutput(t, store, 0x51)
		txn := store.Transaction(context.Background())
		t.Cleanup(func() { _ = txn.Rollback() })
		acc := store.NewBatchAccumulator()
		bindTestPayloads(t, store, acc)
		defer acc.Reset()
		tx, point := spenderOf(t, 1, stored, 0)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
		tx, point = spenderOf(t, 2, stored, 0)
		err := store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		)
		require.ErrorIs(t, err, types.ErrUtxoConflict)
	})
	t.Run("stored spent", func(t *testing.T) {
		t.Parallel()
		store := newAPIModeSQLiteStore(t, nil)
		stored := seedLiveOutput(t, store, 0x52)
		tx, point := spenderOf(t, 1, stored, 0)
		require.NoError(t, applySpender(t, store, tx, point))
		txn := store.Transaction(context.Background())
		t.Cleanup(func() { _ = txn.Rollback() })
		acc := store.NewBatchAccumulator()
		bindTestPayloads(t, store, acc)
		defer acc.Reset()
		tx, point = spenderOf(t, 2, stored, 0)
		err := store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		)
		if err == nil {
			err = store.FlushBatch(acc, txn)
		}
		require.ErrorIs(t, err, types.ErrUtxoConflict)
	})
}

// TestBatchSpendsAreVisibleInsideTheBatch pins that a read of spend state
// inside the batch sees the spends the batch queued.
func TestBatchSpendsAreVisibleInsideTheBatch(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x53)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	live, err := store.GetUtxo(stored, 0, txn)
	require.NoError(t, err)
	require.NotNil(t, live)
	tx, point := spenderOf(t, 1, stored, 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	spent, err := store.GetUtxo(stored, 0, txn)
	if err == nil {
		require.Nil(t, spent, "a queued spend must be visible to the batch")
	}
	require.NoError(t, store.FlushBatch(acc, txn))
}

// addressTransactionRows lists every address_transaction row with its
// transaction's hash, sorted.
func addressTransactionRows(t *testing.T, store *Store) []string {
	t.Helper()
	rows, err := store.writeDB.Query(`
SELECT a.payment_key, a.payment_script, a.staking_key, a.credential_tag,
    t.hash, a.slot, a.tx_index
FROM address_transaction a JOIN "transaction" t ON t.id = a.transaction_id`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var (
			payment, staking, hash []byte
			script                 bool
			tag, slot, index       int64
		)
		require.NoError(t, rows.Scan(
			&payment, &script, &staking, &tag, &hash, &slot, &index,
		))
		out = append(out, fmt.Sprintf(
			"%x %t %x %d %x %d %d", payment, script, staking, tag, hash,
			slot, index,
		))
	}
	require.NoError(t, rows.Err())
	slices.Sort(out)
	return out
}

// TestBatchIndexesAddressesWithoutPerTransactionReads pins that a batch
// indexes its transactions' input addresses without a read per transaction,
// and writes the rows the per-transaction path writes.
func TestBatchIndexesAddressesWithoutPerTransactionReads(t *testing.T) {
	t.Parallel()
	chain := func(
		spent []byte,
		apply func(lcommon.Transaction, ocommon.Point),
	) {
		for seed := byte(1); seed <= 4; seed++ {
			tx, point := spenderOf(t, seed, spent, 0)
			apply(tx, point)
			spent = bytes.Repeat([]byte{seed}, 32)
		}
	}
	perRow := newAPIModeSQLiteStore(t, nil)
	chain(seedLiveOutput(t, perRow, 0x54), func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, perRow.SetTransaction(
			tx, point, 0, nil, true, nil, 0,
		))
	})

	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	stored := seedLiveOutput(t, store, 0x54)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	chain(stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	})
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	require.Zero(t, histogramSampleCount(
		t, reg, "select", "GetAddressTransactionInputs",
	), "a batch must not read input addresses per transaction")
	want := addressTransactionRows(t, perRow)
	require.Len(t, want, 8)
	require.Equal(t, want, addressTransactionRows(t, store))
}

// TestBatchSpendsRollBackToASavepoint pins that a rollback to a savepoint
// drops the spends queued after it and keeps the ones before it.
func TestBatchSpendsRollBackToASavepoint(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	kept := seedLiveOutput(t, store, 0x55)
	dropped := seedLiveOutput(t, store, 0x56)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	tx, point := spenderOf(t, 1, kept, 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, txn.(*sqlTxn).SavePoint("kept"))
	tx, point = spenderOf(t, 2, dropped, 0)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	require.NoError(t, txn.(*sqlTxn).RollbackTo("kept"))
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	_, _, found := spendRowOf(t, store, kept, 0)
	require.True(t, found)
	_, _, found = spendRowOf(t, store, dropped, 0)
	require.False(t, found)
}

// TestBatchWritesScriptsTogether pins that a batch writes the reference
// scripts of its transactions together at FlushBatch.
func TestBatchWritesScriptsTogether(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	var scripts []lcommon.PlutusV2Script
	for seed := byte(1); seed <= 3; seed++ {
		script := lcommon.PlutusV2Script{0x41, seed}
		scripts = append(scripts, script)
		scriptRef, err := cbor.Encode(&lcommon.ScriptRef{
			Type: lcommon.ScriptRefTypePlutusV2, Script: script,
		})
		require.NoError(t, err)
		txID := bytes.Repeat([]byte{0x60 + seed}, 32)
		produced, err := mockledger.NewUtxoBuilder().
			WithTxId(txID).WithIndex(0).
			WithAddress("addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd").
			WithLovelace(1_000_000).
			WithScriptRef(scriptRef).
			Build()
		require.NoError(t, err)
		input, err := mockledger.NewTransactionInputBuilder().
			WithTxId(bytes.Repeat([]byte{0x70}, 32)).
			WithIndex(uint32(seed)).Build()
		require.NoError(t, err)
		tx, err := mockledger.NewTransactionBuilder().
			WithId(txID).WithInputs(input).WithOutputs(produced.Output).
			WithValid(true).Build()
		require.NoError(t, err)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, ocommon.Point{Slot: 300 + uint64(seed), Hash: txID}, 0,
			nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	require.LessOrEqual(t,
		histogramSampleCount(t, reg, "insert", "InsertScriptIfAbsent")+
			histogramSampleCount(t, reg, "insert", "InsertScriptBatch"),
		uint64(1),
		"a batch's scripts must be written together")
	require.NoError(t, txn.Commit())
	for _, script := range scripts {
		got, err := store.GetScript(script.Hash(), nil)
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, script.RawScriptBytes(), got.Content)
	}
}
