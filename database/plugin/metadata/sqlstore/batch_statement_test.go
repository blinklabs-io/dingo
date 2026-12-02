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

	"github.com/blinklabs-io/dingo/database/types"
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
	require.LessOrEqual(t, statements, uint64(2),
		"one block's identity must be resolved once per batch")
	require.NoError(t, txn.Commit())
	got, err := store.GetTransactionsByBlockHash(block.Hash, nil)
	require.NoError(t, err)
	require.Len(t, got, 4)
}

// seedLiveOutput stores output 0 of a transaction hashed seed, live.
func seedLiveOutput(t *testing.T, store *Store, seed byte) []byte {
	t.Helper()
	hash := bytes.Repeat([]byte{seed}, 32)
	_, err := store.writeDB.Exec(
		`INSERT INTO utxo (tx_id, output_idx, credential_tag, added_slot, amount)
VALUES (?, 0, 0, 1, '1000000')`,
		testutilTransactionID(t, store, hash),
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
