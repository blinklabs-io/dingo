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
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestReplayPaymentReadsPreserveOutputBatch(t *testing.T) {
	t.Parallel()
	perRow := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, perRow, 0x90)
	var txs []lcommon.Transaction
	var points []ocommon.Point
	for seed := byte(1); seed <= 8; seed++ {
		tx, point := spenderOf(t, seed, stored, 0)
		txs = append(txs, tx)
		points = append(points, point)
		require.NoError(
			t,
			perRow.SetTransaction(tx, point, 0, nil, true, nil, 0),
		)
		stored = bytes.Repeat([]byte{seed}, 32)
	}
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	seedLiveOutput(t, store, 0x90)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	for i, tx := range txs {
		require.NoError(
			t,
			store.SetTransactionBatchedHistorical(
				tx,
				points[i],
				0,
				nil,
				true,
				true,
				acc,
				txn,
				0,
			),
		)
		db, ctx, err := store.dbFromTxn(txn)
		require.NoError(t, err)
		_, script, err := store.spendScriptHash(ctx, db, tx.Inputs(), 0)
		require.NoError(t, err)
		require.False(t, script)
	}
	require.Zero(
		t,
		histogramSampleCount(t, reg, "insert", "InsertReplayUtxoBatch"),
		"payment reads must not flush unrelated queued outputs",
	)
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())
	require.Equal(
		t,
		uint64(1),
		histogramSampleCount(t, reg, "insert", "InsertReplayUtxoBatch"),
	)
	require.Equal(t, outputTableRows(t, perRow), outputTableRows(t, store))
}

func TestReplayPaymentReadRollbackAndStoredRepair(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	stored := seedLiveOutput(t, store, 0x91)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	tx, point := spenderOf(t, 1, stored, 0)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeScriptNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x97}, 28),
		nil,
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(addr.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	tx, err = mockledger.NewTransactionBuilder().
		WithId(bytes.Repeat([]byte{1}, 32)).
		WithInputs(tx.Inputs()...).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)
	require.NoError(
		t,
		store.SetTransactionBatchedHistorical(
			tx,
			point,
			0,
			nil,
			true,
			true,
			acc,
			txn,
			0,
		),
	)
	require.NoError(t, txn.(*sqlTxn).SavePoint("kept"))
	tx, point = spenderOf(t, 2, bytes.Repeat([]byte{1}, 32), 0)
	tx, err = mockledger.NewTransactionBuilder().
		WithId(bytes.Repeat([]byte{2}, 32)).
		WithInputs(tx.Inputs()...).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)
	require.NoError(
		t,
		store.SetTransactionBatchedHistorical(
			tx,
			point,
			0,
			nil,
			true,
			true,
			acc,
			txn,
			0,
		),
	)
	read := func(seed byte) (lcommon.ScriptHash, bool) {
		input, err := mockledger.NewTransactionInputBuilder().
			WithTxId(bytes.Repeat([]byte{seed}, 32)).
			WithIndex(0).
			Build()
		require.NoError(t, err)
		db, ctx, err := store.dbFromTxn(txn)
		require.NoError(t, err)
		hash, script, err := store.spendScriptHash(
			ctx,
			db,
			[]lcommon.TransactionInput{input},
			0,
		)
		require.NoError(t, err)
		return hash, script
	}
	hash, script := read(1)
	require.True(t, script)
	require.Equal(t, lcommon.ScriptHash(bytes.Repeat([]byte{0x97}, 28)), hash)
	_, script = read(2)
	require.True(t, script)
	require.NoError(t, txn.(*sqlTxn).RollbackTo("kept"))
	_, script = read(2)
	require.False(t, script)
	require.NoError(t, store.FlushBatch(acc, txn))
	repaired := bytes.Repeat([]byte{0x98}, 28)
	_, err = rawDB(t, store, txn).ExecContext(context.Background(),
		`INSERT INTO credential (hash) VALUES (?) ON CONFLICT (hash) DO NOTHING`,
		repaired)
	require.NoError(t, err)
	_, err = rawDB(
		t,
		store,
		txn,
	).ExecContext(context.Background(), `UPDATE utxo SET payment_key_id = (SELECT id FROM credential WHERE hash = ?), payment_script = true WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`, repaired, bytes.Repeat([]byte{1}, 32))
	require.NoError(t, err)
	hash, script = read(1)
	require.True(t, script)
	require.Equal(
		t,
		lcommon.ScriptHash(repaired),
		hash,
		"flushed payment views must not hide a stored repair",
	)
}
