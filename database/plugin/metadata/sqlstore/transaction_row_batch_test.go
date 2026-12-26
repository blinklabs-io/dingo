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
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func newAPIModeSQLiteStore(
	t testing.TB,
	reg *prometheus.Registry,
) *Store {
	t.Helper()
	db, err := OpenDB(
		"sqlite",
		fmt.Sprintf(
			"file:witness_batch_%d?mode=memory&cache=shared",
			testStoreSequence.Add(1),
		),
		"sqlite",
		false,
	)
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	seedMigratedSQLite(t, db)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	cfg := Config{
		WriteDB:         db,
		Dialect:         SQLiteDialect(),
		StorageMode:     types.StorageModeAPI,
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
	}
	if reg != nil {
		cfg.PromRegistry = reg
	}
	store, err := New(cfg)
	require.NoError(t, err)
	require.NoError(t, store.Start(context.Background()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func witnessTx(
	t *testing.T,
	seed byte,
	vkeys int,
) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	txID := make([]byte, 32)
	txID[0] = seed
	witnesses := make([]lcommon.VkeyWitness, 0, vkeys)
	for i := range vkeys {
		witnesses = append(witnesses, lcommon.VkeyWitness{
			Vkey:      []byte{seed, byte(i), 0x01},
			Signature: []byte{seed, byte(i), 0x02},
		})
	}
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID)
	tx.WithValid(true)
	tx.WithWitnesses(
		mockledger.NewMockTransactionWitnessSet().
			WithVkeyWitnesses(witnesses...),
	)
	return tx, ocommon.Point{Slot: 100 + uint64(seed), Hash: txID}
}

func keyWitnessCount(
	t *testing.T,
	store *Store,
	txn types.Txn,
) int {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var count int
	require.NoError(t, db.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM key_witness`,
	).Scan(&count))
	return count
}

// TestBatchedWitnessRowsAreFlushedAsOneMultiRowInsert checks that witness
// rows of every transaction in a batch window are held by the accumulator and
// written by FlushBatch with a single INSERT, instead of one INSERT per row
// at SetTransactionBatched time.
func TestBatchedWitnessRowsAreFlushedAsOneMultiRowInsert(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	for seed := byte(1); seed <= 3; seed++ {
		tx, point := witnessTx(t, seed, 2)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	}
	require.Zero(
		t,
		keyWitnessCount(t, store, txn),
		"witness rows must wait in the accumulator until FlushBatch",
	)

	// FlushBatch also writes the batch's queued application rows, so the
	// witness insert is counted by name.
	insertsBefore := histogramSampleCount(
		t, reg, "insert", vkeyWitnessShape.name,
	)
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(
		t,
		uint64(1),
		histogramSampleCount(t, reg, "insert", vkeyWitnessShape.name)-
			insertsBefore,
		"FlushBatch must write all queued witness rows with one INSERT",
	)
	require.Equal(t, 6, keyWitnessCount(t, store, txn))
}

// TestBatchedWitnessRowsReplacePendingRowsOfSameTransaction pins the
// replace-wholesale semantics of the immediate path: applying a transaction
// again inside one window must not leave its earlier queued rows behind.
func TestBatchedWitnessRowsReplacePendingRowsOfSameTransaction(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	for range 2 {
		tx, point := witnessTx(t, 7, 2)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(t, 2, keyWitnessCount(t, store, txn))
}

// TestBatchedWitnessRowsReplaceFlushedRowsOfSameTransaction covers the same
// transaction being re-applied in a later window, after its rows were
// flushed.
func TestBatchedWitnessRowsReplaceFlushedRowsOfSameTransaction(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	for range 2 {
		tx, point := witnessTx(t, 9, 3)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
		require.NoError(t, store.FlushBatch(acc, txn))
	}
	require.Equal(t, 3, keyWitnessCount(t, store, txn))
}

// TestBatchAccumulatorResetDropsQueuedWitnessRows checks that a discarded
// window writes nothing when the accumulator is reused.
func TestBatchAccumulatorResetDropsQueuedWitnessRows(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	tx, point := witnessTx(t, 5, 2)
	require.NoError(t, store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, txn, 0,
	))
	acc.Reset()
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Zero(t, keyWitnessCount(t, store, txn))
}

// allShapesWitnessTx builds a transaction carrying a row for every witness
// insert shape, so each shape's transaction_id column position is exercised.
func allShapesWitnessTx(
	t *testing.T,
	seed byte,
) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	txID := make([]byte, 32)
	txID[0] = seed
	var datum lcommon.Datum
	datum.SetCbor([]byte{0x01})
	var redeemerData lcommon.Datum
	redeemerData.SetCbor([]byte{0x02})
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID)
	tx.WithValid(true)
	tx.WithWitnesses(
		mockledger.NewMockTransactionWitnessSet().
			WithVkeyWitnesses(lcommon.VkeyWitness{
				Vkey:      []byte{seed, 0x01},
				Signature: []byte{seed, 0x02},
			}).
			WithBootstrapWitnesses(lcommon.BootstrapWitness{
				PublicKey:  []byte{seed, 0x03},
				Signature:  []byte{seed, 0x04},
				ChainCode:  []byte{seed, 0x05},
				Attributes: []byte{0xa0},
			}).
			WithPlutusV1Scripts(lcommon.PlutusV1Script{seed, 0x06}).
			WithPlutusData(datum).
			WithRedeemers(&conway.ConwayRedeemers{
				Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
					{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
						Data:    redeemerData,
						ExUnits: lcommon.ExUnits{Memory: 10, Steps: 20},
					},
				},
			}),
	)
	return tx, ocommon.Point{Slot: 200 + uint64(seed), Hash: txID}
}

func witnessTableCounts(
	t *testing.T,
	store *Store,
	txn types.Txn,
) map[string]int {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	counts := make(map[string]int)
	for _, table := range []string{
		"key_witness", "witness_scripts", "plutus_data", "redeemer",
	} {
		var count int
		require.NoError(t, db.QueryRowContext(
			ctx,
			"SELECT COUNT(*) FROM "+table,
		).Scan(&count))
		counts[table] = count
	}
	return counts
}

// TestBatchedWitnessRowsReplacePendingRowsOfEveryShape re-applies one
// transaction inside a window and checks that each witness table ends with
// the rows of a single application, matching the immediate path.
func TestBatchedWitnessRowsReplacePendingRowsOfEveryShape(t *testing.T) {
	t.Parallel()
	want := map[string]int{
		"key_witness": 2, "witness_scripts": 1, "plutus_data": 1, "redeemer": 1,
	}

	immediate := newAPIModeSQLiteStore(t, nil)
	immediateTxn := immediate.Transaction(context.Background())
	t.Cleanup(func() { _ = immediateTxn.Rollback() })
	bindTestPayloads(t, immediate, immediateTxn)
	tx, point := allShapesWitnessTx(t, 11)
	require.NoError(t, immediate.SetTransaction(
		tx, point, 0, nil, true, immediateTxn, 0,
	))
	require.Equal(t, want, witnessTableCounts(t, immediate, immediateTxn))

	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	for range 2 {
		tx, point := allShapesWitnessTx(t, 11)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(t, want, witnessTableCounts(t, store, txn))
}

// apiDetailTx builds a transaction with metadata labels, one output carrying
// an inline datum, and one input, so it queues address, label and datum rows
// besides its vkey witness.
func apiDetailTx(t *testing.T, seed byte) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	fx := buildSharedCredentialTx(t, seed)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(fx.tx.Outputs()[0].Address().String()).
		WithLovelace(fx.producedAmount).
		WithDatum([]byte{0x18, 0x2a}).
		Build()
	require.NoError(t, err)
	txID := make([]byte, 32)
	txID[0] = seed
	txID[1] = 0xcc
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID)
	tx.WithInputs(fx.tx.Inputs()...)
	tx.WithOutputs(output)
	tx.WithMetadata([]byte{0xa2, 0x01, 0x61, 0x61, 0x02, 0x05})
	tx.WithValid(true)
	tx.WithWitnesses(
		mockledger.NewMockTransactionWitnessSet().
			WithVkeyWitnesses(lcommon.VkeyWitness{
				Vkey:      []byte{seed, 0x01},
				Signature: []byte{seed, 0x02},
			}),
	)
	return tx, ocommon.Point{Slot: 300 + uint64(seed), Hash: txID}
}

func TestAddressTransactionIndexUsesOnlyRequestedOutputFromProducer(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	producerID := make([]byte, 32)
	producerID[0] = 0xaa
	unrequestedPaymentKey := make([]byte, 28)
	unrequestedPaymentKey[0] = 0x11
	requestedPaymentKey := make([]byte, 28)
	requestedPaymentKey[0] = 0x22
	for outputIndex, paymentKey := range [][]byte{
		unrequestedPaymentKey,
		requestedPaymentKey,
	} {
		_, err := store.writeDB.Exec(`
INSERT INTO utxo (
    tx_id, output_idx, payment_key_id, credential_tag, added_slot,
    amount, payment_script
) VALUES (?, ?, ?, 0, 1, '1000000', FALSE)`,
			testutil.TransactionID(t, store.writeDB, producerID), outputIndex,
			testutil.CredentialID(t, store.writeDB, paymentKey),
		)
		require.NoError(t, err)
	}
	input, err := mockledger.NewSimpleTransactionInput(producerID, 1)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr_test1qz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3jcu5d8ps7zex2k2xt3uqxgjqnnj83ws8lhrn648jjxtwq2ytjqp").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	transactionID := make([]byte, 32)
	transactionID[0] = 0xbb
	transaction, err := mockledger.NewTransactionBuilder().
		WithId(transactionID).
		WithInputs(input).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)

	txn := store.Transaction(context.Background())
	defer txn.Rollback()
	require.NoError(t, store.SetTransaction(
		transaction,
		ocommon.Point{Slot: 2, Hash: transactionID},
		0,
		nil,
		true,
		txn,
		0,
	))
	require.NoError(t, txn.Commit())

	rows, err := store.writeDB.Query(`
SELECT c.hash
FROM address_transaction AS a
JOIN credential AS c ON c.id = a.payment_key_id
JOIN "transaction" AS t ON t.id = a.transaction_id
WHERE t.hash = ?`,
		transactionID,
	)
	require.NoError(t, err)
	defer rows.Close()
	var got [][]byte
	for rows.Next() {
		var paymentKey []byte
		require.NoError(t, rows.Scan(&paymentKey))
		got = append(got, paymentKey)
	}
	require.NoError(t, rows.Err())
	require.Contains(t, got, requestedPaymentKey)
	require.NotContains(t, got, unrequestedPaymentKey)
}

func TestAddressTransactionIndexPreservesCredentialKindForInvalidInputs(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	ctx := context.Background()
	payment := bytes.Repeat([]byte{0x71}, 28)
	staking := bytes.Repeat([]byte{0x72}, 28)
	keyProducer := bytes.Repeat([]byte{0x11}, 32)
	scriptProducer := bytes.Repeat([]byte{0x22}, 32)
	for _, output := range []struct {
		txHash []byte
		script bool
	}{
		{txHash: keyProducer},
		{txHash: scriptProducer, script: true},
	} {
		_, err := store.writeDB.ExecContext(ctx, `
INSERT INTO utxo (
    tx_id, output_idx, payment_key_id, payment_script, staking_key_id,
    credential_tag, added_slot, amount
) VALUES (?, 0, ?, ?, ?, 0, 1, '1000000')`,
			testutil.TransactionID(t, store.writeDB, output.txHash),
			testutil.CredentialID(t, store.writeDB, payment), output.script,
			testutil.CredentialID(t, store.writeDB, staking),
		)
		require.NoError(t, err)
	}
	insertTransaction := func(hash []byte, slot int64) int64 {
		result, err := testutil.ExecTransactionInsert(store.writeDB,
			`
INSERT INTO "transaction" (hash, block_hash, slot, type, block_index, valid)
VALUES (?, ?, ?, 0, 0, TRUE)`, hash, bytes.Repeat([]byte{0xaa}, 32), slot)
		require.NoError(t, err)
		id, err := result.LastInsertId()
		require.NoError(t, err)
		return id
	}
	index := func(transactionID int64, tx lcommon.Transaction, slot uint64) {
		rows := &rowBatch{}
		require.NoError(t, store.indexTransactionAddresses(
			ctx, store.writeDB, rows, transactionID, tx, slot, 0,
			nil, store.dialect.ParameterLimit(), true,
		))
		require.NoError(t, rows.flush(
			ctx, newDialectQueryer(store.writeDB, store.dialect.Name()),
			nil, store.dialect.ParameterLimit(),
		))
	}
	keyInput, err := mockledger.NewSimpleTransactionInput(keyProducer, 0)
	require.NoError(t, err)
	scriptInput, err := mockledger.NewSimpleTransactionInput(scriptProducer, 0)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress("addr_test1qz2fxv2umyhttkxyxp8x0dlpdt3k6cwng5pxj3jhsydzer3jcu5d8ps7zex2k2xt3uqxgjqnnj83ws8lhrn648jjxtwq2ytjqp").
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	invalidHash := bytes.Repeat([]byte{0x31}, 32)
	invalid, err := mockledger.NewTransactionBuilder().
		WithId(invalidHash).
		WithInputs(keyInput).
		WithOutputs(output).
		WithValid(false).
		Build()
	require.NoError(t, err)
	invalidID := insertTransaction(invalidHash, 2)
	index(invalidID, invalid, 2)

	producerHash := bytes.Repeat([]byte{0x32}, 32)
	producerID := insertTransaction(producerHash, 1)
	_, err = store.writeDB.ExecContext(ctx, `
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, TRUE, ?, 0, ?, 1, 0)`,
		testutil.CredentialID(t, store.writeDB, payment),
		testutil.CredentialID(t, store.writeDB, staking), producerID)
	require.NoError(t, err)

	sharedHash := bytes.Repeat([]byte{0x33}, 32)
	shared, err := mockledger.NewTransactionBuilder().
		WithId(sharedHash).
		WithInputs(keyInput, scriptInput).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)
	sharedID := insertTransaction(sharedHash, 3)
	index(sharedID, shared, 3)
	var sharedRows int
	require.NoError(t, store.readDB.QueryRowContext(ctx, `
SELECT COUNT(*) FROM address_transaction
WHERE transaction_id = ? AND payment_key_id = (
    SELECT id FROM credential WHERE hash = ?)`, sharedID, payment).Scan(&sharedRows))
	require.Equal(t, 2, sharedRows)

	keyCount, err := store.CountTransactionsByPaymentCred(payment, false, nil)
	require.NoError(t, err)
	scriptCount, err := store.CountTransactionsByPaymentCred(payment, true, nil)
	require.NoError(t, err)
	require.Equal(t, 2, keyCount)
	require.Equal(t, 2, scriptCount)
}

func TestAddressTransactionRebuildRetriesAfterMissingHistory(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	ctx := context.Background()
	hash := bytes.Repeat([]byte{0x41}, 32)
	blockHash := bytes.Repeat([]byte{0x42}, 32)
	result, err := testutil.ExecTransactionInsert(store.writeDB,
		`
INSERT INTO "transaction" (hash, block_hash, slot, type, block_index, valid)
VALUES (?, ?, 10, 0, 0, TRUE)`, hash, blockHash)
	require.NoError(t, err)
	id, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = store.writeDB.ExecContext(ctx, `
INSERT INTO address_transaction (
    payment_key_id, transaction_id, slot, tx_index
) VALUES (?, ?, 10, 0)`,
		testutil.CredentialID(t, store.writeDB, []byte("legacy")), id)
	require.NoError(t, err)
	_, err = store.writeDB.ExecContext(ctx, `
INSERT INTO address_transaction_rebuild_source (transaction_id) VALUES (?)`, id)
	require.NoError(t, err)

	err = store.RebuildAddressTransactionIndex(ctx,
		func(context.Context, models.Transaction) ([]models.AddressTransaction, error) {
			return nil, fmt.Errorf("retained block is missing")
		},
	)
	require.ErrorContains(t, err, "retained block is missing")
	var sourceCount, indexCount int
	require.NoError(t, store.readDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM address_transaction_rebuild_source",
	).Scan(&sourceCount))
	require.NoError(t, store.readDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM address_transaction",
	).Scan(&indexCount))
	require.Equal(t, 1, sourceCount)
	require.Zero(t, indexCount)

	payment := []byte("recovered")
	require.NoError(t, store.RebuildAddressTransactionIndex(ctx,
		func(_ context.Context, transaction models.Transaction) ([]models.AddressTransaction, error) {
			return []models.AddressTransaction{{
				PaymentKey: payment, PaymentScript: true,
			}}, nil
		},
	))
	var gotPayment []byte
	var gotScript bool
	require.NoError(t, store.readDB.QueryRowContext(ctx, `
SELECT c.hash, a.payment_script FROM address_transaction a
JOIN credential c ON c.id = a.payment_key_id WHERE a.transaction_id = ?`, id).
		Scan(&gotPayment, &gotScript))
	require.Equal(t, payment, gotPayment)
	require.True(t, gotScript)
	require.NoError(t, store.readDB.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM address_transaction_rebuild_source",
	).Scan(&sourceCount))
	require.Zero(t, sourceCount)
}

func assetOutputTx(
	t *testing.T,
	seed byte,
) (lcommon.Transaction, ocommon.Point, []byte, []byte) {
	t.Helper()
	fx := buildSharedCredentialTx(t, seed)
	policyID := make([]byte, 28)
	policyID[0] = seed
	assetName := []byte{seed, 0x42}
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(fx.tx.Outputs()[0].Address().String()).
		WithLovelace(3_000_000).
		WithAssets(mockledger.Asset{
			PolicyId:  policyID,
			AssetName: assetName,
			Amount:    7,
		}).
		Build()
	require.NoError(t, err)
	txID := make([]byte, 32)
	txID[0] = seed
	txID[1] = 0xdd
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID)
	tx.WithOutputs(output)
	tx.WithValid(true)
	return tx, ocommon.Point{Slot: 400 + uint64(seed), Hash: txID}, policyID, assetName
}

func TestSetTransactionPersistsAssetUtxoAddress(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	tx, point, _, _ := assetOutputTx(t, 0x51)
	require.NoError(t, store.SetTransaction(
		tx, point, 0, nil, true, nil, 0,
	))

	var address string
	require.NoError(t, store.writeDB.QueryRow(
		"SELECT a.address FROM utxo_address ua "+
			"JOIN address a ON a.id = ua.address_id "+
			"JOIN utxo u ON u.id = ua.utxo_id "+
			"WHERE u.tx_id = (SELECT id FROM \"transaction\" WHERE hash = ?) AND u.output_idx = 0",
		tx.Hash().Bytes(),
	).Scan(&address))
	require.Equal(t, tx.Outputs()[0].Address().String(), address)
}

func TestSetTransactionPersistsAdaOnlyUtxoAddress(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	fx := buildSharedCredentialTx(t, 0x53)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(fx.tx.Outputs()[0].Address().String()).
		WithLovelace(3_000_000).
		Build()
	require.NoError(t, err)
	txID := bytes.Repeat([]byte{0x53}, 32)
	tx := mockledger.NewTransactionBuilder()
	tx.WithId(txID)
	tx.WithOutputs(output)
	tx.WithValid(true)
	require.NoError(t, store.SetTransaction(
		tx, ocommon.Point{Slot: 453, Hash: txID}, 0, nil, true, nil, 0,
	))

	var address string
	require.NoError(t, store.writeDB.QueryRow(
		"SELECT a.address FROM utxo_address ua "+
			"JOIN address a ON a.id = ua.address_id "+
			"JOIN utxo u ON u.id = ua.utxo_id "+
			"WHERE u.tx_id = (SELECT id FROM \"transaction\" WHERE hash = ?) AND u.output_idx = 0",
		txID,
	).Scan(&address))
	require.Equal(t, output.Address().String(), address)
}

func TestSetTransactionSkipsAssetUtxoAddressInCoreMode(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.Equal(t, types.StorageModeCore, store.storageMode)
	tx, point, _, _ := assetOutputTx(t, 0x52)
	require.NoError(t, store.SetTransaction(
		tx, point, 0, nil, true, nil, 0,
	))

	var count int
	require.NoError(t, store.writeDB.QueryRow(
		"SELECT COUNT(*) FROM utxo_address ua "+
			"JOIN utxo u ON u.id = ua.utxo_id "+
			"WHERE u.tx_id = (SELECT id FROM \"transaction\" WHERE hash = ?) AND u.output_idx = 0",
		tx.Hash().Bytes(),
	).Scan(&count))
	require.Zero(t, count, "core mode must not persist API-only UTxO addresses")
}

// TestDeferredAssetRelationsSkipAddressInCoreMode pins that core mode never
// resolves the API-only address, so an asset-bearing UTxO without Address or
// CBOR still persists its relations.
func TestDeferredAssetRelationsSkipAddressInCoreMode(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.Equal(t, types.StorageModeCore, store.storageMode)
	utxo := models.Utxo{
		Assets: []models.Asset{{
			PolicyId: bytes.Repeat([]byte{0x54}, 28),
			Name:     []byte("tok"),
			Amount:   1,
		}},
	}
	var rows rowBatch
	require.NoError(t, store.persistUtxoRelationsWithDeferredAssets(
		context.Background(), store.writeDB, &utxo, 1, &rows,
	))
	for _, entry := range rows.entries {
		require.NotEqual(
			t, utxoAddressShape.table, entry.shape.table,
			"core mode must not queue API-only UTxO addresses",
		)
	}
}

func tableCounts(
	t *testing.T,
	store *Store,
	txn types.Txn,
	tables ...string,
) map[string]int {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	counts := make(map[string]int)
	for _, table := range tables {
		var count int
		require.NoError(t, db.QueryRowContext(
			ctx,
			"SELECT COUNT(*) FROM "+table,
		).Scan(&count))
		counts[table] = count
	}
	return counts
}

// TestBatchedAPIDetailRowsWaitForFlush checks that address, metadata label
// and datum rows are queued like witness rows, and that re-applying the
// transaction inside the window leaves the rows of one application, as the
// immediate path does.
func TestBatchedAPIDetailRowsWaitForFlush(t *testing.T) {
	t.Parallel()
	tables := []string{
		"address_transaction", "transaction_metadata_label", "datum",
	}

	immediate := newAPIModeSQLiteStore(t, nil)
	immediateTxn := immediate.Transaction(context.Background())
	t.Cleanup(func() { _ = immediateTxn.Rollback() })
	bindTestPayloads(t, immediate, immediateTxn)
	tx, point := apiDetailTx(t, 21)
	require.NoError(t, immediate.SetTransaction(
		tx, point, 0, nil, true, immediateTxn, 0,
	))
	want := tableCounts(t, immediate, immediateTxn, tables...)
	require.Equal(t, map[string]int{
		"address_transaction": 1, "transaction_metadata_label": 2, "datum": 1,
	}, want)

	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	for range 2 {
		tx, point := apiDetailTx(t, 21)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	}
	require.Equal(t, map[string]int{
		"address_transaction": 0, "transaction_metadata_label": 0, "datum": 0,
	}, tableCounts(t, store, txn, tables...))
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(t, want, tableCounts(t, store, txn, tables...))
}

func TestBatchedProducedAssetRowsWaitForFlush(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	type assetRef struct {
		policyID []byte
		name     []byte
	}
	assets := make([]assetRef, 0, 3)
	for seed := byte(1); seed <= 3; seed++ {
		tx, point, policyID, name := assetOutputTx(t, seed)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
		assets = append(assets, assetRef{policyID: policyID, name: name})
	}
	require.Zero(
		t,
		tableCounts(t, store, txn, "asset_holding")["asset_holding"],
		"new UTxO holdings must remain staged with the transaction batch",
	)
	require.Zero(t, tableCounts(t, store, txn, "utxo_address")["utxo_address"])
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(
		t, 3,
		tableCounts(t, store, txn, "asset_holding")["asset_holding"],
	)
	require.Equal(t, 3, tableCounts(t, store, txn, "utxo_address")["utxo_address"])
	for _, ref := range assets {
		held, err := store.AssetHeld(
			lcommon.NewBlake2b224(ref.policyID), ref.name, txn,
		)
		require.NoError(t, err)
		require.True(t, held)
		quantity, err := store.GetAssetQuantityByPolicyAndName(
			lcommon.NewBlake2b224(ref.policyID), ref.name, txn,
		)
		require.NoError(t, err)
		require.Equal(t, "7", quantity.String())
	}
}

func TestBatchedStakeDeltasCoalesceUntilFlush(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	credential := models.NewStakeCredentialRef(0, []byte("stake-key"))
	for i, row := range []struct {
		amount      string
		deletedSlot int64
	}{
		{amount: "5000000"},
		{amount: "3000000"},
		{amount: "2000000"},
		{amount: "2000000", deletedSlot: 200},
	} {
		txID := make([]byte, 32)
		txID[0] = byte(i + 1)
		result, err := store.writeDB.ExecContext(t.Context(), `
INSERT INTO utxo (tx_id, output_idx, staking_key_id, credential_tag, added_slot, amount)
VALUES (?, 0, ?, ?, 1, ?)`,
			testutil.TransactionID(t, store.writeDB, txID),
			testutil.CredentialID(t, store.writeDB, credential.Key),
			int64(credential.Tag), row.amount,
		)
		require.NoError(t, err)
		seedSpend(t, store.writeDB, result, row.deletedSlot)
	}
	_, err := store.writeDB.ExecContext(t.Context(), `
INSERT INTO reward_live_stake (
    credential_tag, staking_key, utxo_stake, reward_stake, total_stake,
    registered, updated_slot, calculation_version
) VALUES (?, ?, '5000000', '0', '5000000', FALSE, 50, ?)`,
		int64(credential.Tag), credential.Key, models.RewardStakeCalculationVersion,
	)
	require.NoError(t, err)

	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc, ok := store.NewBatchAccumulator().(*transactionBatchAccumulator)
	require.True(t, ok)
	defer acc.Reset()
	require.NoError(t, acc.addStakeDeltas(
		[]stakeCredentialDelta{{ref: credential, delta: 3_000_000}}, 100,
	))
	require.NoError(t, acc.addStakeDeltas(
		[]stakeCredentialDelta{
			{ref: credential, delta: 2_000_000},
			{ref: credential, delta: -2_000_000},
		},
		200,
	))
	require.Len(t, acc.stakeDeltas, 1)
	require.Equal(t, int64(3_000_000), acc.stakeDeltas[credential.MapKey()].delta)

	require.NoError(t, store.FlushBatch(acc, txn))
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var utxoStake string
	var updatedSlot int64
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT utxo_stake, updated_slot FROM reward_live_stake
WHERE credential_tag = ? AND staking_key = ?`,
		int64(credential.Tag), credential.Key,
	).Scan(&utxoStake, &updatedSlot))
	require.Equal(t, "8000000", utxoStake)
	require.Equal(t, int64(200), updatedSlot)
}

func TestSetTransactionBatchedCoalescesStakeDeltas(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	stakingKey := lcommon.NewBlake2b224([]byte("stake-key"))
	paymentKey := lcommon.NewBlake2b224([]byte("payment-key"))
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey,
		lcommon.AddressNetworkTestnet,
		paymentKey.Bytes(),
		stakingKey.Bytes(),
	)
	require.NoError(t, err)
	credential := models.NewStakeCredentialRef(0, stakingKey.Bytes())
	_, err = store.writeDB.ExecContext(t.Context(), `
INSERT INTO reward_live_stake (
    credential_tag, staking_key, utxo_stake, reward_stake, total_stake,
    registered, updated_slot, calculation_version
) VALUES (?, ?, '0', '0', '0', FALSE, 0, ?)`,
		int64(credential.Tag), credential.Key, models.RewardStakeCalculationVersion,
	)
	require.NoError(t, err)
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })

	for i, amount := range []uint64{3_000_000, 2_000_000} {
		txID := make([]byte, 32)
		txID[0] = byte(i + 1)
		output, err := mockledger.NewTransactionOutputBuilder().
			WithAddress(address.String()).
			WithLovelace(amount).
			Build()
		require.NoError(t, err)
		tx := mockledger.NewTransactionBuilder()
		tx.WithId(txID)
		tx.WithOutputs(output)
		tx.WithValid(true)
		require.NoError(t, store.SetTransactionBatched(
			tx,
			ocommon.Point{Slot: uint64(100 + i), Hash: txID},
			0,
			nil,
			true,
			acc,
			txn,
			0,
		))
	}

	batched, ok := acc.(*transactionBatchAccumulator)
	require.True(t, ok)
	require.Len(t, batched.stakeDeltas, 1)
	require.Equal(t, int64(5_000_000), batched.stakeDeltas[credential.MapKey()].delta)
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var utxoStake string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT utxo_stake FROM reward_live_stake
WHERE credential_tag = ? AND staking_key = ?`,
		int64(credential.Tag), credential.Key,
	).Scan(&utxoStake))
	require.Equal(t, "0", utxoStake)

	require.NoError(t, store.FlushBatchStakeDeltas(acc, txn))
	require.Empty(t, batched.stakeDeltas)
	require.False(t, batched.rows.empty())
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT utxo_stake FROM reward_live_stake
WHERE credential_tag = ? AND staking_key = ?`,
		int64(credential.Tag), credential.Key,
	).Scan(&utxoStake))
	require.Equal(t, "5000000", utxoStake)

	require.NoError(t, store.FlushBatch(acc, txn))
	var updatedSlot int64
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT utxo_stake, updated_slot FROM reward_live_stake
WHERE credential_tag = ? AND staking_key = ?`,
		int64(credential.Tag), credential.Key,
	).Scan(&utxoStake, &updatedSlot))
	require.Equal(t, "5000000", utxoStake)
	require.Equal(t, int64(101), updatedSlot)
}

func TestBatchedStakeDeltasRestoreOnSavepointRollback(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc, ok := store.NewBatchAccumulator().(*transactionBatchAccumulator)
	require.True(t, ok)
	defer acc.Reset()
	txn := store.Transaction(t.Context())
	t.Cleanup(func() { _ = txn.Rollback() })
	sqlTxn := txn.(*sqlTxn)
	credential := models.NewStakeCredentialRef(0, []byte("stake-key"))
	require.NoError(t, acc.addStakeDeltas(
		[]stakeCredentialDelta{{ref: credential, delta: 3_000_000}}, 100,
	))
	require.NoError(t, sqlTxn.bindBatch(acc))
	require.NoError(t, sqlTxn.SavePoint("stake_checkpoint"))
	require.NoError(t, acc.addStakeDeltas(
		[]stakeCredentialDelta{{ref: credential, delta: -2_000_000}}, 200,
	))
	require.NoError(t, sqlTxn.RollbackTo("stake_checkpoint"))
	require.Equal(
		t,
		pendingStakeCredentialDelta{ref: credential, delta: 3_000_000, slot: 100},
		acc.stakeDeltas[credential.MapKey()],
	)
}

// TestBatchedRowsOfFailedWriteAreNotQueued applies a transaction whose write
// fails after its rows were built. Its local SQL transaction rolls back, so
// none of its rows may reach a later FlushBatch.
func TestBatchedRowsOfFailedWriteAreNotQueued(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	tx, point := apiDetailTx(t, 23)
	_, err := store.writeDB.ExecContext(context.Background(), `
INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, 0, 1, '1')`,
		testutil.TransactionID(t, store.writeDB, tx.Inputs()[0].Id().Bytes()),
	)
	require.NoError(t, err)
	other := testutil.TransactionID(t, store.writeDB, bytes32(0xc7))
	_, err = store.writeDB.ExecContext(context.Background(), `
INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
SELECT id, ?, 5 FROM utxo`, other)
	require.NoError(t, err)
	err = store.SetTransactionBatchedHistorical(
		tx, point, 0, nil, true, true, acc, nil, 0,
	)
	require.ErrorIs(t, err, types.ErrUtxoConflict)

	require.NoError(t, store.FlushBatch(acc, nil))
	require.Equal(t, map[string]int{
		"key_witness": 0, "address_transaction": 0,
		"transaction_metadata_label": 0, "datum": 0,
	}, tableCounts(
		t, store, nil,
		"key_witness", "address_transaction",
		"transaction_metadata_label", "datum",
	))
}

// TestRowBatchFlushSplitsAtParameterLimit checks that a flush never binds
// more than the parameter limit in one statement.
func TestRowBatchFlushSplitsAtParameterLimit(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	tx, point := witnessTx(t, 25, 0)
	require.NoError(t, store.SetTransaction(tx, point, 0, nil, true, txn, 0))
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var transactionID int64
	require.NoError(t, db.QueryRowContext(
		ctx, `SELECT id FROM "transaction"`,
	).Scan(&transactionID))

	// A small injected limit splits after a few rows instead of thousands.
	const parameterLimit = 40
	rowsPerStatement := parameterLimit / len(vkeyWitnessShape.columns)
	require.Positive(t, rowsPerStatement)
	rowCount := rowsPerStatement + 1
	var rows rowBatch
	for i := range rowCount {
		rows.add(
			vkeyWitnessShape,
			[]byte(fmt.Sprintf("vkey-%d", i)),
			[]byte(fmt.Sprintf("signature-%d", i)),
			transactionID, 0,
		)
	}
	insertsBefore := counterValue(t, reg, "insert")
	require.NoError(t, rows.flush(ctx, db, nil, parameterLimit))
	require.Equal(t, float64(2), counterValue(t, reg, "insert")-insertsBefore)
	require.Equal(t, rowCount, keyWitnessCount(t, store, txn))
	require.True(t, rows.empty())
}

func TestRowBatchTracksEstimatedPayloadBytes(t *testing.T) {
	t.Parallel()

	var rows rowBatch
	rows.enableSizeTracking()
	payload := make([]byte, 4, 16)
	rows.add(witnessScriptShape, payload, int64(1), 0)
	expectedSize := rowBatchRowOverheadBytes +
		3*rowBatchValueOverheadBytes + int64(cap(payload))
	require.Equal(t, expectedSize, rows.EstimatedSizeBytes())

	cloned := rows.clone()
	require.Equal(t, expectedSize, cloned.EstimatedSizeBytes())
	cloned.dropTransaction(1)
	require.Zero(t, cloned.EstimatedSizeBytes())
	require.Equal(t, expectedSize, rows.EstimatedSizeBytes())
}

func TestRowBatchFlushAssetMintBurnKeepsUniqueEvents(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)

	policyID := make([]byte, 28)
	_, err = db.ExecContext(ctx, store.dialect.Rebind(
		`INSERT INTO "transaction" (hash) VALUES (?)`), make([]byte, 32))
	require.NoError(t, err)
	var txID int64
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT id FROM "transaction"`).Scan(&txID))
	rows := rowBatch{}
	rows.add(assetMintBurnShape, txID, policyID, []byte("first"), uint64(100), "5", uint32(0))
	rows.add(assetMintBurnShape, txID, policyID, []byte("second"), uint64(100), "-2", uint32(0))
	rows.add(assetMintBurnShape, txID, policyID, []byte("first"), uint64(100), "5", uint32(0))

	require.NoError(t, rows.flush(ctx, db, nil, store.dialect.ParameterLimit()))
	var count int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM asset_mint_burn`,
	).Scan(&count))
	require.Equal(t, 2, count)
	var quantity string
	require.NoError(t, db.QueryRowContext(ctx, `
SELECT m.quantity FROM asset_mint_burn m
JOIN asset_identity i ON i.id = m.asset_id WHERE i.name = ?`, []byte("second"),
	).Scan(&quantity))
	require.Equal(t, "-2", quantity)
}

// An asset with an empty name, such as Preview's CIP-25 v2 policy
// 1b6ed7ba…, must be stored under a zero-length name: a NULL name escapes the
// unique key on replay and matches no asset read, which then reports no
// initial mint transaction and no on-chain metadata.
func TestBatchedMintOfEmptyAssetNameIsReadable(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()

	policy := lcommon.NewBlake2b224(bytes.Repeat([]byte{0x1b}, 28))
	txID := bytes.Repeat([]byte{0x61}, 32)
	mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeMint{
			policy: {cbor.NewByteString(nil): big.NewInt(1)},
		},
	)
	for range 2 {
		tx := mockledger.NewTransactionBuilder()
		tx.WithId(txID)
		tx.WithMint(&mint)
		tx.WithValid(true)
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, ocommon.Point{Slot: 500, Hash: txID}, 0, nil, true, true,
			acc, txn, 0,
		))
	}
	require.NoError(t, store.FlushBatch(acc, txn))

	for _, name := range [][]byte{nil, {}} {
		initial, count, err := store.GetAssetMintBurnInfo(policy, name, txn)
		require.NoError(t, err)
		require.Equal(t, txID, initial)
		require.Equal(t, 1, count)
	}
}

type recordingQueryer struct {
	queryer
	statements []string
}

// QueryContext answers every lookup with no rows, so a dictionary resolve
// finds nothing and the statements around it are still recorded.
func (q *recordingQueryer) QueryContext(
	ctx context.Context,
	query string,
	args ...any,
) (*sql.Rows, error) {
	return emptyRowsDB.QueryContext(ctx, query, args...)
}

type emptyRowsDriver struct{}

func (emptyRowsDriver) Open(string) (driver.Conn, error) {
	return emptyRowsConn{}, nil
}

type emptyRowsConn struct{}

func (emptyRowsConn) Prepare(query string) (driver.Stmt, error) {
	return emptyRowsStmt{}, nil
}
func (emptyRowsConn) Close() error { return nil }

func (emptyRowsConn) Begin() (driver.Tx, error) { return nil, errors.New("no tx") }

type emptyRowsStmt struct{}

func (emptyRowsStmt) Close() error  { return nil }
func (emptyRowsStmt) NumInput() int { return -1 }
func (emptyRowsStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(0), nil
}
func (emptyRowsStmt) Query([]driver.Value) (driver.Rows, error) {
	return emptyRows{}, nil
}

type emptyRows struct{}

func (emptyRows) Columns() []string         { return []string{"id", "hash"} }
func (emptyRows) Close() error              { return nil }
func (emptyRows) Next([]driver.Value) error { return io.EOF }

// emptyRowsDB is a database whose every query returns no rows.
var emptyRowsDB = func() *sql.DB {
	sql.Register("dingo-empty-rows", emptyRowsDriver{})
	db, err := sql.Open("dingo-empty-rows", "")
	if err != nil {
		panic(err)
	}
	return db
}()

func (q *recordingQueryer) ExecContext(
	_ context.Context,
	query string,
	_ ...any,
) (sql.Result, error) {
	q.statements = append(q.statements, query)
	return driver.RowsAffected(0), nil
}

// TestRowBatchFlushTranslatesForProviders pins the PostgreSQL and MySQL
// rendering of every multi-row shape, including placeholders, quoted
// identifiers, and conflict-clause rewrites.
func TestRowBatchFlushTranslatesForProviders(t *testing.T) {
	t.Parallel()
	var rows rowBatch
	for i := range 2 {
		seed := byte(i + 1)
		rows.add(
			vkeyWitnessShape,
			[]byte{seed, 0x01}, []byte{seed, 0x02}, int64(seed), 0,
		)
		rows.add(
			bootstrapWitnessShape,
			[]byte{seed, 0x03}, []byte{seed, 0x04}, []byte{seed, 0x05},
			[]byte{seed, 0x06}, int64(seed), 1,
		)
		rows.add(witnessScriptShape, []byte{seed, 0x07}, int64(seed), 1)
		rows.add(plutusDataShape, []byte{seed, 0x08}, int64(seed))
		rows.add(redeemerShape, []byte{seed, 0x01}, int64(seed), 1, 2, int64(i), 0)
		rows.add(
			addressTransactionShape,
			[]byte{seed, 0x09}, false, []byte{seed, 0x0a}, 1,
			int64(seed), 300, int64(i),
		)
		rows.add(metadataLabelShape, int64(7), i+1, 300, []byte{seed, 0x02}, nil)
		rows.add(datumShape, []byte{seed, 0x03}, []byte{seed, 0x04}, 300)
	}
	want := map[string][]string{
		"postgres": {
			"INSERT INTO key_witness (vkey, signature, transaction_id, type) " +
				"VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)",
			"INSERT INTO key_witness (signature, public_key, chain_code, " +
				"attributes, transaction_id, type) " +
				"VALUES ($1, $2, $3, $4, $5, $6), ($7, $8, $9, $10, $11, $12)",
			"INSERT INTO witness_scripts (script_hash, transaction_id, type) " +
				"VALUES ($1, $2, $3), ($4, $5, $6)",
			"INSERT INTO plutus_data (data, transaction_id) " +
				"VALUES ($1, $2), ($3, $4)",
			"INSERT INTO redeemer (data, transaction_id, ex_units_memory, " +
				"ex_units_cpu, \"index\", tag) " +
				"VALUES ($1, $2, $3, $4, $5, $6), ($7, $8, $9, $10, $11, $12)",
			"INSERT INTO credential (hash) VALUES ($1), ($2), ($3), ($4)\n" +
				"ON CONFLICT (hash) DO NOTHING",
			"INSERT INTO address_transaction (payment_key_id, payment_script, " +
				"staking_key_id, credential_tag, transaction_id, slot, tx_index) " +
				"VALUES ($1, $2, $3, $4, $5, $6, $7), " +
				"($8, $9, $10, $11, $12, $13, $14)",
			"INSERT INTO transaction_metadata_label (transaction_id, label, " +
				"slot, cbor_value, json_value) " +
				"VALUES ($1, $2, $3, $4, $5), ($6, $7, $8, $9, $10)\n" +
				metadataLabelShape.suffix,
			"INSERT INTO datum (hash, raw_datum, added_slot) " +
				"VALUES ($1, $2, $3), ($4, $5, $6)\n" +
				"ON CONFLICT (hash) DO UPDATE SET " +
				"raw_datum = excluded.raw_datum, " +
				"added_slot = excluded.added_slot " +
				"WHERE SUBSTR(datum.raw_datum, 1, 4) = $7 " +
				"OR LENGTH(datum.raw_datum) = 0",
		},
		"mysql": {
			"INSERT INTO key_witness (vkey, signature, transaction_id, type) " +
				"VALUES (?, ?, ?, ?), (?, ?, ?, ?)",
			"INSERT INTO key_witness (signature, public_key, chain_code, " +
				"attributes, transaction_id, type) " +
				"VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)",
			"INSERT INTO witness_scripts (script_hash, transaction_id, type) " +
				"VALUES (?, ?, ?), (?, ?, ?)",
			"INSERT INTO plutus_data (data, transaction_id) " +
				"VALUES (?, ?), (?, ?)",
			"INSERT INTO redeemer (data, transaction_id, ex_units_memory, " +
				"ex_units_cpu, `index`, tag) " +
				"VALUES (?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?)",
			"INSERT INTO credential (hash) VALUES (?), (?), (?), (?)\n" +
				"ON DUPLICATE KEY UPDATE hash = hash",
			"INSERT INTO address_transaction (payment_key_id, payment_script, " +
				"staking_key_id, credential_tag, transaction_id, slot, tx_index) " +
				"VALUES (?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?)",
			"INSERT INTO transaction_metadata_label (transaction_id, label, " +
				"slot, cbor_value, json_value) " +
				"VALUES (?, ?, ?, ?, ?), (?, ?, ?, ?, ?)\n" +
				"ON DUPLICATE KEY UPDATE slot = VALUES(slot),\n" +
				"    cbor_value = VALUES(cbor_value),\n" +
				"    json_value = VALUES(json_value)",
			"INSERT INTO datum (hash, raw_datum, added_slot) " +
				"VALUES (?, ?, ?), (?, ?, ?)\n" +
				"ON DUPLICATE KEY UPDATE " +
				"added_slot = IF(SUBSTR(raw_datum, 1, 4) = ? " +
				"OR LENGTH(raw_datum) = 0, " +
				"VALUES(added_slot), added_slot), " +
				"raw_datum = IF(SUBSTR(raw_datum, 1, 4) = ? " +
				"OR LENGTH(raw_datum) = 0, " +
				"VALUES(raw_datum), raw_datum)",
		},
	}
	for dialect, statements := range want {
		recorder := &recordingQueryer{}
		batch := rows
		require.NoError(t, batch.flush(
			context.Background(),
			newDialectQueryer(recorder, dialect),
			nil, 1000,
		))
		// Each flushed statement leads with its shape's fixed
		// "-- name:" comment; the translated text below it is unchanged.
		wantNames := []string{
			vkeyWitnessShape.name, bootstrapWitnessShape.name,
			witnessScriptShape.name, plutusDataShape.name,
			redeemerShape.name, "InsertCredentialBatch",
			addressTransactionShape.name,
			metadataLabelShape.name, datumShape.name,
		}
		require.Len(t, recorder.statements, len(wantNames), dialect)
		bodies := make([]string, len(recorder.statements))
		for i, statement := range recorder.statements {
			header, body, ok := strings.Cut(statement, "\n")
			require.True(t, ok, dialect)
			require.Equal(
				t, "-- name: "+wantNames[i]+" :exec", header, dialect,
			)
			bodies[i] = body
		}
		require.Equal(t, statements, bodies, dialect)
	}
}

// TestMetadataLabelRowsKeepLastValueOfRepeatedLabel checks that a label
// repeated in one transaction queues a single row carrying its last value;
// PostgreSQL rejects a multi-row upsert that names one key twice.
func TestMetadataLabelRowsKeepLastValueOfRepeatedLabel(t *testing.T) {
	t.Parallel()
	store := &Store{storageMode: types.StorageModeAPI}
	var rows rowBatch
	store.applyTransactionMetadataLabels(&rows, 7, 300, []labelcodec.Entry{
		{Label: 1, CborValue: []byte{0x01}},
		{Label: 2, CborValue: []byte{0x02}},
		{Label: 1, CborValue: []byte{0x03}},
	})
	require.Len(t, rows.entries, 1)
	got := rows.entries[0].rows
	require.Len(t, got, 2)
	require.Equal(t, []byte{0x02}, got[0][3])
	require.Equal(t, []byte{0x03}, got[1][3])
}

func TestBatchedRowsRestoreQueueOnCallerRollback(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	retained, point := witnessTx(t, 7, 2)
	require.NoError(t, store.SetTransactionBatchedHistorical(retained, point, 0, nil, true, true, acc, nil, 0))
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	discarded, point := witnessTx(t, 9, 3)
	require.NoError(t, store.SetTransactionBatchedHistorical(discarded, point, 0, nil, true, true, acc, txn, 0))
	require.NoError(t, txn.Rollback())
	require.NoError(t, store.FlushBatch(acc, nil))
	require.Equal(t, 2, keyWitnessCount(t, store, nil))
}

func TestBatchedRowsRestoreQueueOnSavepointRollback(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	retained, point := witnessTx(t, 7, 2)
	require.NoError(t, store.SetTransactionBatchedHistorical(retained, point, 0, nil, true, true, acc, txn, 0))
	require.NoError(t, txn.(*sqlTxn).SavePoint("retained"))
	discarded, point := witnessTx(t, 9, 3)
	require.NoError(t, store.SetTransactionBatchedHistorical(discarded, point, 0, nil, true, true, acc, txn, 0))
	require.NoError(t, txn.(*sqlTxn).RollbackTo("retained"))
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Equal(t, 2, keyWitnessCount(t, store, txn))
}

func TestBatchedRowsResetOnRollbackBeforeFirstSavepointBinding(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	require.NoError(t, txn.(*sqlTxn).SavePoint("empty"))
	discarded, point := witnessTx(t, 9, 3)
	require.NoError(t, store.SetTransactionBatchedHistorical(discarded, point, 0, nil, true, true, acc, txn, 0))
	require.NoError(t, txn.(*sqlTxn).RollbackTo("empty"))
	require.NoError(t, store.FlushBatch(acc, txn))
	require.Zero(t, keyWitnessCount(t, store, txn))
}

func TestLeiosClosureFreshRowsSkipCleanupButReplayReplacesWitnesses(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newAPIModeSQLiteStore(t, reg)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	tx, point := witnessTx(t, 17, 2)
	deletesBefore := counterValue(t, reg, "delete")
	require.NoError(t, store.SetTransactionLeiosClosure(tx, point, 0, nil, true, txn, 0))
	require.Equal(t, 2, keyWitnessCount(t, store, txn))
	require.Equal(t, deletesBefore, counterValue(t, reg, "delete"), "a fresh ID cannot own old child rows")

	// Same body ID with a replacement witness set must still clear old rows.
	replay, replayPoint := witnessTx(t, 17, 1)
	replayPoint.Slot++
	require.NoError(t, store.SetTransactionLeiosClosure(replay, replayPoint, 1, nil, true, txn, 0))
	require.Equal(t, 1, keyWitnessCount(t, store, txn))
	require.Greater(t, counterValue(t, reg, "delete"), deletesBefore)
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	var slot uint64
	var blockIndex uint32
	require.NoError(t, db.QueryRowContext(ctx, `SELECT a.slot, a.block_index FROM "transaction" t JOIN applied_transaction a ON a.tx_id = t.id WHERE t.hash = ?`, tx.Hash().Bytes()).Scan(&slot, &blockIndex))
	require.Equal(t, replayPoint.Slot, slot)
	require.Equal(t, uint32(1), blockIndex)
}
