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

package database

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// TestIndexerDBRowsCarryTheirCborOffsets checks the IndexerDB's schema and
// the rows a replay writes, one transaction at a time and batched: the entry
// of an output and of a transaction is a column of its row, equal to the
// offset the block indexer computed, and no table of entries exists.
func TestIndexerDBRowsCarryTheirCborOffsets(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"unbatched", "batched"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			fixture, _, candidate := ledgerBlocksOfConsumer(t)
			offsets := mustBlockOffsets(t, candidate.consumerBlock)
			ctx := context.Background()
			if mode == "unbatched" {
				require.NoError(t, fixture.indexer.SetTransaction(
					ctx, candidate.consumerTx, candidate.consumerPoint,
					0, 0, nil, nil, offsets, nil, 0,
				))
			} else {
				acc := fixture.indexer.NewBatchAccumulator()
				txn := fixture.indexer.Transaction(ctx, true)
				defer txn.Release()
				require.NoError(t, fixture.indexer.SetTransactionBatchedWithOpts(
					ctx, candidate.consumerTx, candidate.consumerPoint,
					0, 0, nil, nil, offsets, acc, txn,
					BatchedTxIngestOpts{},
				))
				require.NoError(t, fixture.indexer.FlushBatch(acc, txn))
				require.NoError(t, txn.Commit())
			}
			requireRowCborOffsets(t, fixture, candidate, offsets)
		})
	}
}

func requireRowCborOffsets(
	t *testing.T,
	fixture indexerTestDB,
	candidate gapRollbackCandidate,
	offsets *BlockIngestionResult,
) {
	t.Helper()
	raw, err := sql.Open(
		"sqlite",
		"file:"+filepath.Join(fixture.dir, "metadata.sqlite")+
			"?mode=ro&_pragma=busy_timeout(30000)",
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	ctx := context.Background()

	for _, table := range []string{"utxo", "applied_transaction"} {
		var columns int
		require.NoError(t, raw.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = 'cbor_offset'`,
			table,
		).Scan(&columns))
		require.Equal(t, 1, columns, "%s has a cbor_offset column", table)
	}
	var tables int
	require.NoError(t, raw.QueryRowContext(ctx, `
SELECT COUNT(*) FROM sqlite_master
WHERE type = 'table' AND name IN ('utxo_offset', 'transaction_offset')`,
	).Scan(&tables))
	require.Zero(t, tables, "the entries have no table of their own")

	tx := candidate.consumerTx
	txHash := tx.Hash().Bytes()
	var txHashArray [32]byte
	copy(txHashArray[:], txHash)
	txOffset, ok := offsets.TxOffsets[txHashArray]
	require.True(t, ok)
	var stored []byte
	require.NoError(t, raw.QueryRowContext(ctx, `
SELECT a.cbor_offset FROM applied_transaction AS a
JOIN "transaction" AS t ON t.id = a.tx_id WHERE t.hash = ?`, txHash,
	).Scan(&stored))
	require.Equal(t, EncodeTxOffset(&txOffset), stored)

	require.NotEmpty(t, tx.Produced())
	for _, produced := range tx.Produced() {
		idx := produced.Id.Index()
		utxoOffset, ok := offsets.UtxoOffsets[UtxoRef{TxId: txHashArray, OutputIdx: idx}]
		require.True(t, ok)
		require.NoError(t, raw.QueryRowContext(ctx, `
SELECT u.cbor_offset FROM utxo AS u
JOIN "transaction" AS t ON t.id = u.tx_id
WHERE t.hash = ? AND u.output_idx = ?`, txHash, idx,
		).Scan(&stored))
		require.Equal(t, EncodeUtxoOffset(&utxoOffset), stored, "output %d", idx)
	}
}

// TestIndexerDBBlobStoreReadsTheRowColumns checks that the blob store of an
// IndexerDB returns the bytes of the row's entry as it returned the entry of
// the table it replaced: the encoded offset after a replay, a rewrite as raw
// CBOR, and nothing once the entry is deleted.
func TestIndexerDBBlobStoreReadsTheRowColumns(t *testing.T) {
	t.Parallel()
	fixture, _, candidate := indexedConsumer(t)
	offsets := mustBlockOffsets(t, candidate.consumerBlock)
	tx := candidate.consumerTx
	txHash := tx.Hash().Bytes()
	var txHashArray [32]byte
	copy(txHashArray[:], txHash)
	txOffset := offsets.TxOffsets[txHashArray]
	utxoOffset := offsets.UtxoOffsets[UtxoRef{TxId: txHashArray, OutputIdx: 0}]

	txn := fixture.indexer.Transaction(context.Background(), true)
	defer txn.Release()
	store := txn.BlobStore()
	gotUtxo, err := store.GetUtxo(txn.Blob(), txHash, 0)
	require.NoError(t, err)
	require.Equal(t, EncodeUtxoOffset(&utxoOffset), gotUtxo)
	gotTx, err := store.GetTx(txn.Blob(), txHash)
	require.NoError(t, err)
	require.Equal(t, EncodeTxOffset(&txOffset), gotTx)

	raw := tx.Produced()[0].Output.Cbor()
	require.NoError(t, store.SetUtxo(txn.Blob(), txHash, 0, raw))
	gotUtxo, err = store.GetUtxo(txn.Blob(), txHash, 0)
	require.NoError(t, err)
	require.Equal(t, raw, gotUtxo)

	require.NoError(t, store.DeleteUtxo(txn.Blob(), txHash, 0))
	_, err = store.GetUtxo(txn.Blob(), txHash, 0)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
	require.NoError(t, store.DeleteTx(txn.Blob(), txHash))
	_, err = store.GetTx(txn.Blob(), txHash)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)

	_, err = store.GetUtxo(txn.Blob(), bytes.Repeat([]byte{0x77}, 32), 0)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound, "an absent row has no entry")
}
