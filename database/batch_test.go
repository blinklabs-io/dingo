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
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// producedSentinel returns a deterministic per-output sentinel that
// (importantly) is NOT a valid CborOffset encoding, so a successful
// blob.SetUtxo call from the production code path will overwrite it
// with bytes that pass IsUtxoOffsetStorage.
func producedSentinel(idx uint32) []byte {
	return []byte(fmt.Sprintf("SENTINEL-PRODUCED-UTXO-%d", idx))
}

// stagedProducer stores the candidate producer block, then replaces every
// produced-UTxO blob entry with a sentinel. The returned map gives the
// caller a sentinel-per-ref lookup for post-condition assertions.
func stagedProducer(
	t *testing.T,
	db *Database,
	candidate batchedCrossBlockSpendCandidate,
) map[UtxoRef][]byte {
	t.Helper()
	storeBlockOffsetsOnly(t, db, candidate.producerBlock)

	var txHashArray [32]byte
	copy(txHashArray[:], candidate.producerTx.Hash().Bytes())

	sentinels := make(map[UtxoRef][]byte)
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		blob := txn.DB().Blob()
		for _, utxo := range candidate.producerTx.Produced() {
			ref := UtxoRef{
				TxId:      txHashArray,
				OutputIdx: utxo.Id.Index(),
			}
			s := producedSentinel(ref.OutputIdx)
			sentinels[ref] = s
			if err := blob.SetUtxo(
				txn.Blob(),
				ref.TxId[:],
				ref.OutputIdx,
				s,
			); err != nil {
				return err
			}
		}
		return nil
	}))
	txn.Release()
	return sentinels
}

var (
	batchCandidateMu    sync.Mutex
	batchCandidateReady bool
	batchCandidate      batchedCrossBlockSpendCandidate
)

// sharedBatchCandidate scans the immutable fixture once; the candidate is only
// read by the tests. The result is cached only after the scan returns: the scan
// asserts with require, and a failed scan must not leave later tests an empty
// candidate that cascades into unrelated failures.
func sharedBatchCandidate(t *testing.T) batchedCrossBlockSpendCandidate {
	t.Helper()
	batchCandidateMu.Lock()
	defer batchCandidateMu.Unlock()
	if !batchCandidateReady {
		batchCandidate = findBatchedCrossBlockSpendCandidate(t)
		batchCandidateReady = true
	}
	return batchCandidate
}

func openTestDB(t *testing.T) *Database {
	t.Helper()
	db, err := newTestDatabase(t, &Config{
		DataDir: t.TempDir(),
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	require.NoError(t, err)
	t.Cleanup(func() {
		db.Close() //nolint:errcheck
	})
	return db
}

// TestSetTransactionBatchedWithOpts_DefaultBehaviorOverwrites confirms the
// default (zero-value) options still write produced-UTxO offset blobs.
func TestSetTransactionBatchedWithOpts_DefaultBehaviorOverwrites(t *testing.T) {
	t.Parallel()

	db := openIndexerTestDB(t)

	candidate := sharedBatchCandidate(t)
	sentinels := stagedProducer(t, db, candidate)
	require.NotEmpty(t, sentinels)

	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	defer txn.Rollback() //nolint:errcheck

	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.producerBlock),
		acc,
		txn,
		BatchedTxIngestOpts{}, // default: no skip
	))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	readTxn := db.Transaction(context.Background(), false)
	defer readTxn.Release()
	for ref, sentinel := range sentinels {
		got, err := readTxn.DB().Blob().GetUtxo(
			readTxn.Blob(), ref.TxId[:], ref.OutputIdx,
		)
		require.NoError(t, err)
		require.NotEqualf(
			t, sentinel, got,
			"default opts must overwrite produced UTxO %x#%d",
			ref.TxId[:8], ref.OutputIdx,
		)
		require.True(
			t, IsUtxoOffsetStorage(got),
			"overwritten value must be a valid UTxO offset reference",
		)
	}
}

// TestSetTransactionBatchedWithOpts_RequiresOffsetsEvenWhenSkipping pins the
// invariant that even though the per-output blob write is elided
// (OffsetsPersisted), the
// indexer-supplied offset must still be present. This catches a regression
// in offset computation that would otherwise be hidden by the skip path.
func TestSetTransactionBatchedWithOpts_RequiresOffsetsEvenWhenSkipping(
	t *testing.T,
) {
	t.Parallel()

	db := openIndexerTestDB(t)

	candidate := sharedBatchCandidate(t)
	storeBlockOffsetsOnly(t, db, candidate.producerBlock)

	// Build an offsets struct missing the first produced UTxO. Skipping
	// the write must NOT also skip this validity check.
	complete := mustBlockOffsets(t, candidate.producerBlock)
	produced := candidate.producerTx.Produced()
	require.NotEmpty(t, produced)
	var txHashArray [32]byte
	copy(txHashArray[:], candidate.producerTx.Hash().Bytes())
	missingRef := UtxoRef{
		TxId:      txHashArray,
		OutputIdx: produced[0].Id.Index(),
	}
	require.Contains(t, complete.UtxoOffsets, missingRef)
	delete(complete.UtxoOffsets, missingRef)

	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	defer txn.Rollback() //nolint:errcheck

	err := db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.producerTx,
		candidate.producerPoint,
		candidate.producerIdx,
		0,
		nil,
		nil,
		complete,
		acc,
		txn,
		BatchedTxIngestOpts{OffsetsPersisted: true},
	)
	require.Error(
		t,
		err,
		"missing offset must still error even with skip enabled",
	)
	require.Contains(t, err.Error(), "missing UTxO offset")
}

func TestBatchedIngestionRejectsPrototypeClosureContext(t *testing.T) {
	t.Parallel()
	slot := uint64(99)
	var db Database
	err := db.SetTransactionBatchedWithOpts(t.Context(), nil, ocommon.Point{}, 0, 0,
		nil, nil, nil, nil, nil, BatchedTxIngestOpts{LedgerContextSlot: &slot})
	require.ErrorContains(t, err, "prototype closure context requires unbatched ingestion")
}

type legacyClosureMetadata struct{ metadata.MetadataStore }

func TestLeiosClosureBatchAccumulatorFallsBackForOlderProviders(t *testing.T) {
	t.Parallel()
	db := openTestDB(t)
	db.metadata = legacyClosureMetadata{MetadataStore: db.metadata}
	require.Nil(t, db.NewLeiosClosureBatchAccumulator())
}

// consumedInputRowsAfterIngest ingests the consumer transaction into a store
// whose metadata never saw its producer and reports which of the consumer's consumed
// inputs have a metadata row afterwards.
func consumedInputRowsAfterIngest(
	t *testing.T,
	opts BatchedTxIngestOpts,
) []bool {
	t.Helper()
	db := openIndexerTestDB(t)
	candidate := sharedBatchCandidate(t)
	// The producer is in the blob store only, so recovery can rebuild it.
	storeBlockOffsetsOnly(t, db, candidate.producerBlock)
	storeBlockOffsetsOnly(t, db, candidate.consumerBlock)
	acc := db.NewBatchAccumulator()
	txn := db.Transaction(context.Background(), true)
	defer txn.Release()
	require.NoError(t, db.SetTransactionBatchedWithOpts(
		context.Background(),
		candidate.consumerTx,
		candidate.consumerPoint,
		candidate.consumerIdx,
		0,
		nil,
		nil,
		mustBlockOffsets(t, candidate.consumerBlock),
		acc,
		txn,
		opts,
	))
	require.NoError(t, db.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	consumed := candidate.consumerTx.Consumed()
	require.NotEmpty(t, consumed)
	found := make([]bool, len(consumed))
	for i, input := range consumed {
		utxo, err := db.Metadata().GetUtxoIncludingSpent(
			input.Id().Bytes(), input.Index(), nil,
		)
		require.NoError(t, err)
		found[i] = utxo != nil
	}
	return found
}

// Consumed-input recovery rebuilds a consumed input's row from the blob store
// when the metadata store lacks it. Skipping it, as trusted replay and the
// Leios closure path do, leaves the row absent.
func TestSetTransactionBatchedWithOpts_InputRecoverySkips(t *testing.T) {
	t.Parallel()
	require.NotContains(
		t,
		consumedInputRowsAfterIngest(t, BatchedTxIngestOpts{}),
		false,
		"default must recover every missing consumed input",
	)
	for name, opts := range map[string]BatchedTxIngestOpts{
		"SkipConsumedInputRecovery": {SkipConsumedInputRecovery: true},
		"TrustedImmutableReplay":    {TrustedImmutableReplay: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.NotContains(
				t,
				consumedInputRowsAfterIngest(t, opts),
				true,
				"skipping must not recover a consumed input",
			)
		})
	}
}
