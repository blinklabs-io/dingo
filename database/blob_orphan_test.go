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
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func blobOrphanCounter(t *testing.T) func() float64 {
	t.Helper()
	const name = "dingo_database_blob_orphans_total"
	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterBlobOrphanMetrics(reg))
	return func() float64 {
		counters := gatherCounters(t, reg)
		require.Contains(t, counters, name)
		return counters[name]
	}
}

func newBlobOrphanTestDB(store *mockBlobStore) *Database {
	return &Database{
		blobRef: newBlobStoreRef(store),
		logger: slog.New(
			slog.NewJSONHandler(
				io.Discard,
				&slog.HandlerOptions{Level: slog.LevelDebug},
			),
		),
	}
}

// TestDeleteUtxoBlobsReportsUnreachableObjects covers a blob delete that fails
// before the authoritative metadata row is removed.
//
// The metadata row is the source of truth, so once it is gone the blob can
// never be reached or named again: nothing knows it exists and no sweep
// reclaims it. Returning nil there reports a clean deletion to the caller and
// leaves the object to accumulate silently, so the failure has to reach the
// caller and be counted.
// Not t.Parallel: this and the other tests below assert on a delta of the
// process-wide blobOrphans counter before and after each operation, so a
// concurrent test's recordBlobOrphans lands inside the window. Running just
// these with -count=3 and t.Parallel reproduces it every time.
func TestDeleteUtxoBlobsReportsUnreachableObjects(t *testing.T) {
	store := &mockBlobStore{
		deleteUtxoErrs: map[string]error{
			"01:0": errors.New("blob store unavailable"),
		},
	}
	db := newBlobOrphanTestDB(store)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	err := deleteUtxoBlobs(db, []models.Utxo{
		{TxId: []byte{0x01}, OutputIdx: 0},
		{TxId: []byte{0x02}, OutputIdx: 0},
	}, nil)

	require.Error(t, err, "a failed blob delete must reach the caller")
	assert.ErrorIs(t, err, ErrBlobDeleteIncomplete)
	assert.Equal(t, float64(1), countOrphans()-before,
		"the unreachable object must be counted for operators")
}

// TestDeleteUtxoBlobsCountsNoOrphansOnSuccess is the negative case: a clean
// run must not report an error or inflate the orphan counter, or the metric
// is useless as an alerting signal.
func TestDeleteUtxoBlobsCountsNoOrphansOnSuccess(t *testing.T) {
	store := &mockBlobStore{}
	db := newBlobOrphanTestDB(store)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	err := deleteUtxoBlobs(db, []models.Utxo{
		{TxId: []byte{0x03}, OutputIdx: 0},
	}, nil)

	require.NoError(t, err)
	assert.Zero(t, countOrphans()-before)
}

// TestDeleteTxBlobsReportsUnreachableObjects is the transaction-blob half of
// the same contract.
func TestDeleteTxBlobsReportsUnreachableObjects(t *testing.T) {
	store := &mockBlobStore{
		deleteTxErrs: map[string]error{
			string([]byte{0xAA}): errors.New("blob store unavailable"),
		},
	}
	db := newBlobOrphanTestDB(store)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	err := deleteTxBlobs(db, [][]byte{{0xAA}, {0xBB}}, nil)

	require.Error(t, err, "a failed blob delete must reach the caller")
	assert.ErrorIs(t, err, ErrBlobDeleteIncomplete)
	assert.Equal(t, float64(1), countOrphans()-before)
}

// TestDeleteTxBlobsCountsNoOrphansOnSuccess is the negative case for tx blobs.
func TestDeleteTxBlobsCountsNoOrphansOnSuccess(t *testing.T) {
	store := &mockBlobStore{}
	db := newBlobOrphanTestDB(store)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	require.NoError(t, deleteTxBlobs(db, [][]byte{{0xCC}}, nil))
	assert.Zero(t, countOrphans()-before)
}

// TestDeleteUtxoBlobsWithoutBlobStoreIsReported covers a nil blob store. This
// already returned an error; the point is that the callers no longer discard
// it, so the condition is visible rather than a silent no-op.
func TestDeleteUtxoBlobsWithoutBlobStoreIsReported(t *testing.T) {
	t.Parallel()

	db := newBlobOrphanTestDB(nil)
	db.SetBlobStore(nil)

	err := deleteUtxoBlobs(db, []models.Utxo{
		{TxId: []byte{0x04}, OutputIdx: 0},
	}, nil)
	require.Error(t, err)
}

// TestBlobOrphansAreNotCountedUntilMetadataCommits covers the ordering between
// the blob delete and the metadata removal that makes the object unreachable.
//
// The blob delete runs first, so counting there would count an object that is
// still perfectly reachable if the enclosing transaction never commits — and
// count it again when the caller retries. Only a durable metadata removal
// strands anything.
func TestBlobOrphansAreNotCountedUntilMetadataCommits(t *testing.T) {
	db := openTestDB(t)
	db.SetBlobStore(&mockBlobStore{
		deleteUtxoErrs: map[string]error{
			"05:0": errors.New("blob store unavailable"),
		},
	})
	txn := db.Transaction(context.Background(), true)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	err := deleteUtxoBlobs(db, []models.Utxo{
		{TxId: []byte{0x05}, OutputIdx: 0},
	}, txn)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrBlobDeleteIncomplete)
	assert.Zero(t, countOrphans()-before,
		"nothing is stranded until the metadata naming it is gone")

	require.NoError(t, txn.Commit())
	assert.Equal(t, float64(1), countOrphans()-before,
		"the commit is what strands the object")
}

// TestBlobOrphansAreNotCountedOnRollback is the negative case: a rolled-back
// transaction leaves the metadata row in place, so the blob is still named and
// reachable and must not be counted.
func TestBlobOrphansAreNotCountedOnRollback(t *testing.T) {
	db := openTestDB(t)
	db.SetBlobStore(&mockBlobStore{
		deleteTxErrs: map[string]error{
			string([]byte{0xDD}): errors.New("blob store unavailable"),
		},
	})
	txn := db.Transaction(context.Background(), true)
	countOrphans := blobOrphanCounter(t)
	before := countOrphans()

	err := deleteTxBlobs(db, [][]byte{{0xDD}}, txn)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrBlobDeleteIncomplete)

	require.NoError(t, txn.Rollback())
	assert.Zero(t, countOrphans()-before,
		"a rollback leaves the row, so nothing was orphaned")
}
