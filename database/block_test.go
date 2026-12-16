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
	"errors"
	"flag"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// isolateBlockByHashMetrics runs exact-total assertions in their own process.
// Any parallel database test can increment these process-wide metrics, even
// without reading or resetting them. A mutex around the metric tests alone
// therefore cannot isolate them. Each child runs just the selected test using
// the same test binary, including its race instrumentation when enabled.
func isolateBlockByHashMetrics(t *testing.T) bool {
	t.Helper()
	const marker = "DINGO_BLOCK_BY_HASH_METRIC_TEST"
	if os.Getenv(marker) == t.Name() {
		return false
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	// Keep any subtest selection the parent was run with, so a filtered run
	// does not execute every isolated case.
	pattern := "^" + t.Name() + "$"
	if f := flag.Lookup("test.run"); f != nil {
		if _, subtests, ok := strings.Cut(f.Value.String(), "/"); ok {
			pattern += "/" + subtests
		}
	}
	cmd := exec.CommandContext(
		ctx,
		os.Args[0],
		"-test.run="+pattern,
		"-test.v",
	)
	cmd.Env = append(os.Environ(), marker+"="+t.Name())
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("isolated metric test failed: %v\n%s", err, output)
	}
	return true
}

// TestBlockByHashMetrics runs the process-wide hash-index metric tests in one
// isolated child process; spawning a child per test re-executes the whole
// package binary each time.
func TestBlockByHashMetrics(t *testing.T) {
	t.Parallel()
	if isolateBlockByHashMetrics(t) {
		return
	}
	t.Run("UnknownHashRecordsMissAndNotFound", checkUnknownHashRecordsMissAndNotFound)
	t.Run("KnownHashStillResolves", checkKnownHashStillResolves)
	t.Run("EmptyIndexEntryIsCorruption", checkEmptyIndexEntryIsCorruption)
	t.Run("PerRegistry", checkRegisterMetricsPerRegistry)
}

// resetBlockByHashStats zeros the hit/miss counters between tests.
func resetBlockByHashStats() {
	blockByHashIndexHits.Store(0)
	blockByHashIndexMisses.Store(0)
}

func gatherCounters(t *testing.T, reg *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	values := make(map[string]float64, len(families))
	for _, family := range families {
		metric := family.GetMetric()
		require.Len(t, metric, 1)
		require.NotNil(t, metric[0].GetCounter())
		values[family.GetName()] = metric[0].GetCounter().GetValue()
	}
	return values
}

func blockByHashMetricCounts(t *testing.T) (hits, misses float64) {
	t.Helper()
	const hitName = "dingo_database_block_hash_index_hits_total"
	const missName = "dingo_database_block_hash_index_misses_total"
	reg := prometheus.NewRegistry()
	require.NoError(t, RegisterBlockByHashMetrics(reg))
	counters := gatherCounters(t, reg)
	require.Contains(t, counters, hitName)
	require.Contains(t, counters, missName)
	return counters[hitName], counters[missName]
}

// checkUnknownHashRecordsMissAndNotFound verifies that an
// unknown hash increments the miss counter (so operators can track the
// index miss rate) and returns ErrBlockNotFound directly on
// the index miss, without any fallback scan.
func checkUnknownHashRecordsMissAndNotFound(t *testing.T) {
	db := newTestDB(t)
	resetBlockByHashStats()

	const seeded = 16
	for i := range seeded {
		insertTestBlock(t, db, uint64(i+1), randomHash(t), []byte("cbor"))
	}

	unknown := randomHash(t)
	_, err := BlockByHash(context.Background(), db, unknown)
	require.ErrorIs(
		t,
		err,
		models.ErrBlockNotFound,
		"unknown hash must surface as ErrBlockNotFound so fork-resolution can rotate peers",
	)

	hits, misses := blockByHashMetricCounts(t)
	assert.Equal(
		t,
		float64(0),
		hits,
		"no hash-index hit expected for unknown hash",
	)
	assert.Equal(
		t,
		float64(1),
		misses,
		"miss counter must record the false-fallback so operators can track the back-fill rate (#2105)",
	)
}

// checkKnownHashStillResolves guards the fast path: every
// block written via BlockCreate gets a hash-index entry, and a
// lookup must hit it in O(1) and return the block.
func checkKnownHashStillResolves(t *testing.T) {
	db := newTestDB(t)
	resetBlockByHashStats()

	hash := randomHash(t)
	insertTestBlock(t, db, 42, hash, []byte("payload"))

	got, err := BlockByHash(context.Background(), db, hash)
	require.NoError(t, err)
	assert.Equal(t, uint64(42), got.Slot)
	assert.Equal(t, hash, got.Hash)

	hits, misses := blockByHashMetricCounts(t)
	assert.Equal(t, float64(1), hits, "indexed lookup must take the fast path")
	assert.Zero(t, misses)
}

// checkEmptyIndexEntryIsCorruption asserts that a hash-
// index entry whose value is an empty byte slice surfaces a descriptive
// non-ErrBlockNotFound error rather than a soft miss. An empty value
// means the index was written but the pointer is invalid: a local DB
// problem the operator needs to see, not a fork-resolution miss.
func checkEmptyIndexEntryIsCorruption(t *testing.T) {
	db := newTestDB(t)
	resetBlockByHashStats()

	hash := randomHash(t)
	hashIndexKey := types.BlockHashIndexKey(hash)
	txn := db.BlobTxn(true)
	require.NoError(t, db.Blob().Set(txn.Blob(), hashIndexKey, []byte{}))
	require.NoError(t, txn.Commit())

	_, err := BlockByHash(context.Background(), db, hash)
	require.Error(t, err)
	assert.NotErrorIs(t, err, models.ErrBlockNotFound,
		"empty index entry must not be reported as a soft miss")
	assert.True(t,
		strings.Contains(err.Error(), "empty block hash index entry"),
		"error should identify corruption: got %v", err)

	hits, misses := blockByHashMetricCounts(t)
	assert.Zero(t, hits)
	assert.Zero(t, misses,
		"corruption must not be folded into the miss counter")
}

// checkRegisterMetricsPerRegistry verifies that every registry
// passed to RegisterBlockByHashMetrics exposes the hash-index counters, not
// just the first one in the process, and that reusing a registry is a no-op.
func checkRegisterMetricsPerRegistry(t *testing.T) {
	resetBlockByHashStats()
	blockByHashIndexMisses.Add(3)

	for i := range 2 {
		reg := prometheus.NewRegistry()
		require.NoError(t, RegisterBlockByHashMetrics(reg))
		// reuse must not error or duplicate
		require.NoError(t, RegisterBlockByHashMetrics(reg))

		found := gatherCounters(t, reg)
		assert.Contains(t, found,
			"dingo_database_block_hash_index_hits_total",
			"registry %d must expose the hit counter", i)
		assert.Equal(t, float64(3),
			found["dingo_database_block_hash_index_misses_total"],
			"registry %d must read the shared miss total", i)
	}
	resetBlockByHashStats()
}

// BenchmarkBlockByHashTxn_UnknownHash measures the cost of the fork-
// resolution miss path on a small DB.
//
// Run with: go test -bench=BenchmarkBlockByHashTxn -benchmem ./database/
func BenchmarkBlockByHashTxn_UnknownHash(b *testing.B) {
	db := newBenchDB(b)
	const seeded = 1024
	for i := range seeded {
		hash := make([]byte, 32)
		hash[0] = byte(i)
		hash[1] = byte(i >> 8)
		block := models.Block{
			Slot: uint64(i + 1),
			Hash: hash,
			Cbor: []byte("cbor"),
			Type: 1,
		}
		require.NoError(b, db.BlockCreate(block, nil))
	}

	unknown := make([]byte, 32)
	for i := range unknown {
		unknown[i] = 0xFF
	}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = BlockByHash(context.Background(), db, unknown)
	}
}

func newBenchDB(b *testing.B) *Database {
	b.Helper()
	cfg := &Config{DataDir: ""}
	db, err := newTestDatabase(b, cfg)
	require.NoError(b, err)
	b.Cleanup(func() { _ = db.Close() })
	return db
}

// TestCountBlocksAndOldestSlot_ExcludesTombstonedBlocks verifies that a
// history-expiry-pruned block (its bp key kept alive with a tombstone
// marker so bi/bh lookups still resolve — see TombstoneBlock) is excluded
// from both the count and the oldest-slot search: its content isn't
// actually retained, so counting it would overstate how much history is
// available and understate how far back retained history actually goes.
func TestCountBlocksAndOldestSlot_ExcludesTombstonedBlocks(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	oldestHash := randomHash(t)
	insertTestBlock(t, db, 100, oldestHash, []byte{0x80})
	insertTestBlock(t, db, 200, randomHash(t), []byte{0x80})

	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		return tombstoneBlock(db, txn, 100, oldestHash)
	}))

	count, oldestSlot, err := db.CountBlocksAndOldestSlot(nil)
	require.NoError(t, err)
	require.Equal(
		t,
		uint64(1),
		count,
		"the tombstoned block must not be counted",
	)
	require.Equal(
		t, uint64(200), oldestSlot,
		"the tombstoned block's slot must not be reported as the oldest",
	)
}

type countingBlockReadStore struct {
	blob.BlobStore
	getBlockCalls int
}

func (s *countingBlockReadStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	s.getBlockCalls++
	return s.BlobStore.GetBlock(txn, slot, hash)
}

type localBlockReadStore struct {
	blob.BlobStore
	archiveFallbackCalls int
}

func (s *localBlockReadStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	s.archiveFallbackCalls++
	return s.BlobStore.GetBlock(txn, slot, hash)
}

func (s *localBlockReadStore) GetBlockLocal(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	return s.BlobStore.GetBlock(txn, slot, hash)
}

func testIndexedBlock(slot, id uint64, hashByte byte) models.Block {
	return models.Block{
		ID:     id,
		Slot:   slot,
		Hash:   bytes.Repeat([]byte{hashByte}, 32),
		Cbor:   []byte{0x80},
		Number: id,
		Type:   1,
	}
}

func TestBlockBySlotReturnsHighestIndexedBlockForSlot(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	const slot = uint64(42)

	lowerIDBlock := testIndexedBlock(slot, 10, 0x10)
	higherIDBlock := testIndexedBlock(slot, 11, 0x11)
	require.NoError(t, db.BlockCreate(lowerIDBlock, nil))
	require.NoError(t, db.BlockCreate(higherIDBlock, nil))

	block, err := BlockBySlot(context.Background(), db, slot)
	require.NoError(t, err)
	require.Equal(t, higherIDBlock.ID, block.ID)
	require.Equal(t, higherIDBlock.Hash, block.Hash)
}

func TestBlockBySlotSkipsStaleSameSlotIndex(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	const slot = uint64(42)

	lowerIDBlock := testIndexedBlock(slot, 10, 0x10)
	higherIDBlock := testIndexedBlock(slot, 11, 0x11)
	require.NoError(t, db.BlockCreate(lowerIDBlock, nil))
	require.NoError(t, db.BlockCreate(higherIDBlock, nil))

	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		return db.Blob().Set(
			txn.Blob(),
			types.BlockBlobIndexKey(higherIDBlock.ID),
			types.BlockBlobKey(lowerIDBlock.Slot, lowerIDBlock.Hash),
		)
	}))

	block, err := BlockBySlot(context.Background(), db, slot)
	require.NoError(t, err)
	require.Equal(t, lowerIDBlock.ID, block.ID)
	require.Equal(t, lowerIDBlock.Hash, block.Hash)
}

func TestBlockPointByIndexDoesNotReadBlockContent(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := testIndexedBlock(42, 7, 0x42)
	require.NoError(t, db.BlockCreate(block, nil))

	store := &countingBlockReadStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)

	point, err := db.BlockPointByIndex(block.ID, nil)
	require.NoError(t, err)
	require.Equal(t, block.Slot, point.Slot)
	require.Equal(t, block.Hash, point.Hash)
	require.Zero(
		t,
		store.getBlockCalls,
		"point-only lookup must not load block CBOR or trigger archive fallback",
	)
}

func TestBlockIDByPointLocalBypassesArchiveFallback(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := testIndexedBlock(42, 7, 0x42)
	require.NoError(t, db.BlockCreate(block, nil))

	store := &localBlockReadStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)

	blockID, err := BlockIDByPointLocal(
		db,
		ocommon.NewPoint(block.Slot, block.Hash),
	)
	require.NoError(t, err)
	require.Equal(t, block.ID, blockID)
	require.Zero(t, store.archiveFallbackCalls)

	_, err = BlockIDByPointLocal(
		db,
		ocommon.NewPoint(block.Slot, bytes.Repeat([]byte{0xff}, 32)),
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	require.Zero(t, store.archiveFallbackCalls)

	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		return db.Blob().TombstoneBlock(
			txn.Blob(), block.Slot, block.Hash,
		)
	}))
	blockID, err = BlockIDByPointLocal(
		db,
		ocommon.NewPoint(block.Slot, block.Hash),
	)
	require.NoError(t, err)
	require.Equal(t, block.ID, blockID)
	require.Zero(t, store.archiveFallbackCalls)

	// Older cloud tombstones did not retain metadata. They cannot recover a
	// local ID and must remain a non-match instead of aliasing block ID zero.
	txn = db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		return db.Blob().Delete(
			txn.Blob(),
			types.BlockBlobMetadataKey(
				types.BlockBlobKey(block.Slot, block.Hash),
			),
		)
	}))
	_, err = BlockIDByPointLocal(
		db,
		ocommon.NewPoint(block.Slot, block.Hash),
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	require.Zero(t, store.archiveFallbackCalls)
}

func TestBlockAtOrAfterIndexSkipsSparseIndexes(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := []models.Block{
		testIndexedBlock(10, 1, 0x01),
		testIndexedBlock(20, 1_000_000, 0x02),
	}
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(block, nil))
	}

	block, err := db.BlockAtOrAfterIndex(2, nil)
	require.NoError(t, err)
	require.Equal(t, blocks[1].ID, block.ID)
	require.Equal(t, blocks[1].Hash, block.Hash)

	_, err = db.BlockAtOrAfterIndex(blocks[1].ID+1, nil)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

func TestBlockAtOrAfterIndexSkipsInvalidIndexMappings(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	olderBlock := testIndexedBlock(10, 1, 0x01)
	nextBlock := testIndexedBlock(30, 300, 0x03)
	require.NoError(t, db.BlockCreate(olderBlock, nil))
	require.NoError(t, db.BlockCreate(nextBlock, nil))

	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		// This index resolves, but its target belongs to an older index.
		if err := db.Blob().Set(
			txn.Blob(),
			types.BlockBlobIndexKey(100),
			types.BlockBlobKey(olderBlock.Slot, olderBlock.Hash),
		); err != nil {
			return err
		}
		// This index points at a block that is no longer present.
		return db.Blob().Set(
			txn.Blob(),
			types.BlockBlobIndexKey(200),
			types.BlockBlobKey(20, bytes.Repeat([]byte{0x02}, 32)),
		)
	}))

	block, err := db.BlockAtOrAfterIndex(2, nil)
	require.NoError(t, err)
	require.Equal(t, nextBlock.ID, block.ID)
	require.Equal(t, nextBlock.Hash, block.Hash)
}

func TestBlockAtOrBeforeIndexSkipsSparseAndInvalidMappings(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	first := testIndexedBlock(10, 1, 0x01)
	last := testIndexedBlock(30, 300, 0x03)
	require.NoError(t, db.BlockCreate(first, nil))
	require.NoError(t, db.BlockCreate(last, nil))

	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		if err := db.Blob().Set(txn.Blob(), types.BlockBlobIndexKey(100),
			types.BlockBlobKey(last.Slot, last.Hash)); err != nil {
			return err
		}
		return db.Blob().Set(txn.Blob(), types.BlockBlobIndexKey(200),
			types.BlockBlobKey(20, bytes.Repeat([]byte{0x02}, 32)))
	}))

	block, err := db.BlockAtOrBeforeIndex(context.Background(), 299, nil)
	require.NoError(t, err)
	require.Equal(t, first.ID, block.ID)
	require.Equal(t, first.Hash, block.Hash)

	_, err = db.BlockAtOrBeforeIndex(context.Background(), 0, nil)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestBlockBeforeSlotSkipsSyntheticBlobs verifies BlockBeforeSlot returns the
// highest real ranking block before a slot and skips synthetic blobs. Genesis
// CBOR and Leios endorser blocks are persisted at block-blob keys via
// SetGenesisCbor with ID=0 and no chain index; returning one to the
// epoch-nonce lab computation saves a non-chain hash. Older PrevHash-based lab
// lookup also saved an empty lastEpochBlockNonce here, collapsing the new
// epoch's nonce to the NeutralNonce identity and failing leader-VRF checks.
func TestBlockBeforeSlotSkipsSyntheticBlobs(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	realBlock := models.Block{
		ID:       7,
		Slot:     100,
		Hash:     bytes.Repeat([]byte{0xaa}, 32),
		PrevHash: bytes.Repeat([]byte{0xbb}, 32),
		Cbor:     []byte{0x80},
		Number:   7,
		Type:     6,
	}
	require.NoError(t, db.BlockCreate(realBlock, nil))

	// Synthetic endorser-block blob at a HIGHER slot than the real block but
	// still before the query slot. SetGenesisCbor stores it with ID=0 and a
	// nil PrevHash.
	ebHash := bytes.Repeat([]byte{0xcc}, 32)
	require.NoError(t, db.SetGenesisCbor(110, ebHash, []byte{0x80}, nil))

	got, err := BlockBeforeSlot(context.Background(), db, 120)
	require.NoError(t, err)
	require.Equal(
		t,
		realBlock.Slot,
		got.Slot,
		"BlockBeforeSlot must skip the synthetic blob at slot 110 and return "+
			"the real ranking block at slot 100",
	)
	require.Equal(t, realBlock.Hash, got.Hash)
	require.Equal(
		t,
		realBlock.PrevHash,
		got.PrevHash,
		"the real block's PrevHash must survive for chain continuity",
	)
}

// TestBlockBeforeSlotSyntheticOnlyNotFound verifies that when only synthetic
// blobs precede the slot (no real ranking block), BlockBeforeSlot reports
// ErrBlockNotFound rather than returning a synthetic blob.
func TestBlockBeforeSlotSyntheticOnlyNotFound(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	ebHash := bytes.Repeat([]byte{0xcc}, 32)
	require.NoError(t, db.SetGenesisCbor(110, ebHash, []byte{0x80}, nil))

	_, err := BlockBeforeSlot(context.Background(), db, 120)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestRetainedBlockBeforeSlotReturnsExpiredBlockMetadata verifies that the
// metadata-only lookup resolves a block whose body history expiry removed,
// while the body-reading BlockBeforeSlot keeps reporting the expiry. The
// expired blob at a higher slot than the synthetic one must win, and a
// synthetic blob must still be skipped.
func TestRetainedBlockBeforeSlotReturnsExpiredBlockMetadata(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	older := models.Block{
		ID: 7, Slot: 100, Hash: bytes.Repeat([]byte{0xaa}, 32),
		PrevHash: bytes.Repeat([]byte{0xbb}, 32), Cbor: []byte{0x80},
		Number: 7, Type: 6,
	}
	expired := models.Block{
		ID: 8, Slot: 200, Hash: bytes.Repeat([]byte{0xac}, 32),
		PrevHash: older.Hash, Cbor: []byte{0x80}, Number: 8, Type: 6,
	}
	require.NoError(t, db.BlockCreate(older, nil))
	require.NoError(t, db.BlockCreate(expired, nil))
	require.NoError(t, db.SetGenesisCbor(
		210, bytes.Repeat([]byte{0xcc}, 32), []byte{0x80}, nil,
	))
	_, _, err := db.PruneBlock(ctx, expired.Slot, expired.Hash)
	require.NoError(t, err)

	_, err = BlockBeforeSlot(ctx, db, 300)
	require.ErrorIs(t, err, types.ErrHistoryExpired,
		"callers that read the body must still see the expiry")

	got, err := RetainedBlockBeforeSlot(ctx, db, 300)
	require.NoError(t, err)
	require.Equal(t, expired.Slot, got.Slot)
	require.Equal(t, expired.Hash, got.Hash)
	require.Equal(t, expired.PrevHash, got.PrevHash)
	require.Equal(t, expired.Number, got.Number)
	require.Equal(t, expired.Type, got.Type)
	require.Equal(t, expired.ID, got.ID)
	require.Empty(t, got.Cbor)

	// A block that has not expired is returned whole.
	got, err = RetainedBlockBeforeSlot(ctx, db, 150)
	require.NoError(t, err)
	require.Equal(t, older.Hash, got.Hash)
	require.Equal(t, older.Cbor, got.Cbor)

	byIndex, err := db.RetainedBlockByIndex(expired.ID, nil)
	require.NoError(t, err)
	require.Equal(t, expired.Hash, byIndex.Hash)
	require.Empty(t, byIndex.Cbor)
	_, err = db.BlockByIndex(expired.ID, nil)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
}

// TestRetainedBlockByHashAfterHistoryExpiry verifies a block whose body
// history expiry removed still resolves by hash from its retained metadata
// and is still reported canonical, while BlockByHash keeps reporting the
// expiry.
func TestRetainedBlockByHashAfterHistoryExpiry(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	expired := models.Block{
		ID: 8, Slot: 200, Hash: bytes.Repeat([]byte{0xac}, 32),
		PrevHash: bytes.Repeat([]byte{0xbb}, 32), Cbor: []byte{0x80},
		Number: 8, Type: 6,
	}
	require.NoError(t, db.BlockCreate(expired, nil))
	_, _, err := db.PruneBlock(ctx, expired.Slot, expired.Hash)
	require.NoError(t, err)

	_, err = BlockByHash(ctx, db, expired.Hash)
	require.ErrorIs(t, err, types.ErrHistoryExpired,
		"callers that read the body must still see the expiry")

	got, err := RetainedBlockByHash(ctx, db, expired.Hash)
	require.NoError(t, err)
	require.Equal(t, expired.Slot, got.Slot)
	require.Equal(t, expired.Number, got.Number)
	require.Equal(t, expired.ID, got.ID)
	require.Empty(t, got.Cbor)

	canonical, err := IsCanonicalBlock(ctx, db, expired.Hash)
	require.NoError(t, err)
	require.True(t, canonical)

	_, err = RetainedBlockByHash(ctx, db, bytes.Repeat([]byte{0xad}, 32))
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestRetainedBlockBeforeSlotExpiredWithoutMetadataFails verifies an expired
// entry whose metadata is missing is an error rather than being skipped as a
// synthetic blob: skipping it would name an earlier block as the last one.
func TestRetainedBlockBeforeSlotExpiredWithoutMetadataFails(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	below := models.Block{
		ID: 3, Slot: 50, Hash: bytes.Repeat([]byte{0xa1}, 32),
		PrevHash: bytes.Repeat([]byte{0xa0}, 32), Cbor: []byte{0x80},
		Number: 3, Type: 6,
	}
	lost := models.Block{
		ID: 4, Slot: 110, Hash: bytes.Repeat([]byte{0xcc}, 32),
		PrevHash: below.Hash, Cbor: []byte{0x80}, Number: 4, Type: 6,
	}
	require.NoError(t, db.BlockCreate(below, nil))
	require.NoError(t, db.BlockCreate(lost, nil))
	require.NoError(t, TombstoneBlockForTest(db, lost.Slot, lost.Hash))
	txn := db.BlockBlobTxn()
	require.NoError(t, txn.BlobStore().Delete(
		txn.Blob(),
		types.BlockBlobMetadataKey(types.BlockBlobKey(lost.Slot, lost.Hash)),
	))
	require.NoError(t, txn.Commit())

	_, err := RetainedBlockBeforeSlot(context.Background(), db, 120)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
}

// TestRetainedBlockBeforeSlotSkipsExpiredSyntheticBlob verifies an expired
// synthetic blob, which keeps its ID 0 metadata, is skipped as an unexpired
// one is: the scan returns the block below it, or ErrBlockNotFound when there
// is none.
func TestRetainedBlockBeforeSlotSkipsExpiredSyntheticBlob(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	synthetic := bytes.Repeat([]byte{0xcd}, 32)
	require.NoError(t, db.SetGenesisCbor(0, synthetic, []byte{0x80}, nil))
	_, _, err := db.PruneBlock(ctx, 0, synthetic)
	require.NoError(t, err)

	_, err = RetainedBlockBeforeSlot(ctx, db, 100)
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	expired := models.Block{
		ID: 5, Slot: 200, Hash: bytes.Repeat([]byte{0xce}, 32),
		PrevHash: bytes.Repeat([]byte{0xcf}, 32), Cbor: []byte{0x80},
		Number: 5, Type: 6,
	}
	require.NoError(t, db.BlockCreate(expired, nil))
	_, _, err = db.PruneBlock(ctx, expired.Slot, expired.Hash)
	require.NoError(t, err)
	require.NoError(t, db.SetGenesisCbor(
		250, bytes.Repeat([]byte{0xd0}, 32), []byte{0x80}, nil,
	))
	_, _, err = db.PruneBlock(ctx, 250, bytes.Repeat([]byte{0xd0}, 32))
	require.NoError(t, err)

	got, err := RetainedBlockBeforeSlot(ctx, db, 300)
	require.NoError(t, err)
	require.Equal(t, expired.Hash, got.Hash)
	require.Equal(t, expired.ID, got.ID)
	require.Empty(t, got.Cbor)
}

// TestBlockParentPointFirstBlockOverExpiredSyntheticBlob verifies a block
// whose parent the store never held is the first block when the only entry
// below it is an expired synthetic blob, rather than failing on its expiry.
func TestBlockParentPointFirstBlockOverExpiredSyntheticBlob(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	synthetic := bytes.Repeat([]byte{0xd1}, 32)
	require.NoError(t, db.SetGenesisCbor(0, synthetic, []byte{0x80}, nil))
	_, _, err := db.PruneBlock(ctx, 0, synthetic)
	require.NoError(t, err)
	first := models.Block{
		ID: 1, Slot: 400, Hash: bytes.Repeat([]byte{0xd2}, 32),
		PrevHash: bytes.Repeat([]byte{0xd3}, 32), Cbor: []byte{0x80},
		Number: 1, Type: 6,
	}
	require.NoError(t, db.BlockCreate(first, nil))

	txn := db.Transaction(ctx, false)
	err = txn.Do(func(txn *Txn) error {
		_, ok, err := BlockParentPointTxn(
			txn, ocommon.NewPoint(first.Slot, first.Hash),
		)
		require.False(t, ok)
		return err
	})
	require.NoError(t, err)
}

// TestBlockByNumberResolvesEveryIndexedBlock pins the height-identifier
// lookup the bark archive service needs: block numbers are not indexed in
// the blob store, so the resolution is a binary search over the block-ID
// space and every number in the chain must come back as its own block.
func TestBlockByNumberResolvesEveryIndexedBlock(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := make([]models.Block, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}

	for _, want := range blocks {
		got, err := BlockByNumber(context.Background(), db, want.Number)
		require.NoError(t, err)
		require.Equal(t, want.ID, got.ID)
		require.Equal(t, want.Slot, got.Slot)
		require.True(t, bytes.Equal(want.Hash, got.Hash))
	}
}

// TestBlockByNumberSkipsSparseIndexGap proves the search tolerates gaps in
// the block-ID space, which a Mithril bootstrap or drain import leaves
// behind, rather than treating a missing probe as the end of the range. A
// target above the gap is the discriminating case: a fallback that merely
// shrinks the upper bound on a missing probe converges into the low range
// and never finds it.
func TestBlockByNumberSkipsSparseIndexGap(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ids := []uint64{1, 2, 3, 1000, 1001, 1002}
	blocks := make([]models.Block, 0, len(ids))
	for i, id := range ids {
		// #nosec G115 -- fixed small test fixture values.
		block := testIndexedBlock(id*10, id, byte(i+1))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}

	below, err := BlockByNumber(context.Background(), db, blocks[1].Number)
	require.NoError(t, err)
	require.Equal(t, blocks[1].ID, below.ID)

	above, err := BlockByNumber(context.Background(), db, blocks[4].Number)
	require.NoError(t, err)
	require.Equal(t, blocks[4].ID, above.ID)
}

// TestResolveBlockNumberBoundIsSeparableFromTheSearch pins the split that
// keeps a batch of block-number lookups from re-reading the chain tip once
// per number. Resolving the bound is a reverse iteration over the block
// index, which the s3 and gcs plugins answer by listing every block-index
// object in the bucket, so the bound is resolved by the caller and carried
// into each search.
func TestResolveBlockNumberBoundIsSeparableFromTheSearch(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	empty, err := ResolveBlockNumberBoundBudgeted(context.Background(), db, nil)
	require.NoError(t, err)
	require.False(t, empty.Resolved, "an empty chain bounds nothing")

	blocks := make([]models.Block, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}

	bound, err := ResolveBlockNumberBoundBudgeted(context.Background(), db, nil)
	require.NoError(t, err)
	require.True(t, bound.Resolved)
	require.Equal(t, blocks[4].ID, bound.HighestID)
	require.Equal(t, blocks[4].Number, bound.HighestNumber)

	// One bound answers every number in the chain.
	for _, want := range blocks {
		got, err := BlockByNumberBoundedBudgeted(
			context.Background(),
			db,
			want.Number,
			bound, nil,
		)
		require.NoError(t, err)
		require.Equal(t, want.ID, got.ID)
		require.Equal(t, want.Slot, got.Slot)
		require.True(t, bytes.Equal(want.Hash, got.Hash))
	}

	_, err = BlockByNumberBoundedBudgeted(
		context.Background(),
		db,
		blocks[4].Number+1,
		bound, nil,
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestBlockByNumberResolvesCompactBlockMetadata pins the height lookup
// against the other block-metadata encoding. The badger plugin writes a
// compact binary value instead of CBOR for run mode "serve" or "leios"
// with storage mode "core", and the search reads that value directly
// rather than through GetBlock, so decoding it as CBOR would fail every
// height lookup and every bound resolution on exactly the configurations
// a production node runs.
func TestBlockByNumberResolvesCompactBlockMetadata(t *testing.T) {
	t.Parallel()

	db, err := newTestDatabaseWithRunMode(
		t,
		&Config{DataDir: "", StorageMode: types.StorageModeCore},
		"serve",
	)
	require.NoError(t, err)

	blocks := make([]models.Block, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}

	// The stored value really is the compact encoding, not CBOR -- without
	// this the test would still pass if the plugin silently fell back.
	txn := db.BlobTxn(false)
	t.Cleanup(func() { _ = txn.Rollback() })
	raw, err := db.Blob().Get(
		txn.Blob(),
		types.BlockBlobMetadataKey(
			types.BlockBlobKey(blocks[0].Slot, blocks[0].Hash),
		),
	)
	require.NoError(t, err)
	require.True(
		t,
		bytes.HasPrefix(raw, types.BlockMetadataBinaryMagic[:]),
		"expected compact block metadata for run mode serve and storage mode core",
	)

	bound, err := ResolveBlockNumberBoundBudgeted(context.Background(), db, nil)
	require.NoError(t, err)
	require.True(t, bound.Resolved)
	require.Equal(t, blocks[4].ID, bound.HighestID)
	require.Equal(t, blocks[4].Number, bound.HighestNumber)

	for _, want := range blocks {
		got, err := BlockByNumber(context.Background(), db, want.Number)
		require.NoError(t, err)
		require.Equal(t, want.ID, got.ID)
		require.Equal(t, want.Slot, got.Slot)
		require.True(t, bytes.Equal(want.Hash, got.Hash))
	}
}

// TestBlockByNumberBoundedRejectsUnresolvedBound pins the fail-closed zero
// value: a caller that never resolved a bound must get ErrBlockNotFound
// rather than a search over an ID space the bound says is empty, which
// would report the same thing for the wrong reason.
func TestBlockByNumberBoundedRejectsUnresolvedBound(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	for i := uint64(1); i <= 3; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
	}

	_, err := BlockByNumberBoundedBudgeted(
		context.Background(),
		db,
		1,
		BlockNumberBound{}, nil,
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestBlockByNumberReportsMissingNumbersAsNotFound proves an absent height
// is reported as models.ErrBlockNotFound rather than a generic error, which
// is what lets the bark archive service classify it as a not_found
// reference instead of failing the whole batch.
func TestBlockByNumberReportsMissingNumbersAsNotFound(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)

	_, err := BlockByNumber(context.Background(), db, 1)
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	for i := uint64(1); i <= 3; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
	}

	_, err = BlockByNumber(context.Background(), db, 99)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

func TestFirstBlockAtOrAfterSlot(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	for _, b := range []struct {
		slot uint64
		id   uint64
	}{{100, 1}, {200, 2}, {300, 3}} {
		hash := make([]byte, 32)
		hash[0] = byte(b.id)
		require.NoError(t, db.BlockCreate(models.Block{
			ID: b.id, Slot: b.slot, Hash: hash, Number: b.id, Type: 1,
			Cbor: []byte{0x80},
		}, nil))
	}
	// A synthetic blob (ID 0) between real blocks must be skipped.
	require.NoError(t, db.SetGenesisCbor(
		150, bytes.Repeat([]byte{0xcc}, 32), []byte{0x80}, nil,
	))
	for _, tc := range []struct {
		query uint64
		want  uint64
	}{{0, 100}, {100, 100}, {101, 200}, {300, 300}} {
		blk, err := FirstBlockAtOrAfterSlot(t.Context(), db, tc.query)
		require.NoError(t, err, "query %d", tc.query)
		require.Equal(t, tc.want, blk.Slot, "query %d", tc.query)
	}
	_, err := FirstBlockAtOrAfterSlot(t.Context(), db, 301)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}

// TestRetainedFirstBlockAtOrAfterSlotReturnsExpiredBlockMetadata verifies the
// metadata-only lookup resolves a block whose body history expiry removed to
// the same slot and hash the unexpired lookup gave, skips an expired synthetic
// blob, and that the body-reading lookup keeps reporting the expiry.
func TestRetainedFirstBlockAtOrAfterSlotReturnsExpiredBlockMetadata(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	ctx := context.Background()
	blocks := []models.Block{
		{
			ID: 1, Slot: 100, Hash: bytes.Repeat([]byte{0xa1}, 32),
			Cbor: []byte{0x80}, Number: 1, Type: 6,
		},
		{
			ID: 2, Slot: 200, Hash: bytes.Repeat([]byte{0xa2}, 32),
			PrevHash: bytes.Repeat([]byte{0xa1}, 32),
			Cbor:     []byte{0x80}, Number: 2, Type: 6,
		},
		{
			ID: 3, Slot: 300, Hash: bytes.Repeat([]byte{0xa3}, 32),
			Cbor: []byte{0x80}, Number: 3, Type: 6,
		},
	}
	for _, b := range blocks {
		require.NoError(t, db.BlockCreate(b, nil))
	}
	syntheticHash := bytes.Repeat([]byte{0xcc}, 32)
	require.NoError(t, db.SetGenesisCbor(150, syntheticHash, []byte{0x80}, nil))
	lookup := func(slot uint64) (models.Block, error) {
		var got models.Block
		err := db.Transaction(ctx, false).Do(func(txn *Txn) error {
			var err error
			got, err = RetainedFirstBlockAtOrAfterSlotTxn(txn, slot)
			return err
		})
		return got, err
	}

	want := make(map[uint64]models.Block)
	for _, slot := range []uint64{0, 101, 201} {
		got, err := lookup(slot)
		require.NoError(t, err)
		want[slot] = got
	}
	require.Equal(t, blocks[0].Hash, want[0].Hash)
	require.Equal(t, blocks[1].Hash, want[101].Hash, "synthetic blob skipped")
	require.Equal(t, blocks[2].Hash, want[201].Hash)

	for _, b := range blocks {
		_, _, err := db.PruneBlock(ctx, b.Slot, b.Hash)
		require.NoError(t, err)
	}
	_, _, err := db.PruneBlock(ctx, 150, syntheticHash)
	require.NoError(t, err)

	for slot, unexpired := range want {
		got, err := lookup(slot)
		require.NoError(t, err, "query %d", slot)
		require.Equal(t, unexpired.Slot, got.Slot, "query %d", slot)
		require.Equal(t, unexpired.Hash, got.Hash, "query %d", slot)
		require.Equal(t, unexpired.ID, got.ID, "query %d", slot)
		require.Empty(t, got.Cbor, "query %d", slot)
	}
	got, err := lookup(101)
	require.NoError(t, err)
	require.Equal(t, blocks[1].PrevHash, got.PrevHash)
	require.Equal(t, blocks[1].Number, got.Number)

	_, err = lookup(301)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	_, err = FirstBlockAtOrAfterSlot(ctx, db, 0)
	require.ErrorIs(t, err, types.ErrHistoryExpired,
		"callers that read the body must still see the expiry")
}

// reverseIteratorCountingStore records reverse blob iterators opened through
// it. The s3 and gcs plugins implement reverse iteration by listing every key
// under the prefix into a temporary file before the seek runs, so a reverse
// iterator in a request path is unbounded work there however few steps the
// caller takes.
type reverseIteratorCountingStore struct {
	blob.BlobStore
	reverseIterators int
}

func (s *reverseIteratorCountingStore) NewIterator(
	txn types.Txn,
	opts types.BlobIteratorOptions,
) types.BlobIterator {
	if opts.Reverse {
		s.reverseIterators++
	}
	return s.BlobStore.NewIterator(txn, opts)
}

func seedSparseChain(t *testing.T, db *Database) []models.Block {
	t.Helper()
	blocks := []models.Block{
		testIndexedBlock(10, 1, 0x10),
		testIndexedBlock(20, 2, 0x20),
		testIndexedBlock(30, 3, 0x30),
	}
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(block, nil))
	}
	return blocks
}

// TestBlockPointAtOrAfterSlotSelectsTheFollowingBlock pins the direction of
// the forward slot lookup: an empty slot resolves to the next canonical block,
// never the previous one.
func TestBlockPointAtOrAfterSlotSelectsTheFollowingBlock(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := seedSparseChain(t, db)
	store := &reverseIteratorCountingStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)

	for name, tc := range map[string]struct {
		slot uint64
		want int
	}{
		"empty slot takes the next block": {slot: 15, want: 1},
		"slot holding a block takes it":   {slot: 20, want: 1},
		"slot below the first block":      {slot: 1, want: 0},
		"slot one below a block":          {slot: 30, want: 2},
	} {
		t.Run(name, func(t *testing.T) {
			txn := db.BlobTxn(false)
			defer txn.Release()
			point, err := BlockPointAtOrAfterSlotTxn(t.Context(), txn, tc.slot)
			require.NoError(t, err)
			require.Equal(t, blocks[tc.want].Slot, point.Slot)
			require.Equal(t, blocks[tc.want].Hash, point.Hash)
		})
	}

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, err := BlockPointAtOrAfterSlotTxn(t.Context(), txn, 31)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	require.Zero(
		t,
		store.reverseIterators,
		"the forward slot lookup must not open a reverse blob iterator",
	)
}

// TestBlockPointAtOrBeforeSlotBoundedSelectsThePrecedingBlock pins the bounded
// at-or-before lookup, including that it answers without a reverse blob
// iterator.
func TestBlockPointAtOrBeforeSlotBoundedSelectsThePrecedingBlock(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := seedSparseChain(t, db)
	tipID := blocks[len(blocks)-1].ID
	store := &reverseIteratorCountingStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)

	for name, tc := range map[string]struct {
		slot uint64
		want int
	}{
		"empty slot takes the previous block": {slot: 15, want: 0},
		"slot holding a block takes it":       {slot: 20, want: 1},
		"slot above the tip takes the tip":    {slot: 10_000, want: 2},
	} {
		t.Run(name, func(t *testing.T) {
			txn := db.BlobTxn(false)
			defer txn.Release()
			point, err := BlockPointAtOrBeforeSlotBoundedTxn(
				txn,
				tc.slot,
				tipID,
			)
			require.NoError(t, err)
			require.Equal(t, blocks[tc.want].Slot, point.Slot)
			require.Equal(t, blocks[tc.want].Hash, point.Hash)
		})
	}

	txn := db.BlobTxn(false)
	defer txn.Release()
	_, err := BlockPointAtOrBeforeSlotBoundedTxn(txn, 9, tipID)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	require.Zero(
		t,
		store.reverseIterators,
		"the bounded at-or-before lookup must not open a reverse blob iterator",
	)
}

// TestBlockPointAtOrBeforeSlotBoundedSkipsSparseIndexGap proves the binary
// search tolerates gaps in the block-ID space, which a Mithril bootstrap or a
// drain import leaves behind. A probe landing in the gap seeks forward to the
// next indexed block, so the loop must advance its lower bound past the block
// it actually read rather than treating the overshoot as a reason to shrink
// the upper bound: that variant converges into the dense low range and answers
// a slot above the gap with a block below it. Matches
// TestBlockByNumberSkipsSparseIndexGap, which pins the same gap for the
// height search.
func TestBlockPointAtOrBeforeSlotBoundedSkipsSparseIndexGap(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ids := []uint64{1, 2, 3, 1000, 1001, 1002}
	blocks := make([]models.Block, 0, len(ids))
	for i, id := range ids {
		// #nosec G115 -- fixed small test fixture values.
		block := testIndexedBlock(id*10, id, byte(i+1))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}
	tipID := blocks[len(blocks)-1].ID

	txn := db.BlobTxn(false)
	defer txn.Release()

	for name, tc := range map[string]struct {
		slot uint64
		want int
	}{
		"slot above the gap takes the block at it":     {slot: 10_010, want: 4},
		"empty slot above the gap takes the previous":  {slot: 10_015, want: 4},
		"slot inside the gap takes the last low block": {slot: 500, want: 2},
		"slot below the gap takes its own block":       {slot: 20, want: 1},
	} {
		t.Run(name, func(t *testing.T) {
			point, err := BlockPointAtOrBeforeSlotBoundedTxn(
				txn,
				tc.slot,
				tipID,
			)
			require.NoError(t, err)
			require.Equal(t, blocks[tc.want].Slot, point.Slot)
			require.Equal(t, blocks[tc.want].Hash, point.Hash)
		})
	}
}

// TestBlockPointAtOrBeforeSlotBoundedHonorsTheBound pins that the bound caps
// the search: a slot above a lower bound resolves to the bounding block, not
// to a newer one the blob store still holds.
func TestBlockPointAtOrBeforeSlotBoundedHonorsTheBound(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := seedSparseChain(t, db)

	txn := db.BlobTxn(false)
	defer txn.Release()
	point, err := BlockPointAtOrBeforeSlotBoundedTxn(txn, 10_000, blocks[1].ID)
	require.NoError(t, err)
	require.Equal(t, blocks[1].Slot, point.Slot)
	require.Equal(t, blocks[1].Hash, point.Hash)
}

// bodyReadCountingStore counts every block-body read, local or not.
type bodyReadCountingStore struct {
	blob.BlobStore
	bodyReads int
}

func (s *bodyReadCountingStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	s.bodyReads++
	return s.BlobStore.GetBlock(txn, slot, hash)
}

func (s *bodyReadCountingStore) GetBlockLocal(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	s.bodyReads++
	return s.BlobStore.GetBlock(txn, slot, hash)
}

func TestBlockIDByPointMetadataReadsNoBlockBody(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	block := testIndexedBlock(42, 7, 0x42)
	require.NoError(t, db.BlockCreate(block, nil))
	syntheticHash := bytes.Repeat([]byte{0x43}, 32)
	require.NoError(t, db.SetGenesisCbor(43, syntheticHash, []byte{0x80}, nil))

	store := &bodyReadCountingStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)
	point := ocommon.NewPoint(block.Slot, block.Hash)
	lookup := func(p ocommon.Point) (uint64, error) {
		var id uint64
		txn := db.BlobTxn(false)
		err := txn.Do(func(txn *Txn) error {
			var err error
			id, err = BlockIDByPointMetadataTxn(txn, p)
			return err
		})
		return id, err
	}

	blockID, err := lookup(point)
	require.NoError(t, err)
	require.Equal(t, block.ID, blockID)

	_, err = lookup(
		ocommon.NewPoint(block.Slot, bytes.Repeat([]byte{0xff}, 32)),
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	// A synthetic entry shares the key layout but is not a chain block.
	_, err = lookup(ocommon.NewPoint(43, syntheticHash))
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	// Local history expiry keeps the metadata, so the point stays held.
	txn := db.BlobTxn(true)
	require.NoError(t, txn.Do(func(txn *Txn) error {
		return db.Blob().TombstoneBlock(
			txn.Blob(), block.Slot, block.Hash,
		)
	}))
	blockID, err = lookup(point)
	require.NoError(t, err)
	require.Equal(t, block.ID, blockID)
	require.Zero(t, store.bodyReads)
}

// TestResolveBlockNumberBoundCountsStaleTailRestarts covers an index whose
// newest entries have lost their block metadata. The bound still resolves to
// the highest live block, and reports one restart per stale entry so a caller
// metering storage work can charge for them.
func TestResolveBlockNumberBoundCountsStaleTailRestarts(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	blocks := make([]models.Block, 0, 5)
	for i := uint64(1); i <= 5; i++ {
		block := testIndexedBlock(i*10, i, byte(i))
		require.NoError(t, db.BlockCreate(block, nil))
		blocks = append(blocks, block)
	}

	bound, err := ResolveBlockNumberBoundBudgeted(context.Background(), db, nil)
	require.NoError(t, err)
	require.True(t, bound.Resolved)
	require.Zero(t, bound.StaleTailRestarts, "a live tail needs no restart")

	txn := db.BlobTxn(true)
	for _, block := range blocks[3:] {
		require.NoError(t, db.Blob().Delete(
			txn.Blob(),
			types.BlockBlobMetadataKey(
				types.BlockBlobKey(block.Slot, block.Hash),
			),
		))
	}
	require.NoError(t, txn.Commit())

	bound, err = ResolveBlockNumberBoundBudgeted(context.Background(), db, nil)
	require.NoError(t, err)
	require.True(t, bound.Resolved)
	require.Equal(t, blocks[2].Number, bound.HighestNumber)
	require.Equal(t, 2, bound.StaleTailRestarts)
}

type blockHashMetadataGate struct {
	metadata.MetadataStore
	armed     atomic.Bool
	requested chan struct{}
	release   chan struct{}
}

func (s *blockHashMetadataGate) ReadTransaction(ctx context.Context) types.Txn {
	if s.armed.Load() {
		select {
		case s.requested <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	}
	return s.MetadataStore.ReadTransaction(ctx)
}

func TestBlockByHashDoesNotAcquireMetadataRead(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"known", "missing"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			// BlockByHash serves the API, which reads an IndexerDB, the
			// only database with a metadata store to wait behind.
			base := openTestDBWithStorageMode(t, "")
			gate := &blockHashMetadataGate{
				MetadataStore: base.Metadata(),
				requested:     make(chan struct{}, 1),
				release:       make(chan struct{}),
			}
			db, err := New(t.Context(), base.Config(), Stores{
				Blob: base.Blob(), Metadata: gate,
			})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			block := testIndexedBlock(42, 7, 0x42)
			require.NoError(t, db.BlockCreate(block, nil))
			hash := block.Hash
			if kind == "missing" {
				hash = bytes.Repeat([]byte{0xff}, 32)
			}
			gate.armed.Store(true)
			release := sync.OnceFunc(func() { close(gate.release) })
			defer release()
			type result struct {
				block models.Block
				err   error
			}
			results := make(chan result, 1)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			go func() {
				got, err := BlockByHash(ctx, db, hash)
				results <- result{block: got, err: err}
			}()
			select {
			case got := <-results:
				if kind == "known" {
					require.NoError(t, got.err)
					require.Equal(t, block, got.block)
				} else {
					require.ErrorIs(t, got.err, models.ErrBlockNotFound)
				}
			case <-gate.requested:
				release()
				<-results
				t.Fatal("block-only lookup acquired a metadata transaction")
			case <-ctx.Done():
				release()
				<-results
				t.Fatal("block-only lookup waited behind metadata read pool")
			}
		})
	}
}

type blockHashReadTxn struct {
	types.Txn
	rollbackErr error
}

func (t *blockHashReadTxn) Rollback() error {
	return errors.Join(t.Txn.Rollback(), t.rollbackErr)
}

type blockHashReadStore struct {
	blob.BlobStore
	readErr     error
	rollbackErr error
	panicRead   bool
	afterRead   func()
}

func (s blockHashReadStore) NewTransaction(rw bool) types.Txn {
	return &blockHashReadTxn{
		Txn: s.BlobStore.NewTransaction(rw), rollbackErr: s.rollbackErr,
	}
}

func (s blockHashReadStore) Get(txn types.Txn, key []byte) ([]byte, error) {
	if s.panicRead {
		panic("injected block hash read panic")
	}
	if s.readErr != nil {
		return nil, s.readErr
	}
	return s.BlobStore.Get(txn.(*blockHashReadTxn).Txn, key)
}

func (s blockHashReadStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	raw, meta, err := s.BlobStore.GetBlock(
		txn.(*blockHashReadTxn).Txn, slot, hash,
	)
	if s.afterRead != nil {
		s.afterRead()
	}
	return raw, meta, err
}

func TestBlockByHashBlobOnlyPreservesErrorsAndRelease(t *testing.T) {
	t.Parallel()
	// One database for every case: each case restores the base store and
	// drains it before the next runs, so the subtests are sequential.
	db := newTestDB(t)
	block := testIndexedBlock(42, 7, 0x42)
	require.NoError(t, db.BlockCreate(block, nil))
	base := db.Blob()
	for _, kind := range []string{
		"success", "read error", "rollback error", "panic", "cancel after read",
	} {
		t.Run(kind, func(t *testing.T) {
			failure := errors.New("injected block-only failure")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			store := blockHashReadStore{BlobStore: base}
			switch kind {
			case "read error":
				store.readErr = failure
			case "rollback error":
				store.rollbackErr = failure
			case "panic":
				store.panicRead = true
			case "cancel after read":
				store.afterRead = cancel
			}
			db.SetBlobStore(store)
			got, err := BlockByHash(ctx, db, block.Hash)
			switch kind {
			case "success":
				require.NoError(t, err)
				require.Equal(t, block, got)
			case "read error", "rollback error":
				require.ErrorIs(t, err, failure)
			case "panic":
				require.ErrorIs(t, err, ErrTxnPanic)
			case "cancel after read":
				require.ErrorIs(t, err, context.Canceled)
			}
			_, drain := db.SetBlobStore(base)
			drained := make(chan struct{})
			go func() { drain(); close(drained) }()
			select {
			case <-drained:
			case <-time.After(time.Second):
				t.Fatal("BlockByHash leaked the blob-store lifetime pin")
			}
			got, err = BlockByHash(nil, db, block.Hash)
			require.NoError(t, err)
			require.Equal(t, block, got,
				"nil context retains default semantics")
		})
	}
}

func TestBlockNumberBoundarySparseIDsAndSharedNumbers(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	for i, entry := range []struct{ id, number uint64 }{{2, 1}, {3, 1}, {1000, 3}, {1002, 5}} {
		block := testIndexedBlock(uint64(i+1)*10, entry.id, byte(i+1))
		block.Number = entry.number
		require.NoError(t, db.BlockCreate(block, nil))
	}
	write := db.BlobTxn(true)
	require.NoError(t, write.Do(func(txn *Txn) error {
		return db.Blob().Set(txn.Blob(), types.BlockBlobIndexKey(500),
			types.BlockBlobKey(20, bytes.Repeat([]byte{2}, 32)))
	}))
	store := &countingBlockReadStore{BlobStore: db.Blob()}
	db.SetBlobStore(store)
	txn := db.Transaction(context.Background(), false)
	defer txn.Rollback() //nolint:errcheck
	bound, err := ResolveBlockNumberBoundTxn(txn)
	require.NoError(t, err)
	require.Zero(t, store.getBlockCalls)
	first, err := BlockByNumberBoundedTxn(txn, 1, bound)
	require.NoError(t, err)
	require.Equal(t, uint64(2), first.ID)
	for _, tc := range []struct {
		number uint64
		lower  bool
		id     uint64
	}{
		{1, true, 2}, {1, false, 3}, {2, true, 1000}, {2, false, 3}, {3, true, 1000}, {3, false, 1000}, {4, true, 1002}, {4, false, 1000},
	} {
		before := store.getBlockCalls
		block, err := BlockNumberBoundaryTxn(
			context.Background(),
			txn,
			tc.number,
			bound,
			tc.lower,
		)
		require.NoError(t, err)
		require.Equal(t, tc.id, block.ID)
		require.Equal(
			t,
			before+1,
			store.getBlockCalls,
			"only the selected block body may be fetched",
		)
	}
	for _, tc := range []struct {
		number uint64
		lower  bool
	}{{0, false}, {6, true}} {
		before := store.getBlockCalls
		_, err := BlockNumberBoundaryTxn(
			context.Background(),
			txn,
			tc.number,
			bound,
			tc.lower,
		)
		require.ErrorIs(t, err, models.ErrBlockNotFound)
		require.Equal(t, before, store.getBlockCalls)
	}
	before := store.getBlockCalls
	_, err = blockKeyByNumberBoundedTxn(txn, 1, bound, func() bool { return false })
	require.ErrorIs(t, err, ErrBlockIndexBudget)
	require.Equal(t, before, store.getBlockCalls)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = BlockNumberBoundaryTxn(ctx, txn, 1, bound, true)
	require.ErrorIs(t, err, context.Canceled)
}

func TestBlockPointAtIndexSkipsSparseIndexes(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	blocks := []models.Block{
		testIndexedBlock(10, 2, 0x01),
		testIndexedBlock(20, 1_000, 0x02),
	}
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(block, nil))
	}

	id, point, err := db.BlockPointAtOrAfterIndex(3, nil)
	require.NoError(t, err)
	require.Equal(t, blocks[1].ID, id)
	require.Equal(t, blocks[1].Hash, point.Hash)
	_, _, err = db.BlockPointAtOrAfterIndex(blocks[1].ID+1, nil)
	require.ErrorIs(t, err, models.ErrBlockNotFound)

	id, point, err = db.BlockPointAtOrBeforeIndex(
		context.Background(), 999, nil,
	)
	require.NoError(t, err)
	require.Equal(t, blocks[0].ID, id)
	require.Equal(t, blocks[0].Hash, point.Hash)
	_, _, err = db.BlockPointAtOrBeforeIndex(
		context.Background(), blocks[0].ID-1, nil,
	)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
}
