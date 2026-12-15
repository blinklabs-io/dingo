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
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
)

// newPruneTestDB opens a database whose SQL store lists the UTxOs that are
// offsets into a block, with a block store of its own to expire the block
// in. The ledger's database lists none: its live UTxO set holds the outputs.
func newPruneTestDB(t *testing.T, mode string) *Database {
	t.Helper()
	return openTestDBWithStorageMode(t, mode)
}

// seedPrunableBlock writes a synthetic block plus offset-based blob entries
// for each (utxoIdx, payload) pair. The block CBOR is the concatenation of
// payloads in order, so each UTxO's offset within the block is the prefix
// sum of preceding payload lengths. Returns the block hash and the resolved
// offsets keyed by output index.
func seedPrunableBlock(
	t *testing.T,
	db *Database,
	slot uint64,
	txId []byte,
	payloads map[uint32][]byte,
) (blockHash []byte, blockCbor []byte) {
	t.Helper()
	blockHash = randomHash(t)

	// Concatenate payloads into the block CBOR in deterministic output-idx
	// order, recording each payload's offset.
	type entry struct {
		idx     uint32
		payload []byte
		offset  uint32
	}
	var entries []entry
	// Ordered iteration: idxs 0..N
	maxIdx := uint32(0)
	for idx := range payloads {
		if idx > maxIdx {
			maxIdx = idx
		}
	}
	var buf bytes.Buffer
	for i := uint32(0); i <= maxIdx; i++ {
		payload, ok := payloads[i]
		if !ok {
			continue
		}
		off := uint32(buf.Len()) //nolint:gosec
		buf.Write(payload)
		entries = append(entries, entry{idx: i, payload: payload, offset: off})
	}
	blockCbor = buf.Bytes()

	// Persist the block.
	insertTestBlock(t, db, slot, blockHash, blockCbor)

	// Persist each UTxO's blob entry as a CborOffset reference.
	blobTxn := db.BlobTxn(true)
	require.NoError(t, blobTxn.Do(func(txn *Txn) error {
		var blockHashArr [32]byte
		copy(blockHashArr[:], blockHash)
		for _, e := range entries {
			off := &CborOffset{
				BlockSlot:  slot,
				BlockHash:  blockHashArr,
				ByteOffset: e.offset,
				ByteLength: uint32(len(e.payload)), //nolint:gosec
			}
			if err := db.Blob().SetUtxo(
				txn.Blob(), txId, e.idx, EncodeUtxoOffset(off),
			); err != nil {
				return err
			}
		}
		return nil
	}))
	return blockHash, blockCbor
}

// seedUtxoMetadata inserts a UTxO row with the given added/deleted slot.
func seedUtxoMetadata(
	t *testing.T,
	db *Database,
	txId []byte,
	outputIdx uint32,
	addedSlot, deletedSlot uint64,
) {
	t.Helper()
	mdTxn := db.MetadataTxn(context.Background(), true)
	require.NoError(t, mdTxn.Do(func(txn *Txn) error {
		address := []byte(nil)
		if db.StorageMode() == types.StorageModeAPI {
			address = []byte("test-address")
		}
		return db.Metadata().CreateUtxo(txn.Metadata(), &models.Utxo{
			TxId:        txId,
			OutputIdx:   outputIdx,
			AddedSlot:   addedSlot,
			DeletedSlot: deletedSlot,
			Amount:      types.Uint64(1),
			Address:     address,
		})
	}))
}

func TestPruneBlock_MaterializesLiveUtxoAndTombstonesBlock(t *testing.T) {
	t.Parallel()

	db := newPruneTestDB(t, "")

	const slot uint64 = 100
	txId := bytes.Repeat([]byte{0xAA}, 32)
	livePayload := []byte("LIVE-utxo-cbor-payload")
	spentPayload := []byte("spent-utxo-cbor-payload")

	hash, blockCbor := seedPrunableBlock(t, db, slot, txId, map[uint32][]byte{
		0: livePayload,
		1: spentPayload,
	})

	// Live UTxO at slot 100; spent UTxO at slot 100, consumed at slot 150
	// (still alive at the prune call so we can test it doesn't appear in
	// GetLiveUtxosBySlot).
	seedUtxoMetadata(t, db, txId, 0, slot, 0)
	seedUtxoMetadata(t, db, txId, 1, slot, 150)

	// Sanity: pre-prune both UTxO blob entries are offset-encoded and the
	// block is retrievable.
	blobTxn := db.BlobTxn(false)
	preBytes0, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 0)
	require.NoError(t, err)
	require.True(t, IsUtxoOffsetStorage(preBytes0))
	preBytes1, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 1)
	require.NoError(t, err)
	require.True(t, IsUtxoOffsetStorage(preBytes1))
	preBlock, _, err := db.Blob().GetBlock(blobTxn.Blob(), slot, hash)
	require.NoError(t, err)
	assert.Equal(t, blockCbor, preBlock)
	blobTxn.Release()

	// Prune the block.
	n, _, err := db.PruneBlock(context.Background(), slot, hash)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "exactly one live UTxO should be materialized")

	// Block CBOR has been replaced with an expiry marker; GetBlock
	// signals this with ErrHistoryExpired so a wrapping archive proxy
	// can intercept and resolve from the archive. The bp key still
	// exists (carrying just the marker bytes), and the bi/bh index
	// pointers and metadata remain so chain-iterator lookups still
	// translate id/hash into a block key.
	blobTxn = db.BlobTxn(false)
	defer blobTxn.Release()
	_, _, err = db.Blob().GetBlock(blobTxn.Blob(), slot, hash)
	assert.ErrorIs(t, err, types.ErrHistoryExpired)
	point, err := BlockPointBySlotTxn(blobTxn, slot)
	require.NoError(t, err)
	assert.Equal(t, slot, point.Slot)
	assert.Equal(t, hash, point.Hash)
	blockID, err := BlockIDByPointLocalTxn(blobTxn, point)
	require.NoError(t, err)
	point, err = BlockPointAtOrBeforeSlotBoundedTxn(blobTxn, slot+5, blockID)
	require.NoError(t, err)
	assert.Equal(t, slot, point.Slot)
	assert.Equal(t, hash, point.Hash)
	point, err = BlockPointAtOrAfterSlotTxn(t.Context(), blobTxn, slot)
	require.NoError(t, err)
	assert.Equal(t, slot, point.Slot)
	assert.Equal(t, hash, point.Hash)
	rawBp, err := db.Blob().Get(blobTxn.Blob(), types.BlockBlobKey(slot, hash))
	require.NoError(t, err,
		"bp key must still exist post-prune so bi/bh references stay valid")
	assert.True(t, types.IsBlockTombstone(rawBp),
		"bp value must be the expiry marker after prune")

	// Live UTxO entry is now raw CBOR matching the in-block slice.
	postLive, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 0)
	require.NoError(t, err)
	assert.False(
		t, IsUtxoOffsetStorage(postLive),
		"live UTxO blob entry must no longer be offset-encoded",
	)
	assert.Equal(t, livePayload, postLive)

	// Spent UTxO entry is untouched: GetLiveUtxosBySlot did not include
	// it, so PruneBlock left it as offset storage. (In a real run, the
	// blob entry would have been deleted at consume time; here we kept
	// it to verify materialization is gated on the metadata query.)
	postSpent, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 1)
	require.NoError(t, err)
	assert.True(
		t, IsUtxoOffsetStorage(postSpent),
		"spent UTxO blob entry should be left untouched by PruneBlock",
	)
}

func TestPruneBlock_ResolverReadsMaterializedUtxoAfterPrune(t *testing.T) {
	t.Parallel()

	db := newPruneTestDB(t, "")

	const slot uint64 = 100
	txId := bytes.Repeat([]byte{0xBB}, 32)
	payload := []byte("post-prune-resolution-payload")

	hash, _ := seedPrunableBlock(t, db, slot, txId, map[uint32][]byte{
		0: payload,
	})
	seedUtxoMetadata(t, db, txId, 0, slot, 0)

	_, _, err := db.PruneBlock(context.Background(), slot, hash)
	require.NoError(t, err)

	// Snapshot cold-extraction count to prove the resolver does NOT have to
	// fetch the (now-missing) block.
	pre := db.CborCache().Metrics().ColdExtractions.Load()

	cbor, err := db.CborCache().ResolveUtxoCbor(txId, 0)
	require.NoError(t, err)
	assert.Equal(t, payload, cbor)

	post := db.CborCache().Metrics().ColdExtractions.Load()
	assert.Equal(
		t, pre, post,
		"resolver should not perform a cold block extraction for a "+
			"materialized UTxO",
	)
}

// TestPruneBlock_LeavesChainIteratorAtHistoryExpired exercises the post-fix
// behavior. After prune the chain-iterator path resolves
// the (id|hash) → block-key mapping locally (bi/bh and metadata are kept)
// and reaches the GetBlock call inside blockByKey, which now surfaces
// ErrHistoryExpired. That sentinel is the explicit handoff point for a
// wrapping archive proxy (bark) to fetch from the archive. Without a
// proxy installed, the error propagates so the operator sees a clear
// "history expired" signal — not the silent chain-tip closure that
// BlockFetch produced before the fix.
func TestPruneBlock_LeavesChainIteratorAtHistoryExpired(t *testing.T) {
	t.Parallel()

	db := newPruneTestDB(t, "")

	const slot uint64 = 100
	txId := bytes.Repeat([]byte{0xEE}, 32)
	payload := []byte("tombstone-handoff-payload")

	hash, _ := seedPrunableBlock(t, db, slot, txId, map[uint32][]byte{
		0: payload,
	})
	seedUtxoMetadata(t, db, txId, 0, slot, 0)

	recent, err := BlocksRecent(context.Background(), db, 1)
	require.NoError(t, err)
	require.Len(t, recent, 1)
	blockID := recent[0].ID
	require.NotZero(t, blockID, "block id must be set before prune")

	_, _, err = db.PruneBlock(context.Background(), slot, hash)
	require.NoError(t, err)

	// BlockByIndex is the path the chain iterator walks. After prune the
	// id→key indirection still resolves (bi is preserved), so the lookup
	// reaches blob.GetBlock; that now returns ErrHistoryExpired, which
	// blockByKey propagates verbatim. A bark wrapper would intercept this
	// error and proxy to the archive. Without a wrapper the error reaches
	// the iterator as a clear, actionable signal.
	_, err = db.BlockByIndex(blockID, nil)
	assert.ErrorIs(t, err, types.ErrHistoryExpired,
		"BlockByIndex must reach the GetBlock handoff (history expired) so a "+
			"bark archive proxy can intercept and resolve")
	assert.NotErrorIs(t, err, models.ErrBlockNotFound,
		"the lookup must not collapse to ErrBlockNotFound — that is the "+
			"silent chain-tip dead end issue #2104 describes")

	// BlockByHash exercises the parallel hash-keyed path; same handoff.
	_, err = BlockByHash(context.Background(), db, hash)
	assert.ErrorIs(t, err, types.ErrHistoryExpired,
		"BlockByHash must also reach the history-expired handoff post-prune")
	assert.NotErrorIs(t, err, models.ErrBlockNotFound)
}

// TestPruneBlock_APIModeMaterializesSpentUtxos verifies that in API
// storage mode the pruner materializes CBOR bytes for retained spent
// UTxOs at the slot as well as live ones: with spent rows retained for
// historical transaction queries, the source block can
// still be expired, but the spent UTxO blob entries — which hold
// offset references into the expired block — must be rewritten
// to raw CBOR up front so resolution does not require a wrapping
// archive proxy to fetch the source block.
func TestPruneBlock_APIModeMaterializesSpentUtxos(t *testing.T) {
	t.Parallel()

	db := newPruneTestDB(t, types.StorageModeAPI)

	const slot uint64 = 100
	txId := bytes.Repeat([]byte{0xA1}, 32)
	livePayload := []byte("live-cbor-payload-api-mode")
	spentPayload := []byte("spent-cbor-payload-api-mode")

	hash, _ := seedPrunableBlock(t, db, slot, txId, map[uint32][]byte{
		0: livePayload,
		1: spentPayload,
	})

	// Live UTxO at slot 100; spent UTxO consumed at slot 150. In API mode
	// the spent row is retained past the stability window, and its blob
	// entry — still an offset reference to slot 100 — must be materialized
	// before the block is expired.
	seedUtxoMetadata(t, db, txId, 0, slot, 0)
	seedUtxoMetadata(t, db, txId, 1, slot, 150)

	n, _, err := db.PruneBlock(context.Background(), slot, hash)
	require.NoError(t, err)
	assert.Equal(t, 2, n,
		"API mode must materialize both live and retained spent UTxOs")

	blobTxn := db.BlobTxn(false)
	defer blobTxn.Release()

	postLive, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 0)
	require.NoError(t, err)
	assert.False(t, IsUtxoOffsetStorage(postLive),
		"live UTxO blob entry must be rewritten to raw CBOR")
	assert.Equal(t, livePayload, postLive)

	postSpent, err := db.Blob().GetUtxo(blobTxn.Blob(), txId, 1)
	require.NoError(t, err)
	assert.False(t, IsUtxoOffsetStorage(postSpent),
		"spent UTxO blob entry must also be rewritten to raw CBOR in API mode")
	assert.Equal(t, spentPayload, postSpent)
}

func TestPruneBlock_SkipsAlreadyMaterializedUtxo(t *testing.T) {
	t.Parallel()

	db := newPruneTestDB(t, "")

	const slot uint64 = 100
	txId := bytes.Repeat([]byte{0xCC}, 32)
	payload := []byte("already-raw-payload")

	hash, _ := seedPrunableBlock(t, db, slot, txId, map[uint32][]byte{
		0: payload,
	})
	// Overwrite the offset entry with raw CBOR before prune to simulate a
	// UTxO that was previously materialized (or stored by a legacy code
	// path).
	rawWriteTxn := db.BlobTxn(true)
	require.NoError(t, rawWriteTxn.Do(func(txn *Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), txId, 0, payload)
	}))
	seedUtxoMetadata(t, db, txId, 0, slot, 0)

	n, _, err := db.PruneBlock(context.Background(), slot, hash)
	require.NoError(t, err)
	assert.Equal(t, 0, n,
		"already-raw UTxO should not be counted as materialized")
}

type cancelAfterPruneReadStore struct {
	metadata.MetadataStore
	cancel context.CancelFunc
}

func (s cancelAfterPruneReadStore) GetLiveUtxosBySlot(slot uint64, txn types.Txn) ([]models.UtxoId, error) {
	refs, err := s.MetadataStore.GetLiveUtxosBySlot(slot, txn)
	if err == nil {
		s.cancel()
	}
	return refs, err
}
func TestPruneBlockCancellationAfterMetadataReadPreservesBlob(t *testing.T) {
	t.Parallel()
	db := newPruneTestDB(t, "")
	slot := uint64(100)
	txID := randomHash(t)
	hash, cbor := seedPrunableBlock(t, db, slot, txID, map[uint32][]byte{0: []byte("live-utxo")})
	seedUtxoMetadata(t, db, txID, 0, slot, 0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	original := db.metadata
	db.metadata = cancelAfterPruneReadStore{MetadataStore: original, cancel: cancel}
	n, _, err := db.PruneBlock(ctx, slot, hash)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
	txn := db.BlobTxn(false)
	got, _, err := db.Blob().GetBlock(txn.Blob(), slot, hash)
	txn.Release()
	require.NoError(t, err)
	require.Equal(t, cbor, got)
	db.metadata = original
	n, _, err = db.PruneBlock(t.Context(), slot, hash)
	require.NoError(t, err)
	require.Equal(t, 1, n)
}

// pruneSeededBlocks seeds one block per slot, then expires the first pruned.
// Seeding finishes first: inserting after an expiry trips over the tombstone.
func pruneSeededBlocks(t *testing.T, db *Database, slots []uint64, pruned int) {
	t.Helper()
	hashes := make([][]byte, len(slots))
	for i, slot := range slots {
		txId := bytes.Repeat([]byte{byte(i + 1)}, 32)
		hashes[i], _ = seedPrunableBlock(
			t, db, slot, txId, map[uint32][]byte{0: []byte("payload")},
		)
	}
	for i := range pruned {
		_, _, err := db.PruneBlock(context.Background(), slots[i], hashes[i])
		require.NoError(t, err)
	}
}

func TestOldestRetainedSlot(t *testing.T) {
	t.Parallel()
	slots := []uint64{100, 200, 300, 400}

	cases := []struct {
		name   string
		cursor string
		want   uint64
		wantOK bool
	}{
		{name: "no cursor is unknown"},
		// The pruner leaves the cursor on the last expired block, so the
		// cursor slot itself is not retained.
		{name: "cursor on last expired block", cursor: "300", want: 400, wantOK: true},
		// A rollback can lower the cursor below blocks already expired.
		{name: "lowered cursor walks past tombstones", cursor: "0", want: 400, wantOK: true},
		{name: "cursor past every block is unknown", cursor: "401"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			pruneSeededBlocks(t, db, slots, 3)
			if tc.cursor != "" {
				require.NoError(t, db.SetChainState(
					HistoryExpiryCursorKey, tc.cursor, nil,
				))
			}
			// Nothing is known before the first refresh.
			_, ok := db.OldestRetainedSlot()
			require.False(t, ok)
			require.NoError(t, db.RefreshOldestRetainedSlot(t.Context()))
			got, ok := db.OldestRetainedSlot()
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

// The scan limit counts expired blocks skipped, not blocks read: with three
// tombstones before the retained block, a limit of three finds it and a limit
// of two reports unknown.
func TestOldestRetainedSlot_ScanLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		limit  int
		want   uint64
		wantOK bool
	}{
		{limit: 2},
		{limit: 3, want: 400, wantOK: true},
	} {
		t.Run(strconv.Itoa(tc.limit), func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			pruneSeededBlocks(t, db, []uint64{100, 200, 300, 400}, 3)
			require.NoError(t, db.SetChainState(
				HistoryExpiryCursorKey, "100", nil,
			))
			got, ok, err := db.oldestRetainedSlot(
				context.Background(), tc.limit,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestOldestRetainedSlot_MalformedCursorIsError(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	require.NoError(t, db.SetChainState(
		HistoryExpiryCursorKey, "not-a-slot", nil,
	))
	require.Error(t, db.RefreshOldestRetainedSlot(t.Context()))
	_, ok := db.OldestRetainedSlot()
	require.False(t, ok)
}

// seedRetainedBoundBlocks stores blocks at slots 100, 200 and 300, expires
// the first, and refreshes the bound to 200.
func seedRetainedBoundBlocks(t *testing.T, db *Database) []models.Block {
	t.Helper()
	blocks := make([]models.Block, 3)
	for i := range blocks {
		blocks[i] = models.Block{
			ID:   uint64(i + 1),
			Slot: uint64(i+1) * 100,
			Hash: randomHash(t),
			Cbor: []byte{0x80},
			Type: 1,
		}
		require.NoError(t, db.BlockCreate(blocks[i], nil))
	}
	_, _, err := db.PruneBlock(t.Context(), blocks[0].Slot, blocks[0].Hash)
	require.NoError(t, err)
	require.NoError(t, db.SetChainState(HistoryExpiryCursorKey, "100", nil))
	require.NoError(t, db.RefreshOldestRetainedSlot(t.Context()))
	got, ok := db.OldestRetainedSlot()
	require.True(t, ok)
	require.Equal(t, uint64(200), got)
	return blocks
}

func deleteBlock(t *testing.T, db *Database, block models.Block) {
	t.Helper()
	txn := db.BlockBlobTxn()
	t.Cleanup(txn.Release)
	require.NoError(t, BlockDeleteTxn(txn, block))
	require.NoError(t, txn.Commit())
}

// Expiring or deleting the block the bound names makes it unknown until the
// next refresh; removing a later block leaves it.
func TestOldestRetainedSlot_RemovedBlockClearsBound(t *testing.T) {
	t.Parallel()
	t.Run("expired", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t)
		blocks := seedRetainedBoundBlocks(t, db)
		_, _, err := db.PruneBlock(t.Context(), blocks[1].Slot, blocks[1].Hash)
		require.NoError(t, err)
		_, ok := db.OldestRetainedSlot()
		require.False(t, ok)
		require.NoError(t, db.RefreshOldestRetainedSlot(t.Context()))
		got, ok := db.OldestRetainedSlot()
		require.True(t, ok)
		require.Equal(t, uint64(300), got)
	})
	t.Run("deleted", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t)
		blocks := seedRetainedBoundBlocks(t, db)
		deleteBlock(t, db, blocks[1])
		_, ok := db.OldestRetainedSlot()
		require.False(t, ok)
	})
	t.Run("later block deleted", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t)
		blocks := seedRetainedBoundBlocks(t, db)
		deleteBlock(t, db, blocks[2])
		got, ok := db.OldestRetainedSlot()
		require.True(t, ok)
		require.Equal(t, uint64(200), got)
	})
	t.Run("blob store replaced", func(t *testing.T) {
		t.Parallel()
		db := newTestDB(t)
		seedRetainedBoundBlocks(t, db)
		db.SetBlobStore(db.Blob())
		_, ok := db.OldestRetainedSlot()
		require.False(t, ok)
	})
}

// A block removed while a refresh scans, at or below the slot the scan finds,
// may be that block, so the refresh leaves the bound unknown. One removed
// above it does not matter.
func TestRefreshOldestRetainedSlot_RemovalDuringScan(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		removed uint64
		wantOK  bool
	}{
		{removed: 200},
		{removed: 150},
		{removed: 300, wantOK: true},
	} {
		t.Run(strconv.FormatUint(tc.removed, 10), func(t *testing.T) {
			t.Parallel()
			db := newTestDB(t)
			require.NoError(t, db.refreshOldestRetainedSlot(
				t.Context(),
				func(context.Context) (uint64, bool, error) {
					db.retainedBlockRemoved(nil, tc.removed)
					return 200, true, nil
				},
			))
			got, ok := db.OldestRetainedSlot()
			require.Equal(t, tc.wantOK, ok)
			if tc.wantOK {
				require.Equal(t, uint64(200), got)
			}
		})
	}
}

// A removal registered in a transaction that commits after a refresh read the
// block still clears the bound that refresh stored.
func TestOldestRetainedSlot_RemovalClearsAgainOnCommit(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	blocks := seedRetainedBoundBlocks(t, db)
	txn := db.BlockBlobTxn()
	t.Cleanup(txn.Release)
	require.NoError(t, BlockDeleteTxn(txn, blocks[1]))
	// A refresh outside txn still sees the block.
	require.NoError(t, db.RefreshOldestRetainedSlot(t.Context()))
	got, ok := db.OldestRetainedSlot()
	require.True(t, ok)
	require.Equal(t, uint64(200), got)
	require.NoError(t, txn.Commit())
	_, ok = db.OldestRetainedSlot()
	require.False(t, ok)
}

// archiveFallbackStore serves a body for a block the store reports expired or
// missing, as an archive proxy wrapped around the local store does.
type archiveFallbackStore struct {
	blob.BlobStore
}

func (s *archiveFallbackStore) Unwrap() blob.BlobStore { return s.BlobStore }

func (s *archiveFallbackStore) GetBlock(
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, types.BlockMetadata, error) {
	cbor, meta, err := s.BlobStore.GetBlock(txn, slot, hash)
	if errors.Is(err, types.ErrHistoryExpired) ||
		errors.Is(err, types.ErrBlobKeyNotFound) {
		return []byte("archived"), meta, nil
	}
	return cbor, meta, err
}

// TestPruneBlock_ArchivedBodyLeavesInventory requires a block whose body
// reads back from an archive after it expired to leave the block inventory
// alone when it is pruned again: it was counted out at its first expiry.
func TestPruneBlock_ArchivedBodyLeavesInventory(t *testing.T) {
	t.Parallel()
	db := newPruneTestDB(t, "")
	pruned, _ := seedPrunableBlock(t, db, 100, randomHash(t), map[uint32][]byte{
		0: []byte("payload"),
	})
	seedPrunableBlock(t, db, 200, randomHash(t), map[uint32][]byte{
		0: []byte("payload"),
	})
	_, expired, err := db.PruneBlock(t.Context(), 100, pruned)
	require.NoError(t, err)
	require.True(t, expired)
	inventoryCount := func() uint64 {
		txn := db.BlobTxn(false)
		defer txn.Release()
		inv, err := readBlockInventory(rawBlobStore(txn.BlobStore()), txn.Blob())
		require.NoError(t, err)
		return inv.Count
	}
	before := inventoryCount()

	store := &archiveFallbackStore{BlobStore: db.Blob()}
	_, drain := db.SetBlobStore(store)
	drain()
	t.Cleanup(func() {
		_, drain := db.SetBlobStore(store.BlobStore)
		drain()
	})
	_, expired, err = db.PruneBlock(t.Context(), 100, pruned)
	require.NoError(t, err)
	require.False(t, expired, "the archived body is not a local expiry")

	require.Equal(t, before, inventoryCount())
}

// tombstoneBlock runs the history-expiry tombstone path for a test that does
// not need to know whether a retained body was replaced.
func tombstoneBlock(db *Database, txn *Txn, slot uint64, hash []byte) error {
	_, err := db.tombstoneBlockTxn(txn, slot, hash)
	return err
}
