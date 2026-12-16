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
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/gouroboros/cbor"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	BlockInitialIndex uint64 = 1
)

// blockByHashIndexHits and blockByHashIndexMisses track how often
// BlockByHashTxn resolves via the O(1) hash index versus returning a
// hard miss. A non-trivial miss rate on a healthy node is the load-only
// signal that operators can use to justify a hash-index back-fill for
// blocks written before the hash index existed.
var (
	blockByHashIndexHits   atomic.Uint64
	blockByHashIndexMisses atomic.Uint64
)

// RegisterBlockByHashMetrics exposes the block-hash index hit/miss counters
// on the given Prometheus registry. The underlying counters are process-wide
// atomics, so every registry observes the same totals; registering the same
// registry more than once is a no-op. reg.Register is used instead of
// promauto so a registration conflict never panics during Database.New; an
// AlreadyRegisteredError is ignored and any other error is returned.
func RegisterBlockByHashMetrics(reg prometheus.Registerer) error {
	if reg == nil {
		return nil
	}
	collectors := []prometheus.Collector{
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "dingo_database_block_hash_index_hits_total",
			Help: "Total block-hash index lookups resolved via the O(1) fast path",
		}, func() float64 {
			return float64(blockByHashIndexHits.Load())
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "dingo_database_block_hash_index_misses_total",
			Help: "Total block-hash index lookups that were a hard miss (ErrBlockNotFound)",
		}, func() float64 {
			return float64(blockByHashIndexMisses.Load())
		}),
	}
	for _, c := range collectors {
		err := reg.Register(c)
		if err == nil {
			continue
		}
		// A reused registry already exposes these counters. Both the existing
		// and the new collector read the same process-wide atomics, so the
		// registry still observes the correct totals and the duplicate is
		// safe to ignore.
		if _, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); !ok {
			return err
		}
	}
	return nil
}

func (d *Database) BlockCreate(block models.Block, txn *Txn) error {
	return d.blockCreate(block, block.Cbor, txn)
}

// ErrImmutableNotEnabled reports an operation that needs an ImmutableDB state
// record on a database without one.
var ErrImmutableNotEnabled = errors.New("the ImmutableDB is not enabled")

// BlockCreateImmutable stores a block whose body already sits in a chunk file:
// the index, hash index and metadata are written as BlockCreate writes them
// and the body value is the marker for that chunk location. block.Cbor is not
// stored. The chunk bytes must be durable before the transaction commits.
func (d *Database) BlockCreateImmutable(
	block models.Block,
	marker types.ImmutableMarker,
	txn *Txn,
) error {
	if d.immutable == nil {
		return ErrImmutableNotEnabled
	}
	return d.blockCreate(block, marker.Encode(), txn)
}

func (d *Database) blockCreate(
	block models.Block,
	body []byte,
	txn *Txn,
) error {
	owned := false
	if txn == nil {
		txn = d.BlockBlobTxn()
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	if err := txn.holdBlockInventory(); err != nil {
		return err
	}
	blockKey := types.BlockBlobKey(block.Slot, block.Hash)
	retained, err := retainedBlockExists(blob, blobTxn, blockKey)
	if err != nil {
		return err
	}
	// Set index if not provided
	if block.ID == 0 {
		recentBlocks, err := BlocksRecentTxn(txn, 1)
		if err != nil {
			return err
		}
		if len(recentBlocks) > 0 {
			block.ID = recentBlocks[0].ID + 1
		} else {
			block.ID = BlockInitialIndex
		}
	}
	// Use the new SetBlock method
	if err := blob.SetBlock(blobTxn, block.Slot, block.Hash, body, block.ID, block.Type, block.Number, block.PrevHash); err != nil {
		return err
	}
	if !retained {
		if err := addRetainedBlock(blob, txn, block.Slot, block.Hash); err != nil {
			return err
		}
	}
	if owned {
		if err := txn.Commit(); err != nil {
			return err
		}
	}
	return nil
}

// SetGenesisCbor stores synthetic genesis CBOR data without creating a block
// index entry. This allows the CBOR to be retrieved for offset-based UTxO
// extraction while preventing the chain iterator from trying to decode it
// as a real block (which would fail since genesis CBOR is just concatenated
// UTxO data, not a valid block structure).
func (d *Database) SetGenesisCbor(
	slot uint64,
	hash []byte,
	cborData []byte,
	txn *Txn,
) error {
	owned := false
	if txn == nil {
		txn = d.BlockBlobTxn()
		owned = true
		defer txn.Rollback() //nolint:errcheck
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	if err := txn.holdBlockInventory(); err != nil {
		return err
	}
	// Store CBOR data at the block key (allows GetBlock to find it)
	// but don't create an index entry (prevents chain iterator from finding it)
	key := types.BlockBlobKey(slot, hash)
	retained, err := retainedBlockExists(blob, blobTxn, key)
	if err != nil {
		return err
	}
	if err := blob.Set(blobTxn, key, cborData); err != nil {
		return fmt.Errorf("SetGenesisCbor: failed to set block CBOR: %w", err)
	}
	// Also store metadata (required by GetBlock) with ID=0 to indicate genesis
	metadataKey := types.BlockBlobMetadataKey(key)
	tmpMetadata := types.BlockMetadata{
		ID:       0, // Genesis block has no sequential ID
		Type:     0, // Genesis/synthetic block type
		Height:   0,
		PrevHash: nil,
	}
	tmpMetadataBytes, err := cbor.Encode(tmpMetadata)
	if err != nil {
		return err
	}
	if err := blob.Set(blobTxn, metadataKey, tmpMetadataBytes); err != nil {
		return fmt.Errorf(
			"SetGenesisCbor: failed to set block metadata: %w",
			err,
		)
	}
	if !retained {
		if err := addRetainedBlock(blob, txn, slot, hash); err != nil {
			return err
		}
	}
	if owned {
		if err := txn.Commit(); err != nil {
			return fmt.Errorf("SetGenesisCbor: failed to commit txn: %w", err)
		}
		if len(hash) == 32 {
			// Resolve later offset reads from memory instead of adding this key
			// to an older, concurrently open Badger batch transaction's read set.
			var blockHash [32]byte
			copy(blockHash[:], hash)
			d.cborCache.cacheBlockCbor(slot, blockHash, cborData)
		}
	}
	return nil
}

func retainedBlockExists(
	store blob.BlobStore,
	txn types.Txn,
	key []byte,
) (bool, error) {
	raw := rawBlobStore(store)
	if raw == nil {
		return false, types.ErrBlobStoreUnavailable
	}
	_, err := raw.Get(txn, key)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, types.ErrBlobKeyNotFound) ||
		errors.Is(err, types.ErrHistoryExpired) {
		return false, nil
	}
	return false, fmt.Errorf("check existing block for inventory: %w", err)
}

// HasGenesisCbor checks whether genesis CBOR data exists at the expected
// blob key for the given slot and hash. This is used to validate that
// existing chain data matches the current genesis configuration.
func (d *Database) HasGenesisCbor(slot uint64, hash []byte) (bool, error) {
	txn := d.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	blob := txn.BlobStore()
	if blob == nil {
		return false, types.ErrBlobStoreUnavailable
	}
	key := types.BlockBlobKey(slot, hash)
	_, err := rawBlobStore(blob).Get(txn.Blob(), key)
	if errors.Is(err, types.ErrBlobKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// HasAnyGenesisCbor checks whether any genesis CBOR data exists at the
// given slot, regardless of hash. Only ID-zero synthetic records qualify;
// genuine Byron slot-zero blocks do not identify the configured genesis.
func (d *Database) HasAnyGenesisCbor(slot uint64) (bool, error) {
	txn := d.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	blob := txn.BlobStore()
	if blob == nil {
		return false, types.ErrBlobStoreUnavailable
	}
	prefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slot),
	)
	opts := types.BlobIteratorOptions{Prefix: prefix}
	it := blob.NewIterator(txn.Blob(), opts)
	if it == nil {
		return false, errors.New("genesis CBOR iterator unavailable")
	}
	defer it.Close()
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		if item == nil {
			return false, errors.New("genesis CBOR iterator returned a nil item")
		}
		key := item.Key()
		if key == nil {
			return false, errors.New("genesis CBOR iterator returned a nil key")
		}
		// Skip the metadata key
		if strings.HasSuffix(string(key), types.BlockBlobMetadataKeySuffix) {
			continue
		}
		metadata, err := blockMetadataByKey(txn, key)
		if err != nil {
			return false, fmt.Errorf("reading genesis candidate: %w", err)
		}
		if metadata.ID == 0 {
			return true, nil
		}
	}
	return false, it.Err()
}

func BlockDeleteTxn(txn *Txn, block models.Block) error {
	if txn == nil {
		return types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return types.ErrBlobStoreUnavailable
	}
	if txn.db != nil {
		if err := txn.db.CheckImmutableFloor(block.ID); err != nil {
			return err
		}
	}
	if err := txn.holdBlockInventory(); err != nil {
		return err
	}
	if txn.db != nil && txn.db.immutable != nil {
		// The check above reads the in-memory tip, which promotion advances
		// only after its markers commit. The recorded tip commits with the
		// markers, so reading it here closes that window. A truncate lowers
		// it before deleting, so the markers above it stay deletable.
		floor, ok, err := recordedImmutableFloor(blob, blobTxn)
		if err != nil {
			return fmt.Errorf("read immutable state: %w", err)
		}
		if ok && block.ID <= floor {
			return fmt.Errorf(
				"%w: block index %d is at or below immutable tip index %d",
				ErrRollbackBelowImmutableTip, block.ID, floor,
			)
		}
	}
	_, existingErr := rawBlobStore(blob).Get(
		blobTxn, types.BlockBlobKey(block.Slot, block.Hash),
	)
	retained := existingErr == nil
	if existingErr != nil &&
		!errors.Is(existingErr, types.ErrBlobKeyNotFound) &&
		!errors.Is(existingErr, types.ErrHistoryExpired) {
		return fmt.Errorf("check deleted block for inventory: %w", existingErr)
	}
	if err := blob.DeleteBlock(blobTxn, block.Slot, block.Hash, block.ID); err != nil {
		return err
	}
	if txn.db != nil {
		txn.db.retainedBlockRemoved(txn, block.Slot)
	}
	if retained {
		return removeRetainedBlock(blob, txn, block.Slot, block.Hash)
	}
	return nil
}

// tombstoneBlockTxn expires retained block content and updates the maintained
// block inventory in the same blob transaction. It reports whether a retained
// body was replaced: an already expired or absent body, which a wrapping
// store such as an archive proxy can still serve, was counted out of the
// inventory before and is not counted again.
func (d *Database) tombstoneBlockTxn(
	txn *Txn,
	slot uint64,
	hash []byte,
) (bool, error) {
	if txn == nil || txn.Blob() == nil {
		return false, types.ErrNilTxn
	}
	store := txn.BlobStore()
	if store == nil {
		return false, types.ErrBlobStoreUnavailable
	}
	if err := txn.holdBlockInventory(); err != nil {
		return false, err
	}
	existing, existingErr := rawBlobStore(store).Get(
		txn.Blob(), types.BlockBlobKey(slot, hash),
	)
	if existingErr != nil &&
		!errors.Is(existingErr, types.ErrBlobKeyNotFound) &&
		!errors.Is(existingErr, types.ErrHistoryExpired) {
		return false, fmt.Errorf(
			"check tombstoned block for inventory: %w", existingErr,
		)
	}
	// The raw read returns an expiry marker as a value.
	retained := existingErr == nil && !types.IsBlockTombstone(existing)
	if retained && types.IsImmutableMarker(existing) {
		// A promoted body lives in the chunk files; overwriting its marker
		// would orphan those bytes and lose the block.
		return false, fmt.Errorf(
			"%w: block at slot %d is stored in the ImmutableDB",
			ErrRollbackBelowImmutableTip, slot,
		)
	}
	if err := store.TombstoneBlock(txn.Blob(), slot, hash); err != nil {
		return false, err
	}
	if retained {
		return true, removeRetainedBlock(store, txn, slot, hash)
	}
	return false, nil
}

func BlockByPoint(
	ctx context.Context,
	db *Database,
	point ocommon.Point,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = BlockByPointTxn(txn, point)
		return err
	})
	return ret, err
}

// BlockIDByPointLocal returns the locally stored metadata ID for point without
// allowing a blob-store wrapper to fall through to a remote archive. Retained
// tombstones still carry the metadata needed for this lookup.
func BlockIDByPointLocal(
	db *Database,
	point ocommon.Point,
) (uint64, error) {
	txn := db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	return BlockIDByPointLocalTxn(txn, point)
}

// BlockIDByPointLocalTxn is the transaction-scoped form of
// BlockIDByPointLocal. It keeps point validation in the same blob snapshot as
// the caller's other chain reads.
func BlockIDByPointLocalTxn(
	txn *Txn,
	point ocommon.Point,
) (uint64, error) {
	metadata, err := BlockMetadataByPointLocalTxn(txn, point)
	if err != nil {
		return 0, err
	}
	return metadata.ID, nil
}

// BlockIDByPointMetadataTxn returns the metadata ID stored for point by
// reading only the block's metadata key, never its body. A block read pays a
// whole-object GET and a hash check on the s3 and gcs plugins, which a
// membership question does not need. The metadata key survives local history
// expiry and is written and deleted with the block, so its presence answers
// whether the store holds point. Synthetic entries sharing the key layout
// carry ID 0 and are reported as ErrBlockNotFound.
func BlockIDByPointMetadataTxn(
	txn *Txn,
	point ocommon.Point,
) (uint64, error) {
	metadata, err := blockMetadataByKey(
		txn,
		types.BlockBlobKey(point.Slot, point.Hash),
	)
	if err != nil {
		return 0, err
	}
	if metadata.ID == 0 {
		return 0, models.ErrBlockNotFound
	}
	return metadata.ID, nil
}

// BlockMetadataByPointLocalTxn returns retained local metadata for point
// without requiring the block body to remain available.
func BlockMetadataByPointLocalTxn(
	txn *Txn,
	point ocommon.Point,
) (types.BlockMetadata, error) {
	if txn == nil {
		return types.BlockMetadata{}, types.ErrNilTxn
	}
	if txn.Blob() == nil {
		return types.BlockMetadata{}, types.ErrNilTxn
	}
	store := txn.BlobStore()
	if store == nil {
		return types.BlockMetadata{}, types.ErrBlobStoreUnavailable
	}
	var (
		metadata types.BlockMetadata
		err      error
	)
	if reader, ok := store.(blob.LocalBlockReader); ok {
		_, metadata, err = reader.GetBlockLocal(
			txn.Blob(), point.Slot, point.Hash,
		)
	} else {
		_, metadata, err = store.GetBlock(
			txn.Blob(), point.Slot, point.Hash,
		)
	}
	if err != nil && !errors.Is(err, types.ErrHistoryExpired) {
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			return types.BlockMetadata{}, models.ErrBlockNotFound
		}
		return types.BlockMetadata{}, err
	}
	if metadata.ID == 0 && errors.Is(err, types.ErrHistoryExpired) {
		return types.BlockMetadata{}, fmt.Errorf(
			"%w: expired block at slot %d has no local metadata ID",
			models.ErrBlockNotFound,
			point.Slot,
		)
	}
	return metadata, nil
}

// ErrAncestorMissing reports that a block's parent cannot be resolved from the
// local store, so the chain behind it cannot be followed. It deliberately does
// not wrap models.ErrBlockNotFound: callers treat that as "no such block on
// the chain", which a broken link does not establish.
var ErrAncestorMissing = errors.New("ancestor block missing from local store")

// BlockParentPointTxn returns the point of the block that point extends, read
// from point's retained metadata and the hash index without loading either
// block body. Following it from a block walks that block's own chain, which a
// lookup by slot cannot do: the blob store keeps blocks rollback abandoned, so
// the highest block below a slot may belong to another fork.
//
// ok is false when point is the first block this store holds: its metadata
// names no parent, or names one the store never held and nothing lies below
// it (a chain's first block names the genesis hash). Any other unresolvable
// link is ErrAncestorMissing.
func BlockParentPointTxn(
	txn *Txn,
	point ocommon.Point,
) (parent ocommon.Point, ok bool, err error) {
	metadata, err := BlockMetadataByPointLocalTxn(txn, point)
	if err != nil {
		return ocommon.Point{}, false, fmt.Errorf(
			"%w: block at slot %d hash %x: %s",
			ErrAncestorMissing, point.Slot, point.Hash, err.Error(),
		)
	}
	if len(metadata.PrevHash) == 0 {
		return ocommon.Point{}, false, nil
	}
	key, err := txn.BlobStore().Get(
		txn.Blob(), types.BlockHashIndexKey(metadata.PrevHash),
	)
	if err != nil {
		if !errors.Is(err, types.ErrBlobKeyNotFound) {
			return ocommon.Point{}, false, err
		}
		// The probe reads no body, so an expired block below still counts.
		if _, belowErr := RetainedBlockBeforeSlotTxn(
			txn, point.Slot,
		); errors.Is(
			belowErr, models.ErrBlockNotFound,
		) {
			return ocommon.Point{}, false, nil
		} else if belowErr != nil {
			return ocommon.Point{}, false, belowErr
		}
		return ocommon.Point{}, false, fmt.Errorf(
			"%w: parent %x of block at slot %d is not indexed",
			ErrAncestorMissing, metadata.PrevHash, point.Slot,
		)
	}
	slot, hash, err := types.ParseBlockBlobKey(key)
	if err != nil {
		return ocommon.Point{}, false, fmt.Errorf(
			"parent of block at slot %d: %w", point.Slot, err,
		)
	}
	// A parent at or above its child is corruption, and following it would
	// loop rather than walk back.
	if !bytes.Equal(hash, metadata.PrevHash) || slot >= point.Slot {
		return ocommon.Point{}, false, fmt.Errorf(
			"hash index entry for %x names slot %d hash %x, "+
				"not a parent of the block at slot %d",
			metadata.PrevHash, slot, hash, point.Slot,
		)
	}
	return ocommon.Point{Slot: slot, Hash: hash}, true, nil
}

// BlockPointBySlotTxn returns the canonical point at slot without loading
// block CBOR. Retained history-expiry tombstones are valid because their bp
// keys, metadata, and canonical block-index entries remain present.
func BlockPointBySlotTxn(txn *Txn, slot uint64) (ocommon.Point, error) {
	if txn == nil || txn.Blob() == nil {
		return ocommon.Point{}, types.ErrNilTxn
	}
	store := txn.BlobStore()
	if store == nil {
		return ocommon.Point{}, types.ErrBlobStoreUnavailable
	}
	prefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slot),
	)
	it := store.NewIterator(txn.Blob(), types.BlobIteratorOptions{Prefix: prefix})
	if it == nil {
		return ocommon.Point{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	var (
		ret     ocommon.Point
		retID   uint64
		matched bool
	)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		if item == nil {
			continue
		}
		key := item.Key()
		if len(key) != types.BlockBlobKeySize {
			continue
		}
		point, err := BlockBlobKeyToPoint(key)
		if err != nil {
			return ocommon.Point{}, err
		}
		id, err := BlockIDByPointLocalTxn(txn, point)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				continue
			}
			return ocommon.Point{}, err
		}
		if id == 0 {
			continue
		}
		matches, err := canonicalPointForID(txn, point, id)
		if err != nil {
			return ocommon.Point{}, err
		}
		if !matches {
			continue
		}
		if !matched || id > retID {
			ret = point
			retID = id
			matched = true
		}
	}
	if err := it.Err(); err != nil {
		return ocommon.Point{}, err
	}
	if !matched {
		return ocommon.Point{}, models.ErrBlockNotFound
	}
	return ret, nil
}

// CanonicalBlockIdentityAtSlotTxn returns the unique block point and internal
// index ID whose metadata and canonical index entry agree at slot. A resume
// checkpoint stores one processed chain position, so multiple matching points
// are ambiguous rather than a reason to choose one by index order.
func CanonicalBlockIdentityAtSlotTxn(
	ctx context.Context,
	txn *Txn,
	slot uint64,
) (ocommon.Point, uint64, error) {
	ctx = nonNilContext(ctx)
	if err := ctx.Err(); err != nil {
		return ocommon.Point{}, 0, err
	}
	if txn == nil || txn.Blob() == nil {
		return ocommon.Point{}, 0, types.ErrNilTxn
	}
	store := txn.BlobStore()
	if store == nil {
		return ocommon.Point{}, 0, types.ErrBlobStoreUnavailable
	}
	prefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slot),
	)
	it := store.NewIterator(txn.Blob(), types.BlobIteratorOptions{Prefix: prefix})
	if it == nil {
		return ocommon.Point{}, 0, errors.New("blob iterator is nil")
	}
	defer it.Close()
	var (
		ret     ocommon.Point
		retID   uint64
		matched bool
	)
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		if err := ctx.Err(); err != nil {
			return ocommon.Point{}, 0, err
		}
		item := it.Item()
		if item == nil {
			return ocommon.Point{}, 0, errors.New(
				"canonical block identity iterator returned nil item",
			)
		}
		key := item.Key()
		if key == nil {
			return ocommon.Point{}, 0, errors.New(
				"canonical block identity iterator returned nil key",
			)
		}
		if len(key) != types.BlockBlobKeySize {
			if bytes.HasSuffix(key, []byte(types.BlockBlobMetadataKeySuffix)) {
				continue
			}
			return ocommon.Point{}, 0, fmt.Errorf(
				"invalid block key at checkpoint slot %d: %x",
				slot, key,
			)
		}
		point, err := BlockBlobKeyToPoint(key)
		if err != nil {
			return ocommon.Point{}, 0, err
		}
		rawMetadata, err := getBlobContext(
			ctx,
			store,
			txn.Blob(),
			types.BlockBlobMetadataKey(key),
			int64(
				types.BlockMetadataBinaryHeaderLen+
					types.BlockMetadataPrevHashMaxLen,
			),
		)
		if err != nil {
			if errors.Is(err, types.ErrBlobKeyNotFound) {
				continue
			}
			return ocommon.Point{}, 0, err
		}
		metadata, err := types.UnmarshalBlockMetadata(rawMetadata)
		if err != nil {
			return ocommon.Point{}, 0, fmt.Errorf(
				"decoding metadata for checkpoint block key %x: %w",
				key, err,
			)
		}
		if metadata.ID == 0 {
			continue
		}
		indexedKey, err := getBlobContext(
			ctx,
			store,
			txn.Blob(),
			types.BlockBlobIndexKey(metadata.ID),
			int64(types.BlockBlobKeySize),
		)
		if err != nil {
			if errors.Is(err, types.ErrBlobKeyNotFound) {
				continue
			}
			return ocommon.Point{}, 0, err
		}
		if !bytes.Equal(indexedKey, key) {
			continue
		}
		if matched {
			return ocommon.Point{}, 0, fmt.Errorf(
				"multiple canonical block identities at slot %d",
				slot,
			)
		}
		ret, retID, matched = point, metadata.ID, true
	}
	if err := it.Err(); err != nil {
		return ocommon.Point{}, 0, err
	}
	if !matched {
		return ocommon.Point{}, 0, models.ErrBlockNotFound
	}
	return ret, retID, nil
}

// BlockPointAtOrAfterSlotTxn returns the oldest canonical point whose slot is
// at least slot, using only retained keys and metadata. It therefore remains
// usable after local block CBOR expires.
//
// Iteration is forward, which matters on the cloud blob plugins: the s3 and
// gcs stores implement a reverse iterator by listing every key under the
// prefix into a temporary file before the seek runs (listKeysToFile), while a
// forward iterator bounds the same listing server-side with StartAfter /
// StartOffset. A forward seek therefore costs one bounded listing rather than
// a full enumeration of the block keyspace.
//
// The scan length is data dependent -- it steps over any non-canonical block
// stored between slot and the first canonical one -- so it honors ctx, unlike
// BlockPointBySlotTxn whose key prefix pins it to a single slot.
func BlockPointAtOrAfterSlotTxn(
	ctx context.Context,
	txn *Txn,
	slot uint64,
) (ocommon.Point, error) {
	if txn == nil || txn.Blob() == nil {
		return ocommon.Point{}, types.ErrNilTxn
	}
	store := txn.BlobStore()
	if store == nil {
		return ocommon.Point{}, types.ErrBlobStoreUnavailable
	}
	prefix := []byte(types.BlockBlobKeyPrefix)
	it := store.NewIterator(txn.Blob(), types.BlobIteratorOptions{
		Prefix: prefix,
	})
	if it == nil {
		return ocommon.Point{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	seek := slices.Concat(
		prefix,
		types.BlockBlobKeyUint64ToBytes(slot),
	)
	for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
		if err := ctx.Err(); err != nil {
			return ocommon.Point{}, err
		}
		item := it.Item()
		if item == nil {
			continue
		}
		key := item.Key()
		if len(key) != types.BlockBlobKeySize {
			continue
		}
		point, err := BlockBlobKeyToPoint(key)
		if err != nil {
			return ocommon.Point{}, err
		}
		if point.Slot < slot {
			continue
		}
		id, err := BlockIDByPointLocalTxn(txn, point)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				continue
			}
			return ocommon.Point{}, err
		}
		if id == 0 {
			continue
		}
		matches, err := canonicalPointForID(txn, point, id)
		if err != nil {
			return ocommon.Point{}, err
		}
		if matches {
			return point, nil
		}
	}
	if err := it.Err(); err != nil {
		return ocommon.Point{}, err
	}
	return ocommon.Point{}, models.ErrBlockNotFound
}

// BlockPointAtOrBeforeSlotBoundedTxn returns the newest canonical point whose
// slot is at most slot, searching the ordered block index from
// BlockInitialIndex up to highestID. It reads only index entries and the small
// per-block metadata object, never block CBOR, so it remains usable after
// local block CBOR expires.
//
// It takes the bound rather than resolving one because resolving the highest
// indexed block needs a reverse iterator of its own
// (ResolveBlockNumberBoundTxn); a caller holding a chain tip already knows the
// bound as a single key read (BlockIDByPointLocalTxn).
//
// The search is a binary search rather than a reverse scan of the block
// keyspace because slots increase with the internal block index -- the same
// property blockKeyByNumberBoundedTxn relies on for heights -- and because a
// reverse blob iterator lists every key under its prefix on the s3 and gcs
// plugins before the seek runs. A reverse at-or-before lookup on those stores
// therefore costs one full listing of the block keyspace per call, which is
// unbounded work inside an HTTP request; this costs O(log n) key reads on
// every plugin.
func BlockPointAtOrBeforeSlotBoundedTxn(
	txn *Txn,
	slot uint64,
	highestID uint64,
) (ocommon.Point, error) {
	if txn == nil || txn.Blob() == nil {
		return ocommon.Point{}, types.ErrNilTxn
	}
	if txn.BlobStore() == nil {
		return ocommon.Point{}, types.ErrBlobStoreUnavailable
	}
	if highestID < BlockInitialIndex {
		return ocommon.Point{}, models.ErrBlockNotFound
	}
	var (
		best    ocommon.Point
		matched bool
	)
	lo, hi := BlockInitialIndex, highestID
	for lo <= hi {
		mid := lo + (hi-lo)/2
		// At or after mid, not exactly mid: a probe landing in a gap of a
		// sparse (Mithril bootstrap/drain-imported) ID space must seek
		// forward to the next indexed block rather than fail.
		entry, err := blockIndexEntryAtOrAfterTxn(txn, mid)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				hi = mid - 1
				continue
			}
			return ocommon.Point{}, err
		}
		if entry.id > hi {
			hi = mid - 1
			continue
		}
		point, err := BlockBlobKeyToPoint(entry.blockKey)
		if err != nil {
			return ocommon.Point{}, err
		}
		if point.Slot <= slot {
			best, matched = point, true
			// entry.id, not mid+1: the seek forward may have landed above
			// mid, and re-probing (mid, entry.id) only finds it again.
			lo = entry.id + 1
			continue
		}
		hi = mid - 1
	}
	if !matched {
		return ocommon.Point{}, models.ErrBlockNotFound
	}
	return best, nil
}

func canonicalPointForID(txn *Txn, point ocommon.Point, id uint64) (bool, error) {
	if id == 0 {
		return false, nil
	}
	indexed, err := txn.DB().BlockPointByIndex(id, txn)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return false, nil
		}
		return false, err
	}
	return indexed.Slot == point.Slot && bytes.Equal(indexed.Hash, point.Hash), nil
}

func BlockByHash(
	ctx context.Context,
	db *Database,
	hash []byte,
) (models.Block, error) {
	return blockByHash(ctx, db, hash, false)
}

// RetainedBlockByHash is BlockByHash for callers that read only the slot,
// hash, number, type, and previous hash. A block whose body history expiry has
// removed is returned from its retained metadata with an empty Cbor instead of
// failing with types.ErrHistoryExpired. Callers that read the body must use
// BlockByHash.
func RetainedBlockByHash(
	ctx context.Context,
	db *Database,
	hash []byte,
) (models.Block, error) {
	return blockByHash(ctx, db, hash, true)
}

func blockByHash(
	ctx context.Context,
	db *Database,
	hash []byte,
	retained bool,
) (models.Block, error) {
	ctx = nonNilContext(ctx)
	if err := ctx.Err(); err != nil {
		return models.Block{}, err
	}
	var ret models.Block
	// The hash index, metadata and block content all live in the blob store.
	txn := db.BlobTxn(false)
	err := txn.Do(func(txn *Txn) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		ret, err = blockByHashTxn(txn, hash, retained)
		if err != nil {
			return err
		}
		return ctx.Err()
	})
	return ret, err
}

func BlockBySlot(
	ctx context.Context,
	db *Database,
	slot uint64,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = BlockBySlotTxn(txn, slot)
		return err
	})
	return ret, err
}

// BlockNumberBound is the upper bound a block-number search runs against:
// the highest block currently indexed.
//
// It is a value a caller resolves and carries, rather than something each
// lookup rediscovers, because resolving it is the expensive half: it takes
// up to 64 probes into the block-index ("bi") prefix, each one a bounded
// listing on the s3 and gcs blob plugins. A caller resolving more than one
// block number -- the bark archive service answers up to
// DefaultMaxFetchBlockRefs of them per unauthenticated request -- must
// resolve the bound once and reuse it for the whole batch.
type BlockNumberBound struct {
	// HighestID is the internal sequential ID of the highest indexed
	// block, and the top of the ID space a search walks.
	HighestID uint64
	// HighestNumber is the chain block number that block carries. No
	// larger number can resolve.
	HighestNumber uint64
	// Resolved reports that a highest indexed block was found. The zero
	// value is deliberately unresolved rather than "bound of zero": an
	// unresolved bound matches no block number at all, so a caller that
	// forgets to resolve one gets ErrBlockNotFound instead of a search
	// over an empty ID space that quietly reports the same thing for a
	// different reason. An empty chain resolves to the same zero value.
	Resolved bool
	// StaleTailRestarts counts how many times resolving the bound found
	// its highest index entry stale (its block metadata missing or filed
	// under another ID) and had to search again below it. Each restart is
	// a full further round of index probes, so a caller metering storage
	// work charges for them; it is zero for an index with a live tail.
	StaleTailRestarts int
}

// ErrBlockIndexBudget is returned when a reserve callback given to
// ResolveBlockNumberBoundBudgeted or BlockByNumberBoundedBudgeted refuses
// further storage work.
var ErrBlockIndexBudget = errors.New(
	"block index search budget exhausted",
)

// ResolveBlockNumberBoundBudgeted reads the highest indexed block to bound
// block-number searches. It calls reserve before each stale-tail retry and
// stops before that probe with ErrBlockIndexBudget if reserve returns false.
// A nil reserve permits every retry.
func ResolveBlockNumberBoundBudgeted(
	ctx context.Context,
	db *Database,
	reserve func() bool,
) (BlockNumberBound, error) {
	var ret BlockNumberBound
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = resolveBlockNumberBoundTxn(txn, reserve)
		return err
	})
	return ret, err
}

// ResolveBlockNumberBoundTxn resolves the bound within an existing
// transaction. It reads only the ordered block-index entries and the small
// per-block metadata object of the newest one, never block CBOR.
//
// The highest entry is found by bisecting the ID space with forward seeks
// (blockIndexEntryAtOrAfterTxn) rather than by a reverse iteration: the s3
// and gcs reverse iterators list the whole index prefix, so that read cost
// grew with the archive, while a forward seek is one bounded listing. The
// search narrows [lo, hi] around the highest ID, where lo is an ID known to
// be indexed and nothing indexed lies above hi, so it ends after at most 64
// probes for each candidate. Metadata is checked only at the highest candidate;
// a stale tail candidate restarts the search below that ID.
func ResolveBlockNumberBoundTxn(txn *Txn) (BlockNumberBound, error) {
	return resolveBlockNumberBoundTxn(txn, nil)
}

func resolveBlockNumberBoundTxn(
	txn *Txn,
	reserve func() bool,
) (BlockNumberBound, error) {
	if txn == nil {
		return BlockNumberBound{}, types.ErrNilTxn
	}
	upper := uint64(math.MaxUint64)
	restarts := 0
	unresolved := func() BlockNumberBound {
		return BlockNumberBound{StaleTailRestarts: restarts}
	}
	for {
		// Search raw index keys first. Checking liveness while seeking from
		// zero walks every stale entry left below the retained history.
		highest, err := blockIndexSeekTxn(txn, 0, false)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				return unresolved(), nil
			}
			return BlockNumberBound{}, err
		}
		if highest.id > upper {
			return unresolved(), nil
		}
		hi := upper
		for highest.id < hi {
			span := hi - highest.id
			mid := highest.id + span/2 + span%2
			entry, err := blockIndexSeekTxn(txn, mid, false)
			if err != nil || entry.id > upper {
				if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
					return BlockNumberBound{}, err
				}
				hi = mid - 1
				continue
			}
			highest = entry
		}
		metadata, err := blockMetadataByKey(txn, highest.blockKey)
		if err == nil && metadata.ID == highest.id {
			return BlockNumberBound{
				HighestID:         highest.id,
				HighestNumber:     metadata.Height,
				Resolved:          true,
				StaleTailRestarts: restarts,
			}, nil
		}
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return BlockNumberBound{}, err
		}
		if highest.id == 0 {
			return unresolved(), nil
		}
		// Pay for the next round before running it, so a refused
		// reservation stops the search instead of being noticed after.
		if reserve != nil && !reserve() {
			return BlockNumberBound{}, ErrBlockIndexBudget
		}
		upper = highest.id - 1
		restarts++
	}
}

// BlockByNumber resolves the block carrying the given chain block number
// (height). Block numbers are not indexed in the blob store -- only slot,
// hash, and the internal sequential ID are -- so this binary-searches the
// internal-ID space that block numbers increase with, bounded above by the
// highest indexed block. Shared numbers resolve to the earliest indexed
// match. A number no block carries returns
// models.ErrBlockNotFound, so a caller can tell a genuine miss from a
// storage failure.
//
// This resolves the bound itself and is therefore a single-lookup call.
// Resolve a BlockNumberBound once and use BlockByNumberBoundedBudgeted when
// answering more than one number with an independent transaction per lookup.
//
// database/lifecycle.ResolveTargetByNumber keeps its own tip-bounded
// search rather than calling this: a truncate target must not resolve past
// the persisted tip, while a read should serve any block the blob store
// actually holds.
func BlockByNumber(
	ctx context.Context,
	db *Database,
	number uint64,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = BlockByNumberTxn(txn, number)
		return err
	})
	return ret, err
}

func BlockByNumberTxn(txn *Txn, number uint64) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	bound, err := ResolveBlockNumberBoundTxn(txn)
	if err != nil {
		return models.Block{}, err
	}
	return BlockByNumberBoundedTxn(txn, number, bound)
}

func BlockByNumberBoundedTxn(
	txn *Txn,
	number uint64,
	bound BlockNumberBound,
) (models.Block, error) {
	return blockByNumberBoundedTxn(txn, number, bound, nil)
}

// BlockNumberBoundaryTxn resolves an inclusive chain-number boundary within
// bound. A lower boundary selects the first indexed block numbered at least
// number; an upper boundary selects the last numbered at most number. Equal
// numbers (Byron EBBs) and sparse internal IDs are supported. Search probes
// read metadata only; the selected block body is fetched once.
func BlockNumberBoundaryTxn(
	ctx context.Context,
	txn *Txn,
	number uint64,
	bound BlockNumberBound,
	lower bool,
) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	if !bound.Resolved {
		return models.Block{}, models.ErrBlockNotFound
	}
	lo, hi := BlockInitialIndex, bound.HighestID
	var result []byte
	found := false
	for lo <= hi {
		if err := ctx.Err(); err != nil {
			return models.Block{}, err
		}
		mid := lo + (hi-lo)/2
		block, err := blockIndexSeekTxn(txn, mid, true)
		if cancelErr := ctx.Err(); cancelErr != nil {
			return models.Block{}, cancelErr
		}
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return models.Block{}, err
		}
		if errors.Is(err, models.ErrBlockNotFound) || block.id > hi {
			hi = mid - 1
			continue
		}
		if lower && block.number >= number {
			result, found = block.blockKey, true
			hi = mid - 1
		} else if !lower && block.number <= number {
			result, found = block.blockKey, true
			if block.id == math.MaxUint64 {
				break
			}
			lo = block.id + 1
		} else if lower {
			if block.id == math.MaxUint64 {
				break
			}
			lo = block.id + 1
		} else {
			hi = mid - 1
		}
	}
	if !found {
		return models.Block{}, models.ErrBlockNotFound
	}
	return blockByKey(txn, result)
}

// BlockByNumberBoundedBudgeted looks up a block number against a previously
// resolved bound. It calls reserve before probing past each stale index entry
// and stops with ErrBlockIndexBudget if reserve returns false. A nil reserve
// permits every probe.
func BlockByNumberBoundedBudgeted(
	ctx context.Context,
	db *Database,
	number uint64,
	bound BlockNumberBound,
	reserve func() bool,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = blockByNumberBoundedTxn(txn, number, bound, reserve)
		return err
	})
	return ret, err
}

func blockByNumberBoundedTxn(
	txn *Txn,
	number uint64,
	bound BlockNumberBound,
	reserve func() bool,
) (models.Block, error) {
	blockKey, err := blockKeyByNumberBoundedTxn(txn, number, bound, reserve)
	if err != nil {
		return models.Block{}, err
	}
	return blockByKey(txn, blockKey)
}

// blockKeyByNumberBoundedTxn binary-searches the block-index space for the
// block carrying number and returns its blob key.
//
// Probes read the ordered index entries and the small per-block metadata
// object, never the block CBOR: a probe only needs the block's ID and
// height to decide which way to move, and blockByKey would download the
// whole block object from cloud storage to answer that. Only the one
// matching block is read in full, by the caller.
func blockKeyByNumberBoundedTxn(
	txn *Txn,
	number uint64,
	bound BlockNumberBound,
	reserve func() bool,
) ([]byte, error) {
	if txn == nil {
		return nil, types.ErrNilTxn
	}
	// An unresolved bound, an empty chain, or a number past the highest one
	// stored cannot match: block numbers increase with the internal ID the
	// search walks.
	if !bound.Resolved || number > bound.HighestNumber {
		return nil, models.ErrBlockNotFound
	}
	lo, hi := BlockInitialIndex, bound.HighestID
	var firstMatch []byte
	for lo <= hi {
		mid := lo + (hi-lo)/2
		// At or after mid, not exactly mid: a probe landing in a gap of a
		// sparse (Mithril bootstrap/drain-imported) ID space must seek
		// forward to the next indexed block rather than fail, and a
		// fallback that merely lowered hi would never find a target above
		// the gap.
		entry, err := blockIndexSeekMeteredTxn(txn, mid, true, reserve)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				hi = mid - 1
				continue
			}
			return nil, err
		}
		if entry.id > hi {
			hi = mid - 1
			continue
		}
		switch {
		case entry.number == number:
			// Byron EBBs can share a consensus number with a prior
			// block. Keep searching left for the earliest indexed match.
			firstMatch = entry.blockKey
			hi = mid - 1
		case entry.number < number:
			// entry.id, not mid+1: the seek forward may have landed above
			// mid, and re-probing (mid, entry.id) only finds it again.
			lo = entry.id + 1
		default:
			hi = mid - 1
		}
	}
	if firstMatch != nil {
		return firstMatch, nil
	}
	return nil, models.ErrBlockNotFound
}

// blockIndexEntry is one ordered block-index entry, resolved far enough to
// navigate by without reading the block itself.
type blockIndexEntry struct {
	id       uint64
	number   uint64
	blockKey []byte
}

// blockIndexEntryAtOrAfterTxn returns the first block-index entry whose
// chain index is greater than or equal to blockIndex. It is the
// CBOR-free counterpart of Database.BlockAtOrAfterIndex and applies the
// same staleness rules: an entry whose block is gone, or whose block is
// filed under a different ID than the entry, is skipped.
func blockIndexEntryAtOrAfterTxn(
	txn *Txn,
	blockIndex uint64,
) (blockIndexEntry, error) {
	return blockIndexSeekTxn(txn, blockIndex, true)
}

func blockIndexSeekTxn(txn *Txn, blockIndex uint64, validate bool) (blockIndexEntry, error) {
	return blockIndexSeekMeteredTxn(txn, blockIndex, validate, nil)
}

// blockIndexSeekMeteredTxn is blockIndexSeekTxn that calls reserve before
// examining each entry after a stale one it skipped, since every skip cost a
// metadata read the caller has not paid for. A refusal returns
// ErrBlockIndexBudget.
func blockIndexSeekMeteredTxn(
	txn *Txn,
	blockIndex uint64,
	validate bool,
	reserve func() bool,
) (blockIndexEntry, error) {
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return blockIndexEntry{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return blockIndexEntry{}, types.ErrBlobStoreUnavailable
	}
	prefix := []byte(types.BlockBlobIndexKeyPrefix)
	it := blob.NewIterator(
		blobTxn,
		types.BlobIteratorOptions{Prefix: prefix},
	)
	if it == nil {
		return blockIndexEntry{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	it.Seek(types.BlockBlobIndexKey(blockIndex))
	for it.ValidForPrefix(prefix) {
		item := it.Item()
		if item == nil {
			it.Next()
			continue
		}
		indexKey := item.Key()
		if indexKey == nil {
			it.Next()
			continue
		}
		blockKey, err := item.ValueCopy(nil)
		if err != nil {
			return blockIndexEntry{}, err
		}
		if !validate {
			if len(indexKey) != len(prefix)+8 {
				return blockIndexEntry{}, fmt.Errorf("invalid block index key: %x", indexKey)
			}
			return blockIndexEntry{id: binary.BigEndian.Uint64(indexKey[len(prefix):]), blockKey: blockKey}, nil
		}
		metadata, err := blockMetadataByKey(txn, blockKey)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				if reserve != nil && !reserve() {
					return blockIndexEntry{}, ErrBlockIndexBudget
				}
				it.Next()
				continue
			}
			return blockIndexEntry{}, err
		}
		if !bytes.Equal(indexKey, types.BlockBlobIndexKey(metadata.ID)) {
			if reserve != nil && !reserve() {
				return blockIndexEntry{}, ErrBlockIndexBudget
			}
			it.Next()
			continue
		}
		return blockIndexEntry{
			id:       metadata.ID,
			number:   metadata.Height,
			blockKey: blockKey,
		}, nil
	}
	if err := it.Err(); err != nil {
		return blockIndexEntry{}, err
	}
	return blockIndexEntry{}, models.ErrBlockNotFound
}

// blockMetadataByKey reads the metadata object stored alongside a block
// without downloading the block CBOR. The two live at separate blob keys
// in every plugin, so a caller that needs only a block's ID, height, type,
// or previous hash can read a few dozen bytes instead of a whole block
// object. A tombstoned block still has its metadata, so this also answers
// for history that has expired locally.
//
// The value is decoded with types.UnmarshalBlockMetadata rather than as
// CBOR: badger writes a compact binary encoding instead when compact block
// metadata is enabled, so which encoding is at the key depends on how the
// node that wrote the block was configured.
func blockMetadataByKey(
	txn *Txn,
	blockKey []byte,
) (types.BlockMetadata, error) {
	if txn == nil {
		return types.BlockMetadata{}, types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return types.BlockMetadata{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return types.BlockMetadata{}, types.ErrBlobStoreUnavailable
	}
	raw, err := blob.Get(blobTxn, types.BlockBlobMetadataKey(blockKey))
	if err != nil {
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			return types.BlockMetadata{}, models.ErrBlockNotFound
		}
		return types.BlockMetadata{}, err
	}
	metadata, err := types.UnmarshalBlockMetadata(raw)
	if err != nil {
		return types.BlockMetadata{}, fmt.Errorf(
			"decoding metadata for block key %x: %w",
			blockKey,
			err,
		)
	}
	return metadata, nil
}

func BlockURL(
	ctx context.Context,
	db *Database,
	point ocommon.Point,
) (types.SignedURL, types.BlockMetadata, error) {
	var (
		ret      types.SignedURL
		metadata types.BlockMetadata
	)

	txn := db.BlobTxn(false)
	if txn == nil {
		return types.SignedURL{}, types.BlockMetadata{}, types.ErrNilTxn
	}

	err := txn.Do(func(txn *Txn) error {
		var err error
		if txn == nil {
			return types.ErrNilTxn
		}

		blob := txn.BlobStore()
		if blob == nil {
			return types.ErrBlobStoreUnavailable
		}

		ret, metadata, err = blob.GetBlockURL(ctx, txn.Blob(), point)
		return err
	})
	if err != nil {
		return types.SignedURL{}, types.BlockMetadata{},
			fmt.Errorf("failed getting block url: %w", err)
	}

	return ret, metadata, nil
}

func blockByKey(txn *Txn, blockKey []byte) (models.Block, error) {
	return readBlockByKey(txn, blockKey, false)
}

// retainedBlockByKey is blockByKey for callers that read only the slot, hash,
// number, type, and previous hash. A block whose body history expiry has
// removed is returned from its retained metadata with an empty Cbor instead of
// failing with types.ErrHistoryExpired. An expired synthetic blob keeps its ID
// 0, so callers skip it as they skip an unexpired one; an expired entry whose
// metadata is missing still fails, since nothing identifies it. It reads local
// data only, so an archive proxy is never asked for a body the caller will not
// use.
func retainedBlockByKey(txn *Txn, blockKey []byte) (models.Block, error) {
	return readBlockByKey(txn, blockKey, true)
}

// syntheticBlockMetadataExists reports whether blockKey has a stored metadata
// entry with ID 0, which SetGenesisCbor writes for a synthetic blob. A real
// block's metadata always carries its block index, which is never 0.
func syntheticBlockMetadataExists(
	store blob.BlobStore,
	txn *Txn,
	blockKey []byte,
) (bool, error) {
	raw, err := store.Get(txn.Blob(), types.BlockBlobMetadataKey(blockKey))
	if err != nil {
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("read block metadata: %w", err)
	}
	var metadata types.BlockMetadata
	if _, err := cbor.Decode(raw, &metadata); err != nil {
		return false, fmt.Errorf("decode block metadata: %w", err)
	}
	return metadata.ID == 0, nil
}

func readBlockByKey(
	txn *Txn,
	blockKey []byte,
	retained bool,
) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	if txn.Blob() == nil {
		return models.Block{}, types.ErrNilTxn
	}
	point, err := BlockBlobKeyToPoint(blockKey)
	if err != nil {
		return models.Block{}, fmt.Errorf(
			"parsing block key: %w", err,
		)
	}
	store := txn.BlobStore()
	if store == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	var (
		cborData []byte
		metadata types.BlockMetadata
	)
	if reader, ok := store.(blob.LocalBlockReader); ok && retained {
		cborData, metadata, err = reader.GetBlockLocal(
			txn.Blob(), point.Slot, point.Hash,
		)
	} else {
		cborData, metadata, err = store.GetBlock(
			txn.Blob(), point.Slot, point.Hash,
		)
	}
	if err != nil {
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			return models.Block{}, models.ErrBlockNotFound
		}
		if !retained || !errors.Is(err, types.ErrHistoryExpired) {
			return models.Block{}, err
		}
		if metadata.ID == 0 {
			// A synthetic blob stores metadata with ID 0; a tombstone whose
			// metadata is missing reads back the same zero metadata.
			synthetic, mdErr := syntheticBlockMetadataExists(
				store, txn, blockKey,
			)
			if mdErr != nil {
				return models.Block{}, mdErr
			}
			if !synthetic {
				return models.Block{}, err
			}
		}
		cborData = nil
	}
	ret := models.Block{
		Slot:     point.Slot,
		Hash:     point.Hash,
		Cbor:     cborData,
		ID:       metadata.ID,
		Type:     metadata.Type,
		Number:   metadata.Height,
		PrevHash: metadata.PrevHash,
	}
	return ret, nil
}

func BlockByPointTxn(txn *Txn, point ocommon.Point) (models.Block, error) {
	key := types.BlockBlobKey(point.Slot, point.Hash)
	return blockByKey(txn, key)
}

func BlockByHashTxn(txn *Txn, hash []byte) (models.Block, error) {
	return blockByHashTxn(txn, hash, false)
}

func blockByHashTxn(
	txn *Txn,
	hash []byte,
	retained bool,
) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	// O(1) hash-index lookup. The index has been written for every block
	// since the hash index was added, so a miss on a healthy DB means either
	// (a) the hash is genuinely unknown (the common fork-resolution case, peer
	// probes an ancestor we have not seen) or (b) the block pre-dates the index
	// and needs a back-fill. Treating both as ErrBlockNotFound keeps the path
	// allocation-free; the previous iterator fallback ran a full block- blob
	// prefix scan per probe and was the second largest CPU consumer during
	// catch-up.
	hashIndexKey := types.BlockHashIndexKey(hash)
	blockKey, err := blob.Get(blobTxn, hashIndexKey)
	if err == nil && len(blockKey) > 0 {
		block, err := readBlockByKey(txn, blockKey, retained)
		if err != nil {
			return models.Block{}, err
		}
		blockByHashIndexHits.Add(1)
		return block, nil
	}
	if err == nil && len(blockKey) == 0 {
		// Empty value at a present hash-index entry is local DB corruption,
		// not a soft miss. Surface a descriptive error so the operator sees
		// the problem rather than retrying on another peer.
		return models.Block{}, fmt.Errorf(
			"empty block hash index entry for %s",
			hex.EncodeToString(hash),
		)
	}
	if err != nil && !errors.Is(err, types.ErrBlobKeyNotFound) {
		// Surface real backend errors (I/O, closed DB) instead of folding
		// them into ErrBlockNotFound.
		return models.Block{}, err
	}
	blockByHashIndexMisses.Add(1)
	// Index miss is a hard miss. Per-peer chainsync /
	// intersect-point callers should fall back to PeerHeaderLookupFunc
	// rather than scan the bp prefix on every miss; legacy blocks
	// predating the hash index need an offline backfill.
	return models.Block{}, models.ErrBlockNotFound
}

// IsCanonicalBlock reports whether the block is the primary-chain entry at its
// own index. A block the database no longer stores, as after a rollback that
// deleted it, is not canonical, and neither is a stored block with no index
// entry. It reads retained metadata only, so a canonical block whose body
// history expiry removed is still reported canonical.
func IsCanonicalBlock(
	ctx context.Context,
	db *Database,
	hash []byte,
) (bool, error) {
	blk, err := RetainedBlockByHash(ctx, db, hash)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	point, err := db.BlockPointByIndex(blk.ID, nil)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read block index entry: %w", err)
	}
	return point.Slot == blk.Slot && bytes.Equal(point.Hash, hash), nil
}

func BlockBySlotTxn(txn *Txn, slot uint64) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	slotPrefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slot),
	)
	iterOpts := types.BlobIteratorOptions{
		Prefix: slotPrefix,
	}
	it := blob.NewIterator(blobTxn, iterOpts)
	if it == nil {
		return models.Block{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	var ret models.Block
	found := false
	for it.Seek(slotPrefix); it.ValidForPrefix(slotPrefix); it.Next() {
		item := it.Item()
		if item == nil {
			continue
		}
		k := item.Key()
		if k == nil {
			continue
		}
		if strings.HasSuffix(string(k), types.BlockBlobMetadataKeySuffix) {
			continue
		}
		block, err := blockByKey(txn, k)
		if err != nil {
			return models.Block{}, err
		}
		if block.Slot != slot {
			continue
		}
		indexedBlock, err := txn.DB().BlockByIndex(block.ID, txn)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				continue
			}
			return models.Block{}, err
		}
		if indexedBlock.Slot != block.Slot ||
			!bytes.Equal(indexedBlock.Hash, block.Hash) {
			continue
		}
		if !found || block.ID > ret.ID {
			ret = block
			found = true
		}
	}
	if err := it.Err(); err != nil {
		return models.Block{}, err
	}
	if !found {
		return models.Block{}, models.ErrBlockNotFound
	}
	return ret, nil
}

func (d *Database) blockKeyByIndex(
	blockIndex uint64,
	txn *Txn,
) ([]byte, error) {
	indexKey := types.BlockBlobIndexKey(blockIndex)
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return nil, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return nil, types.ErrBlobStoreUnavailable
	}
	val, err := blob.Get(blobTxn, indexKey)
	if err != nil {
		if errors.Is(err, types.ErrBlobKeyNotFound) {
			return nil, models.ErrBlockNotFound
		}
		return nil, err
	}
	return val, nil
}

// BlockPointByIndex returns the point encoded in the current block-index
// entry without loading the referenced block CBOR or metadata. It is intended
// for primary-chain membership checks that need only the canonical slot and
// hash at an internal block index.
func (d *Database) BlockPointByIndex(
	blockIndex uint64,
	txn *Txn,
) (ocommon.Point, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	blockKey, err := d.blockKeyByIndex(blockIndex, txn)
	if err != nil {
		return ocommon.Point{}, err
	}
	point, err := BlockBlobKeyToPoint(blockKey)
	if err != nil {
		return ocommon.Point{}, fmt.Errorf(
			"parsing block index %d value: %w",
			blockIndex,
			err,
		)
	}
	return point, nil
}

// BlockPointAtOrAfterIndex returns the internal index and point of the first
// block-index entry at or after blockIndex without reading any block body, so
// sparse imported chains cost one seek rather than one lookup per missing
// index. It returns models.ErrBlockNotFound when no entry remains.
func (d *Database) BlockPointAtOrAfterIndex(
	blockIndex uint64,
	txn *Txn,
) (uint64, ocommon.Point, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	entry, err := blockIndexEntryAtOrAfterTxn(txn, blockIndex)
	if err != nil {
		return 0, ocommon.Point{}, err
	}
	point, err := BlockBlobKeyToPoint(entry.blockKey)
	if err != nil {
		return 0, ocommon.Point{}, fmt.Errorf(
			"parsing block index %d value: %w",
			entry.id,
			err,
		)
	}
	return entry.id, point, nil
}

// BlockPointAtOrBeforeIndex returns the internal index and point of the last
// block-index entry at or before blockIndex without reading any block body.
// It binary-searches forward seeks, as BlockAtOrBeforeIndex does. It returns
// models.ErrBlockNotFound when no entry exists at or before blockIndex.
func (d *Database) BlockPointAtOrBeforeIndex(
	ctx context.Context,
	blockIndex uint64,
	txn *Txn,
) (uint64, ocommon.Point, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	low := uint64(BlockInitialIndex)
	high := blockIndex
	var (
		found bool
		id    uint64
		point ocommon.Point
	)
	for low <= high {
		if err := ctx.Err(); err != nil {
			return 0, ocommon.Point{}, err
		}
		mid := low + (high-low)/2
		entryID, entryPoint, err := d.BlockPointAtOrAfterIndex(mid, txn)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return 0, ocommon.Point{}, err
		}
		if err == nil && entryID <= blockIndex {
			id, point, found = entryID, entryPoint, true
			if entryID == blockIndex || entryID == math.MaxUint64 {
				break
			}
			low = entryID + 1
			continue
		}
		if mid == 0 {
			break
		}
		high = mid - 1
	}
	if !found {
		return 0, ocommon.Point{}, models.ErrBlockNotFound
	}
	return id, point, nil
}

func (d *Database) BlockByIndex(
	blockIndex uint64,
	txn *Txn,
) (models.Block, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	blockKey, err := d.blockKeyByIndex(blockIndex, txn)
	if err != nil {
		return models.Block{}, err
	}
	return blockByKey(txn, blockKey)
}

// RetainedBlockByIndex is BlockByIndex for callers that read only the slot,
// hash, number, type, and previous hash: a block whose body history expiry has
// removed is returned from its retained metadata with an empty Cbor.
func (d *Database) RetainedBlockByIndex(
	blockIndex uint64,
	txn *Txn,
) (models.Block, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	blockKey, err := d.blockKeyByIndex(blockIndex, txn)
	if err != nil {
		return models.Block{}, err
	}
	return retainedBlockByKey(txn, blockKey)
}

// BlockAtOrAfterIndex returns the first block whose chain index is greater
// than or equal to blockIndex. It seeks the ordered block-index keys so sparse
// imported chains do not require one lookup and transaction per missing index.
func (d *Database) BlockAtOrAfterIndex(
	blockIndex uint64,
	txn *Txn,
) (models.Block, error) {
	if txn == nil {
		txn = d.BlobTxn(false)
		defer txn.Rollback() //nolint:errcheck
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	prefix := []byte(types.BlockBlobIndexKeyPrefix)
	it := blob.NewIterator(
		blobTxn,
		types.BlobIteratorOptions{Prefix: prefix},
	)
	if it == nil {
		return models.Block{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	it.Seek(types.BlockBlobIndexKey(blockIndex))
	for it.ValidForPrefix(prefix) {
		item := it.Item()
		if item == nil {
			it.Next()
			continue
		}
		indexKey := item.Key()
		if indexKey == nil {
			it.Next()
			continue
		}
		blockKey, err := item.ValueCopy(nil)
		if err != nil {
			return models.Block{}, err
		}
		block, err := blockByKey(txn, blockKey)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				it.Next()
				continue
			}
			return models.Block{}, err
		}
		// The index value is an indirection to the block blob. A stale
		// mapping may still resolve successfully but point at a block from
		// an older index. Only accept the block when its metadata ID matches
		// the ordered index key currently being visited.
		if !bytes.Equal(indexKey, types.BlockBlobIndexKey(block.ID)) {
			it.Next()
			continue
		}
		return block, nil
	}
	if err := it.Err(); err != nil {
		return models.Block{}, err
	}
	return models.Block{}, models.ErrBlockNotFound
}

// BlockAtOrBeforeIndex returns the last indexed block at or before blockIndex.
// It binary-searches forward index seeks so object-store backends do not need
// to enumerate the entire block index for a reverse seek.
func (d *Database) BlockAtOrBeforeIndex(
	ctx context.Context,
	blockIndex uint64,
	txn *Txn,
) (models.Block, error) {
	if txn == nil {
		txn = d.Transaction(ctx, false)
		defer txn.Rollback() //nolint:errcheck
	}
	if err := ctx.Err(); err != nil {
		return models.Block{}, err
	}
	block, err := d.BlockByIndex(blockIndex, txn)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return models.Block{}, ctxErr
	}
	if err == nil {
		return block, nil
	}
	if !errors.Is(err, models.ErrBlockNotFound) {
		return models.Block{}, err
	}

	low := BlockInitialIndex
	high := blockIndex
	found := false
	var previous models.Block
	for low <= high {
		if err := ctx.Err(); err != nil {
			return models.Block{}, err
		}
		mid := low + (high-low)/2
		candidate, err := d.BlockAtOrAfterIndex(mid, txn)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return models.Block{}, ctxErr
		}
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return models.Block{}, err
		}
		if err == nil && candidate.ID <= blockIndex {
			previous = candidate
			found = true
			if candidate.ID == blockIndex {
				return candidate, nil
			}
			low = mid + 1
			continue
		}
		if mid == 0 {
			break
		}
		high = mid - 1
	}
	if !found {
		return models.Block{}, models.ErrBlockNotFound
	}
	return previous, nil
}

func BlocksRecent(
	ctx context.Context,
	db *Database,
	count int,
) ([]models.Block, error) {
	var ret []models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = BlocksRecentTxn(txn, count)
		return err
	})
	return ret, err
}

// BlocksRecentTxn returns the N most recent blocks; keep txn valid until results are consumed.
func BlocksRecentTxn(txn *Txn, count int) ([]models.Block, error) {
	if txn == nil {
		return nil, types.ErrNilTxn
	}
	ret := make([]models.Block, 0, count)
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return ret, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return ret, types.ErrBlobStoreUnavailable
	}
	iterOpts := types.BlobIteratorOptions{
		Reverse: true,
		Prefix:  []byte(types.BlockBlobIndexKeyPrefix),
	}
	it := blob.NewIterator(blobTxn, iterOpts)
	if it == nil {
		return ret, errors.New("blob iterator is nil")
	}
	defer it.Close()
	var foundCount int
	// Generate our seek key
	// We use our block index key prefix and append 0xFF to get a key that should be
	// after any legitimate key. This should leave our most recent block as the next
	// item when doing reverse iteration
	tmpPrefix := append([]byte(types.BlockBlobIndexKeyPrefix), 0xff)
	var blockKey []byte
	var err error
	var tmpBlock models.Block
	for it.Seek(tmpPrefix); it.ValidForPrefix([]byte(types.BlockBlobIndexKeyPrefix)); it.Next() {
		item := it.Item()
		if item == nil {
			continue
		}
		blockKey, err = item.ValueCopy(nil)
		if err != nil {
			return ret, err
		}
		tmpBlock, err = blockByKey(txn, blockKey)
		if err != nil {
			return ret, err
		}
		ret = append(ret, tmpBlock)
		foundCount++
		if foundCount >= count {
			break
		}
	}
	if err := it.Err(); err != nil {
		return ret, err
	}
	return ret, nil
}

func BlockBeforeSlot(
	ctx context.Context,
	db *Database,
	slotNumber uint64,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = BlockBeforeSlotTxn(txn, slotNumber)
		return err
	})
	return ret, err
}

func BlockBeforeSlotTxn(txn *Txn, slotNumber uint64) (models.Block, error) {
	return blockBeforeSlotTxn(txn, slotNumber, false)
}

// RetainedBlockBeforeSlot is BlockBeforeSlot for callers that read only the
// slot, hash, number, type, and previous hash. A block whose body history
// expiry has removed is returned from its retained metadata with an empty Cbor
// instead of failing with types.ErrHistoryExpired. Callers that read the body
// must use BlockBeforeSlot.
func RetainedBlockBeforeSlot(
	ctx context.Context,
	db *Database,
	slotNumber uint64,
) (models.Block, error) {
	var ret models.Block
	txn := db.Transaction(ctx, false)
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = RetainedBlockBeforeSlotTxn(txn, slotNumber)
		return err
	})
	return ret, err
}

// RetainedBlockBeforeSlotTxn is RetainedBlockBeforeSlot inside the caller's
// transaction.
func RetainedBlockBeforeSlotTxn(
	txn *Txn,
	slotNumber uint64,
) (models.Block, error) {
	return blockBeforeSlotTxn(txn, slotNumber, true)
}

func blockBeforeSlotTxn(
	txn *Txn,
	slotNumber uint64,
	retained bool,
) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	iterOpts := types.BlobIteratorOptions{
		Reverse: true,
		Prefix:  []byte(types.BlockBlobKeyPrefix),
	}
	it := blob.NewIterator(blobTxn, iterOpts)
	if it == nil {
		return models.Block{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	keyPrefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slotNumber),
	)
	for it.Seek(keyPrefix); it.Valid(); it.Next() {
		// Skip if we get a key matching the input slot number
		if it.ValidForPrefix(keyPrefix) {
			continue
		}
		// Check for end of block keys
		if !it.ValidForPrefix([]byte(types.BlockBlobKeyPrefix)) {
			return models.Block{}, models.ErrBlockNotFound
		}
		item := it.Item()
		if item == nil {
			continue
		}
		k := item.Key()
		if k == nil {
			continue
		}
		// Skip the metadata key
		if strings.HasSuffix(string(k), types.BlockBlobMetadataKeySuffix) {
			continue
		}
		var blk models.Block
		var blkErr error
		if retained {
			blk, blkErr = retainedBlockByKey(txn, k)
		} else {
			blk, blkErr = blockByKey(txn, k)
		}
		if blkErr != nil {
			return models.Block{}, blkErr
		}
		// Skip synthetic blobs. Genesis CBOR and Leios endorser blocks are
		// persisted at block-blob keys via SetGenesisCbor with ID=0 and no
		// chain index entry; they are not ranking blocks. Returning one here
		// would feed callers (epoch-nonce labNonce/candidate computation,
		// chain reconciliation) a non-ranking blob whose hash is not on the
		// chain. Older PrevHash-based lab lookup also collapsed this case to
		// an empty lab. Real blocks created via BlockCreate always have ID >=
		// BlockInitialIndex.
		if blk.ID == 0 {
			continue
		}
		return blk, nil
	}
	if err := it.Err(); err != nil {
		return models.Block{}, err
	}
	return models.Block{}, models.ErrBlockNotFound
}

// FirstBlockAtOrAfterSlot returns the lowest-slot ranking block whose slot is
// at or above slotNumber, or models.ErrBlockNotFound when there is none.
func FirstBlockAtOrAfterSlot(
	ctx context.Context,
	db *Database,
	slotNumber uint64,
) (models.Block, error) {
	txn := db.Transaction(ctx, false)
	var ret models.Block
	err := txn.Do(func(txn *Txn) error {
		var err error
		ret, err = FirstBlockAtOrAfterSlotTxn(txn, slotNumber)
		return err
	})
	return ret, err
}

// FirstBlockAtOrAfterSlotTxn is FirstBlockAtOrAfterSlot inside the caller's
// transaction, so the read sees that transaction's snapshot.
func FirstBlockAtOrAfterSlotTxn(
	txn *Txn,
	slotNumber uint64,
) (models.Block, error) {
	return firstBlockAtOrAfterSlotTxn(txn, slotNumber, false)
}

// RetainedFirstBlockAtOrAfterSlotTxn is FirstBlockAtOrAfterSlotTxn for callers
// that read only the slot, hash, number, type, and previous hash. A block whose
// body history expiry has removed is returned from its retained metadata with
// an empty Cbor instead of failing with types.ErrHistoryExpired, so the answer
// is the one a node that keeps every body gives. A tombstoned synthetic blob is
// skipped as an unexpired one is; a tombstone whose metadata is missing still
// fails. Callers that read the body must use FirstBlockAtOrAfterSlotTxn.
func RetainedFirstBlockAtOrAfterSlotTxn(
	txn *Txn,
	slotNumber uint64,
) (models.Block, error) {
	return firstBlockAtOrAfterSlotTxn(txn, slotNumber, true)
}

func firstBlockAtOrAfterSlotTxn(
	txn *Txn,
	slotNumber uint64,
	retained bool,
) (models.Block, error) {
	if txn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return models.Block{}, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return models.Block{}, types.ErrBlobStoreUnavailable
	}
	prefix := []byte(types.BlockBlobKeyPrefix)
	it := blob.NewIterator(blobTxn, types.BlobIteratorOptions{Prefix: prefix})
	if it == nil {
		return models.Block{}, errors.New("blob iterator is nil")
	}
	defer it.Close()
	seek := slices.Concat(
		prefix, types.BlockBlobKeyUint64ToBytes(slotNumber),
	)
	for it.Seek(seek); it.ValidForPrefix(prefix); it.Next() {
		item := it.Item()
		if item == nil {
			continue
		}
		k := item.Key()
		if k == nil ||
			strings.HasSuffix(string(k), types.BlockBlobMetadataKeySuffix) {
			continue
		}
		var blk models.Block
		var err error
		if retained {
			blk, err = retainedBlockByKey(txn, k)
		} else {
			blk, err = blockByKey(txn, k)
		}
		if err != nil {
			return models.Block{}, err
		}
		// Synthetic blobs (genesis CBOR, Leios endorser blocks) carry
		// ID 0 and are not ranking blocks; see BlockBeforeSlotTxn.
		if blk.ID == 0 {
			continue
		}
		return blk, nil
	}
	if err := it.Err(); err != nil {
		return models.Block{}, err
	}
	return models.Block{}, models.ErrBlockNotFound
}

// BlocksAfterSlotTxn returns all blocks after the specified slot; keep txn valid until results are consumed.
func BlocksAfterSlotTxn(txn *Txn, slotNumber uint64) ([]models.Block, error) {
	return blocksAtOrAfterSlotTxn(txn, slotNumber, false)
}

// BlocksAtOrAfterSlotTxn returns all blocks at or after the specified slot;
// keep txn valid until results are consumed.
func BlocksAtOrAfterSlotTxn(
	txn *Txn,
	slotNumber uint64,
) ([]models.Block, error) {
	return blocksAtOrAfterSlotTxn(txn, slotNumber, true)
}

func blocksAtOrAfterSlotTxn(
	txn *Txn,
	slotNumber uint64,
	inclusive bool,
) ([]models.Block, error) {
	if txn == nil {
		return nil, types.ErrNilTxn
	}
	var ret []models.Block
	blobTxn := txn.Blob()
	if blobTxn == nil {
		return ret, types.ErrNilTxn
	}
	blob := txn.BlobStore()
	if blob == nil {
		return ret, types.ErrBlobStoreUnavailable
	}
	iterOpts := types.BlobIteratorOptions{
		Prefix: []byte(types.BlockBlobKeyPrefix),
	}
	it := blob.NewIterator(blobTxn, iterOpts)
	if it == nil {
		return ret, errors.New("blob iterator is nil")
	}
	defer it.Close()
	keyPrefix := slices.Concat(
		[]byte(types.BlockBlobKeyPrefix),
		types.BlockBlobKeyUint64ToBytes(slotNumber),
	)
	var err error
	var k []byte
	var tmpBlock models.Block
	for it.Seek(keyPrefix); it.ValidForPrefix([]byte(types.BlockBlobKeyPrefix)); it.Next() {
		// Skip the start slot
		if !inclusive && it.ValidForPrefix(keyPrefix) {
			continue
		}
		item := it.Item()
		if item == nil {
			continue
		}
		k = item.Key()
		if k == nil {
			continue
		}
		// Skip the metadata key
		if strings.HasSuffix(string(k), types.BlockBlobMetadataKeySuffix) {
			continue
		}
		tmpBlock, err = blockByKey(txn, k)
		if err != nil {
			return ret, err
		}
		ret = append(ret, tmpBlock)
	}
	if err := it.Err(); err != nil {
		return ret, err
	}
	return ret, nil
}

// CountBlocksAndOldestSlot returns the maintained count and oldest slot of
// retained block content without walking the block keyspace.
func (d *Database) CountBlocksAndOldestSlot(
	txn *Txn,
) (count uint64, oldestSlot uint64, err error) {
	return d.blockInventory(txn)
}

// BlockBlobKeyToPoint extracts slot and hash from a block blob key.
// Key format: "bp" (2 bytes) + slot (8 bytes big-endian) + hash (32 bytes).
func BlockBlobKeyToPoint(key []byte) (ocommon.Point, error) {
	slot, hash, err := types.ParseBlockBlobKey(key)
	if err != nil {
		return ocommon.Point{}, err
	}
	return ocommon.NewPoint(slot, hash), nil
}
