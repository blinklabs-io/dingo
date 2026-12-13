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
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// ErrNotImplemented is returned when functionality is not yet implemented.
var ErrNotImplemented = errors.New("not implemented")

// UtxoRef represents a reference to a UTxO by transaction ID and output index.
type UtxoRef struct {
	TxId      [32]byte
	OutputIdx uint32
}

// CacheMetrics holds atomic counters for cache performance monitoring.
type CacheMetrics struct {
	UtxoHotHits     atomic.Uint64
	UtxoHotMisses   atomic.Uint64
	TxHotHits       atomic.Uint64
	TxHotMisses     atomic.Uint64
	BlockLRUHits    atomic.Uint64
	BlockLRUMisses  atomic.Uint64
	ColdExtractions atomic.Uint64

	// Prometheus metrics (nil until Register is called)
	utxoHotHitsCounter     prometheus.Counter
	utxoHotMissesCounter   prometheus.Counter
	txHotHitsCounter       prometheus.Counter
	txHotMissesCounter     prometheus.Counter
	blockLRUHitsCounter    prometheus.Counter
	blockLRUMissesCounter  prometheus.Counter
	coldExtractionsCounter prometheus.Counter

	// registerOnce ensures Prometheus metrics are only registered once
	registerOnce sync.Once
}

// Register registers Prometheus metrics with the given registry.
// If registry is nil, this is a no-op. This method is idempotent;
// subsequent calls after the first successful registration are no-ops.
func (m *CacheMetrics) Register(registry prometheus.Registerer) {
	if registry == nil {
		return
	}

	m.registerOnce.Do(func() {
		factory := promauto.With(registry)

		m.utxoHotHitsCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_utxo_hot_hits_total",
			Help: "Total number of UTxO CBOR hot cache hits",
		})

		m.utxoHotMissesCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_utxo_hot_misses_total",
			Help: "Total number of UTxO CBOR hot cache misses",
		})

		m.txHotHitsCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_tx_hot_hits_total",
			Help: "Total number of TX CBOR hot cache hits",
		})

		m.txHotMissesCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_tx_hot_misses_total",
			Help: "Total number of TX CBOR hot cache misses",
		})

		m.blockLRUHitsCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_block_lru_hits_total",
			Help: "Total number of block LRU cache hits",
		})

		m.blockLRUMissesCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_block_lru_misses_total",
			Help: "Total number of block LRU cache misses",
		})

		m.coldExtractionsCounter = factory.NewCounter(prometheus.CounterOpts{
			Name: "dingo_cbor_cache_cold_extractions_total",
			Help: "Total number of cold CBOR extractions from blob store",
		})
	})
}

// IncUtxoHotHit increments the UTxO hot cache hit counter.
func (m *CacheMetrics) IncUtxoHotHit() {
	m.UtxoHotHits.Add(1)
	if m.utxoHotHitsCounter != nil {
		m.utxoHotHitsCounter.Inc()
	}
}

// IncUtxoHotMiss increments the UTxO hot cache miss counter.
func (m *CacheMetrics) IncUtxoHotMiss() {
	m.UtxoHotMisses.Add(1)
	if m.utxoHotMissesCounter != nil {
		m.utxoHotMissesCounter.Inc()
	}
}

// IncTxHotHit increments the TX hot cache hit counter.
func (m *CacheMetrics) IncTxHotHit() {
	m.TxHotHits.Add(1)
	if m.txHotHitsCounter != nil {
		m.txHotHitsCounter.Inc()
	}
}

// IncTxHotMiss increments the TX hot cache miss counter.
func (m *CacheMetrics) IncTxHotMiss() {
	m.TxHotMisses.Add(1)
	if m.txHotMissesCounter != nil {
		m.txHotMissesCounter.Inc()
	}
}

// IncBlockLRUHit increments the block LRU cache hit counter.
func (m *CacheMetrics) IncBlockLRUHit() {
	m.BlockLRUHits.Add(1)
	if m.blockLRUHitsCounter != nil {
		m.blockLRUHitsCounter.Inc()
	}
}

// IncBlockLRUMiss increments the block LRU cache miss counter.
func (m *CacheMetrics) IncBlockLRUMiss() {
	m.BlockLRUMisses.Add(1)
	if m.blockLRUMissesCounter != nil {
		m.blockLRUMissesCounter.Inc()
	}
}

// IncColdExtraction increments the cold extraction counter.
func (m *CacheMetrics) IncColdExtraction() {
	m.ColdExtractions.Add(1)
	if m.coldExtractionsCounter != nil {
		m.coldExtractionsCounter.Inc()
	}
}

// CborCacheConfig holds configuration for the TieredCborCache.
type CborCacheConfig struct {
	HotUtxoEntries  int   // Number of UTxO CBOR entries in hot cache
	HotTxEntries    int   // Number of TX CBOR entries in hot cache
	HotTxMaxBytes   int64 // Memory limit for TX hot cache (0 = no limit)
	BlockLRUEntries int   // Number of blocks in LRU cache
}

// TieredCborCache orchestrates the tiered cache system for CBOR data resolution.
// It checks hot caches first, then falls back to block extraction.
//
// Cache tiers:
//   - Tier 1: Hot caches (hotUtxo for UTxO CBOR, hotTx for transaction CBOR)
//   - Tier 2: Block LRU cache (shared block cache with pre-computed indexes)
//   - Tier 3: Cold extraction from blob store
type TieredCborCache struct {
	db       *Database      // Database for blob store access
	hotUtxo  *HotCache      // Tier 1: frequently accessed UTxO CBOR
	hotTx    *HotCache      // Tier 1: frequently accessed transaction CBOR
	blockLRU *BlockLRUCache // Tier 2: recent blocks with index (shared)
	metrics  *CacheMetrics
}

// NewTieredCborCache creates a new TieredCborCache with the given configuration.
// The db parameter provides access to the blob store for cold path resolution.
func NewTieredCborCache(config CborCacheConfig, db *Database) *TieredCborCache {
	return &TieredCborCache{
		db:       db,
		hotUtxo:  NewHotCache(config.HotUtxoEntries, 0),
		hotTx:    NewHotCache(config.HotTxEntries, config.HotTxMaxBytes),
		blockLRU: NewBlockLRUCache(config.BlockLRUEntries),
		metrics:  &CacheMetrics{},
	}
}

func (c *TieredCborCache) cacheBlockCbor(
	slot uint64,
	hash [32]byte,
	blockCbor []byte,
) {
	if c == nil || c.blockLRU == nil {
		return
	}
	c.blockLRU.Put(slot, hash, newCachedBlock(append([]byte(nil), blockCbor...)))
}

// cacheResolvedUtxo populates the shared hot cache with a resolved UTxO unless
// the value came from a write the open transaction has staged: a rollback
// could otherwise leave it visible. A read-write transaction also reads rows
// committed before it began, and those are cached; a fresh read snapshot that
// returns the identical stored value shows the row is not staged here. The
// snapshot is a separate transaction, so the check adds nothing to the caller's
// read set.
func (c *TieredCborCache) cacheResolvedUtxo(
	blobStore blob.BlobStore,
	txId []byte,
	outputIdx uint32,
	stored []byte,
	cbor []byte,
	callerTxn *Txn,
) {
	if callerTxn != nil && callerTxn.IsReadWrite() &&
		!utxoCommittedAs(blobStore, txId, outputIdx, stored) {
		return
	}
	c.hotUtxo.Put(makeUtxoKey(txId, outputIdx), cbor)
}

// utxoCommittedAs reports whether a fresh read snapshot holds exactly the
// stored value for the UTxO.
func utxoCommittedAs(
	blobStore blob.BlobStore,
	txId []byte,
	outputIdx uint32,
	stored []byte,
) bool {
	snapshot := blobStore.NewTransaction(false)
	defer snapshot.Rollback() //nolint:errcheck
	committed, err := blobStore.GetUtxo(snapshot, txId, outputIdx)
	return err == nil && bytes.Equal(committed, stored)
}

// ResolveUtxoCbor resolves UTxO CBOR data by transaction ID and output index.
// It checks caches in order: hot UTxO cache, block LRU cache, then blob store.
// An optional database transaction can be provided to see uncommitted writes
// within the same transaction (important for intra-batch UTxO lookups during
// validation).
//
// The parameter is the database transaction rather than its bare blob handle
// because the cold path has to run against the store that handle belongs to.
// A bare types.Txn does not say which store that is, so pairing it with the
// currently installed store would break across a concurrent SetBlobStore.
func (c *TieredCborCache) ResolveUtxoCbor(
	txId []byte,
	outputIdx uint32,
	dbTxn ...*Txn,
) ([]byte, error) {
	// makeUtxoKey zero-pads or truncates to 32 bytes, so a wrong-length id
	// would read another UTxO's entry from the hot cache.
	if _, err := lcommon.NewBlake2b256Checked(txId); err != nil {
		return nil, fmt.Errorf("resolve utxo cbor transaction id: %w", err)
	}
	key := makeUtxoKey(txId, outputIdx)

	// Tier 1: Hot cache check
	if cbor, ok := c.hotUtxo.Get(key); ok {
		c.metrics.IncUtxoHotHit()
		return cbor, nil
	}

	// Hot cache miss
	c.metrics.IncUtxoHotMiss()

	// Tier 3: Cold path - fetch from blob store
	if c.db == nil {
		return nil, types.ErrBlobStoreUnavailable
	}

	var callerTxn *Txn
	if len(dbTxn) > 0 {
		callerTxn = dbTxn[0]
	}

	// The caller's transaction already chose a store; reuse it rather than
	// pinning whichever store is installed now. See Database.pinBlobForTxn.
	blob, releaseBlob := c.db.pinBlobForTxn(callerTxn)
	defer releaseBlob()
	if blob == nil {
		return nil, types.ErrBlobStoreUnavailable
	}

	// Use the caller's blob handle when it has one -- it belongs to the
	// store just selected -- otherwise open one on that same store.
	var txn types.Txn
	if callerTxn != nil {
		// An offset the caller's transaction committed separately is
		// invisible to its snapshot and must not enter its read set.
		var releaseRead func()
		txn, releaseRead = callerTxn.utxoBlobHandle(txId, outputIdx)
		defer releaseRead()
	}
	if txn == nil {
		txn = blob.NewTransaction(false)
		defer txn.Rollback() //nolint:errcheck
	}

	utxoData, err := blob.GetUtxo(txn, txId, outputIdx)
	if err != nil {
		return nil, fmt.Errorf("get utxo from blob: %w", err)
	}

	// Check if this is offset-based storage
	if !IsUtxoOffsetStorage(utxoData) {
		// Legacy format: raw CBOR data - populate hot cache and return
		c.cacheResolvedUtxo(blob, txId, outputIdx, utxoData, utxoData, callerTxn)
		return utxoData, nil
	}

	// Decode the offset reference
	offset, err := DecodeUtxoOffset(utxoData)
	if err != nil {
		return nil, fmt.Errorf("decode utxo offset: %w", err)
	}
	// Tier 2: Check block LRU cache
	if cachedBlock, ok := c.blockLRU.Get(offset.BlockSlot, offset.BlockHash); ok {
		c.metrics.IncBlockLRUHit()
		cbor := cachedBlock.Extract(offset.ByteOffset, offset.ByteLength)
		if cbor != nil {
			// Populate hot cache
			c.cacheResolvedUtxo(blob, txId, outputIdx, utxoData, cbor, callerTxn)
			return cbor, nil
		}
	}

	// Block LRU miss
	c.metrics.IncBlockLRUMiss()

	// Fetch block from blob store. A block committed after the caller's batch
	// transaction opened needs a fresh snapshot when the shared cache misses.
	blockTxn := txn
	if callerTxn != nil && callerTxn.blockCborCommittedSeparately(
		offset.BlockSlot,
		offset.BlockHash,
	) {
		blockTxn = blob.NewTransaction(false)
		defer blockTxn.Rollback() //nolint:errcheck
	}
	blockCbor, err := c.getBlockCbor(blob,
		blockTxn,
		offset.BlockSlot,
		offset.BlockHash[:],
	)
	if err != nil {
		if live, liveErr := c.db.liveUtxoFallback(
			txId, outputIdx, err,
		); liveErr == nil {
			return live, nil
		}
		return nil, fmt.Errorf("get block for utxo extraction: %w", err)
	}

	c.metrics.IncColdExtraction()

	// Create cached block and add to LRU
	cachedBlock := newCachedBlock(blockCbor)
	c.blockLRU.Put(offset.BlockSlot, offset.BlockHash, cachedBlock)

	// Extract the UTxO CBOR from the block
	cbor := cachedBlock.Extract(offset.ByteOffset, offset.ByteLength)
	if cbor == nil {
		return nil, fmt.Errorf(
			"utxo offset out of bounds: offset=%d, length=%d, block_size=%d",
			offset.ByteOffset,
			offset.ByteLength,
			len(blockCbor),
		)
	}

	// Populate hot cache
	c.cacheResolvedUtxo(blob, txId, outputIdx, utxoData, cbor, callerTxn)
	return cbor, nil
}

// getBlockCbor reads the block CBOR a transaction offset points into. An
// endorser block's certified closure is not a block in the blob store: it lives
// in the LeiosDB, so a miss in the blob store falls back to it. Closures
// written before the LeiosDB existed are synthetic blocks in the blob store
// and are found by the first read.
func (c *TieredCborCache) getBlockCbor(
	store blob.BlobStore,
	txn types.Txn,
	slot uint64,
	hash []byte,
) ([]byte, error) {
	blockCbor, _, err := store.GetBlock(txn, slot, hash)
	if err == nil || !errors.Is(err, types.ErrBlobKeyNotFound) || c.db == nil {
		return blockCbor, err
	}
	closure, closureErr := c.db.leiosClosure(slot, hash)
	if closureErr != nil {
		// The blob miss is the more useful error: it names the block the
		// offset points at, and the closure miss only repeats it.
		return nil, err
	}
	return closure, nil
}

// ResolveTxCbor resolves transaction body CBOR data by transaction hash.
// It checks caches in order: hot TX cache, block LRU cache, then blob store.
//
// NOTE: This returns only the transaction BODY CBOR, not a complete standalone
// transaction. Cardano blocks store bodies and witnesses in separate arrays,
// so reconstructing a complete transaction ([body, witness, is_valid, aux_data])
// would require fetching multiple components. Use tx.Cbor() from the parsed
// block if you need complete transaction CBOR for decoding.
func (c *TieredCborCache) ResolveTxCbor(
	txn *Txn,
	txHash []byte,
) ([]byte, error) {
	// Tier 1: Hot cache check
	if cbor, ok := c.hotTx.Get(txHash); ok {
		c.metrics.IncTxHotHit()
		return cbor, nil
	}

	// Hot cache miss
	c.metrics.IncTxHotMiss()

	// Tier 3: Cold path - fetch from blob store
	if c.db == nil {
		return nil, types.ErrBlobStoreUnavailable
	}

	// The caller's transaction already chose a store; reuse it rather than
	// pinning whichever store is installed now. See Database.pinBlobForTxn.
	blob, releaseBlob := c.db.pinBlobForTxn(txn)
	defer releaseBlob()
	if blob == nil {
		return nil, types.ErrBlobStoreUnavailable
	}

	// Get TX offset data from blob store. Use the caller's active
	// blob transaction when provided so uncommitted writes are visible.
	// It belongs to the store just selected.
	blobTxn := types.Txn(nil)
	cacheResolved := true
	if txn != nil {
		var releaseRead func()
		blobTxn, releaseRead = txn.txBlobHandle(txHash)
		defer releaseRead()
		if blobTxn != nil && txn.IsReadWrite() {
			cacheResolved = false
		}
	}
	if blobTxn == nil {
		blobTxn = blob.NewTransaction(false)
		defer blobTxn.Rollback() //nolint:errcheck
	}

	txData, err := blob.GetTx(blobTxn, txHash)
	if err != nil {
		return nil, fmt.Errorf("get tx from blob: %w", err)
	}

	// Check if this is offset-based storage
	if !IsTxOffsetStorage(txData) {
		// Legacy format: raw CBOR data - populate hot cache and return
		if cacheResolved {
			c.hotTx.Put(txHash, txData)
		}
		return txData, nil
	}

	// Decode the offset reference
	offset, err := DecodeTxOffset(txData)
	if err != nil {
		return nil, fmt.Errorf("decode tx offset: %w", err)
	}

	// Tier 2: Check block LRU cache
	if cachedBlock, ok := c.blockLRU.Get(offset.BlockSlot, offset.BlockHash); ok {
		c.metrics.IncBlockLRUHit()
		cbor := cachedBlock.Extract(offset.ByteOffset, offset.ByteLength)
		if cbor != nil {
			// Populate hot cache
			if cacheResolved {
				c.hotTx.Put(txHash, cbor)
			}
			return cbor, nil
		}
	}

	// Block LRU miss
	c.metrics.IncBlockLRUMiss()

	// Fetch block from blob store
	blockCbor, err := c.getBlockCbor(blob,
		blobTxn,
		offset.BlockSlot,
		offset.BlockHash[:],
	)
	if err != nil {
		return nil, fmt.Errorf("get block for tx extraction: %w", err)
	}

	c.metrics.IncColdExtraction()

	// Create cached block and add to LRU
	cachedBlock := newCachedBlock(blockCbor)
	c.blockLRU.Put(offset.BlockSlot, offset.BlockHash, cachedBlock)

	// Extract the TX CBOR from the block
	cbor := cachedBlock.Extract(offset.ByteOffset, offset.ByteLength)
	if cbor == nil {
		return nil, fmt.Errorf(
			"tx offset out of bounds: offset=%d, length=%d, block_size=%d",
			offset.ByteOffset,
			offset.ByteLength,
			len(blockCbor),
		)
	}

	// Populate hot cache
	if cacheResolved {
		c.hotTx.Put(txHash, cbor)
	}
	return cbor, nil
}

// utxoBatchReader is a blob store that reads the entries of many outputs in
// one call. An output it does not return has no entry.
type utxoBatchReader interface {
	GetUtxos(txn types.Txn, refs []UtxoRef) (map[UtxoRef][]byte, error)
}

// ResolveUtxoCborBatch resolves multiple UTxO CBOR entries in a single batch.
// It groups requests by block to minimize blob store fetches.
func (c *TieredCborCache) ResolveUtxoCborBatch(
	refs []UtxoRef,
) (map[UtxoRef][]byte, error) {
	result := make(map[UtxoRef][]byte, len(refs))

	if len(refs) == 0 {
		return result, nil
	}

	// Phase 1: Check hot cache for each ref, collect misses
	var misses []UtxoRef
	for _, ref := range refs {
		key := makeUtxoKey(ref.TxId[:], ref.OutputIdx)
		if cbor, ok := c.hotUtxo.Get(key); ok {
			c.metrics.IncUtxoHotHit()
			result[ref] = cbor
		} else {
			c.metrics.IncUtxoHotMiss()
			misses = append(misses, ref)
		}
	}

	if len(misses) == 0 {
		return result, nil
	}

	// Check database availability
	if c.db == nil {
		return result, types.ErrBlobStoreUnavailable
	}

	blob, releaseBlob := c.db.PinBlob()
	defer releaseBlob()
	if blob == nil {
		return result, types.ErrBlobStoreUnavailable
	}

	txn := blob.NewTransaction(false)
	defer txn.Rollback() //nolint:errcheck

	// Phase 2: Look up offset structs for all misses, group by block
	type blockGroup struct {
		slot uint64
		hash [32]byte
		refs []struct {
			ref    UtxoRef
			offset CborOffset
		}
	}
	blockGroups := make(map[blockKey]*blockGroup)

	// An IndexerDB keeps each entry in its output's row, so it reads the
	// misses together instead of querying once per output.
	var entries map[UtxoRef][]byte
	batch, batched := blob.(utxoBatchReader)
	if batched {
		var err error
		entries, err = batch.GetUtxos(txn, misses)
		if err != nil {
			return result, fmt.Errorf("get utxos: %w", err)
		}
	}

	for _, ref := range misses {
		var (
			utxoData []byte
			err      error
		)
		if batched {
			var found bool
			if utxoData, found = entries[ref]; !found {
				continue
			}
		} else {
			utxoData, err = blob.GetUtxo(txn, ref.TxId[:], ref.OutputIdx)
		}
		if err != nil {
			// Skip UTxOs that can't be found, propagate other errors
			if errors.Is(err, types.ErrBlobKeyNotFound) {
				continue
			}
			return result, fmt.Errorf(
				"get utxo %x#%d: %w",
				ref.TxId[:8],
				ref.OutputIdx,
				err,
			)
		}

		// Check if this is offset-based storage
		if !IsUtxoOffsetStorage(utxoData) {
			// Legacy format: raw CBOR data
			key := makeUtxoKey(ref.TxId[:], ref.OutputIdx)
			c.hotUtxo.Put(key, utxoData)
			result[ref] = utxoData
			continue
		}

		// Decode the offset reference
		offset, err := DecodeUtxoOffset(utxoData)
		if err != nil {
			return result, fmt.Errorf(
				"decode utxo offset %x#%d: %w",
				ref.TxId[:8],
				ref.OutputIdx,
				err,
			)
		}

		// Group by block
		bk := blockKey{slot: offset.BlockSlot, hash: offset.BlockHash}
		if blockGroups[bk] == nil {
			blockGroups[bk] = &blockGroup{
				slot: offset.BlockSlot,
				hash: offset.BlockHash,
			}
		}
		blockGroups[bk].refs = append(blockGroups[bk].refs, struct {
			ref    UtxoRef
			offset CborOffset
		}{ref: ref, offset: *offset})
	}

	// Phase 3: Fetch each unique block once and extract all items
	for bk, group := range blockGroups {
		// Check block LRU cache first
		cachedBlock, ok := c.blockLRU.Get(group.slot, group.hash)
		if ok {
			c.metrics.IncBlockLRUHit()
		} else {
			c.metrics.IncBlockLRUMiss()

			// Fetch block from blob store
			blockCbor, err := c.getBlockCbor(blob, txn, group.slot, group.hash[:])
			if err != nil && errors.Is(err, types.ErrHistoryExpired) {
				resolved := true
				for _, item := range group.refs {
					live, liveErr := c.db.liveUtxoFallback(
						item.ref.TxId[:], item.ref.OutputIdx, err,
					)
					if liveErr != nil {
						resolved = false
						break
					}
					// Not cached: the output may be spent before the next read.
					result[item.ref] = live
				}
				if resolved {
					continue
				}
			}
			if err != nil {
				return nil, fmt.Errorf(
					"get block for utxo batch extraction (slot=%d, hash=%x): %w",
					group.slot,
					group.hash,
					err,
				)
			}

			c.metrics.IncColdExtraction()

			// Create cached block and add to LRU
			cachedBlock = newCachedBlock(blockCbor)
			c.blockLRU.Put(bk.slot, bk.hash, cachedBlock)
		}

		// Extract all UTxOs from this block
		for _, item := range group.refs {
			cbor := cachedBlock.Extract(
				item.offset.ByteOffset,
				item.offset.ByteLength,
			)
			if cbor == nil {
				return nil, fmt.Errorf(
					"utxo batch extraction failed: offset out of bounds "+
						"(slot=%d, hash=%x, offset=%d, length=%d)",
					group.slot,
					group.hash,
					item.offset.ByteOffset,
					item.offset.ByteLength,
				)
			}

			// Populate hot cache
			key := makeUtxoKey(item.ref.TxId[:], item.ref.OutputIdx)
			c.hotUtxo.Put(key, cbor)
			result[item.ref] = cbor
		}
	}

	return result, nil
}

// ResolveTxCborBatch resolves multiple transaction CBOR entries in a single batch.
// It groups requests by block to minimize blob store fetches.
func (c *TieredCborCache) ResolveTxCborBatch(
	txHashes [][32]byte,
) (map[[32]byte][]byte, error) {
	result := make(map[[32]byte][]byte, len(txHashes))

	if len(txHashes) == 0 {
		return result, nil
	}

	// Phase 1: Check hot cache for each hash, collect misses
	var misses [][32]byte
	for _, txHash := range txHashes {
		if cbor, ok := c.hotTx.Get(txHash[:]); ok {
			c.metrics.IncTxHotHit()
			result[txHash] = cbor
		} else {
			c.metrics.IncTxHotMiss()
			misses = append(misses, txHash)
		}
	}

	if len(misses) == 0 {
		return result, nil
	}

	// Check database availability
	if c.db == nil {
		return result, types.ErrBlobStoreUnavailable
	}

	blob, releaseBlob := c.db.PinBlob()
	defer releaseBlob()
	if blob == nil {
		return result, types.ErrBlobStoreUnavailable
	}

	txn := blob.NewTransaction(false)
	defer txn.Rollback() //nolint:errcheck

	// Phase 2: Look up offset structs for all misses, group by block
	type txItem struct {
		hash   [32]byte
		offset CborOffset
	}
	type blockGroup struct {
		slot uint64
		hash [32]byte
		txs  []txItem
	}
	blockGroups := make(map[blockKey]*blockGroup)

	for _, txHash := range misses {
		txData, err := blob.GetTx(txn, txHash[:])
		if err != nil {
			// Skip TXs that can't be found, propagate other errors
			if errors.Is(err, types.ErrBlobKeyNotFound) {
				continue
			}
			return result, fmt.Errorf("get tx %x: %w", txHash[:8], err)
		}

		// Check if this is offset-based storage
		if !IsTxOffsetStorage(txData) {
			// Legacy format: raw CBOR data
			c.hotTx.Put(txHash[:], txData)
			result[txHash] = txData
			continue
		}

		// Decode the offset reference
		offset, err := DecodeTxOffset(txData)
		if err != nil {
			return result, fmt.Errorf(
				"decode tx offset %x: %w",
				txHash[:8],
				err,
			)
		}

		// Group by block
		bk := blockKey{slot: offset.BlockSlot, hash: offset.BlockHash}
		if blockGroups[bk] == nil {
			blockGroups[bk] = &blockGroup{
				slot: offset.BlockSlot,
				hash: offset.BlockHash,
			}
		}
		blockGroups[bk].txs = append(blockGroups[bk].txs, txItem{
			hash:   txHash,
			offset: *offset,
		})
	}

	// Phase 3: Fetch each unique block once and extract all items
	for bk, group := range blockGroups {
		// Check block LRU cache first
		cachedBlock, ok := c.blockLRU.Get(group.slot, group.hash)
		if ok {
			c.metrics.IncBlockLRUHit()
		} else {
			c.metrics.IncBlockLRUMiss()

			// Fetch block from blob store
			blockCbor, err := c.getBlockCbor(blob, txn, group.slot, group.hash[:])
			if err != nil {
				return nil, fmt.Errorf(
					"get block for tx batch extraction (slot=%d, hash=%x): %w",
					group.slot,
					group.hash,
					err,
				)
			}

			c.metrics.IncColdExtraction()

			// Create cached block and add to LRU
			cachedBlock = newCachedBlock(blockCbor)
			c.blockLRU.Put(bk.slot, bk.hash, cachedBlock)
		}

		// Extract all TXs from this block
		for _, item := range group.txs {
			cbor := cachedBlock.Extract(
				item.offset.ByteOffset,
				item.offset.ByteLength,
			)
			if cbor == nil {
				return nil, fmt.Errorf(
					"tx batch extraction failed: offset out of bounds "+
						"(slot=%d, hash=%x, offset=%d, length=%d)",
					group.slot,
					group.hash,
					item.offset.ByteOffset,
					item.offset.ByteLength,
				)
			}

			// Populate hot cache
			c.hotTx.Put(item.hash[:], cbor)
			result[item.hash] = cbor
		}
	}

	return result, nil
}

// Metrics returns the cache metrics for monitoring and observability.
func (c *TieredCborCache) Metrics() *CacheMetrics {
	return c.metrics
}

// SetLogger wires a logger into both hot caches for update-retry-budget
// diagnostics (see HotCache.SetLogger). A nil logger disables this logging.
func (c *TieredCborCache) SetLogger(logger *slog.Logger) {
	c.hotUtxo.SetLogger(logger, "utxo")
	c.hotTx.SetLogger(logger, "tx")
}

// RegisterCASMetrics exposes both hot caches' update-contention counters on
// the given Prometheus registry (see HotCache.RegisterCASMetrics). The name is
// retained for compatibility. If registry is nil, this is a no-op.
func (c *TieredCborCache) RegisterCASMetrics(
	registry prometheus.Registerer,
) error {
	if err := c.hotUtxo.RegisterCASMetrics(registry, "utxo"); err != nil {
		return err
	}
	return c.hotTx.RegisterCASMetrics(registry, "tx")
}

// makeUtxoKey creates a cache key from transaction ID and output index.
// The key is 36 bytes: 32 bytes for txId + 4 bytes for outputIdx (big-endian).
func makeUtxoKey(txId []byte, outputIdx uint32) []byte {
	key := make([]byte, 36)
	copy(key[:32], txId)
	binary.BigEndian.PutUint32(key[32:36], outputIdx)
	return key
}

// newCachedBlock creates a new CachedBlock with the given raw CBOR data.
// The TxIndex and OutputIndex maps are initialized empty for later population.
func newCachedBlock(rawBytes []byte) *CachedBlock {
	return &CachedBlock{
		RawBytes:    rawBytes,
		TxIndex:     make(map[[32]byte]Location),
		OutputIndex: make(map[OutputKey]Location),
	}
}
