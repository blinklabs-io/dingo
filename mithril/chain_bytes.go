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

package mithril

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// chainBytesRestorer is a live UTxO set that can replace the bytes a
// ledger-state import wrote for an output with the output's bytes in its
// producing block. The import re-encodes every output from the snapshot,
// which keeps no encoding, so the block is the only source of the bytes on
// chain.
type chainBytesRestorer interface {
	RestoreChainBytes(
		blockType uint,
		slot uint64,
		hash []byte,
		blockCbor []byte,
	) (int, error)
}

// chainBytesBatchRestorer is an optional extension of chainBytesRestorer that
// restores producing-block CBOR across a bounded batch of blocks, allowing
// batched live-UTxO lookups while still reporting per-block progress.
type chainBytesBatchRestorer interface {
	chainBytesRestorer
	RestoreChainBytesBatch(
		blocks []immutable.Block,
		onBlock func(slot uint64, restored int) error,
	) error
}

// chainBytesBatchSize bounds how many blocks are buffered for batched UTxO
// existence checks at once.
const chainBytesBatchSize = 256

// chainBytesFill puts the producing block's bytes in place of the import's
// re-encoding for every imported output still live, one block at a time. It
// must run after every import: a resumed import loads the whole UTxO set
// again, re-encoded, so a fill never carries progress across a resume.
type chainBytesFill struct {
	set        chainBytesRestorer
	batchSet   chainBytesBatchRestorer
	emit       func(SyncProgress)
	logger     *slog.Logger
	ledgerSlot uint64
	startedAt  time.Time
	lastLogAt  time.Time
	lastSlot   uint64
	blocks     int
	outputs    int
}

func newChainBytesFill(
	set any,
	emit func(SyncProgress),
	logger *slog.Logger,
) (*chainBytesFill, error) {
	r, ok := set.(chainBytesRestorer)
	if !ok {
		return nil, errors.New(
			"the live UTxO set cannot take imported outputs' chain bytes",
		)
	}
	br, _ := set.(chainBytesBatchRestorer)
	if emit == nil {
		emit = func(SyncProgress) {}
	}
	return &chainBytesFill{
		set:      r,
		batchSet: br,
		emit:     emit,
		logger:   logger,
	}, nil
}

func blocksPerSecond(blocks int, elapsed time.Duration) float64 {
	if blocks <= 0 || elapsed <= 0 {
		return 0
	}
	return float64(blocks) / elapsed.Seconds()
}

func (f *chainBytesFill) recordBlock(slot uint64, restored int) {
	f.blocks++
	f.outputs += restored
	f.lastSlot = slot
	now := time.Now()
	elapsed := now.Sub(f.startedAt)
	rate := blocksPerSecond(f.blocks, elapsed)
	f.emit(SyncProgress{
		Phase:           PhasePostLedger,
		Active:          true,
		Count:           f.blocks,
		OutputsRestored: f.outputs,
		CurrentSlot:     slot,
		TipSlot:         f.ledgerSlot,
		BytesPerSecond:  rate,
		Elapsed:         elapsed,
		Description:     "chain bytes",
	})
	if f.logger != nil && now.Sub(f.lastLogAt) >= 10*time.Second {
		f.lastLogAt = now
		f.logger.Info(
			"mithril: chain bytes restoration progress",
			"component", "mithril",
			"blocks_processed", f.blocks,
			"outputs_restored", f.outputs,
			"current_slot", slot,
			"target_slot", f.ledgerSlot,
			"blocks_per_second", math.Round(rate*10)/10,
			"elapsed", elapsed.Round(time.Second),
		)
	}
}

func (f *chainBytesFill) block(
	blockType uint,
	slot uint64,
	hash []byte,
	blockCbor []byte,
) error {
	n, err := f.set.RestoreChainBytes(blockType, slot, hash, blockCbor)
	if err != nil {
		return err
	}
	f.recordBlock(slot, n)
	return nil
}

func (f *chainBytesFill) immutableBlocks(
	ctx context.Context,
	blocks []immutable.Block,
) error {
	if f.batchSet != nil {
		for start := 0; start < len(blocks); start += chainBytesBatchSize {
			if err := ctx.Err(); err != nil {
				return err
			}
			end := min(start+chainBytesBatchSize, len(blocks))
			if err := f.batchSet.RestoreChainBytesBatch(
				blocks[start:end],
				func(slot uint64, restored int) error {
					f.recordBlock(slot, restored)
					return ctx.Err()
				},
			); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := &blocks[i]
		if err := f.block(b.Type, b.Slot, b.Hash, b.Cbor); err != nil {
			return fmt.Errorf("block at slot %d: %w", b.Slot, err)
		}
	}
	return nil
}

// defaultCertifiedFilesWindow bounds the immutable files a fill holds on disk
// when its caller configures no window; it is the default of the node's
// mithril.windowChunks.
const defaultCertifiedFilesWindow = 64

// errChainBytesUnavailable reports imported outputs whose producing blocks
// the database does not hold and no certified file supplies, so they would
// keep the import's re-encoding.
var errChainBytesUnavailable = errors.New(
	"blocks below the stored ones are unavailable",
)

// certifiedFiles reads the blocks of one verified artifact's immutable files
// through a chunk feed, whose window bounds the files on disk and which
// deletes each file once read. Nothing it reads is stored.
type certifiedFiles struct {
	bcfg     BootstrapConfig
	client   *Client
	artifact *CardanoDatabaseSnapshot
	digests  map[string]string
	window   int
	workers  int
	// end, when set, is the first file not read: the caller knows every
	// block from it on is stored.
	end    uint64
	hasEnd bool
	// cleanup removes a download directory made for the reads.
	cleanup func()
}

// openCertifiedFiles opens the artifact pinned of bcfg's aggregator, with
// digests as its file digests, or the artifact's own digest list when digests
// is nil. The artifact is verified against its certificate chain as bcfg
// asks, which is how the import that reads the files again verified them.
func openCertifiedFiles(
	ctx context.Context,
	bcfg BootstrapConfig,
	pinned string,
	digests map[string]string,
	window, workers int,
) (*certifiedFiles, error) {
	limits := DownloadConfig{MaxBytes: bcfg.DownloadMaxBytes}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if bcfg.Logger == nil {
		bcfg.Logger = slog.Default()
	}
	if normalizeBackend(bcfg.Backend) != BackendV2 {
		return nil, fmt.Errorf(
			"unsupported Mithril backend %q (expected %q)",
			bcfg.Backend, BackendV2,
		)
	}
	bcfg.Backend = BackendV2
	url := bcfg.AggregatorURL
	if url == "" {
		var err error
		url, err = AggregatorURLForNetwork(bcfg.Network)
		if err != nil {
			return nil, fmt.Errorf("resolving aggregator URL: %w", err)
		}
	}
	bcfg.PinnedDigest = pinned
	cleanup := func() {}
	if bcfg.DownloadDir == "" {
		dir, err := os.MkdirTemp("", "dingo-mithril-chain-bytes-*")
		if err != nil {
			return nil, fmt.Errorf("creating download directory: %w", err)
		}
		bcfg.DownloadDir = dir
		cleanup = func() { _ = os.RemoveAll(dir) }
	}
	ok := false
	defer func() {
		if !ok {
			cleanup()
		}
	}()
	if err := os.MkdirAll(bcfg.DownloadDir, extractDirMode); err != nil {
		return nil, fmt.Errorf("creating download directory: %w", err)
	}
	client := newMithrilClient(url, bcfg.AllowInsecureHTTP)
	artifact, err := selectArtifactV2(ctx, bcfg, client)
	if err != nil {
		return nil, err
	}
	if len(artifact.Immutables.Locations) == 0 {
		return nil, fmt.Errorf(
			"no immutable locations in Cardano database snapshot %s",
			artifact.Hash,
		)
	}
	if bcfg.VerifyCertificateChain {
		if err := verifyArtifactCertificateV2(
			ctx, bcfg, client, artifact,
		); err != nil {
			return nil, err
		}
	}
	if digests == nil {
		dcfg, closeDigestClient, err := withOneShotDownloadClient(
			bcfg, url, bcfg.DownloadDir, false,
		)
		if err != nil {
			return nil, err
		}
		digests, err = fetchVerifiedDigests(
			ctx, client, dcfg, artifact, bcfg.DownloadDir,
		)
		closeDigestClient()
		if err != nil {
			return nil, err
		}
	}
	ok = true
	return &certifiedFiles{
		bcfg:     bcfg,
		client:   client,
		artifact: artifact,
		digests:  digests,
		window:   window,
		workers:  workers,
		cleanup:  cleanup,
	}, nil
}

func (c *certifiedFiles) close() {
	if c.cleanup != nil {
		c.cleanup()
	}
}

// blocksBelow passes fn every certified block below slot bound, from file 0.
func (c *certifiedFiles) blocksBelow(
	ctx context.Context,
	bound uint64,
	fn func([]immutable.Block) error,
) error {
	feed, err := newVerifiedChunkFeed(ctx, ChunkFeedConfig{
		Bootstrap:    c.bcfg,
		WindowChunks: windowOrDefault(c.window),
		Workers:      c.workers,
		RawBlocks:    true,
	}, c.bcfg, c.client, c.artifact, c.digests)
	if err != nil {
		return err
	}
	defer closeFeed(feed, c.bcfg.Logger)
	for {
		chunk, err := feed.Next(ctx)
		if errors.Is(err, io.EOF) {
			if c.hasEnd {
				return nil
			}
			return fmt.Errorf(
				"%w: the certified files end below slot %d",
				errChainBytesUnavailable, bound,
			)
		}
		if err != nil {
			return err
		}
		if c.hasEnd && chunk.Num >= c.end {
			return nil
		}
		below := len(chunk.Raw)
		for i := range chunk.Raw {
			if chunk.Raw[i].Slot >= bound {
				below = i
				break
			}
		}
		if err := fn(chunk.Raw[:below]); err != nil {
			return err
		}
		if below < len(chunk.Raw) {
			return nil
		}
		if err := feed.Release(chunk.Num); err != nil {
			return err
		}
	}
}

func windowOrDefault(window int) int {
	if window > 0 {
		return window
	}
	return defaultCertifiedFilesWindow
}

// certifiedSource opens the certified files a fill reads the blocks the
// database does not hold from.
type certifiedSource func(context.Context) (*certifiedFiles, error)

// run fills from the blocks db holds at or below ledgerSlot, the imported
// ledger state's slot, no later block having produced an output the import
// holds, and from source for the blocks below them that db does not hold:
// those below its first indexed block, below the history expiry cursor, or
// expired at or above it. A nil source is a caller whose database holds the
// chain from its first block, so only expiry can leave blocks out; when it
// has, run fails rather than leave their outputs re-encoded.
func (f *chainBytesFill) run(
	ctx context.Context,
	db *database.Database,
	ledgerSlot uint64,
	source certifiedSource,
) error {
	f.ledgerSlot = ledgerSlot
	f.startedAt = time.Now()
	f.lastLogAt = f.startedAt
	if f.logger != nil {
		f.logger.Info(
			"mithril: restoring imported outputs' chain bytes",
			"component", "mithril",
			"target_slot", ledgerSlot,
		)
	}
	f.emit(SyncProgress{
		Phase:       PhasePostLedger,
		Active:      true,
		TipSlot:     ledgerSlot,
		Description: "chain bytes",
	})
	defer func() {
		elapsed := time.Since(f.startedAt)
		f.emit(SyncProgress{
			Phase:           PhasePostLedger,
			Active:          false,
			Count:           f.blocks,
			OutputsRestored: f.outputs,
			CurrentSlot:     f.lastSlot,
			TipSlot:         f.ledgerSlot,
			BytesPerSecond:  blocksPerSecond(f.blocks, elapsed),
			Elapsed:         elapsed,
			Description:     "chain bytes",
		})
	}()
	floor, startIndex, held, err := storedFloor(ctx, db, source != nil)
	if err != nil {
		return err
	}
	bound := floor
	if held {
		expired, err := f.storedBlocks(ctx, db, startIndex, ledgerSlot)
		if err != nil {
			return err
		}
		bound = max(bound, expired)
	}
	bound = min(bound, ledgerSlot+1)
	if bound == 0 {
		return nil
	}
	if source == nil {
		return fmt.Errorf(
			"%w: history expiry removed blocks below slot %d",
			errChainBytesUnavailable, bound,
		)
	}
	src, err := source(ctx)
	if err != nil {
		return fmt.Errorf("opening certified immutable files: %w", err)
	}
	defer src.close()
	return src.blocksBelow(ctx, bound, func(blocks []immutable.Block) error {
		return f.immutableBlocks(ctx, blocks)
	})
}

// storedFloor returns the slot below which db holds no block body: the
// history expiry cursor, every block below which history expiry has expired
// or holds, or with first the first indexed block's slot when that is
// higher. startIndex
// is the index of the first block at or above floor; held is false when no
// block at or above it is indexed.
func storedFloor(
	ctx context.Context,
	db *database.Database,
	first bool,
) (floor, startIndex uint64, held bool, err error) {
	raw, err := db.GetChainState(database.HistoryExpiryCursorKey, nil)
	if err != nil {
		return 0, 0, false, fmt.Errorf("reading history expiry cursor: %w", err)
	}
	var cursor uint64
	if raw != "" {
		cursor, err = strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return 0, 0, false, fmt.Errorf(
				"parsing history expiry cursor %q: %w", raw, err,
			)
		}
	}
	txn := db.BlobTxn(false)
	err = txn.Do(func(txn *database.Txn) error {
		firstIndex, firstPoint, err := db.BlockPointAtOrAfterIndex(0, txn)
		if errors.Is(err, models.ErrBlockNotFound) {
			floor = cursor
			return nil
		}
		if err != nil {
			return err
		}
		floor = cursor
		if first {
			floor = max(floor, firstPoint.Slot)
		}
		if floor <= firstPoint.Slot {
			startIndex, held = firstIndex, true
			return nil
		}
		at, err := database.BlockPointAtOrAfterSlotTxn(ctx, txn, floor)
		if errors.Is(err, models.ErrBlockNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		startIndex, err = database.BlockIDByPointMetadataTxn(txn, at)
		if err != nil {
			return err
		}
		held = true
		return nil
	})
	if err != nil {
		return 0, 0, false, fmt.Errorf("reading stored blocks: %w", err)
	}
	return floor, startIndex, held, nil
}

// storedBlocks fills from the blocks of db's chain from index startIndex up
// to throughSlot. It walks the block index, which holds neither the synthetic
// genesis entry nor a block a rollback left behind. It returns the slot after
// the highest block it found expired, or 0.
func (f *chainBytesFill) storedBlocks(
	ctx context.Context,
	db *database.Database,
	startIndex uint64,
	throughSlot uint64,
) (uint64, error) {
	iter, err := db.CanonicalBlocksFromIndex(ctx, startIndex, nil, nil)
	if err != nil {
		return 0, fmt.Errorf("reading stored blocks: %w", err)
	}
	defer iter.Close()
	var expiredBelow uint64
	var batch []immutable.Block
	if f.batchSet != nil {
		batch = make([]immutable.Block, 0, chainBytesBatchSize)
	}
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := f.batchSet.RestoreChainBytesBatch(
			batch,
			func(slot uint64, restored int) error {
				f.recordBlock(slot, restored)
				return ctx.Err()
			},
		)
		batch = batch[:0]
		return err
	}
	for {
		next, err := iter.NextRaw()
		if expired, ok := errors.AsType[*types.HistoryExpiredError](
			err,
		); ok {
			// A block the pruner expired before it moved the cursor past it.
			// The iterator has moved on, so the walk goes on too.
			if expired.Slot <= throughSlot {
				expiredBelow = max(expiredBelow, expired.Slot+1)
			}
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("reading stored blocks: %w", err)
		}
		if next == nil || next.Slot > throughSlot {
			if err := flush(); err != nil {
				return 0, err
			}
			return expiredBelow, nil
		}
		if f.batchSet != nil {
			batch = append(batch, immutable.Block{
				Type: next.BlockType,
				Slot: next.Slot,
				Hash: next.Hash,
				Cbor: next.Cbor,
			})
			if len(batch) >= chainBytesBatchSize {
				if err := flush(); err != nil {
					return 0, err
				}
			}
			continue
		}
		if err := f.block(
			next.BlockType, next.Slot, next.Hash, next.Cbor,
		); err != nil {
			return 0, fmt.Errorf("block at slot %d: %w", next.Slot, err)
		}
	}
}

// restoreImportedChainBytes runs a fill of set after a ledger-state import
// at ledgerSlot.
func restoreImportedChainBytes(
	ctx context.Context,
	db *database.Database,
	set any,
	ledgerSlot uint64,
	source certifiedSource,
	emit func(SyncProgress),
	logger *slog.Logger,
) error {
	fill, err := newChainBytesFill(set, emit, logger)
	if err != nil {
		return err
	}
	if err := fill.run(ctx, db, ledgerSlot, source); err != nil {
		return err
	}
	fill.log(logger)
	return nil
}

func (f *chainBytesFill) log(logger *slog.Logger) {
	if logger == nil {
		return
	}
	elapsed := time.Since(f.startedAt)
	rate := blocksPerSecond(f.blocks, elapsed)
	logger.Info(
		"mithril: imported outputs hold their bytes on chain",
		"component", "mithril",
		"blocks_read", f.blocks,
		"outputs_replaced", f.outputs,
		"target_slot", f.ledgerSlot,
		"blocks_per_second", math.Round(rate*10)/10,
		"elapsed", elapsed.Round(time.Second),
	)
}

// chainBytesBootstrapConfig is b, a bootstrap's configuration, without the
// hooks and range of that bootstrap, for reading its artifact's files again.
func chainBytesBootstrapConfig(b BootstrapConfig) BootstrapConfig {
	b.OnProgress = nil
	b.OnArtifactSelected = nil
	b.OnChunkContiguous = nil
	b.retainImmutableArchives = nil
	b.immutableDigests = nil
	b.CleanupAfterLoad = false
	b.StartImmutable = 0
	return b
}
