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

// Package indexer fills the IndexerDB from the ledger's canonical chain.
//
// One goroutine pulls canonical blocks from the IndexerDB's own tip to the
// ledger's durable tip. A ledger tip signal only wakes it: every pass starts
// from the two tips, so a missed or coalesced signal, or blocks applied before
// the writer started, cost nothing. Each batch's rows and the new tip commit
// in one SQL transaction. While a batch commits, another goroutine reads the
// next batch and the BlockIndexer prepares it, so the write goroutine spends
// its time on the statements.
package indexer

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	rtrace "runtime/trace"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/tracing"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
)

// DefaultBatchBlocks is the default number of blocks per transaction.
const DefaultBatchBlocks = 500

// SparseBatchBytes is the block content a batch reads before it may stop at
// its block limit, when sparse batching is on. A batch of near-empty blocks
// holds few rows however many blocks it spans, and each commit pays a blob
// store sync, so such a batch keeps reading toward SparseBatchFactor times
// the block limit.
const SparseBatchBytes = 4 << 20

// SparseBatchFactor bounds how far past the block limit a sparse batch reads.
const SparseBatchFactor = 8

// ChainSource is the writer's view of the ledger and its canonical chain.
type ChainSource interface {
	// LedgerTip returns the ledger's durable tip. The writer never indexes
	// past it.
	LedgerTip(ctx context.Context) (ochainsync.Tip, error)
	// BlocksAfter returns up to limit canonical blocks that follow the block
	// after, ascending, through throughSlot inclusive. A zero after starts at
	// the first block. Positioning by the block rather than by its number
	// keeps Byron epoch boundary blocks, which share a number with a
	// neighbour, from being skipped or repeated.
	BlocksAfter(
		ctx context.Context,
		after indexerdb.Tip,
		throughSlot uint64,
		limit int,
	) ([]models.Block, error)
	// IsCanonical reports whether the block with this hash is on the
	// canonical chain.
	IsCanonical(ctx context.Context, hash []byte) (bool, error)
	// BlockByHash returns a stored block, canonical or not.
	BlockByHash(ctx context.Context, hash []byte) (models.Block, error)
}

// BlockIndexer writes the IndexerDB rows for blocks inside the writer's
// transaction. It must not commit or roll back txn.
type BlockIndexer interface {
	// Prepare starts the work on a batch that needs neither the writer's
	// transaction nor the rows of earlier batches, and returns at once. The
	// writer calls it for the next batch while the current one commits, so
	// it may run beside IndexBlocks.
	Prepare(ctx context.Context, blocks []models.Block) PreparedBlocks
	// IndexBlocks writes the rows of blocks, the next run of the blocks
	// batch was prepared from, in order.
	IndexBlocks(
		ctx context.Context,
		txn *database.Txn,
		batch PreparedBlocks,
		blocks []models.Block,
	) error
	// RollbackTo removes the rows of every block above point inside txn.
	RollbackTo(
		ctx context.Context,
		txn *database.Txn,
		point ocommon.Point,
	) error
}

// PreparedBlocks is a batch a BlockIndexer is preparing.
type PreparedBlocks interface {
	// Close stops the preparation and releases what it holds. The writer
	// calls it once for every prepared batch, indexed or not.
	Close()
}

// IndexAborter is an optional BlockIndexer capability: discarding the running
// state built up across IndexBlocks calls. The writer calls it whenever its
// transaction fails, since the rollback takes rows the running state covered.
type IndexAborter interface {
	AbortIndexing()
}

// BoundaryDonationRecorder is an optional BlockIndexer capability: recording,
// before the writer derives the boundary block opens, the treasury donations
// the ledger applies ahead of that boundary. The ledger applies the Leios
// closure an epoch-opening block certifies to the parent's ledger, before the
// boundary, so the closure's donations belong to the ending epoch and that
// boundary moves them into the treasury. Recorded after the boundary is
// derived, they would be credited by no boundary.
type BoundaryDonationRecorder interface {
	RecordBoundaryDonations(
		ctx context.Context,
		txn *database.Txn,
		block models.Block,
		endingEpoch uint64,
	) error
}

// WithdrawalCreditFolder folds the credits needed by a transaction before
// its withdrawals debit the account balances in the same transaction.
type WithdrawalCreditFolder func(
	context.Context,
	*database.Txn,
	lcommon.Transaction,
) error

// WithdrawalDebiter is an optional BlockIndexer capability. The writer
// enables reward debits, supplying a folder when it derives reward credits.
type WithdrawalDebiter interface {
	DebitWithdrawals(fold WithdrawalCreditFolder)
}

// Writer follows the ledger into the IndexerDB.
type Writer struct {
	store  *indexerdb.Store
	src    ChainSource
	idx    BlockIndexer
	derive *Deriver
	// precomputeStep computes one chunk of the round the next boundary
	// applies and reports whether chunks remain.
	precomputeStep func(context.Context, *database.Txn) (bool, error)
	genesis        func(ctx context.Context, txn *database.Txn) error
	logger         *slog.Logger
	batch          int
	// limit is the number of blocks the next batch reads. It falls below
	// batch while the blob store keeps refusing a batch for its size, and
	// climbs back as batches commit.
	limit int
	// sparse lets a batch read past limit while its blocks stay small.
	sparse bool
	// reach is how many times limit a sparse batch may read; it falls while
	// such batches are refused for their size.
	reach       int
	sparseBytes int
	wake        chan struct{}
	runMu       sync.Mutex
	progress    func(indexerdb.Tip, ochainsync.Tip)
	observe     func(indexerdb.Tip, ochainsync.Tip)
	// ancestorLost is called when a rollback is refused with
	// ErrNoRollbackAncestor.
	ancestorLost func()
	// fatal is called once when Run stops with ErrChainNotFromGenesis.
	fatal func(error)
	// failures is called after each Run pass with the number of
	// consecutive passes that failed with the same error, zero on success.
	failures func(int)
	// ahead is the batch being read and prepared while the current one
	// commits, if any.
	ahead *readAhead

	// deferDropLag and deferRebuildLag are the lag thresholds, in blocks, of
	// the deferred-index cycle; see WithDeferredIndexes.
	deferDropLag    uint64
	deferRebuildLag uint64
	// deferring is whether the cycle is open, read once from the durable
	// marker and kept in step with it afterwards.
	deferring    bool
	deferringSet bool
}

// NewWriter builds a writer. batchBlocks <= 0 selects DefaultBatchBlocks.
func NewWriter(
	store *indexerdb.Store,
	src ChainSource,
	idx BlockIndexer,
	logger *slog.Logger,
	batchBlocks int,
) *Writer {
	if batchBlocks <= 0 {
		batchBlocks = DefaultBatchBlocks
	}
	if logger == nil {
		logger = slog.Default()
	}
	w := &Writer{
		store:  store,
		src:    src,
		idx:    idx,
		logger: logger,
		batch:  batchBlocks,
		limit:  batchBlocks,
		wake:   make(chan struct{}, 1),

		deferDropLag:    DefaultDeferIndexLagBlocks,
		deferRebuildLag: DefaultRebuildIndexLagBlocks,
	}
	return w
}

// WithSparseBatches lets a batch read up to SparseBatchFactor times the block
// limit while the blocks it has read carry fewer than SparseBatchBytes of
// content, so ranges of near-empty blocks commit less often. Dense ranges keep
// the block limit.
func (w *Writer) WithSparseBatches() *Writer {
	w.sparse = true
	w.reach = SparseBatchFactor
	w.sparseBytes = SparseBatchBytes
	return w
}

// WithDeriver makes the writer derive the ledger facts itself: it crosses
// each epoch boundary of the blocks it indexes with the epoch engine, over the
// IndexerDB's own rows.
func (w *Writer) WithDeriver(d *Deriver) *Writer {
	w.derive = d
	w.precomputeStep = func(
		ctx context.Context,
		txn *database.Txn,
	) (bool, error) {
		if err := d.PrecomputeRewards(ctx, txn); err != nil {
			return false, fmt.Errorf("precompute rewards: %w", err)
		}
		return d.precomputePending(), nil
	}
	return w
}

// WithProgress sets a function called with the IndexerDB tip and the ledger
// tip after each committed batch and whenever a pass finds the IndexerDB
// caught up, for lag reporting.
func (w *Writer) WithProgress(fn func(indexerdb.Tip, ochainsync.Tip)) *Writer {
	w.progress = fn
	return w
}

// WithObserve sets a function called with the IndexerDB tip and the ledger tip
// at the start of each step, before any work on a batch. Unlike WithProgress
// it reports no movement, so it suits gauges that must not read as caught up
// while the first batch is still being prepared.
func (w *Writer) WithObserve(fn func(indexerdb.Tip, ochainsync.Tip)) *Writer {
	w.observe = fn
	return w
}

// WithRollbackAncestorLost sets a function called each time the writer stops
// with ErrNoRollbackAncestor, for alerting.
func (w *Writer) WithRollbackAncestorLost(fn func()) *Writer {
	w.ancestorLost = fn
	return w
}

// WithFatal sets a function Run calls when it stops on an error that no retry
// can clear, ErrChainNotFromGenesis, so the node can stop rather than serve
// an IndexerDB that will never catch up.
func (w *Writer) WithFatal(fn func(error)) *Writer {
	w.fatal = fn
	return w
}

// WithFailureReport sets a function called after each Run pass with the count
// of consecutive passes that failed with the same error, and zero once a pass
// succeeds. A batch the IndexerDB cannot take stalls the writer behind the
// same error indefinitely, which only a rising count shows.
func (w *Writer) WithFailureReport(fn func(int)) *Writer {
	w.failures = fn
	return w
}

// GenesisChain is an optional ChainSource capability: it reports whether the
// canonical chain starts at genesis, as opposed to a Mithril-imported state
// whose genesis outputs are already reflected in the ledger.
type GenesisChain interface {
	FromGenesis(ctx context.Context) (bool, error)
}

// WithGenesisSeed sets the function that writes the from-genesis state in the
// transaction of the first batch, when the IndexerDB is empty and the source
// chain starts at genesis.
func (w *Writer) WithGenesisSeed(
	seed func(ctx context.Context, txn *database.Txn) error,
) *Writer {
	w.genesis = seed
	return w
}

// Wake asks Run for another pass. Signals coalesce.
func (w *Writer) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run catches up, then again after each Wake, until ctx ends. A pass that
// fails is logged and retried with bounded backoff, or on the next wake,
// except one that fails with ErrChainNotFromGenesis, which ends Run.
func (w *Writer) Run(ctx context.Context) error {
	var lastErr string
	var consecutive int
	delay := time.Second
	for {
		err := w.CatchUp(ctx)
		if errors.Is(err, ErrChainNotFromGenesis) {
			w.logger.Error("indexer cannot start", "error", err)
			if w.fatal != nil {
				w.fatal(err)
			}
			return err
		}
		switch {
		case err == nil:
			lastErr, consecutive = "", 0
		case ctx.Err() == nil:
			if msg := err.Error(); msg == lastErr {
				consecutive++
			} else {
				lastErr, consecutive = msg, 1
			}
			w.logger.Error(
				"indexer catch-up failed",
				"error", err, "consecutive_failures", consecutive,
			)
		}
		if w.failures != nil && ctx.Err() == nil {
			w.failures(consecutive)
		}
		var timer *time.Timer
		var retry <-chan time.Time
		if err != nil && ctx.Err() == nil {
			timer = time.NewTimer(delay)
			retry = timer.C
			delay = min(2*delay, 30*time.Second)
		} else {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-retry:
		}
		if timer != nil {
			timer.Stop()
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

// ErrChainNotFromGenesis is returned when the IndexerDB is empty and the first
// block the ledger's database holds is not the chain's first block, as after a
// Mithril restore that kept only recent block history. The IndexerDB derives
// every fact by replaying blocks from genesis, so it cannot be built without
// the earlier blocks.
var ErrChainNotFromGenesis = errors.New(
	"indexer: the block history does not start at genesis, so the IndexerDB " +
		"cannot be derived; restore a snapshot with full block history",
)

// isNullHash reports a header's previous-hash field that names no block: the
// decoder reads a null field as the all-zero hash.
func isNullHash(h []byte) bool {
	for _, c := range h {
		if c != 0 {
			return false
		}
	}
	return true
}

// errForked reports that the chain changed under a batch.
var errForked = errors.New("indexer: chain changed under batch")

// errBatchShrunk reports that a batch exceeded the blob store's transaction
// size and the writer halved its batch size, so the step is worth repeating.
var errBatchShrunk = errors.New(
	"indexer: batch halved after oversized transaction",
)

// isTxnTooBig reports whether err is Badger refusing a transaction for its
// size. Some storage layers format the cause with %v rather than wrap it, so
// the message is matched as well.
func isTxnTooBig(err error) bool {
	return errors.Is(err, badger.ErrTxnTooBig) ||
		strings.Contains(err.Error(), badger.ErrTxnTooBig.Error())
}

// CatchUp runs one bounded pass: it moves the IndexerDB to the ledger's
// durable tip, rolling back first when its own tip left the canonical chain.
// It is also the form a one-off history replay takes.
func (w *Writer) CatchUp(ctx context.Context) error {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	defer w.dropAhead()
	if err := w.adoptLegacyCheckpoint(ctx); err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := w.step(ctx)
		if errors.Is(err, errForked) || errors.Is(err, errBatchShrunk) {
			continue
		}
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// ObserveTips reports the persisted tip against the ledger's to the observer
// without indexing anything. It may run beside Run, so the lag stays current
// while a pass is busy or blocked. It fails, reporting nothing, when either
// tip cannot be read or the persisted tip has left the canonical chain.
func (w *Writer) ObserveTips(ctx context.Context) error {
	if w.observe == nil {
		return nil
	}
	tip, err := w.store.Tip(nil)
	if err != nil {
		return fmt.Errorf("read indexer tip: %w", err)
	}
	if !tip.IsZero() {
		canonical, err := w.src.IsCanonical(ctx, tip.Hash)
		if err != nil {
			return fmt.Errorf("check indexer tip: %w", err)
		}
		if !canonical {
			return errors.New("indexer tip is not on the canonical chain")
		}
	}
	target, err := w.src.LedgerTip(ctx)
	if err != nil {
		return fmt.Errorf("read ledger tip: %w", err)
	}
	w.observe(tip, target)
	return nil
}

// step indexes one batch and reports whether the IndexerDB is at the ledger's
// tip.
func (w *Writer) step(ctx context.Context) (bool, error) {
	tip, err := w.store.Tip(nil)
	if err != nil {
		return false, fmt.Errorf("read indexer tip: %w", err)
	}
	if !tip.IsZero() {
		canonical, err := w.src.IsCanonical(ctx, tip.Hash)
		if err != nil {
			return false, fmt.Errorf("check indexer tip: %w", err)
		}
		if !canonical {
			if err := w.rollback(ctx, tip); err != nil {
				return false, err
			}
			return false, errForked
		}
	}
	target, err := w.src.LedgerTip(ctx)
	if err != nil {
		return false, fmt.Errorf("read ledger tip: %w", err)
	}
	// Observe before any work on the batch: a pass that spends its first
	// minutes in reward precomputation or an index rebuild would otherwise
	// leave the lag gauges at their zero defaults, which read as caught up.
	if w.observe != nil {
		w.observe(tip, target)
	}
	if err := w.manageDeferredIndexes(ctx, tip, target); err != nil {
		return false, err
	}
	if !tip.IsZero() &&
		(bytes.Equal(tip.Hash, target.Point.Hash) ||
			tip.Slot > target.Point.Slot) {
		w.report(tip, target)
		return true, nil
	}
	blocks, batch, err := w.nextBatch(ctx, tip, target.Point.Slot)
	if err != nil {
		return false, fmt.Errorf("read canonical blocks: %w", err)
	}
	if len(blocks) == 0 {
		return true, nil
	}
	defer batch.Close()
	// A chain switch between reading the tip and the blocks shows as a gap
	// in the links; rewind and read again rather than index across it.
	prev := tip.Hash
	for i, b := range blocks {
		if (i > 0 || !tip.IsZero()) && !bytes.Equal(b.PrevHash, prev) {
			return false, errForked
		}
		prev = b.Hash
	}
	if dijkstra(blocks...) {
		if err := w.buildHashIndexes(ctx, "Dijkstra blocks"); err != nil {
			return false, err
		}
	}
	last := blocks[len(blocks)-1]
	newTip := indexerdb.Tip{
		Slot:        last.Slot,
		BlockNumber: last.Number,
		Hash:        last.Hash,
	}
	// The chain always starts at genesis: a Mithril bootstrap is replayed
	// from the first block, never from an imported ledger state. The chain's
	// first block is a Byron block 0, or a later era's block with no previous
	// header hash; an empty IndexerDB that starts at any other block would
	// miss every fact the earlier blocks carry.
	if tip.IsZero() && blocks[0].Number != 0 && !isNullHash(blocks[0].PrevHash) {
		return false, fmt.Errorf(
			"%w: first stored block is number %d at slot %d",
			ErrChainNotFromGenesis, blocks[0].Number, blocks[0].Slot,
		)
	}
	if !bytes.Equal(last.Hash, target.Point.Hash) {
		w.readAhead(ctx, newTip, target.Point.Slot)
	}
	seed := tip.IsZero() && w.genesis != nil
	if d, ok := w.idx.(WithdrawalDebiter); ok {
		var fold WithdrawalCreditFolder
		if w.derive != nil {
			fold = w.derive.FoldWithdrawalCredits
		}
		d.DebitWithdrawals(fold)
	}
	if w.derive != nil && !seed {
		if err := w.precomputeBeforeBoundary(ctx, blocks); err != nil {
			w.dropAhead()
			w.derive.Reset()
			return false, err
		}
	}
	write := func(txn *database.Txn) error {
		if seed {
			if err := w.genesis(ctx, txn); err != nil {
				return fmt.Errorf("seed genesis state: %w", err)
			}
		}
		if w.derive != nil {
			if err := w.deriveAndIndex(ctx, txn, batch, blocks); err != nil {
				return err
			}
		} else if err := w.indexBlocks(ctx, txn, batch, blocks); err != nil {
			return err
		}
		if err := w.store.AddCheckpoint(newTip, txn); err != nil {
			return err
		}
		return w.store.SetTip(newTip, txn)
	}
	txn := w.store.Database().Transaction(ctx, true)
	err = withRegion(ctx, tracing.RegionIndexerBatch, func() error {
		return txn.Do(write)
	})
	if err != nil {
		// The batch read ahead follows a tip that was not committed.
		w.dropAhead()
		// Whatever step failed, the transaction rolled back every row the
		// indexer wrote, so the state it carried between calls is stale.
		if a, ok := w.idx.(IndexAborter); ok {
			a.AbortIndexing()
		}
		if w.derive != nil {
			w.derive.Reset()
		}
		// The same batch would fail the same way on every retry, so read
		// fewer blocks. A single block that is too big cannot shrink.
		if isTxnTooBig(err) && len(blocks) > 1 {
			if len(blocks) > w.limit {
				// A sparse batch read past the limit: shorten the reach
				// before the limit itself.
				w.reach = max(1, w.reach/2)
				w.logger.Warn(
					"indexer sparse batch too big for one blob transaction, shortening",
					"blocks",
					len(blocks),
					"reach",
					w.reach,
				)
				return false, errBatchShrunk
			}
			w.limit = len(blocks) / 2
			w.logger.Warn(
				"indexer batch too big for one blob transaction, halving",
				"blocks", len(blocks), "next_blocks", w.limit,
			)
			return false, errBatchShrunk
		}
		return false, fmt.Errorf("index blocks up to %d: %w", last.Number, err)
	}
	w.limit, w.reach = w.grownLimits()
	w.report(newTip, target)
	// Volatile blocks can leave the chain while the batch commits; the next
	// step's canonical check catches that and rolls back.
	return false, nil
}

// grownLimits are the block limit and sparse reach after a batch commits:
// both climb back toward their maximum.
func (w *Writer) grownLimits() (limit, reach int) {
	return min(2*w.limit, w.batch), min(2*w.reach, SparseBatchFactor)
}

// readAhead is the batch after the one being written, read and being
// prepared while that one commits.
type readAhead struct {
	// after is the hash of the block the batch follows: the tip the current
	// batch commits.
	after  []byte
	done   chan struct{}
	blocks []models.Block
	batch  PreparedBlocks
	err    error
}

// readAhead starts reading and preparing the batch that follows after, the
// tip the current batch commits. It reads with the limits that batch's commit
// leaves, since it is used only once that commit succeeds. At most one batch
// is read ahead, so the work in flight is the batch being written and the one
// after it.
func (w *Writer) readAhead(
	ctx context.Context,
	after indexerdb.Tip,
	throughSlot uint64,
) {
	limit, reach := w.grownLimits()
	a := &readAhead{after: after.Hash, done: make(chan struct{})}
	w.ahead = a
	go func() {
		defer close(a.done)
		a.err = withRegion(ctx, tracing.RegionIndexerReadBlocks, func() error {
			var err error
			a.blocks, err = w.readBlocks(ctx, after, throughSlot, limit, reach)
			return err
		})
		if a.err == nil && len(a.blocks) > 0 {
			a.batch = w.idx.Prepare(ctx, a.blocks)
		}
	}()
}

// nextBatch returns the batch that follows tip and its preparation: the batch
// read ahead when it follows tip, or a fresh read. A batch read ahead that
// failed is read again, since its read raced the commit it followed.
func (w *Writer) nextBatch(
	ctx context.Context,
	tip indexerdb.Tip,
	throughSlot uint64,
) ([]models.Block, PreparedBlocks, error) {
	if a := w.ahead; a != nil {
		w.ahead = nil
		<-a.done
		if a.err == nil && len(a.blocks) > 0 && bytes.Equal(a.after, tip.Hash) {
			current, err := w.aheadCurrent(ctx, a.blocks, throughSlot)
			if err != nil {
				a.close()
				return nil, nil, err
			}
			if current {
				return a.blocks, a.batch, nil
			}
		}
		a.close()
	}
	var blocks []models.Block
	err := withRegion(ctx, tracing.RegionIndexerReadBlocks, func() error {
		var err error
		blocks, err = w.readBlocks(ctx, tip, throughSlot, w.limit, w.reach)
		return err
	})
	if err != nil || len(blocks) == 0 {
		return nil, nil, err
	}
	return blocks, w.idx.Prepare(ctx, blocks), nil
}

// aheadCurrent reports whether a batch read ahead still belongs to the ledger's
// chain through throughSlot. A ledger rollback after the read leaves a batch
// that still links from the committed tip but reaches blocks the ledger
// abandoned; the batch's links hold, so a canonical last block proves the
// rest.
func (w *Writer) aheadCurrent(
	ctx context.Context,
	blocks []models.Block,
	throughSlot uint64,
) (bool, error) {
	last := blocks[len(blocks)-1]
	if last.Slot > throughSlot {
		return false, nil
	}
	return w.src.IsCanonical(ctx, last.Hash)
}

func (a *readAhead) close() {
	if a.batch != nil {
		a.batch.Close()
	}
}

// dropAhead discards the batch read ahead, waiting for its read to end.
func (w *Writer) dropAhead() {
	if a := w.ahead; a != nil {
		w.ahead = nil
		<-a.done
		a.close()
	}
}

// readBlocks reads the batch after tip with a block limit and, for a sparse
// batch, a reach. A sparse batch that fills its block limit with fewer than
// w.sparseBytes of content keeps reading, limit blocks at a time, until it has
// that much content or reach times the limit. The links are checked across
// the whole batch afterwards, so a chain switch between reads shows as a gap.
func (w *Writer) readBlocks(
	ctx context.Context,
	tip indexerdb.Tip,
	throughSlot uint64,
	limit, reach int,
) ([]models.Block, error) {
	blocks, err := w.src.BlocksAfter(ctx, tip, throughSlot, limit)
	if err != nil || !w.sparse {
		return blocks, err
	}
	size := 0
	for _, b := range blocks {
		size += len(b.Cbor)
	}
	maxBlocks := limit * reach
	for len(blocks) > 0 && len(blocks)%limit == 0 &&
		len(blocks) < maxBlocks && size < w.sparseBytes {
		last := blocks[len(blocks)-1]
		more, err := w.src.BlocksAfter(ctx, indexerdb.Tip{
			Slot: last.Slot, BlockNumber: last.Number, Hash: last.Hash,
		}, throughSlot, limit)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			// The block this read continues from can be rolled back and
			// deleted after the previous read returned it. The prefix
			// already read is a valid batch; the next step re-reads from
			// the committed tip and meets any lasting error itself.
			break
		}
		for _, b := range more {
			size += len(b.Cbor)
		}
		blocks = append(blocks, more...)
		if len(more) < limit {
			break
		}
	}
	return blocks, nil
}

func (w *Writer) report(tip indexerdb.Tip, ledgerTip ochainsync.Tip) {
	if w.progress != nil {
		w.progress(tip, ledgerTip)
	}
}

// rollback moves the IndexerDB to a block on the canonical chain that its
// tip descends from, in one transaction with the row removal. The exact
// ancestor is found by walking parent links while the abandoned blocks are
// still stored; once the ledger has dropped them, the newest checkpoint still
// on the chain stands in, which can be earlier but never wrong.
func (w *Writer) rollback(ctx context.Context, tip indexerdb.Tip) error {
	ancestor, found, err := w.ancestorByParents(ctx, tip)
	if err != nil {
		return err
	}
	if !found {
		ancestor, err = w.ancestorByCheckpoint(ctx)
		if err != nil {
			return err
		}
		if ancestor.IsZero() {
			if err := w.requireReplayableOrigin(ctx, tip); err != nil {
				return err
			}
		}
	}
	return w.moveBack(ctx, tip, ancestor)
}

// ErrNoRollbackAncestor is returned when the IndexerDB's tip left the
// canonical chain and no stored block or checkpoint is still on it, on a chain
// that does not start at genesis. Rolling back to the origin would discard
// history the ledger cannot replay, so the writer stops instead.
var ErrNoRollbackAncestor = errors.New(
	"indexer: no rollback ancestor on a chain that does not start at genesis",
)

// requireReplayableOrigin refuses a rollback to the origin when the chain
// cannot be indexed again from its first block.
func (w *Writer) requireReplayableOrigin(
	ctx context.Context,
	tip indexerdb.Tip,
) error {
	gc, ok := w.src.(GenesisChain)
	if !ok {
		return nil
	}
	fromGenesis, err := gc.FromGenesis(ctx)
	if err != nil {
		return fmt.Errorf("read chain origin: %w", err)
	}
	if fromGenesis {
		return nil
	}
	w.logger.Error(
		"indexer cannot roll back: no ancestor on the canonical chain",
		"tip_slot", tip.Slot, "tip_hash", hex.EncodeToString(tip.Hash),
	)
	if w.ancestorLost != nil {
		w.ancestorLost()
	}
	return fmt.Errorf("%w: tip slot %d", ErrNoRollbackAncestor, tip.Slot)
}

// RollbackTo removes everything the IndexerDB holds past target, a block of
// the ledger's canonical chain, in one transaction. It does nothing when the
// IndexerDB's tip is not past target. A tip that left the canonical chain is
// first rolled back to its canonical ancestor, so the rows kept at or below
// target are canonical too.
//
// It runs while the ledger still stores the blocks being abandoned, which is
// what lets the first step find the exact ancestor by parent links. It must
// not run beside Run.
func (w *Writer) RollbackTo(ctx context.Context, target indexerdb.Tip) error {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	tip, err := w.store.Tip(nil)
	if err != nil {
		return fmt.Errorf("read indexer tip: %w", err)
	}
	if tip.IsZero() {
		return nil
	}
	canonical, err := w.src.IsCanonical(ctx, tip.Hash)
	if err != nil {
		return fmt.Errorf("check indexer tip: %w", err)
	}
	if !canonical {
		if err := w.rollback(ctx, tip); err != nil {
			return err
		}
		if tip, err = w.store.Tip(nil); err != nil {
			return fmt.Errorf("read indexer tip: %w", err)
		}
	}
	if tip.IsZero() || tip.Slot <= target.Slot {
		return nil
	}
	return w.moveBack(ctx, tip, target)
}

// moveBack removes the rows past ancestor and sets the tip to it, in one
// transaction.
func (w *Writer) moveBack(
	ctx context.Context,
	tip, ancestor indexerdb.Tip,
) error {
	point := ocommon.Point{Slot: ancestor.Slot, Hash: ancestor.Hash}
	txn := w.store.Database().Transaction(ctx, true)
	err := txn.Do(func(txn *database.Txn) error {
		if w.derive != nil {
			if err := w.derive.BeforeRollback(ctx, txn, point.Slot); err != nil {
				return err
			}
		}
		if err := w.idx.RollbackTo(ctx, txn, point); err != nil {
			return err
		}
		if w.derive != nil {
			if err := w.derive.RollbackTo(ctx, txn, point.Slot); err != nil {
				return fmt.Errorf("roll back derived facts: %w", err)
			}
		}
		if err := w.store.DropCheckpointsAbove(ancestor.BlockNumber, txn); err != nil {
			return err
		}
		return w.store.SetTip(ancestor, txn)
	})
	if w.derive != nil {
		w.derive.Reset()
	}
	if err != nil {
		return fmt.Errorf(
			"roll back indexer to slot %d: %w",
			ancestor.Slot,
			err,
		)
	}
	w.logger.Info(
		"indexer rolled back",
		"from_slot", tip.Slot, "to_slot", ancestor.Slot,
	)
	return nil
}

// ancestorByParents walks parent links from tip to the first canonical
// block. found is false when a block on the way is no longer stored.
func (w *Writer) ancestorByParents(
	ctx context.Context,
	tip indexerdb.Tip,
) (ancestor indexerdb.Tip, found bool, err error) {
	cur, err := w.src.BlockByHash(ctx, tip.Hash)
	if errors.Is(err, models.ErrBlockNotFound) {
		return indexerdb.Tip{}, false, nil
	}
	if err != nil {
		return indexerdb.Tip{}, false, fmt.Errorf(
			"load indexer tip block: %w",
			err,
		)
	}
	// An empty PrevHash is the first block: roll back to nothing.
	for len(cur.PrevHash) != 0 {
		parent, err := w.src.BlockByHash(ctx, cur.PrevHash)
		if errors.Is(err, models.ErrBlockNotFound) {
			return indexerdb.Tip{}, false, nil
		}
		if err != nil {
			return indexerdb.Tip{}, false, fmt.Errorf(
				"walk back from indexer tip: %w",
				err,
			)
		}
		canonical, err := w.src.IsCanonical(ctx, parent.Hash)
		if err != nil {
			return indexerdb.Tip{}, false, fmt.Errorf("check ancestor: %w", err)
		}
		if canonical {
			return indexerdb.Tip{
				Slot: parent.Slot, BlockNumber: parent.Number, Hash: parent.Hash,
			}, true, nil
		}
		cur = parent
	}
	return indexerdb.Tip{}, true, nil
}

// ancestorByCheckpoint returns the newest recorded checkpoint on the
// canonical chain, or the zero tip when none is.
func (w *Writer) ancestorByCheckpoint(
	ctx context.Context,
) (indexerdb.Tip, error) {
	checkpoints, err := w.store.Checkpoints(nil)
	if err != nil {
		return indexerdb.Tip{}, fmt.Errorf("read indexer checkpoints: %w", err)
	}
	for _, cp := range checkpoints {
		canonical, err := w.src.IsCanonical(ctx, cp.Hash)
		if err != nil {
			return indexerdb.Tip{}, fmt.Errorf("check checkpoint: %w", err)
		}
		if canonical {
			return cp, nil
		}
	}
	return indexerdb.Tip{}, nil
}

// legacyBackfillPhase is the phase name the former history backfill used for
// its checkpoint.
const legacyBackfillPhase = "metadata"

// adoptLegacyCheckpoint seeds an empty tip from a checkpoint a previous
// history backfill left in this store, so an adopted database resumes where
// that backfill stopped instead of replaying from genesis. A checkpoint whose
// block is no longer canonical is ignored: the rows past the fork point are
// not reachable from a tip.
func (w *Writer) adoptLegacyCheckpoint(ctx context.Context) error {
	tip, err := w.store.Tip(nil)
	if err != nil {
		return fmt.Errorf("read indexer tip: %w", err)
	}
	if !tip.IsZero() {
		return nil
	}
	cp, err := w.store.Database().Metadata().GetBackfillCheckpoint(
		legacyBackfillPhase, nil,
	)
	if err != nil {
		return fmt.Errorf("read legacy backfill checkpoint: %w", err)
	}
	if cp == nil || len(cp.LastBlockHash) == 0 {
		return nil
	}
	canonical, err := w.src.IsCanonical(ctx, cp.LastBlockHash)
	if err != nil {
		return fmt.Errorf("check legacy checkpoint: %w", err)
	}
	if !canonical {
		return nil
	}
	blk, err := w.src.BlockByHash(ctx, cp.LastBlockHash)
	if err != nil {
		return fmt.Errorf("load legacy checkpoint block: %w", err)
	}
	seeded := indexerdb.Tip{
		Slot:        blk.Slot,
		BlockNumber: blk.Number,
		Hash:        blk.Hash,
	}
	txn := w.store.Database().Transaction(ctx, true)
	return txn.Do(func(txn *database.Txn) error {
		return w.store.SetTip(seeded, txn)
	})
}

// withRegion runs fn inside a runtime/trace region and ends the region on the
// way out even when fn panics. Txn.Do recovers a panic from its function, so a
// region ended only on the normal path would stay open while the enclosing
// batch region ends; the trace parser rejects that end as a misuse and drops
// every region after it.
func withRegion(ctx context.Context, name string, fn func() error) error {
	defer rtrace.StartRegion(ctx, name).End()
	return fn()
}

func (w *Writer) indexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch PreparedBlocks,
	blocks []models.Block,
) error {
	defer rtrace.StartRegion(ctx, tracing.RegionIndexerIndexBlocks).End()
	return w.idx.IndexBlocks(ctx, txn, batch, blocks)
}

// precomputeBeforeBoundary finishes the reward round the next boundary
// applies, one chunk per committed transaction, when blocks cross that
// boundary. A catch-up batch spans many blocks, so the one chunk each batch
// computes leaves most of a round to the boundary, and the rollover
// transaction would write all of it at once: a SQLite WAL cannot be
// checkpointed past an open transaction, and every page read searches the
// frames it holds.
func (w *Writer) precomputeBeforeBoundary(
	ctx context.Context,
	blocks []models.Block,
) error {
	read := w.store.Database().Transaction(ctx, false)
	n, err := w.derive.Split(read, blocks)
	read.Release()
	if err != nil || n == len(blocks) {
		return err
	}
	// The reward update window is judged by the tip, which is still the
	// previous batch's last block. The blocks ahead of the boundary are
	// indexed in the crossing batch's transaction, so judge it by the last
	// of them, or a batch that passes the window there runs no chunk here.
	// The crossing batch's BeginBatch clears the tip again.
	if n > 0 {
		w.derive.Indexed(blocks[n-1])
	}
	for {
		pending := false
		txn := w.store.Database().Transaction(ctx, true)
		err := withRegion(ctx, tracing.RegionIndexerBatch, func() error {
			return txn.Do(func(txn *database.Txn) error {
				var err error
				pending, err = w.precomputeStep(ctx, txn)
				return err
			})
		})
		if err != nil || !pending {
			return err
		}
	}
}

// deriveAndIndex indexes blocks, crossing every epoch boundary they contain
// first: the boundary's facts are derived before the block that opens the new
// epoch is indexed.
func (w *Writer) deriveAndIndex(
	ctx context.Context,
	txn *database.Txn,
	batch PreparedBlocks,
	blocks []models.Block,
) error {
	if err := w.derive.BeginBatch(ctx, txn); err != nil {
		return fmt.Errorf("compact reward credits: %w", err)
	}
	rest := blocks
	for len(rest) > 0 {
		n, err := w.derive.Split(txn, rest)
		if err != nil {
			return err
		}
		if n > 0 {
			if err := w.indexBlocks(ctx, txn, batch, rest[:n]); err != nil {
				return err
			}
			w.derive.Indexed(rest[n-1])
			// The reward update window is judged by the newest indexed block,
			// so a segment that first passes the window before its epoch's
			// boundary still computes a chunk ahead of it.
			if err := w.derive.PrecomputeRewards(ctx, txn); err != nil {
				return fmt.Errorf("precompute rewards: %w", err)
			}
			rest = rest[n:]
			continue
		}
		if rec, ok := w.idx.(BoundaryDonationRecorder); ok {
			if ending, ok := w.derive.CurrentEpoch(); ok {
				if err := rec.RecordBoundaryDonations(
					ctx, txn, rest[0], ending,
				); err != nil {
					return fmt.Errorf("record boundary donations: %w", err)
				}
			}
		}
		err = withRegion(ctx, tracing.RegionIndexerCopyFacts, func() error {
			return w.derive.Cross(ctx, txn, rest[0])
		})
		if err != nil {
			return fmt.Errorf("derive ledger facts: %w", err)
		}
	}
	return nil
}
