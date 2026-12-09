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

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	dledger "github.com/blinklabs-io/dingo/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

var (
	_ indexer.BlockIndexer      = (*Backfill)(nil)
	_ indexer.IndexAborter      = (*Backfill)(nil)
	_ indexer.WithdrawalDebiter = (*Backfill)(nil)
)

// DebitWithdrawals enables debits against indexed reward balances and folds
// deferred credits first when the writer supplies a folder.
func (b *Backfill) DebitWithdrawals(fold indexer.WithdrawalCreditFolder) {
	b.debitWithdrawals = true
	b.foldWithdrawalCredits = fold
}

func (b *Backfill) prepareWithdrawalDebit(
	ctx context.Context,
	txn *database.Txn,
	tx lcommon.Transaction,
) error {
	if b.foldWithdrawalCredits == nil {
		return nil
	}
	if err := b.foldWithdrawalCredits(ctx, txn, tx); err != nil {
		return fmt.Errorf("credit withdrawn rewards: %w", err)
	}
	return nil
}

// AbortIndexing drops the running nonce and epoch state, so the next
// IndexBlocks call rebuilds it from the stored parent.
func (b *Backfill) AbortIndexing() {
	b.indexPrimed = false
}

// Prepare starts decoding blocks, computing their transaction offsets and
// preparing their transactions' rows on several goroutines, and returns at
// once. All of it depends only on the block bytes, so the writer prepares the
// next batch while the current one commits.
func (b *Backfill) Prepare(
	ctx context.Context,
	blocks []models.Block,
) indexer.PreparedBlocks {
	return b.decodeBlocks(ctx, blocks, defaultDecodeBytes)
}

// IndexBlocks writes the history rows of consecutive canonical blocks inside
// txn, so the indexer writer can commit rows and tip together. blocks is the next run of the
// blocks batch was prepared from. The first block of a call must follow the
// previous call's last block, or follow the writer's tip after a rollback;
// the running nonce and epoch state are rebuilt from the stored parent in the
// second case.
func (b *Backfill) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) (retErr error) {
	b.indexedTxs = 0
	if len(blocks) == 0 {
		return nil
	}
	dec, ok := batch.(*blockDecoder)
	if !ok {
		return fmt.Errorf("indexing blocks: batch of type %T", batch)
	}
	defer func() {
		// The writer rolls txn back on error, taking the rows with it; the
		// running nonce and epoch tracking must not keep what they covered.
		if retErr != nil {
			b.indexPrimed = false
		}
	}()
	if err := b.refreshEpochs(txn); err != nil {
		return err
	}
	if !b.indexPrimed {
		if err := b.primeIndexing(ctx, txn, blocks[0]); err != nil {
			return err
		}
	}
	b.batchTxnEstimatedBytes = 0
	if b.delegatorInactivityEnabled {
		b.witnessed = &witnessedAccounts{
			epoch: map[string]uint64{},
			refs:  map[string]models.StakeCredentialRef{},
		}
		defer func() { b.witnessed = nil }()
	}
	acc := b.db.NewBatchAccumulator()
	if tracker, ok := acc.(interface{ EnableSizeTracking() }); ok {
		tracker.EnableSizeTracking()
	}
	// The writer may index a batch in several calls, each with its own
	// accumulator, so identities are resolved for this call's blocks only.
	end := dec.next + len(blocks)
	for _, blk := range blocks {
		if err := ctx.Err(); err != nil {
			return err
		}
		if dec.next >= dec.resolved {
			txHashes, blockHashes, err := dec.identitiesAhead(ctx, end)
			if err != nil {
				return err
			}
			if err := b.db.ResolveBatchIdentities(
				acc, txn, txHashes, blockHashes,
			); err != nil {
				return fmt.Errorf("resolving batch identities: %w", err)
			}
		}
		decoded, err := dec.take(ctx, blk)
		if err != nil {
			return err
		}
		b.batchTxnEstimatedBytes += int64(len(blk.Cbor))
		err = b.indexBlock(ctx, txn, acc, blk, &decoded)
		if err != nil {
			return fmt.Errorf("indexing block at slot %d: %w", blk.Slot, err)
		}
	}
	if err := b.db.FlushBatch(acc, txn); err != nil {
		return fmt.Errorf("flushing indexed rows: %w", err)
	}
	if b.witnessed != nil {
		if err := b.renewWitnessed(ctx, txn); err != nil {
			return err
		}
	}
	b.indexBatches++
	return nil
}

// decodedBlock is a block built ahead of the write transaction: decoded, with
// its op-cert counter, its transactions, their offsets when it has any, and
// the rows prepared for each body they apply. ready is closed once the
// fields are set.
type decodedBlock struct {
	parsed   gledger.Block
	opCert   opCertCounter
	txs      []lcommon.Transaction
	offsets  *database.BlockIngestionResult
	prepared []*database.PreparedTransaction
	// preparedBytes is the estimated size of prepared, which counts toward
	// the decode budget while the writer has not taken the block.
	preparedBytes int
	err           error
	offsetsErr    error
	ready         chan struct{}
}

// opCertCounter is a block issuer's certificate counter, as
// dledger.BlockOpCertCounter reads it.
type opCertCounter struct {
	pool        lcommon.PoolKeyHash
	issueNumber uint64
	has         bool
	err         error
}

// build decodes blk and derives everything about it that depends only on its
// bytes.
func (b *Backfill) build(blk models.Block, out *decodedBlock) {
	out.parsed, out.err = models.DecodeBlockCbor(
		blk.Type, blk.Cbor,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	if out.err != nil {
		return
	}
	c := &out.opCert
	c.pool, c.issueNumber, c.has, c.err = dledger.BlockOpCertCounter(out.parsed)
	out.txs = out.parsed.Transactions()
	if len(out.txs) == 0 {
		return
	}
	out.offsets, out.offsetsErr = database.NewBlockIndexer(
		blk.Slot, blk.Hash,
	).ComputeOffsets(blk.Cbor, out.parsed)
	if out.offsetsErr != nil || b.db == nil {
		return
	}
	// A block whose positions overflow fails in the write, which derives
	// its rows itself.
	stored, err := storedTransactions(out.txs)
	if err != nil {
		return
	}
	for _, st := range stored {
		for i, level := range st.levels {
			p := b.db.PrepareTransaction(
				level, blk.Slot,
				uint32(st.base+uint64(i)), //nolint:gosec // storedTransactions bounds it
				out.offsets,
			)
			out.prepared = append(out.prepared, p)
			out.preparedBytes += int(p.EstimatedSizeBytes())
		}
	}
}

// defaultDecodeBytes bounds the block bytes, and the estimated bytes of the
// rows prepared from them, a batch holds ahead of the writer. The writer
// holds at most two batches, the one it writes and the one it prepares, so
// twice this, plus one block's prepared rows per worker, bounds them in
// memory.
const defaultDecodeBytes = 32 << 20

// blockDecoder decodes a batch's blocks ahead of the writer.
type blockDecoder struct {
	blocks []models.Block
	out    []decodedBlock
	// next is the block IndexBlocks takes next, and resolved the first
	// block whose identities identitiesAhead has not returned.
	next     int
	resolved int

	mu   sync.Mutex
	cond *sync.Cond
	// claimed is the number of blocks the workers have taken, in order;
	// held is the bytes of the claimed blocks the writer has not taken,
	// with the prepared rows of those already built.
	claimed int
	held    int
	budget  int
	closed  bool
	wg      sync.WaitGroup
}

// decodeBlocks decodes a batch's blocks, computes their transaction offsets
// and prepares their transactions' rows on several goroutines, in block
// order, and returns at once. The writer waits on each block's ready channel
// as it reaches it, and errors stay with their block, so failures are
// reported where the serial loop would have met them. The workers claim a
// block while the block bytes and prepared rows the writer has not taken
// leave room for its bytes within the decode budget, and always claim the
// block it waits on. The caller must call Close once the writer is done.
func (b *Backfill) decodeBlocks(
	ctx context.Context,
	blocks []models.Block,
	budget int,
) *blockDecoder {
	workers := min(max(runtime.GOMAXPROCS(0)/2, 1), 8, len(blocks))
	d := &blockDecoder{
		blocks: blocks,
		out:    make([]decodedBlock, len(blocks)),
		budget: budget,
	}
	d.cond = sync.NewCond(&d.mu)
	for i := range d.out {
		d.out[i].ready = make(chan struct{})
	}
	for range workers {
		d.wg.Go(func() {
			for {
				i, ok := d.claim()
				if !ok {
					return
				}
				if ctx.Err() == nil {
					b.build(blocks[i], &d.out[i])
				}
				// A block is claimed by its own bytes; its prepared rows
				// hold the budget from when they exist.
				if n := d.out[i].preparedBytes; n > 0 {
					d.mu.Lock()
					d.held += n
					d.mu.Unlock()
				}
				close(d.out[i].ready)
			}
		})
	}
	return d
}

// claim takes the next block for a worker once the budget has room for it.
// Blocks are claimed in order, so the block the writer waits on is claimed
// whenever the writer has taken every block before it: a block that alone
// exceeds the budget is claimed once nothing else is held.
func (d *blockDecoder) claim() (int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for {
		if d.closed || d.claimed == len(d.blocks) {
			return 0, false
		}
		size := len(d.blocks[d.claimed].Cbor)
		if d.held == 0 || d.held+size <= d.budget {
			d.held += size
			d.claimed++
			return d.claimed - 1, true
		}
		d.cond.Wait()
	}
}

// take waits for the next block of the batch, which must be blk, and hands
// it to the writer, freeing its share of the budget.
func (d *blockDecoder) take(
	ctx context.Context,
	blk models.Block,
) (decodedBlock, error) {
	i := d.next
	if i >= len(d.blocks) || !bytes.Equal(d.blocks[i].Hash, blk.Hash) {
		return decodedBlock{}, fmt.Errorf(
			"indexing block at slot %d: not the next prepared block", blk.Slot,
		)
	}
	select {
	case <-d.out[i].ready:
	case <-ctx.Done():
		return decodedBlock{}, ctx.Err()
	}
	d.next++
	out := d.out[i]
	d.out[i] = decodedBlock{}
	d.mu.Lock()
	d.held -= len(blk.Cbor) + out.preparedBytes
	d.mu.Unlock()
	d.cond.Broadcast()
	return out, nil
}

// identitiesAhead waits for the next block, then returns the hashes of the
// transactions, and of the blocks holding them, from it through the last
// block before end decoded without a gap, so the writer resolves their
// identity rows together. A block that failed to decode ends the run; take
// reports it.
func (d *blockDecoder) identitiesAhead(
	ctx context.Context,
	end int,
) (txHashes, blockHashes [][]byte, err error) {
	end = min(end, len(d.blocks))
	if d.next >= end {
		return nil, nil, nil
	}
	select {
	case <-d.out[d.next].ready:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}
	i := d.next
	for ; i < end; i++ {
		if i > d.next {
			select {
			case <-d.out[i].ready:
			default:
				d.resolved = i
				return txHashes, blockHashes, nil
			}
		}
		out := &d.out[i]
		if out.err != nil {
			i++
			break
		}
		if len(out.txs) == 0 {
			continue
		}
		blockHashes = append(blockHashes, d.blocks[i].Hash)
		for _, tx := range out.txs {
			for _, level := range dledger.TransactionLevelsForApply(tx) {
				txHashes = append(txHashes, level.Hash().Bytes())
			}
		}
	}
	d.resolved = i
	return txHashes, blockHashes, nil
}

// Close ends the workers early and waits for them.
func (d *blockDecoder) Close() {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	d.cond.Broadcast()
	d.wg.Wait()
}

func (b *Backfill) indexBlock(
	ctx context.Context,
	txn *database.Txn,
	acc database.BatchAccumulator,
	blk models.Block,
	decoded *decodedBlock,
) error {
	if decoded.err == nil && decoded.parsed == nil {
		// A worker skipped this block after cancellation.
		if err := ctx.Err(); err != nil {
			return err
		}
		b.build(blk, decoded)
	}
	parsed := decoded.parsed
	if decoded.err != nil {
		return fmt.Errorf("parsing block: %w", decoded.err)
	}
	point := ocommon.NewPoint(blk.Slot, blk.Hash)
	// One row per block its issuer's certificate counter, as the ledger
	// records it when it applies the block. Every block has one, including
	// those without transactions.
	opCert := decoded.opCert
	if opCert.err != nil {
		return fmt.Errorf("reading block op-cert counter: %w", opCert.err)
	}
	if opCert.has {
		if err := b.db.UpdatePoolOpCertSequenceBatched(
			ctx, opCert.pool, opCert.issueNumber, blk.Slot, acc, txn,
		); err != nil {
			return fmt.Errorf("recording op-cert counter: %w", err)
		}
	}
	closure, err := dledger.LoadCertifiedClosure(
		ctx, b.closureSource(), parsed,
	)
	if err != nil {
		return fmt.Errorf("loading certified closure: %w", err)
	}
	if closure != nil && len(decoded.txs) != 0 {
		return errors.New(
			"certifying block also contains ranking-block transactions",
		)
	}
	epochId, eraId := b.slotToEpoch(blk.Slot)
	isNewEpoch := epochId != b.lastEpochId
	if closure != nil && isNewEpoch {
		// The ledger applies the closure of a ranking block that starts an
		// epoch to the parent's ledger, before the epoch boundary, so it sees
		// the previous epoch's parameters and is dated at the parent's slot.
		prevEra, prevPP := b.blockEraParams(
			b.lastEpochId, b.currentEraId, uint(parsed.Era().Id),
		)
		parentSlot := closure.EndorserBlockSlot
		if err := b.indexClosure(
			ctx, txn, acc, closure, point, b.lastEpochId, prevEra, prevPP,
			&parentSlot,
		); err != nil {
			return fmt.Errorf("indexing certified closure: %w", err)
		}
	}
	if isNewEpoch {
		if err := b.resolvePParamsThrough(ctx, epochId, txn); err != nil {
			return fmt.Errorf(
				"resolving protocol parameters for epoch %d: %w", epochId, err,
			)
		}
		b.processEpochBoundary(epochId, eraId)
	}
	if err := b.computeBlockNonce(
		parsed, point, eraId, isNewEpoch || b.indexChainStart, acc, txn,
	); err != nil {
		return err
	}
	b.indexChainStart = false
	if closure != nil {
		if isNewEpoch {
			return nil
		}
		txEraId, pp := b.blockEraParams(epochId, eraId, uint(parsed.Era().Id))
		if err := b.indexClosure(
			ctx, txn, acc, closure, point, epochId, txEraId, pp, nil,
		); err != nil {
			return fmt.Errorf("indexing certified closure: %w", err)
		}
		return nil
	}
	if len(decoded.txs) == 0 {
		return nil
	}
	txEraId, pp := b.blockEraParams(epochId, eraId, uint(parsed.Era().Id))
	if decoded.offsetsErr != nil {
		return fmt.Errorf("computing offsets: %w", decoded.offsetsErr)
	}
	// Rows and tip commit together, so no committed row can lie past the
	// tip; consumed-input recovery is needed only for the first batch after
	// the writer adopted rows from an interrupted backfill.
	if err := b.processPreparedBlockTxs(
		ctx, decoded.txs, decoded.prepared, point, epochId, txEraId, pp,
		decoded.offsets, acc, txn,
		b.indexBatches > 0,
	); err != nil {
		return err
	}
	return b.recordDonation(decoded.txs, blk.Slot, epochId, txn)
}

// recordDonation records the treasury donation of txs at slot in epoch, as
// the ledger does for each block it applies. The IndexerDB derives its own
// epoch boundaries, which move the ended epoch's recorded donations into the
// treasury; without the row its treasury falls behind the ledger's.
func (b *Backfill) recordDonation(
	txs []lcommon.Transaction,
	slot uint64,
	epoch uint64,
	txn *database.Txn,
) error {
	var total uint64
	for _, tx := range txs {
		donation, err := dledger.TransactionDonation(tx)
		if err != nil {
			return err
		}
		if donation > math.MaxUint64-total {
			return errors.New("block treasury donations overflow")
		}
		total += donation
	}
	if total == 0 {
		return nil
	}
	if err := b.db.Metadata().AddNetworkDonation(
		slot, epoch, total, txn.Metadata(),
	); err != nil {
		return fmt.Errorf("recording treasury donation: %w", err)
	}
	return nil
}

// refreshEpochs re-reads the epoch list, which grows as the ledger crosses
// boundaries, keeping the resolved protocol parameters. It reads through txn:
// the epoch rows of a batch are copied inside it and not yet committed.
//
// The list is read in full only when the newest stored epoch differs from the
// newest one held. Rows are only appended at the end or deleted from it by a
// rollback, so a newest row equal in every column means the list is unchanged.
func (b *Backfill) refreshEpochs(txn *database.Txn) error {
	if n := len(b.epochs); n > 0 && b.pparamsCache != nil {
		latest, err := b.db.GetLatestEpoch(txn)
		if err != nil {
			return fmt.Errorf("loading latest epoch: %w", err)
		}
		if latest != nil && reflect.DeepEqual(*latest, b.epochs[n-1]) {
			return nil
		}
	}
	epochs, err := b.db.GetEpochs(txn)
	if err != nil {
		return fmt.Errorf("loading epochs: %w", err)
	}
	b.epochs = epochs
	if b.pparamsCache == nil {
		b.pparamsCache = make(map[uint64]lcommon.ProtocolParameters)
	}
	return nil
}

// primeIndexing sets the running state to the point before first: the
// beginning of the chain, or the stored parent block.
func (b *Backfill) primeIndexing(
	ctx context.Context,
	txn *database.Txn,
	first models.Block,
) error {
	b.epochIdx = 0
	b.runningNonce = nil
	b.indexBatches = 0
	var parent models.Block
	var err error
	if len(first.PrevHash) != 0 {
		parent, err = database.BlockByHash(ctx, b.db, first.PrevHash)
	}
	// A first block with no stored parent starts the chain: the generated
	// genesis block names a parent hash that was never a block.
	if len(first.PrevHash) == 0 || errors.Is(err, models.ErrBlockNotFound) {
		b.initializeFromFirstEpoch()
		b.indexChainStart = true
		// resolvePParamsThrough bootstraps the era chain from the second era
		// on; a chain whose first epoch is Shelley starts from its genesis
		// parameters here.
		if len(b.epochs) > 0 && b.epochs[0].EraId == 1 &&
			b.currentPParams == nil && b.nodeCfg != nil {
			if err := b.bootstrapEraChain(b.epochs[0].EraId); err != nil {
				return fmt.Errorf("bootstrapping genesis parameters: %w", err)
			}
			delete(b.pparamsCache, b.lastEpochId)
		}
		// The first epoch never counts as new, so its parameters, which the
		// certificate deposits of its blocks depend on, are resolved here.
		if err := b.resolvePParamsThrough(ctx, b.lastEpochId, txn); err != nil {
			return fmt.Errorf(
				"resolving first epoch protocol parameters: %w",
				err,
			)
		}
		if pp := b.getPParams(b.lastEpochId); pp != nil {
			b.currentPParams = pp
		}
		b.indexPrimed = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("loading parent of first block: %w", err)
	}
	point := ocommon.NewPoint(parent.Slot, parent.Hash)
	epochId, eraId := b.slotToEpoch(parent.Slot)
	if err := b.resolvePParamsThrough(ctx, epochId, txn); err != nil {
		return fmt.Errorf("resolving protocol parameters: %w", err)
	}
	b.recoverNonce(point)
	b.lastEpochId = epochId
	b.currentEraId = eraId
	if pp := b.getPParams(epochId); pp != nil {
		b.currentPParams = pp
	}
	b.indexPrimed = true
	return nil
}

// SeedGenesis writes the from-genesis state into txn: the genesis
// transactions and UTxOs, pools, delegations, governance, constitution and
// committee. It needs the Cardano node configuration.
func (b *Backfill) SeedGenesis(ctx context.Context, txn *database.Txn) error {
	if b.nodeCfg == nil {
		return errors.New(
			"genesis seeding needs the Cardano node configuration",
		)
	}
	return dledger.SeedIndexerGenesis(ctx, b.nodeCfg, b.db, b.logger, txn)
}

// RollbackTo removes the rows of every block above point inside txn.
func (b *Backfill) RollbackTo(
	ctx context.Context,
	txn *database.Txn,
	point ocommon.Point,
) error {
	if txn == nil {
		return errors.New("rollback requires a transaction")
	}
	b.indexPrimed = false
	// Epochs above point are gone and will be written again, so parameter
	// resolution restarts rather than skipping their new rows.
	b.resolveStarted = false
	b.resolveNext = 0
	return b.db.RollbackMetadataAfterSlot(ctx, point, txn)
}
