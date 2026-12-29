// Copyright 2025 Blink Labs Software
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

package chain

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/issuer"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

const (
	initialBlockIndex uint64 = 1
	// Mainnet full blocks can make larger batches exceed practical Badger
	// transaction limits during import, so keep the runtime batch size
	// conservative even if smaller benchmark fixtures tolerate more.
	blockImportBatchSize = 50
	// Keep a dense window near the tip so short peer gaps intersect on a
	// recent block, then fall back to exponentially older points to avoid
	// origin intersects when the peer lags by more than a few dozen blocks.
	intersectDensePointCount = 32
	// rollbackHighWaterKey names the chain state value holding the highest
	// block index the persistent chain held before its most recent
	// rollback. The in-memory anchor is rebuilt from it on load; without it a
	// restart would measure the next rollback from the already-lowered tip.
	rollbackHighWaterKey = database.RollbackHighWaterKey
)

type Chain struct {
	eventBus      *event.EventBus
	manager       *ChainManager
	waitingChan   chan struct{}
	headerChange  chan struct{}
	headers       []queuedHeader
	blocks        []ocommon.Point
	iterators     []*ChainIterator
	currentTip    ochainsync.Tip
	tipBlockIndex uint64
	// rollbackAnchorBlockIndex is the highest block index reached by the
	// persistent selected chain since it was loaded. Ordinary rollbacks never
	// lower it, so successive peer rollbacks cannot move the chain more than K
	// blocks from the highest durable point by taking several individually
	// shallow steps. Only an explicitly unbounded rollback (startup
	// reconciliation) or ResetRollbackAnchorToTip (local replay recovery)
	// lowers it.
	rollbackAnchorBlockIndex uint64
	// persistedRollbackAnchor is the value last written under
	// rollbackHighWaterKey, so repeated rollbacks from one anchor write
	// it once.
	persistedRollbackAnchor uint64
	// mutationGeneration counts mutations of the in-memory block state:
	// currentTip, tipBlockIndex, the ephemeral block buffer, and its common
	// block anchor.
	// headerMutationGeneration independently counts queued-header mutations.
	// Keeping the counters separate lets atOriginAfterMutation distinguish a
	// fresh chain that has only queued headers while still preventing either
	// restore path from overwriting a concurrent header mutation.
	//
	// A mutation is one bump, not one per field. addBlockLocked deletes the
	// matched header and advances the tip under a single increment. Guarded by
	// c.mutex.
	mutationGeneration       uint64
	headerMutationGeneration uint64
	// withdrawalGeneration advances before and after each operation that removes a
	// block from the chain or discards queued headers without adding the
	// block they announced: rollbacks, the restores that undo a failed add,
	// and header-queue clears. Unlike mutationGeneration it is never
	// restored. Invalidating before mutation also fences readers that retain
	// authenticated ancestry while a withdrawal is still in progress. A reader
	// captures it before taking a chain read lock, then checks it again after
	// its unlocked storage reads; a token observed mid-withdrawal cannot survive
	// the completion bump performed before releasing the chain lock.
	withdrawalGeneration atomic.Uint64
	// blockWithdrawalGeneration advances alongside withdrawalGeneration for
	// operations that remove a block from the chain: rollbacks and the restores
	// that undo a failed add. A rollback to a queued header also advances it,
	// because a trim of the header queue that keeps a stamped header's
	// announcement must invalidate block stamps taken before the trim. A
	// header-only append that merely discards the queue does not advance it, so
	// a membership read of a held block is not unsettled by that append.
	blockWithdrawalGeneration atomic.Uint64
	lastCommonBlockIndex      uint64
	id                        ChainId
	mutex                     sync.RWMutex
	waitingChanMutex          sync.Mutex
	persistent                bool

	// headerTipChange is closed and cleared whenever the header tip may have
	// moved. headerTipMutex guards it and is taken under c.mutex, never around
	// it.
	headerTipChange chan struct{}
	headerTipMutex  sync.Mutex

	// pendingUpdates is the chain-level sequencer for deferred chain.update
	// / chain.fork publication. The mutex-holding ledger paths (blockfetch
	// add under chainsyncBlockfetchMutex, rollback under chainsyncMutex) must
	// not publish inline -- a back-pressured Publish there deadlocks the node
	// (see ledger.pendingPublishes). They instead enqueue the event onto this
	// single shared queue *atomically with the chain mutation, under c.mutex*
	// (queueDeferredEventLocked), and drain it after releasing their outer
	// mutex (PublishPendingChainUpdates).
	//
	// Because enqueue happens under c.mutex -- the same lock that serializes
	// every chain mutation -- enqueue order equals mutation order, and a
	// single FIFO drain therefore publishes in mutation order across BOTH
	// handlers. A blockfetch add and a chainsync rollback can no longer invert
	// (add queued, rollback published first) the way two independent
	// per-handler queues could, which would have driven the chain.update
	// subscriber's block apply/undo notifications out of order.
	//
	// pendingUpdatesMutex guards the slice for the brief enqueue/dequeue; it
	// is never held across a Publish. publishMutex serializes drains so that,
	// when two goroutines flush concurrently, their Publish calls stay in
	// pop (FIFO) order rather than interleaving. Neither is a ledger mutex, so
	// draining -- which only ever runs after the caller has released its outer
	// ledger mutex -- cannot reintroduce the drain deadlock.
	pendingUpdates      []pendingChainUpdate
	pendingUpdatesMutex sync.Mutex
	publishMutex        sync.Mutex

	// batchCommitMutex keeps a rollback from resolving block indices that a
	// chain-owned batch transaction has already applied to the in-memory
	// chain but has not yet committed.
	//
	// addRawBlocks and AddBlocks advance c.tipBlockIndex, c.currentTip,
	// c.headers and c.blocks inside their transaction's closure while holding
	// c.mutex, and txn.Do only commits after that closure has returned and
	// both chain locks have been released. Anything that takes c.mutex in the
	// window between the two observes a tip index whose block the store
	// cannot serve yet: ChainManager.removeBlockByIndex opens its own
	// transaction, and no transaction can see another's uncommitted writes.
	// rollbackLocked's removal loop starts at c.tipBlockIndex, so it failed
	// its very first iteration with models.ErrBlockNotFound at an index the
	// in-memory chain legitimately holds.
	//
	// A batch holds this for read from before it mutates memory until its
	// transaction has concluded; rollbackLocked holds it for write, so the
	// removal loop only ever runs against a store that has caught up with
	// memory. The batch's read hold is deferred until txn.Do returns, so a
	// transaction panic cannot leak the hold or strand a later rollback.
	// Go's RWMutex is writer-preferring, so a waiting rollback also blocks
	// further batches from starting rather than being starved by them.
	//
	// It covers only the transactions the chain itself owns. addBlockInternal
	// takes a caller-supplied transaction whose commit the chain neither
	// performs nor observes; pendingAdds closes the same window there, using
	// this mutex's read side to exclude a record from appearing under a
	// removal path that already holds it for write.
	batchCommitMutex sync.RWMutex

	// pendingAdds keeps a removal path from resolving a block index whose
	// store write is still held in an uncommitted caller-supplied
	// transaction. Only adds that carry such a transaction record with it.
	// See pendingAddBarrier.
	pendingAdds pendingAddBarrier
}

type queuedHeader struct {
	header                       ledger.BlockHeader
	point                        ocommon.Point
	prevHash                     []byte
	blockNumber                  uint64
	cryptoVerified               bool
	cryptoVerificationGeneration uint64
}

// WaitForHeaderCountBelow blocks until fewer than limit headers remain queued
// or ctx is canceled. Header consumers signal the waiter directly, avoiding a
// polling interval between blockfetch progress and ChainSync resuming.
func (c *Chain) WaitForHeaderCountBelow(
	ctx context.Context,
	limit int,
) error {
	return c.WaitForHeaderCountBelowOrSignal(ctx, limit, nil)
}

// WaitForHeaderCountBelowOrSignal also resumes when an external capacity
// constraint changes, allowing callers to re-evaluate their admission predicate.
func (c *Chain) WaitForHeaderCountBelowOrSignal(ctx context.Context, limit int, signal <-chan struct{}) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	for {
		c.mutex.Lock()
		if len(c.headers) < limit {
			c.mutex.Unlock()
			return nil
		}
		if c.headerChange == nil {
			c.headerChange = make(chan struct{})
		}
		changed := c.headerChange
		c.mutex.Unlock()

		select {
		case <-signal:
			return nil
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (c *Chain) setHeadersLocked(headers []queuedHeader) {
	c.headers = headers
	if c.headerChange != nil {
		close(c.headerChange)
		c.headerChange = nil
	}
}

// WithdrawalGeneration returns a counter that advances before and after each operation
// that removes a block from the chain or discards queued headers without
// adding their blocks. A caller that reads it before consulting HoldsPoint or
// HoldsQueuedHeader may reuse a positive answer while it is unchanged; blocks
// and headers added since are not reflected.
func (c *Chain) WithdrawalGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.withdrawalGeneration.Load()
}

// BlockWithdrawalGeneration returns a counter that advances, under the chain
// mutex, before and after each operation that removes a block from the chain:
// rollbacks and the restores that undo a failed add. It never moves back.
//
// A caller that reads it before reading the chain's blocks or queued headers,
// and compares it again under the chain mutex, as an admission predicate does,
// learns whether a block has been removed since: the comparison and the
// removal are serialized by the same lock.
func (c *Chain) BlockWithdrawalGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.blockWithdrawalGeneration.Load()
}

func (c *Chain) beginWithdrawalLocked() func() {
	c.withdrawalGeneration.Add(1)
	return func() { c.withdrawalGeneration.Add(1) }
}

// beginBlockWithdrawalLocked is beginWithdrawalLocked for an operation that
// removes a block from the chain.
func (c *Chain) beginBlockWithdrawalLocked() func() {
	c.blockWithdrawalGeneration.Add(1)
	finish := c.beginWithdrawalLocked()
	return func() {
		finish()
		c.blockWithdrawalGeneration.Add(1)
	}
}

func (c *Chain) Tip() ochainsync.Tip {
	if c == nil {
		return ochainsync.Tip{}
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.currentTip
}

// ChainTip returns the current tip without exposing the wire protocol type.
func (c *Chain) ChainTip() sdkchain.Tip {
	tip := c.Tip()
	return sdkchain.Tip{
		Point: sdkchain.Point{
			Slot: tip.Point.Slot,
			Hash: bytes.Clone(tip.Point.Hash),
		},
		BlockNumber: tip.BlockNumber,
	}
}

// TipRelation returns the current tip, the number of blocks between point and
// that tip, and whether point is on the chain ending at the returned tip.
// The tip and relation are read under the same chain lock. Origin is an
// ancestor of every chain; points retained only in the block store after a
// rollback are not ancestors.
func (c *Chain) TipRelation(
	point ocommon.Point,
) (tip ochainsync.Tip, depth uint64, ancestor bool, err error) {
	return c.TipRelationContext(context.Background(), point)
}

// TipRelationContext returns the tip, depth, and ancestry relation using ctx
// for chain reconciliation and block lookups.
func (c *Chain) TipRelationContext(
	ctx context.Context,
	point ocommon.Point,
) (tip ochainsync.Tip, depth uint64, ancestor bool, err error) {
	tip, _, depth, ancestor, err = c.tipRelationAndHeaderContext(ctx, point, false)
	return tip, depth, ancestor, err
}

// TipRelationAndHeader returns the current tip, the crypto-verified queued
// header frontier, and point's relation to the current tip from one chain
// snapshot.
func (c *Chain) TipRelationAndHeader(
	point ocommon.Point,
) (
	tip ochainsync.Tip,
	headerTip ochainsync.Tip,
	depth uint64,
	ancestor bool,
	err error,
) {
	return c.TipRelationAndHeaderContext(context.Background(), point)
}

// TipRelationAndHeaderContext is TipRelationAndHeader using ctx for chain
// reconciliation and block lookups.
func (c *Chain) TipRelationAndHeaderContext(
	ctx context.Context,
	point ocommon.Point,
) (
	tip ochainsync.Tip,
	headerTip ochainsync.Tip,
	depth uint64,
	ancestor bool,
	err error,
) {
	return c.tipRelationAndHeaderContext(ctx, point, true)
}

func (c *Chain) tipRelationAndHeaderContext(
	ctx context.Context,
	point ocommon.Point,
	includeHeader bool,
) (
	tip ochainsync.Tip,
	headerTip ochainsync.Tip,
	depth uint64,
	ancestor bool,
	err error,
) {
	if c == nil {
		return ochainsync.Tip{}, ochainsync.Tip{}, 0, false, errors.New("chain is nil")
	}
	if err := ctx.Err(); err != nil {
		return ochainsync.Tip{}, ochainsync.Tip{}, 0, false, err
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if err := c.reconcile(ctx); err != nil {
		return ochainsync.Tip{}, ochainsync.Tip{}, 0, false, err
	}
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	tip = c.currentTip
	headerTip = tip
	if includeHeader {
		var ok bool
		headerTip, ok = c.verifiedHeaderTip()
		if !ok {
			return tip, ochainsync.Tip{}, 0, false, errors.New(
				"verified header queue does not extend primary chain tip",
			)
		}
	}
	if point.Slot == 0 && len(point.Hash) == 0 {
		if c.tipBlockIndex >= initialBlockIndex {
			return tip, headerTip, c.tipBlockIndex, true, nil
		}
		return tip, headerTip, 0, true, nil
	}
	block, err := c.manager.blockByPoint(ctx, point, nil)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return tip, headerTip, 0, false, nil
		}
		return tip, headerTip, 0, false, err
	}
	if block.ID < initialBlockIndex || block.ID > c.tipBlockIndex {
		return tip, headerTip, 0, false, nil
	}
	activeBlock, err := c.blockByIndexLocked(ctx, block.ID)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return tip, headerTip, 0, false, nil
		}
		return tip, headerTip, 0, false, err
	}
	if activeBlock.Slot != point.Slot || !bytes.Equal(activeBlock.Hash, point.Hash) {
		return tip, headerTip, 0, false, nil
	}
	return tip, headerTip, c.tipBlockIndex - block.ID, true, nil
}

// WithTip runs fn while holding the chain mutex. It is intended for operations
// that must bind a result to the exact tip snapshot they observed, such as
// signing a block header. fn must not call back into c or block on a chain
// operation.
func (c *Chain) WithTip(fn func(ochainsync.Tip) error) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return fn(c.currentTip)
}

// WithTipAndHeader runs fn with a coherent primary-chain and crypto-verified
// queued-header frontier while holding the chain mutex.
func (c *Chain) WithTipAndHeader(
	fn func(ochainsync.Tip, ochainsync.Tip) error,
) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	headerTip, ok := c.verifiedHeaderTip()
	if !ok {
		return errors.New("verified header queue does not extend primary chain tip")
	}
	return fn(c.currentTip, headerTip)
}

func (c *Chain) HeaderTip() ochainsync.Tip {
	if c == nil {
		return ochainsync.Tip{}
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return c.headerTip()
}

// TipPredecessor reports the block context an alternative to the current chain
// tip must be built on: the tip itself (the block that would be competed with)
// and the point of the tip's immediate predecessor, which becomes the
// alternative block's parent.
//
// This is the data ouroboros-consensus' mkCurrentBlockContext returns for its
// EQ case, where a leader whose slot is already occupied forges an alternative
// with the same block number as the occupant and the occupant's predecessor as
// parent (Ouroboros/Consensus/NodeKernel/Forge.hs).
//
// ok is false whenever that context cannot be established: an empty chain, a
// tip that is the first block on the chain (its parent is genesis, which is not
// a rollback target here), or a predecessor the chain can no longer resolve.
// Callers must treat that as "no alternative can be built" and must not fall
// back to the live tip: binding the tip itself as parent produces a block whose
// parent slot equals its own, which envelope validation and every Praos peer
// reject.
func (c *Chain) TipPredecessor(ctx context.Context) (
	parent ocommon.Point,
	tip ochainsync.Tip,
	ok bool,
) {
	if c == nil {
		return ocommon.Point{}, ochainsync.Tip{}, false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	// Both lookups below go through blockByIndexLocked, which resolves a
	// common-prefix index against the primary chain when this chain is an
	// in-memory fork. That read needs the primary-chain lock as well as the
	// manager lock, in the chain -> primary -> manager order this helper
	// establishes; taking manager.mutex directly would let a concurrent
	// primary-chain mutation move the common prefix between the two lookups
	// and yield a tip and a parent that never sat next to each other.
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	// initialBlockIndex is the first block; it has no predecessor on this
	// chain, and neither does an empty chain.
	if c.tipBlockIndex <= initialBlockIndex {
		return ocommon.Point{}, ochainsync.Tip{}, false
	}
	tipBlock, err := c.blockByIndexLocked(ctx, c.tipBlockIndex)
	if err != nil {
		return ocommon.Point{}, ochainsync.Tip{}, false
	}
	parentBlock, err := c.blockByIndexLocked(ctx, c.tipBlockIndex-1)
	if err != nil {
		return ocommon.Point{}, ochainsync.Tip{}, false
	}
	// Cross-check the two records against each other and against the tip this
	// chain advertises. The chain maintains all three invariants, but a caller
	// of this function is about to sign a block against the answer, so a
	// disagreement is reported as "no context" rather than resolved.
	//
	// The parent must also sit strictly below the tip's slot. That is the
	// ordering contract this function's doc comment states, and the caller
	// signs against the answer: a parent whose slot is at or above the
	// contested slot produces a block Praos and envelope validation reject.
	if !bytes.Equal(tipBlock.Hash, c.currentTip.Point.Hash) ||
		!bytes.Equal(tipBlock.PrevHash, parentBlock.Hash) ||
		parentBlock.Slot >= tipBlock.Slot {
		return ocommon.Point{}, ochainsync.Tip{}, false
	}
	return ocommon.NewPoint(parentBlock.Slot, parentBlock.Hash),
		c.currentTip,
		true
}

// blockNumberContiguous reports whether a block number legitimately follows its
// parent's. Shelley-era and later increment by exactly one per block. Byron
// epoch-boundary blocks reuse the parent's block number (they do not increment),
// so in the Byron era both parentNumber and parentNumber+1 are valid. Any other
// value (notably an inflated one) is non-contiguous and rejected.
func blockNumberContiguous(eraId uint8, blockNumber, parentNumber uint64) bool {
	if blockNumber == parentNumber+1 {
		return true
	}
	if eraId == byron.EraIdByron && blockNumber == parentNumber {
		return true
	}
	return false
}

// headerBlockNumberFollows reports whether a header's block number follows its
// parent's. With the parent's kind known it applies the rule full block
// validation enforces: a Byron epoch-boundary block takes the number of a
// regular parent, and every other block, including a boundary block after a
// boundary block, takes parent+1. Without it, it falls back to
// blockNumberContiguous.
func headerBlockNumberFollows(
	eraId uint8,
	boundary bool,
	blockNumber, parentNumber uint64,
	parent SlotParent,
	parentFound bool,
) bool {
	if !parentFound {
		return blockNumberContiguous(eraId, blockNumber, parentNumber)
	}
	// parent.Known is deliberately not consulted: Boundary comes from the
	// stored block type, and a Byron boundary block's type always has a known
	// era, so a parent of unknown era is never a boundary block. Falling back
	// for it would readmit a boundary header numbered parent+1.
	if boundary && !parent.Boundary {
		return blockNumber == parentNumber
	}
	return blockNumber == parentNumber+1
}

// firstBlockNumber is the block number of the first block of a Cardano chain,
// and the only value accepted for the first block of a chain that has been
// emptied back to origin. Ouroboros numbers the first block after genesis 0 --
// the Byron epoch-boundary block on a Byron network, the first block of the
// starting era on a post-Byron genesis network.
//
// Nothing wider is safe. blockNumberContiguous compares a candidate against the
// accepted tip, so a chain that starts at block number 1 is self-consistent
// from its second block onwards: 2 follows 1, 3 follows 2, and the missing
// block 0 is never noticed. Tolerating anything above 0 here does not defer the
// check to the second block, it permanently shortens the chain by exactly the
// prefix it tolerated -- the truncated-prefix failure.
const firstBlockNumber uint64 = 0

// originTipHash stands in for the tip hash when a block or header is rejected
// against a chain at origin: there is no tip block to name.
const originTipHash = "origin"

// atOriginAfterMutation reports whether this chain sits at origin -- no tip
// block -- after having been mutated at least once. That is the state
// rollbackLocked leaves behind for a rollback to origin: it drops every queued
// header and resets tipBlockIndex to 0.
//
// The distinction matters because the continuity checks below are skipped when
// there is no tip to chain onto, and a rollback to origin can produce that
// state at any time during a run. A peer whose chainsync cursor is still ahead
// then delivers block N rather than the network's first block, and it is
// accepted as the chain's first block: the chain grows with a silently missing
// prefix, and the epoch nonce folded over it is wrong, so every header in the
// next epoch fails VRF verification.
//
// The predicate deliberately ignores the header queue. A queued header does
// not anchor an incoming raw block: addRawBlockLocked only checks that the
// block's hash matches c.headers[0], while RawBlock.BlockNumber is whatever
// the caller supplied. Queuing the chain's first header and then handing over
// a same-hash block from further along the chain would otherwise skip this
// check, delete the queued header and persist that block number. RawBlock and
// AddRawBlocks are exported, so the chain cannot assume its callers derive
// those fields consistently: the check has to hold for the exported API, not
// only for the in-tree producers. (addBlockLocked takes the block number from
// a matching queued header, which this same check anchored when the header was
// queued.)
//
// A chain that has never been mutated is deliberately excluded. Without a
// genesis hash on the manager (see originAnchored) it has no anchor yet, and
// it is the state the bulk block importer fills from a local immutable
// database, which legitimately establishes the chain's first block itself.
func (c *Chain) atOriginAfterMutation() bool {
	return c.tipBlockIndex < initialBlockIndex &&
		c.mutationGeneration > 0
}

// firstBlockNumberValid reports whether blockNumber is the one a chain emptied
// back to origin may accept as its first block.
//
// The block number closes the truncated prefix. It is the whole anchor for a
// raw block, and for a header on a manager without a genesis hash: a candidate
// that carries block number 0 is then accepted whatever its prev hash says.
// Headers on a manager with a genesis hash also have their prev hash checked;
// see originHeaderPrevHashValid.
func firstBlockNumberValid(blockNumber uint64) bool {
	return blockNumber == firstBlockNumber
}

// newBlockNotFitChainOriginError builds the rejection for a block or header
// offered as the first block of a chain sitting at origin. Reusing
// BlockNotFitChainTipError keeps the ledger's existing recovery path, which
// re-intersects the offending connection rather than failing the node.
func newBlockNotFitChainOriginError(
	blockHash string,
	blockPrevHash string,
) BlockNotFitChainTipError {
	return NewBlockNotFitChainTipError(
		blockHash,
		blockPrevHash,
		originTipHash,
	)
}

// originAnchored reports whether the manager knows the network's genesis hash,
// which is what lets the first header of an empty chain be held to the
// reference's Origin rules even when the chain has never been mutated. A
// manager without one -- the bulk importer, which establishes the first block
// itself -- leaves a fresh chain unanchored.
func (c *Chain) originAnchored() bool {
	return c.manager != nil && c.manager.genesisHash.Load() != nil
}

// originHeaderPrevHashValid reports whether header may be the first header of
// an empty chain by its previous hash. A Byron chain starts with an epoch
// boundary header naming the configured genesis hash; a Byron main header
// always names a block, so it never starts a chain. A later-era header must
// carry the null previous hash, which decodes to the zero hash. Without a
// configured genesis hash nothing is checked, because the Byron anchor cannot
// be known.
func (c *Chain) originHeaderPrevHashValid(
	header ledger.BlockHeader,
	prevHash []byte,
) bool {
	if !c.originAnchored() {
		return true
	}
	if header.Era().Id == byron.EraIdByron {
		return IsByronBoundaryHeader(header) &&
			bytes.Equal(prevHash, *c.manager.genesisHash.Load())
	}
	return !slices.ContainsFunc(prevHash, func(b byte) bool { return b != 0 })
}

// CheckOriginHeader reports whether header may be queued as the first header
// of this chain once it has been rolled back to origin, by the rules the
// header queue applies there: the block number must be firstBlockNumber, and
// the previous hash must satisfy originHeaderPrevHashValid. It returns the
// error the queue would return, so a caller can refuse a replacement chain
// before discarding the selected one.
func (c *Chain) CheckOriginHeader(header ledger.BlockHeader) error {
	prevHash := header.PrevHash()
	if !firstBlockNumberValid(header.BlockNumber()) ||
		!c.originHeaderPrevHashValid(header, prevHash.Bytes()) {
		return newBlockNotFitChainOriginError(
			header.Hash().String(),
			prevHash.String(),
		)
	}
	return nil
}

func (c *Chain) headerTip() ochainsync.Tip {
	if len(c.headers) == 0 {
		return c.currentTip
	}
	lastHeader := c.headers[len(c.headers)-1]
	return ochainsync.Tip{
		Point:       lastHeader.point,
		BlockNumber: lastHeader.blockNumber,
	}
}

// verifiedHeaderTip returns the longest crypto-verified prefix of the queued
// header chain. The explicit prev-hash walk keeps forging fail closed if the
// queue ever stops extending the selected block chain despite admission's
// continuity checks. c.mutex must be held by the caller.
func (c *Chain) verifiedHeaderTip() (ochainsync.Tip, bool) {
	tip := c.currentTip
	for i := range c.headers {
		header := &c.headers[i]
		if !header.cryptoVerified {
			break
		}
		if len(tip.Point.Hash) > 0 &&
			!bytes.Equal(header.prevHash, tip.Point.Hash) {
			return ochainsync.Tip{}, false
		}
		tip = ochainsync.Tip{
			Point:       header.point,
			BlockNumber: header.blockNumber,
		}
	}
	return tip, true
}

// IsFirstOnHeaderChain reports whether a header with the given hash is the
// first header of a chain that has no applied block: the primary tip is at
// origin and no queued header precedes it.
//
// Chainsync verifies and queues headers ahead of blockfetch applying any
// block, so the primary tip alone cannot tell the first header from a later
// one while the queue is filling. addBlockHeader anchors non-first headers to
// the header tip for the same reason. Rolling back to origin drops the queue,
// so the answer is true again afterwards.
func (c *Chain) IsFirstOnHeaderChain(hash []byte) bool {
	if c == nil {
		return false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	tip := c.currentTip
	if tip.Point.Slot != 0 || len(tip.Point.Hash) != 0 {
		return false
	}
	return len(c.headers) == 0 ||
		bytes.Equal(c.headers[0].point.Hash, hash)
}

// MaxQueuedHeaders returns the maximum number of headers that may be
// queued. The limit is the larger of securityParam * 2 and
// DefaultMaxQueuedHeaders. Using the default as a floor ensures the
// queue is large enough for the chainsync/blockfetch pipeline: headers
// arrive much faster than blocks, so the queue must accommodate several
// blockfetch batches worth of headers beyond the accumulation threshold
// to avoid drops that break the header chain.
func (c *Chain) MaxQueuedHeaders() int {
	if c == nil || c.manager == nil {
		return DefaultMaxQueuedHeaders
	}
	// Before SetLedger succeeds, securityParam is zero and the default
	// floor applies (tests or early bootstrap only). Read through the
	// manager lock: addBlockHeader calls this holding only c.mutex, and
	// SetLedger can run again while headers are arriving.
	if sp := c.manager.SecurityParam(); sp > 0 {
		return max(sp*2, DefaultMaxQueuedHeaders)
	}
	return DefaultMaxQueuedHeaders
}

func (c *Chain) AddBlockHeader(
	ctx context.Context,
	header ledger.BlockHeader,
) error {
	return c.addBlockHeader(ctx, header, false, 0)
}

func (c *Chain) AddVerifiedBlockHeader(
	ctx context.Context,
	header ledger.BlockHeader,
) error {
	return c.addBlockHeader(ctx, header, true, 0)
}

func (c *Chain) AddBlockHeaderWithCryptoVerificationGeneration(
	ctx context.Context,
	header ledger.BlockHeader,
	generation uint64,
) error {
	return c.addBlockHeader(ctx, header, generation != 0, generation)
}

func (c *Chain) addBlockHeader(
	ctx context.Context,
	header ledger.BlockHeader,
	cryptoVerified bool,
	cryptoVerificationGeneration uint64,
) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	headerHash := header.Hash()
	headerPrevHash := header.PrevHash()
	queued := queuedHeader{
		header: header,
		point: ocommon.Point{
			Slot: header.SlotNumber(),
			Hash: headerHash.Bytes(),
		},
		prevHash:                     headerPrevHash.Bytes(),
		blockNumber:                  header.BlockNumber(),
		cryptoVerified:               cryptoVerified,
		cryptoVerificationGeneration: cryptoVerificationGeneration,
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	// Reject headers when the queue is at capacity to prevent
	// unbounded memory growth from a malicious peer.
	if len(c.headers) >= c.MaxQueuedHeaders() {
		if c.id == primaryChainId {
			c.manager.notifyHeaderQueueFull()
		}
		return ErrHeaderQueueFull
	}
	// Make sure header fits on chain tip
	if c.tipBlockIndex >= initialBlockIndex ||
		len(c.headers) > 0 {
		headerTip := c.headerTip()
		if !bytes.Equal(queued.prevHash, headerTip.Point.Hash) {
			return NewBlockNotFitChainTipError(
				headerHash.String(),
				headerPrevHash.String(),
				hex.EncodeToString(headerTip.Point.Hash),
			)
		}
		// The prev-hash check above makes the header tip this header's
		// parent. A Byron epoch-boundary header carries no signature, so the
		// era-order check below is the only one that keeps one from extending
		// a post-Byron block.
		parent, found, err := c.parentLinkLocked(ctx, queued.prevHash)
		if err != nil {
			return fmt.Errorf(
				"resolve parent era of header %s: %w",
				headerHash.String(),
				err,
			)
		}
		if found && parent.Known {
			if err := CheckEraOrder(header.Era().Id, parent.EraId); err != nil {
				return fmt.Errorf("header %s: %w", headerHash.String(), err)
			}
		}
		// Bind the header's self-reported block number to the parent's, so a
		// forged (inflated) number cannot enter header ranking and win chain
		// selection's longest-chain rule, nor steer peer choice and fetching
		// toward a header whose block later fails to apply.
		if !headerBlockNumberFollows(
			header.Era().Id,
			IsByronBoundaryHeader(header),
			queued.blockNumber,
			headerTip.BlockNumber,
			parent,
			found,
		) {
			return NewBlockNumberNotContiguousError(
				headerHash.String(),
				queued.blockNumber,
				headerTip.BlockNumber,
			)
		}
		if !found {
			parent = SlotParent{Slot: headerTip.Point.Slot}
		}
		if !SlotFollowsParent(
			header.Era().Id,
			IsByronBoundaryHeader(header),
			queued.point.Slot,
			parent,
		) {
			return NewSlotNotAfterParentError(
				headerHash.String(),
				queued.point.Slot,
				parent.Slot,
			)
		}
	} else if (c.atOriginAfterMutation() ||
		c.originAnchored()) &&
		!firstBlockNumberValid(queued.blockNumber) {
		// There is no tip to chain onto, so the checks above cannot run.
		// Anchor the first header on its block number instead; see
		// atOriginAfterMutation and originAnchored.
		return newBlockNotFitChainOriginError(
			headerHash.String(),
			headerPrevHash.String(),
		)
	} else if !c.originHeaderPrevHashValid(header, queued.prevHash) {
		// The reference requires the genesis hash as the previous hash of
		// the first header at Origin.
		return newBlockNotFitChainOriginError(
			headerHash.String(),
			headerPrevHash.String(),
		)
	}
	// Add header
	c.headers = append(c.headers, queued)
	c.headerMutationGeneration++
	c.notifyHeaderTipChanged()
	// Surface a Leios endorser-block announcement the moment its ranking
	// block's header enters the queue. The apply-driven ChainUpdateEventType
	// cannot serve this: applying an EB-announcing ranking block waits on
	// fetching that same endorser block, so it lands long after the Leios
	// vote window (measured from the announcing ranking block's slot) has
	// closed. Emitting here rather than at the chainsync call site also
	// covers the fork-resolution path, which queues headers through this
	// same method and returns before the caller's ordinary bookkeeping.
	// Enqueued under c.mutex so it is ordered against the invalidations
	// emitted by rollbackLocked and ClearHeaders.
	//
	// Only a crypto-verified header announces. AddBlockHeader admits headers
	// whose VRF/KES nobody has checked: chainsync queues a header unverified
	// whenever the epoch nonce for its slot is not cached, deferring
	// verification to blockfetch. Arming a Leios announcement from one would
	// let any chainsync peer make this node sign and publish a BLS vote for a
	// ranking block it never authenticated, and that vote occupies the
	// (slot, voterId) pair, so the honest block's own vote for the same slot
	// is then refused -- the "seated member does not vote" outcome this path
	// exists to prevent.
	//
	// No votable announcement is lost by the gate. The other two unverified
	// admissions are the validation-disabled and Mithril-covered paths, both
	// of which are far enough behind the tip that the VoteManager's L_hdr
	// header-arrival rule declines anyway, and every unverified header that
	// does turn out to be real is still announced from ChainUpdateEventType
	// once its block is fetched, validated and applied
	// (VoteManager.handleChainBlock), which is where all arming happened
	// before the header stream existed.
	if cryptoVerified {
		if evt, ok := leiosHeaderEvent(
			header,
			headerHash,
			c.nextHeaderSeqLocked(),
		); ok {
			c.queueDeferredEventLocked(evt)
		}
	}
	return nil
}

// leiosHeaderEvent builds the header-arrival event for a Leios-era
// ranking-block header: ChainHeaderAnnouncementEvent when it announces an
// endorser block, ChainHeaderObservedEvent otherwise. Headers from eras
// without announcements return false, so a chain carrying no Leios traffic
// pays one type assertion per header and enqueues nothing.
func leiosHeaderEvent(
	header ledger.BlockHeader,
	headerHash lcommon.Blake2b256,
	seq uint64,
) (event.Event, bool) {
	if header == nil {
		return event.Event{}, false
	}
	announcer, ok := header.(interface {
		LeiosAnnouncement() (lcommon.Blake2b256, uint64, bool)
	})
	if !ok {
		return event.Event{}, false
	}
	rbHash := lcommon.NewBlake2b256(headerHash.Bytes())
	issuer := issuer.PoolKeyHash(header)
	ebHash, _, announces := announcer.LeiosAnnouncement()
	if !announces {
		return event.NewEvent(
			ChainHeaderEventType,
			ChainHeaderObservedEvent{
				Slot:   header.SlotNumber(),
				RbHash: rbHash,
				Issuer: issuer,
				Seq:    seq,
			},
		), true
	}
	return event.NewEvent(
		ChainHeaderEventType,
		ChainHeaderAnnouncementEvent{
			Slot:      header.SlotNumber(),
			RbHash:    rbHash,
			EbHash:    ebHash,
			Issuer:    issuer,
			Seq:       seq,
			ArrivedAt: time.Now(),
		},
	), true
}

// headerInvalidationEvent builds the counterpart to leiosHeaderEvent:
// every announcement above point describes a ranking block that is no longer
// on our chain.
func headerInvalidationEvent(
	point ocommon.Point,
	reason string,
	seq uint64,
	rbHashes []lcommon.Blake2b256,
) event.Event {
	return event.NewEvent(
		ChainHeaderEventType,
		ChainHeaderInvalidationEvent{
			Point:    point,
			RbHashes: rbHashes,
			Reason:   reason,
			Seq:      seq,
		},
	)
}

// queuedHeaderHashes names the headers currently in the queue, for an
// invalidation that must identify them individually. Callers must hold
// c.mutex.
func (c *Chain) queuedHeaderHashes() []lcommon.Blake2b256 {
	if len(c.headers) == 0 {
		return []lcommon.Blake2b256{}
	}
	hashes := make([]lcommon.Blake2b256, 0, len(c.headers))
	for _, queued := range c.headers {
		hashes = append(
			hashes,
			lcommon.NewBlake2b256(queued.point.Hash),
		)
	}
	return hashes
}

// nextHeaderSeqLocked stamps the next chain-mutation sequence number. Callers
// must hold c.mutex, so the number orders this chain's mutations exactly as
// the sequencer orders the events they produce.
//
// The counter belongs to the ChainManager rather than to the Chain so that a
// number is never reused by two chains the manager owns, although only the
// primary chain publishes it: fork chains are built without the event bus.
// The first stamp is 1 because zero means "unsequenced" to consumers.
func (c *Chain) nextHeaderSeqLocked() uint64 {
	return c.manager.nextHeaderSeq()
}

func (c *Chain) AddBlock(
	ctx context.Context,
	block ledger.Block,
	txn *database.Txn,
) error {
	evt, err := c.addBlockInternal(
		ctx,
		block,
		ocommon.Point{},
		txn,
		true,
		false,
		nil,
	)
	if err != nil {
		return err
	}
	// addBlockLocked queued a header invalidation on the chain-level
	// sequencer for any peer headers this block discarded, and a queued
	// announcing header may have left its announcement there too. Drain
	// before publishing the block, as AddLocalBlock does and for the same
	// reason: nothing else on this path is guaranteed to drain, so the vote
	// manager would keep votes armed for announcements whose ranking blocks
	// are gone. Safe here because, as below, this path's callers are not
	// under a ledger mutex.
	c.PublishPendingChainUpdates()
	// Publish event immediately for standalone (non-batched) callers.
	// forgeBlock reaches this on the scheduler goroutine, not under a ledger
	// mutex, so a backpressured Publish here cannot stall the chainsync
	// drain. The mutex-holding blockfetch drain uses AddBlockWithPointDeferred
	// instead, which returns the event for the ledger to publish after it
	// releases chainsyncBlockfetchMutex. See ledger.pendingPublishes and the
	// blinklabs-io/dingo drain deadlock.
	if txn == nil && c.eventBus != nil && evt.Type != "" {
		c.eventBus.Publish(ChainUpdateEventType, evt)
	}
	return nil
}

// AddLocalBlock adds a locally forged block without comparing it to queued
// peer headers. A successful local block invalidates those pending headers;
// the actual chain-tip and block-number checks remain mandatory.
func (c *Chain) AddLocalBlock(ctx context.Context, block ledger.Block) error {
	return c.addLocalBlock(ctx, block, nil)
}

func (c *Chain) addLocalBlock(
	ctx context.Context,
	block ledger.Block,
	admit func() bool,
) error {
	evt, err := c.addBlockInternal(
		ctx,
		block,
		ocommon.Point{},
		nil,
		false,
		false,
		admit,
	)
	if err != nil {
		return err
	}
	// addBlockLocked queued a header invalidation for the peer headers this
	// block discarded on the chain-level sequencer. Drain it here, with
	// c.mutex released: forging is the only caller, it runs on the scheduler
	// goroutine rather than under a ledger mutex, and nothing else on this
	// path is guaranteed to drain afterwards.
	c.PublishPendingChainUpdates()
	if c.eventBus != nil && evt.Type != "" {
		c.eventBus.Publish(ChainUpdateEventType, evt)
	}
	return nil
}

// AddLocalBlockIfHeaderCurrent adds a locally forged block only while the
// crypto-verified header frontier equals the selected block tip, or is exactly
// one block past it at a slot the local block has reached: a single peer block
// whose body is still in flight, which the local block then competes with at
// the same height. The check and block admission run under the same chain
// lock, so a further peer header cannot arrive between them and then be
// discarded by the local block. The frontier rule matches the forger's
// headerFrontierInFlight, which this package cannot import.
//
// Admitting the local block discards the queued peer header, after which the
// peer's body no longer fits the tip. The in-flight case therefore hands that
// header to chain selection first: peerPreferred receives the queued peer
// header and the local block, and reports whether chain selection strictly
// prefers the peer. If it does, the local block is refused and the header
// stays queued, so its body extends the chain when it arrives, and the
// refusal also matches ErrLocalBlockNotPreferred. A nil peerPreferred refuses
// the in-flight case. peerPreferred runs under the chain lock, so it must not
// read the store or take other locks.
func (c *Chain) AddLocalBlockIfHeaderCurrent(
	ctx context.Context,
	block ledger.Block,
	peerPreferred func(ledger.BlockHeader, ledger.Block) bool,
) error {
	// Set only inside the admit predicate, which runs synchronously on this
	// goroutine under the chain lock.
	lostSelection := false
	err := c.addLocalBlock(
		ctx, block,
		func() bool {
			headerTip, ok := c.verifiedHeaderTip()
			if !ok {
				return false
			}
			if headerTip.BlockNumber == c.currentTip.BlockNumber &&
				headerTip.Point.Slot == c.currentTip.Point.Slot &&
				bytes.Equal(headerTip.Point.Hash, c.currentTip.Point.Hash) {
				return true
			}
			if len(c.currentTip.Point.Hash) == 0 ||
				headerTip.BlockNumber != c.currentTip.BlockNumber+1 ||
				headerTip.Point.Slot <= c.currentTip.Point.Slot ||
				headerTip.Point.Slot > block.SlotNumber() {
				return false
			}
			// verifiedHeaderTip walked the queue from the selected tip, so
			// the frontier one block past it is the first queued header.
			peer := c.headers[0].header
			if peerPreferred == nil || peer == nil {
				return false
			}
			lostSelection = peerPreferred(peer, block)
			return !lostSelection
		},
	)
	if lostSelection && errors.Is(err, ErrBlockAddNotAdmitted) {
		return fmt.Errorf(
			"%w: %w",
			ErrBlockAddNotAdmitted,
			ErrLocalBlockNotPreferred,
		)
	}
	return err
}

// AddLocalBlockDeferred adds a locally forged block exactly like AddLocalBlock
// but, instead of publishing the resulting chain.update inline, enqueues it on
// the chain-level sequencer under c.mutex and returns it. This is the entry
// point for a forged block adopted from a path that holds a ledger mutex --
// specifically the equal-slot alternative, which rolls the chain back to the
// contested block's parent under chainsyncMutex and then adopts the local
// sibling. Publishing inline from there is the drain deadlock described on
// AddBlockWithPointDeferred; enqueuing under c.mutex also keeps this add
// ordered behind the rollback that preceded it. A returned event with an empty
// Type means there is nothing to publish.
func (c *Chain) AddLocalBlockDeferred(
	ctx context.Context,
	block ledger.Block,
) (event.Event, error) {
	return c.addBlockInternal(
		ctx,
		block,
		ocommon.Point{},
		nil,
		false,
		true,
		nil,
	)
}

// AddBlockWithPoint adds a block using a caller-supplied point. This avoids
// recomputing the block hash when the caller already has the canonical slot/hash
// pair from a validated upstream source such as blockfetch.
func (c *Chain) AddBlockWithPoint(
	ctx context.Context,
	block ledger.Block,
	point ocommon.Point,
	txn *database.Txn,
) error {
	evt, err := c.addBlockInternal(ctx, block, point, txn, true, false, nil)
	if err != nil {
		return err
	}
	// As in AddBlock: drain the sequencer this add may have written to
	// before publishing the block. Callers that hold a ledger mutex must use
	// AddBlockWithPointDeferred, which is what the blockfetch drain does.
	c.PublishPendingChainUpdates()
	if txn == nil && c.eventBus != nil && evt.Type != "" {
		c.eventBus.Publish(ChainUpdateEventType, evt)
	}
	return nil
}

// AddBlockWithPointDeferred adds a block exactly like AddBlockWithPoint but,
// instead of publishing the resulting chain.update inline, enqueues it on the
// chain-level sequencer under c.mutex and returns it (the return value is
// retained for callers/tests that inspect it; publication happens only through
// the sequencer). The ledger's chainsync/blockfetch drain calls this while
// holding chainsyncBlockfetchMutex and then drains the sequencer after the
// mutex is released, so the (potentially backpressured) delivery never runs
// under the lock. Publishing inline under that mutex is what deadlocked the
// node: a terminal chain.update subscriber that stopped draining parked the
// publish with the mutex held, handleEventChainsync then blocked on the same
// mutex, and the ledger.chainsync buffer filled (blinklabs-io/dingo preview
// freeze). Enqueuing under c.mutex also keeps this add ordered against a
// concurrent chainsync rollback in true chain-mutation order; see the
// pendingUpdates field and PublishPendingChainUpdates. A returned event with an
// empty Type means there is nothing to publish.
func (c *Chain) AddBlockWithPointDeferred(
	ctx context.Context,
	block ledger.Block,
	point ocommon.Point,
	txn *database.Txn,
) (event.Event, error) {
	return c.addBlockInternal(ctx, block, point, txn, true, true, nil)
}

// AddBlockWithPointDeferredIf is AddBlockWithPointDeferred with a caller
// supplied admission predicate, evaluated while the chain mutex is held and
// before any chain state is read or written. When admit reports false the add
// is abandoned and ErrBlockAddNotAdmitted is returned; nothing is mutated and
// no event is queued.
//
// It exists because a precondition checked by the caller before calling is
// not a precondition of the mutation. The blockfetch drain holds
// chainsyncBlockfetchMutex, not the chainsyncMutex the equal-slot alternative
// adoption holds, so a rollback can publish a new generation and truncate the
// chain in the window between the drain testing its batch and this add taking
// the chain mutex. Passing the test as a predicate closes that window: the
// generation comparison and the tip mutation it guards become one atomic step
// under the same lock every other chain mutation takes.
//
// admit must not acquire the chain or manager mutex, and must not block: it
// runs on the chain's own write path.
func (c *Chain) AddBlockWithPointDeferredIf(
	ctx context.Context,
	block ledger.Block,
	point ocommon.Point,
	txn *database.Txn,
	admit func() bool,
) (event.Event, error) {
	return c.addBlockInternal(ctx, block, point, txn, true, true, admit)
}

// pendingChainUpdate holds an event at its mutation-order position. A non-nil
// txn keeps the head unpublished until that transaction finishes.
type pendingChainUpdate struct {
	event event.Event
	txn   *database.Txn
}

// queueDeferredEventLocked appends evt to the chain-level sequencer. The caller
// must hold c.mutex, so the enqueue is atomic with the chain mutation that
// produced evt: no other mutation can interleave between updating the tip and
// recording its event, which is what makes enqueue order equal mutation order.
// See the pendingUpdates field.
func (c *Chain) queueDeferredEventLocked(evt event.Event) {
	c.queueDeferredTxnEventLocked(evt, nil)
}

// queueDeferredTxnEventLocked keeps an event owned by a caller transaction at
// its mutation-order position without making it publishable before commit.
// The transaction's OnFinish callback either clears txn or removes the event.
func (c *Chain) queueDeferredTxnEventLocked(
	evt event.Event,
	txn *database.Txn,
) {
	if c == nil || c.eventBus == nil || evt.Type == "" {
		return
	}
	c.pendingUpdatesMutex.Lock()
	c.pendingUpdates = append(c.pendingUpdates, pendingChainUpdate{
		event: evt,
		txn:   txn,
	})
	c.pendingUpdatesMutex.Unlock()
}

// finishPendingTxnEvents makes a committed transaction's events publishable,
// or removes an aborted transaction's events. Events behind an unfinished
// transaction stay queued, so later mutations cannot overtake it.
func (c *Chain) finishPendingTxnEvents(txn *database.Txn, committed bool) {
	c.pendingUpdatesMutex.Lock()
	updates := c.pendingUpdates[:0]
	for _, update := range c.pendingUpdates {
		if update.txn != txn {
			updates = append(updates, update)
			continue
		}
		if committed {
			update.txn = nil
			updates = append(updates, update)
		}
	}
	c.pendingUpdates = updates
	c.pendingUpdatesMutex.Unlock()
}

// PublishPendingChainUpdates drains the chain-level sequencer, publishing every
// queued deferred event strictly FIFO -- i.e. in chain-mutation order. It is
// safe to call from any goroutine and must be called only after the caller has
// released its outer ledger mutex (chainsyncMutex / chainsyncBlockfetchMutex);
// a drain may publish an event another handler enqueued, so publishing under a
// ledger mutex would reintroduce the drain deadlock.
//
// publishMutex serializes concurrent drains so their Publish calls preserve pop
// order; pendingUpdatesMutex is dropped before each (potentially
// back-pressured) Publish so an enqueue never blocks behind delivery.
func (c *Chain) PublishPendingChainUpdates() {
	if c == nil || c.eventBus == nil {
		return
	}
	c.publishMutex.Lock()
	defer c.publishMutex.Unlock()
	for {
		c.pendingUpdatesMutex.Lock()
		if len(c.pendingUpdates) == 0 {
			c.pendingUpdates = nil
			c.pendingUpdatesMutex.Unlock()
			return
		}
		update := c.pendingUpdates[0]
		if update.txn != nil {
			c.pendingUpdatesMutex.Unlock()
			return
		}
		c.pendingUpdates = c.pendingUpdates[1:]
		c.pendingUpdatesMutex.Unlock()
		c.eventBus.Publish(update.event.Type, update.event)
	}
}

// addBlockInternal performs all block-adding logic but returns the event
// instead of publishing it. This allows AddBlocks to defer event
// publication until the entire batch transaction has committed, preventing
// subscribers from observing data that may be rolled back.
func (c *Chain) addBlockInternal(
	ctx context.Context,
	block ledger.Block,
	point ocommon.Point,
	txn *database.Txn,
	matchPendingHeader bool,
	deferred bool,
	admit func() bool,
) (event.Event, error) {
	if c == nil {
		return event.Event{}, errors.New("chain is nil")
	}
	if txn == nil && c.persistent {
		endStandalone, err := c.beginStandaloneAdd()
		if err != nil {
			return event.Event{}, fmt.Errorf(
				"wait for caller transaction adds: %w", err,
			)
		}
		defer endStandalone()
	}
	// A caller-supplied transaction carries the block's store write out of the
	// chain's sight: addBlockLocked advances the tip under c.mutex, and the
	// caller commits at a moment the chain neither performs nor observes.
	// Record it before the tip moves and release the record when that
	// transaction concludes -- on commit and on rollback alike -- so a removal
	// path in between cannot ask the store for the index it left behind. A nil
	// transaction needs none of this: the chain's own write commits before the
	// tip advances. See pendingAddBarrier.
	endAdd := c.beginCallerTxnAdd(txn)
	defer endAdd()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	// We get a write lock on the manager to cover the integrity checks and adding the block below
	c.manager.mutex.Lock()
	defer c.manager.mutex.Unlock()
	// Ask the caller, under the same lock that serializes every chain
	// mutation, whether this add is still wanted. Evaluating it here is the
	// point: a caller that checks its own precondition before calling has
	// already released whatever it inspected, so a rollback landing in
	// between would leave that check stale. See AddBlockWithPointDeferredIf.
	if admit != nil && !admit() {
		return event.Event{}, ErrBlockAddNotAdmitted
	}
	// Verify chain integrity
	if err := c.reconcile(ctx); err != nil {
		return event.Event{}, fmt.Errorf("reconcile chain: %w", err)
	}
	c.recordCallerTxnAdd(txn)
	evt, err := c.addBlockLocked(
		ctx,
		block,
		point,
		txn,
		true,
		matchPendingHeader,
	)
	if err != nil {
		c.pendingAdds.discardLast(txn)
		return event.Event{}, err
	}
	// Deferred callers (the mutex-holding blockfetch drain) publish through the
	// chain-level sequencer rather than inline. Enqueue while c.mutex is still
	// held so this add is sequenced ahead of any mutation that acquires the
	// lock after it; the caller drains after releasing its outer ledger mutex.
	// See the pendingUpdates field and PublishPendingChainUpdates.
	if deferred || txn != nil {
		c.queueDeferredTxnEventLocked(evt, txn)
	}
	return evt, nil
}

func (c *Chain) addBlockLocked(
	ctx context.Context,
	block ledger.Block,
	point ocommon.Point,
	txn *database.Txn,
	notifyWaiters bool,
	matchPendingHeader bool,
) (event.Event, error) {
	blockHashBytes := point.Hash
	if len(blockHashBytes) == 0 {
		blockHashBytes = block.Hash().Bytes()
		point = ocommon.NewPoint(block.SlotNumber(), blockHashBytes)
	}
	// The hash is stored as the block's key and read back into fixed-width
	// hash types, so a wrong length is refused here rather than persisted.
	if len(blockHashBytes) != lcommon.Blake2b256Size {
		return event.Event{}, fmt.Errorf(
			"block hash at slot %d: expected %d bytes, got %d",
			point.Slot,
			lcommon.Blake2b256Size,
			len(blockHashBytes),
		)
	}
	blockPrevHashBytes := []byte(nil)
	blockNumber := block.BlockNumber()
	// Check that the new block matches our first header, if any
	if matchPendingHeader && len(c.headers) > 0 {
		firstHeader := c.headers[0]
		if !bytes.Equal(blockHashBytes, firstHeader.point.Hash) {
			return event.Event{}, NewBlockNotMatchHeaderError(
				hex.EncodeToString(blockHashBytes),
				firstHeader.header.Hash().String(),
			)
		}
		blockPrevHashBytes = firstHeader.prevHash
		blockNumber = firstHeader.blockNumber
	}
	if len(blockPrevHashBytes) == 0 {
		blockPrevHashBytes = block.PrevHash().Bytes()
	}
	// Check that this block fits on the current chain tip
	if c.tipBlockIndex >= initialBlockIndex {
		if !bytes.Equal(blockPrevHashBytes, c.currentTip.Point.Hash) {
			return event.Event{}, NewBlockNotFitChainTipError(
				hex.EncodeToString(blockHashBytes),
				hex.EncodeToString(blockPrevHashBytes),
				hex.EncodeToString(c.currentTip.Point.Hash),
			)
		}
		// Bind the block number to the parent's (defense in depth alongside the
		// header-ingestion check): a block that fits on the tip must carry a
		// contiguous number so a forged number cannot enter the chain.
		if !blockNumberContiguous(
			block.Era().Id,
			blockNumber,
			c.currentTip.BlockNumber,
		) {
			return event.Event{}, NewBlockNumberNotContiguousError(
				hex.EncodeToString(blockHashBytes),
				blockNumber,
				c.currentTip.BlockNumber,
			)
		}
		// A block matching a queued header was ordered when the header was
		// queued; a locally forged block was not. The parent is read only
		// when the plain rule fails, since otherwise it is a store read per
		// block.
		if point.Slot <= c.currentTip.Point.Slot {
			parent, err := c.tipSlotParentLocked(ctx, txn)
			if err != nil {
				return event.Event{}, err
			}
			if !SlotFollowsParent(
				block.Era().Id,
				isByronBoundaryBlock(block),
				point.Slot,
				parent,
			) {
				return event.Event{}, NewSlotNotAfterParentError(
					hex.EncodeToString(blockHashBytes),
					point.Slot,
					parent.Slot,
				)
			}
		}
	} else if c.atOriginAfterMutation() && !firstBlockNumberValid(blockNumber) {
		// Chain rolled back to origin: anchor the first block on its block
		// number -- taken from the matching queued header when there is one --
		// the only continuity the chain can check here. A queued header does
		// not exempt the block from the check. See atOriginAfterMutation.
		return event.Event{}, newBlockNotFitChainOriginError(
			hex.EncodeToString(blockHashBytes),
			hex.EncodeToString(blockPrevHashBytes),
		)
	}
	// Build new block record
	tmpPoint := point
	newBlockIndex := c.tipBlockIndex + 1
	tmpBlock := models.Block{
		ID:       newBlockIndex,
		Slot:     tmpPoint.Slot,
		Hash:     tmpPoint.Hash,
		Number:   blockNumber,
		Type:     uint(block.Type()), //nolint:gosec
		PrevHash: blockPrevHashBytes,
		Cbor:     block.Cbor(),
	}
	if err := c.manager.addBlock(tmpBlock, txn, c.persistent); err != nil {
		return event.Event{}, fmt.Errorf("store block: %w", err)
	}
	if !c.persistent {
		c.blocks = append(c.blocks, tmpPoint)
	}
	// Remove matching header entry, if any
	var discardedHeaders []lcommon.Blake2b256
	if matchPendingHeader && len(c.headers) > 0 {
		c.setHeadersLocked(slices.Delete(c.headers, 0, 1))
	} else if !matchPendingHeader {
		discardedHeaders = c.queuedHeaderHashes()
		if len(discardedHeaders) > 0 {
			finishWithdrawal := c.beginWithdrawalLocked()
			defer finishWithdrawal()
		}
		c.setHeadersLocked(c.headers[:0])
	}
	// Update tip
	c.currentTip = ochainsync.Tip{
		Point:       tmpPoint,
		BlockNumber: blockNumber,
	}
	c.tipBlockIndex = newBlockIndex
	if c.persistent && newBlockIndex > c.rollbackAnchorBlockIndex {
		c.rollbackAnchorBlockIndex = newBlockIndex
	}
	c.mutationGeneration++
	c.headerMutationGeneration++
	// A locally forged block discards the queued peer headers without
	// rolling anything back, so nothing else voids the Leios announcements
	// they carried: the chain.update this produces is a block add, not a
	// rollback. The chain grew, so those headers can sit at or below the
	// new tip and Point cannot name them -- RbHashes does. Enqueued under
	// c.mutex like every other header-lifecycle event, so it stays ordered
	// against the announcements addBlockHeader queues.
	if len(discardedHeaders) > 0 {
		c.queueDeferredTxnEventLocked(headerInvalidationEvent(
			c.currentTip.Point,
			HeaderInvalidationLocalBlock,
			c.nextHeaderSeqLocked(),
			discardedHeaders,
		), txn)
	}
	// A locally forged block never passes through addBlockHeader, so its own
	// announcement would otherwise be armed only from ChainUpdateEventType,
	// on a topic the consumer selects independently of this one. That is a
	// race it cannot win when the block competes with a discarded peer
	// header at the same slot: the peer's vote occupies the (slot, voter)
	// vote id, the block's arming arrives first and its vote is rejected as
	// a duplicate, and the invalidation above then frees the id with nothing
	// left to retry. Announcing it here, sequenced immediately behind that
	// invalidation, means the id is always free before the consumer arms it.
	// The apply-driven path stays as an idempotent backstop. A block that
	// announces nothing has no vote id to race for, so it publishes nothing
	// here; the consumer learns of it from ChainUpdateEventType.
	if !matchPendingHeader {
		if evt, ok := leiosHeaderEvent(
			block.Header(),
			lcommon.NewBlake2b256(blockHashBytes),
			c.nextHeaderSeqLocked(),
		); ok {
			_, announces := evt.Data.(ChainHeaderAnnouncementEvent)
			if announces {
				c.queueDeferredTxnEventLocked(evt, txn)
			}
		}
	}
	if notifyWaiters {
		c.notifyWaitingIterators()
	}
	if c.eventBus == nil {
		return event.Event{}, nil
	}
	// Build event for caller to publish after transaction commit
	evt := event.NewEvent(
		ChainUpdateEventType,
		ChainBlockEvent{
			Point: tmpPoint,
			Block: tmpBlock,
		},
	)
	return evt, nil
}

func (c *Chain) AddBlocks(
	ctx context.Context,
	blocks []ledger.Block,
) (err error) {
	if c == nil {
		return errors.New("chain is nil")
	}
	batchOffset := 0
	batchSize := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batchSize = min(
			blockImportBatchSize,
			len(blocks)-batchOffset,
		)
		if batchSize == 0 {
			break
		}
		// Collect events during the transaction so they can be
		// published only after the transaction commits successfully.
		// This prevents subscribers from observing rolled-back data
		// when a later block in the batch fails.
		pendingEvents := make([]event.Event, 0, batchSize)
		// Hold the batch-commit barrier from before this batch mutates the
		// in-memory chain until its transaction has concluded, so a
		// concurrent rollback cannot resolve an index the store has yet to
		// commit. See the batchCommitMutex field.
		err := func() error {
			c.batchCommitMutex.RLock()
			defer c.batchCommitMutex.RUnlock()
			txn, txnErr := c.manager.db.BlockBatchTxnContext(ctx)
			if txnErr != nil {
				return txnErr
			}
			var (
				saved        chainBatchSnapshot
				applied      chainBatchPosition
				batchApplied bool
			)
			err := txn.Do(func(txn *database.Txn) error {
				c.mutex.Lock()
				defer c.mutex.Unlock()
				c.manager.mutex.Lock()
				defer c.manager.mutex.Unlock()
				if err := c.reconcile(ctx); err != nil {
					return fmt.Errorf("reconcile chain: %w", err)
				}
				saved = c.batchSnapshotLocked()
				for _, tmpBlock := range blocks[batchOffset : batchOffset+batchSize] {
					var evt event.Event
					err := ctx.Err()
					if err == nil {
						evt, err = c.addBlockLocked(
							ctx,
							tmpBlock,
							ocommon.Point{},
							txn,
							false,
							true,
						)
					}
					if err != nil {
						c.restoreBatchBlocksLocked(saved)
						c.restoreBatchHeadersLocked(saved)
						return err
					}
					if evt.Type != "" {
						pendingEvents = append(pendingEvents, evt)
					}
				}
				batchApplied = true
				applied = c.batchPositionLocked()
				return ctx.Err()
			})
			if err != nil && batchApplied {
				c.restoreFailedBatch(saved, applied, err,
					"skipped in-memory restore after block batch commit failure: chain moved under the batch")
			}
			return err
		}()
		if err != nil {
			return err
		}
		c.notifyWaitingIterators()
		// Transaction committed successfully; publish all events. This
		// bulk-import path (internal/node/load) does not run under a ledger
		// mutex, so an inline Publish here cannot stall the chainsync drain.
		if c.eventBus != nil {
			for _, evt := range pendingEvents {
				c.eventBus.Publish(ChainUpdateEventType, evt)
			}
		}
		batchOffset += batchSize
	}
	return nil
}

// RawBlock contains pre-extracted block fields for direct storage
// without requiring a full ledger.Block decode.
type RawBlock struct {
	Slot        uint64
	Hash        []byte
	BlockNumber uint64
	Type        uint
	PrevHash    []byte
	Cbor        []byte
	// Immutable, when set, names where Cbor already sits in a chunk file of
	// the ImmutableDB: the block is stored with that marker as its body
	// instead of a copy of Cbor, which still feeds the callback.
	Immutable *types.ImmutableMarker
}

func (c *Chain) addRawBlockLocked(
	rb RawBlock,
	txn *database.Txn,
	callback func(RawBlock, *database.Txn) error,
) (event.Event, error) {
	// Validate hash fields before any comparisons
	if len(rb.Hash) == 0 {
		return event.Event{}, errors.New(
			"invalid raw block: empty Hash",
		)
	}
	// Validate PrevHash only when tipBlockIndex >= initialBlockIndex. When tipBlockIndex < initialBlockIndex
	// but headers are queued, we may be inserting the genesis/first block which legitimately has no PrevHash.
	// The narrower check ensures we only enforce PrevHash presence once the chain is beyond the initial block.
	if c.tipBlockIndex >= initialBlockIndex &&
		len(rb.PrevHash) == 0 {
		return event.Event{}, errors.New(
			"invalid raw block: empty PrevHash",
		)
	}
	// Check that the new block matches our first header, if any
	if len(c.headers) > 0 {
		firstHeader := c.headers[0]
		if !bytes.Equal(rb.Hash, firstHeader.point.Hash) {
			return event.Event{}, NewBlockNotMatchHeaderError(
				hex.EncodeToString(rb.Hash),
				firstHeader.header.Hash().String(),
			)
		}
	}
	// Check that this block fits on the current chain tip
	if c.tipBlockIndex >= initialBlockIndex {
		if !bytes.Equal(rb.PrevHash, c.currentTip.Point.Hash) {
			return event.Event{}, NewBlockNotFitChainTipError(
				hex.EncodeToString(rb.Hash),
				hex.EncodeToString(rb.PrevHash),
				hex.EncodeToString(c.currentTip.Point.Hash),
			)
		}
	} else if c.atOriginAfterMutation() &&
		!firstBlockNumberValid(rb.BlockNumber) {
		// Chain rolled back to origin: anchor the first block on its block
		// number, the only continuity the chain can check here. A queued
		// header does not exempt the block -- the hash check above binds the
		// hash, not the number. See atOriginAfterMutation.
		return event.Event{}, newBlockNotFitChainOriginError(
			hex.EncodeToString(rb.Hash),
			hex.EncodeToString(rb.PrevHash),
		)
	}
	tmpPoint := ocommon.NewPoint(rb.Slot, rb.Hash)
	newBlockIndex := c.tipBlockIndex + 1
	tmpBlock := models.Block{
		ID:       newBlockIndex,
		Slot:     tmpPoint.Slot,
		Hash:     tmpPoint.Hash,
		Number:   rb.BlockNumber,
		Type:     rb.Type,
		PrevHash: rb.PrevHash,
		Cbor:     rb.Cbor,
	}
	var persistErr error
	if rb.Immutable != nil && c.persistent {
		persistErr = c.manager.db.BlockCreateImmutable(
			tmpBlock, *rb.Immutable, txn,
		)
	} else {
		persistErr = c.manager.addBlock(tmpBlock, txn, c.persistent)
	}
	if persistErr != nil {
		return event.Event{}, fmt.Errorf("persisting block: %w", persistErr)
	}
	if callback != nil {
		if err := callback(rb, txn); err != nil {
			return event.Event{}, err
		}
	}
	if !c.persistent {
		c.blocks = append(c.blocks, tmpPoint)
	}
	if len(c.headers) > 0 {
		c.setHeadersLocked(slices.Delete(c.headers, 0, 1))
	}
	c.currentTip = ochainsync.Tip{
		Point:       tmpPoint,
		BlockNumber: rb.BlockNumber,
	}
	c.tipBlockIndex = newBlockIndex
	if c.persistent && newBlockIndex > c.rollbackAnchorBlockIndex {
		c.rollbackAnchorBlockIndex = newBlockIndex
	}
	c.mutationGeneration++
	c.headerMutationGeneration++
	// Build event for deferred publication (same pattern as
	// addBlockLocked — publish after the transaction commits).
	if c.eventBus != nil {
		return event.NewEvent(
			ChainUpdateEventType,
			ChainBlockEvent{
				Point: tmpPoint,
				Block: tmpBlock,
			},
		), nil
	}
	return event.Event{}, nil
}

// AddRawBlocks adds a batch of pre-extracted blocks to the chain.
func (c *Chain) AddRawBlocks(ctx context.Context, blocks []RawBlock) error {
	return c.addRawBlocks(ctx, blocks, nil)
}

// AddRawBlocksWithCallback adds a batch of pre-extracted blocks to the chain
// and runs the callback in the same transaction after each block is persisted.
// Callers can use this to atomically attach additional blob-side state, such as
// offset indexes, without reopening the immutable DB on resume.
//
// The callback executes with c.mutex and c.manager.mutex locked, inside the
// active blob transaction, and BEFORE c.currentTip / c.tipBlockIndex are
// updated for the just-persisted block. As a result:
//   - The callback must not call back into Chain or ChainManager methods that
//     acquire those same locks (e.g., c.Tip(), c.HeaderTip(),
//     c.BlockByPoint()) — doing so will deadlock.
//   - Tip-state observed via fields read under those locks reflects the
//     pre-update tip, not the block being added.
//
// Error semantics: a callback error aborts the entire current batch, not just
// the offending block. addRawBlocks drives the loop inside txn.Do, which rolls
// back every block persisted by that transaction when the callback returns
// non-nil. Callers should make per-batch decisions idempotent so a retry on a
// later batch does not duplicate effects from a partial earlier attempt.
func (c *Chain) AddRawBlocksWithCallback(
	ctx context.Context,
	blocks []RawBlock,
	callback func(RawBlock, *database.Txn) error,
) error {
	return c.addRawBlocks(ctx, blocks, callback)
}

// batchRestoreIsSafeLocked reports whether a failed add batch may write its
// pre-batch snapshot back over the current chain state.
//
// It may only do so while the chain still shows exactly what that batch left
// behind. addRawBlocks releases c.mutex and c.manager.mutex when its
// transaction closure returns, before txn.Do commits, so any other goroutine
// can move the chain before the Commit-failure path runs -- and rolling the
// primary chain back while blockfetch appends to it is what every ledger
// recovery rewind does. Writing the snapshot over a rollback's result raises
// tipBlockIndex back above blocks that rollback deleted, leaving the chain
// claiming a tip it does not store: the next rollback measures an inflated
// fork depth against it, and any lookup in the resurrected span reports the
// block as missing.
//
// Callers must hold c.mutex and c.manager.mutex.
func (c *Chain) batchRestoreIsSafeLocked(
	appliedTip ochainsync.Tip,
	appliedTipBlockIndex uint64,
	appliedGeneration uint64,
) bool {
	return c.tipBlockIndex == appliedTipBlockIndex &&
		c.mutationGeneration == appliedGeneration &&
		bytes.Equal(c.currentTip.Point.Hash, appliedTip.Point.Hash)
}

func (c *Chain) addRawBlocks(
	ctx context.Context,
	blocks []RawBlock,
	callback func(RawBlock, *database.Txn) error,
) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	batchOffset := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		batchSize := min(blockImportBatchSize, len(blocks)-batchOffset)
		if batchSize == 0 {
			break
		}
		// Collect events inside the transaction callback and
		// publish them only after the transaction commits
		// successfully.
		pendingEvents := make([]event.Event, 0, batchSize)
		// Hold the batch-commit barrier from before this batch mutates the
		// in-memory chain until its transaction has concluded, so a
		// concurrent rollback cannot resolve an index the store has yet to
		// commit. See the batchCommitMutex field.
		err := func() error {
			c.batchCommitMutex.RLock()
			defer c.batchCommitMutex.RUnlock()
			txn, txnErr := c.manager.db.BlockBatchTxnContext(ctx)
			if txnErr != nil {
				return txnErr
			}
			// addRawBlockLocked mutates c.currentTip, c.tipBlockIndex,
			// c.headers, and c.blocks before the txn commits. If a
			// later block in the batch fails the closure restores the
			// pre-batch state, but txn.Do also runs Commit *after* the
			// closure returns and after the chain locks are released —
			// a Commit failure rolls back the persistent state while
			// leaving the in-memory chain advanced. Capture the
			// snapshot here so we can also restore on Commit failure.
			var (
				saved        chainBatchSnapshot
				applied      chainBatchPosition
				batchApplied bool
			)
			err := txn.Do(func(txn *database.Txn) error {
				batch := blocks[batchOffset : batchOffset+batchSize]
				c.mutex.Lock()
				defer c.mutex.Unlock()
				c.manager.mutex.Lock()
				defer c.manager.mutex.Unlock()
				if err := c.reconcile(ctx); err != nil {
					return fmt.Errorf("reconcile: %w", err)
				}
				saved = c.batchSnapshotLocked()
				for _, rb := range batch {
					var evt event.Event
					err := ctx.Err()
					if err == nil {
						evt, err = c.addRawBlockLocked(
							rb,
							txn,
							callback,
						)
					}
					if err != nil {
						c.restoreBatchBlocksLocked(saved)
						c.restoreBatchHeadersLocked(saved)
						return err
					}
					if evt.Type != "" {
						pendingEvents = append(
							pendingEvents, evt,
						)
					}
				}
				// Record what this batch leaves behind so the Commit-failure
				// path below can tell its own state from someone else's.
				batchApplied = true
				applied = c.batchPositionLocked()
				return ctx.Err()
			})
			if err != nil {
				if batchApplied {
					c.restoreFailedBatch(saved, applied, err,
						"skipped in-memory restore after batch commit failure: chain moved under the batch")
				}
				return fmt.Errorf("add raw block batch: %w", err)
			}
			return nil
		}()
		if err != nil {
			return err
		}
		c.notifyWaitingIterators()
		// Publish events (only when eventBus is set). Not reached under a
		// ledger mutex, so an inline Publish is safe here.
		if c.eventBus != nil {
			for _, evt := range pendingEvents {
				c.eventBus.Publish(
					ChainUpdateEventType, evt,
				)
			}
		}
		batchOffset += batchSize
	}
	return nil
}

// HeaderTipChanged returns a channel that is closed the next time the header
// tip may have moved: a header is queued, or a block is added or rolled back.
// A wake can be spurious, so the waiter re-reads the tip.
func (c *Chain) HeaderTipChanged() <-chan struct{} {
	c.headerTipMutex.Lock()
	defer c.headerTipMutex.Unlock()
	if c.headerTipChange == nil {
		c.headerTipChange = make(chan struct{})
	}
	return c.headerTipChange
}

func (c *Chain) notifyHeaderTipChanged() {
	c.headerTipMutex.Lock()
	defer c.headerTipMutex.Unlock()
	if c.headerTipChange != nil {
		close(c.headerTipChange)
		c.headerTipChange = nil
	}
}

func (c *Chain) notifyWaitingIterators() {
	c.notifyHeaderTipChanged()
	c.waitingChanMutex.Lock()
	defer c.waitingChanMutex.Unlock()
	if c.waitingChan != nil {
		close(c.waitingChan)
		c.waitingChan = nil
	}
}

func (c *Chain) Rollback(ctx context.Context, point ocommon.Point) error {
	return c.rollback(ctx, point, false)
}

// RollbackUnbounded behaves like Rollback, but does not require the security
// parameter K to be configured and does not reject a rollback for exceeding
// it. It exists for reconciling a persistent chain against a caller's own
// prior local state -- e.g. the primary chain against the ledger's own
// applied tip at startup, before ChainManager.SetLedger has configured K --
// where the depth is whatever the two locally-durable stores drifted, not a
// peer-supplied point subject to the same-security-guarantee K exists to
// enforce. Follow-on rollbacks initiated by an untrusted peer must always use
// Rollback, never this.
func (c *Chain) RollbackUnbounded(
	ctx context.Context,
	point ocommon.Point,
) error {
	return c.rollback(ctx, point, true)
}

func (c *Chain) rollback(
	ctx context.Context,
	point ocommon.Point,
	unbounded bool,
) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	if _, err := c.rollbackLocked(ctx, point, unbounded); err != nil {
		return err
	}
	// rollbackLocked queued this rollback's events on the chain-level
	// sequencer under c.mutex, so draining here -- with the lock released,
	// to avoid deadlocking a subscriber that calls back into chain/manager
	// state -- publishes them in true chain-mutation order relative to any
	// concurrent deferred add. Publishing them inline instead would let an
	// add that mutated the chain after this rollback be published before it.
	c.PublishPendingChainUpdates()
	return nil
}

// RollbackDeferred rewinds the chain exactly like Rollback but, instead of
// publishing the resulting chain.update / chain.fork events inline, enqueues
// them on the chain-level sequencer under c.mutex and returns them (the return
// value is retained for callers/tests that inspect it; publication happens only
// through the sequencer). The ledger's rollbackChainAndStateDeferred calls this
// while holding chainsyncMutex and then drains the sequencer after the mutex is
// released, so delivery (which can backpressure on a full subscriber buffer)
// never runs under the lock. Publishing inline under chainsyncMutex risks the
// same drain deadlock described on AddBlockWithPointDeferred.
//
// Enqueuing under c.mutex is what keeps this rollback's chain.update correctly
// ordered against a concurrent blockfetch add: the two run under different
// ledger mutexes and once flushed independent per-handler queues, so a rollback
// that mutated the chain after an add could otherwise be published before it.
// The shared sequencer preserves true chain-mutation order across both. See the
// pendingUpdates field and PublishPendingChainUpdates.
func (c *Chain) RollbackDeferred(
	ctx context.Context,
	point ocommon.Point,
) ([]event.Event, error) {
	if c == nil {
		return nil, errors.New("chain is nil")
	}
	return c.rollbackLocked(ctx, point, false)
}

// RollbackDeferredWithPreflight runs before and the rollback under one chain
// mutation barrier. The callback must validate the point and complete any
// external effects that have to precede truncation. A callback error leaves
// the chain unchanged; callers must settle any prior rollback intent before
// entering the barrier, because its recovery may itself rewind the chain.
func (c *Chain) RollbackDeferredWithPreflight(
	ctx context.Context,
	point ocommon.Point,
	before func() error,
) ([]event.Event, error) {
	if c == nil {
		return nil, errors.New("chain is nil")
	}
	c.batchCommitMutex.Lock()
	defer c.batchCommitMutex.Unlock()
	if err := c.awaitPendingCallerAdds(); err != nil {
		return nil, fmt.Errorf(
			"wait for pending caller adds before preflight: %w", err,
		)
	}
	if before != nil {
		if err := before(); err != nil {
			return nil, err
		}
	}
	return c.rollbackWithMutationBarrierHeld(ctx, point, false)
}

// rollbackForkDepth returns the number of blocks a rollback to
// rollbackBlockIndex removes from the chain. The rollback point is normally at
// or behind the tip, but it can sit ahead of the tip: rolled-back blocks stay
// resolvable through the manager's block cache with their original (higher)
// block index, and ephemeral fork chains index above the primary chain tip, so
// fork resolution can hand us a rollback point above the current tip. Nothing
// sits between the tip and a point ahead of it, so the fork depth is zero.
// Subtracting directly would wrap around uint64 and make any such rollback look
// deeper than the security parameter K, which rejected and denied every peer
// permanently.
//
// rollbackPointBlock now refuses a point above the tip before either rollback
// entry point reaches this function, so the saturating branch is not exercised
// from Rollback or ValidateRollback any more. It is kept, and unit-tested
// directly by TestRollbackForkDepthSaturates, so the underflow cannot creep
// back in through a future caller.
//
// Callers must hold c.mutex.
func (c *Chain) rollbackForkDepth(
	point ocommon.Point,
	rollbackBlockIndex uint64,
) uint64 {
	if rollbackBlockIndex <= c.tipBlockIndex {
		return c.tipBlockIndex - rollbackBlockIndex
	}
	slog.Default().Warn(
		"rollback point is ahead of chain tip, treating fork depth as zero",
		"rollback_slot", point.Slot,
		"rollback_block_index", rollbackBlockIndex,
		"tip_slot", c.currentTip.Point.Slot,
		"tip_block_index", c.tipBlockIndex,
	)
	return 0
}

// persistRollbackAnchorLocked records anchor under rollbackHighWaterKey
// before a rollback removes the blocks above it, so a crash or restart cannot
// lose the high-water mark. Callers must hold c.mutex.
func (c *Chain) persistRollbackAnchorLocked(anchor uint64) error {
	if !c.persistent || c.manager.db == nil ||
		anchor == c.persistedRollbackAnchor {
		return nil
	}
	if err := c.manager.db.SetChainState(
		rollbackHighWaterKey,
		strconv.FormatUint(anchor, 10),
		nil,
	); err != nil {
		return fmt.Errorf("persist rollback high-water mark: %w", err)
	}
	c.persistedRollbackAnchor = anchor
	return nil
}

// ResetRollbackAnchorToTip lowers the cumulative rollback bound to the current
// tip. Local recovery that descends past K deliberately, one K-bounded step at
// a time, calls it before each step so that step is measured from the live tip
// as an ordinary rollback was before the anchor existed. It must never be
// reachable from a peer-initiated rollback.
func (c *Chain) ResetRollbackAnchorToTip() error {
	if c == nil || !c.persistent {
		return nil
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.rollbackAnchorBlockIndex == c.tipBlockIndex {
		return nil
	}
	if err := c.persistRollbackAnchorLocked(c.tipBlockIndex); err != nil {
		return err
	}
	c.rollbackAnchorBlockIndex = c.tipBlockIndex
	return nil
}

// rollbackExceedsSecurityParam reports whether rollbackBlockIndex lies more
// than K blocks behind the highest durable point reached by the persistent
// selected chain. The anchor, rather than the current tip, makes the bound
// cumulative across successive rollbacks.
//
// Callers must hold c.mutex and c.manager.mutex and must separately reject an
// unconfigured security parameter.
func (c *Chain) rollbackExceedsSecurityParam(
	rollbackBlockIndex uint64,
) bool {
	if !c.persistent {
		return false
	}
	securityParam := uint64(c.manager.securityParam) //nolint:gosec
	if c.rollbackAnchorBlockIndex < securityParam {
		return false
	}
	return rollbackBlockIndex < c.rollbackAnchorBlockIndex-securityParam
}

// rollbackPointBlock resolves a rollback target to the block this chain must
// truncate to, rejecting any target the chain does not currently hold.
//
// The lookup itself goes through ChainManager.blockByPoint, which answers from
// the retained block cache before the database. That cache deliberately keeps
// blocks the primary chain rolled back so ephemeral fork chains can still
// reconcile against them (see removeBlockByIndex and Chain.reconcile), which
// means an abandoned block stays resolvable by point and still reports the
// block index it used to occupy. Another fork has usually taken that index over
// by the time a peer offers the abandoned point again.
//
// Truncating to that stale index leaves the chain claiming a tip it does not
// store: the block physically at tipBlockIndex belongs to the competing fork,
// while currentTip names the abandoned one. Every block appended afterwards is
// then spliced onto a parent that is absent from the chain, so a spender can
// reach the ledger whose producing block was never applied and cannot be found
// by UtxoByRef, by transaction metadata, or by the backward chain scan. That is
// the non-converging tip-band wedge.
//
// A target whose retained index sits ahead of the tip is refused here too. That
// is the fork-depth underflow shape: no chain block occupies the index, so
// obeying it raised tipBlockIndex above the last block the chain actually
// stores and left currentTip naming an absent block, punching a hole that chain
// iteration stops at. It must be refused as not-on-chain rather than as an
// over-K rollback: misclassifying it as exceeding the security parameter made
// a node permanently deny every peer, whereas a not-found rollback makes
// callers re-intersect and recover.
// rollbackForkDepth keeps its saturating arithmetic so no future caller can
// reintroduce the uint64 underflow that caused the misclassification.
//
// Callers must hold c.mutex and c.manager.mutex.
// checkEphemeralBufferSpan verifies that a fork's in-memory buffer holds an
// entry for every block it claims above its fork point. rollbackLocked indexes
// that buffer per rolled-back block, so a short buffer would otherwise surface
// as an out-of-range offset part-way through the deletion loop, after blocks
// had already been removed. Checking once up front keeps the rollback
// all-or-nothing. blockByIndexLocked applies the same bounds per lookup.
//
// Reaching the error means this chain's tip index and buffer already disagree,
// which no public call path produces; it is a corruption report, not a
// rejection of the caller's rollback point.
func (c *Chain) checkEphemeralBufferSpan() error {
	if c.persistent || c.tipBlockIndex <= c.lastCommonBlockIndex {
		return nil
	}
	want := c.tipBlockIndex - c.lastCommonBlockIndex
	if want <= uint64(len(c.blocks)) { //nolint:gosec
		return nil
	}
	return fmt.Errorf(
		"%w: %d blocks above fork point %d, buffer holds %d",
		ErrRollbackBeyondEphemeralChain,
		want,
		c.lastCommonBlockIndex,
		len(c.blocks),
	)
}

func (c *Chain) rollbackPointBlock(
	ctx context.Context,
	point ocommon.Point,
) (models.Block, error) {
	tmpBlock, err := c.manager.blockByPoint(ctx, point, nil)
	if err != nil {
		return models.Block{}, fmt.Errorf("lookup rollback point: %w", err)
	}
	if c.holdsBlockAtIndexLocked(ctx, tmpBlock.ID, tmpBlock.Hash) {
		return tmpBlock, nil
	}
	occupantHash := []byte(nil)
	if occupant, occErr := c.blockByIndexLocked(ctx, tmpBlock.ID); occErr == nil {
		occupantHash = occupant.Hash
	}
	c.manager.recordRollbackPointNotOnChain()
	slog.Default().Warn(
		"cross-fork splice prevented: rejecting rollback to a point this chain no longer holds",
		"component", "chain",
		"chain_id", c.id,
		"rollback_slot", point.Slot,
		"rollback_hash", hex.EncodeToString(point.Hash),
		"retained_block_index", tmpBlock.ID,
		"block_hash_at_index", hex.EncodeToString(occupantHash),
		"tip_block_index", c.tipBlockIndex,
		"tip_slot", c.currentTip.Point.Slot,
		"tip_hash", hex.EncodeToString(c.currentTip.Point.Hash),
	)
	return models.Block{}, fmt.Errorf(
		"%w: slot %d hash %s resolved to block index %d, which this chain no longer holds",
		ErrRollbackPointNotOnChain,
		point.Slot,
		hex.EncodeToString(point.Hash),
		tmpBlock.ID,
	)
}

// findQueuedHeader scans queued headers backward for the rollback point
// without mutating them, and returns one of three outcomes:
//   - (index, nil) if a queued header matches point exactly.
//   - (-1, nil) if every queued header is strictly ahead of point, or if
//     point's slot matches the oldest queued header's under a different
//     hash — either way point is not a queued header, so rollback falls
//     through to the block-committed chain.
//   - (-1, models.ErrBlockNotFound) if point falls strictly between two
//     queued headers, or beyond the newest one without matching it — a
//     target that is not a valid rollback point.
//
// Callers must hold c.mutex.
func (c *Chain) findQueuedHeader(point ocommon.Point) (int, error) {
	for i, header := range slices.Backward(c.headers) {
		if header.point.Slot > point.Slot {
			continue
		}
		if header.point.Slot == point.Slot &&
			bytes.Equal(header.point.Hash, point.Hash) {
			return i, nil
		}
		if header.point.Slot < point.Slot {
			return -1, models.ErrBlockNotFound
		}
	}
	return -1, nil
}

// HoldsQueuedHeader reports whether point is a header queued on this chain
// ahead of its blocks.
func (c *Chain) HoldsQueuedHeader(point ocommon.Point) bool {
	if c == nil {
		return false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	index, err := c.findQueuedHeader(point)
	return err == nil && index >= 0
}

// QueuedHeaderBlockNumber returns the block number of point when it is a
// header queued on this chain ahead of its blocks.
func (c *Chain) QueuedHeaderBlockNumber(point ocommon.Point) (uint64, bool) {
	if c == nil {
		return 0, false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	index, err := c.findQueuedHeader(point)
	if err != nil || index < 0 {
		return 0, false
	}
	return c.headers[index].blockNumber, true
}

// QueuedHeaderBodySize returns the body size declared by the header queued on
// this chain under hash. It reports false for a header not queued here and a
// Byron header, which declares none. A declared zero is reported: no valid
// body is empty, so it refuses every block under that header.
func (c *Chain) QueuedHeaderBodySize(hash []byte) (uint64, bool) {
	if c == nil {
		return 0, false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for _, queued := range c.headers {
		if !bytes.Equal(queued.point.Hash, hash) {
			continue
		}
		if queued.header.Era().Id == byron.EraIdByron {
			return 0, false
		}
		return queued.header.BlockBodySize(), true
	}
	return 0, false
}

// HoldsQueuedHeaderHash reports whether hash is queued on this chain ahead of
// its blocks.
func (c *Chain) HoldsQueuedHeaderHash(hash []byte) bool {
	if c == nil {
		return false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for _, header := range c.headers {
		if bytes.Equal(header.point.Hash, hash) {
			return true
		}
	}
	return false
}

// QueuedHeadersThrough returns, in chain order, the headers queued ahead of
// the chain's blocks up to and including the one with hash, together with the
// chain tip they extend, read under one lock so the two agree. It reports
// false when hash is not queued.
func (c *Chain) QueuedHeadersThrough(
	hash []byte,
) (ochainsync.Tip, []ledger.BlockHeader, bool) {
	if c == nil {
		return ochainsync.Tip{}, nil, false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for index, queued := range c.headers {
		if !bytes.Equal(queued.point.Hash, hash) {
			continue
		}
		headers := make([]ledger.BlockHeader, 0, index+1)
		for _, header := range c.headers[:index+1] {
			headers = append(headers, header.header)
		}
		return c.currentTip, headers, true
	}
	return ochainsync.Tip{}, nil, false
}

// checkImmutableFloor refuses a rollback that would remove a block already
// promoted to the ImmutableDB. It applies to bounded and unbounded rollbacks
// alike: the immutable tip is a storage fact, not a consensus bound.
func (c *Chain) checkImmutableFloor(rollbackBlockIndex uint64) error {
	if !c.persistent || c.manager.db == nil {
		return nil
	}
	return c.manager.db.CheckImmutableRollback(rollbackBlockIndex)
}

// ValidateRollback verifies that Rollback(point) would be accepted without
// mutating chain state. Callers can use this to avoid applying external
// side effects before the chain's rollback pre-checks have run.
func (c *Chain) ValidateRollback(
	ctx context.Context,
	point ocommon.Point,
) error {
	if c == nil {
		return errors.New("chain is nil")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.manager.mutex.Lock()
	defer c.manager.mutex.Unlock()
	// Verify chain integrity
	if err := c.reconcile(ctx); err != nil {
		return fmt.Errorf("reconcile chain: %w", err)
	}
	if c.persistent && c.manager.securityParam <= 0 {
		return ErrSecurityParamNotConfigured
	}
	// Check headers for rollback point without mutating them
	if len(c.headers) > 0 {
		idx, err := c.findQueuedHeader(point)
		if err != nil {
			return err
		}
		if idx >= 0 {
			return nil
		}
	}
	// Lookup block for rollback point. Slot 0 is a real slot, so a point is
	// only "names no block" when it carries neither a slot nor a hash --
	// gating on the slot alone let a hash-bearing point at slot 0 skip
	// membership validation and resolve against block index zero.
	var rollbackBlockIndex uint64
	if point.Slot > 0 || len(point.Hash) > 0 {
		tmpBlock, err := c.rollbackPointBlock(ctx, point)
		if err != nil {
			return err
		}
		rollbackBlockIndex = tmpBlock.ID
	}
	// Calculate fork depth before deleting blocks
	forkDepth := c.rollbackForkDepth(point, rollbackBlockIndex)
	// Reject rollbacks that exceed the security parameter K on
	// the persistent chain's highest durable point. Ephemeral
	// (fork-tracking) chains are not subject to this limit. When
	// the chain has never reached K blocks (initial sync), the
	// entire chain can be safely replaced during sync.
	securityParam := c.manager.securityParam
	if c.rollbackExceedsSecurityParam(rollbackBlockIndex) {
		slog.Default().Warn(
			"rejecting rollback that exceeds "+
				"security parameter K",
			"fork_depth", forkDepth,
			"rollback_depth",
			c.rollbackAnchorBlockIndex-rollbackBlockIndex,
			"security_param", securityParam,
			"rollback_slot", point.Slot,
		)
		return c.exceedsSecurityParamError(rollbackBlockIndex)
	}
	// Only a target within K of the anchor reaches this refusal, or an
	// unbounded rollback, which skips the K bound.
	return c.checkImmutableFloor(rollbackBlockIndex)
}

// exceedsSecurityParamError returns the refusal for a target deeper than K. A
// target that is also below the immutable tip reports both errors: the K bound
// is checked first so a peer-named target resyncs, and the floor error stays
// visible to callers that must never cross it.
func (c *Chain) exceedsSecurityParamError(rollbackBlockIndex uint64) error {
	if floorErr := c.checkImmutableFloor(rollbackBlockIndex); floorErr != nil {
		return errors.Join(ErrRollbackExceedsSecurityParam, floorErr)
	}
	return ErrRollbackExceedsSecurityParam
}

// rollbackLocked performs all rollback logic under locks and returns
// events to be published by the caller after locks are released.
//
// unbounded skips both the security-parameter-configured check and the
// rollback-depth bound itself -- see RollbackUnbounded.
//
// rollbackLocked performs the rollback and enqueues the resulting events on the
// chain-level sequencer. Both entry points publish through that sequencer; they
// differ only in who drains it -- RollbackDeferred's caller once it releases
// its outer ledger mutex, or Rollback itself before it returns.
func (c *Chain) rollbackLocked(
	ctx context.Context,
	point ocommon.Point,
	unbounded bool,
) ([]event.Event, error) {
	// Wait for any chain-owned batch transaction that has already applied to
	// the in-memory chain to conclude, so the removal loop cannot ask the
	// store for an index whose write has not committed yet. See the
	// batchCommitMutex field.
	c.batchCommitMutex.Lock()
	defer c.batchCommitMutex.Unlock()
	return c.rollbackWithMutationBarrierHeld(ctx, point, unbounded)
}

func (c *Chain) rollbackWithMutationBarrierHeld(
	ctx context.Context,
	point ocommon.Point,
	unbounded bool,
) ([]event.Event, error) {
	// Advanced even when the rollback is refused: a spurious advance only
	// costs a reader one re-resolution.
	defer c.withdrawalGeneration.Add(1)
	// A queued-header rollback does not remove persistent blocks and therefore
	// must not wait for unrelated caller transactions. Check that case before
	// waiting; the full check is repeated below after the wait because headers
	// can change while a caller transaction concludes.
	//
	// Removing no persistent block is not the same as mutating nothing: this
	// path trims the queued-header list, which is exactly the state
	// finishCallerTxnAdd restores when a caller-supplied transaction rolls
	// back. Taking it underneath an outstanding caller add would let that
	// restore write the pre-add queue back over the trim, resurrecting
	// headers this path has already published a HeaderInvalidationRollback
	// for. So it is taken only while no such add is in flight; otherwise the
	// rollback falls through to awaitPendingCallerAdds and re-checks the
	// header queue afterwards. Every in-tree add passes a nil transaction and
	// records no hold, so the fast path is taken exactly as often as before.
	c.mutex.Lock()
	if len(c.headers) > 0 && c.pendingAdds.heldCount() == 0 {
		c.manager.mutex.Lock()
		if err := c.reconcile(ctx); err != nil {
			c.manager.mutex.Unlock()
			c.mutex.Unlock()
			return nil, fmt.Errorf("reconcile chain: %w", err)
		}
		if c.persistent && c.manager.securityParam <= 0 && !unbounded {
			c.manager.mutex.Unlock()
			c.mutex.Unlock()
			return nil, ErrSecurityParamNotConfigured
		}
		c.manager.mutex.Unlock()
		idx, err := c.findQueuedHeader(point)
		if err != nil {
			c.mutex.Unlock()
			return nil, err
		}
		if idx >= 0 {
			// Same invalidation the post-wait header path publishes
			// below. Those headers never become blocks, and this path
			// returns no chain.update event, so without it any
			// announcement they carried stays armed with nothing left
			// to void it.
			discarded := c.queuedHeaderHashes()[idx+1:]
			dropped := len(discarded)
			finishWithdrawal := c.beginBlockWithdrawalLocked()
			c.setHeadersLocked(slices.Delete(c.headers, idx+1, len(c.headers)))
			if dropped > 0 {
				c.headerMutationGeneration++
				c.queueDeferredEventLocked(headerInvalidationEvent(
					point,
					HeaderInvalidationRollback,
					c.nextHeaderSeqLocked(),
					discarded,
				))
			}
			finishWithdrawal()
			c.mutex.Unlock()
			return nil, nil
		}
	}
	c.mutex.Unlock()
	// The write hold above excludes further caller-transaction adds; this waits
	// for the ones already recorded, so no index the removal loop reaches is
	// one the store has yet to be given. See pendingAddBarrier.
	if err := c.awaitPendingCallerAdds(); err != nil {
		return nil, fmt.Errorf("wait for pending caller transactions: %w", err)
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	// We get a write lock on the manager to cover the integrity checks and block deletions
	c.manager.mutex.Lock()
	defer c.manager.mutex.Unlock()
	// Verify chain integrity
	if err := c.reconcile(ctx); err != nil {
		return nil, fmt.Errorf("reconcile chain: %w", err)
	}
	if c.persistent && c.manager.securityParam <= 0 && !unbounded {
		return nil, ErrSecurityParamNotConfigured
	}
	// Check headers for rollback point. The scan itself does not mutate
	// c.headers, so a not-found error leaves the queue untouched; headers
	// are only deleted once we know the rollback will actually apply
	if len(c.headers) > 0 {
		idx, err := c.findQueuedHeader(point)
		if err != nil {
			return nil, err
		}
		if idx >= 0 {
			// Rollback point is a queued header. Drop only the headers
			// after it and leave the matched header itself queued.
			discarded := c.queuedHeaderHashes()[idx+1:]
			dropped := len(discarded)
			finishWithdrawal := c.beginBlockWithdrawalLocked()
			defer finishWithdrawal()
			c.setHeadersLocked(slices.Delete(c.headers, idx+1, len(c.headers)))
			// Those headers never become blocks, so any announcement
			// they carried is void. This path returns no chain.update
			// event at all -- no block was removed -- so without this
			// the announcements would stay armed with nothing left to
			// void them.
			if dropped > 0 {
				c.headerMutationGeneration++
				c.queueDeferredEventLocked(headerInvalidationEvent(
					point,
					HeaderInvalidationRollback,
					c.nextHeaderSeqLocked(),
					discarded,
				))
			}
			return nil, nil
		}
	}
	// Lookup block for rollback point. See ValidateRollback: a point at slot
	// 0 that carries a hash still names a block, and skipping the lookup for
	// it deletes the chain tail while setting currentTip to a point whose
	// block is not retained.
	var rollbackBlockIndex uint64
	var tmpBlock models.Block
	if point.Slot > 0 || len(point.Hash) > 0 {
		var err error
		tmpBlock, err = c.rollbackPointBlock(ctx, point)
		if err != nil {
			return nil, err
		}
		rollbackBlockIndex = tmpBlock.ID
	}
	// Calculate fork depth before deleting blocks
	forkDepth := c.rollbackForkDepth(point, rollbackBlockIndex)
	// Reject rollbacks that exceed the security parameter K from
	// the persistent chain's highest durable point. Ephemeral
	// (fork-tracking) chains are not subject to this limit. When
	// the chain has never reached K blocks (initial sync), the
	// entire chain can be safely replaced during sync. An
	// unbounded rollback skips this bound too -- see
	// RollbackUnbounded.
	securityParam := c.manager.securityParam
	if !unbounded && c.rollbackExceedsSecurityParam(rollbackBlockIndex) {
		slog.Default().Warn(
			"rejecting rollback that exceeds "+
				"security parameter K",
			"fork_depth", forkDepth,
			"rollback_depth",
			c.rollbackAnchorBlockIndex-rollbackBlockIndex,
			"security_param", securityParam,
			"rollback_slot", point.Slot,
		)
		return nil, c.exceedsSecurityParamError(rollbackBlockIndex)
	}
	if err := c.checkImmutableFloor(rollbackBlockIndex); err != nil {
		return nil, err
	}
	// Validate the in-memory buffer before deleting anything, so a
	// corrupt span fails the rollback whole rather than part-way through.
	if err := c.checkEphemeralBufferSpan(); err != nil {
		return nil, err
	}
	// Record the high-water mark before any block is removed. An unbounded
	// rollback records the lowered anchor it is about to adopt instead.
	if c.persistent && rollbackBlockIndex < c.tipBlockIndex {
		anchor := c.rollbackAnchorBlockIndex
		if unbounded {
			anchor = rollbackBlockIndex
		}
		if err := c.persistRollbackAnchorLocked(anchor); err != nil {
			return nil, err
		}
	}
	// Capture old tip for fork event before we modify it
	oldTip := c.currentTip
	var rolledBackBlocks []models.Block
	// An ephemeral rollback mutates an in-memory slice one block at a time.
	// Resolve the complete undo payload first so a corrupt lookup cannot leave
	// the chain shortened with an incomplete rollback event.
	if !c.persistent {
		for i := c.tipBlockIndex; i > rollbackBlockIndex; i-- {
			block, err := c.blockByIndexLocked(ctx, i)
			if err != nil {
				return nil, fmt.Errorf(
					"preflight rollback block at index %d: %w",
					i,
					err,
				)
			}
			rolledBackBlocks = append(rolledBackBlocks, block)
		}
	}
	// Delete only after every fallible ephemeral lookup has succeeded.
	finishWithdrawal := c.beginBlockWithdrawalLocked()
	defer finishWithdrawal()
	for i := c.tipBlockIndex; i > rollbackBlockIndex; i-- {
		if c.persistent {
			// Remove block from persistent store, returns the removed block
			block, err := c.manager.removeBlockByIndex(i)
			if err != nil {
				return nil, fmt.Errorf(
					"remove block at index %d: %w", i, err,
				)
			}
			rolledBackBlocks = append(rolledBackBlocks, block)
		} else {
			// Blocks at or below the fork point belong to the
			// common prefix held by the primary chain, not to this
			// fork's in-memory buffer, so there is nothing to delete
			// here. blockByIndexLocked draws the same boundary with
			// <=; using < placed the fork point itself on the buffer
			// side, where its index computes to -1.
			if i <= c.lastCommonBlockIndex {
				continue
			}
			// Remove from memory buffer
			memBlockIndex := int(i - c.lastCommonBlockIndex - initialBlockIndex) //nolint:gosec
			c.blocks = slices.Delete(
				c.blocks,
				memBlockIndex,
				memBlockIndex+1,
			)
		}
	}
	// A rollback past the fork point shortens the prefix this chain
	// shares with the primary: every block it still holds is now common.
	// Re-anchor here, after the loop has finished reading the old value
	// for buffer offsets, so lastCommonBlockIndex never exceeds the tip.
	if !c.persistent && rollbackBlockIndex < c.lastCommonBlockIndex {
		c.lastCommonBlockIndex = rollbackBlockIndex
	}
	// Clear out any headers
	discardedHeaders := c.queuedHeaderHashes()
	c.setHeadersLocked(slices.Delete(c.headers, 0, len(c.headers)))
	// Update tip
	c.currentTip = ochainsync.Tip{
		Point:       point,
		BlockNumber: tmpBlock.Number,
	}
	c.tipBlockIndex = rollbackBlockIndex
	if c.persistent && unbounded {
		c.rollbackAnchorBlockIndex = rollbackBlockIndex
	}
	c.mutationGeneration++
	c.headerMutationGeneration++
	// Update iterators for rollback
	for _, iter := range c.iterators {
		// Reverse iterators never deliver rollback markers, but if a
		// rollback shortened the chain past nextBlockIndex the
		// iterator must be clamped to the new tip so subsequent Next
		// calls return the still-present predecessor blocks instead
		// of mistaking missing blocks for origin. Clamping also
		// applies to rollback-to-origin (rollbackBlockIndex == 0,
		// the pre-genesis index — initialBlockIndex is 1): without
		// it, a regrown chain reaching the iterator's stale index
		// would silently hand out unrelated blocks.
		if iter.reverse {
			if iter.nextBlockIndex > rollbackBlockIndex {
				iter.nextBlockIndex = rollbackBlockIndex
			}
			continue
		}
		// Use startPoint for iterators that haven't delivered any blocks
		// yet (lastPoint is zero-value). Without this, newly created
		// iterators miss rollback signals entirely.
		refSlot := iter.lastPoint.Slot
		if refSlot == 0 && len(iter.lastPoint.Hash) == 0 {
			refSlot = iter.startPoint.Slot
		}
		if refSlot > point.Slot {
			// Don't update rollback point if the iterator already has an older one pending
			if iter.needsRollback && point.Slot > iter.rollbackPoint.Slot {
				continue
			}
			// The iterator cannot deliver blocks while a rollback marker is
			// pending. A later rollback may remove regrown blocks above the
			// first marker that were never delivered, but it can also remove
			// blocks below that marker that were delivered before it. Retain
			// the former payload and append only the latter.
			if !iter.needsRollback {
				iter.rollbackBlocks = slices.Clone(rolledBackBlocks)
			} else if point.Slot < iter.rollbackPoint.Slot {
				for _, block := range rolledBackBlocks {
					if block.Slot <= iter.rollbackPoint.Slot {
						iter.rollbackBlocks = append(iter.rollbackBlocks, block)
					}
				}
			}
			iter.rollbackPoint = point
			iter.needsRollback = true
		}
	}
	// Wake any iterators that are blocked waiting for new blocks so
	// they can process the rollback signal promptly.
	c.notifyWaitingIterators()
	// Build events for caller to publish after locks are released
	var pendingEvents []event.Event
	// The header invalidation always goes on the chain-level sequencer,
	// deferred or not, and is never handed back to the caller. Its only
	// ordering requirement is against the announcements queued by
	// addBlockHeader, which are on that same sequencer; publishing it
	// inline from Rollback would bypass the sequencer and could place it
	// ahead of an announcement that was queued before it. Non-deferred
	// Rollback drains the sequencer itself once the lock is released.
	//
	// It is emitted even when only queued headers were dropped: a header
	// that never became a block still published an announcement, and the
	// ChainRollbackEvent below is deliberately block-only.
	rollbackSeq := c.nextHeaderSeqLocked()
	c.queueDeferredEventLocked(headerInvalidationEvent(
		point,
		HeaderInvalidationRollback,
		rollbackSeq,
		discardedHeaders,
	))
	if len(rolledBackBlocks) > 0 {
		// Rollback event - only emit when blocks were actually removed
		pendingEvents = append(
			pendingEvents,
			event.NewEvent(
				ChainUpdateEventType,
				ChainRollbackEvent{
					Point:            point,
					RolledBackBlocks: rolledBackBlocks,
					Seq:              rollbackSeq,
				},
			),
		)
		// Fork event - only emit if we actually rolled back blocks
		if forkDepth > 0 {
			pendingEvents = append(
				pendingEvents,
				event.NewEvent(
					ChainForkEventType,
					ChainForkEvent{
						ForkPoint:     point,
						ForkDepth:     forkDepth,
						AlternateHead: oldTip.Point,
						CanonicalHead: point,
					},
				),
			)
		}
	}
	// Both modes publish through the chain-level sequencer. Enqueue while
	// c.mutex is still held so this rollback is sequenced against concurrent
	// blockfetch adds in true mutation order -- the rollback's chain.update
	// then cannot be published ahead of an add that mutated the chain before
	// it, or behind one that mutated after.
	//
	// The non-deferred entry point used to publish these inline after
	// draining, which reintroduced exactly that inversion: a deferred add
	// that mutated the chain *after* this rollback is already on the
	// sequencer, so the drain published it first and the rollback followed,
	// inverting mutation order for the chain.update subscriber. Deferred
	// callers drain after releasing their outer ledger mutex; Rollback drains
	// itself. The slice is still returned for callers and tests that inspect
	// it. See the pendingUpdates field and PublishPendingChainUpdates.
	for _, evt := range pendingEvents {
		c.queueDeferredEventLocked(evt)
	}
	return pendingEvents, nil
}

// ClearHeaders removes all queued block headers. This is used when
// the active peer changes and stale headers from the previous peer's
// chainsync session no longer fit the current chain tip.
func (c *Chain) ClearHeaders() {
	if c == nil {
		return
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	discarded := c.queuedHeaderHashes()
	hadHeaders := len(discarded) > 0
	if hadHeaders {
		finishWithdrawal := c.beginWithdrawalLocked()
		defer finishWithdrawal()
	}
	c.setHeadersLocked(c.headers[:0])
	// Discarded headers never become blocks, so any announcement they
	// carried is void, and no rollback is published for them because no
	// block was ever added. Everything at or below the block tip survives;
	// the queue held only what was above it.
	if hadHeaders {
		c.headerMutationGeneration++
		c.queueDeferredEventLocked(headerInvalidationEvent(
			c.currentTip.Point,
			HeaderInvalidationQueueCleared,
			c.nextHeaderSeqLocked(),
			discarded,
		))
	}
}

// RecentPoints returns up to count recent chain points in descending
// order (most recent first) using the in-memory chain state. This
// includes the current tip and, for non-persistent chains, any blocks
// stored in the in-memory buffer. For persistent chains, it walks
// backwards through the database using block indices.
//
// This method is useful for building intersection point lists that
// remain accurate even when the blob store has not yet been fully
// flushed, since the chain's in-memory tip is always up-to-date.
func (c *Chain) RecentPoints(ctx context.Context, count int) []ocommon.Point {
	if c == nil || count <= 0 {
		return nil
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	// If the chain has no blocks yet, return nothing
	if c.tipBlockIndex < initialBlockIndex {
		return nil
	}
	var points []ocommon.Point
	// Always include the current tip
	tip := c.currentTip.Point
	if tip.Slot > 0 || len(tip.Hash) > 0 {
		points = append(points, tip)
	}
	if len(points) >= count {
		return points[:count]
	}
	// Walk backwards through block indices to gather more points
	for idx := c.tipBlockIndex - 1; idx >= initialBlockIndex && len(points) < count; idx-- {
		blk, err := c.blockByIndexLocked(ctx, idx)
		if err != nil {
			break
		}
		points = append(
			points,
			ocommon.NewPoint(blk.Slot, blk.Hash),
		)
	}
	return points
}

// PointAtDepth returns the point depth blocks behind the current tip. A depth
// of zero returns the tip. When depth reaches beyond the retained chain, the
// immutable point is origin and found is false.
//
// Unlike RecentPoints, this performs one indexed lookup regardless of depth,
// which is important for consensus reads at the security-parameter boundary.
func (c *Chain) PointAtDepth(
	ctx context.Context,
	depth uint64,
) (point ocommon.Point, found bool, err error) {
	if c == nil {
		return ocommon.Point{}, false, errors.New("chain is nil")
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if c.tipBlockIndex < initialBlockIndex || depth >= c.tipBlockIndex {
		return ocommon.Point{}, false, nil
	}
	if depth == 0 {
		return ocommon.NewPoint(
			c.currentTip.Point.Slot,
			c.currentTip.Point.Hash,
		), true, nil
	}
	unlocks := c.lockBlockIndexReadLocks()
	defer unlocks()
	return c.pointByIndexLocked(ctx, c.tipBlockIndex-depth)
}

// pointByIndexLocked resolves the point at a block index. A persistent chain
// answers from the block index alone, so a promoted block's body is never read
// from the chunk files just to learn its slot and hash.
func (c *Chain) pointByIndexLocked(
	ctx context.Context,
	index uint64,
) (ocommon.Point, bool, error) {
	if c.persistent && c.manager.db != nil {
		point, err := c.manager.db.BlockPointByIndex(index, nil)
		if err != nil {
			return ocommon.Point{}, false, err
		}
		return point, true, nil
	}
	block, err := c.blockByIndexLocked(ctx, index)
	if err != nil {
		return ocommon.Point{}, false, err
	}
	return ocommon.NewPoint(block.Slot, block.Hash), true, nil
}

// PointAtDepthFrom returns the point depth blocks behind from when from is on
// this chain. The relation and result are resolved under one chain lock, so a
// concurrent tip change cannot move the anchor.
func (c *Chain) PointAtDepthFrom(
	ctx context.Context,
	from ocommon.Point,
	depth uint64,
) (point ocommon.Point, found bool, err error) {
	if c == nil {
		return ocommon.Point{}, false, errors.New("chain is nil")
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	unlocks := c.lockBlockIndexReadLocks()
	defer unlocks()
	block, err := c.manager.blockByPoint(ctx, from, nil)
	if err != nil {
		return ocommon.Point{}, false, err
	}
	if block.ID < initialBlockIndex || block.ID > c.tipBlockIndex {
		return ocommon.Point{}, false, nil
	}
	active, err := c.blockByIndexLocked(ctx, block.ID)
	if err != nil {
		return ocommon.Point{}, false, err
	}
	if active.Slot != from.Slot || !bytes.Equal(active.Hash, from.Hash) {
		return ocommon.Point{}, false, nil
	}
	if depth >= block.ID {
		return ocommon.Point{}, false, nil
	}
	if depth == 0 {
		return ocommon.NewPoint(active.Slot, active.Hash), true, nil
	}
	return c.pointByIndexLocked(ctx, block.ID-depth)
}

// IntersectPoints returns up to count points in descending order for
// chainsync FindIntersect. It keeps a dense window near the tip and
// then samples exponentially older blocks so lagging peers can still
// find a recent common point without falling all the way back to origin.
func (c *Chain) IntersectPoints(
	ctx context.Context,
	count int,
) []ocommon.Point {
	if c == nil || count <= 0 {
		return nil
	}
	// Read K before taking any chain lock: SetLedger can run while the node
	// is serving chainsync, and the accessor takes the manager lock, which
	// must not be acquired underneath the block-index read locks below.
	securityRung := uint64(0)
	if k := c.manager.SecurityParam(); k > 0 {
		securityRung = uint64(k) //nolint:gosec // guarded positive
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	if c.tipBlockIndex < initialBlockIndex {
		return nil
	}
	points := make([]ocommon.Point, 0, count)
	seen := make(map[string]struct{}, count)
	appendPoint := func(point ocommon.Point) {
		if len(points) >= count {
			return
		}
		key := fmt.Sprintf("%d:%x", point.Slot, point.Hash)
		if _, ok := seen[key]; ok {
			return
		}
		points = append(points, point)
		seen[key] = struct{}{}
	}
	appendBlockPoint := func(blockIndex uint64) {
		if len(points) >= count {
			return
		}
		blk, err := c.blockByIndexLocked(ctx, blockIndex)
		if err != nil {
			return
		}
		appendPoint(ocommon.NewPoint(blk.Slot, blk.Hash))
	}
	denseStartIndex := c.tipBlockIndex
	tip := c.currentTip.Point
	if tip.Slot > 0 || len(tip.Hash) > 0 {
		appendPoint(tip)
		if denseStartIndex > initialBlockIndex {
			denseStartIndex--
		} else {
			denseStartIndex = 0
		}
	}
	denseCount := min(count, intersectDensePointCount)
	for idx := denseStartIndex; idx >= initialBlockIndex && len(points) < denseCount; idx-- {
		appendBlockPoint(idx)
		if idx == initialBlockIndex {
			break
		}
	}
	if len(points) >= count {
		return points
	}
	if c.tipBlockIndex <= initialBlockIndex {
		return points
	}
	// Beyond the dense band the ladder doubles, so a peer L blocks behind
	// resolves its FindIntersect to the next rung at or past L. Once that
	// rung passes the security parameter K, the rollback the peer asks for
	// is refused as an over-K fork even though the peer's chain is a strict
	// prefix of ours: at K=108 the first rung past K is 128, so a peer only
	// 65 blocks behind is already refused. Offering the rung at exactly K
	// closes that band — with a point at offset K, every peer within K of
	// our tip holds it, so the shallowest rung it can match is at most K
	// deep and stays crossable. It costs exactly one extra point, so the
	// FindIntersect message stays the same size in practice (the list is
	// capped by count).
	//
	for offset := uint64(denseCount); len(points) < count; offset *= 2 { //nolint:gosec // denseCount is bounded to non-negative values
		if offset == 0 || offset >= c.tipBlockIndex {
			break
		}
		// Keep the list descending: emit the K rung before the first
		// doubling rung that would overshoot it.
		if securityRung > 0 && securityRung < offset {
			if securityRung < c.tipBlockIndex {
				appendBlockPoint(c.tipBlockIndex - securityRung)
			}
			securityRung = 0
			if len(points) >= count {
				break
			}
		}
		appendBlockPoint(c.tipBlockIndex - offset)
	}
	// The doubling loop can stop before reaching the K rung when the chain
	// is shorter than the next rung. Every offset it emitted is then at or
	// below K (a smaller K would have been emitted inside the loop), so
	// appending it here keeps the list descending.
	if securityRung > 0 && securityRung < c.tipBlockIndex &&
		len(points) < count {
		appendBlockPoint(c.tipBlockIndex - securityRung)
	}
	if len(points) < count {
		appendBlockPoint(initialBlockIndex)
	}
	return points
}

func (c *Chain) HeaderCount() int {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return len(c.headers)
}

func (c *Chain) FirstHeaderMatchesPoint(point ocommon.Point) bool {
	return c.firstHeaderMatchesPoint(point, false)
}

func (c *Chain) FirstVerifiedHeaderMatchesPoint(point ocommon.Point) bool {
	return c.firstHeaderMatchesPoint(point, true)
}

// QueuedVerifiedHeaderMatchesPoint reports whether any queued header matches
// point by slot and hash and had its stateless crypto verified before
// queueing. Blockfetch buffers fetched blocks before adding them to the
// chain, so a fetched block's own header is usually queued behind the head.
func (c *Chain) QueuedVerifiedHeaderMatchesPoint(point ocommon.Point) bool {
	if c == nil {
		return false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for i := range c.headers {
		header := &c.headers[i]
		if header.point.Slot == point.Slot &&
			bytes.Equal(header.point.Hash, point.Hash) {
			return header.cryptoVerified
		}
	}
	return false
}

func (c *Chain) QueuedHeaderCryptoVerificationGeneration(
	point ocommon.Point,
) uint64 {
	if c == nil {
		return 0
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	for i := range c.headers {
		header := &c.headers[i]
		if header.point.Slot == point.Slot &&
			bytes.Equal(header.point.Hash, point.Hash) {
			return header.cryptoVerificationGeneration
		}
	}
	return 0
}

func (c *Chain) firstHeaderMatchesPoint(
	point ocommon.Point,
	requireCryptoVerified bool,
) bool {
	if c == nil {
		return false
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if len(c.headers) == 0 {
		return false
	}
	header := c.headers[0]
	if header.point.Slot != point.Slot {
		return false
	}
	if !bytes.Equal(header.point.Hash, point.Hash) {
		return false
	}
	return !requireCryptoVerified || header.cryptoVerified
}

func (c *Chain) HeaderRange(count int) (ocommon.Point, ocommon.Point) {
	if c == nil || count <= 0 {
		return ocommon.Point{}, ocommon.Point{}
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	var startPoint, endPoint ocommon.Point
	if len(c.headers) > 0 {
		firstHeader := c.headers[0]
		startPoint = firstHeader.point
		lastHeaderIdx := min(count, len(c.headers)) - 1
		lastHeader := c.headers[lastHeaderIdx]
		endPoint = lastHeader.point
	}
	return startPoint, endPoint
}

// HeaderRangeAfter returns the range of up to count queued headers starting
// skip entries after the head of the queue, and how many headers actually lie
// in that window.
//
// HeaderRange always starts at c.headers[0], because headers only pop once
// their block is applied -- not when a batch is dispatched for them -- so
// calling it again before an in-flight batch's blocks are applied returns the
// identical range. A caller that wants to describe a second, not-yet-fetched
// batch beyond one already claimed (skip is the header count that batch
// already covers) needs a windowed read instead.
//
// available is 0 when skip is at or past the end of the queue and less than
// count when the queue is shorter than skip+count; callers must check it
// rather than treating a zero-value start/end pair as a valid single-header
// range, since skip==0, count==0 is also a legitimate call shape.
func (c *Chain) HeaderRangeAfter(
	skip, count int,
) (start, end ocommon.Point, available int) {
	if c == nil || count <= 0 || skip < 0 {
		return ocommon.Point{}, ocommon.Point{}, 0
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if skip >= len(c.headers) {
		return ocommon.Point{}, ocommon.Point{}, 0
	}
	available = min(count, len(c.headers)-skip)
	start = c.headers[skip].point
	end = c.headers[skip+available-1].point
	return start, end, available
}

// FromPoint returns a ChainIterator starting at the specified point. If inclusive is true, the iterator
// will start at the specified point. Otherwise it will start at the point following the specified point
func (c *Chain) FromPoint(
	point ocommon.Point,
	inclusive bool,
) (*ChainIterator, error) {
	return c.FromPointContext(context.Background(), point, inclusive)
}

// FromPointContext returns a ChainIterator that inherits cancellation from ctx.
func (c *Chain) FromPointContext(
	ctx context.Context,
	point ocommon.Point,
	inclusive bool,
) (*ChainIterator, error) {
	if c == nil {
		return nil, errors.New("chain is nil")
	}
	if ctx == nil {
		return nil, errors.New("chain iterator context is nil")
	}
	if c.persistent && (point.Slot > 0 || len(point.Hash) > 0) {
		return c.fromPersistentPointContext(ctx, point, inclusive)
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	iter, err := newChainIteratorWithContext(
		ctx,
		ctx,
		c,
		point,
		inclusive,
		false,
	)
	if err != nil {
		return nil, err
	}
	c.iterators = append(c.iterators, iter)
	iter.startCancelWatcher()
	return iter, nil
}

// fromPersistentPointContext resolves the point before taking the chain lock.
// Cloud-backed blob stores may perform network reads while resolving an index;
// keeping those reads outside the lock prevents one peer request from stopping
// chain progress. The local metadata probe rejects absent points without
// falling through to an archive.
func (c *Chain) fromPersistentPointContext(
	ctx context.Context,
	point ocommon.Point,
	inclusive bool,
) (*ChainIterator, error) {
	// A malformed point is a caller error, not an absent block.
	if _, err := database.BlockBlobKeyToPoint(
		types.BlockBlobKey(point.Slot, point.Hash),
	); err != nil {
		return nil, fmt.Errorf("parsing block key: %w", err)
	}
	for {
		c.mutex.RLock()
		generation := c.mutationGeneration
		manager := c.manager
		c.mutex.RUnlock()
		if manager == nil {
			return nil, errors.New("chain manager is nil")
		}
		manager.mutex.RLock()
		db := manager.db
		manager.mutex.RUnlock()
		if db == nil {
			return nil, models.ErrBlockNotFound
		}
		blockIndex, err := database.BlockIDByPointLocal(db, point)
		if err != nil {
			return nil, err
		}
		indexedPoint, err := db.BlockPointByIndex(blockIndex, nil)
		if err != nil {
			return nil, err
		}
		if indexedPoint.Slot != point.Slot ||
			!bytes.Equal(indexedPoint.Hash, point.Hash) {
			return nil, models.ErrBlockNotFound
		}

		c.mutex.Lock()
		if generation != c.mutationGeneration {
			c.mutex.Unlock()
			continue
		}
		if blockIndex < initialBlockIndex || blockIndex > c.tipBlockIndex {
			c.mutex.Unlock()
			return nil, models.ErrBlockNotFound
		}
		iter := newChainIteratorAtIndex(
			ctx,
			c,
			point,
			blockIndex,
			inclusive,
			false,
		)
		c.iterators = append(c.iterators, iter)
		c.mutex.Unlock()
		iter.startCancelWatcher()
		return iter, nil
	}
}

// FromPointReverse returns a ChainIterator that walks backward from the
// specified point toward chain origin. If inclusive is true the iterator
// yields the start point first; otherwise it yields the block preceding it.
// Blocking Next calls on a reverse iterator do not wait for new blocks; once
// origin is reached, Next returns ErrIteratorChainOrigin.
func (c *Chain) FromPointReverse(
	point ocommon.Point,
	inclusive bool,
) (*ChainIterator, error) {
	return c.FromPointReverseContext(context.Background(), point, inclusive)
}

// FromPointReverseContext returns a reverse ChainIterator that inherits cancellation from ctx.
func (c *Chain) FromPointReverseContext(
	ctx context.Context,
	point ocommon.Point,
	inclusive bool,
) (*ChainIterator, error) {
	if c == nil {
		return nil, errors.New("chain is nil")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	iter, err := newChainIteratorWithContext(
		ctx,
		ctx,
		c,
		point,
		inclusive,
		true,
	)
	if err != nil {
		return nil, err
	}
	c.iterators = append(c.iterators, iter)
	iter.startCancelWatcher()
	return iter, nil
}

// removeIterator removes an iterator from the chain's iterator list.
// This is called when an iterator is cancelled to prevent memory leaks.
func (c *Chain) removeIterator(iter *ChainIterator) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	for i, it := range c.iterators {
		if it == iter {
			c.iterators = slices.Delete(c.iterators, i, i+1)
			return
		}
	}
}

// BlockByHash returns the block with the given hash. Unlike a database lookup
// it also finds a block that a primary-chain rollback just removed: the
// manager keeps such blocks in its block cache after deleting them from the
// database. A block that is in neither is reported as ErrBlockNotFound.
func (c *Chain) BlockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	return c.manager.blockByHash(ctx, hash)
}

func (c *Chain) BlockByPoint(
	ctx context.Context,
	point ocommon.Point,
	txn *database.Txn,
) (models.Block, error) {
	return c.manager.BlockByPoint(ctx, point, txn)
}

// BlockBeforeSlot returns the highest-slot block before slotNumber on this
// chain. It walks the chain index instead of scanning blob keys so retained
// fork or synthetic blobs cannot be returned as canonical blocks. It returns
// ErrNoBlockBeforeSlot when the chain holds no block before slotNumber, and
// the lookup's own error when a block on the search path cannot be read.
func (c *Chain) BlockBeforeSlot(
	ctx context.Context,
	slotNumber uint64,
) (models.Block, error) {
	return c.blockBeforeSlot(ctx, slotNumber, false)
}

// RetainedBlockBeforeSlot is BlockBeforeSlot for callers that read only the
// slot, hash, number, type, and previous hash. A block whose body history
// expiry has removed is returned from its retained metadata with an empty Cbor
// instead of failing with the expiry error. Callers that read the body must use
// BlockBeforeSlot.
func (c *Chain) RetainedBlockBeforeSlot(
	ctx context.Context,
	slotNumber uint64,
) (models.Block, error) {
	return c.blockBeforeSlot(ctx, slotNumber, true)
}

func (c *Chain) blockBeforeSlot(
	ctx context.Context,
	slotNumber uint64,
	retained bool,
) (models.Block, error) {
	if c == nil {
		return models.Block{}, errors.New("chain is nil")
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	if err := c.reconcile(ctx); err != nil {
		return models.Block{}, err
	}
	if c.tipBlockIndex < initialBlockIndex {
		return models.Block{}, ErrNoBlockBeforeSlot
	}
	// Block slots are strictly increasing with block index on the canonical
	// chain, so binary-search for the highest index whose slot is below
	// slotNumber rather than walking backward from the tip. The old linear walk
	// cost O(tip - boundary) block reads; during catch-up the header chain runs
	// far ahead of the ledger tip, so a boundary near the ledger tip made every
	// lookup scan the entire header-ahead gap (the epoch-lab-nonce heal ran this
	// per recent epoch, wedging large-DB startup for minutes). The
	// search still resolves each candidate via blockByIndex (the active chain),
	// so retained fork or synthetic blobs are never returned.
	lo, hi := initialBlockIndex, c.tipBlockIndex
	var (
		result models.Block
		found  bool
	)
	for lo <= hi {
		mid := lo + (hi-lo)/2
		var (
			block models.Block
			err   error
		)
		if retained {
			block, err = c.retainedBlockByIndexLocked(ctx, mid)
		} else {
			block, err = c.blockByIndexLocked(ctx, mid)
		}
		if err != nil {
			return models.Block{}, err
		}
		if block.Slot < slotNumber {
			result = block
			found = true
			lo = mid + 1
		} else {
			if mid == initialBlockIndex {
				break
			}
			hi = mid - 1
		}
	}
	if !found {
		return models.Block{}, ErrNoBlockBeforeSlot
	}
	return result, nil
}

// HoldsPoint reports whether point is currently part of this chain. A block
// that remains resolvable only through the manager's retained-block cache
// after a rollback, or that lives on a fork, is not held. Pruning block content
// does not retract persistent membership while its metadata and active index
// still identify the exact point.
func (c *Chain) HoldsPoint(ctx context.Context, point ocommon.Point) bool {
	held, _ := c.HoldsPointSettled(ctx, point)
	return held
}

// HoldsPointSettled is HoldsPoint that also reports whether the answer is
// settled. A block removal that overlaps the unlocked read of a persistent
// chain leaves the membership unknown, as does a cancelled context: held is
// then false and settled is false, and the caller must not treat the point as
// absent. An append that overlaps the read of a point already held leaves the
// answer settled; an append that overlaps a read that found nothing does not,
// since the append may have added the point. Every other false answer is
// settled.
//
//nolint:contextcheck // A nil caller has no context to inherit.
func (c *Chain) HoldsPointSettled(
	ctx context.Context,
	point ocommon.Point,
) (held bool, settled bool) {
	if c == nil || c.manager == nil {
		return false, true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		// A cancelled read learned nothing about the point.
		return false, false
	}
	if c.persistent {
		return c.holdsPersistentPoint(ctx, point)
	}
	blk, err := c.BlockByPoint(ctx, point, nil)
	if err != nil {
		return false, ctx.Err() == nil
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	held = c.holdsBlockAtIndex(ctx, blk.ID, point.Hash)
	if ctx.Err() != nil {
		// A membership read that overlapped cancellation proves nothing.
		return false, false
	}
	return held, true
}

// holdsPersistentPoint needs only the retained metadata and active index.
// Read both from one blob snapshot without fetching CBOR or opening SQL. A
// point found at its index stays held unless a withdrawal (rollback or the
// restore of a failed add) raced these unlocked reads, so an append during the
// read, which is routine while syncing, leaves the answer settled. A point not
// found could have been appended since, so any block mutation unsettles that
// answer. No membership verdict survives a raced read, and settled is false
// for it.
func (c *Chain) holdsPersistentPoint(
	ctx context.Context,
	point ocommon.Point,
) (held bool, settled bool) {
	if len(point.Hash) != lcommon.Blake2b256Size {
		return false, true
	}
	c.mutex.RLock()
	generation := c.mutationGeneration
	withdrawals := c.blockWithdrawalGeneration.Load()
	c.mutex.RUnlock()
	c.manager.mutex.RLock()
	db := c.manager.db
	c.manager.mutex.RUnlock()
	if db == nil {
		return false, true
	}
	txn := db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	index, err := database.BlockIDByPointMetadataTxn(txn, point)
	if ctx.Err() != nil {
		return false, false
	}
	if err != nil {
		return false, !c.blockMutatedSince(generation, withdrawals)
	}
	indexed, err := db.BlockPointByIndex(index, txn)
	if ctx.Err() != nil {
		return false, false
	}
	if err != nil || indexed.Slot != point.Slot ||
		!bytes.Equal(indexed.Hash, point.Hash) {
		// A rollback that replaces the entry mid-read looks the same as a
		// point that was never here.
		return false, !c.blockMutatedSince(generation, withdrawals)
	}
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if withdrawals != c.blockWithdrawalGeneration.Load() {
		return false, false
	}
	return index >= initialBlockIndex && index <= c.tipBlockIndex, true
}

// blockMutatedSince reports whether the in-memory block state mutated after
// generation was read, or a block was withdrawn after withdrawals was read. A
// failed add restores mutationGeneration to its earlier value, so the
// withdrawal count is what shows that an append came and went.
func (c *Chain) blockMutatedSince(generation, withdrawals uint64) bool {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	return generation != c.mutationGeneration ||
		withdrawals != c.blockWithdrawalGeneration.Load()
}

// holdsBlockAtIndex reports whether this chain currently has the block with
// the given hash at the given index. It distinguishes a point that is still
// part of the chain from one that merely remains resolvable through the
// manager's retained-block cache after a rollback, since blockByPoint answers
// from that cache. Callers must hold c.mutex.
func (c *Chain) holdsBlockAtIndex(
	ctx context.Context,
	blockIndex uint64,
	blockHash []byte,
) bool {
	if blockIndex < initialBlockIndex || blockIndex > c.tipBlockIndex {
		return false
	}
	if c.manager == nil {
		return false
	}
	unlockBlockIndexReadLocks := c.lockBlockIndexReadLocks()
	defer unlockBlockIndexReadLocks()
	return c.holdsBlockAtIndexLocked(ctx, blockIndex, blockHash)
}

// holdsBlockAtIndexLocked is the lock-preserving form used by rollback paths
// that already hold c.mutex and c.manager.mutex.
func (c *Chain) holdsBlockAtIndexLocked(
	ctx context.Context,
	blockIndex uint64,
	blockHash []byte,
) bool {
	if blockIndex < initialBlockIndex || blockIndex > c.tipBlockIndex {
		return false
	}
	lookupChain := c
	if !c.persistent && blockIndex <= c.lastCommonBlockIndex {
		// Ephemeral chains keep their common prefix on the primary chain.
		// In-memory managers do not have an index-backed manager lookup, but
		// the primary chain can resolve that prefix through its own in-memory
		// points and the manager's block cache. Use the primary chain here so
		// a valid common point is not mistaken for a rolled-back point.
		// The primary pointer is immutable after manager initialization and is
		// the chain whose active index owns the common prefix.
		lookupChain = c.manager.primary
		if lookupChain == nil {
			return false
		}
	}
	tmpBlock, err := lookupChain.blockByIndexLocked(ctx, blockIndex)
	if err != nil {
		return false
	}
	return bytes.Equal(tmpBlock.Hash, blockHash)
}

// lockBlockIndexReadLocks acquires the locks required by a chain-index read.
// The caller must already hold c.mutex and must not hold manager.mutex. The
// primary pointer is immutable after manager initialization, so it can be
// read before taking the primary lock. This establishes the chain -> primary
// -> manager order used by chain creation and avoids a lock cycle with a
// creator that already holds the primary-chain write lock.
func (c *Chain) lockBlockIndexReadLocks() func() {
	primaryChain := c.manager.primary
	primaryLocked := primaryChain != nil &&
		primaryChain != c &&
		!primaryChain.persistent
	if primaryLocked {
		primaryChain.mutex.RLock()
	}
	c.manager.mutex.RLock()
	return func() {
		c.manager.mutex.RUnlock()
		if primaryLocked {
			primaryChain.mutex.RUnlock()
		}
	}
}

// blockByIndexLocked resolves a block from this chain's active index. The
// caller must hold c.mutex and c.manager.mutex; in-memory common-prefix reads
// additionally hold the primary-chain read lock when c is a fork.
func (c *Chain) blockByIndexLocked(
	ctx context.Context,
	blockIndex uint64,
) (models.Block, error) {
	if c.persistent || blockIndex <= c.lastCommonBlockIndex {
		// Query via manager for common blocks
		tmpBlock, err := c.manager.blockByIndexLocked(ctx, blockIndex, nil)
		if err != nil {
			return models.Block{}, err
		}
		return tmpBlock, nil
	}
	// Get from memory buffer
	//nolint:gosec
	memBlockIndex := int(
		blockIndex - c.lastCommonBlockIndex - initialBlockIndex,
	)
	if memBlockIndex < 0 || len(c.blocks) < memBlockIndex+1 {
		return models.Block{}, models.ErrBlockNotFound
	}
	memBlockPoint := c.blocks[memBlockIndex]
	tmpBlock, err := c.manager.blockByPoint(ctx, memBlockPoint, nil)
	if err != nil {
		return models.Block{}, err
	}
	return tmpBlock, nil
}

// retainedBlockByIndexLocked is blockByIndexLocked tolerating a block whose
// body history expiry has removed. Blocks the database holds, every block of a
// persistent chain and a fork's shared prefix, are read from their retained
// metadata; a fork's buffered blocks read as blockByIndexLocked does.
func (c *Chain) retainedBlockByIndexLocked(
	ctx context.Context,
	blockIndex uint64,
) (models.Block, error) {
	if (c.persistent || blockIndex <= c.lastCommonBlockIndex) &&
		c.manager.db != nil {
		return c.manager.db.RetainedBlockByIndex(blockIndex, nil)
	}
	return c.blockByIndexLocked(ctx, blockIndex)
}

func chainIteratorPreviousPoint(iter *ChainIterator) ocommon.Point {
	if iter.lastPoint.Slot > 0 || len(iter.lastPoint.Hash) > 0 {
		return iter.lastPoint
	}
	return iter.startPoint
}

func blockFollowsPoint(block models.Block, point ocommon.Point) bool {
	if point.Slot == 0 && len(point.Hash) == 0 {
		return len(block.PrevHash) == 0
	}
	return bytes.Equal(block.PrevHash, point.Hash)
}

func (c *Chain) nextPersistentBlockAfterSparseIndex(
	ctx context.Context,
	iter *ChainIterator,
) (models.Block, bool, error) {
	if !c.persistent || iter.reverse ||
		iter.nextBlockIndex > c.tipBlockIndex {
		return models.Block{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return models.Block{}, false, err
	}
	previousPoint := chainIteratorPreviousPoint(iter)
	block, err := c.manager.blockAtOrAfterIndex(
		iter.nextBlockIndex+1,
		nil,
	)
	if errors.Is(err, models.ErrBlockNotFound) {
		return models.Block{}, false, fmt.Errorf(
			"persistent chain tip index %d is ahead of missing iterator index %d, but no later indexed block was found",
			c.tipBlockIndex,
			iter.nextBlockIndex,
		)
	}
	if err != nil {
		return models.Block{}, false, err
	}
	if blockFollowsPoint(block, previousPoint) {
		return block, true, nil
	}
	return models.Block{}, false, fmt.Errorf(
		"persistent chain index gap after index %d: block %d/%s at index %d has prev hash %s, expected %s",
		iter.nextBlockIndex,
		block.Slot,
		hex.EncodeToString(block.Hash),
		block.ID,
		hex.EncodeToString(block.PrevHash),
		hex.EncodeToString(previousPoint.Hash),
	)
}

func (c *Chain) iterNext(
	ctx context.Context,
	iter *ChainIterator,
	blocking bool,
) (*ChainIteratorResult, error) {
	for {
		c.mutex.Lock()
		// We get a read lock on the manager for the integrity check and initial block lookup
		c.manager.mutex.RLock()
		// Verify chain integrity
		if err := c.reconcile(ctx); err != nil {
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return nil, err
		}
		// Check for pending rollback (forward iterators only; reverse
		// iterators never have rollbacks queued).
		if iter.needsRollback {
			ret := &ChainIteratorResult{}
			ret.Point = iter.rollbackPoint
			ret.Rollback = true
			ret.RollbackBlocks = iter.rollbackBlocks
			iter.lastPoint = iter.rollbackPoint
			iter.needsRollback = false
			iter.rollbackBlocks = nil
			if iter.rollbackPoint.Slot > 0 ||
				len(iter.rollbackPoint.Hash) > 0 {
				// Lookup block index for rollback point
				tmpBlock, err := c.manager.blockByPoint(
					ctx,
					iter.rollbackPoint,
					nil,
				)
				if err != nil {
					c.mutex.Unlock()
					c.manager.mutex.RUnlock()
					return nil, err
				}
				iter.nextBlockIndex = tmpBlock.ID + 1
			} else {
				// Rolling back to origin: reset to the first
				// block index so the iterator delivers all
				// blocks from genesis.
				iter.nextBlockIndex = initialBlockIndex
			}
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return ret, nil
		}
		// Reverse iterators terminate when they walk past origin.
		// nextBlockIndex == 0 is the sentinel set by newChainIterator
		// for "no more blocks available behind this point".
		if iter.reverse && iter.nextBlockIndex < initialBlockIndex {
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return nil, ErrIteratorChainOrigin
		}
		ret := &ChainIteratorResult{}
		// Lookup next block in metadata DB
		tmpBlock, err := c.blockByIndexLocked(ctx, iter.nextBlockIndex)
		if errors.Is(err, models.ErrBlockNotFound) && !iter.reverse {
			recoveredBlock, recovered, recoverErr := c.nextPersistentBlockAfterSparseIndex(
				ctx,
				iter,
			)
			if recoverErr != nil {
				err = recoverErr
			} else if recovered {
				tmpBlock = recoveredBlock
				iter.nextBlockIndex = tmpBlock.ID
				err = nil
			}
		}
		// Return immedidately if a block is found
		if err == nil {
			ret.Point = ocommon.NewPoint(tmpBlock.Slot, tmpBlock.Hash)
			ret.Block = tmpBlock
			if iter.reverse {
				if iter.nextBlockIndex == initialBlockIndex {
					// Just delivered the genesis block; mark
					// the iterator as past origin so the next
					// call returns ErrIteratorChainOrigin.
					iter.nextBlockIndex = 0
				} else {
					iter.nextBlockIndex--
				}
			} else {
				iter.nextBlockIndex++
			}
			iter.lastPoint = ret.Point
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return ret, nil
		}
		// Return any actual error
		if !errors.Is(err, models.ErrBlockNotFound) {
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return ret, err
		}
		// Reverse iterators never wait — origin does not grow.
		if iter.reverse {
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return nil, ErrIteratorChainOrigin
		}
		// Return immediately if we're not blocking
		if !blocking {
			c.mutex.Unlock()
			c.manager.mutex.RUnlock()
			return nil, ErrIteratorChainTip
		}
		// Register the wait channel before releasing c.mutex. Otherwise
		// a concurrent AddBlock can commit and notify in the gap between
		// the at-tip check above and this iterator joining the waiter set,
		// stranding ChainSync peers until a later chain event.
		c.waitingChanMutex.Lock()
		if c.waitingChan == nil {
			c.waitingChan = make(chan struct{})
		}
		waitChan := c.waitingChan
		c.waitingChanMutex.Unlock()
		c.mutex.Unlock()
		c.manager.mutex.RUnlock()

		select {
		case <-waitChan:
			// Loop again now that we should have new data
			continue
		case <-iter.ctx.Done():
			// Iterator was cancelled
			return nil, iter.ctx.Err()
		}
	}
}

// NotifyIterators wakes all blocked iterators waiting for new blocks.
// Call this after a DB transaction that adds blocks has been committed
// to ensure iterators see the newly visible data.
func (c *Chain) NotifyIterators() {
	c.notifyWaitingIterators()
}

func (c *Chain) reconcile(ctx context.Context) error {
	// We reconcile against the primary/persistent chain, so no need to check if we are that chain
	if c.persistent {
		return nil
	}
	// Check with manager if there have been any primary chain rollback events that would trigger a reconcile
	if !c.manager.chainNeedsReconcile(c.id, c.lastCommonBlockIndex) {
		return nil
	}
	if c.manager.securityParam <= 0 {
		return ErrSecurityParamNotConfigured
	}
	securityParam := c.manager.securityParam
	// Check our blocks against primary chain until we find a match
	primaryChain := c.manager.primaryChainLocked()
	if primaryChain == nil {
		return models.ErrBlockNotFound
	}
	blockIndex := c.tipBlockIndex
	for i, v := range slices.Backward(c.blocks) {
		tmpBlock, err := primaryChain.blockByIndexLocked(ctx, blockIndex)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return err
		}
		if err == nil &&
			v.Slot == tmpBlock.Slot &&
			bytes.Equal(v.Hash, tmpBlock.Hash) {
			// Adjust our chain-local blocks and offset point from primary chain
			c.blocks = slices.Delete(c.blocks, 0, i+1)
			c.lastCommonBlockIndex = tmpBlock.ID
			c.mutationGeneration++
			return nil
		}
		if blockIndex == 0 {
			break
		}
		blockIndex--
	}
	// Determine prev-hash from earliest known good block
	knownPoint := c.currentTip.Point
	// Iterate backward through chain based on prev-hash until we find a matching block on the primary chain
	// Accumulate blocks locally to avoid O(K²) prepending
	newBlocks := make([]ocommon.Point, 0, securityParam)
	if len(c.blocks) > 0 {
		knownPoint = c.blocks[0]
	} else {
		// No in-memory blocks: the chain's current tip is itself the
		// earliest known good block. Seed newBlocks so the tip is
		// preserved after we re-anchor lastCommonBlockIndex against
		// the primary; otherwise iteration past the new common point
		// would silently truncate at it.
		newBlocks = append(newBlocks, knownPoint)
	}
	knownBlock, err := c.manager.blockByPoint(ctx, knownPoint, nil)
	if err != nil {
		return err
	}
	decodedKnownBlock, err := knownBlock.Decode()
	if err != nil {
		return err
	}
	lastPrevHash := decodedKnownBlock.PrevHash().Bytes()
	var lastCommonBlockIndex uint64
	iterationCount := 0
	for {
		if iterationCount >= securityParam {
			return models.ErrBlockNotFound
		}
		iterationCount++
		tmpBlock, err := c.manager.blockByHash(ctx, lastPrevHash)
		if err != nil {
			return err
		}
		// Lookup same block index on primary chain. When the primary
		// has rolled back past tmpBlock's old index the lookup misses;
		// treat tmpBlock as non-common and keep walking back via its
		// PrevHash rather than aborting reconcile.
		primaryBlock, err := primaryChain.blockByIndexLocked(ctx, tmpBlock.ID)
		if err != nil && !errors.Is(err, models.ErrBlockNotFound) {
			return err
		}
		// Update last common block index and return when we find a matching block on the primary chain
		if err == nil &&
			tmpBlock.Slot == primaryBlock.Slot &&
			bytes.Equal(tmpBlock.Hash, primaryBlock.Hash) {
			lastCommonBlockIndex = tmpBlock.ID
			break
		}
		// Decode block and extract prev-hash
		decodedBlock, err := tmpBlock.Decode()
		if err != nil {
			return err
		}
		lastPrevHash = decodedBlock.PrevHash().Bytes()
		tmpPoint := ocommon.Point{
			Hash: tmpBlock.Hash,
			Slot: tmpBlock.Slot,
		}
		newBlocks = append(newBlocks, tmpPoint)
	}
	// Prepend accumulated blocks in a single operation (O(K) instead of O(K²))
	if len(newBlocks) > 0 {
		// Reverse newBlocks since they were collected in reverse order
		slices.Reverse(newBlocks)
		c.blocks = slices.Concat(newBlocks, c.blocks)
	}
	if lastCommonBlockIndex != c.lastCommonBlockIndex || len(newBlocks) > 0 {
		c.lastCommonBlockIndex = lastCommonBlockIndex
		c.mutationGeneration++
	}
	return nil
}
