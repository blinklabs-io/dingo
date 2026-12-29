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

package utxorpc

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	watch "github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
)

const watchTxUndoHistoryBlocks = 256

type watchTxHistoryEntry struct {
	point      ocommon.Point
	prevHash   []byte
	appliedTxs []*watch.AnyChainTx
	// size is the retained byte cost charged to the history budget.
	size int64
}

// watchTxContainingBlock is the block an Apply or Undo transaction carries:
// the block's native bytes (see nativeBlockBytes), a parsed header and the
// block's ms timestamp (see pointTimestamp). The body is left out because
// native_bytes already holds it and every matching transaction in the block
// repeats this message, so a parsed body would grow a block's responses with
// the square of its matching transactions and convert every transaction,
// matched or not. The header has the same fields in v1alpha and v1beta.
func watchTxContainingBlock(
	blockSlot, blockHeight, timestamp uint64,
	blockType uint,
	blockHash, rawBlock []byte,
) (*watch.AnyChainBlock, error) {
	nativeBytes, err := nativeBlockBytes(blockType, rawBlock)
	if err != nil {
		return nil, err
	}
	return &watch.AnyChainBlock{
		NativeBytes: nativeBytes,
		Chain: &watch.AnyChainBlock_Cardano{
			Cardano: &cardano.Block{
				Header: &cardano.BlockHeader{
					Slot:   blockSlot,
					Hash:   append([]byte(nil), blockHash...),
					Height: blockHeight,
				},
				Timestamp: timestamp,
			},
		},
	}, nil
}

// watchTxBuildForwardMessagesForTransactions converts the transactions of one
// block that shouldSendTx accepts. Every returned transaction shares one
// containing-block message built from blockSlot, blockHeight, blockType,
// blockHash and the block's stored bytes, rawBlock. Its timestamp comes from
// timestamp, which is called only when a transaction is accepted; an error
// from it fails the build rather than leaving the timestamp 0.
func watchTxBuildForwardMessagesForTransactions(
	version wireVersion,
	txs []ledger.Transaction,
	blockSlot, blockHeight uint64,
	blockType uint,
	blockHash, rawBlock []byte,
	shouldSendTx func(ledger.Transaction) bool,
	timestamp func(slot uint64, hash []byte) (uint64, error),
) (appliedTxs []*watch.AnyChainTx, out []*watch.WatchTxResponse, err error) {
	applies := make([]*watch.WatchTxResponse, 0, len(txs))
	applied := make([]*watch.AnyChainTx, 0, len(txs))
	var block *watch.AnyChainBlock
	for _, tx := range txs {
		// Evaluate the predicate first: converting a transaction is the
		// expensive step, and rejected transactions must not pay for it.
		if !shouldSendTx(tx) {
			continue
		}
		tmpTx, err := version.cardanoTx(tx)
		if err != nil {
			return nil, nil, fmt.Errorf("convert transaction: %w", err)
		}
		if block == nil {
			var blockTime uint64
			blockTime, err = timestamp(blockSlot, blockHash)
			if err != nil {
				return nil, nil, fmt.Errorf(
					"containing block timestamp: %w",
					err,
				)
			}
			block, err = watchTxContainingBlock(
				blockSlot, blockHeight, blockTime, blockType, blockHash,
				rawBlock,
			)
			if err != nil {
				return nil, nil, fmt.Errorf("containing block: %w", err)
			}
		}
		var act watch.AnyChainTx
		act.Chain = &watch.AnyChainTx_Cardano{Cardano: tmpTx}
		act.Block = block
		applied = append(applied, &act)
		applies = append(applies, &watch.WatchTxResponse{
			Action: &watch.WatchTxResponse_Apply{Apply: &act},
		})
	}
	if len(applies) == 0 {
		hashCopy := append([]byte(nil), blockHash...)
		idle := &watch.WatchTxResponse{
			Action: &watch.WatchTxResponse_Idle{
				Idle: &watch.BlockRef{
					Slot:   blockSlot,
					Hash:   hashCopy,
					Height: blockHeight,
				},
			},
		}
		return applied, []*watch.WatchTxResponse{idle}, nil
	}
	return applied, applies, nil
}

// watchTxTrimHistory drops the oldest entries beyond limit. Dropped entries
// are zeroed, and the survivors are moved to the front of the backing array,
// so evicted transaction graphs are not left reachable through it.
func watchTxTrimHistory(
	history []watchTxHistoryEntry,
	limit int,
) []watchTxHistoryEntry {
	drop := len(history) - limit
	if drop <= 0 {
		return history
	}
	kept := copy(history, history[drop:])
	clear(history[kept:])
	return history[:kept]
}

func pointsEqual(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}

func watchTxBuildRollbackMessages(
	history *[]watchTxHistoryEntry,
	rollbackPoint ocommon.Point,
) (msgs []*watch.WatchTxResponse, found bool) {
	h := *history
	var out []*watch.WatchTxResponse
	for len(h) > 0 {
		last := h[len(h)-1]
		if pointsEqual(last.point, rollbackPoint) {
			found = true
			break
		}
		for _, v := range slices.Backward(last.appliedTxs) {
			out = append(out, &watch.WatchTxResponse{
				Action: &watch.WatchTxResponse_Undo{
					Undo: v,
				},
			})
		}
		h[len(h)-1] = watchTxHistoryEntry{}
		h = h[:len(h)-1]
	}
	*history = h
	return out, found
}

// watchTxFilter returns the predicate filter for the transactions of one
// block.
type watchTxFilter func(
	blockTxs []ledger.Transaction,
) func(ledger.Transaction) bool

// watchTxFilterFor returns the WatchTx filter for predTree; a nil predTree
// accepts every transaction. Each block gets its own input source, so a
// transaction can spend an output of an earlier one in the same block.
func (u *Utxorpc) watchTxFilterFor(
	ctx context.Context,
	predTree *txPredicateNode,
) watchTxFilter {
	return func(blockTxs []ledger.Transaction) func(ledger.Transaction) bool {
		if predTree == nil {
			return func(ledger.Transaction) bool { return true }
		}
		inputs := u.newTxInputSource(ctx, blockTxs)
		return func(tx ledger.Transaction) bool {
			return u.matchTxPredicateNode(tx, predTree, inputs)
		}
	}
}

// watchTxRangeFilterFor returns a filter for consecutive blocks passed to it
// oldest first, whose input source also resolves the outputs of every block
// passed before. Rolling back the ledger removes the outputs of every undone
// block, so an undone transaction spending an output of an earlier undone
// block can resolve that input only from the range itself. The source keeps
// every block it is given, so it is only for the bounded rollback undo walk;
// the forward stream uses watchTxFilterFor, one source per block.
func (u *Utxorpc) watchTxRangeFilterFor(
	ctx context.Context,
	predTree *txPredicateNode,
) watchTxFilter {
	if predTree == nil {
		return u.watchTxFilterFor(ctx, nil)
	}
	inputs := u.newTxInputSource(ctx, nil)
	return func(blockTxs []ledger.Transaction) func(ledger.Transaction) bool {
		inputs.addBlock(blockTxs)
		return func(tx ledger.Transaction) bool {
			return u.matchTxPredicateNode(tx, predTree, inputs)
		}
	}
}

// watchTxFetchRollbackUndoFromBlocks builds the Undo messages for the blocks
// from startHash back to rollbackPoint, newest block first. Transactions are
// matched against predTree with the blocks evaluated oldest first, so an
// input produced by an earlier undone block resolves as it did on apply.
func (s *watchServiceServer) watchTxFetchRollbackUndoFromBlocks(
	ctx context.Context,
	startHash []byte,
	rollbackPoint ocommon.Point,
	predTree *txPredicateNode,
) (msgs []*watch.WatchTxResponse, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.utxorpc.config.Logger.Error(
				"WatchTx rollback block conversion failed",
				"error", recovered,
			)
			msgs = nil
			err = errors.New("WatchTx rollback block conversion failed")
		}
	}()

	blocks, err := s.utxorpc.rolledBackBlocks(ctx, startHash, rollbackPoint)
	if err != nil {
		return nil, err
	}
	filter := s.utxorpc.watchTxRangeFilterFor(ctx, predTree)
	undone := make([][]*watch.AnyChainTx, len(blocks))
	for i, block := range slices.Backward(blocks) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		transactions, err := s.utxorpc.config.LedgerState.BlockTransactions(
			ctx,
			block,
		)
		if err != nil {
			return nil, s.utxorpc.historyExpiredError(err)
		}
		appliedTxs, _, err := watchTxBuildForwardMessagesForTransactions(
			s.version,
			transactions, block.Slot, block.Number, block.Type, block.Hash,
			block.Cbor, filter(transactions), s.utxorpc.pointTimestamp,
		)
		if err != nil {
			return nil, err
		}
		undone[i] = appliedTxs
	}
	out := make([]*watch.WatchTxResponse, 0, 64)
	for _, appliedTxs := range undone {
		for _, appliedTx := range slices.Backward(appliedTxs) {
			out = append(out, &watch.WatchTxResponse{
				Action: &watch.WatchTxResponse_Undo{
					Undo: appliedTx,
				},
			})
		}
	}
	return out, nil
}

// errRollbackWalkExceeded reports a rollback walk that read more blocks than
// a rollback can undo without reaching its point.
var errRollbackWalkExceeded = errors.New("rollback fetch exceeded")

// rolledBackBlocks returns the blocks from startHash back to, and not
// including, rollbackPoint, newest first. The walk also ends, without an
// error, at the first block at or before the rollback slot that is not the
// rollback point, so a caller that needs the walk to have reached the point
// must check the oldest block's PrevHash.
func (u *Utxorpc) rolledBackBlocks(
	ctx context.Context,
	startHash []byte,
	rollbackPoint ocommon.Point,
) ([]models.Block, error) {
	hash := append([]byte(nil), startHash...)
	var blocks []models.Block
	// A rollback is at most k blocks deep, so the point sits at depth <= k:
	// k blocks are read, and the pass after them meets the point.
	maxWalkBlocks := max(u.config.LedgerState.SecurityParam(), 0) + 1
	for range maxWalkBlocks {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// The rollback point's own block is not undone, so it is not read:
		// its body may have expired while the orphaned blocks have not.
		if len(hash) == 0 || bytes.Equal(hash, rollbackPoint.Hash) {
			return blocks, nil
		}
		// The blocks being undone were just rolled back, so they are no
		// longer in the database; the lookup also reads the chain
		// manager's cache of rolled-back blocks.
		block, err := u.config.LedgerState.BlockByHashIncludingRolledBack(
			ctx,
			hash,
		)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				// Ending the walk here would send the client fewer Undo
				// messages than the rollback needs and leave it on the
				// abandoned chain with no sign of it, so fail the stream
				// and let the client resume from its own intersect.
				return nil, fmt.Errorf(
					"rolled-back block %x is unavailable: %w",
					hash,
					err,
				)
			}
			return nil, u.historyExpiredError(err)
		}
		if pointsEqual(
			ocommon.NewPoint(block.Slot, block.Hash),
			rollbackPoint,
		) {
			return blocks, nil
		}
		// We walk strictly backward via PrevHash. Once we're at-or-before
		// rollback slot without exact point match, the rollback point cannot
		// be reached by continuing this walk.
		if block.Slot < rollbackPoint.Slot ||
			(block.Slot == rollbackPoint.Slot &&
				!bytes.Equal(block.Hash, rollbackPoint.Hash)) {
			return blocks, nil
		}
		blocks = append(blocks, block)
		hash = append([]byte(nil), block.PrevHash...)
	}
	return nil, fmt.Errorf(
		"%w %d blocks",
		errRollbackWalkExceeded,
		maxWalkBlocks,
	)
}

// watchServiceServer implements the WatchService API
type watchServiceServer struct {
	watchconnect.UnimplementedWatchServiceHandler
	utxorpc *Utxorpc
	// version is the schema version the service answers in.
	version wireVersion
}

// WatchTx
func (s *watchServiceServer) WatchTx(
	ctx context.Context,
	req *connect.Request[watch.WatchTxRequest],
	stream *connect.ServerStream[watch.WatchTxResponse],
) error {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&watch.AnyChainTx{},
		s.version,
	)
	if err != nil {
		return err
	}
	release, err := s.utxorpc.admitStream(req.Peer())
	if err != nil {
		return err
	}
	defer release()

	predicate := req.Msg.GetPredicate() // Predicate
	fieldMask := req.Msg.GetFieldMask()
	intersect := req.Msg.GetIntersect() // []*BlockRef
	if s.utxorpc.config.MaxBlockRefs > 0 &&
		len(intersect) > s.utxorpc.config.MaxBlockRefs {
		return connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"too many block refs: %d exceeds maximum of %d",
				len(intersect),
				s.utxorpc.config.MaxBlockRefs,
			),
		)
	}

	s.utxorpc.config.Logger.Info(
		"Got a WatchTx request",
		"has_predicate", predicate != nil,
		"field_mask_paths", len(fieldMask.GetPaths()),
		"intersect", len(intersect),
	)

	var predTree *txPredicateNode
	if predicate != nil {
		remaining := s.utxorpc.predicateNodeBudget()
		if !predicateProtoWithinBudget(
			predicate,
			isNilPtr[watch.TxPredicate],
			&remaining,
			0,
		) {
			return predicateBudgetError(s.utxorpc.config.MaxPredicateNodes)
		}
		predTree = txPredicateFromWatch(predicate)
	}

	// An intersect above the applied ledger tip names a block the ledger has
	// not applied.
	applied := s.utxorpc.config.LedgerState.Tip()
	// Get our points
	var points []ocommon.Point
	if len(intersect) > 0 {
		for _, blockRef := range intersect {
			if err := blockRefHashError(
				blockRef.GetSlot(), blockRef.GetHash(), true,
			); err != nil {
				return err
			}
			if blockRef.GetSlot() > applied.Point.Slot {
				continue
			}
			points = append(points, ocommon.NewPoint(
				blockRef.GetSlot(), blockRef.GetHash(),
			))
		}
		if len(points) == 0 {
			return connect.NewError(
				connect.CodeNotFound,
				errors.New("no intersection found"),
			)
		}
	} else {
		points = append(points, applied.Point)
	}

	// The points are in order of preference: start from the first one on the
	// chain, as ChainSync FindIntersect does, not from the highest.
	point, err := s.utxorpc.config.LedgerState.GetFirstIntersectPoint(
		ctx,
		points,
	)
	if err != nil {
		s.utxorpc.config.Logger.Error(
			"failed to get points",
			"error", err,
		)
		return s.utxorpc.historyExpiredError(err)
	}
	if point == nil {
		return connect.NewError(
			connect.CodeNotFound,
			errors.New("no intersection found"),
		)
	}
	if err := s.utxorpc.checkReplayDistance(*point); err != nil {
		return s.utxorpc.historyExpiredError(err)
	}

	// Create our chain iterator
	chainIter, err := s.utxorpc.config.LedgerState.GetChainFromPointContext(
		ctx,
		*point,
		false,
	)
	if err != nil {
		s.utxorpc.config.Logger.Error(
			"failed to get chain iterator",
			"error", err,
		)
		return s.utxorpc.historyExpiredError(err)
	}

	defer chainIter.Cancel()

	filter := s.utxorpc.watchTxFilterFor(ctx, predTree)
	history := make([]watchTxHistoryEntry, 0, 256)
	historyBytes := newWatchTxHistoryTracker(
		s.utxorpc.watchHistory,
		watchTxUndoHistoryBlocks,
		s.utxorpc.config.MaxWatchHistoryBytes,
	)
	defer historyBytes.close()
	peerAddr := req.Peer().Addr
	var releaseReplay func()
	defer func() {
		if releaseReplay != nil {
			releaseReplay()
		}
	}()
	// caughtUp is set once the stream has reached the tip; from then on
	// blocks it falls behind on are charged but never need a replay slot.
	caughtUp := false
	cursorHash := append([]byte(nil), point.Hash...)
	cursorSlot := point.Slot

	for {
		next, err := chainIter.Next(true)
		if err != nil {
			if ctx.Err() != nil {
				s.utxorpc.config.Logger.Debug(
					"WatchTx client disconnected",
				)
				return ctx.Err()
			}
			s.utxorpc.config.Logger.Error(
				"failed to iterate chain",
				"error", err,
			)
			return s.utxorpc.historyExpiredError(err)
		}
		if next == nil {
			continue
		}
		// Only blocks the ledger has applied are watched, as FollowTip
		// serves them.
		var tip ochainsync.Tip
		if !next.Rollback {
			var ok bool
			tip, ok, err = s.utxorpc.awaitApplied(ctx, chainIter, next)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		} else if rollbackUndoesNothingSent(next.Point, cursorSlot, cursorHash) {
			continue
		}
		var msgs []*watch.WatchTxResponse
		if next.Rollback {
			startHash := append([]byte(nil), cursorHash...)
			if len(history) > 0 {
				startHash = append([]byte(nil), history[0].prevHash...)
			}

			historyMsgs, found := watchTxBuildRollbackMessages(
				&history,
				next.Point,
			)
			historyBytes.rolledBack(history)
			msgs = append(msgs, historyMsgs...)
			if !found && len(startHash) > 0 {
				fetchedMsgs, err := s.watchTxFetchRollbackUndoFromBlocks(
					ctx,
					startHash,
					next.Point,
					predTree,
				)
				if err != nil {
					s.utxorpc.config.Logger.Error(
						"WatchTx rollback fetch failed",
						"error", err,
					)
					return err
				}
				msgs = append(msgs, fetchedMsgs...)
			}
			cursorHash = append([]byte(nil), next.Point.Hash...)
			cursorSlot = next.Point.Slot
			s.utxorpc.config.Logger.Debug(
				"WatchTx processed rollback",
				"slot", next.Point.Slot,
				"hash", hex.EncodeToString(next.Point.Hash),
				"undo_count", len(msgs),
			)
		} else {
			// A block behind the applied tip is replayed history and is
			// charged against the replay limits shared with FollowTip,
			// before it is decoded; a block at the tip is live following.
			if next.Block.Number < tip.BlockNumber {
				if !caughtUp && releaseReplay == nil {
					releaseReplay, err = s.utxorpc.replays.acquireSlot(
						peerAddr,
					)
					if err != nil {
						return err
					}
				}
				if err := s.utxorpc.replays.charge(ctx, peerAddr); err != nil {
					return err
				}
			} else {
				caughtUp = true
				if releaseReplay != nil {
					releaseReplay()
					releaseReplay = nil
				}
			}
			transactions, err := s.utxorpc.config.LedgerState.BlockTransactions(ctx, next.Block)
			if err != nil {
				s.utxorpc.config.Logger.Error("failed to get block transactions", "error", err)
				return s.utxorpc.historyExpiredError(err)
			}
			appliedTxs, forwardMsgs, err := watchTxBuildForwardMessagesForTransactions(
				s.version,
				transactions, next.Block.Slot, next.Block.Number,
				next.Block.Type, next.Block.Hash, next.Block.Cbor,
				filter(transactions),
				s.utxorpc.pointTimestamp,
			)
			if err != nil {
				s.utxorpc.config.Logger.Error(
					"failed to get block",
					"error", err,
				)
				return err
			}
			msgs = forwardMsgs
			history = historyBytes.push(history, watchTxHistoryEntry{
				point:      ocommon.NewPoint(next.Block.Slot, next.Block.Hash),
				prevHash:   append([]byte(nil), next.Block.PrevHash...),
				appliedTxs: appliedTxs,
			})
			cursorHash = append([]byte(nil), next.Block.Hash...)
			cursorSlot = next.Block.Slot
		}
		for _, resp := range msgs {
			// An undo can carry the transaction its apply already masked;
			// masking is idempotent.
			mask.apply(resp.GetApply())
			mask.apply(resp.GetUndo())
			if err := stream.Send(resp); err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return err
			}
		}
	}
}
