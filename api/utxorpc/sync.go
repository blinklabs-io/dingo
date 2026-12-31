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
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
)

// syncServiceServer implements the SyncService API
type syncServiceServer struct {
	syncconnect.UnimplementedSyncServiceHandler
	utxorpc *Utxorpc
	// version is the schema version the service answers in.
	version wireVersion
}

// blockRefHashError rejects a block reference whose hash is not a block
// header hash. Origin, slot 0 with no hash, names no block to fetch but is a
// point to read or follow the chain from, so allowOrigin admits it.
func blockRefHashError(slot uint64, hash []byte, allowOrigin bool) error {
	if len(hash) == lcommon.Blake2b256Size ||
		(allowOrigin && slot == 0 && len(hash) == 0) {
		return nil
	}
	return connect.NewError(
		connect.CodeInvalidArgument,
		fmt.Errorf(
			"block ref at slot %d has a %d-byte hash, want %d",
			slot,
			len(hash),
			lcommon.Blake2b256Size,
		),
	)
}

// FetchBlock
func (s *syncServiceServer) FetchBlock(
	ctx context.Context,
	req *connect.Request[sync.FetchBlockRequest],
) (*connect.Response[sync.FetchBlockResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&sync.AnyChainBlock{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	ref := req.Msg.GetRef() // []*BlockRef

	resp := &sync.FetchBlockResponse{}

	// Enforce request size limit
	if s.utxorpc.config.MaxBlockRefs > 0 &&
		len(ref) > s.utxorpc.config.MaxBlockRefs {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"too many block refs: %d exceeds maximum of %d",
				len(ref),
				s.utxorpc.config.MaxBlockRefs,
			),
		)
	}

	s.utxorpc.config.Logger.Info(
		"Got a FetchBlock request",
		"refs", len(ref),
	)
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	// The tip block is never a fork switch's ancestor, which the switch is
	// about to replace. A block above it is not one the ledger has applied.
	applied, err := s.utxorpc.config.LedgerState.SettledTip(ctx)
	if err != nil {
		return nil, err
	}
	// Get our points
	var points []ocommon.Point
	if len(ref) > 0 {
		for _, blockRef := range ref {
			if err := blockRefHashError(
				blockRef.GetSlot(), blockRef.GetHash(), false,
			); err != nil {
				return nil, err
			}
			blockIdx := blockRef.GetSlot()
			blockHash := blockRef.GetHash()
			slot := blockIdx
			point := ocommon.NewPoint(slot, blockHash)
			points = append(points, point)
		}
	} else {
		points = append(points, applied.Point)
	}

	budget := byteBudget{limit: s.utxorpc.config.MaxResponseBytes}
	for _, point := range points {
		if err := ctx.Err(); err != nil {
			return nil, readStateContextError(err)
		}
		// The primary chain holds blocks before the ledger applies them,
		// and keeps one the ledger rejected; cardano-node holds neither.
		// The block store also keeps blocks the chain rolled back, so the
		// point must be on the primary chain as well.
		onChain, err := s.utxorpc.onPrimaryChain(point)
		if err != nil {
			return nil, s.utxorpc.historyExpiredError(err)
		}
		if !onChain || point.Slot > applied.Point.Slot {
			return nil, connect.NewError(
				connect.CodeNotFound,
				fmt.Errorf("block not found at slot %d", point.Slot),
			)
		}
		block, err := s.utxorpc.config.LedgerState.GetBlockContext(
			ctx,
			point,
		)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, readStateContextError(ctxErr)
			}
			if errors.Is(err, models.ErrBlockNotFound) {
				return nil, connect.NewError(
					connect.CodeNotFound,
					fmt.Errorf("block not found at slot %d", point.Slot),
				)
			}
			return nil, s.utxorpc.historyExpiredError(err)
		}
		native, err := nativeBlockBytes(block.Type, block.Cbor)
		if err != nil {
			return nil, err
		}
		// v1beta repeats the stored block's output bytes as original_cbor,
		// which the envelope header is not part of, so only the stored bytes
		// are charged per version and the header once.
		charge := s.version.storedBytesCharge(len(block.Cbor)) +
			len(native) - len(block.Cbor)
		if !budget.fits(charge) {
			return nil, budget.exceeded()
		}
		budget.add(charge)
		timestamp, err := s.utxorpc.pointTimestamp(block.Slot, block.Hash)
		if err != nil {
			return nil, err
		}
		acb, err := anyChainBlock(s.version, block, native, timestamp)
		if err != nil {
			return nil, err
		}
		resp.Block = append(resp.Block, acb)
	}

	applyEach(mask, resp.GetBlock())
	return connect.NewResponse(resp), nil
}

// DumpHistory
func (s *syncServiceServer) DumpHistory(
	ctx context.Context,
	req *connect.Request[sync.DumpHistoryRequest],
) (*connect.Response[sync.DumpHistoryResponse], error) {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&sync.AnyChainBlock{},
		s.version,
	)
	if err != nil {
		return nil, err
	}
	startToken := req.Msg.GetStartToken() // *BlockRef
	maxItems := req.Msg.GetMaxItems()     // uint32; 0 = omitted in protobuf

	maxAllowed := uint32(
		s.utxorpc.config.MaxHistoryItems,
	) // #nosec G115 -- bounded by DefaultMaxHistoryItems (10000)

	// Reject explicit max_items above server cap. Omitted field is 0; see
	// effectiveDumpHistoryMaxItems.
	if maxItems > maxAllowed {
		return nil, connect.NewError(
			connect.CodeInvalidArgument,
			fmt.Errorf(
				"maxItems %d exceeds maximum of %d",
				maxItems,
				maxAllowed,
			),
		)
	}

	defaultItems := uint32(
		s.utxorpc.config.HistoryPageItems,
	) // #nosec G115 -- capped at MaxHistoryItems in NewUtxorpc
	effectiveMax := effectiveDumpHistoryMaxItems(maxItems, defaultItems)
	s.utxorpc.config.Logger.Info(
		"Got a DumpHistory request",
		"has_start_token", startToken != nil,
		"max_items", maxItems,
		"effective_max_items", effectiveMax,
	)
	release, err := s.utxorpc.acquireBulk(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	resp := &sync.DumpHistoryResponse{}

	// start_token names the first block of the page, and next_token the first
	// block of the following one.
	var startPoint ocommon.Point
	if startToken != nil {
		if err := blockRefHashError(
			startToken.GetSlot(), startToken.GetHash(), true,
		); err != nil {
			return nil, err
		}
		startPoint = ocommon.NewPoint(
			startToken.GetSlot(),
			startToken.GetHash(),
		)
	}

	blocks, next, err := collectDumpHistoryPageConsistent(
		ctx,
		func() (dumpHistoryIterator, func(), error) {
			applied, err := s.utxorpc.config.LedgerState.SettledTip(ctx)
			if err != nil {
				return nil, nil, err
			}
			if startPoint.Slot > applied.Point.Slot {
				return nil, nil, connect.NewError(
					connect.CodeNotFound,
					errors.New("start_token not on chain"),
				)
			}
			chainIter, err := s.utxorpc.config.LedgerState.
				GetChainFromPointContext(ctx, startPoint, true)
			if err != nil {
				if errors.Is(err, models.ErrBlockNotFound) {
					return nil, nil, connect.NewError(
						connect.CodeNotFound,
						fmt.Errorf("start_token not on chain: %w", err),
					)
				}
				return nil, nil, err
			}
			return appliedChainIterator{
				dumpHistoryIterator: chainIter,
				appliedSlot:         applied.Point.Slot,
			}, chainIter.Cancel, nil
		},
		s.version,
		maxItems,
		defaultItems,
		s.utxorpc.config.MaxHistoryBytes,
		s.utxorpc.pointTimestamp,
	)
	if err != nil {
		return nil, s.utxorpc.historyExpiredError(err)
	}
	resp.Block = blocks

	if next != nil {
		resp.NextToken, err = s.utxorpc.syncBlockRefFromModel(*next)
		if err != nil {
			return nil, err
		}
	}

	applyEach(mask, resp.GetBlock())
	return connect.NewResponse(resp), nil
}

// FollowTip
func (s *syncServiceServer) FollowTip(
	ctx context.Context,
	req *connect.Request[sync.FollowTipRequest],
	stream *connect.ServerStream[sync.FollowTipResponse],
) error {
	mask, err := newResponseMask(
		req.Msg.GetFieldMask(),
		&sync.AnyChainBlock{},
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
		"Got a FollowTip request",
		"intersect", len(intersect),
	)

	// A follower starting at the tip is never reset to a fork switch's
	// ancestor, and an intersect above it names a block the ledger has not
	// applied.
	applied, err := s.utxorpc.config.LedgerState.SettledTip(ctx)
	if err != nil {
		return err
	}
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

	// Open with a reset to the point the stream follows from: a client that
	// offered several intersect candidates cannot otherwise tell which one
	// matched, and one that offered none learns the tip it starts at. A
	// stream opened during a fork switch reports the tip after the switch,
	// not the ancestor the chain was rewound to.
	resetResp, err := s.followTipResponse(
		&chain.ChainIteratorResult{Point: *point, Rollback: true},
		applied,
	)
	if err != nil {
		return s.utxorpc.historyExpiredError(err)
	}
	if err := stream.Send(resetResp); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}

	peerAddr := req.Peer().Addr
	var releaseReplay func()
	defer func() {
		if releaseReplay != nil {
			releaseReplay()
		}
	}()
	// floor is the oldest point the client holds a position on: the stream's
	// start, or the target of a rollback answered with a reset. Undoing past
	// it would undo blocks the client was never sent. cursor is the hash of
	// the client's current position, where a rollback's undo walk starts.
	floor := *point
	cursor := append([]byte(nil), point.Hash...)
	cursorSlot := point.Slot
	// caughtUp is set once the stream has served a block at the tip. A live
	// follower that then falls behind, after a fork switch rolls forward
	// several blocks or while blocks arrive faster than it reads, is still
	// charged for those blocks but never needs a replay slot, so a full slot
	// cap cannot disconnect it.
	caughtUp := false

	for {
		// Check for available block
		next, err := chainIter.Next(true)
		if err != nil {
			// Check if it was a context cancellation
			if ctx.Err() != nil {
				s.utxorpc.config.Logger.Debug(
					"FollowTip client disconnected",
				)
				return ctx.Err()
			}
			s.utxorpc.config.Logger.Error(
				"failed to iterate chain",
				"error", err,
			)
			return s.utxorpc.historyExpiredError(err)
		}
		// The tip is the applied ledger tip, which never names a block the
		// ledger has not applied, read once so it both charges this block
		// and is the tip the response reports.
		var tip ochainsync.Tip
		if next != nil && !next.Rollback {
			var ok bool
			tip, ok, err = s.utxorpc.awaitApplied(ctx, chainIter, next)
			if err != nil {
				return err
			}
			if !ok {
				// A rollback replaced the block before the ledger applied
				// it; the iterator yields that rollback next.
				continue
			}
		}
		if next != nil && next.Rollback &&
			rollbackUndoesNothingSent(next.Point, cursorSlot, cursor) {
			continue
		}
		if next != nil {
			if next.Rollback {
				// A fork switch rewinds the chain to the fork's ancestor
				// and then applies the fork's blocks. The undo reports the
				// tip after the switch, as the reference node's atomic
				// switch does, not the ancestor between the two.
				tip, err = s.utxorpc.config.LedgerState.SettledTip(ctx)
				if err != nil {
					return err
				}
			}
			// A block behind the tip is replayed history and is charged
			// against the replay limits; a block at the tip is live
			// following and is not. Rollbacks are not charged.
			if !next.Rollback {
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
			}
			var msgs []*sync.FollowTipResponse
			if next.Rollback {
				msgs, err = s.followTipRollback(
					ctx, next.Point, &floor, cursor, tip,
				)
				cursor = append([]byte(nil), next.Point.Hash...)
				cursorSlot = next.Point.Slot
			} else {
				var resp *sync.FollowTipResponse
				resp, err = s.followTipResponse(next, tip)
				msgs = []*sync.FollowTipResponse{resp}
				cursor = append([]byte(nil), next.Block.Hash...)
				cursorSlot = next.Block.Slot
			}
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return s.utxorpc.historyExpiredError(err)
			}
			for _, resp := range msgs {
				mask.apply(resp.GetApply())
				mask.apply(resp.GetUndo())
				if err := stream.Send(resp); err != nil {
					if ctx.Err() != nil {
						return ctx.Err()
					}
					s.utxorpc.config.Logger.Error(
						"failed to send message to client",
						"error", err,
					)
					return err
				}
			}
		}
	}
}

// rollbackUndoesNothingSent reports whether a rollback to point undoes only a
// block held for the ledger, which the client at cursor was never sent: point
// is the client's position or past it.
func rollbackUndoesNothingSent(
	point ocommon.Point,
	cursorSlot uint64,
	cursor []byte,
) bool {
	return point.Slot > cursorSlot ||
		(point.Slot == cursorSlot && bytes.Equal(point.Hash, cursor))
}

// appliedPoll is how often a stream holding a block rereads the applied
// ledger tip.
const appliedPoll = 10 * time.Millisecond

// awaitApplied holds next, a roll-forward the primary chain yielded,
// until the ledger has applied it, as node-to-client ChainSync does, and
// returns the applied tip that released it. The primary chain takes a block
// before the ledger applies it and keeps one the ledger rejected, which
// cardano-node never serves. It returns false when a rollback replaced the
// block first: the ledger reaching its slot on another fork leaves that
// rollback pending on the iterator.
func (u *Utxorpc) awaitApplied(
	ctx context.Context,
	iter *chain.ChainIterator,
	next *chain.ChainIteratorResult,
) (ochainsync.Tip, bool, error) {
	ticker := time.NewTicker(appliedPoll)
	defer ticker.Stop()
	for {
		if iter.HasPendingRollback() {
			return ochainsync.Tip{}, false, nil
		}
		tip := u.config.LedgerState.Tip()
		if u.appliedAt(ctx, tip.Point, next.Point) {
			if iter.HasPendingRollback() {
				return ochainsync.Tip{}, false, nil
			}
			return tip, true, nil
		}
		select {
		case <-ctx.Done():
			return ochainsync.Tip{}, false, ctx.Err()
		case <-ticker.C:
		}
	}
}

// onPrimaryChain reports whether point is on the primary chain, from
// retained metadata, so it answers for a block whose body has expired.
func (u *Utxorpc) onPrimaryChain(point ocommon.Point) (bool, error) {
	_, err := u.config.LedgerState.BlockNumberAtPoint(point)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	return err == nil, err
}

// appliedAt reports whether the ledger, at applied tip tip, has applied the
// block at point: it is the tip or behind it. The origin has applied nothing,
// even a block at slot 0.
func (u *Utxorpc) appliedAt(
	ctx context.Context,
	tip ocommon.Point,
	point ocommon.Point,
) bool {
	switch {
	case len(tip.Hash) == 0:
		return false
	case tip.Slot > point.Slot:
		return true
	case tip.Slot < point.Slot:
		return false
	case bytes.Equal(tip.Hash, point.Hash):
		return true
	}
	// A Byron epoch-boundary block shares its slot with the block after it,
	// so a tip at the same slot can be the held block's child.
	child, err := u.config.LedgerState.GetBlockContext(ctx, tip)
	return err == nil && bytes.Equal(child.PrevHash, point.Hash)
}

// followTipResponse builds the FollowTipResponse for one chain iterator
// result, reporting tip as the chain tip after the action.
//
// A SlotToTime failure is propagated as an error rather than reported as
// Timestamp 0; see pointTimestamp.
func (s *syncServiceServer) followTipResponse(
	next *chain.ChainIteratorResult,
	tip ochainsync.Tip,
) (*sync.FollowTipResponse, error) {
	var resp *sync.FollowTipResponse

	if next.Rollback {
		// Chain rolled back - emit Reset action
		var height uint64
		// Handle rollback-to-origin (genesis) separately
		// Origin point has slot=0 and empty hash, no block to fetch
		if next.Point.Slot > 0 || len(next.Point.Hash) > 0 {
			// The reset names a point, not a block, so its height comes
			// from retained metadata: the opening reset can name an
			// intersect whose body has expired while later blocks remain.
			number, err := s.utxorpc.config.LedgerState.BlockNumberAtPoint(
				next.Point,
			)
			if err != nil {
				s.utxorpc.config.Logger.Error(
					"failed to get reset block number",
					"error", err,
				)
				return nil, err
			}
			height = number
		}
		timestamp, err := s.utxorpc.pointTimestamp(
			next.Point.Slot,
			next.Point.Hash,
		)
		if err != nil {
			s.utxorpc.config.Logger.Error(
				"failed to convert rollback slot to time",
				"error", err,
				"slot", next.Point.Slot,
			)
			return nil, err
		}
		resp = &sync.FollowTipResponse{
			Action: &sync.FollowTipResponse_Reset_{
				Reset_: &sync.BlockRef{
					Slot:      next.Point.Slot,
					Hash:      next.Point.Hash,
					Height:    height,
					Timestamp: timestamp,
				},
			},
		}
	} else {
		block, err := s.followTipBlock(next.Block)
		if err != nil {
			return nil, err
		}
		resp = &sync.FollowTipResponse{
			Action: &sync.FollowTipResponse_Apply{Apply: block},
		}
	}

	if err := s.setFollowTipTip(resp, tip); err != nil {
		return nil, err
	}
	return resp, nil
}

// followTipBlock builds the block an apply or undo carries.
func (s *syncServiceServer) followTipBlock(
	stored models.Block,
) (*sync.AnyChainBlock, error) {
	block, err := models.DecodeBlockCbor(stored.Type, stored.Cbor)
	if err != nil {
		s.utxorpc.config.Logger.Error(
			"failed to get block",
			"error", err,
		)
		return nil, err
	}
	tmpBlock, err := s.version.cardanoBlock(block)
	if err != nil {
		return nil, fmt.Errorf("convert block: %w", err)
	}
	timestamp, err := s.utxorpc.pointTimestamp(stored.Slot, stored.Hash)
	if err != nil {
		s.utxorpc.config.Logger.Error(
			"failed to convert block slot to time",
			"error", err,
			"slot", stored.Slot,
		)
		return nil, err
	}
	if tmpBlock != nil {
		tmpBlock.Timestamp = timestamp
	}
	native, err := nativeBlockBytes(stored.Type, stored.Cbor)
	if err != nil {
		return nil, err
	}
	return &sync.AnyChainBlock{
		Chain:       &sync.AnyChainBlock_Cardano{Cardano: tmpBlock},
		NativeBytes: native,
	}, nil
}

// followTipRollback answers a rollback to point as cardano-node does: an undo
// carrying each block from cursor back to point, newest first. When there is
// nothing to undo, when point is below floor, or when an orphaned block can no
// longer be read, it answers with a single reset to point instead; a reset
// for the last two moves floor to point. Every orphaned block is read and
// converted before anything is returned, so the client never receives a
// partial undo.
func (s *syncServiceServer) followTipRollback(
	ctx context.Context,
	point ocommon.Point,
	floor *ocommon.Point,
	cursor []byte,
	tip ochainsync.Tip,
) ([]*sync.FollowTipResponse, error) {
	reset := func(moveFloor bool) ([]*sync.FollowTipResponse, error) {
		if moveFloor {
			*floor = point
		}
		resp, err := s.followTipResponse(
			&chain.ChainIteratorResult{Point: point, Rollback: true},
			tip,
		)
		if err != nil {
			return nil, err
		}
		return []*sync.FollowTipResponse{resp}, nil
	}
	if point.Slot < floor.Slot ||
		(point.Slot == floor.Slot && !bytes.Equal(point.Hash, floor.Hash)) {
		return reset(true)
	}
	blocks, err := s.utxorpc.rolledBackBlocks(ctx, cursor, point)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, models.ErrBlockNotFound) ||
			errors.Is(err, types.ErrHistoryExpired) ||
			errors.Is(err, errRollbackWalkExceeded) {
			s.utxorpc.config.Logger.Warn(
				"FollowTip rollback blocks unavailable, sending reset",
				"error", err,
				"slot", point.Slot,
			)
			return reset(true)
		}
		return nil, err
	}
	if len(blocks) == 0 {
		return reset(false)
	}
	if !bytes.Equal(blocks[len(blocks)-1].PrevHash, point.Hash) {
		// The walk passed the rollback slot without meeting point, so point
		// is not an ancestor of the client's position.
		return reset(true)
	}
	out := make([]*sync.FollowTipResponse, 0, len(blocks))
	for _, stored := range blocks {
		block, err := s.followTipBlock(stored)
		if err != nil {
			return nil, err
		}
		resp := &sync.FollowTipResponse{
			Action: &sync.FollowTipResponse_Undo{Undo: block},
		}
		if err := s.setFollowTipTip(resp, tip); err != nil {
			return nil, err
		}
		out = append(out, resp)
	}
	return out, nil
}

// setFollowTipTip reports tip as the chain tip after resp's action.
func (s *syncServiceServer) setFollowTipTip(
	resp *sync.FollowTipResponse,
	tip ochainsync.Tip,
) error {
	tipRef, err := s.utxorpc.blockRefFromTip(tip)
	if err != nil {
		s.utxorpc.config.Logger.Error(
			"failed to convert tip slot to time",
			"error", err,
			"slot", tip.Point.Slot,
		)
		return err
	}
	resp.Tip = &sync.BlockRef{
		Slot:      tipRef.Slot,
		Hash:      tipRef.Hash,
		Height:    tipRef.Height,
		Timestamp: tipRef.Timestamp,
	}
	return nil
}

// ReadTip
func (s *syncServiceServer) ReadTip(
	ctx context.Context,
	req *connect.Request[sync.ReadTipRequest],
) (*connect.Response[sync.ReadTipResponse], error) {
	s.utxorpc.config.Logger.Info("Got a ReadTip request")
	resp := &sync.ReadTipResponse{}

	br, err := s.utxorpc.blockRefFromTip(
		s.utxorpc.config.LedgerState.VisibleTip(),
	)
	if err != nil {
		return nil, err
	}

	resp.Tip = &sync.BlockRef{
		Slot:      br.Slot,
		Hash:      br.Hash,
		Height:    br.Height,
		Timestamp: br.Timestamp,
	}

	return connect.NewResponse(resp), nil
}
