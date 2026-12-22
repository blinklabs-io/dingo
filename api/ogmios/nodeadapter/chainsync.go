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

package nodeadapter

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/chain"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ogmiosChainState is the part of the ledger state chain synchronization
// reads.
type ogmiosChainState interface {
	Tip() ochainsync.Tip
	GetFirstIntersectPoint(
		ctx context.Context,
		points []ocommon.Point,
	) (*ocommon.Point, error)
	GetChainFromPointContext(
		ctx context.Context,
		point ocommon.Point,
		inclusive bool,
	) (*chain.ChainIterator, error)
	Chain() *chain.Chain
}

// ogmiosChain adapts the ledger state to Ogmios chain synchronization.
type ogmiosChain struct {
	state ogmiosChainState
	// byronEpochSlots is the Byron epoch length of the network, or zero for
	// the mainnet's.
	byronEpochSlots uint64
}

// ogmiosAppliedPoll is how often a cursor re-checks whether the ledger has
// applied the block it holds.
const ogmiosAppliedPoll = 10 * time.Millisecond

func (c ogmiosChain) Tip(context.Context) ogmios.ChainTip {
	return ogmiosTip(c.state.Tip())
}

func (c ogmiosChain) Intersect(
	ctx context.Context,
	points []ogmios.ChainPoint,
) (ogmios.ChainCursor, ogmios.ChainPoint, ogmios.ChainTip, error) {
	tip := ogmiosTip(c.state.Tip())
	candidates := make([]ocommon.Point, len(points))
	for i, point := range points {
		candidate, err := ledgerPoint(point)
		if err != nil {
			return nil, ogmios.ChainPoint{}, tip, err
		}
		candidates[i] = candidate
	}
	found, err := c.state.GetFirstIntersectPoint(ctx, candidates)
	if err != nil {
		return nil, ogmios.ChainPoint{}, tip, err
	}
	// The ledger answers the origin on an empty chain whatever it is asked,
	// but a client that did not offer the origin has found no intersection.
	if found == nil || (isOriginPoint(*found) && !slices.ContainsFunc(
		candidates, isOriginPoint,
	)) {
		return nil, ogmios.ChainPoint{}, tip, ogmios.ErrNoIntersection
	}
	cursor, err := c.cursorFrom(ctx, *found)
	if err != nil {
		return nil, ogmios.ChainPoint{}, tip, err
	}
	return cursor, ogmiosPoint(*found), tip, nil
}

func (c ogmiosChain) FromOrigin(
	ctx context.Context,
) (ogmios.ChainCursor, error) {
	return c.cursorFrom(ctx, ocommon.NewPointOrigin())
}

// cursorFrom follows the chain from the block after point. The cursor lives
// until it is closed, not until the request that created it ends.
func (c ogmiosChain) cursorFrom(
	request context.Context,
	point ocommon.Point,
) (ogmios.ChainCursor, error) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(request))
	iter, err := c.state.GetChainFromPointContext(ctx, point, false)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("follow chain: %w", err)
	}
	return &ogmiosCursor{
		state:           c.state,
		iter:            iter,
		ctx:             ctx,
		cancel:          cancel,
		at:              point,
		byronEpochSlots: c.byronEpochSlots,
	}, nil
}

type ogmiosCursor struct {
	state  ogmiosChainState
	iter   *chain.ChainIterator
	ctx    context.Context
	cancel context.CancelFunc
	// at is the last point the client was told of, or the point it started
	// from. Its connection calls Next from one goroutine at a time.
	at              ocommon.Point
	byronEpochSlots uint64
	// failed is a block the cursor could not decode. The client did not
	// receive it, so the cursor serves nothing after it: a later block would
	// have a parent the client never saw.
	failed error
}

func (c *ogmiosCursor) Close() {
	c.cancel()
	c.iter.Cancel()
}

// Next returns the next event. A block is served only once the ledger has
// applied it, so a client reading ledger state at the points it receives can
// always acquire them; a rollback that arrives while it waits replaces the
// block. A rollback to the point the client is already at is not reported:
// the chain went back to where the client stands, as when a block it never
// received is replaced.
func (c *ogmiosCursor) Next(ctx context.Context) (ogmios.ChainEvent, error) {
	if c.failed != nil {
		return ogmios.ChainEvent{}, c.failed
	}
	// Next on the iterator is not interruptible by ctx; closing the cursor is.
	stop := context.AfterFunc(ctx, c.Close)
	defer stop()
	for {
		next, err := c.iter.Next(true)
		if err != nil {
			if ctx.Err() != nil {
				return ogmios.ChainEvent{}, ctx.Err()
			}
			return ogmios.ChainEvent{}, fmt.Errorf("next chain event: %w", err)
		}
		if !next.Rollback {
			next, err = c.awaitApplied(ctx, next)
			if err != nil {
				return ogmios.ChainEvent{}, err
			}
		}
		if next.Rollback && samePoint(next.Point, c.at) {
			continue
		}
		tip := ogmiosTip(c.state.Tip())
		if next.Rollback {
			c.at = next.Point
			return ogmios.ChainEvent{
				RollBackTo: ogmiosPoint(next.Point),
				Tip:        tip,
			}, nil
		}
		block, err := next.Block.Decode()
		if err != nil {
			c.failed = fmt.Errorf(
				"decode block at slot %d: %w", next.Point.Slot, err,
			)
			return ogmios.ChainEvent{}, c.failed
		}
		c.at = next.Point
		return ogmios.ChainEvent{
			Block:           block,
			Tip:             tip,
			ByronEpochSlots: c.byronEpochSlots,
		}, nil
	}
}

func samePoint(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}

func isOriginPoint(point ocommon.Point) bool {
	return point.Slot == 0 && len(point.Hash) == 0
}

// awaitApplied holds a roll-forward until the ledger has applied it. It
// returns the rollback instead when the chain invalidates the block first; the
// rollback is checked before the ledger, so a replacement block that the
// ledger applied at the same slot is never taken for the held one.
func (c *ogmiosCursor) awaitApplied(
	ctx context.Context,
	next *chain.ChainIteratorResult,
) (*chain.ChainIteratorResult, error) {
	ticker := time.NewTicker(ogmiosAppliedPoll)
	defer ticker.Stop()
	for {
		if c.iter.HasPendingRollback() {
			rolledBack, err := c.iter.Next(false)
			if err != nil {
				return nil, fmt.Errorf("next chain event: %w", err)
			}
			return rolledBack, nil
		}
		if c.applied(next.Point) {
			return next, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.ctx.Done():
			return nil, c.ctx.Err()
		case <-ticker.C:
		}
	}
}

// applied reports whether the ledger has applied the block at point: it is
// the applied tip, or behind it. The origin has no hash and has applied
// nothing, even for a block at slot 0.
func (c *ogmiosCursor) applied(point ocommon.Point) bool {
	tip := c.state.Tip().Point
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
	// so a tip at the same slot can be the child of the held block.
	child, err := c.state.Chain().BlockByPoint(c.ctx, tip, nil)
	return err == nil && bytes.Equal(child.PrevHash, point.Hash)
}

var errOgmiosBadPointHash = errors.New("a non-origin point needs a block hash")

func ledgerPoint(point ogmios.ChainPoint) (ocommon.Point, error) {
	if point.Origin {
		return ocommon.NewPointOrigin(), nil
	}
	hash, err := hex.DecodeString(point.ID)
	if err != nil || len(hash) == 0 {
		return ocommon.Point{}, errOgmiosBadPointHash
	}
	return ocommon.NewPoint(point.Slot, hash), nil
}

func ogmiosPoint(point ocommon.Point) ogmios.ChainPoint {
	if point.Slot == 0 && len(point.Hash) == 0 {
		return ogmios.ChainPoint{Origin: true}
	}
	return ogmios.ChainPoint{
		Slot: point.Slot,
		ID:   hex.EncodeToString(point.Hash),
	}
}

func ogmiosTip(tip ochainsync.Tip) ogmios.ChainTip {
	if tip.Point.Slot == 0 && len(tip.Point.Hash) == 0 {
		return ogmios.ChainTip{Origin: true}
	}
	return ogmios.ChainTip{
		Slot:   tip.Point.Slot,
		ID:     hex.EncodeToString(tip.Point.Hash),
		Height: tip.BlockNumber,
	}
}
