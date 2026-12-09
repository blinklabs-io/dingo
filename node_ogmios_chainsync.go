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

package dingo

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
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
	if found == nil {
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
		state: c.state, iter: iter, cancel: cancel, at: point,
		byronEpochSlots: c.byronEpochSlots,
	}, nil
}

type ogmiosCursor struct {
	state  ogmiosChainState
	iter   *chain.ChainIterator
	cancel context.CancelFunc
	// at is the last point the client was told of, or the point it started
	// from. Its connection calls Next from one goroutine at a time.
	at              ocommon.Point
	byronEpochSlots uint64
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
		c.at = next.Point
		tip := ogmiosTip(c.state.Tip())
		if next.Rollback {
			return ogmios.ChainEvent{
				RollBackTo: ogmiosPoint(next.Point),
				Tip:        tip,
			}, nil
		}
		block, err := next.Block.Decode()
		if err != nil {
			return ogmios.ChainEvent{}, fmt.Errorf(
				"decode block at slot %d: %w", next.Point.Slot, err,
			)
		}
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

// awaitApplied holds a roll-forward until the ledger tip reaches its slot. It
// returns the rollback instead when the chain invalidates the block first.
func (c *ogmiosCursor) awaitApplied(
	ctx context.Context,
	next *chain.ChainIteratorResult,
) (*chain.ChainIteratorResult, error) {
	ticker := time.NewTicker(ogmiosAppliedPoll)
	defer ticker.Stop()
	for {
		if ledgerReached(c.state.Tip().Point, next.Point.Slot) {
			return next, nil
		}
		if c.iter.HasPendingRollback() {
			rolledBack, err := c.iter.Next(false)
			if err != nil {
				return nil, fmt.Errorf("next chain event: %w", err)
			}
			return rolledBack, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

// ledgerReached reports whether the applied tip has reached slot. The origin
// has no hash and has applied nothing, even for a block at slot 0.
func ledgerReached(applied ocommon.Point, slot uint64) bool {
	if len(applied.Hash) == 0 {
		return false
	}
	return applied.Slot >= slot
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
