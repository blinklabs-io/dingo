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
	"context"
	"errors"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"google.golang.org/protobuf/proto"
)

// dumpHistoryIterator is implemented by *chain.ChainIterator and by test fakes
// that supply the same Next behavior.
type dumpHistoryIterator interface {
	Next(blocking bool) (*chain.ChainIteratorResult, error)
}

// appliedChainIterator ends the chain at the applied ledger tip: a forward
// block above appliedSlot reads as the chain tip. The primary chain holds
// blocks before the ledger applies them and keeps one the ledger rejected.
type appliedChainIterator struct {
	dumpHistoryIterator
	appliedSlot uint64
}

func (it appliedChainIterator) Next(
	blocking bool,
) (*chain.ChainIteratorResult, error) {
	res, err := it.dumpHistoryIterator.Next(blocking)
	if err == nil && res != nil && !res.Rollback &&
		res.Point.Slot > it.appliedSlot {
		return nil, chain.ErrIteratorChainTip
	}
	return res, err
}

// effectiveDumpHistoryMaxItems maps DumpHistoryRequest.max_items to a page size.
// Protobuf uses 0 when the client omits the field; that is treated as
// defaultItems, the page size for requests that did not choose one. If
// defaultItems is 0, the result is 0 (empty page).
func effectiveDumpHistoryMaxItems(requested, defaultItems uint32) uint32 {
	if requested != 0 {
		return requested
	}
	return defaultItems
}

// errDumpHistoryRolledBack reports that the chain rolled back under the
// iterator. A rollback after the page holds blocks leaves blocks of an
// abandoned fork in it. A rollback before the first block leaves the iterator
// resuming after the rollback point, which lies below the start block the
// request named, so that page would begin before its start_token.
var errDumpHistoryRolledBack = errors.New(
	"chain rolled back while collecting history page",
)

// collectDumpHistoryPage reads up to maxItems forward blocks from the iterator
// using non-blocking Next. A rollback marker fails the page with
// errDumpHistoryRolledBack wherever it falls. next is the first block
// after the page, the one the following page starts at, and nil when the page
// reaches the tip: a full page peeks one more forward block for it without
// including that block in out. Pass requested maxItems and defaultItems; unset
// (0) is resolved via effectiveDumpHistoryMaxItems.
//
// Collection also stops once the serialized blocks reach maxBytes. A block that
// would cross the budget is left out and becomes next, so the page never
// exceeds the budget, except that a first block larger than maxBytes is still
// returned: the continuation token must advance. timestamp supplies each
// block's ms timestamp.
func collectDumpHistoryPage(
	version wireVersion,
	ctx context.Context,
	iter dumpHistoryIterator,
	maxItems uint32,
	defaultItems uint32,
	maxBytes int,
	timestamp func(slot uint64, hash []byte) (uint64, error),
) (out []*sync.AnyChainBlock, next *models.Block, err error) {
	maxItems = effectiveDumpHistoryMaxItems(maxItems, defaultItems)
	if maxItems == 0 {
		return nil, nil, nil
	}
	pageBytes := 0
	for len(out) < int(maxItems) {
		block, err := nextDumpHistoryBlock(ctx, iter)
		if err != nil {
			return nil, nil, err
		}
		if block == nil {
			return out, nil, nil
		}
		ts, err := timestamp(block.Slot, block.Hash)
		if err != nil {
			return nil, nil, err
		}
		acb, err := anyChainBlockFromModel(version, *block, ts)
		if err != nil {
			return nil, nil, err
		}
		pageBytes += proto.Size(acb)
		if len(out) > 0 && pageBytes > maxBytes {
			return out, block, nil
		}
		out = append(out, acb)
	}
	// Page full: peek for the block the next page starts at.
	next, err = nextDumpHistoryBlock(ctx, iter)
	if err != nil {
		return nil, nil, err
	}
	return out, next, nil
}

// nextDumpHistoryBlock returns the next forward block, or nil at the chain
// tip. A rollback marker is errDumpHistoryRolledBack.
func nextDumpHistoryBlock(
	ctx context.Context,
	iter dumpHistoryIterator,
) (*models.Block, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		res, err := iter.Next(false)
		if err != nil {
			if errors.Is(err, chain.ErrIteratorChainTip) {
				return nil, nil
			}
			return nil, err
		}
		if res != nil && res.Rollback {
			return nil, errDumpHistoryRolledBack
		}
		if res == nil {
			continue
		}
		block := res.Block
		return &block, nil
	}
}

// collectDumpHistoryPageConsistent collects one page against a single chain
// state. When a rollback lands it discards the page and collects again from a
// fresh iterator, which sees the chain as it is after the rollback and reports
// a start_token the rollback removed as not found. The retry is bounded by ctx.
// open returns the iterator and its release function.
func collectDumpHistoryPageConsistent(
	ctx context.Context,
	open func() (dumpHistoryIterator, func(), error),
	version wireVersion,
	maxItems uint32,
	defaultItems uint32,
	maxBytes int,
	timestamp func(slot uint64, hash []byte) (uint64, error),
) (out []*sync.AnyChainBlock, next *models.Block, err error) {
	for {
		iter, release, err := open()
		if err != nil {
			return nil, nil, err
		}
		out, next, err = collectDumpHistoryPage(
			version, ctx, iter, maxItems, defaultItems, maxBytes, timestamp,
		)
		release()
		if errors.Is(err, errDumpHistoryRolledBack) {
			continue
		}
		return out, next, err
	}
}
