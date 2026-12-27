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
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

const (
	// blockRangeLength is the number of block numbers one range root covers.
	blockRangeLength = 15
	// blockRangeBatch is the number of ranges computed per read transaction.
	blockRangeBatch = 1000
)

// errBlockRangeOffChain reports that the stored range a computation extends
// left the chain after it was checked.
var errBlockRangeOffChain = errors.New("block range left the chain")

// TransactionsRoot returns the Merkle root a Cardano transactions round
// certifies for the blocks up to latestBlock, which must end a block range.
//
// The root of every range is stored with the hash of its last block. Each call
// first discards the ranges a rollback removed from the chain, then computes
// the missing ones from the stored blocks, at most maxRanges of them before
// returning ErrBackfillInProgress.
func TransactionsRoot(
	ctx context.Context,
	db *database.Database,
	latestBlock uint64,
	maxRanges int,
) (string, error) {
	if (latestBlock+1)%blockRangeLength != 0 {
		return "", fmt.Errorf(
			"block %d does not end a block range",
			latestBlock,
		)
	}
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		last, err := db.LastMithrilBlockRange()
		if err != nil {
			return "", err
		}
		next := uint64(0)
		if last != nil {
			// A range computed now would extend this one, so it is checked
			// again in that computation's transaction.
			onChain, err := blockRangeOnChain(ctx, db, last)
			if err != nil {
				return "", err
			}
			if !onChain {
				if err := db.DeleteMithrilBlockRange(last.Start); err != nil {
					return "", err
				}
				continue
			}
			next = last.Start + blockRangeLength
		}
		if next > latestBlock {
			break
		}
		if maxRanges <= 0 {
			return "", ErrBackfillInProgress
		}
		count := min(
			(latestBlock+1-next)/blockRangeLength,
			uint64(min(maxRanges, blockRangeBatch)), // #nosec G115 -- positive
		)
		ranges, err := computeBlockRanges(ctx, db, last, next, count)
		if errors.Is(err, errBlockRangeOffChain) {
			continue
		}
		if err != nil {
			return "", err
		}
		if err := db.AddMithrilBlockRanges(ranges); err != nil {
			return "", err
		}
		maxRanges -= len(ranges)
	}
	ranges, err := db.MithrilBlockRanges(latestBlock)
	if err != nil {
		return "", err
	}
	// Each leaf binds a range's bounds to its root.
	leaves := make([][]byte, len(ranges))
	for i, r := range ranges {
		key := fmt.Sprintf("%d-%d", r.Start, r.Start+blockRangeLength)
		leaves[i] = blake2sPair([]byte(key), r.Root)
	}
	root, err := computeMMRRoot(leaves)
	if err != nil {
		return "", fmt.Errorf("transactions merkle root: %w", err)
	}
	return hex.EncodeToString(root), nil
}

// blockRangeOnChain reports whether the range's last block is still the last
// block of its range. Block hashes commit to their predecessors, so it also
// vouches for every range before it.
func blockRangeOnChain(
	ctx context.Context,
	db *database.Database,
	r *database.MithrilBlockRange,
) (bool, error) {
	var onChain bool
	txn := db.BlobTxn(false)
	err := txn.Do(func(txn *database.Txn) error {
		bound, err := database.ResolveBlockNumberBoundTxn(txn)
		if err != nil {
			return err
		}
		onChain, err = blockRangeOnChainTxn(ctx, txn, bound, r)
		return err
	})
	return onChain, err
}

// blockRangeOnChainTxn reports whether the range's last block is the last
// block of its range on the chain txn reads.
func blockRangeOnChainTxn(
	ctx context.Context,
	txn *database.Txn,
	bound database.BlockNumberBound,
	r *database.MithrilBlockRange,
) (bool, error) {
	end := r.Start + blockRangeLength - 1
	if !bound.Resolved || bound.HighestNumber < end {
		return false, nil
	}
	block, err := database.BlockNumberBoundaryTxn(ctx, txn, end, bound, false)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return bytes.Equal(block.Hash, r.EndHash), nil
}

// computeBlockRanges reads count ranges of blocks starting at block number
// start, which follow the stored range prev, or begin the chain when prev is
// nil. It returns errBlockRangeOffChain when prev is no longer on the chain it
// reads, so ranges of two chains are never stored together.
func computeBlockRanges(
	ctx context.Context,
	db *database.Database,
	prev *database.MithrilBlockRange,
	start, count uint64,
) ([]database.MithrilBlockRange, error) {
	ret := make([]database.MithrilBlockRange, 0, count)
	txn := db.BlobTxn(false)
	err := txn.Do(func(txn *database.Txn) error {
		bound, err := database.ResolveBlockNumberBoundTxn(txn)
		if err != nil {
			return err
		}
		if prev != nil {
			onChain, err := blockRangeOnChainTxn(ctx, txn, bound, prev)
			if err != nil {
				return err
			}
			if !onChain {
				return errBlockRangeOffChain
			}
		}
		if !bound.Resolved ||
			bound.HighestNumber < start+count*blockRangeLength-1 {
			return fmt.Errorf(
				"chain ends before block %d", start+count*blockRangeLength-1,
			)
		}
		block, err := database.BlockNumberBoundaryTxn(
			ctx, txn, start, bound, true,
		)
		if err != nil {
			return fmt.Errorf("find block %d: %w", start, err)
		}
		// A chain's first block is numbered 0 or 1.
		if block.Number != start && (start != 0 || block.Number != 1) {
			return fmt.Errorf(
				"%w: block %d is missing, the next stored is %d",
				ErrSignedDataUnavailable, start, block.Number,
			)
		}
		var (
			leaves  [][]byte
			endHash []byte
			number  = block.Number
		)
		rangeStart := start
		finish := func() error {
			r := database.MithrilBlockRange{Start: rangeStart, EndHash: endHash}
			if len(leaves) > 0 {
				if r.Root, err = computeMMRRoot(leaves); err != nil {
					return err
				}
			}
			ret = append(ret, r)
			leaves = leaves[:0]
			rangeStart += blockRangeLength
			return nil
		}
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			// A Byron epoch boundary block repeats its predecessor's number.
			if block.Number > number+1 {
				return fmt.Errorf(
					"%w: block %d is followed by block %d",
					ErrSignedDataUnavailable, number, block.Number,
				)
			}
			number = block.Number
			if number >= rangeStart+blockRangeLength {
				if err := finish(); err != nil {
					return err
				}
				if uint64(len(ret)) == count {
					return nil
				}
			}
			hashes, err := blockTransactionHashes(block)
			if err != nil {
				return err
			}
			leaves = append(leaves, hashes...)
			endHash = block.Hash
			next, err := db.BlockAtOrAfterIndex(block.ID+1, txn)
			if errors.Is(err, models.ErrBlockNotFound) {
				// The chain ends with the last block of the last range.
				return finish()
			}
			if err != nil {
				return fmt.Errorf("read block after %d: %w", number, err)
			}
			block = next
		}
	})
	if errors.Is(err, types.ErrHistoryExpired) {
		err = fmt.Errorf("%w: %w", ErrSignedDataUnavailable, err)
	}
	return ret, err
}

// blockTransactionHashes returns the hex hashes of the block's transactions,
// sorted, as the leaves of its range.
func blockTransactionHashes(block models.Block) ([][]byte, error) {
	decoded, err := block.Decode()
	if err != nil {
		return nil, fmt.Errorf("decode block %d: %w", block.Number, err)
	}
	txs := decoded.Transactions()
	ret := make([][]byte, len(txs))
	for i, tx := range txs {
		ret[i] = []byte(tx.Hash().String())
	}
	slices.SortFunc(ret, bytes.Compare)
	return ret, nil
}
