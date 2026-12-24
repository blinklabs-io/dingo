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
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type fakeDumpHistoryIter struct {
	queue []*chain.ChainIteratorResult
	idx   int
}

func (f *fakeDumpHistoryIter) Next(
	blocking bool,
) (*chain.ChainIteratorResult, error) {
	if f.idx >= len(f.queue) {
		return nil, chain.ErrIteratorChainTip
	}
	r := f.queue[f.idx]
	f.idx++
	return r, nil
}

// noBlockTimestamp stands in for the slot-time conversion where a test reads
// only the page shape.
func noBlockTimestamp(uint64, []byte) (uint64, error) {
	return 0, nil
}

func loadTestChainBlocks(t *testing.T, n int) []models.Block {
	t.Helper()
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(n)
	require.NoError(t, err)
	return modelBlocksFromLedgerBlocks(blocks)
}

func loadTestChainBlocksWithPeriodicTransactions(
	t *testing.T,
	n int,
) []models.Block {
	t.Helper()
	blocks, err := testfixtures.GenerateConwayChainWithPeriodicTransactions(
		n,
		4,
	)
	require.NoError(t, err)
	return modelBlocksFromLedgerBlocks(blocks)
}

func modelBlocksFromLedgerBlocks(blocks []gledger.Block) []models.Block {
	out := make([]models.Block, 0, len(blocks))
	for _, block := range blocks {
		out = append(out, models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		})
	}
	return out
}

func TestCollectDumpHistoryPage_FullPageHasNextToken(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 4)
	queue := make([]*chain.ChainIteratorResult, len(blocks))
	for i := range blocks {
		b := blocks[i]
		bc := b
		queue[i] = &chain.ChainIteratorResult{
			Point: ocommon.NewPoint(b.Slot, b.Hash),
			Block: bc,
		}
	}
	ctx := context.Background()
	out, next, err := collectDumpHistoryPage(
		wireV1Alpha,
		ctx,
		&fakeDumpHistoryIter{queue: queue},
		2,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Len(t, out, 2)
	// The token names the first block of the next page.
	require.NotNil(t, next)
	require.Equal(t, blocks[2].Slot, next.Slot)
	u := NewUtxorpc(UtxorpcConfig{LedgerState: &followTipTimestampLedger{}})
	ref, err := u.syncBlockRefFromModel(*next)
	require.NoError(t, err)
	require.Equal(t, blocks[2].Slot, ref.GetSlot())
	require.Equal(t, blocks[2].Hash, ref.GetHash())
	require.Equal(t, blocks[2].Number, ref.GetHeight())
}

func TestCollectDumpHistoryPage_PartialPageNoNextToken(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 2)
	queue := make([]*chain.ChainIteratorResult, len(blocks))
	for i := range blocks {
		b := blocks[i]
		bc := b
		queue[i] = &chain.ChainIteratorResult{
			Point: ocommon.NewPoint(b.Slot, b.Hash),
			Block: bc,
		}
	}
	ctx := context.Background()
	out, next, err := collectDumpHistoryPage(
		wireV1Alpha,
		ctx,
		&fakeDumpHistoryIter{queue: queue},
		10,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Len(t, out, 2)
	require.Nil(t, next)
}

func TestEffectiveDumpHistoryMaxItems(t *testing.T) {
	t.Parallel()
	require.Equal(t, uint32(100), effectiveDumpHistoryMaxItems(100, 10_000))
	require.Equal(t, uint32(10_000), effectiveDumpHistoryMaxItems(0, 10_000))
	require.Equal(t, uint32(50), effectiveDumpHistoryMaxItems(0, 50))
	require.Equal(t, uint32(0), effectiveDumpHistoryMaxItems(0, 0))
}

func TestCollectDumpHistoryPage_MaxAllowedZeroReturnsEmpty(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 1)
	queue := []*chain.ChainIteratorResult{
		{
			Point: ocommon.NewPoint(blocks[0].Slot, blocks[0].Hash),
			Block: blocks[0],
		},
	}
	ctx := context.Background()
	out, next, err := collectDumpHistoryPage(
		wireV1Alpha,
		ctx,
		&fakeDumpHistoryIter{queue: queue},
		0,
		0,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Empty(t, out)
	require.Nil(t, next)
}

func TestCollectDumpHistoryPage_OmittedMaxItemsUsesMaxAllowed(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 1)
	queue := []*chain.ChainIteratorResult{
		{
			Point: ocommon.NewPoint(blocks[0].Slot, blocks[0].Hash),
			Block: blocks[0],
		},
	}
	ctx := context.Background()
	out, next, err := collectDumpHistoryPage(
		wireV1Alpha,
		ctx,
		&fakeDumpHistoryIter{queue: queue},
		0,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Nil(t, next)
}

// TestCollectDumpHistoryPage_RollbackBeforeFirstBlockFailsThePage pins that a
// rollback marker seen before the first block is not skipped: the iterator
// resumes after the rollback point, below the block the request started at.
func TestCollectDumpHistoryPage_RollbackBeforeFirstBlockFailsThePage(
	t *testing.T,
) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 2)
	queue := []*chain.ChainIteratorResult{
		{
			Point:    ocommon.NewPoint(1, []byte{0x01}),
			Rollback: true,
		},
		{
			Point: ocommon.NewPoint(blocks[0].Slot, blocks[0].Hash),
			Block: blocks[0],
		},
		{
			Point: ocommon.NewPoint(blocks[1].Slot, blocks[1].Hash),
			Block: blocks[1],
		},
	}
	out, next, err := collectDumpHistoryPage(
		wireV1Alpha,
		context.Background(),
		&fakeDumpHistoryIter{queue: queue},
		2,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.ErrorIs(t, err, errDumpHistoryRolledBack)
	require.Empty(t, out)
	require.Nil(t, next)
}

// TestCollectDumpHistoryPageConsistent_RestartsAfterRollbackBeforeFirstBlock
// pins that a rollback below the start block, delivered before any block, makes
// the page start again from a fresh iterator: the page never begins with the
// block after the rollback point.
func TestCollectDumpHistoryPageConsistent_RestartsAfterRollbackBeforeFirstBlock(
	t *testing.T,
) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 3)
	// blocks[0] sits below the start block blocks[1].
	abandoned := &fakeDumpHistoryIter{queue: []*chain.ChainIteratorResult{
		{
			Point:    ocommon.NewPoint(blocks[0].Slot-1, []byte{0x01}),
			Rollback: true,
		},
		{Block: blocks[0]},
	}}
	fromStart := &fakeDumpHistoryIter{queue: []*chain.ChainIteratorResult{
		{Block: blocks[1]},
		{Block: blocks[2]},
	}}
	iters := []dumpHistoryIterator{abandoned, fromStart}
	opened, released := 0, 0
	out, next, err := collectDumpHistoryPageConsistent(
		context.Background(),
		func() (dumpHistoryIterator, func(), error) {
			iter := iters[opened]
			opened++
			return iter, func() { released++ }, nil
		},
		wireV1Alpha,
		2,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, out, 2)
	require.Equal(t, 2, opened)
	require.Equal(t, 2, released)
	require.Equal(
		t,
		blocks[1].Hash,
		out[0].GetCardano().GetHeader().GetHash(),
		"the page starts at the start block",
	)
}

func TestSyncBlockRefFromModel_CopiesHash(t *testing.T) {
	t.Parallel()
	b := models.Block{
		Slot:   5,
		Hash:   []byte{1, 2, 3},
		Number: 9,
	}
	u := NewUtxorpc(UtxorpcConfig{LedgerState: &followTipTimestampLedger{}})
	ref, err := u.syncBlockRefFromModel(b)
	require.NoError(t, err)
	b.Hash[0] = 0xff
	require.NotEmpty(t, ref.GetHash())
	require.Equal(t, byte(1), ref.GetHash()[0])
}

// TestCollectDumpHistoryPage_RollbackAfterBlocksFailsThePage pins that a
// rollback seen once the page holds a block is not skipped: the held blocks
// may belong to the abandoned fork.
func TestCollectDumpHistoryPage_RollbackAfterBlocksFailsThePage(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 3)
	rollback := &chain.ChainIteratorResult{
		Point:    ocommon.NewPoint(blocks[0].Slot, blocks[0].Hash),
		Rollback: true,
	}
	queue := []*chain.ChainIteratorResult{
		{Block: blocks[0]},
		rollback,
		{Block: blocks[1]},
	}
	for name, maxItems := range map[string]uint32{
		"while filling the page":       2,
		"while peeking the next token": 1,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, next, err := collectDumpHistoryPage(
				wireV1Alpha,
				context.Background(),
				&fakeDumpHistoryIter{queue: queue},
				maxItems,
				DefaultMaxHistoryItems,
				DefaultMaxHistoryBytes,
				noBlockTimestamp,
			)
			require.ErrorIs(t, err, errDumpHistoryRolledBack)
			require.Empty(t, out)
			require.Nil(t, next)
		})
	}
}

// TestCollectDumpHistoryPageConsistent_RestartsAfterRollback pins that a page
// interrupted by a rollback is rebuilt from a fresh iterator, so the response
// holds only blocks of the chain that survived and every iterator is
// released.
func TestCollectDumpHistoryPageConsistent_RestartsAfterRollback(t *testing.T) {
	t.Parallel()
	blocks := loadTestChainBlocks(t, 3)
	abandoned := &fakeDumpHistoryIter{queue: []*chain.ChainIteratorResult{
		{Block: blocks[0]},
		{
			Point:    ocommon.NewPoint(blocks[0].Slot, blocks[0].Hash),
			Rollback: true,
		},
		{Block: blocks[1]},
	}}
	surviving := &fakeDumpHistoryIter{queue: []*chain.ChainIteratorResult{
		{Block: blocks[2]},
	}}
	iters := []dumpHistoryIterator{abandoned, surviving}
	opened, released := 0, 0
	out, next, err := collectDumpHistoryPageConsistent(
		context.Background(),
		func() (dumpHistoryIterator, func(), error) {
			iter := iters[opened]
			opened++
			return iter, func() { released++ }, nil
		},
		wireV1Alpha,
		2,
		DefaultMaxHistoryItems,
		DefaultMaxHistoryBytes,
		noBlockTimestamp,
	)
	require.NoError(t, err)
	require.Nil(t, next)
	require.Len(t, out, 1)
	require.Equal(t, 2, opened)
	require.Equal(t, 2, released)
	require.Equal(
		t,
		blocks[2].Hash,
		out[0].GetCardano().GetHeader().GetHash(),
	)
}
