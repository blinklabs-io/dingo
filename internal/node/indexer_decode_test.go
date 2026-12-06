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
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// decodeTestBlocks returns n consecutive blocks that each carry transactions.
func decodeTestBlocks(t *testing.T, n int) []models.Block {
	t.Helper()
	chain, err := testfixtures.GenerateConwayChainWithTransactions(n)
	require.NoError(t, err)
	require.Len(t, chain, n)
	blocks := make([]models.Block, n)
	for i, b := range chain {
		require.NotEmpty(t, b.Transactions(), "block %d needs transactions", i)
		blocks[i] = models.Block{
			Slot: b.SlotNumber(), Hash: b.Hash().Bytes(),
			PrevHash: b.PrevHash().Bytes(), Number: b.BlockNumber(),
			Cbor: b.Cbor(), Type: uint(b.Type()),
		}
	}
	return blocks
}

// indexPrepared prepares blocks and indexes them as one batch, as the writer
// does.
func indexPrepared(
	ctx context.Context,
	bf *Backfill,
	txn *database.Txn,
	blocks []models.Block,
) error {
	batch := bf.Prepare(ctx, blocks)
	defer batch.Close()
	return bf.IndexBlocks(ctx, txn, batch, blocks)
}

func indexDecodeTestBlocks(
	ctx context.Context,
	db *database.Database,
	bf *Backfill,
	blocks []models.Block,
) error {
	return db.Transaction(context.Background(), true).Do(
		func(txn *database.Txn) error {
			return indexPrepared(ctx, bf, txn, blocks)
		},
	)
}

// decodeWorkerGate pauses the first real worker at its context check just
// after claiming a block. The writer uses the original context.
type decodeWorkerGate struct {
	context.Context
	entered chan struct{}
	resume  chan struct{}
	claimed atomic.Bool
}

func newDecodeWorkerGate(ctx context.Context) *decodeWorkerGate {
	return &decodeWorkerGate{
		Context: ctx,
		entered: make(chan struct{}),
		resume:  make(chan struct{}),
	}
}

func (g *decodeWorkerGate) Err() error {
	if g.claimed.CompareAndSwap(false, true) {
		close(g.entered)
		<-g.resume
	}
	return g.Context.Err()
}

func decodeSignalReady(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func TestIndexBlocksDecodesAheadOfWriter(t *testing.T) {
	// Two native decode workers need four processors. GOMAXPROCS is
	// process-wide, so this test runs serially.
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	blocks := decodeTestBlocks(t, 4)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	synctest.Test(t, func(t *testing.T) {
		gate := newDecodeWorkerGate(t.Context())
		batch := bf.Prepare(gate, blocks)
		dec, ok := batch.(*blockDecoder)
		require.True(t, ok)
		defer dec.Close()
		unblock := sync.OnceFunc(func() { close(gate.resume) })
		defer unblock()
		testutil.RequireReceive(t, gate.entered, time.Second, "a worker claimed a block")
		synctest.Wait()

		// With two workers, the parked claim is among the first two
		// blocks. The other worker must be able to publish a later block
		// while the writer still cannot pass the parked claim.
		require.False(t, decodeSignalReady(dec.out[0].ready) && decodeSignalReady(dec.out[1].ready),
			"the gate must still hold an earlier block")
		require.True(t, decodeSignalReady(dec.out[2].ready),
			"a second worker must decode ahead of the held block")
		require.NoError(t, dec.out[2].offsetsErr)
		require.NotNil(t, dec.out[2].offsets)
		require.NotEmpty(t, dec.out[2].offsets.TxOffsets)
		unblock()

		require.NoError(t, db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error {
				return bf.IndexBlocks(t.Context(), txn, batch, blocks)
			},
		))
	})
}

// A block that fails to decode fails the call at that block, as the serial
// loop would, and carries the block's slot.
func TestIndexBlocksReportsDecodeErrorAtItsBlock(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	bad := 2
	blocks[bad].Cbor = blocks[bad].Cbor[:len(blocks[bad].Cbor)/2]
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	err := indexDecodeTestBlocks(t.Context(), db, bf, blocks)
	require.ErrorContains(
		t,
		err,
		fmt.Sprintf(
			"indexing block at slot %d: parsing block",
			blocks[bad].Slot,
		),
	)
}

// Cancellation must abort the writer and Close must join an already-claimed
// worker before returning to the caller.
func TestIndexBlocksCancellationStopsDecodeWorkers(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		gate := newDecodeWorkerGate(ctx)
		dec := bf.decodeBlocks(gate, blocks, defaultDecodeBytes)
		defer dec.Close()
		unblock := sync.OnceFunc(func() { close(gate.resume) })
		defer unblock()
		testutil.RequireReceive(t, gate.entered, time.Second, "a worker claimed a block")
		cancel()
		require.ErrorIs(t, db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error {
				return bf.IndexBlocks(ctx, txn, dec, blocks)
			},
		), context.Canceled)

		closed := make(chan struct{})
		go func() {
			dec.Close()
			close(closed)
		}()
		synctest.Wait()
		require.False(t, decodeSignalReady(closed),
			"Close returned before the claimed worker could finish")
		unblock()
		testutil.RequireReceive(t, closed, time.Second, "Close joined the worker")

		var skipped int
		for _, block := range dec.out {
			if decodeSignalReady(block.ready) && block.parsed == nil {
				require.NoError(t, block.err)
				skipped++
			}
		}
		require.Positive(t, skipped, "the canceled worker must skip decoding")
	})
}

// The decode workers stay within the decode budget of block bytes, and of
// the rows prepared from them, the writer has not taken, so a batch never
// holds more decoded blocks than fit in it. The gate holds one worker before
// its block is decoded, so the budget is the window's block bytes and the
// rows of every block of it but one. The window is wide enough for those
// rows to cover the next block, which the workers would claim if the rows
// held no budget.
func TestIndexBlocksBoundsDecodeLookahead(t *testing.T) {
	// Not t.Parallel: GOMAXPROCS is process-wide.
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	const window = 8
	blocks := decodeTestBlocks(t, 3*window)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)

	budget := 0
	for _, blk := range blocks[:window] {
		budget += len(blk.Cbor)
	}
	synctest.Test(t, func(t *testing.T) {
		sizing := bf.decodeBlocks(t.Context(), blocks[:window], budget<<10)
		prepared := 0
		for i, blk := range blocks[:window] {
			decoded, err := sizing.take(t.Context(), blk)
			require.NoError(t, err)
			if i > 0 {
				prepared += decoded.preparedBytes
			}
		}
		sizing.Close()
		require.GreaterOrEqual(t, prepared, len(blocks[window].Cbor),
			"the window's prepared rows must cover the next block's bytes")
		budget += prepared

		gate := newDecodeWorkerGate(t.Context())
		dec := bf.decodeBlocks(gate, blocks, budget)
		defer dec.Close()
		unblock := sync.OnceFunc(func() { close(gate.resume) })
		defer unblock()
		testutil.RequireReceive(t, gate.entered, time.Second, "a worker claimed a block")
		synctest.Wait()
		dec.mu.Lock()
		claimed, held := dec.claimed, dec.held
		dec.mu.Unlock()
		require.Equal(t, window, claimed, "workers claim only what the budget holds")
		require.LessOrEqual(t, held, budget, "held bytes stay within the budget")
		unblock()

		// Keep the same block identities and byte accounting at the
		// writer. Its raw-body copies are deliberately invalid so any
		// second decode or raw offset extraction fails while the real
		// workers still use their original canonical block bytes.
		writerBlocks := make([]models.Block, len(blocks))
		copy(writerBlocks, blocks)
		for i := range writerBlocks {
			writerBlocks[i].Cbor = make([]byte, len(blocks[i].Cbor))
			writerBlocks[i].Cbor[0] = 0xff
		}
		require.NoError(t, db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error {
				return bf.IndexBlocks(t.Context(), txn, dec, writerBlocks)
			},
		))
		require.Equal(t, len(blocks), dec.next)
		dec.mu.Lock()
		claimed, held = dec.claimed, dec.held
		dec.mu.Unlock()
		require.Equal(t, len(blocks), claimed, "every block went through the worker pool")
		require.Zero(t, held, "writer released the full budget")
	})
}

// The identities resolved ahead of a block belong to the call indexing it,
// whose accumulator keeps them: a call resolves its own blocks and none of
// the next call's, which resolves them again.
func TestIdentitiesAheadStopAtTheCallsBlocks(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	bf := NewBackfill(nil, nil, slog.Default())
	dec, ok := bf.Prepare(t.Context(), blocks).(*blockDecoder)
	require.True(t, ok)
	defer dec.Close()
	hashesOf := func(blocks []models.Block) [][]byte {
		var hashes [][]byte
		for _, b := range blocks {
			hashes = append(hashes, b.Hash)
		}
		return hashes
	}
	for _, call := range [][]models.Block{blocks[:2], blocks[2:]} {
		end := dec.next + len(call)
		var got [][]byte
		for _, blk := range call {
			if dec.next >= dec.resolved {
				_, resolved, err := dec.identitiesAhead(t.Context(), end)
				require.NoError(t, err)
				got = append(got, resolved...)
			}
			_, err := dec.take(t.Context(), blk)
			require.NoError(t, err)
		}
		require.Equal(t, hashesOf(call), got)
	}
}

// refreshEpochs keeps its list while the newest stored epoch is unchanged,
// appends the epochs a boundary adds, and drops the ones a rollback deletes.
func TestRefreshEpochsFollowsAppendAndRollback(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	seed := func(epoch, start uint64) {
		require.NoError(t, db.SetEpoch(
			start, epoch, nil, nil, nil, nil, 6, 1, 100, nil,
		))
	}
	refresh := func() {
		require.NoError(t, db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error { return bf.refreshEpochs(txn) },
		))
	}
	ids := func() []uint64 {
		out := make([]uint64, len(bf.epochs))
		for i, e := range bf.epochs {
			out[i] = e.EpochId
		}
		return out
	}

	seed(0, 0)
	seed(1, 100)
	refresh()
	require.Equal(t, []uint64{0, 1}, ids())

	// Unchanged newest epoch: the held slice is kept, not re-read.
	held := bf.epochs
	refresh()
	require.Equal(t, []uint64{0, 1}, ids())
	require.Same(t, &held[0], &bf.epochs[0])

	seed(2, 200)
	refresh()
	require.Equal(t, []uint64{0, 1, 2}, ids())

	require.NoError(t, db.DeleteEpochsAfterSlot(100, nil))
	refresh()
	require.Equal(t, []uint64{0, 1}, ids())

	// The deleted epoch is rewritten with different content under a new row.
	seed(2, 250)
	refresh()
	require.Equal(t, []uint64{0, 1, 2}, ids())
	require.Equal(t, uint64(250), bf.epochs[2].StartSlot)
}

// The decode workers prepare the rows of every transaction body a block
// applies, in order, so the writer does not derive them while it holds the
// write transaction.
func TestPrepareBuildsTransactionRowsAhead(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	dec, ok := bf.Prepare(t.Context(), blocks).(*blockDecoder)
	require.True(t, ok)
	defer dec.Close()
	for i, blk := range blocks {
		decoded, err := dec.take(t.Context(), blk)
		require.NoError(t, err)
		require.NoError(t, decoded.err)
		stored, err := storedTransactions(decoded.txs)
		require.NoError(t, err)
		var bodies int
		for _, st := range stored {
			bodies += len(st.levels)
		}
		require.NotZero(t, bodies)
		require.Len(t, decoded.prepared, bodies,
			"block %d: one prepared entry per body", i)
		for j, p := range decoded.prepared {
			require.NotNil(t, p, "block %d body %d was not prepared", i, j)
			require.Positive(t, p.EstimatedSizeBytes())
		}
	}
}
