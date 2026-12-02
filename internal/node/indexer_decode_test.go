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
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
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

// Offsets depend only on the block bytes, so a later block's offsets are
// computed while the writer is still on an earlier one. Serial decoding
// never reaches the second call while the first is in flight.
func TestIndexBlocksDecodesAheadOfWriter(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	bf.decodeWorkers = 2
	secondEntered := make(chan struct{})
	var once sync.Once
	var firstTimedOut atomic.Bool
	bf.computeOffsets = func(
		slot uint64,
		hash, blockCbor []byte,
		block gledger.Block,
	) (*database.BlockIngestionResult, error) {
		switch slot {
		case blocks[0].Slot:
			select {
			case <-secondEntered:
			case <-time.After(10 * time.Second):
				firstTimedOut.Store(true)
			}
		case blocks[1].Slot:
			once.Do(func() { close(secondEntered) })
		}
		return database.NewBlockIndexer(slot, hash).ComputeOffsets(
			blockCbor, block,
		)
	}
	require.NoError(
		t, indexDecodeTestBlocks(t.Context(), db, bf, blocks),
	)
	require.False(
		t, firstTimedOut.Load(),
		"block 1 offsets were not computed while block 0 was in flight",
	)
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

// A cancelled context ends the call with the context's error and leaves no
// decode worker running behind it.
func TestIndexBlocksCancellationStopsDecodeWorkers(t *testing.T) {
	t.Parallel()
	blocks := decodeTestBlocks(t, 4)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int64
	bf.computeOffsets = func(
		slot uint64,
		hash, blockCbor []byte,
		block gledger.Block,
	) (*database.BlockIngestionResult, error) {
		calls.Add(1)
		cancel()
		return database.NewBlockIndexer(slot, hash).ComputeOffsets(
			blockCbor, block,
		)
	}
	err := indexDecodeTestBlocks(ctx, db, bf, blocks)
	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled), "got %v", err)
	atReturn := calls.Load()
	runtime.Gosched()
	require.Equal(t, atReturn, calls.Load(), "worker ran after return")
}

// The decode workers stay within the decode budget of block bytes, and of
// the rows prepared from them, the writer has not taken, so a batch never
// holds more decoded blocks than fit in it. Holding block 0's offsets holds
// the writer at block 0 before its rows are prepared, so the budget is the
// window's block bytes and the rows of every block of it but the first. The
// window is wide enough for those rows to cover the next block, which the
// workers would claim if the rows held no budget.
func TestIndexBlocksBoundsDecodeLookahead(t *testing.T) {
	t.Parallel()
	const workers = 2
	const window = 8
	blocks := decodeTestBlocks(t, 3*window)
	db := newIndexerTestDB(t)
	bf := NewBackfill(db, nil, slog.Default())
	bf.SetDelegatorInactivityEnabled(false)
	bf.decodeWorkers = workers
	budget := 0
	for _, b := range blocks[:window] {
		budget += len(b.Cbor)
	}
	sizing := bf.decodeBlocks(t.Context(), blocks[:window], budget<<10)
	prepared := 0
	for i, b := range blocks[:window] {
		decoded, err := sizing.take(t.Context(), b)
		require.NoError(t, err)
		if i > 0 {
			prepared += decoded.preparedBytes
		}
	}
	sizing.Close()
	require.GreaterOrEqual(t, prepared, len(blocks[window].Cbor),
		"the window's prepared rows must cover the next block's bytes")
	budget += prepared
	release := make(chan struct{})
	// A failed assertion must not leave block 0's worker blocked.
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int64
	bf.computeOffsets = func(
		slot uint64,
		hash, blockCbor []byte,
		block gledger.Block,
	) (*database.BlockIngestionResult, error) {
		calls.Add(1)
		if slot == blocks[0].Slot {
			<-release
		}
		return database.NewBlockIndexer(slot, hash).ComputeOffsets(
			blockCbor, block,
		)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- db.Transaction(context.Background(), true).Do(
			func(txn *database.Txn) error {
				batch := bf.decodeBlocks(t.Context(), blocks, budget)
				defer batch.Close()
				return bf.IndexBlocks(t.Context(), txn, batch, blocks)
			},
		)
	}()
	require.Eventually(
		t, func() bool { return calls.Load() >= int64(window) },
		10*time.Second, time.Millisecond,
		"workers did not fill the decode window",
	)
	require.Never(
		t, func() bool { return calls.Load() > int64(window) },
		300*time.Millisecond, 5*time.Millisecond,
		"workers decoded past the budget while the writer was held",
	)
	unblock()
	require.NoError(t, <-errCh)
	require.Equal(
		t, int64(len(blocks)), calls.Load(),
		"the writer recomputed offsets the workers had computed",
	)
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
