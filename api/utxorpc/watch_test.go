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

package utxorpc

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/gouroboros/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
)

const watchTxRollbackPanicChild = "DINGO_WATCHTX_ROLLBACK_PANIC_CHILD"

type watchTxLedgerStateProbe struct {
	UtxorpcLedgerState
	blockByHash func([]byte) (models.Block, error)
}

func (p *watchTxLedgerStateProbe) BlockByHashIncludingRolledBack(
	_ context.Context,
	hash []byte,
) (models.Block, error) {
	return p.blockByHash(hash)
}

func findEmptyFixtureRun(
	t *testing.T,
	blocks []models.Block,
	runLength int,
) int {
	t.Helper()
	consecutive := 0
	for idx := 2; idx < len(blocks); idx++ {
		block, err := gledger.NewBlockFromCbor(
			blocks[idx].Type,
			blocks[idx].Cbor,
		)
		require.NoError(t, err)
		if len(block.Transactions()) == 0 {
			consecutive++
			if consecutive == runLength {
				return idx - runLength + 1
			}
		} else {
			consecutive = 0
		}
	}
	t.Fatalf("fixture has no run of %d empty blocks", runLength)
	return 0
}

func startWatchTxAt(
	t *testing.T,
	ctx context.Context,
	h *utxorpcConnectHarness,
	intersect models.Block,
) *connect.ServerStreamForClient[watch.WatchTxResponse] {
	t.Helper()
	client := watchconnect.NewWatchServiceClient(
		h.Client,
		h.Server.URL,
		connect.WithGRPC(),
	)
	stream, err := client.WatchTx(
		ctx,
		connect.NewRequest(&watch.WatchTxRequest{
			Intersect: []*watch.BlockRef{{
				Slot:   intersect.Slot,
				Hash:   append([]byte(nil), intersect.Hash...),
				Height: intersect.Number,
			}},
		}),
	)
	require.NoError(t, err)
	return stream
}

func requireWatchTxIdle(
	t *testing.T,
	stream *connect.ServerStreamForClient[watch.WatchTxResponse],
) {
	t.Helper()
	if !stream.Receive() {
		t.Fatalf("WatchTx stream ended: %v", stream.Err())
	}
	_, ok := stream.Msg().Action.(*watch.WatchTxResponse_Idle)
	require.True(t, ok, "expected Idle, got %T", stream.Msg().Action)
}

func TestConnect_WatchTx_InHistoryRollbackSkipsPersistedFetch(t *testing.T) {
	t.Parallel()

	scan := loadTestChainBlocksWithPeriodicTransactions(t, 80)
	start := findEmptyFixtureRun(t, scan, 2)
	blocks := scan[:start+2]
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		blocks: blocks,
	})

	var blockReads atomic.Int32
	h.U.config.LedgerState = &watchTxLedgerStateProbe{
		UtxorpcLedgerState: h.LS,
		blockByHash: func(hash []byte) (models.Block, error) {
			blockReads.Add(1)
			return h.LS.BlockByHash(context.Background(), hash)
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream := startWatchTxAt(t, ctx, h, blocks[start-1])
	requireWatchTxIdle(t, stream)
	requireWatchTxIdle(t, stream)

	rollbackPoint := ocommon.NewPoint(
		blocks[start].Slot,
		blocks[start].Hash,
	)
	require.NoError(
		t,
		h.LS.Chain().Rollback(context.Background(), rollbackPoint),
	)
	readded, err := gledger.NewBlockFromCbor(
		blocks[start+1].Type,
		blocks[start+1].Cbor,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		h.LS.Chain().AddBlock(context.Background(), readded, nil),
	)
	requireWatchTxIdle(t, stream)

	require.Never(
		t,
		func() bool { return blockReads.Load() != 0 },
		200*time.Millisecond,
		5*time.Millisecond,
		"an in-history rollback must not read persisted blocks",
	)
}

func requireFixtureWatchTxAppliedCount(t *testing.T, block models.Block) int {
	t.Helper()
	decoded, err := gledger.NewBlockFromCbor(block.Type, block.Cbor)
	require.NoError(t, err)
	applied, _, err := watchTxBuildForwardMessagesForTransactions(
		wireV1Alpha,
		decoded.Transactions(), block.Slot, block.Number, block.Type,
		block.Hash, block.Cbor,
		func(gledger.Transaction) bool { return true },
		fixedBlockTimestamp,
	)
	require.NoError(t, err)
	require.NotEmpty(t, applied)
	return len(applied)
}

func requireWatchTxUndos(
	t *testing.T,
	stream *connect.ServerStreamForClient[watch.WatchTxResponse],
	count int,
) {
	t.Helper()
	for range count {
		require.True(
			t,
			stream.Receive(),
			"WatchTx stream ended: %v",
			stream.Err(),
		)
		_, ok := stream.Msg().Action.(*watch.WatchTxResponse_Undo)
		require.True(t, ok, "expected Undo, got %T", stream.Msg().Action)
	}
}

// fixedBlockTimestamp stands in for pointTimestamp where the containing
// block's timestamp is not under test.
func fixedBlockTimestamp(uint64, []byte) (uint64, error) {
	return 1, nil
}

// requireWatchTxContainingBlock asserts that got identifies want: its native
// bytes, a parsed header and the block's ms timestamp, without a parsed body.
func requireWatchTxContainingBlock(
	t *testing.T,
	got *watch.AnyChainBlock,
	want models.Block,
) {
	t.Helper()
	require.NotNil(t, got, "transaction carries no containing block")
	require.NotEmpty(t, want.Cbor)
	requireNativeBlockEnvelope(t, want, got.GetNativeBytes())
	header := got.GetCardano().GetHeader()
	require.NotNil(t, header, "containing block has no header")
	require.Equal(t, want.Slot, header.GetSlot())
	require.Equal(t, want.Hash, header.GetHash())
	require.Equal(t, want.Number, header.GetHeight())
	require.Equal(
		t,
		previewSlotMillis(t, want.Slot),
		got.GetCardano().GetTimestamp(),
		"containing block timestamp",
	)
	require.Nil(t, got.GetCardano().GetBody())
}

func requireWatchTxUndosFromBlock(
	t *testing.T,
	stream *connect.ServerStreamForClient[watch.WatchTxResponse],
	count int,
	want models.Block,
) {
	t.Helper()
	for range count {
		require.True(
			t,
			stream.Receive(),
			"WatchTx stream ended: %v",
			stream.Err(),
		)
		undo := stream.Msg().GetUndo()
		require.NotNil(t, undo, "expected Undo, got %T", stream.Msg().Action)
		requireWatchTxContainingBlock(t, undo.GetBlock(), want)
	}
}

// An Apply carries the block that confirmed the transaction, and the Undo
// that a rollback replays from the stream's retained history carries the
// same block.
func TestConnect_WatchTx_ApplyAndUndoCarryContainingBlock(t *testing.T) {
	t.Parallel()
	env := newBetaTestEnv(t)
	ctx := betaCtx(t)
	stored, err := env.h.LS.BlockByHash(ctx, env.blocks[1].Hash)
	require.NoError(t, err)
	require.Equal(t, env.blocks[1].Cbor, stored.Cbor)

	cli := watchconnect.NewWatchServiceClient(
		env.h.Client, env.url, connect.WithGRPC(),
	)
	stream, err := cli.WatchTx(
		ctx,
		connect.NewRequest(&watch.WatchTxRequest{
			Intersect: []*watch.BlockRef{{
				Slot:   env.blocks[0].Slot,
				Hash:   env.blocks[0].Hash,
				Height: env.blocks[0].Number,
			}},
		}),
	)
	require.NoError(t, err)
	require.True(t, stream.Receive(), "WatchTx stream ended: %v", stream.Err())
	apply := stream.Msg().GetApply()
	require.NotNil(t, apply, "expected Apply, got %T", stream.Msg().Action)
	require.Equal(
		t,
		env.richTx.Hash().Bytes(),
		apply.GetCardano().GetHash(),
	)
	requireWatchTxContainingBlock(t, apply.GetBlock(), stored)

	require.NoError(t, env.h.LS.Chain().Rollback(ctx, ocommon.NewPoint(
		env.blocks[0].Slot,
		env.blocks[0].Hash,
	)))
	requireWatchTxUndosFromBlock(t, stream, 1, stored)
}

func TestConnect_WatchTx_SequentialDeepRollbacksRetainCursor(t *testing.T) {
	t.Parallel()

	scan := loadTestChainBlocksWithPeriodicTransactions(t, 80)
	start := findEmptyFixtureRun(t, scan, 4)
	require.GreaterOrEqual(t, start, 3)
	blocks := scan[:start+1]
	txPayload := scan[start-1]
	undoCount := requireFixtureWatchTxAppliedCount(t, txPayload)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		blocks: blocks,
	})

	// Reuse one known-convertible transaction payload for two persisted block
	// identities. The wrapper preserves each requested block's hash, previous
	// hash, slot, and number so this test isolates rollback traversal state
	// without changing the immutable fixture or the live chain.
	persistedWithTxPayload := func(block models.Block) models.Block {
		block.Type = txPayload.Type
		block.Cbor = txPayload.Cbor
		return block
	}
	h.U.config.LedgerState = &watchTxLedgerStateProbe{
		UtxorpcLedgerState: h.LS,
		blockByHash: func(hash []byte) (models.Block, error) {
			switch {
			case bytes.Equal(hash, blocks[start-1].Hash):
				return persistedWithTxPayload(blocks[start-1]), nil
			case bytes.Equal(hash, blocks[start-2].Hash):
				return persistedWithTxPayload(blocks[start-2]), nil
			default:
				return h.LS.BlockByHash(context.Background(), hash)
			}
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream := startWatchTxAt(t, ctx, h, blocks[start-1])
	requireWatchTxIdle(t, stream)

	require.NoError(
		t,
		h.LS.Chain().Rollback(context.Background(), ocommon.NewPoint(
			blocks[start-2].Slot,
			blocks[start-2].Hash,
		)),
	)
	// These undos are rebuilt from persisted blocks, not retained history.
	requireWatchTxUndosFromBlock(
		t, stream, undoCount, persistedWithTxPayload(blocks[start-1]),
	)

	require.NoError(
		t,
		h.LS.Chain().Rollback(context.Background(), ocommon.NewPoint(
			blocks[start-3].Slot,
			blocks[start-3].Hash,
		)),
	)
	readded, err := gledger.NewBlockFromCbor(
		blocks[start-2].Type,
		blocks[start-2].Cbor,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		h.LS.Chain().AddBlock(context.Background(), readded, nil),
	)
	requireWatchTxUndosFromBlock(
		t, stream, undoCount, persistedWithTxPayload(blocks[start-2]),
	)
	requireWatchTxIdle(t, stream)
}

func TestConnect_WatchTx_RollbackPanicBecomesStreamError(t *testing.T) {
	t.Parallel()

	if os.Getenv(watchTxRollbackPanicChild) == "1" {
		runWatchTxRollbackPanicChild(t)
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), watchTxRollbackPanicChild+"=1")
	output, err := cmd.CombinedOutput()
	require.NoError(
		t,
		err,
		"WatchTx rollback failure was not returned as a request error:\n%s",
		output,
	)
}

func runWatchTxRollbackPanicChild(t *testing.T) {
	scan := loadTestChainBlocksWithPeriodicTransactions(t, 80)
	childIdx := findEmptyFixtureRun(t, scan, 1)
	blocks := scan[:childIdx+1]
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		blocks: blocks,
	})
	h.U.config.LedgerState = &watchTxLedgerStateProbe{
		UtxorpcLedgerState: h.LS,
		blockByHash: func([]byte) (models.Block, error) {
			panic("rollback conversion probe")
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream := startWatchTxAt(t, ctx, h, blocks[childIdx-1])
	requireWatchTxIdle(t, stream)

	rollbackPoint := ocommon.NewPoint(
		blocks[childIdx-2].Slot,
		blocks[childIdx-2].Hash,
	)
	require.NoError(
		t,
		h.LS.Chain().Rollback(context.Background(), rollbackPoint),
	)
	require.False(t, stream.Receive())
	require.ErrorContains(
		t,
		stream.Err(),
		"WatchTx rollback block conversion failed",
	)
}

func TestWatchTxBuildRollbackMessages_EmitsUndoWhenPointNotFound(t *testing.T) {
	t.Parallel()
	history := []watchTxHistoryEntry{
		{
			point: ocommon.NewPoint(10, []byte{0xaa}),
			appliedTxs: []*watch.AnyChainTx{
				{Chain: &watch.AnyChainTx_Cardano{}},
			},
		},
	}
	out, found := watchTxBuildRollbackMessages(
		&history,
		ocommon.NewPoint(0, nil),
	)
	require.False(t, found)
	require.Len(t, out, 1)
	_, ok := out[0].Action.(*watch.WatchTxResponse_Undo)
	require.True(t, ok, "expected Undo action")
	require.Empty(t, history)
}

func TestWatchTxBuildMessages_IdleOnEmptyBlock(t *testing.T) {
	t.Parallel()
	blocks, err := testfixtures.GenerateConwayChain(1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	block := blocks[0]

	blk, err := ledger.NewBlockFromCbor(uint(block.Type()), block.Cbor())
	require.NoError(t, err)
	require.Empty(t, blk.Transactions())

	wantHash := append([]byte(nil), blk.Hash().Bytes()...)
	appliedTxs, out, err := watchTxBuildForwardMessagesForTransactions(
		wireV1Alpha,
		blk.Transactions(),
		blk.SlotNumber(),
		blk.BlockNumber(),
		uint(blk.Type()),
		blk.Hash().Bytes(),
		nil,
		func(ledger.Transaction) bool { return true },
		fixedBlockTimestamp,
	)
	require.NoError(t, err)
	require.Empty(t, appliedTxs)
	require.Len(t, out, 1)
	idle, ok := out[0].Action.(*watch.WatchTxResponse_Idle)
	require.True(t, ok, "expected Idle action")
	require.Equal(t, blk.SlotNumber(), idle.Idle.GetSlot())
	require.Equal(t, blk.BlockNumber(), idle.Idle.GetHeight())
	require.Equal(t, wantHash, idle.Idle.GetHash())
}

func TestWatchTxBuildMessages_IdleWhenNoPredicateMatch(t *testing.T) {
	t.Parallel()
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	block := blocks[0]
	blk, err := ledger.NewBlockFromCbor(uint(block.Type()), block.Cbor())
	require.NoError(t, err)
	require.NotEmpty(t, blk.Transactions())

	metaHash := append([]byte(nil), blk.Hash().Bytes()...)
	appliedTxs, out, err := watchTxBuildForwardMessagesForTransactions(
		wireV1Alpha,
		blk.Transactions(),
		blk.SlotNumber(),
		blk.BlockNumber(),
		uint(blk.Type()),
		metaHash,
		nil,
		func(ledger.Transaction) bool { return false },
		fixedBlockTimestamp,
	)
	require.NoError(t, err)
	require.Empty(t, appliedTxs)
	require.Len(t, out, 1)
	idle, ok := out[0].Action.(*watch.WatchTxResponse_Idle)
	require.True(t, ok)
	require.Equal(t, blk.SlotNumber(), idle.Idle.GetSlot())
	require.Equal(t, blk.BlockNumber(), idle.Idle.GetHeight())
	require.Equal(t, metaHash, idle.Idle.GetHash())
}

func TestWatchTxBuildMessages_ApplyWhenMatching(t *testing.T) {
	t.Parallel()
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	block := blocks[0]
	blk, err := ledger.NewBlockFromCbor(uint(block.Type()), block.Cbor())
	require.NoError(t, err)

	appliedTxs, out, err := watchTxBuildForwardMessagesForTransactions(
		wireV1Alpha,
		blk.Transactions(),
		blk.SlotNumber(),
		blk.BlockNumber(),
		uint(blk.Type()),
		blk.Hash().Bytes(),
		nil,
		func(ledger.Transaction) bool { return true },
		fixedBlockTimestamp,
	)
	require.NoError(t, err)
	require.Len(t, appliedTxs, len(blk.Transactions()))
	require.Len(t, out, len(blk.Transactions()))
	for _, resp := range out {
		_, ok := resp.Action.(*watch.WatchTxResponse_Apply)
		require.True(t, ok, "expected Apply for each transaction")
	}
}

// The containing block's timestamp is a plain uint64 whose zero asserts the
// Unix epoch, so a failed slot conversion fails the build instead of sending
// 0, and a block with no accepted transaction never converts its slot.
func TestWatchTxBuildMessages_TimestampErrorFailsBuild(t *testing.T) {
	t.Parallel()
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	block := blocks[0]
	blk, err := ledger.NewBlockFromCbor(uint(block.Type()), block.Cbor())
	require.NoError(t, err)
	require.NotEmpty(t, blk.Transactions())

	errSlotTime := errors.New("slot time unavailable")
	calls := 0
	failing := func(uint64, []byte) (uint64, error) {
		calls++
		return 0, errSlotTime
	}
	build := func(send bool) ([]*watch.WatchTxResponse, error) {
		_, out, err := watchTxBuildForwardMessagesForTransactions(
			wireV1Alpha,
			blk.Transactions(),
			blk.SlotNumber(),
			blk.BlockNumber(),
			uint(blk.Type()),
			blk.Hash().Bytes(),
			nil,
			func(ledger.Transaction) bool { return send },
			failing,
		)
		return out, err
	}

	out, err := build(false)
	require.NoError(t, err)
	require.Len(t, out, 1)
	require.Zero(t, calls)

	out, err = build(true)
	require.ErrorIs(t, err, errSlotTime)
	require.Nil(t, out)
	require.Equal(t, 1, calls)
}

func TestWatchTxBuildRollbackMessages_StopsAtRollbackPoint(t *testing.T) {
	t.Parallel()
	txA := &watch.AnyChainTx{Chain: &watch.AnyChainTx_Cardano{}}
	txB := &watch.AnyChainTx{Chain: &watch.AnyChainTx_Cardano{}}
	history := []watchTxHistoryEntry{
		{
			point:      ocommon.NewPoint(100, []byte{0x01}),
			appliedTxs: []*watch.AnyChainTx{txA},
		},
		{
			point:      ocommon.NewPoint(101, []byte{0x02}),
			appliedTxs: nil,
		},
		{
			point:      ocommon.NewPoint(102, []byte{0x03}),
			appliedTxs: []*watch.AnyChainTx{txB},
		},
	}

	out, found := watchTxBuildRollbackMessages(
		&history,
		ocommon.NewPoint(101, []byte{0x02}),
	)
	require.True(t, found)
	require.Len(t, out, 1)
	undo, ok := out[0].Action.(*watch.WatchTxResponse_Undo)
	require.True(t, ok)
	require.Equal(t, txB, undo.Undo)
	require.Len(t, history, 2)
	require.True(
		t,
		pointsEqual(
			history[len(history)-1].point,
			ocommon.NewPoint(101, []byte{0x02}),
		),
	)
}

func TestPointsEqual(t *testing.T) {
	t.Parallel()
	require.True(
		t,
		pointsEqual(
			ocommon.NewPoint(10, []byte{0xaa, 0xbb}),
			ocommon.NewPoint(10, []byte{0xaa, 0xbb}),
		),
	)
	require.False(
		t,
		pointsEqual(
			ocommon.NewPoint(10, []byte{0xaa, 0xbb}),
			ocommon.NewPoint(10, []byte{0xaa, 0xcc}),
		),
	)
	require.False(
		t,
		pointsEqual(
			ocommon.NewPoint(10, []byte{0xaa, 0xbb}),
			ocommon.NewPoint(11, []byte{0xaa, 0xbb}),
		),
	)
}

// securityParamProbe backs a rollback walk over a fixed block list and
// counts how many blocks the walk reads.
type securityParamProbe struct {
	UtxorpcLedgerState
	k      int
	byHash map[string]models.Block
	reads  int
}

func (p *securityParamProbe) SecurityParam() int { return p.k }

func (p *securityParamProbe) SlotToTime(uint64) (time.Time, error) {
	return time.Unix(1, 0), nil
}

func (p *securityParamProbe) BlockTransactions(
	_ context.Context,
	block models.Block,
) ([]gledger.Transaction, error) {
	decoded, err := block.Decode()
	if err != nil {
		return nil, err
	}
	return decoded.Transactions(), nil
}

func (p *securityParamProbe) BlockByHashIncludingRolledBack(
	_ context.Context,
	hash []byte,
) (models.Block, error) {
	p.reads++
	blk, ok := p.byHash[string(hash)]
	if !ok {
		return models.Block{}, models.ErrBlockNotFound
	}
	return blk, nil
}

func TestWatchTxRollbackWalkDepthIsSecurityParam(t *testing.T) {
	t.Parallel()

	const k = 3
	blocks := loadTestChainBlocks(t, 12)
	byHash := make(map[string]models.Block, len(blocks))
	for _, b := range blocks {
		byHash[string(b.Hash)] = b
	}
	tip := len(blocks) - 1
	pointAt := func(depth int) ocommon.Point {
		b := blocks[tip-depth]
		return ocommon.NewPoint(b.Slot, b.Hash)
	}
	for _, tc := range []struct {
		name      string
		depth     int
		wantErr   bool
		wantReads int
	}{
		{"one below the depth", k - 1, false, k},
		{"exactly the depth", k, false, k + 1},
		{"one past the depth", k + 1, true, k + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			probe := &securityParamProbe{k: k, byHash: byHash}
			s := &watchServiceServer{
				utxorpc: NewUtxorpc(UtxorpcConfig{LedgerState: probe}),
			}

			_, err := s.watchTxFetchRollbackUndoFromBlocks(
				context.Background(),
				blocks[tip].Hash,
				pointAt(tc.depth),
				func([]gledger.Transaction) func(gledger.Transaction) bool {
					return func(gledger.Transaction) bool { return true }
				},
			)

			if tc.wantErr {
				require.ErrorContains(t, err, "rollback fetch exceeded")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantReads, probe.reads)
		})
	}
}

// Regression test for #5412: trimming the undo history must not leave the
// evicted entries reachable through the slice's backing array, or their
// transaction graphs stay in memory for as long as the stream is open.
func TestWatchTxTrimHistory_ClearsEvictedEntries(t *testing.T) {
	t.Parallel()
	// Build four entries, each holding one transaction.
	history := make([]watchTxHistoryEntry, 0, 4)
	for i := range 4 {
		history = append(history, watchTxHistoryEntry{
			point: ocommon.NewPoint(uint64(i), []byte{byte(i)}),
			appliedTxs: []*watch.AnyChainTx{
				{Chain: &watch.AnyChainTx_Cardano{}},
			},
		})
	}
	// Keep a view of the whole backing array so we can inspect the slots
	// that fall outside the trimmed slice.
	backing := history[:cap(history)]

	history = watchTxTrimHistory(history, 2)

	// The two newest entries survive, oldest first.
	require.Len(t, history, 2)
	require.Equal(t, uint64(2), history[0].point.Slot)
	require.Equal(t, uint64(3), history[1].point.Slot)
	// Every slot past the survivors must be zeroed, not just hidden.
	for i := len(history); i < len(backing); i++ {
		require.Nil(t, backing[i].appliedTxs, "slot %d still reachable", i)
		require.Nil(t, backing[i].point.Hash, "slot %d still reachable", i)
	}
}

// Regression test for #5412: entries removed by a rollback must be cleared
// too, since the popped slot stays in the backing array until overwritten.
func TestWatchTxBuildRollbackMessages_ClearsPoppedEntries(t *testing.T) {
	t.Parallel()
	// Slot 1 is the rollback target; slot 2 carries a transaction and will
	// be popped.
	history := []watchTxHistoryEntry{
		{
			point: ocommon.NewPoint(1, []byte{0x01}),
		},
		{
			point: ocommon.NewPoint(2, []byte{0x02}),
			appliedTxs: []*watch.AnyChainTx{
				{Chain: &watch.AnyChainTx_Cardano{}},
			},
		},
	}
	// Keep the original slice header to look at the popped slot afterwards.
	backing := history
	_, found := watchTxBuildRollbackMessages(
		&history,
		ocommon.NewPoint(1, []byte{0x01}),
	)
	require.True(t, found)
	require.Len(t, history, 1)
	// The popped slot must hold no transactions and no point.
	require.Nil(t, backing[1].appliedTxs)
	require.Nil(t, backing[1].point.Hash)
}

// Regression test for #5411: a transaction the caller's predicate rejects must
// not be converted to the UTxO RPC form. Conversion is not directly
// observable, so the test compares allocations: a rejecting predicate must
// allocate less than an accepting one on the same block.
//
// Not t.Parallel: testing.AllocsPerRun takes a process-wide measurement.
func TestWatchTxBuildMessages_SkipsConversionWhenPredicateRejects(
	t *testing.T,
) {
	// A one-block chain whose block carries transactions.
	blocks, err := testfixtures.GenerateConwayChainWithTransactions(1)
	require.NoError(t, err)
	require.Len(t, blocks, 1)
	block := blocks[0]
	blk, err := ledger.NewBlockFromCbor(uint(block.Type()), block.Cbor())
	require.NoError(t, err)
	txs := blk.Transactions()
	require.NotEmpty(t, txs)

	// build returns a function that processes the block's transactions with a
	// predicate that accepts or rejects every one of them.
	build := func(send bool) func() {
		return func() {
			_, _, err := watchTxBuildForwardMessagesForTransactions(
				wireV1Alpha,
				txs,
				blk.SlotNumber(),
				blk.BlockNumber(),
				uint(blk.Type()),
				blk.Hash().Bytes(),
				nil,
				func(ledger.Transaction) bool { return send },
				fixedBlockTimestamp,
			)
			require.NoError(t, err)
		}
	}
	rejected := testing.AllocsPerRun(20, build(false))
	accepted := testing.AllocsPerRun(20, build(true))
	// The transactions are already decoded, so the only difference between
	// the runs is converting them to the UTxO RPC form.
	require.Less(t, rejected, accepted)
}
