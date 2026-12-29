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
	"context"
	"fmt"
	gosync "sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
)

// laggingLedger has applied the chain only up to its tip while the primary
// chain holds every block after it, as while the ledger catches up, or for
// good once it rejected the block after its tip.
type laggingLedger struct {
	UtxorpcLedgerState
	mu  gosync.Mutex
	tip ochainsync.Tip
}

func (l *laggingLedger) Tip() ochainsync.Tip {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tip
}

func (l *laggingLedger) VisibleTip() ochainsync.Tip { return l.Tip() }

func (l *laggingLedger) SettledTip(context.Context) (ochainsync.Tip, error) {
	return l.Tip(), nil
}

func (l *laggingLedger) setTip(tip ochainsync.Tip) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tip = tip
}

// laggingHarness serves followTipReplayBlocks blocks from a ledger that has
// applied them up to blocks[applied].
func laggingHarness(
	t *testing.T,
	applied int,
) (*utxorpcConnectHarness, []models.Block, *laggingLedger) {
	t.Helper()
	blocks := loadTestChainBlocks(t, followTipReplayBlocks)
	var lagging *laggingLedger
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: followTipReplayBlocks,
		tune: func(cfg *UtxorpcConfig) {
			lagging = &laggingLedger{
				UtxorpcLedgerState: cfg.LedgerState,
				tip:                tipOf(blocks[applied]),
			}
			cfg.LedgerState = lagging
		},
	})
	return h, blocks, lagging
}

// FollowTip applies only blocks the ledger has applied, each with the applied
// tip, and holds the next until the ledger applies it. A block the ledger
// never applies, because it rejected it, is never sent.
func TestConnect_FollowTipHoldsBlocksTheLedgerHasNotApplied(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, lagging := laggingHarness(t, applied)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	stream := followTipFrom(t, ctx, h, blocks[0])
	msgs := make(chan *sync.FollowTipResponse, len(blocks))
	go func() {
		defer close(msgs)
		for stream.Receive() {
			msgs <- stream.Msg()
		}
	}()
	requireApply := func(want models.Block, tip models.Block) {
		t.Helper()
		msg := testutil.RequireReceive(t, msgs, testutil.AsyncWait,
			fmt.Sprintf("block %d", want.Number))
		require.NotNil(t, msg)
		header := msg.GetApply().GetCardano().GetHeader()
		require.NotNil(t, header, "block %d is not an apply", want.Number)
		require.Equal(t, want.Hash, header.GetHash())
		require.Equal(t, tip.Hash, msg.GetTip().GetHash())
		require.Equal(t, tip.Number, msg.GetTip().GetHeight())
	}
	for i := 1; i <= applied; i++ {
		requireApply(blocks[i], blocks[applied])
	}
	testutil.RequireNoReceive(t, msgs, 200*time.Millisecond,
		"a block the ledger has not applied must not be sent")

	last := blocks[len(blocks)-1]
	lagging.setTip(tipOf(last))
	for i := applied + 1; i < len(blocks); i++ {
		requireApply(blocks[i], last)
	}
}

// An intersect the ledger has not applied is not on its chain.
func TestConnect_FollowTipIntersectAboveAppliedTipIsNotFound(t *testing.T) {
	t.Parallel()
	h, blocks, _ := laggingHarness(t, 3)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	stream, err := client.FollowTip(
		t.Context(),
		connect.NewRequest(&sync.FollowTipRequest{
			Intersect: []*sync.BlockRef{{
				Slot: blocks[4].Slot, Hash: blocks[4].Hash,
			}},
		}),
	)
	require.NoError(t, err)
	require.False(t, stream.Receive())
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(stream.Err()))
}

// The opening reset reports the applied tip, never a block past it.
func TestConnect_FollowTipOpeningResetReportsAppliedTip(t *testing.T) {
	t.Parallel()
	const applied = 5
	h, blocks, _ := laggingHarness(t, applied)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	stream := followTipFrom(t, ctx, h, blocks[3])
	tip := stream.Msg().GetTip()
	require.NotNil(t, tip, "opening reset carries no tip")
	require.Equal(t, blocks[applied].Number, tip.GetHeight())
	require.Equal(t, blocks[applied].Hash, tip.GetHash())
}

// FetchBlock answers NOT_FOUND for a block the ledger has not applied, as
// cardano-node does for one it rejected.
func TestConnect_FetchBlockAboveAppliedTipIsNotFound(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, _ := laggingHarness(t, applied)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	fetch := func(b models.Block) (*connect.Response[sync.FetchBlockResponse], error) {
		return client.FetchBlock(t.Context(), connect.NewRequest(
			&sync.FetchBlockRequest{
				Ref: []*sync.BlockRef{{Slot: b.Slot, Hash: b.Hash}},
			},
		))
	}
	resp, err := fetch(blocks[applied])
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetBlock(), 1)
	_, err = fetch(blocks[applied+1])
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
}

// DumpHistory ends at the applied tip, with no token naming a block past it,
// and a start_token past it is not on the chain.
func TestConnect_DumpHistoryEndsAtAppliedTip(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, _ := laggingHarness(t, applied)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	dump := func(b models.Block) (*connect.Response[sync.DumpHistoryResponse], error) {
		return client.DumpHistory(t.Context(), connect.NewRequest(
			&sync.DumpHistoryRequest{
				StartToken: &sync.BlockRef{
					Slot: b.Slot, Hash: b.Hash, Height: b.Number,
				},
				MaxItems: 100,
			},
		))
	}
	resp, err := dump(blocks[0])
	require.NoError(t, err)
	require.Len(t, resp.Msg.GetBlock(), applied+1)
	require.Equal(t, blocks[applied].Hash,
		resp.Msg.GetBlock()[applied].GetCardano().GetHeader().GetHash())
	require.Nil(t, resp.Msg.GetNextToken())

	_, err = dump(blocks[applied+1])
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
}

// WatchTx watches only blocks the ledger has applied, as FollowTip serves
// them.
func TestConnect_WatchTxHoldsBlocksTheLedgerHasNotApplied(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, lagging := laggingHarness(t, applied)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := watchconnect.NewWatchServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	stream, err := client.WatchTx(ctx, connect.NewRequest(&watch.WatchTxRequest{
		Intersect: []*watch.BlockRef{
			{Slot: blocks[0].Slot, Hash: blocks[0].Hash},
		},
	}))
	require.NoError(t, err)
	slots := make(chan uint64, 4*len(blocks))
	go func() {
		defer close(slots)
		for stream.Receive() {
			if apply := stream.Msg().GetApply(); apply != nil {
				slots <- apply.GetBlock().GetCardano().GetHeader().GetSlot()
			}
		}
	}()
	// Each fixture block carries one transaction.
	for i := 1; i <= applied; i++ {
		slot := testutil.RequireReceive(t, slots, testutil.AsyncWait,
			fmt.Sprintf("block %d", i))
		require.Equal(t, blocks[i].Slot, slot)
	}
	testutil.RequireNoReceive(t, slots, 200*time.Millisecond,
		"a block the ledger has not applied must not be watched")

	lagging.setTip(tipOf(blocks[len(blocks)-1]))
	slot := testutil.RequireReceive(t, slots, testutil.AsyncWait,
		fmt.Sprintf("block %d", applied+1))
	require.Equal(t, blocks[applied+1].Slot, slot)
}

// A rollback that removes only the block FollowTip holds for the ledger
// undoes nothing the client was sent, so the stream sends nothing for it and
// goes on with the block that replaces it once the ledger applies that.
func TestConnect_FollowTipRollbackOfHeldBlockSendsNothing(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, lagging := laggingHarness(t, applied)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	stream := followTipFrom(t, ctx, h, blocks[0])
	msgs := make(chan *sync.FollowTipResponse, len(blocks))
	go func() {
		defer close(msgs)
		for stream.Receive() {
			msgs <- stream.Msg()
		}
	}()
	for i := 1; i <= applied; i++ {
		msg := testutil.RequireReceive(t, msgs, testutil.AsyncWait,
			fmt.Sprintf("block %d", i))
		require.Equal(t, blocks[i].Hash,
			msg.GetApply().GetCardano().GetHeader().GetHash())
	}
	testutil.RequireNoReceive(t, msgs, 200*time.Millisecond,
		"the held block must not be sent")

	require.NoError(t, h.LS.Chain().Rollback(t.Context(), ocommon.NewPoint(
		blocks[applied].Slot, blocks[applied].Hash,
	)))
	testutil.RequireNoReceive(t, msgs, 200*time.Millisecond,
		"a rollback of only the held block undoes nothing the client has")

	next := blocks[applied+1]
	decoded, err := gledger.NewBlockFromCbor(next.Type, next.Cbor)
	require.NoError(t, err)
	require.NoError(t, h.LS.Chain().AddBlock(t.Context(), decoded, nil))
	lagging.setTip(tipOf(next))
	msg := testutil.RequireReceive(t, msgs, testutil.AsyncWait,
		"the replacing block")
	require.NotNil(t, msg)
	require.Equal(
		t,
		next.Hash,
		msg.GetApply().GetCardano().GetHeader().GetHash(),
		"the stream goes on with an apply, not a reset or an undo",
	)
}

// FetchBlock answers NOT_FOUND for a block the chain rolled back, even one
// below the applied tip whose body is still stored.
func TestConnect_FetchBlockRolledBackBlockIsNotFound(t *testing.T) {
	t.Parallel()
	h, blocks, _ := laggingHarness(t, followTipReplayBlocks-1)
	require.NoError(t, h.LS.Chain().Rollback(t.Context(), ocommon.NewPoint(
		blocks[3].Slot, blocks[3].Hash,
	)))
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	_, err := client.FetchBlock(t.Context(), connect.NewRequest(
		&sync.FetchBlockRequest{
			Ref: []*sync.BlockRef{{Slot: blocks[5].Slot, Hash: blocks[5].Hash}},
		},
	))
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
}

// A WatchTx intersect the ledger has not applied is not on its chain.
func TestConnect_WatchTxIntersectAboveAppliedTipIsNotFound(t *testing.T) {
	t.Parallel()
	h, blocks, _ := laggingHarness(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := watchconnect.NewWatchServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	stream, err := client.WatchTx(ctx, connect.NewRequest(
		&watch.WatchTxRequest{
			Intersect: []*watch.BlockRef{{
				Slot: blocks[4].Slot, Hash: blocks[4].Hash,
			}},
		},
	))
	require.NoError(t, err)
	require.False(t, stream.Receive())
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(stream.Err()))
}

// A rollback that removes only the block WatchTx holds for the ledger undoes
// nothing the client was sent, so the stream sends nothing for it and goes on
// with the block that replaces it once the ledger applies that.
func TestConnect_WatchTxRollbackOfHeldBlockSendsNothing(t *testing.T) {
	t.Parallel()
	const applied = 3
	h, blocks, lagging := laggingHarness(t, applied)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := watchconnect.NewWatchServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	stream, err := client.WatchTx(ctx, connect.NewRequest(&watch.WatchTxRequest{
		Intersect: []*watch.BlockRef{
			{Slot: blocks[0].Slot, Hash: blocks[0].Hash},
		},
	}))
	require.NoError(t, err)
	msgs := make(chan *watch.WatchTxResponse, 4*len(blocks))
	go func() {
		defer close(msgs)
		for stream.Receive() {
			msgs <- stream.Msg()
		}
	}()
	for i := 1; i <= applied; i++ {
		msg := testutil.RequireReceive(t, msgs, testutil.AsyncWait,
			fmt.Sprintf("block %d", i))
		require.Equal(t, blocks[i].Slot,
			msg.GetApply().GetBlock().GetCardano().GetHeader().GetSlot())
	}
	testutil.RequireNoReceive(t, msgs, 200*time.Millisecond,
		"the held block must not be watched")

	require.NoError(t, h.LS.Chain().Rollback(t.Context(), ocommon.NewPoint(
		blocks[applied].Slot, blocks[applied].Hash,
	)))
	testutil.RequireNoReceive(t, msgs, 200*time.Millisecond,
		"a rollback of only the held block undoes nothing the client has")

	next := blocks[applied+1]
	decoded, err := gledger.NewBlockFromCbor(next.Type, next.Cbor)
	require.NoError(t, err)
	require.NoError(t, h.LS.Chain().AddBlock(t.Context(), decoded, nil))
	lagging.setTip(tipOf(next))
	msg := testutil.RequireReceive(t, msgs, testutil.AsyncWait,
		"the replacing block")
	require.NotNil(t, msg)
	require.Equal(t, next.Slot,
		msg.GetApply().GetBlock().GetCardano().GetHeader().GetSlot(),
		"the stream goes on with an apply, not an undo")
}
