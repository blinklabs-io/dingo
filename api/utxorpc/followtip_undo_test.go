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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

const followTipUndoBlocks = 8

func followTipUndoStream(
	t *testing.T,
	ctx context.Context,
	h *utxorpcConnectHarness,
	from models.Block,
	paths ...string,
) *connect.ServerStreamForClient[sync.FollowTipResponse] {
	t.Helper()
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	req := &sync.FollowTipRequest{
		Intersect: []*sync.BlockRef{{
			Slot: from.Slot,
			Hash: append([]byte(nil), from.Hash...),
		}},
	}
	if len(paths) > 0 {
		req.FieldMask = &fieldmaskpb.FieldMask{Paths: paths}
	}
	stream, err := client.FollowTip(ctx, connect.NewRequest(req))
	require.NoError(t, err)
	requireFollowTipOpeningReset(t, stream, from)
	return stream
}

func receiveFollowTip(
	t *testing.T,
	stream *connect.ServerStreamForClient[sync.FollowTipResponse],
) *sync.FollowTipResponse {
	t.Helper()
	require.True(t, stream.Receive(), "FollowTip ended: %v", stream.Err())
	return stream.Msg()
}

func requireFollowTipApply(
	t *testing.T,
	stream *connect.ServerStreamForClient[sync.FollowTipResponse],
	want models.Block,
) {
	t.Helper()
	msg := receiveFollowTip(t, stream)
	apply := msg.GetApply()
	require.NotNil(t, apply, "expected apply, got %T", msg.GetAction())
	header := apply.GetCardano().GetHeader()
	require.Equal(t, want.Slot, header.GetSlot())
	require.Equal(t, want.Hash, header.GetHash())
}

// requireFollowTipUndo checks the next message undoes want, carrying the
// same block payload an apply of it carries.
func requireFollowTipUndo(
	t *testing.T,
	stream *connect.ServerStreamForClient[sync.FollowTipResponse],
	want models.Block,
) *sync.AnyChainBlock {
	t.Helper()
	msg := receiveFollowTip(t, stream)
	undo := msg.GetUndo()
	require.NotNil(t, undo, "expected undo, got %T", msg.GetAction())
	header := undo.GetCardano().GetHeader()
	require.Equal(t, want.Slot, header.GetSlot())
	require.Equal(t, want.Hash, header.GetHash())
	require.Equal(t, want.Number, header.GetHeight())
	require.NotNil(t, msg.GetTip(), "undo carries no tip")
	return undo
}

func rollbackAndReadd(
	t *testing.T,
	h *utxorpcConnectHarness,
	to models.Block,
	readd ...models.Block,
) {
	t.Helper()
	require.NoError(t, h.LS.Chain().Rollback(
		t.Context(), ocommon.NewPoint(to.Slot, to.Hash),
	))
	for _, block := range readd {
		decoded, err := gledger.NewBlockFromCbor(block.Type, block.Cbor)
		require.NoError(t, err)
		require.NoError(t, h.LS.Chain().AddBlock(t.Context(), decoded, nil))
	}
}

// A rollback reaches the client as one undo per orphaned block, newest
// first, each carrying the block, and then the applies of the new chain.
func TestConnect_FollowTipRollbackSendsUndoPerOrphanedBlock(t *testing.T) {
	t.Parallel()

	for _, depth := range []int{1, 2} {
		t.Run(map[int]string{1: "one block", 2: "two blocks"}[depth],
			func(t *testing.T) {
				t.Parallel()
				blocks := loadTestChainBlocks(t, followTipUndoBlocks)
				h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
					blocks: blocks,
				})
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				last := len(blocks) - 1
				stream := followTipUndoStream(t, ctx, h, blocks[last-3])
				for i := last - 2; i <= last; i++ {
					requireFollowTipApply(t, stream, blocks[i])
				}

				fork := blocks[last-depth]
				rollbackAndReadd(t, h, fork, blocks[last-depth+1:]...)
				for i := last; i > last-depth; i-- {
					undo := requireFollowTipUndo(t, stream, blocks[i])
					requireNativeBlockEnvelope(
						t, blocks[i], undo.GetNativeBytes(),
					)
					require.NotNil(t, undo.GetCardano().GetBody())
				}
				for i := last - depth + 1; i <= last; i++ {
					requireFollowTipApply(t, stream, blocks[i])
				}
			})
	}
}

// The field mask trims an undo's block as it trims an apply's.
func TestConnect_FollowTipUndoHonoursFieldMask(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipUndoBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	last := len(blocks) - 1
	stream := followTipUndoStream(
		t, ctx, h, blocks[last-1], "cardano.header",
	)
	requireFollowTipApply(t, stream, blocks[last])

	rollbackAndReadd(t, h, blocks[last-1])
	undo := requireFollowTipUndo(t, stream, blocks[last])
	require.Empty(t, undo.GetNativeBytes())
	require.Nil(t, undo.GetCardano().GetBody())
}

// An orphaned block that can no longer be read turns the rollback into a
// single reset to the fork point, with no partial undo before it.
func TestConnect_FollowTipUnavailableOrphanResets(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipUndoBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	last := len(blocks) - 1
	h.U.config.LedgerState = &watchTxLedgerStateProbe{
		UtxorpcLedgerState: h.LS,
		blockByHash: func(hash []byte) (models.Block, error) {
			if string(hash) == string(blocks[last-1].Hash) {
				return models.Block{}, models.ErrBlockNotFound
			}
			return h.LS.BlockByHashIncludingRolledBack(
				context.Background(), hash,
			)
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	stream := followTipUndoStream(t, ctx, h, blocks[last-3])
	for i := last - 2; i <= last; i++ {
		requireFollowTipApply(t, stream, blocks[i])
	}

	rollbackAndReadd(t, h, blocks[last-2], blocks[last-1])
	msg := receiveFollowTip(t, stream)
	reset := msg.GetReset_()
	require.NotNil(t, reset, "expected reset, got %T", msg.GetAction())
	require.Equal(t, blocks[last-2].Hash, reset.GetHash())
	requireFollowTipApply(t, stream, blocks[last-1])
}

// The rollback point's own block is never read: a point whose body has
// expired still has its orphaned blocks undone.
func TestConnect_FollowTipUndoesWithExpiredRollbackPoint(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipUndoBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	last := len(blocks) - 1
	h.U.config.LedgerState = &watchTxLedgerStateProbe{
		UtxorpcLedgerState: h.LS,
		blockByHash: func(hash []byte) (models.Block, error) {
			if string(hash) == string(blocks[last-1].Hash) {
				return models.Block{}, types.ErrHistoryExpired
			}
			return h.LS.BlockByHashIncludingRolledBack(
				context.Background(), hash,
			)
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	stream := followTipUndoStream(t, ctx, h, blocks[last-2])
	requireFollowTipApply(t, stream, blocks[last-1])
	requireFollowTipApply(t, stream, blocks[last])

	rollbackAndReadd(t, h, blocks[last-1], blocks[last])
	requireFollowTipUndo(t, stream, blocks[last])
	requireFollowTipApply(t, stream, blocks[last])
}

// switchingChainLedger holds ForkSwitchPrimaryChainTip, once switching is
// set, until installed is closed, as the ledger does while a fork switch has
// rewound the chain to the fork's ancestor and not yet added the fork's
// blocks.
type switchingChainLedger struct {
	UtxorpcLedgerState
	switching atomic.Bool
	installed <-chan struct{}
}

func (l *switchingChainLedger) ForkSwitchPrimaryChainTip(
	ctx context.Context,
) (ochainsync.Tip, error) {
	if l.switching.Load() {
		select {
		case <-l.installed:
		case <-ctx.Done():
			return ochainsync.Tip{}, ctx.Err()
		}
	}
	return l.UtxorpcLedgerState.ForkSwitchPrimaryChainTip(ctx)
}

// An undo waits for the fork switch to put the fork's blocks on the chain, and
// reports the chain's tip after the switch, not the ancestor between.
func TestConnect_FollowTipUndoWaitsForForkSwitch(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipUndoBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	installed := make(chan struct{})
	switching := &switchingChainLedger{
		UtxorpcLedgerState: h.LS,
		installed:          installed,
	}
	h.U.config.LedgerState = switching
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	last := len(blocks) - 1
	stream := followTipUndoStream(t, ctx, h, blocks[last-1])
	requireFollowTipApply(t, stream, blocks[last])

	switching.switching.Store(true)
	require.NoError(t, h.LS.Chain().Rollback(
		t.Context(), ocommon.NewPoint(blocks[last-1].Slot, blocks[last-1].Hash),
	))
	received := make(chan *sync.FollowTipResponse, 1)
	go func() {
		if stream.Receive() {
			received <- stream.Msg()
		}
		close(received)
	}()
	testutil.RequireNoReceive(t, received, 200*time.Millisecond,
		"the undo must wait for the fork's blocks to join the chain")

	decoded, err := gledger.NewBlockFromCbor(
		blocks[last].Type, blocks[last].Cbor,
	)
	require.NoError(t, err)
	require.NoError(t, h.LS.Chain().AddBlock(t.Context(), decoded, nil))
	close(installed)
	msg := testutil.RequireReceive(t, received, testutil.AsyncWait,
		"the undo must follow the switch")
	require.NotNil(t, msg)
	require.NotNil(t, msg.GetUndo())
	require.Equal(t, blocks[last].Hash, msg.GetTip().GetHash(),
		"the undo must carry the tip after the switch")
	require.Equal(t, blocks[last].Number, msg.GetTip().GetHeight())
}

// heldSwitchLedger is a ledger midway through a fork switch: the chain and the
// applied ledger sit at the fork's ancestor until released, and at the fork's
// tip after.
type heldSwitchLedger struct {
	UtxorpcLedgerState
	released <-chan struct{}
	ancestor ochainsync.Tip
	fork     ochainsync.Tip
}

func (l *heldSwitchLedger) await(ctx context.Context) (ochainsync.Tip, error) {
	select {
	case <-l.released:
		return l.fork, nil
	case <-ctx.Done():
		return ochainsync.Tip{}, ctx.Err()
	}
}

func (l *heldSwitchLedger) Tip() ochainsync.Tip { return l.ancestor }

func (l *heldSwitchLedger) PrimaryChainTip() ochainsync.Tip { return l.ancestor }

func (l *heldSwitchLedger) SettledTip(
	ctx context.Context,
) (ochainsync.Tip, error) {
	return l.await(ctx)
}

func (l *heldSwitchLedger) ForkSwitchPrimaryChainTip(
	ctx context.Context,
) (ochainsync.Tip, error) {
	return l.await(ctx)
}

func newHeldSwitchHarness(
	t *testing.T,
) (*utxorpcConnectHarness, []models.Block, chan struct{}) {
	t.Helper()
	blocks := loadTestChainBlocks(t, followTipUndoBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{blocks: blocks})
	released := make(chan struct{})
	last := len(blocks) - 1
	h.U.config.LedgerState = &heldSwitchLedger{
		UtxorpcLedgerState: h.LS,
		released:           released,
		ancestor:           tipOf(blocks[last-1]),
		fork:               tipOf(blocks[last]),
	}
	return h, blocks, released
}

// FetchBlock with no reference waits out a fork switch and returns the fork's
// tip block, not the ancestor.
func TestConnect_FetchBlockTipWaitsForForkSwitch(t *testing.T) {
	t.Parallel()

	h, blocks, released := newHeldSwitchHarness(t)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	hashes := make(chan []byte, 1)
	go func() {
		resp, err := client.FetchBlock(
			ctx, connect.NewRequest(&sync.FetchBlockRequest{}),
		)
		if err == nil && len(resp.Msg.GetBlock()) == 1 {
			hashes <- resp.Msg.GetBlock()[0].GetCardano().GetHeader().GetHash()
		}
		close(hashes)
	}()
	testutil.RequireNoReceive(t, hashes, 200*time.Millisecond,
		"the tip block must not be fetched during the switch")
	close(released)
	hash := testutil.RequireReceive(t, hashes, testutil.AsyncWait,
		"the tip block must be fetched once the fork is applied")
	require.Equal(t, blocks[len(blocks)-1].Hash, hash)
}

// FollowTip with no intersect waits out a fork switch and starts at the
// fork's tip, not the ancestor.
func TestConnect_FollowTipFromTipWaitsForForkSwitch(t *testing.T) {
	t.Parallel()

	h, blocks, released := newHeldSwitchHarness(t)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	resets := make(chan *sync.FollowTipResponse, 1)
	go func() {
		stream, err := client.FollowTip(
			ctx, connect.NewRequest(&sync.FollowTipRequest{}),
		)
		if err == nil && stream.Receive() {
			resets <- stream.Msg()
		}
		close(resets)
	}()
	testutil.RequireNoReceive(t, resets, 200*time.Millisecond,
		"the stream must not start during the switch")
	close(released)
	msg := testutil.RequireReceive(t, resets, testutil.AsyncWait,
		"the stream must start once the fork is applied")
	require.NotNil(t, msg)
	last := blocks[len(blocks)-1]
	require.Equal(t, last.Hash, msg.GetReset_().GetHash(),
		"the stream must start at the fork's tip")
	require.Equal(t, last.Hash, msg.GetTip().GetHash())
}

// A stream opened at an explicit point during a fork switch reports the tip
// after the switch in its opening reset, not the ancestor.
func TestConnect_FollowTipOpeningResetWaitsForForkSwitch(t *testing.T) {
	t.Parallel()

	h, blocks, released := newHeldSwitchHarness(t)
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	from := blocks[len(blocks)-3]
	resets := make(chan *sync.FollowTipResponse, 1)
	go func() {
		stream, err := client.FollowTip(ctx, connect.NewRequest(
			&sync.FollowTipRequest{Intersect: []*sync.BlockRef{{
				Slot: from.Slot,
				Hash: append([]byte(nil), from.Hash...),
			}}},
		))
		if err == nil && stream.Receive() {
			resets <- stream.Msg()
		}
		close(resets)
	}()
	testutil.RequireNoReceive(t, resets, 200*time.Millisecond,
		"the opening reset must wait for the switch")
	close(released)
	msg := testutil.RequireReceive(t, resets, testutil.AsyncWait,
		"the opening reset must follow the switch")
	require.NotNil(t, msg)
	require.Equal(t, from.Hash, msg.GetReset_().GetHash())
	last := blocks[len(blocks)-1]
	require.Equal(t, last.Hash, msg.GetTip().GetHash(),
		"the opening reset must carry the tip after the switch")
	require.Equal(t, last.Number, msg.GetTip().GetHeight())
}
