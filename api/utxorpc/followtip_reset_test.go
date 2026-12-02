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
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
)

// FollowTip starts with a reset to the point it follows from, so a client
// that offered several intersect candidates learns which one matched.
func TestConnect_FollowTipStartsWithResetAtIntersection(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipReplayBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: followTipReplayBlocks,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	match := blocks[3]
	// The candidate not on the chain is ignored; the match is reported.
	stream, err := client.FollowTip(ctx, connect.NewRequest(
		&sync.FollowTipRequest{Intersect: []*sync.BlockRef{
			{Slot: match.Slot, Hash: append([]byte(nil), match.Hash...)},
			{Slot: match.Slot + 1, Hash: make([]byte, 32)},
		}},
	))
	require.NoError(t, err)
	require.True(t, stream.Receive(), "reset: %v", stream.Err())
	reset := stream.Msg().GetReset_()
	require.NotNil(t, reset, "first message is not a reset")
	require.Equal(t, match.Slot, reset.GetSlot())
	require.Equal(t, match.Hash, reset.GetHash())
	require.Equal(t, match.Number, reset.GetHeight())

	require.True(t, stream.Receive(), "apply: %v", stream.Err())
	apply := stream.Msg().GetApply().GetCardano().GetHeader()
	require.NotNil(t, apply)
	require.Equal(t, blocks[4].Number, apply.GetHeight())
}

// Without an intersect the stream follows from the tip and resets to it first.
func TestConnect_FollowTipWithoutIntersectResetsToTip(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipReplayBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: followTipReplayBlocks,
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	stream, err := client.FollowTip(
		ctx, connect.NewRequest(&sync.FollowTipRequest{}),
	)
	require.NoError(t, err)
	require.True(t, stream.Receive(), "reset: %v", stream.Err())
	reset := stream.Msg().GetReset_()
	require.NotNil(t, reset, "first message is not a reset")
	tip := blocks[len(blocks)-1]
	require.Equal(t, tip.Slot, reset.GetSlot())
	require.Equal(t, tip.Hash, reset.GetHash())
}

// requireFollowTipOpeningReset consumes the reset a FollowTip stream opens
// with and checks it names from.
func requireFollowTipOpeningReset(
	t *testing.T,
	stream *connect.ServerStreamForClient[sync.FollowTipResponse],
	from models.Block,
) {
	t.Helper()
	require.True(t, stream.Receive(), "opening reset: %v", stream.Err())
	reset := stream.Msg().GetReset_()
	require.NotNil(t, reset, "first message is not a reset")
	require.Equal(t, from.Slot, reset.GetSlot())
	require.Equal(t, from.Hash, reset.GetHash())
}

// The opening reset reports the primary chain tip, not the ledger tip that
// lags it while blocks are still being applied.
func TestConnect_FollowTipOpeningResetReportsChainTip(t *testing.T) {
	t.Parallel()

	blocks := loadTestChainBlocks(t, followTipReplayBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: followTipReplayBlocks,
		tune: func(cfg *UtxorpcConfig) {
			cfg.LedgerState = &laggingLedger{
				UtxorpcLedgerState: cfg.LedgerState,
				tip:                tipOf(blocks[0]),
			}
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	stream := followTipFrom(t, ctx, h, blocks[3])
	tip := stream.Msg().GetTip()
	last := blocks[len(blocks)-1]
	require.NotNil(t, tip, "opening reset carries no tip")
	require.Equal(t, last.Number, tip.GetHeight())
	require.Equal(t, last.Slot, tip.GetSlot())
	require.Equal(t, last.Hash, tip.GetHash())
}
