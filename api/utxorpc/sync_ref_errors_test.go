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
	"github.com/stretchr/testify/require"
	sync "github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	watch "github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
)

// A block reference that is malformed is the caller's error, and one that
// names no block on the chain is not found; neither is an internal failure.
func TestConnect_SyncBlockRefErrorCodes(t *testing.T) {
	t.Parallel()

	const numBlocks = 5
	blocks := loadTestChainBlocks(t, numBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: numBlocks,
	})
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	known := blocks[2]
	unknownHash := make([]byte, 32)
	unknownHash[0] = 0xff

	fetchCases := []struct {
		name string
		ref  *sync.BlockRef
		code connect.Code
	}{
		{
			name: "unknown hash at a known slot",
			ref:  &sync.BlockRef{Slot: known.Slot, Hash: unknownHash},
			code: connect.CodeNotFound,
		},
		{
			name: "short hash",
			ref:  &sync.BlockRef{Slot: known.Slot, Hash: known.Hash[:3]},
			code: connect.CodeInvalidArgument,
		},
		{
			name: "slot without hash",
			ref:  &sync.BlockRef{Slot: known.Slot},
			code: connect.CodeInvalidArgument,
		},
	}
	for _, tc := range fetchCases {
		t.Run("FetchBlock "+tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			_, err := client.FetchBlock(ctx, connect.NewRequest(
				&sync.FetchBlockRequest{Ref: []*sync.BlockRef{tc.ref}},
			))
			require.Error(t, err)
			require.Equal(t, tc.code, connect.CodeOf(err), "%v", err)
		})
	}

	followCases := []struct {
		name string
		ref  *sync.BlockRef
		code connect.Code
	}{
		{
			name: "intersect not on chain",
			ref:  &sync.BlockRef{Slot: known.Slot, Hash: unknownHash},
			code: connect.CodeNotFound,
		},
		{
			name: "short intersect hash",
			ref:  &sync.BlockRef{Slot: known.Slot, Hash: known.Hash[:3]},
			code: connect.CodeInvalidArgument,
		},
	}
	t.Run("DumpHistory short start token hash", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err := client.DumpHistory(ctx, connect.NewRequest(
			&sync.DumpHistoryRequest{StartToken: &sync.BlockRef{
				Slot: known.Slot, Hash: known.Hash[:3],
			}},
		))
		require.Error(t, err)
		require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err), "%v", err)
	})
	watchClient := watchconnect.NewWatchServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)
	for _, tc := range followCases {
		t.Run("WatchTx "+tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			stream, err := watchClient.WatchTx(ctx, connect.NewRequest(
				&watch.WatchTxRequest{Intersect: []*watch.BlockRef{{
					Slot: tc.ref.GetSlot(), Hash: tc.ref.GetHash(),
				}}},
			))
			require.NoError(t, err)
			require.False(t, stream.Receive())
			require.Equal(
				t, tc.code, connect.CodeOf(stream.Err()), "%v", stream.Err(),
			)
		})
	}
	for _, tc := range followCases {
		t.Run("FollowTip "+tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			stream, err := client.FollowTip(ctx, connect.NewRequest(
				&sync.FollowTipRequest{Intersect: []*sync.BlockRef{tc.ref}},
			))
			require.NoError(t, err)
			require.False(t, stream.Receive())
			require.Equal(
				t, tc.code, connect.CodeOf(stream.Err()), "%v", stream.Err(),
			)
		})
	}
}

// Origin, slot 0 with no hash, is the point before the first block: a start
// token or intersect naming it serves the chain from its first block.
func TestConnect_SyncOriginRefIsAccepted(t *testing.T) {
	t.Parallel()

	const numBlocks = 5
	blocks := loadTestChainBlocks(t, numBlocks)
	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: numBlocks,
	})
	client := syncconnect.NewSyncServiceClient(
		h.Client, h.Server.URL, connect.WithGRPC(),
	)

	t.Run("DumpHistory", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		resp, err := client.DumpHistory(ctx, connect.NewRequest(
			&sync.DumpHistoryRequest{StartToken: &sync.BlockRef{Slot: 0}},
		))
		require.NoError(t, err)
		require.NotEmpty(t, resp.Msg.GetBlock())
		require.Equal(
			t,
			blocks[0].Number,
			resp.Msg.GetBlock()[0].GetCardano().GetHeader().GetHeight(),
		)
	})

	t.Run("FollowTip", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		stream, err := client.FollowTip(ctx, connect.NewRequest(
			&sync.FollowTipRequest{Intersect: []*sync.BlockRef{{Slot: 0}}},
		))
		require.NoError(t, err)
		// The stream may open with a reset to origin before the first block.
		for range 2 {
			require.True(t, stream.Receive(), "%v", stream.Err())
			if stream.Msg().GetReset_() == nil {
				break
			}
		}
		apply := stream.Msg().GetApply().GetCardano().GetHeader()
		require.NotNil(t, apply, "no block applied after origin")
		require.Equal(t, blocks[0].Number, apply.GetHeight())
	})

	t.Run("WatchTx", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		watchClient := watchconnect.NewWatchServiceClient(
			h.Client, h.Server.URL, connect.WithGRPC(),
		)
		stream, err := watchClient.WatchTx(ctx, connect.NewRequest(
			&watch.WatchTxRequest{Intersect: []*watch.BlockRef{{Slot: 0}}},
		))
		require.NoError(t, err)
		require.True(t, stream.Receive(), "%v", stream.Err())
	})
}
