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
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/sync/syncconnect"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/watch/watchconnect"
)

// FollowTip and WatchTx start from the first listed intersect point that is on
// the chain, as ChainSync FindIntersect does, so a client that lists an older
// point before a newer one resumes from the older one.
func TestConnect_IntersectUsesFirstListedPoint(t *testing.T) {
	t.Parallel()

	h := newUtxorpcConnectHarness(t, utxorpcHarnessOptions{
		numBlocks: followTipReplayBlocks,
	})
	blocks := loadTestChainBlocks(t, followTipReplayBlocks)
	older, newer := blocks[2], blocks[5]
	unknown := models.Block{
		Slot: older.Slot + 1,
		Hash: make([]byte, len(older.Hash)),
	}

	for _, tt := range []struct {
		name   string
		points []models.Block
		want   models.Block
	}{
		{"older first", []models.Block{older, newer}, older},
		{"newer first", []models.Block{newer, older}, newer},
		{"unknown first", []models.Block{unknown, older, newer}, older},
	} {
		t.Run("FollowTip/"+tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			refs := make([]*sync.BlockRef, 0, len(tt.points))
			for _, b := range tt.points {
				refs = append(refs, &sync.BlockRef{
					Slot:   b.Slot,
					Hash:   append([]byte(nil), b.Hash...),
					Height: b.Number,
				})
			}
			client := syncconnect.NewSyncServiceClient(
				h.Client, h.Server.URL, connect.WithGRPC(),
			)
			stream, err := client.FollowTip(
				ctx,
				connect.NewRequest(&sync.FollowTipRequest{Intersect: refs}),
			)
			require.NoError(t, err)
			requireFollowTipOpeningReset(t, stream, tt.want)
		})
		t.Run("WatchTx/"+tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			refs := make([]*watch.BlockRef, 0, len(tt.points))
			for _, b := range tt.points {
				refs = append(refs, &watch.BlockRef{
					Slot:   b.Slot,
					Hash:   append([]byte(nil), b.Hash...),
					Height: b.Number,
				})
			}
			client := watchconnect.NewWatchServiceClient(
				h.Client, h.Server.URL, connect.WithGRPC(),
			)
			stream, err := client.WatchTx(
				ctx,
				connect.NewRequest(&watch.WatchTxRequest{Intersect: refs}),
			)
			require.NoError(t, err)
			// The first message reports the block after the intersection:
			// an Apply for its first transaction, or an Idle if it has none.
			require.True(t, stream.Receive(), "stream ended: %v", stream.Err())
			var slot uint64
			var hash []byte
			switch a := stream.Msg().Action.(type) {
			case *watch.WatchTxResponse_Idle:
				slot, hash = a.Idle.GetSlot(), a.Idle.GetHash()
			case *watch.WatchTxResponse_Apply:
				header := a.Apply.GetBlock().GetCardano().GetHeader()
				slot, hash = header.GetSlot(), header.GetHash()
			default:
				t.Fatalf("unexpected first message %T", a)
			}
			next := blocks[indexOfBlock(t, blocks, tt.want)+1]
			require.Equal(t, next.Slot, slot)
			require.Equal(t, next.Hash, hash)
		})
	}
}

func indexOfBlock(t *testing.T, blocks []models.Block, b models.Block) int {
	t.Helper()
	for i := range blocks {
		if blocks[i].Slot == b.Slot {
			return i
		}
	}
	t.Fatalf("block at slot %d not in fixture", b.Slot)
	return -1
}
