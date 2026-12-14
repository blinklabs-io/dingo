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

package ledger

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestQueuedBlockfetchRestartsAfterFailedInsert covers a batch that ends by a
// failed chain insert at its range end while a header is still queued. The
// flush armed by the headers' admission has fired and been taken while the
// batch ran, so with no further header admitted, a batch must start again for
// the queue within the flush's maximum wait.
func TestQueuedBlockfetchRestartsAfterFailedInsert(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newQueuedFlushHarness(t)
		blocks := queueFetchableBlocks(t, h, 2)
		h.ls.armQueuedBlockfetchFlush()

		time.Sleep(queuedBlockfetchIdleWait)
		synctest.Wait()
		require.Len(t, h.requests, 1, "the idle flush started the first batch")
		<-h.requests

		// The second block's event carries the first block's slot, so the
		// chain refuses it at the range end after taking the first.
		first := fetchedBlockEvent(h, blocks[0])
		second := fetchedBlockEvent(h, blocks[1])
		second.Point = ocommon.NewPoint(
			blocks[0].SlotNumber(), blocks[1].Hash().Bytes(),
		)
		require.NoError(t, handleEventBlockfetchBlockDeferred(h.ls, first, nil))
		require.NoError(
			t,
			handleEventBlockfetchBlockDeferred(h.ls, second, nil),
		)

		err := handleEventBlockfetchBatchDoneForTest(h.ls, BlockfetchEvent{
			ConnectionId: h.conn,
			BatchDone:    true,
		}, nil)
		require.ErrorContains(t, err, "does not follow parent slot",
			"the range end's insert failed")
		require.Equal(t, 1, h.ls.chain.HeaderCount(),
			"the second block's header is still queued")

		time.Sleep(queuedBlockfetchMaxWait)
		synctest.Wait()
		require.Len(
			t,
			h.requests,
			1,
			"a batch restarts for the queued header with no new header admitted",
		)
	})
}

// queueFetchableBlocks queues the headers of n linked blocks on the harness's
// chain, as chainsync leaves them before their bodies are fetched, and caches
// an epoch without a nonce so the blocks' header checks defer to ledger apply.
func queueFetchableBlocks(
	t *testing.T,
	h *queuedFlushHarness,
	n int,
) []gledger.Block {
	t.Helper()
	parent := lcommon.NewBlake2b256(nil)
	blocks := make([]gledger.Block, 0, n)
	for i := range n {
		slot := uint64(i) + 1
		b := newSiblingTestBlock(t, slot, slot, parent, 1, 1, 1)
		require.NoError(t, h.ls.chain.AddBlockHeader(t.Context(), b.Header()))
		blocks = append(blocks, b)
		parent = b.Hash()
	}

	h.ls.Lock()
	defer h.ls.Unlock()

	h.ls.epochCache = []models.Epoch{{
		EpochId:       0,
		StartSlot:     0,
		LengthInSlots: uint(n) + 1000,
		SlotLength:    1,
		EraId:         eras.BabbageEraDesc.Id,
	}}
	h.ls.publishSnapshotsLocked()

	return blocks
}

// fetchedBlockEvent returns the event the harness's peer delivers for b.
func fetchedBlockEvent(h *queuedFlushHarness, b gledger.Block) BlockfetchEvent {
	return BlockfetchEvent{
		ConnectionId: h.conn,
		Block:        b,
		Point:        ocommon.NewPoint(b.SlotNumber(), b.Hash().Bytes()),
		Type:         uint(b.Type()),
	}
}
