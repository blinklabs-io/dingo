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
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestLedgerReadChainIteratorAppliesWhenNoQueuedHeaderCanExtendBatch covers
// a catch-up pass whose chain has no queued header left: every admitted
// header's block is already on the chain, so no block can follow without a
// new header admission and a fetch round trip. The pass must apply what it
// gathered instead of spending the coalescing wait.
//
// The reader must publish the block without advancing the retry clock.
func TestLedgerReadChainIteratorAppliesWhenNoQueuedHeaderCanExtendBatch(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		block, point := buildDecodableTestBlock(t, 10, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		iter := &scriptedGapLedgerReadIterator{
			ctx:    ctx,
			script: []*chain.ChainIteratorResult{{Point: point, Block: block}},
		}

		ls := &LedgerState{
			chain:  newHeaderQueueChain(t),
			config: LedgerStateConfig{Logger: testLogger()},
		}
		ls.advanceUpstreamTipSlot(farUpstreamTipSlot)
		require.Zero(t, ls.chain.HeaderCount())

		resultCh := make(chan readChainResult, 1)
		runReaderUntilCleanup(t, cancel, func() {
			ls.ledgerReadChainIterator(ctx, iter, resultCh)
		})

		result := receiveGatherResult(t, resultCh, "a pass with no queued header entered the coalescing wait")

		require.NoError(t, result.err)
		require.Len(t, result.blocks, 1)
		close(result.done)
	})
}

// TestLedgerReadChainIteratorCoalescesWhileHeadersRemainQueued is the other
// side: while a queued header's block is still to come, gaps are bridged as
// before and the pass gathers every block into one batch.
func TestLedgerReadChainIteratorCoalescesWhileHeadersRemainQueued(
	t *testing.T,
) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		block1, point1 := buildDecodableTestBlock(t, 10, 1)
		block2, point2 := buildDecodableTestBlock(t, 20, 2)
		block3, point3 := buildDecodableTestBlock(t, 30, 3)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		iter := &scriptedGapLedgerReadIterator{
			ctx: ctx,
			script: []*chain.ChainIteratorResult{
				{Point: point1, Block: block1},
				nil, nil,
				{Point: point2, Block: block2},
				nil,
				{Point: point3, Block: block3},
			},
		}

		testChain := newHeaderQueueChain(t)
		require.NoError(t, testChain.AddBlockHeader(context.Background(),
			mockHeader{
				hash:        lcommon.NewBlake2b256([]byte("queued")),
				prevHash:    lcommon.NewBlake2b256(nil),
				blockNumber: 1,
				slot:        40,
			}))
		ls := &LedgerState{
			chain:  testChain,
			config: LedgerStateConfig{Logger: testLogger()},
		}
		ls.advanceUpstreamTipSlot(farUpstreamTipSlot)

		resultCh := make(chan readChainResult, 1)
		start := time.Now()
		runReaderUntilCleanup(t, cancel, func() {
			ls.ledgerReadChainIterator(ctx, iter, resultCh)
		})

		result := receiveGatherResultAt(
			t, resultCh, start, gatherCoalesceGapWait+3*gatherCoalesceRetryInterval,
			"authorized bodies did not coalesce",
		)

		require.NoError(t, result.err)
		require.Len(t, result.blocks, 3,
			"gaps must still coalesce while a queued header can extend the batch")
		close(result.done)
	})
}

type queuedFlushHarness struct {
	ls       *LedgerState
	conn     ouroboros.ConnectionId
	requests chan queuedFlushTestRequest
	prevHash lcommon.Blake2b256
	next     uint64
	first    ocommon.Point
	last     ocommon.Point
}

func newQueuedFlushHarness(t *testing.T) *queuedFlushHarness {
	t.Helper()
	h := &queuedFlushHarness{
		conn: ouroboros.ConnectionId{
			LocalAddr:  &net.TCPAddr{Port: 6000},
			RemoteAddr: &net.TCPAddr{Port: 3001},
		},
		requests: make(chan queuedFlushTestRequest, 4),
		prevHash: lcommon.NewBlake2b256(nil),
		next:     1,
	}
	ctx, cancel := context.WithCancel(t.Context())
	h.ls = &LedgerState{
		ctx:   ctx,
		chain: newHeaderQueueChain(t),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			GetActiveConnectionFunc: func() *ouroboros.ConnectionId {
				return &h.conn
			},
			BlockfetchRequestRangeFunc: func(
				peer ouroboros.ConnectionId,
				start, end ocommon.Point,
			) (uint64, error) {
				h.requests <- queuedFlushTestRequest{peer, start, end}
				return 1, nil
			},
		},
	}
	t.Cleanup(func() {
		h.ls.closed.Store(true)
		cancel()
		h.ls.stopQueuedBlockfetchFlush()
		h.ls.blockfetchContinuationWG.Wait()
		h.ls.chainsyncBlockfetchMutex.Lock()
		if h.ls.chainsyncBlockfetchTimeoutTimer != nil {
			h.ls.chainsyncBlockfetchTimeoutTimer.Stop()
		}
		h.ls.chainsyncBlockfetchMutex.Unlock()
	})
	return h
}

func (h *queuedFlushHarness) pendingFlush() (*queuedBlockfetchFlush, *time.Timer) {
	h.ls.queuedBlockfetchFlushMu.Lock()
	defer h.ls.queuedBlockfetchFlushMu.Unlock()
	flush := h.ls.queuedBlockfetchFlush
	if flush == nil {
		return nil, nil
	}
	return flush, flush.timer
}

// admit delivers the next header far behind the peer tip, so it queues below
// the batch threshold and arms the accumulation flush.
func (h *queuedFlushHarness) admit(t *testing.T) {
	t.Helper()
	i := h.next
	h.next++
	hash := lcommon.NewBlake2b256(fmt.Appendf(nil, "idle-hdr-%d", i))
	point := ocommon.NewPoint(i, hash.Bytes())
	require.NoError(t, h.ls.handleEventChainsyncBlockHeader(ChainsyncEvent{
		ConnectionId: h.conn,
		Point:        point,
		BlockHeader: mockHeader{
			hash: hash, prevHash: h.prevHash, blockNumber: i - 1, slot: i,
		},
		Tip: ochainsync.Tip{
			Point:       ocommon.NewPoint(1280, []byte("tip")),
			BlockNumber: 1280,
		},
	}))
	if i == 1 {
		h.first = point
	}
	h.last, h.prevHash = point, hash
}

// TestQueuedBlockfetchFlushFiresOnQuietHeaderInflow covers a single header
// whose queue stops growing. The idle deadline must start its request.
func TestQueuedBlockfetchFlushFiresOnQuietHeaderInflow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newQueuedFlushHarness(t)
		h.admit(t)
		require.Equal(t, 1, h.ls.chain.HeaderCount())

		time.Sleep(queuedBlockfetchIdleWait - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, h.requests, "the idle interval has not elapsed")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Len(t, h.requests, 1, "the idle deadline must start the request")
		request := <-h.requests
		require.Equal(t, h.conn, request.conn)
		require.Equal(t, h.first, request.start)
		require.Equal(t, h.first, request.end)
		pending, _ := h.pendingFlush()
		require.Nil(t, pending)
	})
}

// TestQueuedBlockfetchFlushKeepsAccumulatingSteadyInflow covers a queue
// growing faster than the idle interval. It still flushes at the first
// header's maximum deadline.
func TestQueuedBlockfetchFlushKeepsAccumulatingSteadyInflow(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newQueuedFlushHarness(t)
		start := time.Now()
		h.admit(t)
		step := queuedBlockfetchIdleWait / 2
		for elapsed := step; elapsed < queuedBlockfetchMaxWait; elapsed += step {
			time.Sleep(step)
			synctest.Wait()
			require.Empty(t, h.requests, "a growing queue is still accumulating")
			h.admit(t)
		}

		time.Sleep(queuedBlockfetchMaxWait - time.Since(start) - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, h.requests, "the first maximum deadline is still pending")
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.Len(t, h.requests, 1, "the first deadline must start the request")
		request := <-h.requests
		require.Equal(t, h.conn, request.conn)
		require.Equal(t, h.first, request.start)
		require.Equal(t, h.last, request.end)
		pending, _ := h.pendingFlush()
		require.Nil(t, pending)
	})
}
