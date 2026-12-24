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
	"net"
	"testing"
	"testing/synctest"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type queuedFlushTestRequest struct {
	conn       ouroboros.ConnectionId
	start, end ocommon.Point
}

func TestQueuedBlockfetchBatchHasBoundedAccumulation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		change         func(*testing.T, *LedgerState, *ouroboros.ConnectionId)
		update         func(*LedgerState, *ouroboros.ConnectionId)
		want           bool
		stopsTimer     bool
		normalDispatch bool
	}{
		{name: "selected live owner", want: true},
		{name: "current selection replaced", want: true, update: func(
			_ *LedgerState, conn *ouroboros.ConnectionId,
		) {
			*conn = ouroboros.ConnectionId{
				LocalAddr:  &net.TCPAddr{Port: 6001},
				RemoteAddr: &net.TCPAddr{Port: 3002},
			}
		}},
		{name: "replaced head", change: func(
			t *testing.T, ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.chain.ClearHeaders()
			require.NoError(t, ls.chain.AddBlockHeader(context.Background(),
				mockHeader{
					hash:        lcommon.NewBlake2b256([]byte("replacement")),
					prevHash:    lcommon.NewBlake2b256(nil),
					blockNumber: 1, slot: 100,
				}))
		}},
		{name: "canceled context", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ctx, cancel := context.WithCancel(ls.ctx)
			cancel()
			ls.ctx = ctx
		}},
		{name: "missing context", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.ctx = nil
		}},
		{name: "normal threshold dispatch", normalDispatch: true, stopsTimer: true,
			change: func(t *testing.T, ls *LedgerState,
				conn *ouroboros.ConnectionId,
			) {
				prev := lcommon.NewBlake2b256(ls.chain.HeaderTip().Point.Hash)
				for i := uint64(21); i <= 256; i++ {
					hash := lcommon.NewBlake2b256(fmt.Appendf(nil, "hdr-%d", i))
					require.NoError(t, ls.handleEventChainsyncBlockHeader(
						ChainsyncEvent{
							ConnectionId: *conn,
							Point:        ocommon.NewPoint(i, hash.Bytes()),
							BlockHeader: mockHeader{
								hash: hash, prevHash: prev,
								blockNumber: i - 1, slot: i,
							},
							Tip: ochainsync.Tip{
								Point:       ocommon.NewPoint(1280, []byte("tip")),
								BlockNumber: 1280,
							},
						},
					))
					prev = hash
				}
			}},
		// A selected-to-none transition clears the active connection while
		// admitted headers are still queued; the flush fetches them from the
		// header pipeline owner.
		{name: "no selected peer falls back to header source", want: true,
			update: func(
				ls *LedgerState, _ *ouroboros.ConnectionId,
			) {
				ls.config.GetActiveConnectionFunc = func() *ouroboros.ConnectionId {
					return nil
				}
			}},
		{name: "no selected peer and disconnected header source", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.config.GetActiveConnectionFunc = func() *ouroboros.ConnectionId {
				return nil
			}
			ls.config.ConnectionLiveFunc = func(ouroboros.ConnectionId) bool {
				return false
			}
		}},
		{name: "disconnected selected peer", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.config.ConnectionLiveFunc = func(ouroboros.ConnectionId) bool {
				return false
			}
		}},
		{name: "cleared queue", stopsTimer: true, change: func(
			_ *testing.T, ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.clearQueuedHeaders()
		}},
		{name: "closed ledger", stopsTimer: true, change: func(
			t *testing.T, ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			require.NoError(t, ls.Close())
		}},
		{name: "batch already active", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.chainsyncBlockfetchReadyChan = make(chan struct{})
		}},
		{name: "continuation already pending", update: func(
			ls *LedgerState, _ *ouroboros.ConnectionId,
		) {
			ls.blockfetchContinuationPending = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				h := newQueuedFlushHarness(t)
				ls := h.ls
				for range 20 {
					h.admit(t)
				}
				require.Equal(t, 20, ls.chain.HeaderCount())
				require.Empty(t, h.requests, "normal batch threshold still applies")
				flush, timer := h.pendingFlush()
				require.NotNil(t, flush, "header admission must arm the deadline")

				if tc.update != nil {
					ls.chainsyncMutex.Lock()
					ls.chainsyncBlockfetchMutex.Lock()
					tc.update(ls, &h.conn)
					ls.chainsyncBlockfetchMutex.Unlock()
					ls.chainsyncMutex.Unlock()
				}
				if tc.change != nil {
					tc.change(t, ls, &h.conn)
				}
				synctest.Wait()
				if tc.stopsTimer {
					require.False(t, timer.Stop(), "teardown must stop the active timer")
					// Deliver the stale closure through the same timer to
					// model delivery that raced the production cancellation.
					require.False(t, timer.Reset(time.Nanosecond))
				}
				if tc.normalDispatch {
					require.Len(t, h.requests, 1, "the threshold must dispatch immediately")
					request := <-h.requests
					require.Equal(t, h.first, request.start)
					require.EqualValues(t, 256, request.end.Slot)
				}

				time.Sleep(queuedBlockfetchIdleWait)
				synctest.Wait()
				if tc.want {
					require.Len(t, h.requests, 1, "the idle deadline must start fetching")
					request := <-h.requests
					require.Equal(t, h.conn, request.conn)
					require.Equal(t, h.first, request.start)
					require.Equal(t, h.last, request.end)
				} else {
					require.Empty(t, h.requests,
						"the deadline must honor liveness, lifecycle, and active work")
				}
				time.Sleep(queuedBlockfetchMaxWait)
				synctest.Wait()
				require.Empty(t, h.requests, "a deadline may dispatch at most once")
				pending, _ := h.pendingFlush()
				require.Nil(t, pending)
			})
		})
	}
}

func TestQueuedBlockfetchFlushIgnoresStaleTimerForSameHead(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		h := newQueuedFlushHarness(t)
		h.admit(t)
		original, originalTimer := h.pendingFlush()
		require.NotNil(t, original)
		defer originalTimer.Stop()

		halfIdle := queuedBlockfetchIdleWait / 2
		time.Sleep(halfIdle)
		h.ls.stopQueuedBlockfetchFlush()
		h.ls.armQueuedBlockfetchFlush()
		replacement, replacementTimer := h.pendingFlush()
		require.NotNil(t, replacement)
		require.NotSame(t, original, replacement)
		require.Equal(t, original.head, replacement.head)

		// Reissue the stopped timer before and at its former deadline.
		// Its captured flush is stale even though the queued head matches.
		require.False(t, originalTimer.Reset(time.Nanosecond))
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		h.ls.queuedBlockfetchFlushMu.Lock()
		observedOldTimer := original.timer
		h.ls.queuedBlockfetchFlushMu.Unlock()
		defer observedOldTimer.Stop()
		require.Same(t, originalTimer, observedOldTimer, "a stale callback must never re-arm")
		active, activeTimer := h.pendingFlush()
		require.Same(t, replacement, active)
		require.Same(t, replacementTimer, activeTimer)

		require.False(t, originalTimer.Reset(halfIdle-time.Nanosecond))
		time.Sleep(halfIdle - time.Nanosecond)
		synctest.Wait()
		require.Empty(t, h.requests, "a stale callback must leave the replacement pending")
		active, _ = h.pendingFlush()
		require.Same(t, replacement, active)

		time.Sleep(halfIdle)
		synctest.Wait()
		require.Len(t, h.requests, 1, "the replacement must dispatch at its own deadline")
		request := <-h.requests
		require.Equal(t, h.first, request.start)
		require.Equal(t, h.last, request.end)
		active, _ = h.pendingFlush()
		require.Nil(t, active)
	})
}
