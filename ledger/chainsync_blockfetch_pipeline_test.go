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
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// deepCatchupRequest records one BlockfetchRequestRangeFunc call for the
// pipelining tests below.
type deepCatchupRequest struct {
	connId ouroboros.ConnectionId
	start  ocommon.Point
	end    ocommon.Point
}

// buildDeepCatchupChain queues headerCount hash-chained headers directly (no
// persistence, no ledger apply) and returns their hashes in queue order. The
// pipelining tests need a queue deep enough that it is not "near tip" (see
// shadowBlockfetchMaxHeaders) and, for the two-distinct-requests case, deeper
// than BlockfetchBatchSize so a batch's own claim still leaves a further
// range to pre-queue.
func buildDeepCatchupChain(
	t *testing.T,
	headerCount int,
) (*chain.Chain, []lcommon.Blake2b256) {
	t.Helper()
	manager, err := chain.NewManager(t.Context(), nil, nil)
	require.NoError(t, err)
	testChain := manager.PrimaryChain()
	prevHash := lcommon.NewBlake2b256(nil)
	hashes := make([]lcommon.Blake2b256, 0, headerCount)
	for i := range headerCount {
		hash := lcommon.NewBlake2b256(
			testHashBytes(fmt.Sprintf("deep-catchup-hdr-%d", i)),
		)
		require.NoError(
			t,
			testChain.AddBlockHeader(context.Background(), mockHeader{
				hash:        hash,
				prevHash:    prevHash,
				blockNumber: uint64(i + 1),
				slot:        uint64(i + 1),
			}),
		)
		hashes = append(hashes, hash)
		prevHash = hash
	}
	require.Equal(t, headerCount, testChain.HeaderCount())
	return testChain, hashes
}

func TestBlockfetchMetadataWriteReleasesBlockfetchMutex(t *testing.T) {
	t.Parallel()
	ls := &LedgerState{}
	ls.chainsyncBlockfetchMutex.Lock()
	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		err := ls.withBlockfetchMutexReleased(func() error {
			close(writeStarted)
			<-releaseWrite
			return nil
		})
		ls.chainsyncBlockfetchMutex.Unlock()
		done <- err
	}()
	defer func() {
		select {
		case <-releaseWrite:
		default:
			close(releaseWrite)
		}
	}()
	select {
	case <-writeStarted:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("metadata operation did not start")
	}
	lockAcquired := make(chan struct{})
	go func() {
		ls.chainsyncBlockfetchMutex.Lock()
		close(lockAcquired)
		ls.chainsyncBlockfetchMutex.Unlock()
	}()
	select {
	case <-lockAcquired:
	case <-time.After(testutil.AsyncWait):
		t.Fatal("chainsync handler remained blocked by metadata write")
	}
	close(releaseWrite)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("blockfetch handler did not reacquire its mutex")
	}
}

// TestStartQueuedBlockfetchPipelinesSecondRequestDuringDeepCatchup is the
// direct fail-before proof for pipelined RequestRange: before the
// dispatch-timing rework, a single dispatch issued exactly one RequestRange
// call and waited for its BatchDone before dispatching another, paying a full
// peer round-trip at every batch boundary. With more than BlockfetchBatchSize
// headers queued (deep catch-up, not "near tip" -- see
// shadowBlockfetchMaxHeaders), the first dispatch must also pre-queue a second,
// non-overlapping range so the peer always has a next request in hand.
func TestStartQueuedBlockfetchPipelinesSecondRequestDuringDeepCatchup(
	t *testing.T,
) {
	t.Parallel()

	headerCount := BlockfetchBatchSize + 50
	testChain, _ := buildDeepCatchupChain(t, headerCount)
	connId := testChainsyncConnId(6300, 3001)

	var requests []deepCatchupRequest
	ls := &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				start ocommon.Point,
				end ocommon.Point,
			) (uint64, error) {
				requests = append(requests, deepCatchupRequest{
					connId: gotConnId,
					start:  start,
					end:    end,
				})
				return uint64(len(requests)), nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.startQueuedBlockfetchLocked(connId, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)

	require.Len(
		t,
		requests,
		2,
		"a deep-catchup dispatch must pre-queue a second, non-overlapping "+
			"request alongside the active one",
	)
	active := requests[0]
	prefetch := requests[1]
	assert.Equal(t, connId, active.connId)
	assert.Equal(t, connId, prefetch.connId)
	assert.Equal(t, uint64(1), active.start.Slot)
	assert.Equal(t, uint64(BlockfetchBatchSize), active.end.Slot)
	assert.Equal(
		t,
		uint64(BlockfetchBatchSize+1),
		prefetch.start.Slot,
		"the pre-queued request must start immediately after the active "+
			"batch's own claimed range",
	)
	assert.Greater(
		t,
		prefetch.start.Slot,
		active.end.Slot,
		"the two ranges must not overlap",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	require.NotNil(
		t,
		ls.nextBlockfetchRequest,
		"the pre-queued request must be tracked for later promotion",
	)
	assert.Equal(t, connId, ls.nextBlockfetchRequest.connId)
	assert.Equal(t, 50, ls.nextBlockfetchRequest.headerCount)
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestTryPromoteQueuedBlockfetchLockedPromotesAndRefillsPipeline is item (a)'s
// second half: once the active batch completes, the pre-queued request must
// be promoted to active -- with no synchronous fresh RequestRange call for
// its own range, since it was already dispatched -- and exactly one new
// pre-queue dispatch must follow to top the pipeline back to depth 1.
//
// The header queue here models the state *after* the (unmodeled) active
// batch's own headers have already popped: HeaderRangeAfter's skip is an
// offset from the live queue head, so this test drives
// tryPromoteQueuedBlockfetchLocked directly rather than reproducing a real
// chain apply, which needs a persistent chain.Manager this package's other
// blockfetch dispatch tests do not otherwise require.
func TestTryPromoteQueuedBlockfetchLockedPromotesAndRefillsPipeline(
	t *testing.T,
) {
	t.Parallel()

	const remainingHeaders = 80
	const promotedClaim = 50
	testChain, hashes := buildDeepCatchupChain(t, remainingHeaders)
	connId := testChainsyncConnId(6301, 3001)

	var requests []deepCatchupRequest
	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       testChainsyncConnId(6301, 3002),
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				start ocommon.Point,
				end ocommon.Point,
			) (uint64, error) {
				requests = append(requests, deepCatchupRequest{
					connId: gotConnId,
					start:  start,
					end:    end,
				})
				return uint64(len(requests)), nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	dispatchedAt := time.Now().Add(-5 * time.Second)
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		headerStart: ocommon.NewPoint(1, hashes[0].Bytes()),
		headerEnd: ocommon.NewPoint(
			promotedClaim,
			hashes[promotedClaim-1].Bytes(),
		),
		headerCount:  promotedClaim,
		dispatchedAt: dispatchedAt,
	}
	oldReadyChan := ls.chainsyncBlockfetchReadyChan

	ls.chainsyncBlockfetchMutex.Lock()
	promoted := ls.tryPromoteQueuedBlockfetchLocked()
	ls.chainsyncBlockfetchMutex.Unlock()

	require.True(t, promoted)
	assert.Equal(
		t,
		connId,
		ls.activeBlockfetchConnId,
		"the pre-queued request's connection must become active",
	)
	assert.True(
		t,
		ls.activeBlockfetchStart.Equal(dispatchedAt),
		"peer latency must be scored from the original dispatch time, not "+
			"the promotion time",
	)
	assert.False(
		t,
		oldReadyChan == ls.chainsyncBlockfetchReadyChan,
		"promotion must install a fresh ready channel for the new active batch",
	)

	require.Len(
		t,
		requests,
		1,
		"promotion must top the pipeline back up with exactly one new "+
			"prefetch dispatch, not a synchronous fresh dispatch for the "+
			"promoted range itself",
	)
	topUp := requests[0]
	assert.Equal(t, connId, topUp.connId)
	assert.Equal(
		t,
		uint64(promotedClaim+1),
		topUp.start.Slot,
		"the top-up must skip past the just-promoted request's own claimed headers",
	)
	assert.Equal(t, uint64(remainingHeaders), topUp.end.Slot)

	ls.chainsyncBlockfetchMutex.Lock()
	require.NotNil(
		t,
		ls.nextBlockfetchRequest,
		"the pipeline must be refilled to depth 1 after promotion",
	)
	assert.Equal(
		t,
		remainingHeaders-promotedClaim,
		ls.nextBlockfetchRequest.headerCount,
	)
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestHandleEventBlockfetchBatchDoneDiscardsQueuedRequestOnRollbackGeneration
// is item (b): a rollback can land after a request has been pre-queued but
// before it is promoted (its own terminal event has not arrived yet -- see
// the FIFO delivery argument in startQueuedBlockfetchPrefetchLocked's doc
// comment). Promotion must refuse it, route its late terminal event through
// the discard latch instead of adopting or force-completing it, and leave no
// misattributed block or chain mutation behind.
func TestHandleEventBlockfetchBatchDoneDiscardsQueuedRequestOnRollbackGeneration(
	t *testing.T,
) {
	t.Parallel()

	testChain, hashes := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6302, 3001)

	var requests []deepCatchupRequest
	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       connId,
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				start ocommon.Point,
				end ocommon.Point,
			) (uint64, error) {
				requests = append(requests, deepCatchupRequest{
					connId: gotConnId,
					start:  start,
					end:    end,
				})
				return uint64(len(requests)), nil
			},
		},
	}
	// Header verification is orthogonal to what this test proves, and these
	// synthetic blocks carry no real VRF/KES material, so the deliveries
	// below have it deferred.
	cacheEpochWithoutNonce(t, ls, 80)
	ls.batchBlocksApplied = 1

	// "next" was pre-queued while both generations were 0, exactly like
	// startQueuedBlockfetchPrefetchLocked records them.
	ls.chainsyncBlockfetchMutex.Lock()
	ls.activeBlockfetchRequestDone = ls.beginBlockfetchRequestLocked(connId)
	nextDone := ls.beginBlockfetchRequestLocked(connId)
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		done:        nextDone,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}
	ls.chainsyncBlockfetchMutex.Unlock()

	// A rollback lands after "next" was dispatched but is reflected only in
	// the live generation counter -- exactly like AdoptLocalForgedSibling,
	// which does not touch the still-running active batch's own bookkeeping
	// (see chainRollbackGeneration's doc comment).
	ls.chainRollbackGeneration.Add(1)

	// The active batch's own BatchDone: promotion must refuse "next" (its
	// generation is now stale) and fall through to a fresh dispatch, which
	// blocks on draining "next"'s still-outstanding request.
	//
	// Locked directly, like production's handleEventBlockfetch does, rather
	// than through handleEventBlockfetchBatchDoneForTest: that helper also
	// waits for the spawned continuation worker, which is exactly what must
	// stay blocked until the stale terminal event below is delivered.
	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		BatchDone:    true,
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)

	ls.chainsyncBlockfetchMutex.Lock()
	assert.Nil(
		t,
		ls.nextBlockfetchRequest,
		"a stale-generation request must not be adopted",
	)
	assert.Equal(
		t,
		connId,
		ls.blockfetchDiscardConnId,
		"the abandoned request's late terminal event must be filtered",
	)
	assert.Equal(t, 1, ls.blockfetchDiscardBatchesRemaining)
	ls.chainsyncBlockfetchMutex.Unlock()
	requireBlockfetchReservationOpen(t, nextDone)

	// While the discard window is still open, a block for connId must be
	// dropped rather than misattributed to whatever dispatch follows.
	ls.chainsyncBlockfetchMutex.Lock()
	err = handleEventBlockfetchBlockDeferred(ls, BlockfetchEvent{
		ConnectionId: connId,
		Point:        ocommon.NewPoint(51, hashes[50].Bytes()),
		Block: &blockfetchTestBlock{
			hash:        hashes[50],
			prevHash:    hashes[49],
			slot:        51,
			blockNumber: 51,
		},
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	assert.Empty(
		t,
		ls.pendingBlockfetchEvents,
		"a block for a discarded request must not be buffered",
	)

	// Deliver the abandoned request's own late terminal event. This both
	// unblocks the continuation worker's drain wait and must itself be
	// silently discarded rather than mutating any state.
	ls.chainsyncBlockfetchMutex.Lock()
	err = ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		BatchDone:    true,
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)

	ls.blockfetchContinuationMu.Lock()
	ls.blockfetchContinuationWG.Wait()
	ls.blockfetchContinuationMu.Unlock()

	ls.chainsyncBlockfetchMutex.Lock()
	assert.Equal(
		t,
		ouroboros.ConnectionId{},
		ls.blockfetchDiscardConnId,
		"the discard window must close once the abandoned request's own "+
			"terminal event is handled",
	)
	assert.Equal(t, 0, ls.blockfetchDiscardBatchesRemaining)
	require.Len(
		t,
		requests,
		1,
		"exactly one fresh dispatch must follow, not a promotion of the "+
			"stale request",
	)
	assert.Equal(t, connId, requests[0].connId)
	ls.chainsyncBlockfetchMutex.Unlock()

	// Once the discard window has closed, a block for connId belongs to the
	// fresh dispatch and must be accepted.
	ls.chainsyncBlockfetchMutex.Lock()
	err = handleEventBlockfetchBlockDeferred(ls, BlockfetchEvent{
		ConnectionId: connId,
		Point:        ocommon.NewPoint(51, hashes[50].Bytes()),
		Block: &blockfetchTestBlock{
			hash:        hashes[50],
			prevHash:    hashes[49],
			slot:        51,
			blockNumber: 51,
		},
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	assert.Len(
		t,
		ls.pendingBlockfetchEvents,
		1,
		"a block delivered after the discard window closes must be accepted",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestRestartQueuedBlockfetchAfterForkPreservesQueuedRequestFromOtherConnection
// is one half of item (c): when a fork-extension restart preserves an
// in-flight batch from a different connection (handoffPipelineOnSwitchLocked
// protection), its pre-queued follow-up request must survive untouched too --
// there is nothing to protect it *from* on this path.
func TestRestartQueuedBlockfetchAfterForkPreservesQueuedRequestFromOtherConnection(
	t *testing.T,
) {
	t.Parallel()

	testChain, hashes := buildDeepCatchupChain(t, 80)
	otherConn := testChainsyncConnId(6303, 3001)
	newConn := testChainsyncConnId(6303, 3002)

	ls := &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})
	ls.activeBlockfetchConnId = otherConn
	ls.selectedBlockfetchConnId = otherConn
	nextReq := &queuedBlockfetchRequest{
		connId:      otherConn,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}
	ls.nextBlockfetchRequest = nextReq

	requestCount := 0
	ls.config.BlockfetchRequestRangeFunc = func(
		ouroboros.ConnectionId,
		ocommon.Point,
		ocommon.Point,
	) (uint64, error) {
		requestCount++
		return 1, nil
	}

	require.NoError(
		t,
		restartQueuedBlockfetchAfterForkForTest(ls, newConn, nil),
	)

	assert.Equal(
		t,
		0,
		requestCount,
		"an in-flight batch from a different connection, and its "+
			"pre-queued follow-up, must not be interrupted",
	)
	assert.Same(
		t,
		nextReq,
		ls.nextBlockfetchRequest,
		"the pre-queued request must survive untouched when the active "+
			"batch is preserved",
	)
	assert.Equal(t, newConn, ls.selectedBlockfetchConnId)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestRestartQueuedBlockfetchAfterForkDiscardsQueuedRequestOnSameConnectionRestart
// is the other half of item (c): a restart on the SAME connection tears the
// batch down unconditionally, and now abandons *two* outstanding requests
// (the active batch and its pre-queued follow-up) instead of one. The
// discard latch must absorb both before accepting the replacement batch's
// events.
func TestRestartQueuedBlockfetchAfterForkDiscardsQueuedRequestOnSameConnectionRestart(
	t *testing.T,
) {
	t.Parallel()

	testChain, hashes := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6304, 3001)

	ls := &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})
	ls.activeBlockfetchConnId = connId
	ls.selectedBlockfetchConnId = connId
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}

	requestCount := 0
	ls.config.BlockfetchRequestRangeFunc = func(
		ouroboros.ConnectionId,
		ocommon.Point,
		ocommon.Point,
	) (uint64, error) {
		requestCount++
		return 1, nil
	}

	require.NoError(
		t,
		restartQueuedBlockfetchAfterForkForTest(ls, connId, nil),
	)

	assert.Equal(
		t,
		1,
		requestCount,
		"a same-connection restart still issues a fresh dispatch",
	)
	assert.Nil(
		t,
		ls.nextBlockfetchRequest,
		"the pre-queued request must be discarded, not preserved or "+
			"promoted, by a same-connection restart",
	)
	assert.Equal(
		t,
		connId,
		ls.blockfetchDiscardConnId,
		"both the abandoned active batch and its pre-queued follow-up "+
			"must be filtered until they drain",
	)
	assert.Equal(t, 2, ls.blockfetchDiscardBatchesRemaining)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestHandleBlockfetchTimeoutDiscardsQueuedRequestRatherThanLeakingIt is item
// (e): a busy-timeout teardown must release a not-yet-streaming pre-queued
// request's in-flight bookkeeping (blockfetchRequestRangeCleanup's
// force-complete path, the same one it already used for the active and
// shadow requests) rather than leaking it forever.
func TestHandleBlockfetchTimeoutDiscardsQueuedRequestRatherThanLeakingIt(
	t *testing.T,
) {
	t.Parallel()

	testChain, hashes := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6305, 3001)

	ls := &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.activeBlockfetchConnId = connId
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})

	ls.chainsyncBlockfetchMutex.Lock()
	activeDone := ls.beginBlockfetchRequestLocked(connId)
	nextDone := ls.beginBlockfetchRequestLocked(connId)
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}
	ls.chainsyncBlockfetchMutex.Unlock()

	requestCount := 0
	ls.config.BlockfetchRequestRangeFunc = func(
		ouroboros.ConnectionId,
		ocommon.Point,
		ocommon.Point,
	) (uint64, error) {
		requestCount++
		return 1, nil
	}

	handleBlockfetchTimeoutForTest(ls, connId, nil)

	ls.chainsyncBlockfetchMutex.Lock()
	assert.Nil(
		t,
		ls.nextBlockfetchRequest,
		"a pre-queued request must not survive a timeout-driven teardown",
	)
	ls.chainsyncBlockfetchMutex.Unlock()

	select {
	case <-activeDone:
	default:
		t.Fatal(
			"the active request's in-flight channel must be released by " +
				"the timeout teardown",
		)
	}
	select {
	case <-nextDone:
	default:
		t.Fatal(
			"the pre-queued request's in-flight channel must be " +
				"released, not leaked, by the timeout teardown",
		)
	}

	assert.Equal(
		t,
		0,
		requestCount,
		"a timeout without another holder must not duplicate the range on the stalled connection",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestBlockfetchPipeliningAndShadowGatesAreDisjoint is item (d): pipelining
// (deep catch-up) and the near-tip shadow-peer strategy must never both be
// eligible for the same header-queue depth. startQueuedBlockfetchLockedWithWaitSignal
// gates both on the identical nearTip boolean, so this is definitionally true
// by construction there -- this test pins that both as a boundary-value
// property of the two constants, and as an observed property of the real
// dispatch path, so an edit that computes the two conditions independently
// (rather than reusing one boolean) is caught.
func TestBlockfetchPipeliningAndShadowGatesAreDisjoint(t *testing.T) {
	t.Parallel()

	for headerCount := range 2*shadowBlockfetchMaxHeaders + 1 {
		nearTip := headerCount <= shadowBlockfetchMaxHeaders
		pipeliningEligible := headerCount > shadowBlockfetchMaxHeaders
		assert.NotEqual(
			t,
			nearTip,
			pipeliningEligible,
			"headerCount=%d: the near-tip shadow gate and the deep-catchup "+
				"pipelining gate must be exact complements",
			headerCount,
		)
	}

	for _, tc := range []struct {
		name             string
		headerCount      int
		wantShadowProbed bool
	}{
		{"at shadow threshold", shadowBlockfetchMaxHeaders, true},
		{"one past shadow threshold", shadowBlockfetchMaxHeaders + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testChain, _ := buildDeepCatchupChain(t, tc.headerCount)
			connId := testChainsyncConnId(6306, 3001)
			shadowProbed := false
			ls := &LedgerState{
				chain: testChain,
				config: LedgerStateConfig{
					Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
					BlockfetchRequestRangeFunc: func(
						ouroboros.ConnectionId,
						ocommon.Point,
						ocommon.Point,
					) (uint64, error) {
						return 1, nil
					},
					PeersWithBlockFunc: func(
						ouroboros.ConnectionId,
						ocommon.Point,
					) []ouroboros.ConnectionId {
						shadowProbed = true
						return nil
					},
				},
			}
			ls.publishSnapshotsLocked()

			ls.chainsyncBlockfetchMutex.Lock()
			err := ls.startQueuedBlockfetchLocked(connId, nil)
			ls.chainsyncBlockfetchMutex.Unlock()
			require.NoError(t, err)

			assert.Equal(
				t,
				tc.wantShadowProbed,
				shadowProbed,
				"the shadow gate must probe for peers at exactly the "+
					"near-tip threshold and never once pipelining takes over",
			)

			ls.chainsyncBlockfetchMutex.Lock()
			ls.blockfetchRequestRangeCleanup()
			ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
			ls.chainsyncBlockfetchMutex.Unlock()
		})
	}
}

// buildPartiallyAppliedCatchupChain queues headers for slots
// [firstSlot, lastSlot] out of a 1..lastSlot hash chain, using the same hash
// derivation buildDeepCatchupChain uses. It models the header queue left
// behind by a batch that claimed a range but applied only part of it: headers
// pop only as their block is applied, so the queue head is the first
// unapplied header rather than the head the dispatch saw.
func buildPartiallyAppliedCatchupChain(
	t *testing.T,
	firstSlot, lastSlot int,
) (*chain.Chain, map[int]lcommon.Blake2b256) {
	t.Helper()
	testChain := newHeaderQueueChain(t)
	hashes := make(map[int]lcommon.Blake2b256, lastSlot)
	prevHash := lcommon.NewBlake2b256(nil)
	for i := 1; i <= lastSlot; i++ {
		hash := lcommon.NewBlake2b256(
			testHashBytes(fmt.Sprintf("deep-catchup-hdr-%d", i-1)),
		)
		hashes[i] = hash
		if i >= firstSlot {
			require.NoError(
				t,
				testChain.AddBlockHeader(context.Background(), mockHeader{
					hash:        hash,
					prevHash:    prevHash,
					blockNumber: uint64(i),
					slot:        uint64(i),
				}),
			)
		}
		prevHash = hash
	}
	require.Equal(t, lastSlot-firstSlot+1, testChain.HeaderCount())
	return testChain, hashes
}

// TestHandleEventBlockfetchBatchDoneRefusesPartiallyAppliedPromotion pins the
// precondition promotion actually needs. A completed batch applying at least
// one block does not mean it applied every header it claimed: a body that
// does not fit the chain tip is swallowed as "ignored" rather than returned
// (chain.BlockNotFitChainTipError, see the non-extending block handling), and a
// transport-shaped
// RangeErr can terminate a range after a partial delivery. Either leaves the
// rest of the claimed headers queued at the front.
//
// The pre-queued request starts *after* the claimed range, so promoting it
// there would leave the still-queued prefix with nothing fetching it: the
// promoted batch's bodies cannot be inserted ahead of it, and the pipeline
// refill -- which skips from the live queue head by the promoted request's
// own header count -- lands on a range overlapping both. Promotion must
// refuse unless the live queue head is exactly the request's own start.
func TestHandleEventBlockfetchBatchDoneRefusesPartiallyAppliedPromotion(
	t *testing.T,
) {
	t.Parallel()

	// The completed batch claimed slots 1..500 and applied only 1..30, so
	// slots 31..500 are still queued ahead of the pre-queued 501..600.
	const appliedSlots = 30
	testChain, hashes := buildPartiallyAppliedCatchupChain(
		t,
		appliedSlots+1,
		BlockfetchBatchSize+100,
	)
	connId := testChainsyncConnId(6307, 3001)

	var requests []deepCatchupRequest
	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       connId,
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				start ocommon.Point,
				end ocommon.Point,
			) (uint64, error) {
				requests = append(requests, deepCatchupRequest{
					connId: gotConnId,
					start:  start,
					end:    end,
				})
				return uint64(len(requests)), nil
			},
		},
	}
	ls.publishSnapshotsLocked()
	ls.batchBlocksApplied = appliedSlots

	ls.chainsyncBlockfetchMutex.Lock()
	ls.activeBlockfetchRequestDone = ls.beginBlockfetchRequestLocked(connId)
	nextDone := ls.beginBlockfetchRequestLocked(connId)
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:    connId,
		requestId: 2,
		done:      nextDone,
		headerStart: ocommon.NewPoint(
			BlockfetchBatchSize+1,
			hashes[BlockfetchBatchSize+1].Bytes(),
		),
		headerEnd: ocommon.NewPoint(
			BlockfetchBatchSize+100,
			hashes[BlockfetchBatchSize+100].Bytes(),
		),
		headerCount: 100,
	}
	ls.chainsyncBlockfetchMutex.Unlock()

	queueHead, _, available := ls.chain.HeaderRangeAfter(0, 1)
	require.Equal(t, BlockfetchBatchSize+100-appliedSlots, available+
		ls.chain.HeaderCount()-1)
	require.Equal(
		t,
		uint64(appliedSlots+1),
		queueHead.Slot,
		"fixture: the queue head must be the first unapplied header",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		BatchDone:    true,
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)

	ls.chainsyncBlockfetchMutex.Lock()
	assert.Nil(
		t,
		ls.nextBlockfetchRequest,
		"a request whose start is no longer the queue head must not be "+
			"promoted or left pre-queued",
	)
	assert.Equal(
		t,
		connId,
		ls.blockfetchDiscardConnId,
		"the refused request's late terminal event must be filtered",
	)
	ls.chainsyncBlockfetchMutex.Unlock()
	requireBlockfetchReservationOpen(t, nextDone)

	// Unblock and drain the fresh-dispatch continuation the refusal falls
	// through to, then check what it asked the peer for.
	ls.chainsyncBlockfetchMutex.Lock()
	err = ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		BatchDone:    true,
	}, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	ls.blockfetchContinuationMu.Lock()
	ls.blockfetchContinuationWG.Wait()
	ls.blockfetchContinuationMu.Unlock()

	require.NotEmpty(
		t,
		requests,
		"the refusal must fall through to a fresh dispatch",
	)
	assert.Equal(
		t,
		uint64(appliedSlots+1),
		requests[0].start.Slot,
		"the fresh dispatch must start at the first still-queued header, "+
			"not past the range the partially applied batch abandoned",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestBlockfetchRequestRangeCleanupFiltersAbandonedQueuedRequest pins the
// other half of abandoning a pre-queued request: releasing its in-flight
// bookkeeping is not enough. Unlike the active batch, whose terminal event
// has already been handled on the paths that reach this cleanup from
// handleEventBlockfetchBatchDone, a pre-queued request is still outstanding
// with the peer. Dropping it without arming the discard latch lets its own
// later terminal event be accepted as the replacement batch's completion on
// a same-connection redispatch, completing that batch with nothing applied.
func TestBlockfetchRequestRangeCleanupFiltersAbandonedQueuedRequest(
	t *testing.T,
) {
	t.Parallel()

	testChain, hashes := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6308, 3001)

	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       connId,
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}
	ls.blockfetchRequestRangeCleanup()
	discardConnId := ls.blockfetchDiscardConnId
	discardRemaining := ls.blockfetchDiscardBatchesRemaining
	ls.chainsyncBlockfetchMutex.Unlock()

	assert.Equal(
		t,
		connId,
		discardConnId,
		"cleanup must arm the discard latch for the still-outstanding "+
			"pre-queued request it abandons",
	)
	assert.Equal(t, 1, discardRemaining)

	// A replacement batch on the same connection: the abandoned request's own
	// terminal event arrives first (gouroboros resolves one connection's
	// requests FIFO) and must not complete it.
	ls.chainsyncBlockfetchMutex.Lock()
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})
	replacementReadyChan := ls.chainsyncBlockfetchReadyChan
	ls.batchBlocksApplied = 0
	err := ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		BatchDone:    true,
	}, nil)
	stillActive := ls.chainsyncBlockfetchReadyChan
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	assert.Equal(
		t,
		replacementReadyChan,
		stillActive,
		"the abandoned request's late terminal event must be filtered, not "+
			"accepted as the replacement batch's completion",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// requireBlockfetchReservationOpen fails if done, a refused pre-queued
// request's blockfetchRequestsInFlight entry, was released before that
// request's own terminal event. The continuation worker a refusal spawns waits
// on this entry before dispatching, so releasing it early lets the worker
// dispatch and pre-queue a new request while the test is still asserting on
// the refusal's own state.
func requireBlockfetchReservationOpen(t *testing.T, done chan struct{}) {
	t.Helper()
	select {
	case <-done:
		require.FailNow(
			t,
			"the refused request's reservation must stay held until its "+
				"own terminal event drains it",
		)
	default:
	}
}

// TestBlockfetchPrefetchFinishedBeforeDispatchReturnsKeepsNextBatch covers a
// pre-queued request whose terminal event the ledger handles before its own
// dispatch returns: the active batch ends while the dispatch is outside the
// mutex, and the peer answers the pre-queued range at once. Nothing of that
// request is left outstanding, so the discard latch must stay clear; armed, it
// drops the next batch dispatched on the connection instead.
func TestBlockfetchPrefetchFinishedBeforeDispatchReturnsKeepsNextBatch(
	t *testing.T,
) {
	t.Parallel()

	testChain, _ := buildDeepCatchupChain(t, BlockfetchBatchSize+50)
	connId := testChainsyncConnId(6309, 3001)

	var ls *LedgerState
	var requestCount uint64
	var interleaveErr error
	ls = &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				_ ocommon.Point,
				_ ocommon.Point,
			) (uint64, error) {
				requestCount++
				if requestCount == 2 {
					// The pre-queued dispatch is outside the mutex: the
					// active batch ends, then both requests' BatchDone
					// events arrive in send order.
					ls.chainsyncBlockfetchMutex.Lock()
					ls.blockfetchRequestRangeCleanup()
					for _, requestId := range []uint64{1, 2} {
						if err := ls.handleEventBlockfetchBatchDone(
							BlockfetchEvent{
								ConnectionId: gotConnId,
								BatchDone:    true,
								RequestId:    requestId,
							},
							nil,
						); err != nil && interleaveErr == nil {
							interleaveErr = err
						}
					}
					ls.chainsyncBlockfetchMutex.Unlock()
				}
				return requestCount, nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.startQueuedBlockfetchLocked(connId, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	require.NoError(t, interleaveErr)
	require.Equal(t, uint64(2), requestCount)

	// The next batch on the same connection sends request 3.
	ls.chainsyncBlockfetchMutex.Lock()
	err = ls.startQueuedBlockfetchLocked(connId, nil)
	nextBatchCurrent := ls.blockfetchEventCurrent(BlockfetchEvent{
		ConnectionId: connId,
		RequestId:    3,
	})
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	require.Equal(t, uint64(4), requestCount)
	assert.True(
		t,
		nextBatchCurrent,
		"the next batch's own blocks must be accepted, not discarded for a "+
			"request that had already finished",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestBlockfetchSecondTeardownLeavesUnboundPrefetchHoldingConnection covers a
// teardown that runs with no active request after the active batch's own
// cleanup, while a pre-queued request's dispatch is still outside the mutex.
// That request is outstanding with the peer and its ID is not bound yet, so
// the teardown must neither forget it nor free the connection for another
// batch: its late events would otherwise be accepted as the next batch's.
func TestBlockfetchSecondTeardownLeavesUnboundPrefetchHoldingConnection(
	t *testing.T,
) {
	t.Parallel()

	testChain, _ := buildDeepCatchupChain(t, BlockfetchBatchSize+50)
	connId := testChainsyncConnId(6310, 3001)

	var ls *LedgerState
	var requestCount atomic.Uint64
	ls = &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				_ ouroboros.ConnectionId,
				_ ocommon.Point,
				_ ocommon.Point,
			) (uint64, error) {
				count := requestCount.Add(1)
				if count == 2 {
					// The pre-queued dispatch is outside the mutex: the
					// active batch is cleaned up, then a resync tears
					// down again with no active request left.
					ls.chainsyncBlockfetchMutex.Lock()
					ls.blockfetchRequestRangeCleanup()
					ls.blockfetchRequestRangeCleanup()
					ls.chainsyncBlockfetchMutex.Unlock()
				}
				return count, nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.startQueuedBlockfetchLocked(connId, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	require.Equal(t, uint64(2), requestCount.Load())

	// The released active request answers first and is dropped.
	require.NoError(t, handleEventBlockfetchBatchDoneForTest(
		ls,
		BlockfetchEvent{
			ConnectionId: connId,
			BatchDone:    true,
			RequestId:    1,
		},
		nil,
	))

	// The next batch on the connection must wait for the pre-queued request
	// to drain.
	waitStarted := make(chan struct{})
	startReturned := make(chan error, 1)
	go func() {
		startReturned <- startQueuedBlockfetchWithWaitSignalForTest(
			ls,
			connId,
			nil,
			waitStarted,
		)
	}()
	select {
	case <-waitStarted:
	case err := <-startReturned:
		t.Fatalf(
			"next batch dispatched while the pre-queued request is "+
				"outstanding (err=%v)",
			err,
		)
	case <-time.After(10 * time.Second):
		t.Fatal("timeout waiting for the next batch to start waiting")
	}

	// The pre-queued request's own BatchDone drains it and releases the wait.
	require.NoError(t, handleEventBlockfetchBatchDoneForTest(
		ls,
		BlockfetchEvent{
			ConnectionId: connId,
			BatchDone:    true,
			RequestId:    2,
		},
		nil,
	))
	require.NoError(t, testutil.RequireReceive(
		t,
		startReturned,
		10*time.Second,
		"next batch dispatch after the pre-queued request drained",
	))

	ls.chainsyncBlockfetchMutex.Lock()
	nextBatchCurrent := ls.blockfetchEventCurrent(BlockfetchEvent{
		ConnectionId: connId,
		RequestId:    3,
	})
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
	assert.True(
		t,
		nextBatchCurrent,
		"the next batch's own blocks must be accepted once the pre-queued "+
			"request has drained",
	)
}

// TestBlockfetchSecondTeardownRecordsBoundAbandonedRequest covers a teardown
// with no active request that finds an abandoned request whose ID is bound:
// the prefetch landed after its batch ended and is latched. The teardown frees
// the connection, so the next batch starts while the request is still
// outstanding with the peer; its late BatchDone must drain the latch rather
// than release the next batch's own entry, which has no ID yet.
func TestBlockfetchSecondTeardownRecordsBoundAbandonedRequest(
	t *testing.T,
) {
	t.Parallel()

	testChain, _ := buildDeepCatchupChain(t, BlockfetchBatchSize+50)
	connId := testChainsyncConnId(6311, 3001)
	key := connIdKey(connId)

	var ls *LedgerState
	var requestCount atomic.Uint64
	var trackedBefore, trackedAfter int
	var handleErr error
	ls = &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				gotConnId ouroboros.ConnectionId,
				_ ocommon.Point,
				_ ocommon.Point,
			) (uint64, error) {
				count := requestCount.Add(1)
				switch count {
				case 2:
					// The active batch ends while the prefetch dispatch is
					// outside the mutex.
					ls.chainsyncBlockfetchMutex.Lock()
					ls.blockfetchRequestRangeCleanup()
					ls.chainsyncBlockfetchMutex.Unlock()
				case 3:
					// The next batch's dispatch is outside the mutex and its
					// request has no ID yet when the abandoned requests'
					// terminal events arrive.
					ls.chainsyncBlockfetchMutex.Lock()
					trackedBefore = len(ls.blockfetchRequestsInFlight[key])
					for _, requestId := range []uint64{1, 2} {
						if err := ls.handleEventBlockfetchBatchDone(
							BlockfetchEvent{
								ConnectionId: gotConnId,
								BatchDone:    true,
								RequestId:    requestId,
							},
							nil,
						); err != nil && handleErr == nil {
							handleErr = err
						}
					}
					trackedAfter = len(ls.blockfetchRequestsInFlight[key])
					ls.chainsyncBlockfetchMutex.Unlock()
				}
				return count, nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.startQueuedBlockfetchLocked(connId, nil)
	require.NoError(t, err)
	// A resync tears down again with no active request.
	ls.blockfetchRequestRangeCleanup()
	err = ls.startQueuedBlockfetchLocked(connId, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	require.NoError(t, handleErr)
	require.GreaterOrEqual(t, requestCount.Load(), uint64(3))
	require.Equal(t, 1, trackedBefore)
	assert.Equal(
		t,
		trackedBefore,
		trackedAfter,
		"an abandoned request's BatchDone must not release the next "+
			"batch's entry",
	)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
}

// TestFailedPrimarySendKeepsAbandonedRequestDiscardCount covers a primary
// dispatch that fails on a connection where an earlier, abandoned request
// still owes the discard latch its terminal event. The failed send never
// reached the peer and owns no part of that count, so the count must survive
// it; cleared, the abandoned request's late events are no longer filtered.
func TestFailedPrimarySendKeepsAbandonedRequestDiscardCount(t *testing.T) {
	t.Parallel()

	const abandonedRequestId = 7

	testChain, hashes := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6309, 3001)
	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       connId,
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				ouroboros.ConnectionId,
				ocommon.Point,
				ocommon.Point,
			) (uint64, error) {
				return 0, errors.New("failed to enqueue blockfetch request")
			},
		},
	}
	ls.publishSnapshotsLocked()

	// A teardown abandons a bound pre-queued request still outstanding with
	// the peer, so the latch owes one count to that request's terminal event.
	ls.chainsyncBlockfetchMutex.Lock()
	nextDone := ls.beginBlockfetchRequestLocked(connId)
	ls.bindBlockfetchRequestIdLocked(connId, nextDone, abandonedRequestId)
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:      connId,
		requestId:   abandonedRequestId,
		done:        nextDone,
		headerStart: ocommon.NewPoint(51, hashes[50].Bytes()),
		headerEnd:   ocommon.NewPoint(80, hashes[79].Bytes()),
		headerCount: 30,
	}
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()

	err := startQueuedBlockfetchForTest(ls, connId, nil)
	require.Error(t, err)

	ls.chainsyncBlockfetchMutex.Lock()
	discardConnId := ls.blockfetchDiscardConnId
	discardRemaining := ls.blockfetchDiscardBatchesRemaining
	ls.chainsyncBlockfetchMutex.Unlock()
	assert.Equal(
		t,
		connId,
		discardConnId,
		"a failed send must not open the latch an abandoned request armed",
	)
	assert.Equal(
		t,
		1,
		discardRemaining,
		"a failed send must leave the abandoned request's count owed",
	)

	// The abandoned request's own late terminal event drains its count.
	ls.chainsyncBlockfetchMutex.Lock()
	err = ls.handleEventBlockfetchBatchDone(BlockfetchEvent{
		ConnectionId: connId,
		RequestId:    abandonedRequestId,
		BatchDone:    true,
	}, nil)
	discardConnId = ls.blockfetchDiscardConnId
	discardRemaining = ls.blockfetchDiscardBatchesRemaining
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err)
	assert.Equal(t, ouroboros.ConnectionId{}, discardConnId)
	assert.Equal(t, 0, discardRemaining)
}

// TestFailedPrimarySendDrainsCountRestartLatched covers the count a failed
// send does own: a same-connection fork restart abandons the batch while its
// send is outside the mutex, latching one count for a request that never
// reaches the peer. No terminal event will drain it, so the failed send must,
// or the restart's replacement batch is dropped as the abandoned one.
func TestFailedPrimarySendDrainsCountRestartLatched(t *testing.T) {
	t.Parallel()

	testChain, _ := buildDeepCatchupChain(t, 80)
	connId := testChainsyncConnId(6310, 3001)
	var (
		ls         *LedgerState
		sends      atomic.Int32
		restartErr = make(chan error, 1)
	)

	// The first send restarts the batch on its own connection before failing;
	// the restart then waits for that send's request to drain and sends again.
	requestRange := func(
		ouroboros.ConnectionId,
		ocommon.Point,
		ocommon.Point,
	) (uint64, error) {
		if sends.Add(1) > 1 {
			return uint64(sends.Load()), nil
		}

		go func() {
			restartErr <- restartQueuedBlockfetchAfterForkForTest(ls, connId, nil)
		}()

		require.Eventually(t, func() bool {
			ls.chainsyncBlockfetchMutex.Lock()
			defer ls.chainsyncBlockfetchMutex.Unlock()

			return ls.chainsyncBlockfetchReadyChan == nil
		}, 5*time.Second, 5*time.Millisecond)

		return 0, errors.New("failed to enqueue blockfetch request")
	}
	ls = &LedgerState{
		chain: testChain,
		config: LedgerStateConfig{
			Logger:                     slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: requestRange,
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	err := ls.startQueuedBlockfetchLocked(connId, nil)
	ls.chainsyncBlockfetchMutex.Unlock()
	require.NoError(t, err, "a send the restart superseded reports no error")
	require.NoError(t, testutil.RequireReceive(
		t,
		restartErr,
		5*time.Second,
		"the restart must dispatch its replacement batch",
	))

	ls.chainsyncBlockfetchMutex.Lock()
	discardConnId := ls.blockfetchDiscardConnId
	discardRemaining := ls.blockfetchDiscardBatchesRemaining
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
	assert.Equal(
		t,
		ouroboros.ConnectionId{},
		discardConnId,
		"the failed send must drain the count the restart latched for it",
	)
	assert.Equal(t, 0, discardRemaining)
}
