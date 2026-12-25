// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ledger

import (
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newNearTipEscalationLedger(
	t *testing.T,
	connId ouroboros.ConnectionId,
) *LedgerState {
	t.Helper()
	testChain, _ := buildDeepCatchupChain(t, 1)
	return &LedgerState{
		chain:                    testChain,
		activeBlockfetchConnId:   connId,
		selectedBlockfetchConnId: connId,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
}

// armedNearTipTimeout arms the watchdog the way a dispatch does and returns
// the first-block bound it chose. The timer is stopped by the cleanup, so no
// callback can run.
func armedNearTipTimeout(
	ls *LedgerState,
	connId ouroboros.ConnectionId,
) time.Duration {
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	ls.armBlockfetchTimeoutLocked(connId)
	timeout := ls.activeBlockfetchTimeout
	ls.blockfetchRequestRangeCleanup()
	return timeout
}

func TestNearTipFirstBlockTimeoutEscalatesPerRangeUpToBusy(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)

	want := []time.Duration{
		blockfetchNearTipTimeout,
		2 * blockfetchNearTipTimeout,
		4 * blockfetchNearTipTimeout,
		blockfetchBusyTimeout,
		blockfetchBusyTimeout,
	}
	for i, expected := range want {
		assert.Equal(
			t,
			expected,
			armedNearTipTimeout(ls, connId),
			"first-block bound before timeout %d",
			i+1,
		)
		var pending pendingPublishes
		handleBlockfetchTimeoutForTest(ls, connId, &pending)
		ls.activeBlockfetchConnId = connId
	}
}

func TestNearTipTimeoutEscalationResetsOnRangeProgress(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)
	start, _ := ls.chain.HeaderRange(BlockfetchBatchSize)
	var pending pendingPublishes
	for range 2 {
		armedNearTipTimeout(ls, connId)
		handleBlockfetchTimeoutForTest(ls, connId, &pending)
		ls.activeBlockfetchConnId = connId
	}
	require.Equal(
		t,
		4*blockfetchNearTipTimeout,
		armedNearTipTimeout(ls, connId),
	)

	// Progress on another range says nothing about the stuck one.
	ls.noteBlockfetchRangeProgress(ocommon.NewPoint(start.Slot+1, []byte{9}))
	assert.Equal(
		t,
		4*blockfetchNearTipTimeout,
		armedNearTipTimeout(ls, connId),
	)

	ls.noteBlockfetchRangeProgress(start)
	assert.Equal(
		t,
		blockfetchNearTipTimeout,
		armedNearTipTimeout(ls, connId),
	)
}

func TestNearTipTimeoutEscalationIgnoresOtherRangeAndBulk(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)
	ls.nearTipTimeoutEscalation = nearTipTimeoutEscalationState{
		slot:   1 << 40,
		hash:   "other range",
		misses: 3,
	}
	assert.Equal(
		t,
		blockfetchNearTipTimeout,
		armedNearTipTimeout(ls, connId),
	)

	bulkChain, _ := buildDeepCatchupChain(t, shadowBlockfetchMaxHeaders+1)
	bulk := &LedgerState{chain: bulkChain}
	start, _ := bulkChain.HeaderRange(BlockfetchBatchSize)
	bulk.nearTipTimeoutEscalation = nearTipTimeoutEscalationState{
		slot:   start.Slot,
		hash:   string(start.Hash),
		misses: 1,
	}
	assert.Equal(t, blockfetchBusyTimeout, bulk.blockfetchTimeoutLocked())
}

func TestNearTipTimeoutAfterFirstBlockDoesNotEscalate(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)
	ls.firstBlockReceived = true
	var pending pendingPublishes
	handleBlockfetchTimeoutForTest(ls, connId, &pending)
	assert.Equal(
		t,
		blockfetchNearTipTimeout,
		armedNearTipTimeout(ls, connId),
	)
}

func TestBlockfetchFirstBlockReplacesNearTipWatchdog(t *testing.T) {
	t.Parallel()

	// misses 0..3 arm 5s, 10s, 20s and the 30s cap. Every one is the
	// first-block watchdog and the first block must replace it, including at
	// the cap where the duration already equals the streaming bound.
	for misses, wantArmed := range []time.Duration{
		blockfetchNearTipTimeout,
		2 * blockfetchNearTipTimeout,
		4 * blockfetchNearTipTimeout,
		blockfetchBusyTimeout,
	} {
		t.Run(wantArmed.String(), func(t *testing.T) {
			t.Parallel()

			connId := testChainsyncConnId(6000, 3001)
			ls := newNearTipEscalationLedger(t, connId)
			ls.chainsyncBlockfetchReadyChan = make(chan struct{})
			cacheEpochWithoutNonce(t, ls, 100)
			start, _ := ls.chain.HeaderRange(BlockfetchBatchSize)
			if misses > 0 {
				ls.nearTipTimeoutEscalation = nearTipTimeoutEscalationState{
					slot:   start.Slot,
					hash:   string(start.Hash),
					misses: misses,
				}
			}

			ls.chainsyncBlockfetchMutex.Lock()
			ls.armBlockfetchTimeoutLocked(connId)
			armedGeneration := ls.chainsyncBlockfetchTimerGeneration
			require.Equal(t, wantArmed, ls.activeBlockfetchTimeout)
			ls.chainsyncBlockfetchMutex.Unlock()
			require.NoError(t, handleEventBlockfetchBlockDeferred(
				ls,
				BlockfetchEvent{
					ConnectionId: connId,
					Block:        &mockBabbageBlock{slot: 1},
					RawBlock:     []byte{0x01},
					Point:        ocommon.NewPoint(1, []byte{0x01}),
				},
				nil,
			))
			ls.chainsyncBlockfetchMutex.Lock()
			assert.Equal(t, blockfetchBusyTimeout, ls.activeBlockfetchTimeout)
			assert.Greater(
				t,
				ls.chainsyncBlockfetchTimerGeneration,
				armedGeneration,
				"first block must replace the near-tip watchdog",
			)
			ls.pendingBlockfetchEvents = nil
			ls.blockfetchRequestRangeCleanup()
			ls.chainsyncBlockfetchMutex.Unlock()
		})
	}
}

func TestNearTipMissRecordedFromDispatchedRange(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)
	start, _ := ls.chain.HeaderRange(BlockfetchBatchSize)

	// Dispatched with one queued header, then headers arrive during the
	// fetch until the queue exceeds the near-tip window.
	armedNearTipTimeout(ls, connId)
	prev := lcommon.NewBlake2b256(
		testHashBytes("deep-catchup-hdr-0"),
	)
	for i := 1; i <= shadowBlockfetchMaxHeaders; i++ {
		hash := lcommon.NewBlake2b256(
			testHashBytes(fmt.Sprintf("late-hdr-%d", i)),
		)
		require.NoError(t, ls.chain.AddBlockHeader(
			t.Context(),
			mockHeader{
				hash:        hash,
				prevHash:    prev,
				blockNumber: uint64(i + 1),
				slot:        uint64(i + 1),
			},
		))
		prev = hash
	}
	require.Greater(
		t,
		ls.chain.HeaderCount(),
		shadowBlockfetchMaxHeaders,
	)

	var pending pendingPublishes
	handleBlockfetchTimeoutForTest(ls, connId, &pending)
	assert.True(t, ls.nearTipTimeoutEscalation.matches(start))
	assert.Equal(t, 1, ls.nearTipTimeoutEscalation.misses)
}

func TestBulkDispatchTimeoutIsNotNearTipMiss(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	bulkChain, _ := buildDeepCatchupChain(t, shadowBlockfetchMaxHeaders+1)
	ls := &LedgerState{
		chain:                    bulkChain,
		activeBlockfetchConnId:   connId,
		selectedBlockfetchConnId: connId,
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		},
	}
	require.Equal(t, blockfetchBusyTimeout, armedNearTipTimeout(ls, connId))
	var pending pendingPublishes
	handleBlockfetchTimeoutForTest(ls, connId, &pending)
	assert.Zero(t, ls.nearTipTimeoutEscalation.misses)
}
