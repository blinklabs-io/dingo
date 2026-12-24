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
	"io"
	"log/slog"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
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
	handleBlockfetchTimeoutForTest(ls, connId, &pending)
	ls.activeBlockfetchConnId = connId
	handleBlockfetchTimeoutForTest(ls, connId, &pending)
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

func TestBlockfetchFirstBlockReplacesEscalatedNearTipWatchdog(t *testing.T) {
	t.Parallel()

	connId := testChainsyncConnId(6000, 3001)
	ls := newNearTipEscalationLedger(t, connId)
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})
	cacheEpochWithoutNonce(t, ls, 100)

	ls.chainsyncBlockfetchMutex.Lock()
	ls.armBlockfetchTimeoutForLocked(connId, 2*blockfetchNearTipTimeout)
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
	ls.pendingBlockfetchEvents = nil
	ls.blockfetchRequestRangeCleanup()
	ls.chainsyncBlockfetchMutex.Unlock()
}
