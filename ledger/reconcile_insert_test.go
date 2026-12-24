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
	"io"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// divergeChainFromLedger puts the primary chain on a same-height fork of the
// ledger's tip, so the ledger tip is off the chain and reconciliation rewinds
// the chain to the fixture's ancestor. It returns a block that extends the
// fork, as a batch fetched before the rewind would deliver it.
func divergeChainFromLedger(
	t *testing.T,
	f *chainsyncRollbackFixture,
) gledger.Block {
	t.Helper()
	forkHash := testHashBytes("reconcile-fork")
	require.NoError(t, f.ls.chain.Rollback(context.Background(), f.ancestorTip.Point))
	require.NoError(t, f.ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{{
		Slot:        f.currentTip.Point.Slot + 5,
		Hash:        forkHash,
		BlockNumber: f.currentTip.BlockNumber,
		Type:        1,
		PrevHash:    f.ancestorTip.Point.Hash,
		Cbor:        []byte{0x80},
	}}))

	return extendingTestBlock(t, forkHash, f.currentTip.BlockNumber+1, f.currentTip.Point.Slot+10)
}

// extendingTestBlock returns a block numbered blockNumber at slot whose parent
// is prevHash.
func extendingTestBlock(
	t *testing.T,
	prevHash []byte,
	blockNumber, slot uint64,
) gledger.Block {
	t.Helper()

	var prev lcommon.Blake2b256
	copy(prev[:], prevHash)

	return newSiblingTestBlock(t, blockNumber, slot, prev, 0x44, 0x44, 1)
}

// holdChainUpdates parks the chain's next chain.update publish: it fills a
// one-slot blocking subscription, so a rewind that publishes after it
// truncates the chain waits there until the subscription drains or ends.
func holdChainUpdates(t *testing.T, bus *event.EventBus) (<-chan event.Event, func()) {
	t.Helper()
	subId, updates := bus.SubscribeWithBufferPolicy(
		chain.ChainUpdateEventType,
		1,
		event.SubscriberBackpressureBlock,
	)
	require.NotNil(t, updates)

	end := sync.OnceFunc(func() { bus.Unsubscribe(chain.ChainUpdateEventType, subId) })
	t.Cleanup(end)
	bus.Publish(
		chain.ChainUpdateEventType,
		event.NewEvent(chain.ChainUpdateEventType, struct{}{}),
	)

	return updates, end
}

// rewindToTruncation runs rewind on its own goroutine and returns once the
// chain tip is at point, with rewind parked in the chain.update publish that
// follows the truncation. The returned function lets it finish and returns its
// error.
func rewindToTruncation(
	t *testing.T,
	f *chainsyncRollbackFixture,
	bus *event.EventBus,
	rewind func() error,
) func() error {
	t.Helper()
	updates, end := holdChainUpdates(t, bus)

	var wg sync.WaitGroup
	joinBeforeFixtureClose(t, &wg, end)
	done := make(chan error, 1)
	wg.Go(func() { done <- rewind() })

	testutil.WaitForCondition(t, func() bool {
		return pointMatches(f.ls.chain.Tip().Point, f.ancestorTip.Point)
	}, testutil.AsyncWait, "the rewind truncating the chain")

	return func() error {
		for {
			select {
			case err := <-done:
				return err
			case <-updates:
			}
		}
	}
}

// requireNotCharged flushes the pending blockfetch blocks and requires that
// none was charged to the batch's peer as a non-extending block.
func requireNotCharged(t *testing.T, ls *LedgerState) {
	t.Helper()
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	require.NoError(t, ls.flushPendingBlockfetchBlocksDeferred(nil))

	_, charged := ls.nonExtendingBlockRejections[connIdKey(testRecycleConnId())]
	require.False(t, charged,
		"a block fetched against the pre-rewind chain must be dropped as stale, not charged as non-extending")
}

// TestReconcileExcludesInsert: the primary-chain/ledger reconciliation
// truncates the chain, so an add of a batch requested before it must be
// refused by the chain's admission check rather than offered to the rewound
// tip.
func TestReconcileExcludesInsert(t *testing.T) {
	t.Parallel()
	f := newChainsyncRollbackFixture(t)
	ls := f.ls
	blk := divergeChainFromLedger(t, f)
	stageInFlightBlockfetchBatch(t, ls, blk)

	require.NoError(t, ls.reconcilePrimaryChainTipWithLedgerTip(t.Context()))
	require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)

	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	_, err := ls.chain.AddBlockWithPointDeferredIf(
		t.Context(),
		blk,
		ocommon.NewPoint(blk.SlotNumber(), blk.Hash().Bytes()),
		nil,
		ls.blockfetchBatchStillCurrent,
	)

	require.ErrorIs(t, err, chain.ErrBlockAddNotAdmitted,
		"the rewind supersedes batches requested before it")
	require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)
}

// TestInsertAfterReconcileIsStaleNotNonExtending: blocks of a batch requested
// before the reconciliation rewound the chain extend the old tip. The flush
// must drop them as stale, not offer them to the chain and charge the honest
// peer a non-extending block.
func TestInsertAfterReconcileIsStaleNotNonExtending(t *testing.T) {
	t.Parallel()
	f := newChainsyncRollbackFixture(t)
	ls := f.ls
	blk := divergeChainFromLedger(t, f)
	stageInFlightBlockfetchBatch(t, ls, blk)

	require.NoError(t, ls.reconcilePrimaryChainTipWithLedgerTip(t.Context()))
	require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)

	requireNotCharged(t, ls)
	require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)
}

// TestReconcileRefusedKeepsGeneration: a reconciliation refused before it
// deleted anything leaves a batch in flight current, so it is not discarded
// for a rewind that never happened.
func TestReconcileRefusedKeepsGeneration(t *testing.T) {
	t.Parallel()
	f := newChainsyncRollbackFixture(t)
	ls := f.ls
	blk := divergeChainFromLedger(t, f)
	stageInFlightBlockfetchBatch(t, ls, blk)
	ls.mithrilLedgerSlot = f.ancestorTip.Point.Slot + 1
	before := ls.chainRollbackGeneration.Load()
	tipBefore := ls.chain.Tip()

	err := ls.reconcilePrimaryChainTipWithLedgerTip(t.Context())

	require.ErrorIs(t, err, ErrRollbackExceedsMithrilBoundary)
	require.Equal(t, tipBefore, ls.chain.Tip(), "the refused rewind left the chain alone")
	require.Equal(t, before, ls.chainRollbackGeneration.Load(),
		"a refused reconciliation supersedes no batch")

	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	require.True(t, ls.blockfetchBatchStillCurrent(),
		"a refused reconciliation supersedes no batch")
}

// TestBatchDispatchedDuringReconcileRewindIsNotCharged: the reconciliation
// does not hold chainsyncBlockfetchMutex across its rewind, so a batch can be
// requested against the pre-rewind chain after every rollback generation
// change that precedes the truncation, and be flushed while the rewind is
// still publishing. Its blocks must not be charged to the peer.
func TestBatchDispatchedDuringReconcileRewindIsNotCharged(t *testing.T) {
	t.Parallel()
	bus := event.NewEventBus(nil, nil)
	f := newChainsyncRollbackFixtureWithBus(t, bus)
	ls := f.ls
	blk := divergeChainFromLedger(t, f)
	stageInFlightBlockfetchBatch(t, ls, blk)

	finish := rewindToTruncation(t, f, bus, func() error {
		return ls.reconcilePrimaryChainTipWithLedgerTip(context.Background())
	})

	// The request read the rollback generation after its last change before
	// the truncation, and its headers before the truncation.
	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchBatchChainGeneration = ls.chainRollbackGeneration.Load()
	ls.chainsyncBlockfetchMutex.Unlock()

	requireNotCharged(t, ls)
	require.NoError(t, finish())
}

// TestBatchDispatchedAfterReconcileRewindIsKept: a batch requested once the
// reconciliation has truncated the chain is fetched against the rewound
// chain, so its blocks extend the chain.
func TestBatchDispatchedAfterReconcileRewindIsKept(t *testing.T) {
	t.Parallel()
	bus := event.NewEventBus(nil, nil)
	f := newChainsyncRollbackFixtureWithBus(t, bus)
	ls := f.ls
	divergeChainFromLedger(t, f)

	finish := rewindToTruncation(t, f, bus, func() error {
		return ls.reconcilePrimaryChainTipWithLedgerTip(context.Background())
	})
	blk := extendingTestBlock(t, f.ancestorTip.Point.Hash, f.ancestorTip.BlockNumber+1, f.ancestorTip.Point.Slot+7)
	stageInFlightBlockfetchBatch(t, ls, blk)
	require.NoError(t, finish())

	requireNotCharged(t, ls)
	require.Equal(t, blk.Hash().Bytes(), ls.chain.Tip().Point.Hash,
		"a batch requested against the rewound chain is applied")
}

// TestBatchDispatchedDuringRecoveryRewindIsNotCharged: recovering a pending
// rollback intent rewinds the chain without chainsyncBlockfetchMutex, so a
// batch requested against the pre-rewind chain after every rollback
// generation change that precedes the truncation must not be charged to its
// peer when it is flushed while the rewind is still publishing.
func TestBatchDispatchedDuringRecoveryRewindIsNotCharged(t *testing.T) {
	t.Parallel()
	bus := event.NewEventBus(nil, nil)
	f := newChainsyncRollbackFixtureWithBus(t, bus)
	ls := f.ls
	block, err := database.BlockByPoint(t.Context(), ls.db, f.currentTip.Point)
	require.NoError(t, err)
	require.NoError(t, persistRollbackIntent(
		ls.db, f.ancestorTip.Point, []models.Block{block}, nil,
	))
	stageInFlightBlockfetchBatch(t, ls, extendingTestBlock(
		t, f.currentTip.Point.Hash, f.currentTip.BlockNumber+1, f.currentTip.Point.Slot+10,
	))

	finish := rewindToTruncation(t, f, bus, func() error {
		return ls.recoverRollbackIntent(context.Background())
	})

	// The request read the rollback generation after its last change before
	// the truncation, and its headers before the truncation.
	ls.chainsyncBlockfetchMutex.Lock()
	ls.blockfetchBatchChainGeneration = ls.chainRollbackGeneration.Load()
	ls.chainsyncBlockfetchMutex.Unlock()

	requireNotCharged(t, ls)
	require.NoError(t, finish())
}

// TestRecoveryRewindsSupersedeBatch: the replay recoveries truncate the chain
// under chainsyncBlockfetchMutex, so a batch requested before them extends a
// tip that is gone. Its blocks must be dropped as stale, not charged to the
// peer as non-extending.
func TestRecoveryRewindsSupersedeBatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		rewind func(ls *LedgerState, point ocommon.Point) (bool, error)
	}{
		{"within the security parameter", (*LedgerState).rollbackPrimaryChainWithinSecurityParam},
		{"in security parameter windows", (*LedgerState).rollbackPrimaryChainInSecurityParamWindows},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := newChainsyncRollbackFixture(t)
			ls := f.ls
			stageInFlightBlockfetchBatch(t, ls, extendingTestBlock(
				t, f.currentTip.Point.Hash, f.currentTip.BlockNumber+1, f.currentTip.Point.Slot+10,
			))

			committed, err := tt.rewind(ls, f.ancestorTip.Point)

			require.NoError(t, err)
			require.True(t, committed)
			require.Equal(t, f.ancestorTip.Point, ls.chain.Tip().Point)
			requireNotCharged(t, ls)
		})
	}
}

// TestPromotedRequestCarriesItsWithdrawalStamp: a pre-queued request promoted
// to the active batch replaces the batch's stamps with its own, read when it
// was dispatched, so the promoted batch is judged against the chain it was
// requested from rather than against the previous batch's.
func TestPromotedRequestCarriesItsWithdrawalStamp(t *testing.T) {
	t.Parallel()
	const promotedClaim = 50
	testChain, hashes := buildDeepCatchupChain(t, 80)
	ls := &LedgerState{
		chain:                        testChain,
		activeBlockfetchConnId:       testChainsyncConnId(6301, 3002),
		chainsyncBlockfetchReadyChan: make(chan struct{}),
		config: LedgerStateConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			BlockfetchRequestRangeFunc: func(
				ouroboros.ConnectionId, ocommon.Point, ocommon.Point,
			) (uint64, error) {
				return 1, nil
			},
		},
	}
	ls.publishSnapshotsLocked()

	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	// The previous batch was stamped before a withdrawal the request was not.
	ls.blockfetchBatchChainWithdrawals = testChain.BlockWithdrawalGeneration() + 1
	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:           testChainsyncConnId(6301, 3001),
		headerStart:      ocommon.NewPoint(1, hashes[0].Bytes()),
		headerEnd:        ocommon.NewPoint(promotedClaim, hashes[promotedClaim-1].Bytes()),
		headerCount:      promotedClaim,
		chainWithdrawals: testChain.BlockWithdrawalGeneration(),
	}

	require.True(t, ls.tryPromoteQueuedBlockfetchLocked())
	require.True(t, ls.blockfetchBatchStillCurrent(),
		"the promoted batch carries the request's own withdrawal stamp")
}

// TestPromotionRefusesRequestStampedBeforeWithdrawal: a pre-queued request
// whose rollback generation still matches and whose start is the queue head,
// but which was stamped before the chain removed a block, was built on a chain
// that no longer exists. Promotion must refuse it on the withdrawal stamp
// alone and route its terminal event through the discard latch.
func TestPromotionRefusesRequestStampedBeforeWithdrawal(t *testing.T) {
	t.Parallel()
	f := newChainsyncRollbackFixture(t)
	ls := f.ls
	connId := testChainsyncConnId(6302, 3001)
	stamp := ls.chain.BlockWithdrawalGeneration()

	// A rewind that does not hold chainsyncBlockfetchMutex removes the tip
	// block without publishing a rollback generation the request could miss.
	require.NoError(t, ls.chain.Rollback(context.Background(), f.ancestorTip.Point))
	require.NotEqual(t, stamp, ls.chain.BlockWithdrawalGeneration())

	// A header queued on the rewound tip puts the request's start at the queue
	// head, so no check but the withdrawal stamp can refuse it.
	var ancestor lcommon.Blake2b256
	copy(ancestor[:], f.ancestorTip.Point.Hash)
	head := mockHeader{
		hash:        lcommon.NewBlake2b256(testHashBytes("withdrawal-requeued")),
		prevHash:    ancestor,
		blockNumber: f.ancestorTip.BlockNumber + 1,
		slot:        f.ancestorTip.Point.Slot + 1,
	}
	require.NoError(t, ls.chain.AddBlockHeader(context.Background(), head))
	headPoint := ocommon.NewPoint(head.slot, head.hash.Bytes())

	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	ls.nextBlockfetchRequest = &queuedBlockfetchRequest{
		connId:           connId,
		headerStart:      headPoint,
		headerEnd:        headPoint,
		headerCount:      1,
		chainGeneration:  ls.chainRollbackGeneration.Load(),
		chainWithdrawals: stamp,
	}

	require.False(t, ls.tryPromoteQueuedBlockfetchLocked(),
		"a request stamped before a block withdrawal must not be promoted")
	require.Nil(t, ls.nextBlockfetchRequest)
	require.True(t, sameConnectionId(ls.blockfetchDiscardConnId, connId),
		"the refused request's terminal event must be discarded")
}
