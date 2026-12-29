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

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// stallLane subscribes a lossless handler to eventType that takes nothing
// until release is called, and fills the ordered lane behind it, so a publish
// that waits for room cannot return. The handler reports what it receives on
// the returned channel once released, skipping the zero-value filler events.
func stallLane(
	t *testing.T,
	bus *event.EventBus,
	eventType event.EventType,
) (release func(), delivered <-chan event.Event) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	entered := make(chan struct{}, 1)
	out := make(chan event.Event, 4096)
	subID := bus.SubscribeFuncWithBufferPolicy(
		eventType,
		1,
		event.SubscriberBackpressureBlock,
		func(evt event.Event) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
			if evt.Data != nil {
				out <- evt
			}
		},
	)
	require.NotZero(t, subID)
	t.Cleanup(func() { bus.Unsubscribe(eventType, subID) })
	t.Cleanup(release)

	filler := event.NewEvent(eventType, nil)
	require.True(t, bus.PublishOrdered(eventType, filler))
	testutil.RequireReceive(
		t, entered, testutil.AsyncWait, "subscriber must hold an event",
	)
	// One event is in the handler, one in its buffer and one in the lane
	// worker's hand; the lane holds the rest.
	for range event.OrderedQueueSize + 2 {
		require.True(t, bus.PublishOrdered(eventType, filler))
	}
	return release, out
}

// requireLaneDelivered waits until everything published to eventType has been
// handed to its subscribers.
func requireLaneDelivered(
	t *testing.T,
	bus *event.EventBus,
	eventType event.EventType,
) {
	t.Helper()
	done := make(chan struct{})
	require.True(t, bus.AfterOrdered(eventType, func() { close(done) }))
	testutil.RequireReceive(
		t, done, testutil.AsyncWait, "ordered lane did not drain",
	)
}

// TestPeerRollbackDoesNotWaitForSlowTransactionSubscriber requires a rollback
// to finish, and release its locks, while ledger.tx has no room.
func TestPeerRollbackDoesNotWaitForSlowTransactionSubscriber(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	bus := newTestEventBus(t, nil)
	ls.config.EventBus = bus
	release, _ := stallLane(t, bus, TransactionEventType)

	done := make(chan error, 1)
	go func() {
		done <- ls.rollbackChainAndStateDeferred(
			context.Background(), fixture.ancestorTip.Point, nil,
		)
	}()
	err := testutil.RequireReceive(
		t, done, testutil.AsyncWait,
		"rollback waited for the ledger.tx subscriber",
	)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorTip, ls.Tip())
	testutil.WaitForCondition(
		t, ls.transactionEventMutex.TryLock, testutil.AsyncWait,
		"rollback left transactionEventMutex held",
	)
	ls.transactionEventMutex.Unlock()
	testutil.WaitForCondition(
		t, ls.chainsyncBlockfetchMutex.TryLock, testutil.AsyncWait,
		"rollback left chainsyncBlockfetchMutex held",
	)
	ls.chainsyncBlockfetchMutex.Unlock()
	release()
}

// TestBlockApplyDoesNotWaitForSlowTipSubscriber requires a committed chunk to
// finish, and release transactionEventMutex, while ledger.tip has no room.
func TestBlockApplyDoesNotWaitForSlowTipSubscriber(t *testing.T) {
	t.Parallel()

	ls, _, block := newByronShelleyBoundaryLedger(t)
	bus := newTestEventBus(t, nil)
	ls.config.EventBus = bus
	release, _ := stallLane(t, bus, TipEventType)

	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{block}}
	close(results)
	done := make(chan error, 1)
	go func() {
		done <- ls.processBlocksFromSource(
			context.Background(), results, blockSourceOptions{},
		)
	}()
	err := testutil.RequireReceive(
		t, done, testutil.AsyncWait,
		"block apply waited for the ledger.tip subscriber",
	)
	require.NoError(t, err)
	require.Equal(t, block.SlotNumber(), ls.Tip().Point.Slot)
	release()
}

// TestUndoFollowsApplyWithSlowTransactionSubscriber publishes an Apply and
// then the rollback's Undo into a full lane: neither may wait, and they must
// arrive in that order.
func TestUndoFollowsApplyWithSlowTransactionSubscriber(t *testing.T) {
	t.Parallel()

	blocks := loadTestBlocksWithTxs(t, 1)
	blk, err := blocks[0].Decode()
	require.NoError(t, err)
	txs := blk.Transactions()
	require.NotEmpty(t, txs)

	bus := newTestEventBus(t, nil)
	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}
	release, delivered := stallLane(t, bus, TransactionEventType)

	done := make(chan error, 1)
	go func() {
		ls.transactionEventMutex.Lock()
		defer ls.transactionEventMutex.Unlock()
		ls.publishTransactionEvent(context.Background(), TransactionEvent{
			Transaction: txs[0],
			Point: ocommon.Point{
				Slot: blocks[0].Slot,
				Hash: blocks[0].Hash,
			},
			BlockNumber: blocks[0].Number,
		})
		done <- ls.emitRollbackTransactionEvents(context.Background(), blocks)
	}()
	err = testutil.RequireReceive(
		t, done, testutil.AsyncWait,
		"publish under transactionEventMutex waited for the subscriber",
	)
	require.NoError(t, err)

	release()
	for i := range len(txs) + 1 {
		evt := testutil.RequireReceive(
			t, delivered, testutil.AsyncWait, "missing ledger.tx event",
		)
		txEvt, ok := evt.Data.(TransactionEvent)
		require.True(t, ok)
		require.Equal(t, i > 0, txEvt.Rollback, "event %d", i)
	}
}

// TestUndeliveredRollbackUndoReplaysAfterRestart records a rollback that
// completed while its undo could not be delivered, then starts over on the
// same database: the undo must be published again and the record removed.
func TestUndeliveredRollbackUndoReplaysAfterRestart(t *testing.T) {
	t.Parallel()

	blocks := loadTestBlocksWithTxs(t, 1)
	blk, err := blocks[0].Decode()
	require.NoError(t, err)
	db := newTestDB(t)
	require.NoError(t, db.RetainRolledBackBlock(
		blocks[0].Slot, blocks[0].Hash, blocks[0].Cbor,
	))
	require.NoError(t, db.AddUndeliveredRollback(database.RollbackIntent{
		Point: ocommon.NewPoint(0, nil),
		Blocks: []database.RollbackIntentBlock{{
			Hash: blocks[0].Hash, PrevHash: blocks[0].PrevHash,
			Slot: blocks[0].Slot, Number: blocks[0].Number,
			Type: blocks[0].Type,
		}},
	}))

	bus := newTestEventBus(t, nil)
	subID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 4096)
	require.NotZero(t, subID)
	ls := &LedgerState{
		db: db,
		config: LedgerStateConfig{
			Database: db,
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}

	require.NoError(t, ls.replayUndeliveredRollbacks(t.Context()))

	for range blk.Transactions() {
		evt := testutil.RequireReceive(
			t, txCh, testutil.AsyncWait, "missing replayed undo",
		)
		txEvt, ok := evt.Data.(TransactionEvent)
		require.True(t, ok)
		require.True(t, txEvt.Rollback)
		require.Equal(t, blocks[0].Hash, txEvt.Point.Hash)
	}
	testutil.WaitForCondition(t, func() bool {
		held, err := db.UndeliveredRollbacks()
		return err == nil && len(held) == 0
	}, testutil.AsyncWait, "delivered record was not removed")
}
