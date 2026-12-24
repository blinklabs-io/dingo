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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/immutable"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// loadTestBlocksWithTxs returns the first want blocks from the immutable
// testdata that actually carry transactions, so a rollback over them produces
// TransactionEvents to assert ordering on.
func loadTestBlocksWithTxs(t *testing.T, want int) []models.Block {
	t.Helper()

	imm, err := immutable.New("../database/immutable/testdata")
	require.NoError(t, err)
	iter, err := imm.BlocksFromPoint(ocommon.Point{Slot: 0, Hash: nil})
	require.NoError(t, err)
	t.Cleanup(func() { _ = iter.Close() })

	blocks := make([]models.Block, 0, want)
	for len(blocks) < want {
		immBlock, err := iter.Next()
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrClosedPipe) {
				break
			}
			t.Fatalf("iterate testdata blocks: %v", err)
		}
		if immBlock == nil {
			break
		}
		blk, err := ledger.NewBlockFromCbor(immBlock.Type, immBlock.Cbor)
		require.NoError(t, err)
		if len(blk.Transactions()) == 0 {
			continue
		}
		blocks = append(blocks, models.Block{
			Slot:   blk.SlotNumber(),
			Hash:   blk.Hash().Bytes(),
			Number: blk.BlockNumber(),
			Type:   uint(blk.Type()),
			Cbor:   immBlock.Cbor,
		})
	}
	require.Len(t, blocks, want, "immutable testdata blocks carrying txs")
	return blocks
}

type stalledBlockSubscriber struct{}

func (stalledBlockSubscriber) Deliver(event.Event) error {
	return event.ErrEventSubscriberStalled
}

func (stalledBlockSubscriber) Close() {}

// TestPublishBlockEventIgnoresOptionalSubscriberDetachment ensures an
// ordinary optional block-event consumer cannot turn its own detachment into
// a node-wide fatal error. The EventBus has already isolated and removed the
// stalled subscriber when it returns this error.
func TestPublishBlockEventIgnoresOptionalSubscriberDetachment(t *testing.T) {
	t.Parallel()

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	require.NotZero(
		t,
		bus.RegisterSubscriber(BlockEventType, stalledBlockSubscriber{}),
	)

	fatalCalled := false
	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			FatalErrorFunc: func(error) {
				fatalCalled = true
			},
		},
	}

	ls.publishBlockEvent(BlockActionApply, models.Block{})
	require.False(t, fatalCalled)
}

// TestChainUpdateHandlerPublishesNoTransactionEvents pins the structural
// invariant the ordering guarantee rests on: the chain-update handler must not
// be a ledger.tx producer.
//
// The handler is a SubscribeFunc dispatch on its own goroutine, reached only
// after chain.Rollback has published and returned. By then the block-apply
// goroutine is already free to apply the post-rollback chain and publish
// forward transaction events on the same lane, so anything the handler emits
// races it and loses. Emitting undo events here reproducibly delivered the
// forward event first.
func TestChainUpdateHandlerPublishesNoTransactionEvents(t *testing.T) {
	t.Parallel()

	blocks := loadTestBlocksWithTxs(t, 2)

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)

	txSubID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 4096)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	blockSubID, blockCh := bus.SubscribeWithBuffer(BlockEventType, 4096)
	require.NotEqual(t, event.EventSubscriberId(0), blockSubID)
	t.Cleanup(func() { bus.Unsubscribe(BlockEventType, blockSubID) })

	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}

	ls.handleEventChainUpdate(event.NewEvent(
		chain.ChainUpdateEventType,
		chain.ChainRollbackEvent{RolledBackBlocks: blocks},
	))

	// Block undo events are still the handler's job, one per block.
	for i := range blocks {
		evt := testutil.RequireReceive(
			t, blockCh, testutil.AsyncWait,
			fmt.Sprintf("block undo event %d", i),
		)
		be, ok := evt.Data.(BlockEvent)
		require.True(t, ok)
		require.Equal(t, BlockActionUndo, be.Action)
	}

	// Transaction events are not.
	testutil.RequireNoReceive(
		t, txCh, 250*time.Millisecond,
		"chain-update handler must not publish ledger.tx events",
	)
}

// TestRollbackTxEventsPrecedeLaterForwardTxEvents is the ordering contract
// itself, asserted on the emission path the rollback actually uses: undo
// events are on the lane before the block-apply goroutine's forward events,
// and they carry the reverse of application order.
func TestRollbackTxEventsPrecedeLaterForwardTxEvents(t *testing.T) {
	t.Parallel()

	blocks := loadTestBlocksWithTxs(t, 2)
	// Newest first, as readBlocksAboveSlot yields them.
	undoOrder := []models.Block{blocks[1], blocks[0]}

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)

	subID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 4096)
	require.NotEqual(t, event.EventSubscriberId(0), subID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, subID) })

	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}

	wantRollback := 0
	for _, b := range undoOrder {
		blk, err := b.Decode()
		require.NoError(t, err)
		wantRollback += len(blk.Transactions())
	}
	require.Positive(t, wantRollback)

	// The rollback path emits before chain.Rollback truncates; the
	// block-apply goroutine publishes forward events only after it
	// observes that truncation, i.e. strictly afterwards.
	require.NoError(t, ls.emitRollbackTransactionEvents(context.Background(), undoOrder))

	forwardBlk, err := blocks[0].Decode()
	require.NoError(t, err)
	forwardTxs := forwardBlk.Transactions()
	require.NotEmpty(t, forwardTxs)
	ls.publishTransactionEvent(context.Background(), TransactionEvent{
		Transaction: forwardTxs[0],
		Point: ocommon.Point{
			Slot: blocks[0].Slot,
			Hash: blocks[0].Hash,
		},
		BlockNumber: blocks[0].Number,
		TxIndex:     0,
		Rollback:    false,
	})

	got := make([]TransactionEvent, 0, wantRollback+1)
	deadline := time.After(10 * time.Second)
	for len(got) < wantRollback+1 {
		select {
		case evt := <-txCh:
			te, ok := evt.Data.(TransactionEvent)
			require.True(t, ok, "unexpected payload %T", evt.Data)
			got = append(got, te)
		case <-deadline:
			t.Fatalf(
				"timed out after %d of %d transaction events",
				len(got), wantRollback+1,
			)
		}
	}

	for i, te := range got[:wantRollback] {
		require.True(
			t, te.Rollback,
			"event %d: forward event overtook the rollback (slot %d idx %d)",
			i, te.Point.Slot, te.TxIndex,
		)
	}
	require.False(t, got[wantRollback].Rollback, "trailing forward event")

	// Undo order is the reverse of application order: newest block first,
	// and within each block the last transaction first.
	pos := 0
	for _, b := range undoOrder {
		blk, err := b.Decode()
		require.NoError(t, err)
		txs := blk.Transactions()
		for i := range slices.Backward(txs) {
			require.Equal(
				t, b.Slot, got[pos].Point.Slot,
				"undo event %d block", pos,
			)
			require.Equal(
				t, uint32(i), got[pos].TxIndex,
				"undo event %d tx index", pos,
			)
			pos++
		}
	}
}

// TestRollbackWaitsForCommittedApplyPublication pins the post-commit race:
// storage becomes visible before database.Txn starts draining AfterCommit
// callbacks. A rollback in that window can read the new block and enqueue Undo
// before its Apply unless block-apply commit and rollback emission share a
// serializer.
func TestRollbackWaitsForCommittedApplyPublication(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	subID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), subID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, subID) })

	commitReached := make(chan struct{})
	allowPublish := make(chan struct{})
	releasePublish := sync.OnceFunc(func() { close(allowPublish) })

	delta := newTransactionEventTestDelta(t, 7, 0)
	defer delta.Release()
	applyDone := make(chan error, 1)
	applyFinished := false
	defer func() {
		releasePublish()
		if !applyFinished {
			select {
			case <-applyDone:
			case <-time.After(2 * time.Second):
			}
		}
	}()
	go func() {
		applyDone <- ls.submitBlockApplyDBTxn(
			context.Background(),
			fixture.currentTip,
			fixture.currentTip.Point,
			"",
			func(txn ledgerdb.Txn) error {
				// The transaction dispatches callbacks in registration order.
				// Park the durable apply before the delta's publication runs.
				txn.AfterCommit(func() {
					close(commitReached)
					<-allowPublish
				})
				return delta.apply(context.Background(), ls, txn)
			},
		)
	}()
	testutil.RequireReceive(
		t,
		commitReached,
		testutil.AsyncWait,
		"database commit before Apply publication",
	)

	rollbackDone := make(chan error, 1)
	go func() {
		rollbackDone <- ls.rollbackChainAndStateDeferred(context.Background(), fixture.ancestorTip.Point, nil)
	}()
	testutil.RequireNoReceive(
		t,
		rollbackDone,
		100*time.Millisecond,
		"rollback while committed Apply publication is pending",
	)
	require.Equal(t, fixture.currentTip, ls.chain.Tip())
	testutil.RequireNoReceive(
		t,
		txCh,
		100*time.Millisecond,
		"Apply while after-commit callback is held",
	)

	releasePublish()
	require.NoError(t, testutil.RequireReceive(
		t,
		applyDone,
		testutil.AsyncWait,
		"block apply transaction",
	))
	applyFinished = true
	applyEvt := testutil.RequireReceive(
		t,
		txCh,
		testutil.AsyncWait,
		"committed Apply event",
	)
	txEvt, ok := applyEvt.Data.(TransactionEvent)
	require.True(t, ok, "unexpected payload %T", applyEvt.Data)
	require.False(t, txEvt.Rollback)
	require.NoError(t, testutil.RequireReceive(
		t,
		rollbackDone,
		testutil.AsyncWait,
		"rollback after Apply publication",
	))
	require.Equal(t, fixture.ancestorTip, ls.chain.Tip())
}

func TestBlockApplyCandidatePointUsesLastExaminedBlock(t *testing.T) {
	t.Parallel()

	blockHash := func(value byte) []byte {
		ret := make([]byte, 32)
		ret[0] = value
		return ret
	}
	blocks := []ledger.Block{
		&readChainMockBlock{slot: 9, hash: blockHash(9)},
		&readChainMockBlock{slot: 10, hash: blockHash(10)},
		&readChainMockBlock{slot: 11, hash: blockHash(11)},
	}

	testCases := []struct {
		name     string
		blocks   []ledger.Block
		epoch    models.Epoch
		wantSlot uint64
		wantHash []byte
	}{
		{
			name:   "chunk without boundary",
			blocks: blocks,
			epoch: models.Epoch{
				StartSlot:     0,
				LengthInSlots: 20,
				SlotLength:    1,
			},
			wantSlot: 11,
			wantHash: blockHash(11),
		},
		{
			name:   "boundary before suffix",
			blocks: blocks,
			epoch: models.Epoch{
				StartSlot:     0,
				LengthInSlots: 10,
				SlotLength:    1,
			},
			wantSlot: 10,
			wantHash: blockHash(10),
		},
		{
			name:   "boundary at offset zero",
			blocks: blocks[1:],
			epoch: models.Epoch{
				StartSlot:     0,
				LengthInSlots: 10,
				SlotLength:    1,
			},
			wantSlot: 10,
			wantHash: blockHash(10),
		},
		{
			name:     "missing epoch examines first block",
			blocks:   blocks,
			epoch:    models.Epoch{},
			wantSlot: 9,
			wantHash: blockHash(9),
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := blockApplyCandidatePoint(testCase.blocks, testCase.epoch)
			require.Equal(t, testCase.wantSlot, got.Slot)
			require.Equal(t, testCase.wantHash, got.Hash)
		})
	}
}

func TestBlockApplyRejectsRolledBackCandidate(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	rolledBackCandidate := fixture.currentTip.Point
	require.NoError(
		t,
		fixture.ls.rollbackChainAndStateDeferred(context.Background(),
			fixture.ancestorTip.Point,
			nil,
		),
	)

	operationCalled := false
	err := fixture.ls.submitBlockApplyDBTxn(
		context.Background(),
		fixture.ancestorTip,
		rolledBackCandidate,
		"",
		func(ledgerdb.Txn) error {
			operationCalled = true
			return nil
		},
	)
	require.ErrorIs(t, err, errStaleChainIterator)
	require.False(t, operationCalled)
}

func TestBlockApplyRejectsDurablyRolledBackTipBeforeCacheReload(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	require.NoError(t, fixture.ls.db.SetTip(fixture.ancestorTip, nil))

	operationCalled := false
	err := fixture.ls.submitBlockApplyDBTxn(
		context.Background(),
		fixture.currentTip,
		fixture.currentTip.Point,
		"",
		func(ledgerdb.Txn) error {
			operationCalled = true
			return nil
		},
	)
	require.ErrorIs(t, err, errStaleChainIterator)
	require.False(t, operationCalled)
}

// TestRollbackAndForwardTxEventsStayOrderedAcrossRepeatedCycles guards the
// mechanism rather than one lucky interleaving. Reintroducing a detached
// goroutine for the rollback emission can win a single race by chance; it
// cannot win a hundred consecutive ones, because the goroutine has to decode
// each rolled-back block before it publishes while the forward event that
// follows is published immediately.
func TestRollbackAndForwardTxEventsStayOrderedAcrossRepeatedCycles(
	t *testing.T,
) {
	t.Parallel()

	const cycles = 100
	blocks := loadTestBlocksWithTxs(t, 1)
	blk, err := blocks[0].Decode()
	require.NoError(t, err)
	cycleTxs := blk.Transactions()
	require.NotEmpty(t, cycleTxs)
	txsPerRollback := len(cycleTxs)

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)

	subID, txCh := bus.SubscribeWithBuffer(
		TransactionEventType,
		cycles*(txsPerRollback+1)+16,
	)
	require.NotEqual(t, event.EventSubscriberId(0), subID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, subID) })

	blockSubID, blockCh := bus.SubscribeWithBuffer(BlockEventType, cycles+16)
	require.NotEqual(t, event.EventSubscriberId(0), blockSubID)
	t.Cleanup(func() { bus.Unsubscribe(BlockEventType, blockSubID) })
	go func() {
		for range blockCh {
		}
	}()

	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	}

	point := ocommon.Point{Slot: blocks[0].Slot, Hash: blocks[0].Hash}
	for range cycles {
		require.NoError(t, ls.emitRollbackTransactionEvents(context.Background(), blocks))
		ls.publishTransactionEvent(context.Background(), TransactionEvent{
			Transaction: cycleTxs[0],
			Point:       point,
			BlockNumber: blocks[0].Number,
			TxIndex:     0,
			Rollback:    false,
		})
	}

	// Each cycle must appear as its rollback events followed by its one
	// forward event, with no bleed between cycles.
	want := cycles * (txsPerRollback + 1)
	deadline := time.After(10 * time.Second)
	for i := range want {
		wantRollback := i%(txsPerRollback+1) != txsPerRollback
		select {
		case evt := <-txCh:
			te, ok := evt.Data.(TransactionEvent)
			require.True(t, ok, "unexpected payload %T", evt.Data)
			require.Equal(
				t,
				wantRollback,
				te.Rollback,
				"event %d of cycle %d out of order",
				i%(txsPerRollback+1),
				i/(txsPerRollback+1),
			)
		case <-deadline:
			t.Fatalf("timed out after %d of %d transaction events", i, want)
		}
	}
}

// TestRollbackChainAndStateEmitsUndoEventsBeforeTruncating pins the wiring the
// whole ordering guarantee depends on: the rollback path itself emits the
// per-transaction undo events, and does so while the discarded blocks are
// still readable -- i.e. before chain.Rollback truncates them away.
//
// The fixture's blocks carry stub CBOR, so the emitter takes its decode-failure
// branch and reports a LedgerErrorEvent per block. That is precisely the
// signal wanted here: the event can only be produced if readBlocksAboveSlot
// found
// the block, which it can only do before the truncation. Wire the emitter in
// after chain.Rollback instead and no event is produced at all.
func TestRollbackChainAndStateEmitsUndoEventsBeforeTruncating(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	// A ledger.tx subscriber must exist: with none, the rollback path
	// deliberately skips reading the discarded blocks at all.
	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	require.NoError(
		t,
		ls.rollbackChainAndStateDeferred(context.Background(), fixture.ancestorTip.Point, nil),
	)

	// The block above the rollback point was visited by the undo emitter.
	evt := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"undo-event decode error for the rolled-back block",
	)
	le, ok := evt.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", evt.Data)
	require.Equal(t, "rollback_tx_undo_decode", le.Operation)
	require.Equal(
		t,
		fixture.currentTip.Point.Slot,
		le.Point.Slot,
		"undo events must cover the block the rollback discards",
	)
}

// TestRejectedRollbackEmitsNoUndoEvents covers the corruption window: a
// rollback the chain will reject must not tell subscribers to undo blocks that
// stay applied. Emitting has to happen before the truncation for ordering, so
// the rejection is checked first.
func TestRejectedRollbackEmitsNoUndoEvents(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	txSubID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// A point at the ancestor's slot but carrying a hash no block has:
	// ValidateRollback rejects it, and crucially it sits *below* the tip,
	// so readBlocksAboveSlot would find the block at the tip and emit undo
	// events for it if the rejection were not checked first. A point above
	// the tip would not exercise this at all -- there is nothing above it
	// to emit for.
	badPoint := ocommon.NewPoint(
		fixture.ancestorTip.Point.Slot,
		testHashBytes("no-such-block"),
	)
	require.Error(t, ls.rollbackChainAndStateDeferred(context.Background(), badPoint, nil))

	testutil.RequireNoReceive(
		t, txCh, 250*time.Millisecond,
		"a rejected rollback must not publish undo events",
	)
	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"a rejected rollback must not publish undo decode errors",
	)

	// The chain still holds the block the rollback would have discarded.
	require.Equal(
		t,
		fixture.currentTip.Point.Slot,
		ls.chain.Tip().Point.Slot,
		"chain must be untouched by a rejected rollback",
	)
}

type observingReconciliationNonceDB struct {
	ledgerdb.LedgerDB
	afterRead func(endSlot uint64)
}

func (db observingReconciliationNonceDB) GetBlockNoncesInSlotRange(
	startSlot, endSlot uint64,
	txn ledgerdb.Txn,
) ([]models.BlockNonce, error) {
	nonces, err := db.LedgerDB.GetBlockNoncesInSlotRange(
		startSlot, endSlot, txn,
	)
	if err == nil {
		db.afterRead(endSlot)
	}
	return nonces, err
}

// TestReconciliationUndoBlocksCoversConcurrentlyAppliedBlock starts an apply
// while reconciliation is searching for a common ancestor at the old tip.
// The later undo snapshot must include the block committed in that window.
func TestReconciliationUndoBlocksCoversConcurrentlyAppliedBlock(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	ctx := t.Context()

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// Diverge the primary chain exactly as in the sibling tests: the
	// ledger tip is no longer on it, but the fixture's ancestor still
	// is, so reconciliation rewinds to it.
	forkHash := testHashBytes("reconcile-undo-race-fork")
	require.NoError(
		t,
		ls.chain.Rollback(ctx, fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(ctx, []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	// The nonce lookup uses the reconciler's initial tip as its upper bound.
	// Pause after that read has completed, before the undo snapshot is taken.
	ancestorRead := make(chan struct{})
	allowUndo := make(chan struct{})
	resume := sync.OnceFunc(func() { close(allowUndo) })
	pause := sync.OnceFunc(func() {
		close(ancestorRead)
		<-allowUndo
	})
	ls.ldb = observingReconciliationNonceDB{
		LedgerDB: ls.ledgerDB(),
		afterRead: func(endSlot uint64) {
			if endSlot == fixture.currentTip.Point.Slot {
				pause()
			}
		},
	}
	var wg sync.WaitGroup
	joinBeforeFixtureClose(t, &wg, resume)
	reconcileDone := make(chan error, 1)
	wg.Go(func() {
		reconcileDone <- ls.reconcilePrimaryChainTipWithLedgerTip(ctx)
	})
	select {
	case <-ancestorRead:
	case err := <-reconcileDone:
		t.Fatalf("reconciliation returned before reading ancestor nonces: %v", err)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("reconciliation did not read ancestor nonces")
	}

	raceHash := testHashBytes("reconcile-undo-race-applied")
	raceTip := ochainsync.Tip{
		Point: ocommon.NewPoint(
			fixture.currentTip.Point.Slot+10,
			raceHash,
		),
		BlockNumber: fixture.currentTip.BlockNumber + 2,
	}
	raceNonce := []byte("nonce-race-applied")
	require.NoError(t, ls.chain.AddRawBlocks(ctx, []chain.RawBlock{{
		Slot:        raceTip.Point.Slot,
		Hash:        raceTip.Point.Hash,
		BlockNumber: raceTip.BlockNumber,
		Type:        1,
		PrevHash:    forkHash,
		Cbor:        []byte{0x80},
	}}))
	require.NoError(t, ls.submitBlockApplyDBTxn(
		ctx, fixture.currentTip, raceTip.Point, "", func(txn ledgerdb.Txn) error {
			ls.stageBlockNonces(txn, []models.BlockNonce{{
				Hash: raceTip.Point.Hash, Slot: raceTip.Point.Slot, Nonce: raceNonce,
			}}, 0)
			if err := ls.ledgerDB().SetTip(raceTip, txn); err != nil {
				return err
			}
			ls.stageUtxoSet(txn, &raceTip.Point)
			return nil
		},
	))
	ls.Lock()
	ls.currentTip = raceTip
	ls.currentTipBlockNonce = slices.Clone(raceNonce)
	ls.publishCommittedSnapshotsLocked()
	ls.Unlock()
	durableTip, err := ls.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, raceTip, durableTip)
	storedNonce, err := ls.blockNonce(raceTip.Point, nil)
	require.NoError(t, err)
	require.Equal(t, raceNonce, storedNonce)
	resume()
	require.NoError(t, testutil.RequireReceive(
		t, reconcileDone, testutil.AsyncWait, "reconciliation after block apply",
	))

	// The applied blocks carry stub CBOR, so each included undo produces a
	// decode error. Both applied points must appear, newest first.
	first := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"undo-event decode error for the race-applied block",
	)
	firstEvt, ok := first.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", first.Data)
	require.Equal(t, "rollback_tx_undo_decode", firstEvt.Operation)
	require.Equal(t, raceTip.Point.Slot, firstEvt.Point.Slot)
	require.Equal(t, raceTip.Point.Hash, firstEvt.Point.Hash)

	second := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"undo-event decode error for the originally-applied block",
	)
	secondEvt, ok := second.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", second.Data)
	require.Equal(t, "rollback_tx_undo_decode", secondEvt.Operation)
	require.Equal(t, fixture.currentTip.Point.Slot, secondEvt.Point.Slot)
	require.Equal(t, fixture.currentTip.Point.Hash, secondEvt.Point.Hash)

	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"expected exactly two undo decode errors",
	)
	require.Equal(t, fixture.ancestorTip, ls.currentTip)
	require.Equal(t, fixture.ancestorTip, ls.chain.Tip())
	durableTip, err = ls.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorTip, durableTip)
}

// TestReconcilePrimaryChainTipWithLedgerTipEmitsUndoEventsBeforeTruncating
// covers the live primary-chain/ledger divergence reconciler:
// rewinding the primary chain to their common ancestor must
// follow the same validate-then-emit-then-truncate contract
// rollbackChainAndState uses for a peer-driven rollback, so ledger.tx
// subscribers still see an undo for blocks this reconciliation discards.
// Before this fix the reconciler called RewindPrimaryChainToPoint directly
// and never read readBlocksAboveSlot at all, so this decode error -- proof the
// undo path ran -- was never emitted.
func TestReconcilePrimaryChainTipWithLedgerTipEmitsUndoEventsBeforeTruncating(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// Put the primary chain on a same-height fork of the ledger's current
	// tip: the ledger tip is no longer on the primary chain, but the
	// fixture's ancestor still is, so reconciliation rewinds to it. This
	// also removes fixture.currentTip -- the block the ledger actually
	// applied -- from the primary chain's active index, retaining it
	// only in the manager's block cache.
	forkHash := testHashBytes("reconcile-undo-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	require.NoError(
		t,
		ls.reconcilePrimaryChainTipWithLedgerTip(context.Background()),
	)

	evt := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"undo-event decode error for the block the ledger actually applied",
	)
	le, ok := evt.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", evt.Data)
	require.Equal(t, "rollback_tx_undo_decode", le.Operation)
	// The undo must be built from fixture.currentTip -- what the ledger
	// applied and is rolling back -- not from forkHash, the replacement
	// branch's block the ledger never applied at all.
	require.Equal(t, fixture.currentTip.Point.Slot, le.Point.Slot)
	require.Equal(t, fixture.currentTip.Point.Hash, le.Point.Hash)
	// The undo notification is published only after the durable metadata
	// rollback succeeds, so subscribers never observe an undo ahead of the
	// ledger tip that records it.
	require.Equal(t, fixture.ancestorTip, ls.currentTip)
	dbTip, err := ls.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorTip, dbTip)
	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"expected exactly one undo decode error",
	)
}

// TestReconciliationUndoDegradesGracefullyAfterRestart covers the restart
// case reconciliationUndoBlocks cannot fully solve: the manager's block
// cache is purely in-memory, so a process restart after chain selection
// already replaced an applied block leaves that block resolvable through
// neither the primary chain's active index nor the cache. Reconciliation
// must still complete and roll the ledger back correctly -- refusing to
// reconcile over a missing notification would, at this function's call
// sites, mean refusing to start the node or halting the block-processing
// reader goroutine, considerably worse than an incomplete notification.
// The gap must be observable, not silent: an
// error-level log and the reconciliationUndoUnresolved counter.
func TestReconciliationUndoDegradesGracefullyAfterRestart(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	txSubID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// Diverge the primary chain exactly as in the test above: this
	// removes fixture.currentTip from the active index, retaining it
	// only in the (about to be discarded) manager's block cache.
	forkHash := testHashBytes("reconcile-undo-restart-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	// Simulate a restart: a brand new ChainManager over the same
	// database has an empty block cache, so it cannot answer for a
	// block chain selection already replaced before this process
	// started, the same as after a real process restart.
	restartedCM, err := chain.NewManager(
		context.Background(),
		fixture.ls.db,
		nil,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		restartedCM.SetLedger(testSecurityParamLedger{securityParam: 2}),
	)
	ls.config.ChainManager = restartedCM
	ls.chain = restartedCM.PrimaryChain()

	require.NoError(
		t,
		ls.reconcilePrimaryChainTipWithLedgerTip(context.Background()),
	)

	// The reconciliation still lands: the ledger tip moves to the
	// ancestor even though its undo notification could not be built.
	require.Equal(t, fixture.ancestorTip, ls.currentTip)
	dbTip, err := ls.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorTip, dbTip)

	// No undo event of any kind was published for the unresolvable
	// block: there is nothing to decode-fail on, since it could not be
	// read at all. Silence here is correct; the gap must show up
	// through the log and the counter instead, not as a fabricated or
	// wrong-branch event.
	testutil.RequireNoReceive(
		t, txCh, 250*time.Millisecond,
		"no transaction event for an unresolvable block",
	)
	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"no decode-failure event for an unresolvable block",
	)
	require.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(ls.metrics.reconciliationUndoUnresolved),
		"reconciliationUndoUnresolved must count the unresolvable block",
	)
}

// TestReconcilePrimaryChainTipWithLedgerTipRecoversUndoAfterCrashBetweenRewindAndEmit
// covers wolf31o2's P1 finding on the common-ancestor branch
// truncates the primary chain (RewindPrimaryChainToPoint) before
// publishing ledger.tx undo events (emitRollbackTransactionEvents). A
// crash between those two steps leaves the primary chain already
// truncated -- durable -- while ls.currentTip (also durable, updated only
// by the caller's own ls.rollback(ancestor) after this closure returns)
// still names the stale, now-discarded blocks, and the undo events for
// them were never published.
//
// The next reconciliation attempt after such a crash does not land back
// in the common-ancestor branch: chain.Tip() is now behind the stale
// ls.currentTip, so it lands in the "ledger tip ahead of primary chain
// tip" branch instead. That branch must still attempt the same
// reconciliationUndoBlocks/emitRollbackTransactionEvents delivery, or the
// notification is lost for good rather than merely delayed to the next
// reconciliation attempt.
func TestReconcilePrimaryChainTipWithLedgerTipRecoversUndoAfterCrashBetweenRewindAndEmit(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Close)
	ls.config.EventBus = bus

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// Diverge the primary chain exactly as the sibling tests above: the
	// ledger tip (fixture.currentTip) is no longer on the primary chain,
	// but the common ancestor (fixture.ancestorTip) still is.
	forkHash := testHashBytes("reconcile-undo-crash-recovery-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	// Simulate the crash itself: truncate the primary chain to the
	// ancestor directly, the same call RewindPrimaryChainToPoint makes
	// internally, but stop there -- without ever reaching
	// emitRollbackTransactionEvents and without updating ls.currentTip.
	// This is exactly the durable state a process is left in immediately
	// after that call succeeds but before the event publish that follows
	// it runs.
	require.NoError(
		t,
		ls.config.ChainManager.RewindPrimaryChainToPoint(
			context.Background(),
			fixture.ancestorTip.Point,
		),
	)
	require.Equal(
		t, fixture.currentTip, ls.currentTip,
		"ls.currentTip must still be the stale, pre-crash value, exactly "+
			"as it would be immediately after a crash",
	)

	// The "restarted" reconciliation attempt.
	require.NoError(
		t,
		ls.reconcilePrimaryChainTipWithLedgerTip(context.Background()),
	)

	evt := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"the recovery attempt must still try to deliver an undo "+
			"notification for the block truncated before the crash",
	)
	le, ok := evt.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", evt.Data)
	require.Equal(t, "rollback_tx_undo_decode", le.Operation)
	require.Equal(t, fixture.currentTip.Point.Slot, le.Point.Slot)
	require.Equal(t, fixture.currentTip.Point.Hash, le.Point.Hash)

	require.Equal(t, fixture.ancestorTip, ls.currentTip)
}

func TestReconcileKeepsIntentWhenMetadataRollbackFailsAfterChainRewind(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 8)
	require.NotZero(t, txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })
	forkHash := testHashBytes("reconcile-metadata-failure-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{{
			Slot:        fixture.currentTip.Point.Slot + 5,
			Hash:        forkHash,
			BlockNumber: fixture.currentTip.BlockNumber + 1,
			Type:        1,
			PrevHash:    fixture.ancestorTip.Point.Hash,
			Cbor:        []byte{0x80},
		}}),
	)

	injected := errors.New("injected metadata truncation failure")
	observeLedgerTruncation(ls, func() error { return injected })
	err := ls.reconcilePrimaryChainTipWithLedgerTip(context.Background())
	require.ErrorIs(t, err, injected)
	require.Equal(t, fixture.ancestorTip, ls.chain.Tip())
	require.Equal(t, fixture.currentTip, ls.currentTip)

	intentPoint, intentBlocks, pending, err := loadRollbackIntent(ls.db)
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, fixture.ancestorTip.Point, intentPoint)
	require.Len(t, intentBlocks, 1)
	require.Equal(t, fixture.currentTip.Point.Hash, intentBlocks[0].Hash)
}

func TestRollbackRetainsIntentUntilOrderedDelivery(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHandler)
	subID := bus.SubscribeFuncWithBufferPolicy(
		TransactionEventType,
		1,
		event.SubscriberBackpressureBlock,
		func(event.Event) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
		},
	)
	require.NotZero(t, subID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, subID) })
	require.True(t, bus.PublishOrdered(
		TransactionEventType,
		event.NewEvent(TransactionEventType, TransactionEvent{}),
	))
	testutil.RequireReceive(
		t,
		entered,
		testutil.AsyncWait,
		"ordered subscriber must be holding the preceding event",
	)
	require.True(t, bus.PublishOrdered(
		TransactionEventType,
		event.NewEvent(TransactionEventType, TransactionEvent{}),
	))
	require.True(t, bus.FlushOrderedContext(t.Context(), TransactionEventType))

	done := make(chan error, 1)
	go func() {
		blocks := []models.Block{{
			Hash:     fixture.currentTip.Point.Hash,
			PrevHash: fixture.ancestorTip.Point.Hash,
			Cbor:     []byte{0x80},
			Slot:     fixture.currentTip.Point.Slot,
			Number:   fixture.currentTip.BlockNumber,
			Type:     1,
		}}
		if err := ls.rollbackWithBlocksRetainingIntent(
			context.Background(),
			fixture.ancestorTip.Point,
			blocks,
			false,
		); err != nil {
			done <- err
			return
		}
		require.NoError(t, ls.emitRollbackTransactionEvents(context.Background(), blocks))
		if !bus.PublishOrdered(
			TransactionEventType,
			event.NewEvent(TransactionEventType, TransactionEvent{}),
		) {
			done <- errors.New("publish ordered test event")
			return
		}
		done <- ls.finishRollbackIntentForPoint(context.Background(), fixture.ancestorTip.Point)
	}()
	testutil.WaitForCondition(
		t,
		func() bool {
			ls.RLock()
			defer ls.RUnlock()
			return pointMatches(ls.currentTip.Point, fixture.ancestorTip.Point)
		},
		testutil.AsyncWait,
		"rollback must commit metadata before waiting for undo delivery",
	)

	intentPoint, intentBlocks, pending, err := loadRollbackIntent(ls.db)
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, fixture.ancestorTip.Point, intentPoint)
	require.Len(t, intentBlocks, 1)

	releaseHandler()
	require.NoError(t, testutil.RequireReceive(
		t,
		done,
		testutil.AsyncWait,
		"rollback must finish after the ordered subscriber drains",
	))
	_, _, pending, err = loadRollbackIntent(ls.db)
	require.NoError(t, err)
	require.False(t, pending)
}

// TestReconcilePrimaryChainTipWithLedgerTipDeclinesMithrilBoundaryWithoutEmitting
// covers wolf31o2's fourth-round review on rollbackChainAndState
// pre-checks the Mithril boundary before it ever calls
// validateAndEmitRollbackUndo, so its own ls.rollback call can never
// observe ErrRollbackExceedsMithrilBoundary in practice. This reconciler
// did not have the matching pre-check, so it could reach an emit for a
// rollback ls.rollback would then deterministically reject -- exactly the
// predictable half of the "emit before ls.rollback can fail" finding.
// Adding the same pre-check here closes that predictable half outright
// (proven below: no undo published, no primary-chain truncation
// attempted, ls.currentTip untouched) and leaves only a genuine,
// unpredictable DB error as ls.rollback's residual failure mode -- see
// TestReconcilePrimaryChainTipWithLedgerTipRecoversUndoAfterCrashBetweenRewindAndEmit
// for that remaining case's retry/redelivery proof.
func TestReconcilePrimaryChainTipWithLedgerTipDeclinesMithrilBoundaryWithoutEmitting(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// Diverge the primary chain exactly as the sibling tests above.
	forkHash := testHashBytes("reconcile-mithril-boundary-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	// The ancestor sits below this Mithril boundary, so ls.rollback would
	// reject this target deterministically -- the same rejection
	// rollbackChainAndState pre-checks before it ever calls
	// validateAndEmitRollbackUndo. reconcilePrimaryChainTipWithLedgerTip
	// must pre-check it the same way, before resolving or emitting any
	// undo event, and before ever calling RewindPrimaryChainToPoint.
	ls.mithrilLedgerSlot = fixture.ancestorTip.Point.Slot + 1

	err := ls.reconcilePrimaryChainTipWithLedgerTip(context.Background())
	require.ErrorIs(t, err, ErrRollbackExceedsMithrilBoundary)

	// No undo notification for a rollback that is rejected outright, not
	// merely delayed -- publishing one here would tell subscribers about
	// an undo that never happens at all.
	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"a deterministically rejected rollback must not publish an undo "+
			"notification at all",
	)

	require.Equal(
		t, fixture.currentTip, ls.currentTip,
		"a declined rollback must not have moved ls.currentTip",
	)
	require.Equal(
		t, forkHash, ls.chain.Tip().Point.Hash,
		"a declined rollback must not have touched the primary chain "+
			"either -- the pre-check runs before RewindPrimaryChainToPoint",
	)
}

func TestReconcileDeclinesPruneFloorWithoutRewindingOrPersistingIntent(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	forkHash := testHashBytes("reconcile-prune-floor-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{{
			Slot:        fixture.currentTip.Point.Slot + 5,
			Hash:        forkHash,
			BlockNumber: fixture.currentTip.BlockNumber + 1,
			Type:        1,
			PrevHash:    fixture.ancestorTip.Point.Hash,
			Cbor:        []byte{0x80},
		}}),
	)
	chainTip := ls.chain.Tip()
	fxEmptyJournal(t, ls)

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	txSubID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 8)
	require.NotZero(t, txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	err := ls.reconcilePrimaryChainTipWithLedgerTip(context.Background())
	require.ErrorIs(t, err, ErrRollbackBelowUtxoJournal)
	require.Equal(t, chainTip, ls.chain.Tip())
	require.Equal(t, fixture.currentTip, ls.currentTip)
	_, _, pending, err := loadRollbackIntent(ls.db)
	require.NoError(t, err)
	require.False(t, pending)
	testutil.RequireNoReceive(
		t, txCh, 250*time.Millisecond,
		"a rollback refused by the prune floor must not publish undo events",
	)
}

// TestReconciliationUndoBlocksIncludesNilNonceRecords covers a durable
// applied-point row with no evolving nonce, as used by Byron-like blocks.
func TestReconciliationUndoBlocksIncludesNilNonceRecords(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	// Extend the still-intact primary chain (no divergence here -- this
	// test calls reconciliationUndoBlocks directly, not the full
	// reconciler) with one more Byron-like applied block. Its durable
	// applied-point row intentionally has no evolving nonce.
	byronLikeHash := testHashBytes("byron-like-no-nonce-row")
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        byronLikeHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.currentTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)
	require.NoError(t, seedBlockNonce(t, ls.db,
		byronLikeHash,
		fixture.currentTip.Point.Slot+5,
		nil,
		false,
		nil,
	))

	blocks := ls.reconciliationUndoBlocks(
		context.Background(),
		fixture.ancestorTip.Point,
		fixture.currentTip.Point.Slot+5,
		fixture.currentTip.BlockNumber+1,
	)

	// Both applied points are candidates; the Byron-like row is retained
	// even though its nonce is nil.
	require.Len(t, blocks, 2)
	require.Equal(t, byronLikeHash, blocks[0].Hash)
	require.Equal(t, fixture.currentTip.Point.Hash, blocks[1].Hash)

	require.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(ls.metrics.reconciliationUndoMissingRecord),
		"a durable nil-nonce applied point must not be counted as missing",
	)
	require.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(ls.metrics.reconciliationUndoUnresolved),
		"a missing record is a different gap from an unresolvable one and "+
			"must not double-count into it",
	)
}

// TestReconciliationUndoBlocksDetectsMissingBlockNonceRecords covers the
// absent-row path for an applied block. Byron-era processing historically
// produced this shape, so the block-number delta must still make the gap
// observable through reconciliationUndoMissingRecord without fabricating an
// undo block from the replacement chain.
func TestReconciliationUndoBlocksDetectsMissingBlockNonceRecords(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus
	txSubID, _ := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	byronLikeHash := testHashBytes("byron-like-absent-nonce-row")
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{{
			Slot:        fixture.currentTip.Point.Slot + 5,
			Hash:        byronLikeHash,
			BlockNumber: fixture.currentTip.BlockNumber + 1,
			Type:        1,
			PrevHash:    fixture.currentTip.Point.Hash,
			Cbor:        []byte{0x80},
		}}),
	)

	blocks := ls.reconciliationUndoBlocks(
		context.Background(),
		fixture.ancestorTip.Point,
		fixture.currentTip.Point.Slot+5,
		fixture.currentTip.BlockNumber+1,
	)

	require.Len(t, blocks, 1)
	require.Equal(t, fixture.currentTip.Point.Hash, blocks[0].Hash)
	require.Equal(
		t,
		float64(1),
		promtestutil.ToFloat64(ls.metrics.reconciliationUndoMissingRecord),
	)
	require.Equal(
		t,
		float64(0),
		promtestutil.ToFloat64(ls.metrics.reconciliationUndoUnresolved),
	)
}

// TestReconcilePrimaryChainTipWithLedgerTipSucceedsBeforeSetLedger covers a
// startup regression: NewLedgerState calls reconcilePrimaryChainTipWithLedgerTip
// before node.go's ChainManager.SetLedger has configured the security
// parameter K (see node.go: state, err := ledger.NewLedgerState(...) runs,
// then n.chainManager.SetLedger(n.ledgerState) -- in that order). Routing
// the ancestor rewind through RewindPrimaryChainToPoint unconditionally
// would return ErrSecurityParamNotConfigured here and fail node startup
// outright for exactly the local, already-durable divergence this function
// exists to repair. Reconciliation must still land.
func TestReconcilePrimaryChainTipWithLedgerTipSucceedsBeforeSetLedger(
	t *testing.T,
) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	// Diverge the primary chain exactly as in the tests above.
	forkHash := testHashBytes("reconcile-undo-presetledger-fork")
	require.NoError(
		t,
		ls.chain.Rollback(context.Background(), fixture.ancestorTip.Point),
	)
	require.NoError(
		t,
		ls.chain.AddRawBlocks(context.Background(), []chain.RawBlock{
			{
				Slot:        fixture.currentTip.Point.Slot + 5,
				Hash:        forkHash,
				BlockNumber: fixture.currentTip.BlockNumber + 1,
				Type:        1,
				PrevHash:    fixture.ancestorTip.Point.Hash,
				Cbor:        []byte{0x80},
			},
		}),
	)

	// Simulate the pre-SetLedger startup window: a brand new
	// ChainManager over the same database, with SetLedger never
	// called, the same as NewLedgerState sees it in node.go.
	presetupCM, err := chain.NewManager(
		context.Background(),
		fixture.ls.db,
		nil,
	)
	require.NoError(t, err)
	require.False(t, presetupCM.SecurityParamConfigured())
	ls.config.ChainManager = presetupCM
	ls.chain = presetupCM.PrimaryChain()

	require.NoError(
		t,
		ls.reconcilePrimaryChainTipWithLedgerTip(context.Background()),
	)

	require.Equal(t, fixture.ancestorTip, ls.currentTip)
	dbTip, err := ls.db.GetTip(nil)
	require.NoError(t, err)
	require.Equal(t, fixture.ancestorTip, dbTip)
}

// TestBlocksAboveSlotServesLedgerErrorOnlySubscribers guards the
// no-subscriber fast path against suppressing decode failures: a consumer
// watching only ledger.error still needs to see them.
func TestBlocksAboveSlotServesLedgerErrorOnlySubscribers(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)
	ls.config.EventBus = bus

	// Deliberately no ledger.tx subscriber.
	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	require.NoError(
		t,
		ls.rollbackChainAndStateDeferred(context.Background(), fixture.ancestorTip.Point, nil),
	)

	evt := testutil.RequireReceive(
		t, errCh, testutil.AsyncWait,
		"decode error must reach a ledger.error-only subscriber",
	)
	le, ok := evt.Data.(LedgerErrorEvent)
	require.True(t, ok, "unexpected payload %T", evt.Data)
	require.Equal(t, "rollback_tx_undo_decode", le.Operation)
}

// TestRejectedWindowedRollbackEmitsNoUndoEvents is the
// rollbackPrimaryChainInSecurityParamWindows counterpart to
// TestRejectedRollbackEmitsNoUndoEvents.
//
// That function shipped the emit-before-truncate pattern without the
// validate guard, so a rewind the chain rejects published undo events for
// blocks it then left fully applied. Its own doc comment notes the chain can
// move between reading the tip and rewinding to it, so the rejection is
// reachable rather than theoretical.
//
// The chain manager's security parameter (2 here) is what ValidateRollback
// enforces, while the function's own window comes from the ledger's genesis
// and is much larger. A rewind past 2 blocks therefore reaches the emit and is
// then rejected -- exactly the shape the guard exists for.
func TestRejectedWindowedRollbackEmitsNoUndoEvents(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	cm, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	require.NoError(t, cm.SetLedger(testSecurityParamLedger{securityParam: 2}))

	// Five blocks, so a rewind to the first exceeds the chain's k of 2.
	const blockCount = 5
	raw := make([]chain.RawBlock, 0, blockCount)
	var prev []byte
	for i := 1; i <= blockCount; i++ {
		h := testHashBytes(fmt.Sprintf("windowed-block-%d", i))
		raw = append(raw, chain.RawBlock{
			Slot:        uint64(i * 10),
			Hash:        h,
			BlockNumber: uint64(i),
			Type:        1,
			PrevHash:    prev,
			Cbor:        []byte{0x80},
		})
		prev = h
	}
	require.Len(t, raw, blockCount)
	require.NoError(
		t,
		cm.PrimaryChain().AddRawBlocks(context.Background(), raw),
	)

	bus := newTestEventBus(t, nil)
	t.Cleanup(bus.Stop)

	ls, err := NewLedgerState(LedgerStateConfig{
		Database:          db,
		UtxoSet:           OpenLiveSetForTest(t, db),
		ChainManager:      cm,
		CardanoNodeConfig: newTestShelleyGenesisCfg(t),
		EventBus:          bus,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	ls.metrics.init(prometheus.NewRegistry())

	txSubID, txCh := bus.SubscribeWithBuffer(TransactionEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), txSubID)
	t.Cleanup(func() { bus.Unsubscribe(TransactionEventType, txSubID) })

	errSubID, errCh := bus.SubscribeWithBuffer(LedgerErrorEventType, 64)
	require.NotEqual(t, event.EventSubscriberId(0), errSubID)
	t.Cleanup(func() { bus.Unsubscribe(LedgerErrorEventType, errSubID) })

	// The window comes from the ledger, not the chain, so no intermediate
	// step is taken and the single rewind is rejected on fork depth.
	require.Greater(
		t,
		ls.SecurityParam(),
		2,
		"ledger window must exceed the chain's k",
	)

	target := ocommon.NewPoint(raw[0].Slot, raw[0].Hash)
	committed, rewindErr := ls.rollbackPrimaryChainInSecurityParamWindows(
		target,
	)
	require.Error(t, rewindErr)
	require.False(
		t,
		committed,
		"a rewind rejected on fork depth commits no truncation",
	)

	testutil.RequireNoReceive(
		t, txCh, 250*time.Millisecond,
		"a rejected windowed rewind must not publish undo events",
	)
	testutil.RequireNoReceive(
		t, errCh, 250*time.Millisecond,
		"a rejected windowed rewind must not publish undo decode errors",
	)

	require.Equal(
		t,
		raw[4].Slot,
		ls.chain.Tip().Point.Slot,
		"chain must be untouched by a rejected rewind",
	)
}

func TestEmitTransactionRollbackEvents_decodeFailureEmitsLedgerErrorPerBlock(
	t *testing.T,
) {
	t.Parallel()

	bus := newTestEventBus(t, nil)
	t.Cleanup(func() { bus.Stop() })

	subID, errCh := bus.Subscribe(LedgerErrorEventType)
	require.NotEqual(t, event.EventSubscriberId(0), subID)
	require.NotNil(t, errCh)
	t.Cleanup(func() {
		bus.Unsubscribe(LedgerErrorEventType, subID)
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ls := &LedgerState{
		config: LedgerStateConfig{
			EventBus: bus,
			Logger:   logger,
		},
	}
	rolledBack := []models.Block{
		{
			Slot:   100,
			Hash:   []byte{0x01, 0x02},
			Number: 10,
			Type:   0,
			Cbor:   []byte{0xff},
		},
		{
			Slot:   200,
			Hash:   []byte{0x03, 0x04},
			Number: 20,
			Type:   0,
			Cbor:   []byte{0xfe},
		},
	}

	require.NoError(t, ls.emitRollbackTransactionEvents(context.Background(), rolledBack))

	for i, wantSlot := range []uint64{100, 200} {
		evt := testutil.RequireReceive(
			t,
			errCh,
			testutil.AsyncWait,
			fmt.Sprintf("ledger error event %d (want slot %d)", i, wantSlot),
		)
		le, ok := evt.Data.(LedgerErrorEvent)
		require.True(t, ok, "event %d type", i)
		require.Equal(t, "rollback_tx_undo_decode", le.Operation)
		require.Equal(t, wantSlot, le.Point.Slot)
		require.Error(t, le.Error)
	}
}
