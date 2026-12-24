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

package mempool

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	dingotestutil "github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// recoveredPanicBound is how long a call after a recovered panic may take
// before the test reports it as blocked on a lock the panic left held. It
// only bounds a failure; no step waits on it.
const recoveredPanicBound = 5 * time.Second

// tipPanicValidator is a lagging ledger whose applied-tip read panics once
// when armed, as a ledger bug in Tip would. The first read after arming
// panics and disarms it, so every later read answers normally.
type tipPanicValidator struct {
	*laggingLedgerValidator

	// armed makes the next Tip call panic.
	armed atomic.Bool
}

func (v *tipPanicValidator) Tip() ochainsync.Tip {
	if v.armed.CompareAndSwap(true, false) {
		panic("applied tip read panics")
	}

	return v.laggingLedgerValidator.Tip()
}

// stillCurrentPanicValidator accepts every transaction in a validation
// session whose snapshot check panics once when armed, as a ledger bug in
// the snapshot read would.
type stillCurrentPanicValidator struct {
	*mockValidator

	// armed makes the next snapshot check panic.
	armed atomic.Bool
}

func (v *stillCurrentPanicValidator) WithTxValidationSession(
	_ context.Context,
	fn func(
		func(
			gledger.Transaction,
			map[utxoref.Key]struct{},
			map[utxoref.Key]lcommon.Utxo,
			*utxoref.StateOverlay,
		) error,
		func() bool,
		func(func() error) (bool, error),
	) error,
) error {
	stillCurrent := func() bool {
		if v.armed.CompareAndSwap(true, false) {
			panic("snapshot check panics")
		}

		return true
	}

	return fn(
		v.ValidateTxWithOverlay, stillCurrent, testCommitIfCurrent(stillCurrent),
	)
}

// producedPanicValidator accepts every transaction and, when armed, hands
// the pool a translated transaction whose produced-outputs read panics the
// second time, as a ledger bug in an output decode would. The first read,
// for the output addresses before the validation session, answers, so the
// panic lands in the admission's overlay read, under the pool lock.
type producedPanicValidator struct {
	*mockValidator

	// armed makes the next translated transaction panic.
	armed atomic.Bool

	// panicked records that a translated transaction's read panicked.
	panicked atomic.Bool
}

func (v *producedPanicValidator) TranslateSubmittedTx(
	tx gledger.Transaction,
) (gledger.Transaction, error) {
	if !v.armed.CompareAndSwap(true, false) {
		return tx, nil
	}

	return &producedPanicTx{Transaction: tx, panicked: &v.panicked}, nil
}

// producedPanicTx is a transaction whose second Produced call panics.
type producedPanicTx struct {
	gledger.Transaction

	// panicked is set just before the panic.
	panicked *atomic.Bool

	// reads counts Produced calls; one admission reads it on one goroutine.
	reads int
}

func (tx *producedPanicTx) Produced() []lcommon.Utxo {
	tx.reads++
	if tx.reads == 2 {
		tx.panicked.Store(true)
		panic("produced outputs read panics")
	}

	return tx.Transaction.Produced()
}

// producedReadValidator accepts every transaction and hands the pool a
// translated transaction that counts its produced-outputs reads, and panics
// on one of them when panicAt is set, as a ledger bug in an output decode
// would.
type producedReadValidator struct {
	*mockValidator

	// panicAt is the produced-outputs read, counted from 1, that panics; 0
	// means none does.
	panicAt atomic.Int32

	// reads counts the produced-outputs reads of the last translated
	// transaction.
	reads atomic.Int32
}

func (v *producedReadValidator) TranslateSubmittedTx(
	tx gledger.Transaction,
) (gledger.Transaction, error) {
	v.reads.Store(0)

	return &countedProducedTx{Transaction: tx, validator: v}, nil
}

// ValidateTxWithOverlay refuses a transaction spending an input a pending
// transaction already consumes, as the ledger's double-spend rule does, so
// that an input the pool left reserved shows as a refused resubmission.
func (v *producedReadValidator) ValidateTxWithOverlay(
	tx gledger.Transaction,
	consumed map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	_ *utxoref.StateOverlay,
) error {
	for _, input := range tx.Consumed() {
		if _, ok := consumed[utxoref.ForInput(input)]; ok {
			return fmt.Errorf("input %s already spent", input.String())
		}
	}

	return v.ValidateTx(tx)
}

// countedProducedTx is a transaction whose Produced calls its validator
// counts.
type countedProducedTx struct {
	gledger.Transaction

	// validator counts the reads and says which one panics.
	validator *producedReadValidator
}

func (tx *countedProducedTx) Produced() []lcommon.Utxo {
	if tx.validator.reads.Add(1) == tx.validator.panicAt.Load() {
		panic("produced outputs read panics")
	}

	return tx.Transaction.Produced()
}

// A panic on an admission's last produced-outputs read, the one that builds
// its pool record, must leave the pool as it was: the call returns
// ErrValidationPanic, nothing is admitted, and the same transaction is
// admitted when resubmitted, so that its inputs were not left reserved.
func TestAdmissionPanicOnLastOutputReadLeavesPoolUnchanged(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	era := uint(conway.EraIdConway)
	txBytes := getTestTxBytes(t)
	newPool := func(v TxValidator) *Mempool {
		return newTestMempoolWithValidator(t, v)
	}
	probe := admitProbe(t, newPool)

	v := &producedReadValidator{mockValidator: newMockValidator()}
	v.panicAt.Store(probe.reads)
	m := newPool(v)

	var err error
	recovered := callRecovering(func() { err = m.AddTransaction(ctx, era, txBytes) })
	require.Nil(t, recovered, "admission panic escaped AddTransaction")
	require.ErrorIs(t, err, ErrValidationPanic)
	require.Empty(t, m.Transactions(), "a panicking admission was admitted")

	v.panicAt.Store(0)
	require.NoError(
		t,
		m.AddTransaction(ctx, era, txBytes),
		"resubmit after a recovered admission panic",
	)
	require.Len(t, m.Transactions(), 1)
	require.NoError(t, m.Stop(ctx))
}

// A panic on the last produced-outputs read of an admission that evicts must
// evict nothing, so that a transaction the pool never admitted does not cost
// the pool the transactions it would have displaced.
func TestAdmissionPanicOnLastOutputReadEvictsNothing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	newPool := func(v TxValidator) *Mempool {
		return newEvictingMempool(t, v)
	}
	probe := admitProbe(t, newPool)
	require.Less(t, probe.pooled, 5, "a clean admission did not evict")

	v := &producedReadValidator{mockValidator: newMockValidator()}
	v.panicAt.Store(probe.reads)
	m := newPool(v)

	var err error
	recovered := callRecovering(func() {
		err = m.AddTransaction(ctx, uint(conway.EraIdConway), getTestTxBytes(t))
	})
	require.Nil(t, recovered, "admission panic escaped AddTransaction")
	require.ErrorIs(t, err, ErrValidationPanic)
	require.Len(t, m.Transactions(), 4, "a panicking admission evicted")
	require.NoError(t, m.Stop(ctx))
}

// A panic in an admission's overlay read, outside the validation guard,
// must come back from AddTransaction as ErrValidationPanic rather than
// escape to the caller, so that a malformed transaction cannot crash a
// submitter that does not recover panics.
func TestAdmissionOverlayReadPanicReturnsValidationPanic(t *testing.T) {
	t.Parallel()

	v := &producedPanicValidator{mockValidator: newMockValidator()}
	m := newTestMempoolWithValidator(t, v)
	ctx := context.Background()

	v.armed.Store(true)

	var err error
	recovered := callRecovering(func() {
		err = m.AddTransaction(ctx, uint(conway.EraIdConway), getTestTxBytes(t))
	})
	require.True(t, v.panicked.Load(), "overlay read did not panic")
	require.Nil(t, recovered, "admission panic escaped AddTransaction")
	require.ErrorIs(t, err, ErrValidationPanic)
	require.NoError(t, m.Stop(ctx))
}

// A CapacityFunc panic, recovered by an API handler as net/http recovers
// one, must not leave the capacity read held: the next read still runs the
// function and takes its new value.
func TestMempool_CapacityPanicDoesNotStallRefresh(t *testing.T) {
	t.Parallel()

	var (
		capacity atomic.Int64
		armed    atomic.Bool
	)

	capacity.Store(1 << 20)
	pool, err := NewFIFO(MempoolConfig{
		Validator:       newMockValidator(),
		MempoolCapacity: 1 << 20,
		CapacityFunc: func() int64 {
			if armed.CompareAndSwap(true, false) {
				panic("capacity read panics")
			}

			return capacity.Load()
		},
		PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	require.NoError(t, pool.Start(context.Background()))
	t.Cleanup(func() { _ = pool.Stop(context.Background()) })
	require.Equal(t, int64(1<<20), pool.CapacityBytes())

	// The handler recovers the panic, so the server carries on serving.
	armed.Store(true)
	recovered := callRecovering(func() { pool.CapacityBytes() })
	require.NotNil(t, recovered, "armed CapacityFunc did not panic")

	// If the panic left the capacity read held, then every later refresh
	// finds it taken and keeps the old capacity, so that the pool never
	// learns of a capacity change again.
	capacity.Store(2 << 20)
	read := make(chan int64, 1)

	go func() { read <- pool.CapacityBytes() }()

	got := dingotestutil.RequireReceive(
		t, read, recoveredPanicBound, "capacity read after a recovered panic",
	)
	require.Equal(
		t, int64(2<<20), got,
		"capacity not refreshed after a recovered CapacityFunc panic "+
			"(panic = %v): the capacity read was left held",
		recovered,
	)
}

// A panic while TransactionsBounded holds the pool read lock, recovered by
// an API handler, must leave the lock free: the next admission returns.
func TestMempool_TransactionsBoundedPanicDoesNotBlockWriter(t *testing.T) {
	t.Parallel()
	requireReadPanicFreesWriter(t, func(m *Mempool) {
		m.TransactionsBounded(0, 0)
	})
}

// A panic while TransactionHashes holds the pool read lock, recovered by an
// API handler, must leave the lock free: the next admission returns.
func TestMempool_TransactionHashesPanicDoesNotBlockWriter(t *testing.T) {
	t.Parallel()
	requireReadPanicFreesWriter(t, func(m *Mempool) {
		m.TransactionHashes(0)
	})
}

// A panic in the revalidation's pre-session section, which holds
// mutationMutex and the pool read lock, recovered by its caller as the event
// bus recovers a handler panic, must leave both free: the next submit
// returns.
func TestMempool_PreSessionPanicDoesNotBlockNextSubmit(t *testing.T) {
	t.Parallel()

	v := &tipPanicValidator{laggingLedgerValidator: newLaggingLedgerValidator(99)}
	m, err := newTestFIFOMempool(MempoolConfig{
		Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:        event.NewEventBus(nil, nil),
		PromRegistry:    prometheus.NewRegistry(),
		Validator:       v,
		MempoolCapacity: 1024 * 1024,
	})
	require.NoError(t, err)

	ctx := context.Background()
	era := uint(conway.EraIdConway)
	parentIn := indexTxInput{hash: [32]byte{0xf1}}
	otherIn := indexTxInput{hash: [32]byte{0xf2}}

	v.fund(parentIn)
	v.fund(otherIn)
	parentRaw, _ := buildIndexTx(t, indexTxSpec{
		inputs:  []indexTxInput{parentIn},
		outputs: []lcommon.Address{indexTestAddress(t, 1)},
	})
	otherRaw, _ := buildIndexTx(t, indexTxSpec{
		inputs:  []indexTxInput{otherIn},
		outputs: []lcommon.Address{indexTestAddress(t, 2)},
	})
	require.NoError(t, m.AddTransaction(ctx, era, parentRaw))

	// Block 100 confirms the parent while the ledger is at slot 99, so the
	// parent stays settled and the next revalidation reads the applied tip in
	// its pre-session section.
	m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
		Block: blockCarryingTxs(t, 100, parentRaw),
	}))
	require.NoError(t, m.rebuildAfterChainUpdate(ctx))

	v.armed.Store(true)
	recovered := callRecovering(func() { _ = m.rebuildOverlay(ctx) })
	require.NotNil(t, recovered, "armed Tip did not panic in the rebuild")

	// If the panic left mutationMutex or the pool lock held, then this submit
	// blocks on it, so that one bad ledger read would stop every later
	// admission. Stop is not deferred, because it would block on the same
	// lock.
	done := make(chan error, 1)

	go func() { done <- m.AddTransaction(ctx, era, otherRaw) }()

	require.NoError(t, dingotestutil.RequireReceive(
		t, done, recoveredPanicBound,
		"submit after a recovered pre-session panic: a lock was left held",
	))
	require.NoError(t, m.Stop(context.Background()))
	m.eventBus.Close()
}

// A panic in the admission's overlay read, which holds the pool lock,
// recovered by its caller as an API handler recovers one, must leave the
// pool lock free: the next submit returns.
func TestMempool_OverlayReadPanicFreesPool(t *testing.T) {
	t.Parallel()

	v := &producedPanicValidator{mockValidator: newMockValidator()}
	m := newTestMempoolWithValidator(t, v)
	ctx := context.Background()
	era := uint(conway.EraIdConway)
	txBytes := getTestTxBytes(t)

	v.armed.Store(true)
	callRecovering(func() { _ = m.AddTransaction(ctx, era, txBytes) })
	require.True(t, v.panicked.Load(), "overlay read did not panic")

	// If the panic left the pool lock held, then this submit blocks on it,
	// so that one bad transaction would stop every later admission. Stop is
	// not deferred, because it would block on the same lock.
	done := make(chan error, 1)

	go func() { done <- m.AddTransaction(ctx, era, txBytes) }()

	require.NoError(t, dingotestutil.RequireReceive(
		t, done, recoveredPanicBound,
		"submit after a recovered overlay-read panic: pool lock left held",
	))
	require.NoError(t, m.Stop(context.Background()))
}

// A panic in the rebuild's snapshot check, which its commit runs while it
// holds mutationMutex, recovered by its caller, must leave it free: the
// rebuild returns and the next submit returns.
//
// The catch-up read before the commit (readCatchupWindow, readLiveOrder)
// calls no validator code, so this test does not reach its defers.
func TestMempool_CatchupPanicDoesNotBlockNextSubmit(t *testing.T) {
	t.Parallel()

	v := &stillCurrentPanicValidator{mockValidator: newMockValidator()}
	m := newTestMempoolWithValidator(t, v)
	ctx := context.Background()

	// The session's snapshot check runs in the rebuild's commit while it holds
	// mutationMutex, so arming it puts the panic there.
	v.armed.Store(true)
	requireRebuildPanicFreesSubmit(t, m, func() {})
	require.NoError(t, m.Stop(ctx))
}

// A panic in readCatchupWindow, recovered by its caller, must leave
// mutationMutex free.
//
// The panic source is the mutationWindow overflow: with an unbounded delta
// cap and a journal start past its first entry, idx+limit wraps negative and
// the slice bound panics. When that overflow is fixed, this test stops
// panicking and must be re-pointed to a real panic source inside the window.
func TestMempool_CatchupWindowPanicFreesMutationLock(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)

	// Two journal entries and a read from past the first put idx at 1, so
	// that idx+math.MaxInt overflows.
	m.mutationMutex.Lock()
	m.revalidationDeltaCap = math.MaxInt
	m.mutationJournal = []mempoolMutation{{seq: 1}, {seq: 2}}
	m.mutationMutex.Unlock()

	recovered := callRecovering(func() { _, _ = m.readCatchupWindow(1) })
	require.NotNil(t, recovered, "readCatchupWindow did not panic; re-point this test")
	require.True(
		t, m.mutationMutex.TryLock(), "mutationMutex left held",
	)
	m.mutationMutex.Unlock()
	require.NoError(t, m.Stop(context.Background()))
}

// A panic in the rebuild's commit, which holds mutationMutex, the pool lock
// and consumersMutex, recovered by its caller, must leave all three free:
// the rebuild returns and the next submit returns.
//
// The panic comes from the pool's own state: a nil consumer, standing for a
// corrupted consumer index, whose cursor the commit translates.
func TestMempool_RebuildCommitPanicDoesNotBlockNextSubmit(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	ctx := context.Background()
	corrupt := newTestConnectionId(7)

	m.consumersMutex.Lock()
	m.consumers[corrupt] = nil
	m.consumersMutex.Unlock()

	// The nil consumer is removed before the submit, by the goroutine that
	// submits, so that a consumersMutex left held fails the bound and does
	// not hang the test.
	requireRebuildPanicFreesSubmit(t, m, func() {
		m.consumersMutex.Lock()
		defer m.consumersMutex.Unlock()

		delete(m.consumers, corrupt)
	})
	require.NoError(t, m.Stop(ctx))
}

// A panic in RemoveTransaction, which holds mutationMutex, the pool lock and
// consumersMutex, recovered by an API handler, must leave all three free:
// the next submit returns.
//
// The panic comes from the pool's own state: a nil consumer, standing for a
// corrupted consumer index, whose cursor the removal adjusts.
func TestMempool_RemoveTransactionPanicDoesNotBlockNextSubmit(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	ctx := context.Background()
	corrupt := newTestConnectionId(8)

	addMockTransactions(t, m, 1)
	m.consumersMutex.Lock()
	m.consumers[corrupt] = nil
	m.consumersMutex.Unlock()

	recovered := callRecovering(func() { m.RemoveTransaction("tx-hash-0") })
	require.NotNil(t, recovered, "removal past a nil consumer did not panic")

	// The nil consumer is removed by the goroutine that submits, so that a
	// consumersMutex left held fails the bound and does not hang the test.
	txBytes := getTestTxBytes(t)
	done := make(chan error, 1)

	go func() {
		m.consumersMutex.Lock()
		delete(m.consumers, corrupt)
		m.consumersMutex.Unlock()
		done <- m.AddTransaction(ctx, uint(conway.EraIdConway), txBytes)
	}()

	require.NoError(t, dingotestutil.RequireReceive(
		t, done, recoveredPanicBound,
		"submit after a recovered removal panic: a lock was left held",
	))
	require.NoError(t, m.Stop(ctx))
}

// A panic while NextTxUntil holds the pool read lock and the cursor lock,
// recovered by its caller, must leave both free: a pool writer and another
// consumer's next call return.
//
// The read-path tests stand in for a corrupted index with a nil pool entry,
// which NextTxUntil skips. Here the nil is the consumer's own relay cache
// instead, which NextTxUntil writes under both locks, so the panic comes from
// inside the locked read.
func TestMempool_NextTxUntilPanicDoesNotStallNextCall(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	ctx := context.Background()
	panicking := mustAddConsumer(t, m, newTestConnectionId(0))
	other := mustAddConsumer(t, m, newTestConnectionId(1))

	panicking.cache = nil
	addMockTransactions(t, m, 1)

	recovered := callRecovering(func() { panicking.NextTxUntil(false, nil) })
	require.NotNil(t, recovered, "write to a nil consumer cache did not panic")

	// If the panic left the pool read lock held, then this admission blocks
	// on the pool write lock, so that one panicking consumer would stop every
	// pool writer. Stop is not deferred, because it would block on the same
	// lock.
	txBytes := getTestTxBytes(t)
	written := make(chan error, 1)

	go func() {
		written <- m.AddTransaction(ctx, uint(conway.EraIdConway), txBytes)
	}()

	require.NoError(t, dingotestutil.RequireReceive(
		t, written, recoveredPanicBound,
		"admission after a recovered NextTxUntil panic: "+
			"the pool read lock was left held",
	))

	// If the panic left the panicking consumer's cursor lock held, then this
	// removal blocks on it while it holds the pool lock, so that every
	// consumer's next call and every pool writer would wait forever.
	removed := make(chan struct{}, 1)

	go func() {
		m.RemoveTransaction("tx-hash-0")
		removed <- struct{}{}
	}()

	dingotestutil.RequireReceive(
		t, removed, recoveredPanicBound,
		"removal after a recovered NextTxUntil panic: cursor lock left held",
	)

	// If the panic left the pool read lock held behind a queued writer, then
	// this read blocks too, so that no consumer would relay again.
	read := make(chan *MempoolTransaction, 1)

	go func() { read <- other.NextTx(false) }()

	dingotestutil.RequireReceive(
		t, read, recoveredPanicBound,
		"another consumer's NextTx after a recovered NextTxUntil panic",
	)

	// ClearCache replaces the nil cache with an empty one before Stop, which
	// releases every cache.
	panicking.ClearCache()
	require.NoError(t, m.Stop(ctx))
}

// requireReadPanicFreesWriter makes read panic while it holds the pool read
// lock, recovers it as an API handler would, and requires the next admission
// to return.
//
// No port runs under that read lock, so the panic comes from the pool's own
// state: a nil entry in the admission-order slice, which the read
// dereferences, standing for a corrupted index. The pool has no DAG, so both
// reads take that slice.
func requireReadPanicFreesWriter(t *testing.T, read func(m *Mempool)) {
	t.Helper()

	m := newTestMempool(t)
	txBytes := getTestTxBytes(t)

	m.Lock()
	m.transactions = append(m.transactions, nil)
	m.Unlock()

	recovered := callRecovering(func() { read(m) })
	require.NotNil(t, recovered, "read of a nil pool entry did not panic")

	// If the panic left the read lock held, then this admission blocks on
	// the pool write lock, so that one panicking API read would stop every
	// pool writer. Stop is not deferred, because it would block on the same
	// lock.
	done := make(chan error, 1)

	go func() {
		done <- m.AddTransaction(
			context.Background(), uint(conway.EraIdConway), txBytes,
		)
	}()

	require.NoError(t, dingotestutil.RequireReceive(
		t, done, recoveredPanicBound,
		"admission after a recovered read panic: the read lock was left held",
	))

	// The nil entry is removed before Stop, which walks every entry.
	m.Lock()
	m.transactions = slices.DeleteFunc(
		m.transactions,
		func(tx *MempoolTransaction) bool { return tx == nil },
	)
	m.Unlock()
	require.NoError(t, m.Stop(context.Background()))
}

// requireRebuildPanicFreesSubmit runs a rebuild that panics inside its
// validation session, requires that the guard turned the panic into an error
// (a panic that escaped is recovered as an API handler would), and requires
// the rebuild and then the next submit to return within the bound. prepare runs
// after the rebuild, on the submitting goroutine, to undo what made the
// rebuild panic.
func requireRebuildPanicFreesSubmit(
	t *testing.T,
	m *Mempool,
	prepare func(),
) {
	t.Helper()

	ctx := context.Background()
	rebuilt := make(chan error, 1)

	// If the panic left a lock held, then the rebuild's own journal close
	// blocks on mutationMutex after the guard recovers it, so the rebuild
	// itself must return within the bound.
	go func() {
		var err error

		callRecovering(func() { err = m.rebuildOverlay(ctx) })
		rebuilt <- err
	}()

	// The rebuild's validation guard recovers the panic, so it returns an
	// error that stands for it; without a panic it returns nil.
	require.ErrorIs(t, dingotestutil.RequireReceive(
		t, rebuilt, recoveredPanicBound,
		"rebuild after a panic in it: a lock was left held",
	), ErrValidationPanic, "the rebuild did not panic")

	// If the panic left a lock held, then this submit blocks on it, so that
	// one panicking rebuild would stop every later admission.
	txBytes := getTestTxBytes(t)
	done := make(chan error, 1)

	go func() {
		prepare()
		done <- m.AddTransaction(ctx, uint(conway.EraIdConway), txBytes)
	}()

	require.NoError(t, dingotestutil.RequireReceive(
		t, done, recoveredPanicBound,
		"submit after a recovered rebuild panic: a lock was left held",
	))
}

// clearOverlay stands a nil overlay in for a corrupted pool. The pool's
// workers are running, so the write takes the pool lock. Its cleanup puts
// the overlay back before stopping the pool, so that Stop's teardown has an
// overlay to reset and the workers end with the test.
func clearOverlay(t *testing.T, m *Mempool) {
	t.Helper()

	m.Lock()
	overlay := m.overlay
	m.overlay = nil
	m.Unlock()

	t.Cleanup(func() {
		m.Lock()
		m.overlay = overlay
		m.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, m.Stop(ctx))
	})
}

// probeResult is what one clean admission into a fresh pool shows.
type probeResult struct {
	// reads is the number of produced-outputs reads the admission made.
	reads int32

	// pooled is the number of transactions the pool held afterwards.
	pooled int
}

// admitProbe admits the test transaction into a pool newPool builds with a
// read-counting validator, so that a test can panic on the admission's last
// produced-outputs read whatever the number of reads before it.
func admitProbe(t *testing.T, newPool func(TxValidator) *Mempool) probeResult {
	t.Helper()

	ctx := context.Background()
	v := &producedReadValidator{mockValidator: newMockValidator()}
	m := newPool(v)
	require.NoError(t, m.AddTransaction(ctx, uint(conway.EraIdConway), getTestTxBytes(t)))

	pooled := len(m.Transactions())
	require.NoError(t, m.Stop(ctx))

	return probeResult{
		reads:  v.reads.Load(),
		pooled: pooled,
	}
}

// newEvictingMempool builds a pool with validator v holding four 100-byte
// transactions, 400 of its 1000 bytes with the eviction watermark at half,
// so that admitting the test transaction evicts from the pool's front.
func newEvictingMempool(t *testing.T, v TxValidator) *Mempool {
	t.Helper()

	m, err := newTestFIFOMempool(MempoolConfig{
		Logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:           event.NewEventBus(nil, nil),
		PromRegistry:       prometheus.NewRegistry(),
		Validator:          v,
		MempoolCapacity:    1000,
		EvictionWatermark:  0.50,
		RejectionWatermark: 0.90,
	})
	require.NoError(t, err)
	require.NoError(t, m.Start(context.Background()))

	addMockTransactionsOfSize(t, m, 4, 100)

	return m
}

// callRecovering runs call and returns the value of any panic it raised,
// recovering it the way net/http recovers a handler panic, so that the
// caller carries on.
func callRecovering(call func()) (recovered any) {
	defer func() { recovered = recover() }()

	call()

	return nil
}

// A panic in releaseUnsettled, which holds the pool lock, recovered by its
// caller, must leave it free. The panic comes from the pool's own state: a
// nil overlay, standing for a corrupted pool.
func TestMempool_ReleaseUnsettledPanicFreesPool(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	clearOverlay(t, m)

	recovered := callRecovering(func() {
		m.releaseUnsettled(map[string]struct{}{"h": {}})
	})
	require.NotNil(t, recovered, "release over a nil overlay did not panic")

	requirePoolLockFree(t, m, "releaseUnsettled")
}

// A panic in reopenRebuildStart, which holds the pool read lock, recovered
// by its caller, must leave it free, so that a writer is not blocked.
func TestMempool_ReopenRebuildStartPanicFreesPool(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	clearOverlay(t, m)

	recovered := callRecovering(func() { _, _ = m.reopenRebuildStart() })
	require.NotNil(t, recovered, "reopen over a nil overlay did not panic")

	requirePoolLockFree(t, m, "reopenRebuildStart")
}

// A panic in remapCursor, which holds the consumer's cursor lock, recovered
// by its caller, must leave it free. The panic comes from an empty prefix
// table, standing for a corrupted live order read.
func TestMempool_RemapCursorPanicFreesCursorLock(t *testing.T) {
	t.Parallel()

	m := newTestMempool(t)
	consumer := mustAddConsumer(t, m, newTestConnectionId(0))

	recovered := callRecovering(func() { consumer.remapCursor(nil) })
	require.NotNil(t, recovered, "remap over an empty table did not panic")

	locked := make(chan struct{}, 1)

	go func() {
		consumer.nextTxIdxMu.Lock()
		consumer.nextTxIdxMu.Unlock() //nolint:staticcheck // only the acquisition is observed
		locked <- struct{}{}
	}()

	dingotestutil.RequireReceive(
		t, locked, recoveredPanicBound,
		"cursor lock after a recovered remapCursor panic: left held",
	)
	require.NoError(t, m.Stop(context.Background()))
}

// requirePoolLockFree requires that the pool write lock can be taken within
// the bound after a recovered panic in site.
func requirePoolLockFree(t *testing.T, m *Mempool, site string) {
	t.Helper()

	locked := make(chan struct{}, 1)

	go func() {
		m.Lock()
		m.Unlock() //nolint:staticcheck // only the acquisition is observed
		locked <- struct{}{}
	}()

	dingotestutil.RequireReceive(
		t, locked, recoveredPanicBound,
		"pool lock after a recovered "+site+" panic: left held",
	)
}
