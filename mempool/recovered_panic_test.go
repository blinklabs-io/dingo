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
	"io"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/event"
	dingotestutil "github.com/blinklabs-io/dingo/internal/test/testutil"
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

// A panic while NextTxUntil holds the pool read lock and the cursor lock,
// recovered by its caller, must leave both free: a pool writer and another
// consumer's next call return.
//
// This uses the nil-entry stand-in for a corrupted index that the read-path
// tests use, one level down: NextTxUntil skips a nil pool entry, so the nil is
// the consumer's relay cache, which NextTxUntil writes under both locks.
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

	// If the panic left the pool read lock held behind a queued writer, then
	// this read blocks too, so that no consumer would relay again.
	read := make(chan *MempoolTransaction, 1)

	go func() { read <- other.NextTx(false) }()

	dingotestutil.RequireReceive(
		t, read, recoveredPanicBound,
		"another consumer's NextTx after a recovered NextTxUntil panic",
	)

	// The nil cache is replaced before Stop, which releases every cache.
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

// callRecovering runs call and returns the value of any panic it raised,
// recovering it the way net/http recovers a handler panic, so that the
// caller carries on.
func callRecovering(call func()) (recovered any) {
	defer func() { recovered = recover() }()

	call()

	return nil
}
