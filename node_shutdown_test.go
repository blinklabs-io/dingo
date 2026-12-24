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

package dingo

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/leiosdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/blockpromote"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/forging"
	midnightindexer "github.com/blinklabs-io/dingo/midnight/indexer"
	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/blinklabs-io/dingo/plugin"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShutdownReportsMidnightDrainFailure(t *testing.T) {
	t.Parallel()
	for _, blocked := range []bool{false, true} {
		t.Run(fmt.Sprintf("blocked=%t", blocked), func(t *testing.T) {
			db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
			require.NoError(t, err)
			indexerDB, err := dbtest.NewIndexerDatabase(
				t, db, dbtest.IndexerOptions{},
			)
			require.NoError(t, err)
			bus := event.NewEventBus(nil, nil)
			defer bus.Close()
			entered, release := make(chan struct{}), make(chan struct{})
			defer close(release)
			idx, err := midnightindexer.New(midnightindexer.Config{
				EventBus: bus, Metadata: indexerDB.Metadata(),
				FatalErrorFunc: func(error) { close(entered); <-release },
			})
			require.NoError(t, err)
			require.NoError(t, idx.Start())
			if blocked {
				bus.Publish(ledger.BlockEventType, event.NewEvent(ledger.BlockEventType,
					ledger.BlockEvent{Action: ledger.BlockActionApply, Block: models.Block{}}))
				testutil.RequireReceive(t, entered, time.Second, "indexer handler did not start")
			}
			// The indexer's independently owned bus isolates its drain result.
			n := &Node{
				config:          NewConfig(WithShutdownTimeout(time.Second)),
				db:              db,
				indexerDB:       indexerDB,
				midnightIndexer: idx,
			}
			n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
			err = n.Stop()
			if blocked {
				if !errors.Is(err, errStorageDrainUnconfirmed) {
					t.Fatalf("shutdown omitted the indexer drain sentinel: %v", err)
				}
				require.ErrorIs(t, err, context.DeadlineExceeded)
				_, readErr := indexerDB.Metadata().GetBackfillCheckpoint("midnight", nil)
				require.NoError(t, readErr, "storage must remain open while the indexer is using it")
				_, readErr = db.GetTip(nil)
				require.NoError(t, readErr, "storage must remain open while the indexer is using it")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestNodeStopEscalatesWhenPhase1ComponentNeverReturns is the point of the
// change. Before this fix, node_shutdown.go called each
// phase-1 component's Stop directly; a Stop that cancelled its own context
// and then waited on a WaitGroup with no bound of its own (see
// stopWithDeadline's doc comment in node_lifecycle.go) could wedge Node.Stop
// forever, well past the configured shutdown timeout, with no error the
// caller could act on. Live restore and truncate already bound this same style
// of wait in quiesceForLiveLifecycleOp but not on this, the normal
// process-shutdown path.
//
// The chain-selected-to-none worker can outlive the shutdown deadline.
func TestNodeStopEscalatesWhenPhase1ComponentNeverReturns(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		workerDone := make(chan struct{})
		defer close(workerDone)
		n := &Node{
			config:                      NewConfig(WithShutdownTimeout(20 * time.Millisecond)),
			chainSelectedNoneWorkerDone: workerDone,
		}
		n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
		creds := &forging.PoolCredentials{}
		n.blockProducerCreds.Store(creds)

		done := make(chan error, 1)
		go func() { done <- n.Stop() }()
		err := testutil.RequireReceive(
			t, done, time.Second, "Node.Stop did not return",
		)
		// Join ready shutdown work before checking the credentials. A stop
		// launched after the deadline could still run after Node.Stop returns.
		synctest.Wait()
		require.ErrorIs(t, err, errStorageDrainUnconfirmed)
		require.ErrorContains(t, err, "chain-selected-to-none worker")
		require.Same(
			t, creds, n.blockProducerCreds.Load(),
			"unconfirmed consumers must retain their credentials",
		)
	})
}

// TestNodeStopSkipsDatabaseCloseWhenPhase1DrainUnconfirmed proves the second
// half of the fix: an unfinished phase-1 wait must also suppress the phase-3
// database close, matching the existing ledgerState-close-failure case
// (node_shutdown.go's ledgerStateDrainConfirmed), since a component that
// never confirmed stopping may still be using n.db.
func TestNodeStopSkipsDatabaseCloseWhenPhase1DrainUnconfirmed(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)

	workerDone := make(chan struct{})
	defer close(workerDone)
	n := &Node{
		db:                          db,
		config:                      NewConfig(WithShutdownTimeout(20 * time.Millisecond)),
		chainSelectedNoneWorkerDone: workerDone,
	}
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	done := make(chan error, 1)
	go func() { done <- n.Stop() }()

	var stopErr error
	select {
	case stopErr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal(
			"Node.Stop did not return; its phase 1 component stops " +
				"are not bounded",
		)
	}
	require.Error(t, stopErr)
	require.ErrorIs(t, stopErr, errStorageDrainUnconfirmed)
	require.ErrorContains(t, stopErr, "chain-selected-to-none worker")
	// node_shutdown.go's phase 3 emits this message from a branch that is
	// mutually exclusive with calling n.db.Close: its presence is direct
	// proof the close branch did not run.
	assert.ErrorContains(t, stopErr, "database close skipped")
	_, readErr := db.GetTip(nil)
	require.NoError(t, readErr, "storage must remain available to the worker")
}

type blockedLeiosVolatileStore struct {
	leiosdb.Store
	entered chan struct{}
	release chan struct{}
}

func (s *blockedLeiosVolatileStore) PutVolatile(ref leiosdb.Ref, content leiosdb.Content) error {
	close(s.entered)
	<-s.release
	return s.Store.PutVolatile(ref, content)
}

// holdLeiosBroadcast parks a real endorser block write after Ouroboros has
// registered it with the persistence drain.
func holdLeiosBroadcast(t *testing.T, n *Node) func() {
	t.Helper()
	manifest := lcommon.LeiosEndorserBlock{
		TransactionReferences: []lcommon.LeiosTransactionReference{{
			TransactionHash: lcommon.Blake2b256Hash([]byte{1}),
			TransactionSize: 1,
		}},
	}
	raw, err := manifest.MarshalCBOR()
	require.NoError(t, err)
	store, err := leiosdb.Open(leiosdb.Options{})
	require.NoError(t, err)
	blocked := &blockedLeiosVolatileStore{
		Store: store, entered: make(chan struct{}), release: make(chan struct{}),
	}
	n.db.SetLeiosDB(blocked)

	release := sync.OnceFunc(func() { close(blocked.release) })
	finished := make(chan struct{})
	var writeErr error
	t.Cleanup(func() {
		release()
		testutil.RequireReceive(t, finished, 5*time.Second, "Leios write did not finish")
		require.NoError(t, store.Close())
	})
	go func() {
		defer close(finished)
		hash := lcommon.Blake2b256Hash(raw)
		writeErr = n.ouroboros().BroadcastEndorserBlock(1, hash.Bytes(), raw, nil)
	}()
	select {
	case <-blocked.entered:
	case <-finished:
		t.Fatalf("Leios write returned before reaching the store: %v", writeErr)
	case <-time.After(5 * time.Second):
		t.Fatal("Leios write did not reach the store")
	}
	return func() {
		release()
		testutil.RequireReceive(t, finished, 5*time.Second, "Leios write did not finish")
		require.NoError(t, writeErr)
	}
}

func TestNodeStopSkipsStorageCloseWhenLeiosPersistenceDrainUnconfirmed(
	t *testing.T,
) {
	t.Parallel()
	n, _ := newLiveLifecycleTestNode(t, 1)
	n.config.cfg.ShutdownTimeout = "30s"
	finishBroadcast := holdLeiosBroadcast(t, n)

	stopErr := n.Stop()
	require.ErrorIs(t, stopErr, errStorageDrainUnconfirmed)
	require.ErrorIs(t, stopErr, ouroborosPkg.ErrLeiosPersistDrainUnconfirmed)
	require.ErrorContains(
		t, stopErr,
		"database close skipped: storage-user drain unconfirmed",
	)
	_, err := n.db.GetTip(nil)
	require.NoError(
		t, err,
		"database must remain usable after an unconfirmed Leios worker drain",
	)
	finishBroadcast()
	require.NoError(t, n.ouroboros().Close())
}

// Closing Ouroboros releases its protocol resources, including LocalStateQuery
// pins. The connection drain must precede that release because until then a
// client can acquire a new pin.
func TestNodeStopReleasesOuroborosAfterConnectionsDrain(t *testing.T) {
	t.Parallel()
	n, _ := newLiveLifecycleTestNode(t, 1)
	order := &shutdownOrderLogHandler{}
	n.config.logger = slog.New(order)
	require.NoError(t, n.ouroboros().Close())
	registerer := &shutdownOrderRegisterer{
		Registerer: prometheus.NewRegistry(),
		order:      order,
	}
	cfg := n.ouroborosConfig
	cfg.PromRegistry = registerer
	ouro, err := ouroborosPkg.NewOuroboros(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ouro.Close()) })
	require.NotNil(t, registerer.first, "Ouroboros must have a collector to release")
	n.ouroborosRef.Store(ouro)

	require.NoError(t, n.Stop())

	closes := order.indexes("ouroboros collector released")
	require.Len(t, closes, 1, "shutdown must release the Ouroboros collector once")
	phase2 := order.indexes("shutdown phase 2 complete")
	phase3 := order.indexes("shutdown phase 3: flushing state")
	require.Len(t, phase2, 1)
	require.Len(t, phase3, 1)
	assert.Greater(t, closes[0], phase2[0],
		"Ouroboros must close after connections drain")
	assert.Less(t, closes[0], phase3[0],
		"Ouroboros must close before the database closes")
}

type shutdownOrderRegisterer struct {
	prometheus.Registerer
	order *shutdownOrderLogHandler
	first prometheus.Collector
}

func (r *shutdownOrderRegisterer) Register(c prometheus.Collector) error {
	if err := r.Registerer.Register(c); err != nil {
		return err
	}
	if r.first == nil {
		r.first = c
	}
	return nil
}

func (r *shutdownOrderRegisterer) Unregister(c prometheus.Collector) bool {
	removed := r.Registerer.Unregister(c)
	if c == r.first && removed {
		r.order.add("ouroboros collector released")
	}
	return removed
}

// shutdownOrderLogHandler records log messages, plus markers a test adds, in
// the order they happen.
type shutdownOrderLogHandler struct {
	mu      sync.Mutex
	entries []string
}

func (h *shutdownOrderLogHandler) add(entry string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.entries = append(h.entries, entry)
}

func (h *shutdownOrderLogHandler) indexes(entry string) []int {
	h.mu.Lock()
	defer h.mu.Unlock()
	var ret []int
	for i, e := range h.entries {
		if e == entry {
			ret = append(ret, i)
		}
	}
	return ret
}

func (h *shutdownOrderLogHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h *shutdownOrderLogHandler) Handle(
	_ context.Context,
	record slog.Record,
) error {
	h.add(record.Message)
	return nil
}

func (h *shutdownOrderLogHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h *shutdownOrderLogHandler) WithGroup(string) slog.Handler {
	return h
}

// shutdownTestResourceLogHandler counts closeWithShutdownTimeout's log records
// for one resource. closeWithShutdownTimeout logs exactly one record carrying
// the resource name on every path before it returns -- closed, failed, or
// timed out -- so a zero count once Node.Stop has returned is synchronous
// proof shutdown never began closing that resource.
type shutdownTestResourceLogHandler struct {
	resource string
	count    *atomic.Int32
}

func (h shutdownTestResourceLogHandler) Enabled(
	context.Context,
	slog.Level,
) bool {
	return true
}

func (h shutdownTestResourceLogHandler) Handle(
	_ context.Context,
	record slog.Record,
) error {
	record.Attrs(func(a slog.Attr) bool {
		if a.Key == "resource" && a.Value.String() == h.resource {
			h.count.Add(1)
			return false
		}
		return true
	})
	return nil
}

func (h shutdownTestResourceLogHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h shutdownTestResourceLogHandler) WithGroup(string) slog.Handler {
	return h
}

// TestNodeStopSkipsLedgerStateCloseWhenPhase1DrainUnconfirmed pins that an
// unfinished phase-1 wait suppresses the phase-3 LedgerState.Close, not only
// the database close after it. The block forger, leader election, and both
// Leios managers call into n.ledgerState from their own goroutines, so a
// component whose Stop outlived the shutdown deadline may still be using it.
// Restore and Truncate skip closeStorageForLiveLifecycleOp, and with it
// LedgerState.Close, on the same errStorageDrainUnconfirmed from quiesce.
//
// The stop is wedged past the deadline, so phase 3 runs with the shutdown
// context already expired and closeWithShutdownTimeout returns without
// waiting for a Close it starts. Two observations cover that: the node's
// close log for "ledgerState" (synchronous, see
// shutdownTestResourceLogHandler), and the ledger state's own Close log, which
// a Close started in the background emits shortly after Node.Stop returns.
func TestNodeStopSkipsLedgerStateCloseWhenPhase1DrainUnconfirmed(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	ledgerCloseStarted := make(chan struct{}, 1)
	ledgerState, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database:     db,
		UtxoSet:      livesettest.OpenLedgerDB(t, db),
		ChainManager: chainManager,
		Logger: slog.New(nodeTestLogSignalHandler{
			message: "waiting for in-flight header replay goroutines",
			seen:    ledgerCloseStarted,
		}),
	})
	require.NoError(t, err)
	// Runs after release below and before the database cleanup dbtest
	// registered: the fixed shutdown deliberately leaves both open.
	t.Cleanup(func() { _ = ledgerState.Close() })

	workerDone := make(chan struct{})
	defer close(workerDone)
	var ledgerCloseLogs atomic.Int32
	n := &Node{
		db:                       db,
		ledgerState:              ledgerState,
		config:                   NewConfig(WithShutdownTimeout(20 * time.Millisecond)),
		peerDisconnectWorkerDone: workerDone,
	}
	n.config.logger = slog.New(shutdownTestResourceLogHandler{
		resource: "ledgerState",
		count:    &ledgerCloseLogs,
	})

	done := make(chan error, 1)
	go func() { done <- n.Stop() }()

	var stopErr error
	select {
	case stopErr = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal(
			"Node.Stop did not return; its phase 1 component stops " +
				"are not bounded",
		)
	}
	require.ErrorIs(t, stopErr, errStorageDrainUnconfirmed)
	require.ErrorContains(t, stopErr, "peer disconnect worker")
	assert.ErrorContains(t, stopErr, "ledger state close skipped")
	assert.Zero(t, ledgerCloseLogs.Load(),
		"shutdown began closing ledger state although a phase 1 component "+
			"never confirmed stopping")

	select {
	case <-ledgerCloseStarted:
		t.Fatal(
			"LedgerState.Close ran although a phase 1 component never " +
				"confirmed stopping",
		)
	case <-time.After(250 * time.Millisecond):
	}
}

// TestNodeStopClosesLedgerStateWhenPhase1DrainConfirmed is the control for
// TestNodeStopSkipsLedgerStateCloseWhenPhase1DrainUnconfirmed: when every
// phase-1 stop returns within the deadline, phase 3 still closes the ledger
// state. Without it, a guard that skipped the close unconditionally would pass
// the unconfirmed-path test.
//
// Deterministic without a wait: the shutdown context has not expired, so
// closeWithShutdownTimeout returns only after LedgerState.Close has, and Close
// emits its header-replay log before returning.
func TestNodeStopClosesLedgerStateWhenPhase1DrainConfirmed(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	ledgerCloseStarted := make(chan struct{}, 1)
	ledgerState, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database:     db,
		UtxoSet:      livesettest.OpenLedgerDB(t, db),
		ChainManager: chainManager,
		Logger: slog.New(nodeTestLogSignalHandler{
			message: "waiting for in-flight header replay goroutines",
			seen:    ledgerCloseStarted,
		}),
	})
	require.NoError(t, err)

	var ledgerCloseLogs atomic.Int32
	// n.db is left unset: dbtest's cleanup owns the database close, and this
	// test is about the ledger state close alone.
	workerDone := make(chan struct{})
	close(workerDone)
	n := &Node{
		ledgerState:              ledgerState,
		config:                   NewConfig(WithShutdownTimeout(5 * time.Second)),
		peerDisconnectWorkerDone: workerDone,
	}
	n.config.logger = slog.New(shutdownTestResourceLogHandler{
		resource: "ledgerState",
		count:    &ledgerCloseLogs,
	})

	assert.NoError(t, n.Stop())
	assert.Equal(t, int32(1), ledgerCloseLogs.Load(),
		"shutdown must close ledger state once phase 1 confirmed stopping")
	select {
	case <-ledgerCloseStarted:
	default:
		t.Fatal("LedgerState.Close did not run after a confirmed phase 1 drain")
	}
}

// TestNodeStopBoundsPhase1StopsByOneShutdownDeadline pins that phase-1 stops
// share the single shutdown deadline rather than each getting a fresh
// shutdown timeout. With a fresh budget per stop, N wedged components hold
// Node.Stop for at least N timeouts; by then the shutdown context every
// later phase uses has long expired, so the extra wait cannot buy a
// confirmed ledger-state or database close.
func TestNodeStopBoundsPhase1StopsByOneShutdownDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const shutdownTimeout = 100 * time.Millisecond
		selectedDone, disconnectDone := make(chan struct{}), make(chan struct{})
		defer close(selectedDone)
		defer close(disconnectDone)
		n := &Node{
			config:                      NewConfig(WithShutdownTimeout(shutdownTimeout)),
			chainSelectedNoneWorkerDone: selectedDone,
			peerDisconnectWorkerDone:    disconnectDone,
		}
		n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))

		start := time.Now()
		done := make(chan error, 1)
		go func() { done <- n.Stop() }()
		err := testutil.RequireReceive(
			t, done, time.Second, "Node.Stop did not return",
		)
		require.ErrorIs(t, err, errStorageDrainUnconfirmed)
		require.ErrorContains(t, err, "chain-selected-to-none worker")
		require.ErrorContains(t, err, "peer disconnect worker")
		assert.Equal(t, shutdownTimeout, time.Since(start),
			"phase 1 stops must share the one shutdown deadline")
	})
}

// TestNodeStopBoundsEventBusCloseAndSkipsDatabaseClose proves a SubscribeFunc
// handler that never returns cannot hold Node.Stop past its shutdown timeout,
// and that the stuck handler suppresses the database close it may still be
// using.
func TestNodeStopBoundsEventBusCloseAndSkipsDatabaseClose(t *testing.T) {
	t.Parallel()

	const stuckType event.EventType = "test.shutdown_stuck_handler"
	bus := event.NewEventBus(nil, nil)
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	bus.SubscribeFunc(stuckType, func(event.Event) {
		close(entered)
		<-release
	})
	bus.Publish(stuckType, event.NewEvent(stuckType, struct{}{}))
	testutil.RequireReceive(t, entered, 5*time.Second, "handler never started")

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)

	n := &Node{db: db, eventBus: bus}
	n.config = NewConfig(WithShutdownTimeout(50 * time.Millisecond))
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	done := make(chan error, 1)
	go func() { done <- n.Stop() }()
	stopErr := testutil.RequireReceive(t, done, 5*time.Second,
		"Node.Stop did not return while an event handler was blocked")

	require.ErrorIs(t, stopErr, errStorageDrainUnconfirmed)
	assert.ErrorContains(t, stopErr, string(stuckType))
	assert.ErrorContains(t, stopErr, "database close skipped")
}

// TestNodeStopClosesLiveUtxoSet requires shutdown to close the live UTxO set
// and log the close under its resource name.
func TestNodeStopClosesLiveUtxoSet(t *testing.T) {
	t.Parallel()

	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	logs := &shutdownLogBuffer{}
	n := &Node{utxoSet: set}
	n.config = NewConfig(WithShutdownTimeout(5 * time.Second))
	n.config.logger = slog.New(slog.NewTextHandler(logs, nil))

	require.NoError(t, n.Stop())
	assert.Nil(t, n.utxoSet)
	assert.Contains(t, logs.String(), "durable store closed")
	assert.Contains(t, logs.String(), `resource="live UTxO set"`)
}

// TestNodeStopWaitsForLiveUtxoSetCloseAfterDeadline pins that the live UTxO
// set close is not abandoned at the shutdown deadline. The checkpoint writer
// the close joins before closing the set is held past the deadline.
func TestNodeStopWaitsForLiveUtxoSetCloseAfterDeadline(t *testing.T) {
	t.Parallel()

	// Fake time: on a starved runner the real deadline can pass before the
	// close starts, and shutdown then skips the close this test waits for.
	synctest.Test(t, func(t *testing.T) {
		set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
		require.NoError(t, err)
		logs := &shutdownLogBuffer{}
		n := &Node{utxoSet: set, durableCloseProgress: 20 * time.Millisecond}
		n.config = NewConfig(WithShutdownTimeout(50 * time.Millisecond))
		n.config.logger = slog.New(slog.NewTextHandler(logs, nil))

		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseWriter := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseWriter()
		var writerDone atomic.Bool
		n.utxoCkptWG.Go(func() {
			<-release
			writerDone.Store(true)
		})

		done := make(chan error, 1)
		go func() { done <- n.Stop() }()

		select {
		case stopErr := <-done:
			t.Fatalf("Node.Stop abandoned the live UTxO set close at the deadline: %v", stopErr)
		case <-time.After(300 * time.Millisecond):
		}
		require.False(t, writerDone.Load())

		releaseWriter()
		stopErr := testutil.RequireReceive(t, done, 5*time.Second,
			"Node.Stop did not return after the live UTxO set close finished")
		require.NoError(t, stopErr)
		require.True(t, writerDone.Load())
		assert.Nil(t, n.utxoSet)
		out := logs.String()
		assert.Contains(t, out, "durable store close still in progress")
		assert.Contains(t, out, "live UTxO set close finished after the shutdown deadline")
	})
}

// TestNodeStopClosesDatabaseToCompletion requires shutdown to close the
// database, which owns the ImmutableDB chunk store, under the durable-close
// policy rather than a deadline-bounded close that can leave a close queued
// behind a promotion batch.
func TestNodeStopClosesDatabaseToCompletion(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
		Immutable: database.ImmutableConfig{
			Enabled: true, ChunkSlots: 4320, CanContainEBB: true,
		},
	})
	require.NoError(t, err)
	logs := &shutdownLogBuffer{}
	n := &Node{db: db}
	n.config = NewConfig(WithShutdownTimeout(5 * time.Second))
	n.config.logger = slog.New(slog.NewTextHandler(logs, nil))

	require.NoError(t, n.Stop())
	out := logs.String()
	assert.Contains(t, out, "durable store closed")
	assert.Contains(t, out, "resource=database")
}

// A promotion step still resolving its ceiling at the shutdown deadline reads
// the blob store when it returns, so shutdown must leave storage open rather
// than close it underneath that read.
func TestNodeStopKeepsStorageOpenWhilePromotionLookupRuns(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var enteredOnce sync.Once
	promoter := blockpromote.New(blockpromote.Config{
		DB:        db,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		Frequency: time.Hour,
		Ceiling: func(context.Context) (uint64, bool, error) {
			enteredOnce.Do(func() { close(entered) })
			<-release
			return 0, false, nil
		},
	})
	require.NoError(t, promoter.Start(context.Background()))
	testutil.RequireReceive(
		t, entered, time.Second, "promotion ceiling lookup did not start",
	)

	n := &Node{
		config:        NewConfig(WithShutdownTimeout(100 * time.Millisecond)),
		db:            db,
		blockPromoter: promoter,
	}
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	err = n.Stop()
	require.ErrorIs(t, err, errStorageDrainUnconfirmed)
	_, readErr := db.GetTip(nil)
	require.NoError(t, readErr, "storage must remain open while the lookup runs")
}

type shutdownLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *shutdownLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *shutdownLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestNodeStopWaitsForDurableStorageCloseAfterDeadline pins that a storage
// provider's close is never abandoned at the shutdown deadline: Node.Stop
// waits for it, warns about the overrun, and does not report the deadline as
// a shutdown error.
func TestNodeStopWaitsForDurableStorageCloseAfterDeadline(t *testing.T) {
	t.Parallel()

	// Fake time: on a starved runner the real deadline can pass before the
	// close starts, and shutdown then skips the close this test waits for.
	synctest.Test(t, func(t *testing.T) {
		host := plugin.NewHost()
		closeStarted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseClose := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseClose()
		var closeFinished atomic.Bool
		require.NoError(t, plugin.Register(
			host,
			plugin.Descriptor{
				Capability:   plugin.CapabilityStorageBlob,
				Name:         "slow-test-store",
				DurableClose: true,
			},
			func() struct{} { return struct{}{} },
			func(context.Context, struct{}, struct{}) (string, plugin.Instance, error) {
				return "store", plugin.Lifecycle{
					StopFunc: func(context.Context) error {
						close(closeStarted)
						<-release
						closeFinished.Store(true)
						return nil
					},
				}, nil
			},
		))
		_, err := plugin.Resolve[string](
			context.Background(), host, plugin.CapabilityStorageBlob,
			"slow-test-store", nil, struct{}{},
		)
		require.NoError(t, err)

		logs := &shutdownLogBuffer{}
		n := &Node{pluginHost: host}
		n.config = NewConfig(WithShutdownTimeout(50 * time.Millisecond))
		n.config.logger = slog.New(slog.NewTextHandler(logs, nil))

		done := make(chan error, 1)
		go func() { done <- n.Stop() }()
		testutil.RequireReceive(t, closeStarted, 5*time.Second, "storage close never started")

		// Wait past the shutdown deadline, then check Stop is still waiting.
		select {
		case stopErr := <-done:
			t.Fatalf("Node.Stop abandoned the storage close at the deadline: %v", stopErr)
		case <-time.After(300 * time.Millisecond):
		}
		require.False(t, closeFinished.Load())

		releaseClose()
		stopErr := testutil.RequireReceive(t, done, 5*time.Second, "Node.Stop did not return after the storage close finished")
		require.NoError(t, stopErr)
		require.True(t, closeFinished.Load())
		require.Contains(t, logs.String(), "level=WARN")
		require.Contains(t, logs.String(), "storage close finished after the shutdown deadline")
	})
}

// TestNodeStopWarnsOnDeadlineOverrunWhenStorageCloseFails pins that the
// overrun warning does not depend on the close succeeding.
func TestNodeStopWarnsOnDeadlineOverrunWhenStorageCloseFails(t *testing.T) {
	t.Parallel()

	// Fake time: on a starved runner the real deadline can pass before the
	// close starts, and shutdown then skips the close this test waits for.
	synctest.Test(t, func(t *testing.T) {
		host := plugin.NewHost()
		closeStarted := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		releaseClose := func() { releaseOnce.Do(func() { close(release) }) }
		defer releaseClose()
		errClose := errors.New("close failed")
		require.NoError(t, plugin.Register(
			host,
			plugin.Descriptor{
				Capability:   plugin.CapabilityStorageBlob,
				Name:         "failing-test-store",
				DurableClose: true,
			},
			func() struct{} { return struct{}{} },
			func(context.Context, struct{}, struct{}) (string, plugin.Instance, error) {
				return "store", plugin.Lifecycle{
					StopFunc: func(context.Context) error {
						close(closeStarted)
						<-release
						return errClose
					},
				}, nil
			},
		))
		_, err := plugin.Resolve[string](
			context.Background(), host, plugin.CapabilityStorageBlob,
			"failing-test-store", nil, struct{}{},
		)
		require.NoError(t, err)

		logs := &shutdownLogBuffer{}
		n := &Node{pluginHost: host}
		n.config = NewConfig(WithShutdownTimeout(50 * time.Millisecond))
		n.config.logger = slog.New(slog.NewTextHandler(logs, nil))

		done := make(chan error, 1)
		go func() { done <- n.Stop() }()
		testutil.RequireReceive(t, closeStarted, 5*time.Second, "storage close never started")
		select {
		case stopErr := <-done:
			t.Fatalf("Node.Stop abandoned the storage close at the deadline: %v", stopErr)
		case <-time.After(300 * time.Millisecond):
		}
		releaseClose()
		stopErr := testutil.RequireReceive(t, done, 5*time.Second, "Node.Stop did not return")
		require.ErrorIs(t, stopErr, errClose)
		require.NotErrorIs(t, stopErr, context.DeadlineExceeded)
		require.Contains(t, logs.String(), "storage close finished after the shutdown deadline")
	})
}

// The peer governor's drain may use only part of the remaining shutdown
// deadline, so a worker that never drains cannot leave the stops after it,
// the IndexerDB writer among them, with no time.
func TestPeerGovernorStopContextLeavesPartOfTheDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		parent, cancelParent := context.WithTimeout(
			context.Background(), 30*time.Second,
		)
		defer cancelParent()
		time.Sleep(10 * time.Second) // 20s of the deadline remain

		stopCtx, cancel := peerGovernorStopContext(parent)
		defer cancel()
		deadline, ok := stopCtx.Deadline()
		require.True(t, ok)
		assert.Equal(t, 10*time.Second, time.Until(deadline),
			"the governor gets half of what remains")

		cancelParent()
		assert.ErrorIs(t, stopCtx.Err(), context.Canceled,
			"the parent's cancellation still reaches the governor's stop")

		_, ok = func() (context.Context, bool) {
			c, cancel := peerGovernorStopContext(context.Background())
			defer cancel()
			_, ok := c.Deadline()
			return c, ok
		}()
		assert.False(t, ok, "with no deadline there is nothing to apportion")

		expired, cancelExpired := context.WithTimeout(
			context.Background(), time.Second,
		)
		defer cancelExpired()
		time.Sleep(2 * time.Second)
		late, cancelLate := peerGovernorStopContext(expired)
		defer cancelLate()
		assert.Error(t, late.Err(), "no time left leaves the governor none")
	})
}

func TestStopPeerGovernorMarksAnUnfinishedWaitUnconfirmed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		parent, cancel := context.WithTimeout(
			context.Background(), 20*time.Second,
		)
		defer cancel()

		err := stopPeerGovernorWith(parent, func(ctx context.Context) error {
			<-ctx.Done()
			return fmt.Errorf("waiting for background workers: %w", ctx.Err())
		})
		require.ErrorIs(t, err, errStorageDrainUnconfirmed,
			"a worker still running may be reading the database")
		require.ErrorIs(t, err, context.DeadlineExceeded)

		other := errors.New("unsubscribe failed")
		err = stopPeerGovernorWith(parent, func(context.Context) error {
			return other
		})
		require.ErrorIs(t, err, other)
		require.NotErrorIs(t, err, errStorageDrainUnconfirmed,
			"a stop that finished in time is not an unconfirmed drain")

		require.NoError(t, stopPeerGovernorWith(
			parent, func(context.Context) error { return nil },
		))
	})
}
