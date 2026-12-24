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

package ouroboros

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"log/slog"
	"math"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocaltxmonitor "github.com/blinklabs-io/gouroboros/protocol/localtxmonitor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLocaltxmonitorServerGetMempoolReportsConfiguredCapacity(t *testing.T) {
	t.Parallel()

	const capacity = 7 * 1024 * 1024
	o, _ := newTxSubmissionTestOuroboros(
		t,
		func(cfg *mempool.MempoolConfig) {
			cfg.MempoolCapacity = capacity
		},
	)
	installTestLedger(o, newTestLedgerState(t))

	_, got, _, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)

	require.NoError(t, err)
	assert.Equal(t, uint32(capacity), got)
}

func TestLocaltxmonitorServerGetMempoolRejectsUnrepresentableCapacity(
	t *testing.T,
) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t, func(cfg *mempool.MempoolConfig) {
		cfg.MempoolCapacity = int64(math.MaxUint32) + 1
	})
	installTestLedger(o, newTestLedgerState(t))

	_, _, _, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot be represented")
}

func addLocaltxmonitorTestTxs(
	t *testing.T,
	o *Ouroboros,
	count int,
) []txsubmissionTestFixture {
	t.Helper()
	fixtures := txsubmissionTestFixtures(t)[:count]
	addTxSubmissionTestFixtures(t, o.mempool, fixtures...)
	return fixtures
}

// TestLocaltxmonitorServerGetMempoolListsTransactions proves the snapshot
// carries each mempool transaction's era and raw bytes, in mempool order, and
// is empty when the mempool is.
func TestLocaltxmonitorServerGetMempoolListsTransactions(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t)
	installTestLedger(o, newTestLedgerState(t))
	publishTestAppliedTip(t, testLedgerState(t, o), ochainsync.Tip{
		Point: ocommon.NewPoint(77, bytes.Repeat([]byte{7}, 32)),
	})

	_, _, txs, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Empty(t, txs)

	fixtures := addLocaltxmonitorTestTxs(t, o, 2)
	slot, _, txs, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(78), slot)
	require.Len(t, txs, len(fixtures))
	for i, fixture := range fixtures {
		assert.Equal(t, uint(txsubmissionRelayTestEraId), txs[i].EraId)
		assert.Equal(t, fixture.body, txs[i].Tx)
	}
}

// TestLocaltxmonitorServerGetMempoolReportsSlotAfterTip proves the snapshot
// slot is the one the reference mempool is ticked to: the slot after the
// ledger tip, or 0 while the ledger is at origin.
func TestLocaltxmonitorServerGetMempoolReportsSlotAfterTip(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t)
	installTestLedger(o, newTestLedgerState(t))
	require.Empty(t, o.ledgerTip().Point.Hash, "the ledger must start at origin")
	slot, _, _, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(0), slot, "snapshot slot at origin")

	publishTestAppliedTip(t, testLedgerState(t, o), ochainsync.Tip{
		Point: ocommon.NewPoint(130116088, bytes.Repeat([]byte{8}, 32)),
	})
	slot, _, _, err = o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(130116089), slot, "snapshot slot after the tip")
}

// TestLocaltxmonitorServerGetMempoolRequiresDependencies covers the
// unavailable-dependency case: a missing ledger state or mempool is an error,
// not a panic.
func TestLocaltxmonitorServerGetMempoolRequiresDependencies(t *testing.T) {
	t.Parallel()

	withMempool, _ := newTxSubmissionTestOuroboros(t)
	withLedger := newOuroboros(OuroborosConfig{})
	installTestLedger(withLedger, newTestLedgerState(t))

	for name, o := range map[string]*Ouroboros{
		"no ledger state": withMempool,
		"no mempool":      withLedger,
		"neither":         newOuroboros(OuroborosConfig{}),
	} {
		t.Run(name, func(t *testing.T) {
			require.NotPanics(t, func() {
				_, _, _, err := o.localtxmonitorServerGetMempool(
					olocaltxmonitor.CallbackContext{},
				)
				require.ErrorIs(t, err, errLocalTxMonitorUnavailable)
			})
		})
	}
}

// TestLocaltxmonitorProtocol_SnapshotHasTxNextTx drives the monitor over a
// real connection: an acquired snapshot answers HasTx, NextTx and GetSizes
// from the mempool as it was at Acquire, and a later Acquire sees additions.
func TestLocaltxmonitorProtocol_SnapshotHasTxNextTx(t *testing.T) {
	t.Parallel()

	o, _ := newTxSubmissionTestOuroboros(t)
	installTestLedger(o, newTestLedgerState(t))
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	conn := newNtCTestClientConn(
		t,
		ouroboros.WithLocalTxMonitorConfig(
			olocaltxmonitor.NewConfig(o.localtxmonitorServerConnOpts()...),
		),
	)
	client := conn.LocalTxMonitor().Client
	require.NotNil(t, client)
	hashOf := func(f txsubmissionTestFixture) []byte {
		id, err := hex.DecodeString(f.hash)
		require.NoError(t, err)
		return id
	}

	require.NoError(t, client.Acquire())
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[1])

	has, err := client.HasTxForEra(
		txsubmissionRelayTestEraId, hashOf(fixtures[0]),
	)
	require.NoError(t, err)
	require.True(t, has, "the snapshot holds the transaction pooled at Acquire")
	has, err = client.HasTxForEra(
		txsubmissionRelayTestEraId, hashOf(fixtures[1]),
	)
	require.NoError(t, err)
	require.False(t, has, "the snapshot must not see a later addition")

	capacity, size, count, err := client.GetSizes()
	require.NoError(t, err)
	require.Equal(t, uint32(1024*1024), capacity)
	require.Equal(t, uint32(mempoolTestTxSize(fixtures[0].body)), size)
	require.Equal(t, uint32(1), count)

	next, err := client.NextTx()
	require.NoError(t, err)
	require.Equal(t, fixtures[0].body, next)
	next, err = client.NextTx()
	require.NoError(t, err)
	require.Empty(t, next, "NextTx past the end of the snapshot is empty")
	require.NoError(t, client.Release())

	require.NoError(t, client.Acquire())
	has, err = client.HasTxForEra(
		txsubmissionRelayTestEraId, hashOf(fixtures[1]),
	)
	require.NoError(t, err)
	require.True(t, has, "a fresh Acquire must see the added transaction")
	require.NoError(t, client.Release())
}

// newLocaltxmonitorAwaitTestOuroboros returns an Ouroboros whose mempool
// publishes its change events on the same bus the monitor waits on, as in
// production.
func newLocaltxmonitorAwaitTestOuroboros(
	t *testing.T,
) (*Ouroboros, *event.EventBus) {
	t.Helper()
	bus := event.NewEventBus(nil, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	t.Cleanup(bus.Close)
	o, _ := newTxSubmissionTestOuroboros(t, func(cfg *mempool.MempoolConfig) {
		cfg.EventBus = bus
	})
	o.eventBus = bus
	installTestLedger(o, newTestLedgerState(t))
	return o, bus
}

// localtxmonitorAwaiting reports whether an AwaitAcquire is parked on bus.
// Nothing else in these tests subscribes to mempool removals.
func localtxmonitorAwaiting(bus *event.EventBus) bool {
	return bus.HasSubscribers(mempool.RemoveTransactionEventType)
}

// TestLocaltxmonitorProtocol_AwaitAcquireWaitsForMempoolChange drives an
// Acquire sent while a snapshot is held (AwaitAcquire): it must not be
// answered while the mempool is unchanged, and must be answered with a fresh
// snapshot once a transaction arrives.
func TestLocaltxmonitorProtocol_AwaitAcquireWaitsForMempoolChange(
	t *testing.T,
) {
	t.Parallel()

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	conn := newNtCTestClientConn(
		t,
		ouroboros.WithLocalTxMonitorConfig(
			olocaltxmonitor.NewConfig(o.localtxmonitorServerConnOpts()...),
		),
	)
	client := conn.LocalTxMonitor().Client
	require.NotNil(t, client)
	require.NoError(t, client.Acquire())

	done := make(chan error, 1)
	go func() { done <- client.Acquire() }()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"AwaitAcquire neither returned nor started waiting",
	)
	require.Empty(
		t,
		done,
		"AwaitAcquire must not return while the mempool is unchanged",
	)

	addTxSubmissionTestFixtures(t, o.mempool, fixtures[1])
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "AwaitAcquire after a mempool change",
	))
	id, err := hex.DecodeString(fixtures[1].hash)
	require.NoError(t, err)
	has, err := client.HasTxForEra(txsubmissionRelayTestEraId, id)
	require.NoError(t, err)
	require.True(t, has, "the new snapshot must hold the added transaction")
	require.NoError(t, client.Release())
}

// TestLocaltxmonitorServerAwaitMempool covers the wait itself: a held
// snapshot that is already stale returns at once, a tip move ends the wait,
// and cancelling the context (the connection closing) ends it with the
// context's error.
func TestLocaltxmonitorServerAwaitMempool(t *testing.T) {
	t.Parallel()

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	slot, _, held, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)

	t.Run("stale snapshot", func(t *testing.T) {
		require.NoError(t, o.localtxmonitorServerAwaitMempool(
			t.Context(), olocaltxmonitor.CallbackContext{}, slot, nil,
		))
		require.NoError(t, o.localtxmonitorServerAwaitMempool(
			t.Context(), olocaltxmonitor.CallbackContext{}, slot+1, held,
		))
	})

	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			done <- o.localtxmonitorServerAwaitMempool(
				ctx, olocaltxmonitor.CallbackContext{}, slot, held,
			)
		}()
		testutil.WaitForCondition(
			t,
			func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
			testutil.AsyncWait,
			"the wait neither returned nor started",
		)
		require.Empty(t, done, "an unchanged mempool must keep waiting")
		cancel()
		err := testutil.RequireReceive(
			t, done, testutil.AsyncWait, "the wait after cancellation",
		)
		require.ErrorIs(t, err, context.Canceled)
		testutil.WaitForCondition(
			t,
			func() bool { return !localtxmonitorAwaiting(bus) },
			testutil.AsyncWait,
			"the wait must unsubscribe when it ends",
		)
	})

	t.Run("tip move", func(t *testing.T) {
		done := make(chan error, 1)
		go func() {
			done <- o.localtxmonitorServerAwaitMempool(
				t.Context(), olocaltxmonitor.CallbackContext{}, slot, held,
			)
		}()
		testutil.WaitForCondition(
			t,
			func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
			testutil.AsyncWait,
			"the wait neither returned nor started",
		)
		tip := o.ledgerTip()
		moved := ochainsync.Tip{
			Point:       ocommon.NewPoint(slot+5, bytes.Repeat([]byte{0x05}, 32)),
			BlockNumber: tip.BlockNumber + 1,
		}
		setTestLedgerTip(t, o, moved)
		bus.Publish(ledger.TipEventType, event.NewEvent(
			ledger.TipEventType,
			ledger.TipEvent{Tip: moved},
		))
		require.NoError(t, testutil.RequireReceive(
			t, done, testutil.AsyncWait, "the wait after a tip move",
		))
	})
}

// TestLocaltxmonitorProtocol_AwaitAcquireEndsWhenConnectionCloses closes the
// client connection while an AwaitAcquire is parked: the wait must end and
// drop its event subscriptions, and the client's request must return.
func TestLocaltxmonitorProtocol_AwaitAcquireEndsWhenConnectionCloses(
	t *testing.T,
) {
	t.Parallel()

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	conn := newNtCTestClientConn(
		t,
		ouroboros.WithLocalTxMonitorConfig(
			olocaltxmonitor.NewConfig(o.localtxmonitorServerConnOpts()...),
		),
	)
	client := conn.LocalTxMonitor().Client
	require.NotNil(t, client)
	require.NoError(t, client.Acquire())

	done := make(chan error, 1)
	go func() { done <- client.Acquire() }()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"AwaitAcquire neither returned nor started waiting",
	)
	require.Empty(t, done, "an unchanged mempool must keep the request waiting")

	require.NoError(t, conn.Close(context.Background()))
	testutil.RequireReceive(
		t, done, testutil.AsyncWait, "AwaitAcquire after the connection closed",
	)
	testutil.WaitForCondition(
		t,
		func() bool { return !localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"the wait must end and unsubscribe when the connection closes",
	)
}

// TestLocaltxmonitorServerAwaitMempoolPastOrigin proves a snapshot taken
// past origin, whose slot is the one after the tip, is not judged stale while
// the tip and mempool stay as they were, and that a mempool change still ends
// the wait.
func TestLocaltxmonitorServerAwaitMempoolPastOrigin(t *testing.T) {
	t.Parallel()

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(130116137, bytes.Repeat([]byte{9}, 32)),
		BlockNumber: 1,
	}
	setTestLedgerTip(t, o, tip)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	slot, _, held, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- o.localtxmonitorServerAwaitMempool(
			t.Context(), olocaltxmonitor.CallbackContext{}, slot, held,
		)
	}()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"the wait neither returned nor started",
	)
	bus.Publish(ledger.TipEventType, event.NewEvent(
		ledger.TipEventType,
		ledger.TipEvent{Tip: tip},
	))
	require.Never(
		t,
		func() bool { return len(done) > 0 },
		100*time.Millisecond,
		10*time.Millisecond,
		"an unchanged snapshot past origin must keep waiting",
	)

	addTxSubmissionTestFixtures(t, o.mempool, fixtures[1])
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after a mempool change",
	))
}

// TestLocaltxmonitorServerAwaitMempoolKeepsPublishersMoving holds the mempool
// lock so a waiting AwaitAcquire cannot compare snapshots, then publishes a
// burst of events that leave the snapshot unchanged. Every publish must
// complete without the bus detaching the waiter, and the waiter must still
// answer the next real change.
func TestLocaltxmonitorServerAwaitMempoolKeepsPublishersMoving(t *testing.T) {
	t.Parallel()

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	slot, _, held, err := o.localtxmonitorServerGetMempool(
		olocaltxmonitor.CallbackContext{},
	)
	require.NoError(t, err)
	require.False(t, bus.HasSubscribers(ledger.TipEventType))

	done := make(chan error, 1)
	go func() {
		done <- o.localtxmonitorServerAwaitMempool(
			t.Context(), olocaltxmonitor.CallbackContext{}, slot, held,
		)
	}()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"the wait neither returned nor started",
	)

	pool, ok := o.mempool.(*mempool.FIFO)
	require.True(t, ok)
	tip := o.ledgerTip()
	published := make(chan struct{})
	pool.Lock()
	go func() {
		defer close(published)
		for range 2 * event.DefaultSubscriberBuffer {
			bus.Publish(ledger.TipEventType, event.NewEvent(
				ledger.TipEventType,
				ledger.TipEvent{Tip: tip},
			))
		}
	}()
	select {
	case <-published:
	case <-time.After(testutil.AsyncWait):
	}
	attached := bus.HasSubscribers(ledger.TipEventType)
	pool.Unlock()
	testutil.RequireReceive(t, published, testutil.AsyncWait, "event burst")
	require.True(t, attached, "the bus detached the waiter under backpressure")
	require.Empty(t, done, "events that leave the snapshot unchanged must not end the wait")

	addTxSubmissionTestFixtures(t, o.mempool, fixtures[1])
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after a mempool change",
	))
}

// TestTrustedNtCLocalTxMonitorAwaitKeepsIdleDeadlineSuspended parks an
// AwaitAcquire on a trusted local connection: the idle deadline must stay
// suspended for the whole wait, since the client has no agency to send
// anything, and be re-armed once the request is answered.
func TestTrustedNtCLocalTxMonitorAwaitKeepsIdleDeadlineSuspended(t *testing.T) {
	t.Parallel()

	baseListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	listener := &deadlineRecordingListener{
		Listener: baseListener,
		accepted: make(chan *deadlineRecordingConn, 1),
	}
	t.Cleanup(func() { _ = listener.Close() })

	o, bus := newLocaltxmonitorAwaitTestOuroboros(t)
	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, o.mempool, fixtures[0])
	o.config.NetworkMagic = 1
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	listeners := o.ConfigureListeners(t.Context(), []connmanager.ListenerConfig{{
		Listener: listener,
		UseNtC:   true,
	}})
	manager := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		EventBus:              bus,
		Listeners:             listeners,
		Logger:                logger,
		TrustedNtCIdleTimeout: 2 * time.Minute,
	})
	o.connManager = manager
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, manager.Stop(ctx))
	})
	require.NoError(t, manager.Start(t.Context()))

	clientConn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	conn, err := ouroboros.NewConnection(
		ouroboros.WithConnection(clientConn),
		ouroboros.WithNetworkMagic(o.config.NetworkMagic),
		ouroboros.WithNodeToNode(false),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	serverConn := testutil.RequireReceive(
		t,
		listener.accepted,
		testutil.AsyncWait,
		"server did not accept the NtC connection",
	)
	client := conn.LocalTxMonitor().Client
	require.NotNil(t, client)
	require.NoError(t, client.Acquire())

	done := make(chan error, 1)
	go func() { done <- client.Acquire() }()
	testutil.WaitForCondition(
		t,
		func() bool { return len(done) > 0 || localtxmonitorAwaiting(bus) },
		testutil.AsyncWait,
		"AwaitAcquire neither returned nor started waiting",
	)
	require.Empty(t, done, "an unchanged mempool must keep the request waiting")
	require.True(
		t,
		serverConn.currentReadDeadline().IsZero(),
		"idle deadline remained armed while AwaitAcquire waited",
	)

	addTxSubmissionTestFixtures(t, o.mempool, fixtures[1])
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "AwaitAcquire after a mempool change",
	))
	testutil.WaitForCondition(
		t,
		func() bool { return !serverConn.currentReadDeadline().IsZero() },
		testutil.AsyncWait,
		"idle deadline was not re-armed",
	)
}
