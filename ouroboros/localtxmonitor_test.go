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
	"testing"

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
	require.Equal(t, uint64(77), slot)
	require.Len(t, txs, len(fixtures))
	for i, fixture := range fixtures {
		assert.Equal(t, uint(txsubmissionRelayTestEraId), txs[i].EraId)
		assert.Equal(t, fixture.body, txs[i].Tx)
	}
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
	require.Equal(t, uint32(len(fixtures[0].body)), size)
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
