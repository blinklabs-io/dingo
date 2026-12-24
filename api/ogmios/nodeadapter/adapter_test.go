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

package nodeadapter

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// ogmiosTestMempool holds a mempool's contents and the ledger tip. onRead
// runs inside each read of the contents.
type ogmiosTestMempool struct {
	mu     sync.Mutex
	txs    []mempool.MempoolTransaction
	tip    ochainsync.Tip
	onRead func(*ogmiosTestMempool)
}

func (m *ogmiosTestMempool) Transactions() []mempool.MempoolTransaction {
	m.mu.Lock()
	txs, onRead := m.txs, m.onRead
	m.onRead = nil
	m.mu.Unlock()
	if onRead != nil {
		onRead(m)
	}
	return txs
}

func (m *ogmiosTestMempool) CapacityBytes() int64 { return 8192 }

func (m *ogmiosTestMempool) currentTip() ochainsync.Tip {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tip
}

func (m *ogmiosTestMempool) setTip(slot uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tip = ochainsync.Tip{
		Point: ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32)),
	}
}

func (m *ogmiosTestMempool) add(hash string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.txs = append(m.txs, mempool.MempoolTransaction{
		Hash: hash,
		Type: 6,
		Cbor: []byte(hash),
	})
}

func newOgmiosTestMempool(t *testing.T) (*ogmiosTestMempool, ogmiosMempool, *event.EventBus) {
	t.Helper()
	bus := event.NewEventBus(nil, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	t.Cleanup(bus.Close)
	contents := &ogmiosTestMempool{}
	return contents, ogmiosMempool{
		mempool: contents,
		tip:     contents.currentTip,
		events:  bus,
	}, bus
}

func TestOgmiosMempoolSnapshotIsForTheSlotAfterTheTip(t *testing.T) {
	t.Parallel()
	contents, adapter, _ := newOgmiosTestMempool(t)
	contents.add("aa")

	snapshot, err := adapter.MempoolSnapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, ogmios.MempoolSnapshot{
		Slot:          0,
		CapacityBytes: 8192,
		Transactions: []ogmios.MempoolTransaction{
			{ID: "aa", Type: 6, CBOR: []byte("aa")},
		},
	}, snapshot, "the origin has no slot to follow")

	contents.setTip(0)
	snapshot, err = adapter.MempoolSnapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(1), snapshot.Slot, "a block at slot 0 is a tip")

	// A tip that moves while the contents are read is read again, so the
	// slot matches the contents it is reported with.
	contents.setTip(99)
	contents.onRead = func(m *ogmiosTestMempool) {
		m.setTip(120)
		m.add("bb")
	}
	snapshot, err = adapter.MempoolSnapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, uint64(121), snapshot.Slot)
	require.Len(t, snapshot.Transactions, 2)
}

func TestOgmiosMempoolAwaitsAChange(t *testing.T) {
	t.Parallel()
	contents, adapter, bus := newOgmiosTestMempool(t)
	contents.setTip(10)
	contents.add("aa")
	held, err := adapter.MempoolSnapshot(t.Context())
	require.NoError(t, err)
	awaiting := func() bool {
		return bus.HasSubscribers(mempool.AddTransactionEventType) &&
			bus.HasSubscribers(mempool.RemoveTransactionEventType) &&
			bus.HasSubscribers(ledger.TipEventType)
	}
	await := func(ctx context.Context) chan error {
		done := make(chan error, 1)
		go func() {
			next, err := adapter.AwaitMempoolChange(ctx, held)
			if err == nil {
				held = next
			}
			done <- err
		}()
		testutil.WaitForCondition(
			t,
			func() bool { return len(done) > 0 || awaiting() },
			testutil.AsyncWait,
			"the wait neither returned nor started",
		)
		return done
	}

	// An event that leaves the contents as they were keeps it waiting.
	ctx, cancel := context.WithCancel(t.Context())
	done := await(ctx)
	bus.Publish(mempool.RemoveTransactionEventType, event.NewEvent(
		mempool.RemoveTransactionEventType, mempool.RemoveTransactionEvent{},
	))
	testutil.RequireNoReceive(t, done, 100*time.Millisecond, "an unchanged mempool")
	cancel()
	require.ErrorIs(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after cancellation",
	), context.Canceled)
	testutil.WaitForCondition(
		t,
		func() bool { return !awaiting() },
		testutil.AsyncWait,
		"the wait must unsubscribe when it ends",
	)

	done = await(t.Context())
	contents.add("bb")
	bus.Publish(mempool.AddTransactionEventType, event.NewEvent(
		mempool.AddTransactionEventType, mempool.AddTransactionEvent{},
	))
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after an admission",
	))
	require.Len(t, held.Transactions, 2)

	done = await(t.Context())
	contents.setTip(11)
	bus.Publish(ledger.TipEventType, event.NewEvent(
		ledger.TipEventType, ledger.TipEvent{},
	))
	require.NoError(t, testutil.RequireReceive(
		t, done, testutil.AsyncWait, "the wait after a tip move",
	))
	require.Equal(t, uint64(12), held.Slot)
}
