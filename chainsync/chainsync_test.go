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

package chainsync_test

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type testBlockHeader struct {
	hash        lcommon.Blake2b256
	prevHash    lcommon.Blake2b256
	blockNumber uint64
	slot        uint64
}

func (h testBlockHeader) Hash() lcommon.Blake2b256 { return h.hash }

func (h testBlockHeader) PrevHash() lcommon.Blake2b256 { return h.prevHash }

func (h testBlockHeader) BlockNumber() uint64 { return h.blockNumber }
func (h testBlockHeader) SlotNumber() uint64  { return h.slot }

func (h testBlockHeader) IssuerVkey() lcommon.IssuerVkey { return lcommon.IssuerVkey{} }
func (h testBlockHeader) BlockBodySize() uint64          { return 0 }

func (h testBlockHeader) Era() lcommon.Era { return babbage.EraBabbage }
func (h testBlockHeader) Cbor() []byte     { return nil }

func (h testBlockHeader) BlockBodyHash() lcommon.Blake2b256 { return lcommon.Blake2b256{} }

// newTestConnId creates a unique ConnectionId for testing by
// using the id as the remote port number.
func newTestConnId(id uint) ouroboros.ConnectionId {
	return ouroboros.ConnectionId{
		LocalAddr: &net.TCPAddr{
			IP:   net.IPv4(127, 0, 0, 1),
			Port: 3001,
		},
		RemoteAddr: &net.TCPAddr{
			IP:   net.IPv4(127, 0, 0, 1),
			Port: int(id),
		},
	}
}

func newTestEventBus(t *testing.T) *event.EventBus {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(func() { bus.Stop() })
	return bus
}

func newTestState(
	t *testing.T,
	bus *event.EventBus,
	cfg chainsync.Config,
) *chainsync.State {
	t.Helper()
	return chainsync.NewStateWithConfig(bus, nil, cfg)
}

type blockingEventSubscriber struct {
	entered chan struct{}
	release chan struct{}
	enter   sync.Once
	close   sync.Once
}

func (s *blockingEventSubscriber) Deliver(event.Event) error {
	s.enter.Do(func() { close(s.entered) })
	<-s.release
	return nil
}

func (s *blockingEventSubscriber) Close() {
	s.close.Do(func() { close(s.release) })
}

// --- Client registry tests ---

func TestAddAndRemoveClientConnId(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)

	s.AddClientConnId(connA)
	require.True(t, s.HasClientConnId(connA))
	require.Equal(t, 1, s.ClientConnCount())

	s.AddClientConnId(connB)
	require.True(t, s.HasClientConnId(connB))
	require.Equal(t, 2, s.ClientConnCount())

	// Registration alone cannot make a zero-tip client active.
	active := s.GetClientConnId()
	require.Nil(t, active)

	// Chain selection chooses the active client after observing its tip.
	tip := ocommon.NewPoint(1, []byte("tip"))
	s.UpdateClientTip(connA, tip, ochainsync.Tip{Point: tip})
	require.True(t, s.TrySetClientConnId(connA))
	active = s.GetClientConnId()
	require.NotNil(t, active)
	require.Equal(t, connA, *active)

	// Removing the active client clears selection. The registry must not choose
	// a replacement without ChainSelector's tracked-tip and eligibility checks.
	s.RemoveClientConnId(connA)
	require.False(t, s.HasClientConnId(connA))
	require.Equal(t, 1, s.ClientConnCount())

	active = s.GetClientConnId()
	require.Nil(t, active)
}

func TestTryAddClientConnId_LimitEnforced(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   2,
		StallTimeout: 30 * time.Second,
	})

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	connC := newTestConnId(3)

	require.True(t, s.TryAddClientConnId(connA, 2))
	require.True(t, s.TryAddClientConnId(connB, 2))
	// Third should be rejected
	require.False(t, s.TryAddClientConnId(connC, 2))
	require.Equal(t, 2, s.ClientConnCount())
}

func TestTryAddClientConnId_DuplicateRejected(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	require.True(t, s.TryAddClientConnId(conn, 10))
	require.False(t, s.TryAddClientConnId(conn, 10))
	require.Equal(t, 1, s.ClientConnCount())
}

func TestTryAddObservedClientConnId_DoesNotConsumeEligibleLimit(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   1,
		StallTimeout: 30 * time.Second,
	})

	connObserved := newTestConnId(1)
	connEligible := newTestConnId(2)

	require.True(t, s.TryAddObservedClientConnId(connObserved))
	require.True(t, s.TryAddClientConnId(connEligible, 1))
	require.True(t, s.HasClientConnId(connObserved))
	require.True(t, s.HasClientConnId(connEligible))
	require.Equal(t, 1, s.ClientConnCount())

	observabilityOnly, exists := s.ClientObservabilityOnly(connObserved)
	require.True(t, exists)
	require.True(t, observabilityOnly)

	active := s.GetClientConnId()
	require.Nil(t, active)
}

func TestSetClientObservabilityOnly_DemotesPrimary(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)
	s.SetClientConnId(connA)
	s.UpdateClientTip(connA,
		ocommon.NewPoint(500, []byte("ha")),
		ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("ha"))},
	)
	s.UpdateClientTip(connB,
		ocommon.NewPoint(400, []byte("hb")),
		ochainsync.Tip{Point: ocommon.NewPoint(400, []byte("hb"))},
	)

	require.True(t, s.SetClientObservabilityOnly(connA, true))
	require.Equal(t, 1, s.ClientConnCount())

	observabilityOnly, exists := s.ClientObservabilityOnly(connA)
	require.True(t, exists)
	require.True(t, observabilityOnly)

	active := s.GetClientConnId()
	require.Nil(t, active)
}

func TestSetClientObservabilityOnly_EligiblePromotionRespectsMaxClients(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   1,
		StallTimeout: 30 * time.Second,
	})

	connObserved := newTestConnId(1)
	connEligible := newTestConnId(2)
	require.True(t, s.TryAddObservedClientConnId(connObserved))
	require.True(t, s.TryAddClientConnId(connEligible, 1))

	require.False(t, s.SetClientObservabilityOnly(connObserved, false))

	observabilityOnly, exists := s.ClientObservabilityOnly(connObserved)
	require.True(t, exists)
	require.True(t, observabilityOnly)
	require.Equal(t, 1, s.ClientConnCount())
}

func TestSetClientObservabilityOnly_PreservesCurrentActiveClient(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	require.True(t, s.TryAddObservedClientConnId(connB))
	s.SetClientConnId(connA)
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("ha")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("ha"))},
	)
	s.UpdateClientTipWithoutDedup(connB,
		ocommon.NewPoint(500, []byte("hb")),
		ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("hb"))},
	)

	require.True(t, s.SetClientObservabilityOnly(connB, false))

	active := s.GetClientConnId()
	require.NotNil(t, active)
	require.Equal(t, connA, *active)
}

func TestAddClientConnId_DuplicatePreservesState(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)

	// Update tip so the client has meaningful state
	point := ocommon.NewPoint(500, []byte("block_hash"))
	tip := ochainsync.Tip{
		Point:       point,
		BlockNumber: 42,
	}
	s.UpdateClientTip(conn, point, tip)

	// Re-adding should be a no-op and preserve state
	s.AddClientConnId(conn)
	require.Equal(t, 1, s.ClientConnCount())

	tc := s.GetTrackedClient(conn)
	require.NotNil(t, tc)
	require.Equal(
		t, uint64(500), tc.Cursor.Slot,
		"cursor should be preserved",
	)
	require.Equal(
		t, uint64(1), tc.HeadersRecv,
		"headers counter should be preserved",
	)
}

func TestRecordClientDeliveryRefreshesOnlyOnForwardProgress(
	t *testing.T,
) {
	t.Parallel()

	now := time.Unix(1, 0)
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	})
	conn := newTestConnId(1)
	s.AddClientConnId(conn)
	replayed := ocommon.NewPoint(100, []byte("ha"))
	require.False(t, s.RecordClientDelivery(newTestConnId(99), replayed))

	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(conn, replayed))
	first := s.GetTrackedClient(conn)
	require.NotNil(t, first)

	now = now.Add(2 * time.Minute)
	require.True(t, s.RecordClientDelivery(conn, replayed))
	duplicate := s.GetTrackedClient(conn)
	require.NotNil(t, duplicate)
	require.Equal(t, first.LastActivity, duplicate.LastActivity,
		"replaying one suppressed header must not refresh activity")
	require.Equal(t, first.HeadersRecv+1, duplicate.HeadersRecv)
	require.Equal(t, []ouroboros.ConnectionId{conn}, s.CheckStalledClients())

	forward := ocommon.NewPoint(101, []byte("hb"))
	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(conn, forward))
	advanced := s.GetTrackedClient(conn)
	require.NotNil(t, advanced)
	require.Equal(t, now, advanced.LastActivity)
	require.Equal(t, chainsync.ClientStatusSyncing, advanced.Status)
	require.Equal(t, ocommon.Point{}, advanced.Cursor,
		"suppressed forward progress must not move the admitted cursor")
}

func TestAdmitDeferredClientTip(t *testing.T) {
	t.Parallel()

	now := time.Unix(1, 0)
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	})
	counted := newTestConnId(1)
	uncounted := newTestConnId(2)
	require.True(t, s.AddClientConnId(counted))
	require.True(t, s.AddClientConnId(uncounted))
	point := ocommon.NewPoint(100, []byte("ha"))
	tip := ochainsync.Tip{Point: ocommon.NewPoint(105, []byte("hb"))}
	require.False(t, s.AdmitDeferredClientTip(newTestConnId(99), point, tip, true))

	now = now.Add(time.Second)
	require.True(t, s.AdmitDeferredClientTip(uncounted, point, tip, true))
	admitted := s.GetTrackedClient(uncounted)
	require.NotNil(t, admitted)
	require.Equal(t, point, admitted.Cursor)
	require.Equal(t, tip, admitted.Tip)
	require.Equal(t, uint64(1), admitted.HeadersRecv)
	require.Equal(t, now, admitted.LastActivity)

	require.True(t, s.RecordClientDelivery(counted, point))
	require.True(t, s.AdmitDeferredClientTip(counted, point, tip, false))
	require.Equal(t, uint64(1), s.GetTrackedClient(counted).HeadersRecv,
		"a header already counted must not be counted again")

	older := ocommon.NewPoint(99, []byte("h0"))
	require.False(t, s.AdmitDeferredClientTip(uncounted, older, tip, true))
	require.False(t, s.AdmitDeferredClientTip(uncounted, point, tip, true))
	unchanged := s.GetTrackedClient(uncounted)
	require.NotNil(t, unchanged)
	require.Equal(t, point, unchanged.Cursor,
		"a deferred header must not move a cursor back")
	require.Equal(t, uint64(1), unchanged.HeadersRecv)
}

func TestDeliveryWatermarkRewindsAndResets(t *testing.T) {
	t.Parallel()

	now := time.Unix(1, 0)
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	})
	conn := newTestConnId(1)
	require.True(t, s.AddClientConnId(conn))
	point := ocommon.NewPoint(100, []byte("ha"))
	now = now.Add(time.Second)
	require.True(t, s.UpdateClientTipWithoutDedup(
		conn, point, ochainsync.Tip{Point: point},
	))

	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(
		conn, ocommon.NewPoint(110, []byte("ahead")),
	))
	now = now.Add(time.Second)
	rollback := ocommon.NewPoint(90, []byte("rollback"))
	require.True(t, s.UpdateClientRollback(
		conn, rollback, ochainsync.Tip{Point: point},
	))
	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(
		conn, ocommon.NewPoint(91, []byte("after-rollback")),
	))
	require.Equal(t, now, s.GetTrackedClient(conn).LastActivity,
		"delivery after peer rollback must advance the rewound watermark")

	now = now.Add(time.Second)
	behindRollback := ocommon.NewPoint(70, []byte("behind-local-rollback"))
	require.True(t, s.UpdateClientTipWithoutDedup(
		conn, behindRollback, ochainsync.Tip{Point: point},
	))
	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(
		conn, ocommon.NewPoint(110, []byte("ahead-of-local-rollback")),
	))
	now = now.Add(time.Second)
	localRollback := ocommon.NewPoint(80, []byte("local-rollback"))
	require.Empty(t, s.RewindTrackedClientsTo(localRollback),
		"a cursor behind the rollback must not be moved forward")
	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(
		conn, ocommon.NewPoint(81, []byte("after-local-rollback")),
	))
	require.Equal(t, now, s.GetTrackedClient(conn).LastActivity,
		"local rewind must lower a watermark ahead of the rollback")
	require.Equal(t, behindRollback, s.GetTrackedClient(conn).Cursor)

	s.RemoveClientConnId(conn)
	now = now.Add(time.Second)
	require.True(t, s.AddClientConnId(conn))
	now = now.Add(time.Second)
	require.True(t, s.RecordClientDelivery(
		conn, ocommon.NewPoint(1, []byte("after-reregister")),
	))
	require.Equal(t, now, s.GetTrackedClient(conn).LastActivity,
		"re-registration must start with an empty delivery watermark")
}

func TestRemoveActiveClientDoesNotPromoteStalledFallback(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Set A as primary
	s.SetClientConnId(connA)

	// Update tips so both have data
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("ha")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("ha")),
		})
	s.UpdateClientTip(connB,
		ocommon.NewPoint(200, []byte("hb")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(200, []byte("hb")),
		})

	now = now.Add(2 * time.Minute)
	require.ElementsMatch(
		t,
		[]ouroboros.ConnectionId{connA, connB},
		s.CheckStalledClients(),
		"both clients should become stalled",
	)

	// Removing the primary must not promote a stalled peer independently of
	// ChainSelector.
	s.RemoveClientConnId(connA)
	active := s.GetClientConnId()
	require.Nil(t, active)
}

func TestSetClientConnId(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Override active client
	tip := ocommon.NewPoint(1, []byte("tip"))
	s.UpdateClientTip(connB, tip, ochainsync.Tip{Point: tip})
	require.True(t, s.TrySetClientConnId(connB))
	active := s.GetClientConnId()
	require.NotNil(t, active)
	require.Equal(t, connB, *active)

	// A delayed switch cannot reactivate a connection that is no longer in the
	// eligible registry.
	s.RemoveClientConnId(connA)
	require.False(t, s.TrySetClientConnId(connA))
	require.Equal(t, connB, *s.GetClientConnId())
}

// --- Failover tests ---

func TestDisconnectDoesNotPromoteNonStalledClient(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	connC := newTestConnId(3)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)
	s.AddClientConnId(connC)

	// Give B a higher tip
	s.UpdateClientTip(connA, ocommon.NewPoint(100, []byte("aa")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("aa"))})
	s.UpdateClientTip(connB, ocommon.NewPoint(300, []byte("bb")),
		ochainsync.Tip{Point: ocommon.NewPoint(300, []byte("bb"))})
	s.UpdateClientTip(connC, ocommon.NewPoint(200, []byte("cc")),
		ochainsync.Tip{Point: ocommon.NewPoint(200, []byte("cc"))})

	// Set A as primary
	s.SetClientConnId(connA)

	// Refresh A and C part-way through the timeout, so only B is stale.
	now = now.Add(40 * time.Second)
	s.UpdateClientTip(connA,
		ocommon.NewPoint(101, []byte("a2")),
		ochainsync.Tip{Point: ocommon.NewPoint(101, []byte("a2"))})
	s.UpdateClientTip(connC,
		ocommon.NewPoint(201, []byte("c2")),
		ochainsync.Tip{Point: ocommon.NewPoint(201, []byte("c2"))})
	now = now.Add(40 * time.Second)
	require.Equal(
		t,
		[]ouroboros.ConnectionId{connB},
		s.CheckStalledClients(),
		"B should become stalled",
	)

	// Remove A (primary)
	s.RemoveClientConnId(connA)

	// The local registry must not choose C independently of ChainSelector.
	active := s.GetClientConnId()
	require.Nil(t, active)
}

// --- Header deduplication tests ---

func TestHeaderDeduplication_DuplicateHeader(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	point := ocommon.NewPoint(100, []byte("same_hash"))
	tip := ochainsync.Tip{Point: point}

	// First report is new
	isNew := s.UpdateClientTip(connA, point, tip)
	require.True(t, isNew)

	// Second report of same hash is duplicate
	isNew = s.UpdateClientTip(connB, point, tip)
	require.False(t, isNew)
}

// --- Fork detection tests ---

func TestForkDetection(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ForkDetectedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Client A reports hash1 at slot 100
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("hash_a")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("hash_a")),
		})

	// Client B reports hash2 at slot 100 (fork)
	isNew := s.UpdateClientTip(connB,
		ocommon.NewPoint(100, []byte("hash_b")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("hash_b")),
		})
	require.True(t, isNew, "fork header should be treated as new")

	// Verify fork detection event was emitted
	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected fork detection event",
	)
	forkEvt, ok := evt.Data.(chainsync.ForkDetectedEvent)
	require.True(t, ok)
	require.Equal(t, uint64(100), forkEvt.Slot)
	require.Equal(t, []byte("hash_a"), forkEvt.HashA)
	require.Equal(t, []byte("hash_b"), forkEvt.HashB)
	require.Equal(t, connA, forkEvt.ConnIdA)
	require.Equal(t, connB, forkEvt.ConnIdB)
}

func TestForkDetection_DuplicateForkHashDeduplicated(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ForkDetectedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	connC := newTestConnId(3)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)
	s.AddClientConnId(connC)

	// A reports hash_a at slot 100
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("hash_a")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("hash_a")),
		})

	// B reports hash_b at slot 100 (fork)
	isNew := s.UpdateClientTip(connB,
		ocommon.NewPoint(100, []byte("hash_b")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("hash_b")),
		})
	require.True(t, isNew)

	// Consume the fork event
	_ = testutil.RequireReceive(
		t, ch, 2*time.Second,
		"expected fork detection event",
	)

	// C reports hash_b (same as B) -- should be
	// deduplicated, NOT trigger another fork event
	isNew = s.UpdateClientTip(connC,
		ocommon.NewPoint(100, []byte("hash_b")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("hash_b")),
		})
	require.False(t, isNew,
		"duplicate fork hash should be deduplicated",
	)

	// No additional fork event should be emitted
	testutil.RequireNoReceive(
		t, ch, 50*time.Millisecond,
		"no duplicate fork event expected",
	)
}

// --- Stall detection tests ---

func TestStallDetection(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientStalledEventType)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Update both initially
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("ha")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("ha"))})
	s.UpdateClientTip(connB,
		ocommon.NewPoint(200, []byte("hb")),
		ochainsync.Tip{Point: ocommon.NewPoint(200, []byte("hb"))})

	now = now.Add(2 * time.Minute)
	require.ElementsMatch(
		t,
		[]ouroboros.ConnectionId{connA, connB},
		s.CheckStalledClients(),
		"both clients should become stalled",
	)

	// Verify stall events emitted
	evt1 := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected first stall event",
	)
	stalledEvt := evt1.Data.(chainsync.ClientStalledEvent)
	require.Contains(t,
		[]ouroboros.ConnectionId{connA, connB},
		stalledEvt.ConnId,
	)
}

func TestStallDetection_RecoveryOnActivity(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	conn := newTestConnId(1)
	s.AddClientConnId(conn)
	s.UpdateClientTip(conn,
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("h1"))})

	now = now.Add(2 * time.Minute)
	require.Equal(
		t,
		[]ouroboros.ConnectionId{conn},
		s.CheckStalledClients(),
		"client should become stalled",
	)

	// Verify stalled status
	tc := s.GetTrackedClient(conn)
	require.NotNil(t, tc)
	require.Equal(t, chainsync.ClientStatusStalled, tc.Status)

	// Activity should recover the client
	s.UpdateClientTip(conn,
		ocommon.NewPoint(101, []byte("h2")),
		ochainsync.Tip{Point: ocommon.NewPoint(101, []byte("h2"))})
	tc = s.GetTrackedClient(conn)
	require.NotNil(t, tc)
	require.Equal(t, chainsync.ClientStatusSyncing, tc.Status)
}

func TestStallDetectionLeavesSelectionToChainSelector(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   5,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Set A as primary with a high tip
	s.SetClientConnId(connA)
	s.UpdateClientTip(connA,
		ocommon.NewPoint(500, []byte("ha")),
		ochainsync.Tip{Point: ocommon.NewPoint(500, []byte("ha"))})
	s.UpdateClientTip(connB,
		ocommon.NewPoint(400, []byte("hb")),
		ochainsync.Tip{Point: ocommon.NewPoint(400, []byte("hb"))})

	// Keep B active part-way through the timeout, so only A is stale.
	now = now.Add(40 * time.Second)
	s.UpdateClientTip(connB,
		ocommon.NewPoint(401, []byte("hb2")),
		ochainsync.Tip{Point: ocommon.NewPoint(401, []byte("hb2"))})
	now = now.Add(40 * time.Second)
	require.Equal(
		t,
		[]ouroboros.ConnectionId{connA},
		s.CheckStalledClients(),
		"A should become stalled",
	)

	active := s.GetClientConnId()
	require.NotNil(t, active)
	require.Equal(t, connA, *active)
}

func TestStallDetection_SkipsObservabilityOnlyClient(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	now := time.Unix(1, 0)
	cfg := chainsync.Config{
		MaxClients:   1,
		StallTimeout: time.Minute,
		Now:          func() time.Time { return now },
	}
	s := newTestState(t, bus, cfg)

	conn := newTestConnId(1)
	require.True(t, s.TryAddObservedClientConnId(conn))
	s.UpdateClientTipWithoutDedup(conn,
		ocommon.NewPoint(100, []byte("ha")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("ha"))},
	)

	now = now.Add(2 * time.Minute)
	require.Empty(t, s.CheckStalledClients())

	tc := s.GetTrackedClient(conn)
	require.NotNil(t, tc)
	require.Equal(t, chainsync.ClientStatusSyncing, tc.Status)
	require.True(t, tc.ObservabilityOnly)
}

// --- Client synced tests ---

func TestMarkClientSynced(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientSyncedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)
	s.UpdateClientTip(conn,
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("h1"))})

	s.MarkClientSynced(conn)

	tc := s.GetTrackedClient(conn)
	require.NotNil(t, tc)
	require.Equal(t, chainsync.ClientStatusSynced, tc.Status)

	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected synced event",
	)
	syncEvt := evt.Data.(chainsync.ClientSyncedEvent)
	require.Equal(t, conn, syncEvt.ConnId)
	require.Equal(t, uint64(100), syncEvt.Slot)
}

func TestMarkClientSynced_IdempotentNoDoubleEvent(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientSyncedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)
	s.UpdateClientTip(conn,
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{
			Point: ocommon.NewPoint(100, []byte("h1")),
		})

	// First call should emit event
	s.MarkClientSynced(conn)
	_ = testutil.RequireReceive(
		t, ch, 2*time.Second, "expected synced event",
	)

	// Second call should NOT emit another event
	s.MarkClientSynced(conn)
	testutil.RequireNoReceive(
		t, ch, 50*time.Millisecond,
		"no duplicate synced event expected",
	)
}

// --- Client events tests ---

func TestClientAddedEvent(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientAddedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)

	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected client added event",
	)
	addedEvt := evt.Data.(chainsync.ClientAddedEvent)
	require.Equal(t, conn, addedEvt.ConnId)
	require.Equal(t, 1, addedEvt.TotalClients)
}

func TestClientRemovedEvent(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientRemovedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)
	s.SetClientConnId(conn)
	s.RemoveClientConnId(conn)

	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected client removed event",
	)
	removedEvt := evt.Data.(chainsync.ClientRemovedEvent)
	require.Equal(t, conn, removedEvt.ConnId)
	require.Equal(t, 0, removedEvt.TotalClients)
	require.True(t, removedEvt.WasPrimary)
}

// awaitClientAdded runs register and waits for the ClientAddedEvent it
// publishes. The event is queued asynchronously, so a test that then fills the
// bus queue to exactly AsyncQueueSize would otherwise race it for the last
// slot and block until a worker's delivery timeout frees one.
func awaitClientAdded(t *testing.T, bus *event.EventBus, register func()) {
	t.Helper()
	_, added := bus.Subscribe(chainsync.ClientAddedEventType)
	register()
	testutil.RequireReceive(
		t, added, 2*time.Second, "registration event must be delivered",
	)
}

// The recycler requests the removal of a client that is not active, and the
// request is delivered later. Removing a client that a chain switch selected
// in between would leave the node without an active client.
func TestClientRemoveRequestKeepsTheActiveClient(t *testing.T) {
	t.Parallel()
	cfg := chainsync.DefaultConfig()
	cfg.MaxClients = 2
	s := newTestState(t, nil, cfg)
	selected, other := newTestConnId(1), newTestConnId(2)
	require.True(t, s.AddClientConnId(selected))
	require.True(t, s.AddClientConnId(other))
	s.SetClientConnId(selected)
	for _, connId := range []ouroboros.ConnectionId{selected, other} {
		s.HandleClientRemoveRequestedEvent(event.NewEvent(
			chainsync.ClientRemoveRequestedEventType,
			chainsync.ClientRemoveRequestedEvent{ConnId: connId},
		))
	}
	require.True(t, s.HasClientConnId(selected))
	require.Equal(t, &selected, s.GetClientConnId())
	require.False(t, s.HasClientConnId(other))

	// A disconnect removes the active client too.
	s.RemoveClientConnId(selected)
	require.False(t, s.HasClientConnId(selected))
	require.Nil(t, s.GetClientConnId())
}

func TestClientRemoveRequestDoesNotWaitForAsyncQueueCapacity(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	cfg := chainsync.DefaultConfig()
	cfg.MaxClients = event.AsyncQueueSize + 1
	s := newTestState(t, bus, cfg)
	conn := newTestConnId(1)
	awaitClientAdded(t, bus, func() {
		require.True(t, s.AddClientConnId(conn))
	})
	_, removed := bus.Subscribe(chainsync.ClientRemovedEventType)
	bus.SubscribeFuncWithBufferPolicy(
		chainsync.ClientRemoveRequestedEventType,
		event.DefaultSubscriberBuffer,
		event.SubscriberBackpressureBlock,
		s.HandleClientRemoveRequestedEvent,
	)

	blockers := make([]*blockingEventSubscriber, event.AsyncWorkerPoolSize)
	defer func() {
		for _, blocker := range blockers {
			if blocker != nil {
				blocker.Close()
			}
		}
	}()
	for i := range event.AsyncWorkerPoolSize {
		eventType := event.EventType(fmt.Sprintf("chainsync.test.worker_block.%d", i))
		blockers[i] = &blockingEventSubscriber{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		bus.RegisterSubscriber(eventType, blockers[i])
		require.True(t, bus.PublishAsync(eventType, event.NewEvent(eventType, nil)))
	}
	for _, blocker := range blockers {
		testutil.RequireReceive(t, blocker.entered, time.Second,
			"all async workers must be held before saturating the queue")
	}

	const queueFillType event.EventType = "chainsync.test.async_queue_fill"
	for range event.AsyncQueueSize {
		require.True(t, bus.PublishAsync(queueFillType,
			event.NewEvent(queueFillType, nil)))
	}

	handlerDone := make(chan struct{})
	go func() {
		s.HandleClientRemoveRequestedEvent(event.NewEvent(
			chainsync.ClientRemoveRequestedEventType,
			chainsync.ClientRemoveRequestedEvent{ConnId: conn},
		))
		close(handlerDone)
	}()
	select {
	case <-handlerDone:
	case <-time.After(time.Second):
		t.Fatal("client removal callback waited for async queue capacity")
	}
	require.False(t, s.HasClientConnId(conn))

	for _, blocker := range blockers {
		blocker.Close()
	}
	removedEvent := testutil.RequireReceive(
		t, removed, 5*time.Second, "deferred removal notification should be delivered",
	)
	require.Equal(t, conn, removedEvent.Data.(chainsync.ClientRemovedEvent).ConnId)
}

func TestClientStateNotificationsDoNotWaitForAsyncQueueCapacity(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	cfg := chainsync.DefaultConfig()
	cfg.MaxClients = 2
	s := newTestState(t, bus, cfg)
	first := newTestConnId(1)
	second := newTestConnId(2)
	awaitClientAdded(t, bus, func() {
		require.True(t, s.AddClientConnId(first))
	})

	blockers := make([]*blockingEventSubscriber, event.AsyncWorkerPoolSize)
	defer func() {
		for _, blocker := range blockers {
			if blocker != nil {
				blocker.Close()
			}
		}
	}()
	for i := range event.AsyncWorkerPoolSize {
		eventType := event.EventType(fmt.Sprintf("chainsync.test.state_block.%d", i))
		blockers[i] = &blockingEventSubscriber{
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		bus.RegisterSubscriber(eventType, blockers[i])
		require.True(t, bus.PublishAsync(eventType, event.NewEvent(eventType, nil)))
	}
	for _, blocker := range blockers {
		testutil.RequireReceive(t, blocker.entered, time.Second,
			"all async workers must be held before saturating the queue")
	}
	const queueFillType event.EventType = "chainsync.test.state_queue_fill"
	for range event.AsyncQueueSize {
		require.True(t, bus.PublishAsync(queueFillType,
			event.NewEvent(queueFillType, nil)))
	}

	assertReturns := func(name string, operation func()) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			operation()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatalf("%s callback waited for async queue capacity", name)
		}
	}
	assertReturns("client demotion", func() {
		require.True(t, s.SetClientObservabilityOnly(first, true))
	})
	assertReturns("client promotion", func() {
		require.True(t, s.SetClientObservabilityOnly(first, false))
	})
	assertReturns("client registration", func() {
		require.True(t, s.TryAddClientConnId(second, cfg.MaxClients))
	})
	require.True(t, s.HasClientConnId(second))

	for _, blocker := range blockers {
		blocker.Close()
	}
}

func TestClientRemovedEvent_NonPrimary(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ClientRemovedEventType)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)
	s.RemoveClientConnId(connB)

	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected client removed event",
	)
	removedEvt := evt.Data.(chainsync.ClientRemovedEvent)
	require.Equal(t, connB, removedEvt.ConnId)
	require.False(t, removedEvt.WasPrimary)
}

// --- Seen headers cache tests ---

func TestClearSeenHeaders(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	s.AddClientConnId(conn)

	s.UpdateClientTip(conn,
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("h1"))})

	s.ClearSeenHeaders()

	// Same header should now be treated as new
	isNew := s.UpdateClientTip(conn,
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("h1"))})
	require.True(t, isNew)
}

func TestPruneSeenHeaders(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Add headers at slots 50 and 150
	s.UpdateClientTip(connA,
		ocommon.NewPoint(50, []byte("old")),
		ochainsync.Tip{Point: ocommon.NewPoint(50, []byte("old"))})
	s.UpdateClientTip(connA,
		ocommon.NewPoint(150, []byte("new")),
		ochainsync.Tip{Point: ocommon.NewPoint(150, []byte("new"))})

	// Prune headers before slot 100
	s.PruneSeenHeaders(100)

	// Slot 50 should be treated as new again
	isNew := s.UpdateClientTip(connB,
		ocommon.NewPoint(50, []byte("old")),
		ochainsync.Tip{Point: ocommon.NewPoint(50, []byte("old"))})
	require.True(t, isNew)

	// Slot 150 should still be a duplicate
	isNew = s.UpdateClientTip(connB,
		ocommon.NewPoint(150, []byte("new")),
		ochainsync.Tip{Point: ocommon.NewPoint(150, []byte("new"))})
	require.False(t, isNew)
}

func TestClearSeenHeadersFrom(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	s.UpdateClientTip(connA,
		ocommon.NewPoint(50, []byte("old")),
		ochainsync.Tip{Point: ocommon.NewPoint(50, []byte("old"))})
	s.UpdateClientTip(connA,
		ocommon.NewPoint(100, []byte("keep")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("keep"))})
	s.UpdateClientTip(connA,
		ocommon.NewPoint(150, []byte("replay")),
		ochainsync.Tip{Point: ocommon.NewPoint(150, []byte("replay"))})

	s.ClearSeenHeadersFrom(100)

	isNew := s.UpdateClientTip(connB,
		ocommon.NewPoint(50, []byte("old")),
		ochainsync.Tip{Point: ocommon.NewPoint(50, []byte("old"))})
	require.False(t, isNew)

	isNew = s.UpdateClientTip(connB,
		ocommon.NewPoint(100, []byte("keep")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("keep"))})
	require.False(t, isNew)

	isNew = s.UpdateClientTip(connB,
		ocommon.NewPoint(150, []byte("replay")),
		ochainsync.Tip{Point: ocommon.NewPoint(150, []byte("replay"))})
	require.True(t, isNew)
}

// --- Automatic pruning on the progress path ---

// feedHeader records a header for conn at the given slot and returns
// whether it was treated as new (not a duplicate).
func feedHeader(
	s *chainsync.State,
	conn ouroboros.ConnectionId,
	slot uint64,
	hash string,
) bool {
	p := ocommon.NewPoint(slot, []byte(hash))
	return s.UpdateClientTip(conn, p, ochainsync.Tip{Point: p})
}

// TestSeenHeadersPrunedOnProgress proves that ordinary ChainSync progress
// (UpdateClientTip) prunes header observations that fall outside the
// retention window, while observations within the window remain available
// for duplicate detection.
func TestSeenHeadersPrunedOnProgress(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	cfg := chainsync.DefaultConfig()
	cfg.SeenHeadersRetention = 500
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Observe an old header, then advance the frontier far enough that a
	// prune scan runs (>= seenHeadersPruneInterval of progress) and the old
	// slot falls outside the 500-slot retention window.
	require.True(t, feedHeader(s, connA, 100, "old"))
	require.True(t, feedHeader(s, connA, 1600, "recent"))

	// The stale observation was pruned; only the recent slot remains.
	require.Equal(t, 1, s.SeenHeadersLen())

	// The pruned slot is treated as new again when re-offered...
	require.True(t, feedHeader(s, connB, 100, "old"))
	// ...while the recent observation is still detected as a duplicate,
	// confirming pruning does not weaken near-tip dedup.
	require.False(t, feedHeader(s, connB, 1600, "recent"))
}

// TestSeenHeadersForkDetectionSurvivesPruning confirms that duplicate and
// fork detection on recent slots keep working once auto-pruning is active.
func TestSeenHeadersForkDetectionSurvivesPruning(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	_, ch := bus.Subscribe(chainsync.ForkDetectedEventType)
	cfg := chainsync.DefaultConfig()
	cfg.SeenHeadersRetention = 500
	s := newTestState(t, bus, cfg)

	connA := newTestConnId(1)
	connB := newTestConnId(2)
	s.AddClientConnId(connA)
	s.AddClientConnId(connB)

	// Drive the frontier past the prune interval so pruning is active.
	require.True(t, feedHeader(s, connA, 100, "stale"))
	require.True(t, feedHeader(s, connA, 2000, "tip_a"))

	// A competing hash at the recent slot is still flagged as a fork.
	require.True(t, feedHeader(s, connB, 2000, "tip_b"))
	evt := testutil.RequireReceive(
		t, ch, 2*time.Second, "expected fork detection event",
	)
	forkEvt, ok := evt.Data.(chainsync.ForkDetectedEvent)
	require.True(t, ok)
	require.Equal(t, uint64(2000), forkEvt.Slot)
}

// TestSeenHeadersBoundedOverLongRun proves the dedup cache stays bounded by
// the retention window over a long run instead of growing with every slot
// observed (the unbounded-growth leak this addresses).
func TestSeenHeadersBoundedOverLongRun(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	cfg := chainsync.DefaultConfig()
	cfg.SeenHeadersRetention = 2000
	s := newTestState(t, bus, cfg)

	conn := newTestConnId(1)
	s.AddClientConnId(conn)

	const step = 50
	for slot := uint64(0); slot <= 100_000; slot += step {
		feedHeader(s, conn, slot, fmt.Sprintf("h-%d", slot))
	}

	// Retained slots stay near retention + one prune interval rather than
	// scaling with the 100k slots observed. The interval mirrors the
	// package-internal seenHeadersPruneInterval (1000 slots).
	const pruneInterval = 1000
	maxSlots := int((cfg.SeenHeadersRetention+pruneInterval)/step) + 2
	require.LessOrEqual(t, s.SeenHeadersLen(), maxSlots)
	require.Positive(t, s.SeenHeadersLen())
}

// --- Config tests ---

func TestNewStateWithConfig_InvalidDefaults(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	// Zero/negative values should be replaced with defaults
	s := chainsync.NewStateWithConfig(bus, nil, chainsync.Config{
		MaxClients:   -1,
		StallTimeout: 0,
	})
	require.Equal(t, chainsync.DefaultMaxClients, s.MaxClients())
}

// --- UpdateClientTip for untracked connection ---

func TestUpdateClientTip_UntrackedConnection(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	// Updating an untracked connection should return true
	// (treat as new) and not panic
	isNew := s.UpdateClientTip(newTestConnId(999),
		ocommon.NewPoint(100, []byte("h1")),
		ochainsync.Tip{Point: ocommon.NewPoint(100, []byte("h1"))})
	require.True(t, isNew)
}

// --- Concurrent access test ---

func TestConcurrentAccess(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.Config{
		MaxClients:   50,
		StallTimeout: 30 * time.Second,
	})

	var wg sync.WaitGroup
	// Spawn goroutines that add, update, and remove clients
	for i := range 20 {
		wg.Add(1)
		go func(id uint) {
			defer wg.Done()
			conn := newTestConnId(id)
			s.AddClientConnId(conn)
			for j := range 10 {
				s.UpdateClientTip(conn,
					ocommon.NewPoint(
						uint64(j),
						[]byte{byte(id), byte(j)},
					),
					ochainsync.Tip{
						Point: ocommon.NewPoint(
							uint64(j),
							[]byte{byte(id), byte(j)},
						),
					})
			}
			_ = s.GetClientConnId()
			_ = s.GetClientConnIds()
			_ = s.ClientConnCount()
			_ = s.GetTrackedClient(conn)
			_ = s.GetTrackedClients()
			s.CheckStalledClients()
			s.RemoveClientConnId(conn)
		}(uint(i))
	}
	wg.Wait()
}

func TestRewindTrackedClientsToRewindsAheadClients(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connAhead := newTestConnId(1)
	connSame := newTestConnId(2)
	connBehind := newTestConnId(3)
	rollbackPoint := ocommon.NewPoint(100, []byte("rollback"))
	aheadPoint := ocommon.NewPoint(120, []byte("ahead"))
	samePoint := ocommon.NewPoint(100, []byte("same"))
	behindPoint := ocommon.NewPoint(90, []byte("behind"))

	s.AddClientConnId(connAhead)
	s.AddClientConnId(connSame)
	s.AddClientConnId(connBehind)
	s.UpdateClientTip(
		connAhead,
		aheadPoint,
		ochainsync.Tip{Point: aheadPoint},
	)
	s.UpdateClientTip(
		connSame,
		samePoint,
		ochainsync.Tip{Point: samePoint},
	)
	s.UpdateClientTip(
		connBehind,
		behindPoint,
		ochainsync.Tip{Point: behindPoint},
	)
	s.MarkClientSynced(connAhead)

	rewound := s.RewindTrackedClientsTo(rollbackPoint)

	// A chainsync cursor must match the local rollback point exactly. A
	// peer sitting at the same slot on a different hash still needs a
	// fresh intersect before it can supply headers that fit the current
	// selected chain.
	require.ElementsMatch(
		t,
		[]ouroboros.ConnectionId{connAhead, connSame},
		rewound,
	)

	aheadClient := s.GetTrackedClient(connAhead)
	require.NotNil(t, aheadClient)
	require.Equal(t, rollbackPoint, aheadClient.Cursor)
	require.Equal(t, chainsync.ClientStatusSyncing, aheadClient.Status)

	sameClient := s.GetTrackedClient(connSame)
	require.NotNil(t, sameClient)
	require.Equal(t, rollbackPoint, sameClient.Cursor)
	require.Equal(t, chainsync.ClientStatusSyncing, sameClient.Status)

	behindClient := s.GetTrackedClient(connBehind)
	require.NotNil(t, behindClient)
	require.Equal(t, behindPoint, behindClient.Cursor)
}

// --- StartedAsOutbound direction flag tests ---

func TestTryAddClientConnIdWithDirection_RecordsOutboundFlag(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	connOutbound := newTestConnId(1)
	connInbound := newTestConnId(2)

	// Add an outbound client
	require.True(t, s.TryAddClientConnIdWithDirection(connOutbound, 10, true))
	// Add an inbound (non-outbound) client
	require.True(t, s.TryAddClientConnIdWithDirection(connInbound, 10, false))

	// Verify outbound flag is recorded
	outbound, exists := s.ClientStartedAsOutbound(connOutbound)
	require.True(t, exists)
	require.True(
		t,
		outbound,
		"outbound client should have StartedAsOutbound=true",
	)

	inbound, exists := s.ClientStartedAsOutbound(connInbound)
	require.True(t, exists)
	require.False(
		t,
		inbound,
		"inbound client should have StartedAsOutbound=false",
	)

	// Verify non-existent client returns false, false
	_, exists = s.ClientStartedAsOutbound(newTestConnId(99))
	require.False(t, exists)
}

func TestTryAddObservedClientConnIdWithDirection_RecordsOutboundFlag(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(1)
	require.True(t, s.TryAddObservedClientConnIdWithDirection(conn, true))

	outbound, exists := s.ClientStartedAsOutbound(conn)
	require.True(t, exists)
	require.True(t, outbound)

	require.True(t, s.SetClientStartedAsOutbound(conn, false))
	outbound, exists = s.ClientStartedAsOutbound(conn)
	require.True(t, exists)
	require.False(t, outbound)
}

// --- ChainProvider interface and ObservedHeader record tests ---

// mockChainProvider is a test double for the ChainProvider interface.
type mockChainProvider struct {
	iter         *chain.ChainIterator
	iterErr      error
	stabilityWin uint64
}

func (m *mockChainProvider) GetChainFromPoint(
	_ ocommon.Point,
	_ bool,
) (*chain.ChainIterator, error) {
	return m.iter, m.iterErr
}

func (m *mockChainProvider) StabilityWindow() uint64 {
	return m.stabilityWin
}

// TestLookupClientReturnsSnapshot guards against the race fixed in issue
// 3267: a caller could take the pointer LookupClient returned and read its
// fields later while the server goroutine mutated the same live
// ChainsyncClientState (e.g. clearing NeedsInitialRollback), so the read and
// the write were unsynchronized.
//
// It registers a client, takes a snapshot via LookupClient, then mutates the
// real client state returned by AddClient (flipping NeedsInitialRollback and
// overwriting a byte of the cursor hash). The snapshot must still show the
// pre-mutation values, proving LookupClient copied the data — including a
// deep copy of the Cursor.Hash byte slice — rather than handing back a
// pointer an observer could see change underneath it.
func TestLookupClientReturnsSnapshot(t *testing.T) {
	t.Parallel()
	provider := &mockChainProvider{}
	s := chainsync.NewStateWithConfig(nil, provider, chainsync.DefaultConfig())
	conn := newTestConnId(1)
	point := ocommon.NewPoint(1, []byte{0x01})
	clientState, err := s.AddClient(conn, point)
	require.NoError(t, err)

	// Snapshot must be taken before the mutation below to prove it isn't
	// affected by changes made to the live state afterward.
	snapshot, ok := s.LookupClient(conn)
	require.True(t, ok)

	// Mutate the live client state the same way the server does in
	// production (clearing NeedsInitialRollback) plus a cursor byte, to
	// confirm neither field aliases the snapshot.
	clientState.NeedsInitialRollback = false
	clientState.Cursor.Hash[0] = 0x02
	require.True(t, snapshot.NeedsInitialRollback)
	require.Equal(t, []byte{0x01}, snapshot.Cursor.Hash)
}

func TestRemoveClientOwnerKeepsReplacementWithSameConnectionID(t *testing.T) {
	t.Parallel()

	provider := &mockChainProvider{}
	s := chainsync.NewStateWithConfig(nil, provider, chainsync.DefaultConfig())
	conn := newTestConnId(1)
	oldOwner := ochainsync.NewServer(protocol.ProtocolOptions{}, nil)
	replacement := ochainsync.NewServer(protocol.ProtocolOptions{}, nil)

	_, err := s.AddClient(conn, ocommon.Point{}, oldOwner)
	require.NoError(t, err)
	_, err = s.AddClient(conn, ocommon.Point{}, replacement)
	require.NoError(t, err)

	s.RemoveClientOwner(conn, oldOwner)
	_, retained := s.LookupClient(conn)
	require.True(t, retained)

	s.RemoveClientOwner(conn, replacement)
	_, retained = s.LookupClient(conn)
	require.False(t, retained)
}

// TestLookupClientPerClientLockDoesNotBlockOtherClients guards against a
// second issue found in review of the 3267 fix: an earlier version of the
// rollback-state lock reused chainsync.State's map-wide mutex, so a slow
// RollBackward send on one connection (chainsyncServerRequestNext holds the
// lock across that send) would stall LookupClient and RemoveClient for every
// other connection too.
//
// It locks one client's rollback state to simulate a send in flight, then
// proves LookupClient and RemoveClient on a different client complete almost
// immediately rather than waiting on that lock.
func TestLookupClientPerClientLockDoesNotBlockOtherClients(t *testing.T) {
	t.Parallel()
	provider := &mockChainProvider{}
	s := chainsync.NewStateWithConfig(nil, provider, chainsync.DefaultConfig())
	slowConn := newTestConnId(1)
	otherConn := newTestConnId(2)
	slowClient, err := s.AddClient(slowConn, ocommon.NewPoint(1, []byte{0x01}))
	require.NoError(t, err)
	_, err = s.AddClient(otherConn, ocommon.NewPoint(2, []byte{0x02}))
	require.NoError(t, err)

	slowClient.LockRollbackState()
	defer slowClient.UnlockRollbackState()

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, ok := s.LookupClient(otherConn)
		require.True(t, ok)
		s.RemoveClient(otherConn)
	}()
	testutil.RequireReceive(
		t,
		done,
		200*time.Millisecond,
		"LookupClient/RemoveClient for another connection must not wait on a different client's rollback lock",
	)
}

// TestAddClient_NilChainProvider_ReturnsError verifies that AddClient returns
// an error rather than panicking when no ChainProvider has been wired.
func TestAddClient_NilChainProvider_ReturnsError(t *testing.T) {
	t.Parallel()
	s := chainsync.NewStateWithConfig(nil, nil, chainsync.DefaultConfig())
	conn := newTestConnId(1)
	_, err := s.AddClient(conn, ocommon.Point{})
	require.Error(t, err)
}

// TestAddClient_ChainProviderErrorPropagated verifies that an error from
// ChainProvider.GetChainFromPoint is returned by AddClient unchanged.
func TestAddClient_ChainProviderErrorPropagated(t *testing.T) {
	t.Parallel()
	provider := &mockChainProvider{iterErr: fmt.Errorf("chain lookup failed")}
	s := chainsync.NewStateWithConfig(nil, provider, chainsync.DefaultConfig())
	conn := newTestConnId(1)
	_, err := s.AddClient(conn, ocommon.Point{})
	require.ErrorContains(t, err, "chain lookup failed")
}

// TestSeenHeadersRetention_DerivedFromChainProvider verifies that the
// stability window reported by ChainProvider drives the header dedup cache
// pruning boundary when no explicit SeenHeadersRetention override is set.
func TestSeenHeadersRetention_DerivedFromChainProvider(t *testing.T) {
	t.Parallel()
	const providerWindow = 500
	provider := &mockChainProvider{stabilityWin: providerWindow}
	cfg := chainsync.DefaultConfig() // SeenHeadersRetention == 0, falls back to provider
	s := chainsync.NewStateWithConfig(nil, provider, cfg)

	conn := newTestConnId(1)
	s.AddClientConnId(conn)

	// Seed an old header then advance the frontier past the prune interval
	// (seenHeadersPruneInterval = 1000) so a prune scan fires.
	// slot 100 is older than frontier(1600) − window(500) = 1100, so it
	// should be evicted.
	require.True(t, feedHeader(s, conn, 100, "old"))
	require.True(t, feedHeader(s, conn, 1600, "new"))

	require.Equal(t, 1, s.SeenHeadersLen(),
		"slot 100 should be pruned by the provider stability window")
}

// TestObservedHeader_RoundTrip verifies that an ObservedHeader recorded via
// RecordObservedHeader is returned intact by LookupObservedHeader, with the
// prev-hash extracted from BlockHeader.PrevHash().
func TestObservedHeader_RoundTrip(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(42)
	s.AddClientConnId(conn)

	hash := []byte("block-hash")
	prev := []byte("prev-hash")
	point := ocommon.NewPoint(200, hash)
	tip := ochainsync.Tip{Point: point, BlockNumber: 5}
	arrivalTime := time.Date(2026, time.August, 22, 12, 0, 0, 0, time.UTC)
	hdr := testBlockHeader{
		hash:        lcommon.NewBlake2b256(hash),
		prevHash:    lcommon.NewBlake2b256(prev),
		blockNumber: 5,
		slot:        200,
	}

	s.RecordObservedHeader(chainsync.ObservedHeader{
		ConnectionId:                       conn,
		BlockHeader:                        hdr,
		HeaderCryptoVerificationGeneration: 1,
		Point:                              point,
		Tip:                                tip,
		ArrivalTime:                        arrivalTime,
		BlockNumber:                        5,
		Type:                               1,
	})
	s.RecordObservedHeader(chainsync.ObservedHeader{
		ConnectionId:                       conn,
		BlockHeader:                        hdr,
		HeaderCryptoVerificationGeneration: 2,
		Point:                              point,
	})

	got, gotPrev, ok := s.LookupObservedHeader(conn, hash)
	require.True(t, ok)
	require.Equal(t, point, got.Point)
	require.Equal(t, tip, got.Tip)
	require.Equal(t, arrivalTime, got.ArrivalTime)
	require.Equal(t, uint64(5), got.BlockNumber)
	require.Equal(t, uint(1), got.Type)
	require.Equal(t, uint64(2), got.HeaderCryptoVerificationGeneration)
	require.Equal(t, hdr.PrevHash().Bytes(), gotPrev)

	// LookupObservedHeader must not be visible from a different connection.
	_, _, ok = s.LookupObservedHeader(newTestConnId(99), hash)
	require.False(t, ok)
}

func TestClearObservedHeaderHistoryFromRetainsVerifiedPrefix(t *testing.T) {
	t.Parallel()

	s := newTestState(t, newTestEventBus(t), chainsync.DefaultConfig())
	conn := newTestConnId(44)
	require.True(t, s.AddClientConnId(conn))

	var hashes [][]byte
	var prev []byte
	for i := 1; i <= 3; i++ {
		hash := lcommon.NewBlake2b256(
			[]byte(fmt.Sprintf("observed-history-%d", i)),
		).Bytes()
		s.RecordObservedHeader(chainsync.ObservedHeader{
			ConnectionId: conn,
			BlockHeader: testBlockHeader{
				hash:        lcommon.NewBlake2b256(hash),
				prevHash:    lcommon.NewBlake2b256(prev),
				blockNumber: uint64(i),
				slot:        uint64(i),
			},
			Point:       ocommon.NewPoint(uint64(i), hash),
			BlockNumber: uint64(i),
		})
		hashes = append(hashes, hash)
		prev = hash
	}

	s.ClearObservedHeaderHistoryFrom(conn, ocommon.NewPoint(2, hashes[1]))
	_, _, firstRetained := s.LookupObservedHeader(conn, hashes[0])
	_, _, rejectedRetained := s.LookupObservedHeader(conn, hashes[1])
	_, _, descendantRetained := s.LookupObservedHeader(conn, hashes[2])
	require.True(t, firstRetained)
	require.False(t, rejectedRetained)
	require.False(t, descendantRetained)

	s.ClearObservedHeaderHistoryFrom(conn, ocommon.NewPoint(3, hashes[2]))
	_, _, firstRetained = s.LookupObservedHeader(conn, hashes[0])
	require.True(t, firstRetained,
		"repeated suffix invalidation must retain the verified prefix")
}

func TestObservedHeaderLimitFollowsSelectionState(t *testing.T) {
	t.Parallel()
	limit := 3
	cfg := chainsync.DefaultConfig()
	cfg.ObservedHeaderLimitFunc = func() int {
		return limit
	}
	s := newTestState(t, newTestEventBus(t), cfg)
	conn := newTestConnId(43)
	// Observed headers are recorded only for a tracked client, as production
	// does; an untracked connection is the post-disconnect case.
	require.True(t, s.AddClientConnId(conn))

	var (
		prevHash  []byte
		firstHash []byte
	)
	for i := 1; i <= 4; i++ {
		hash := lcommon.NewBlake2b256(
			[]byte(fmt.Sprintf("observed-header-%d", i)),
		).Bytes()
		if i == 1 {
			firstHash = append([]byte(nil), hash...)
		}
		header := testBlockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(prevHash),
			blockNumber: uint64(i),
			slot:        uint64(i),
		}
		s.RecordObservedHeader(chainsync.ObservedHeader{
			ConnectionId: conn,
			BlockHeader:  header,
			Point:        ocommon.NewPoint(uint64(i), hash),
			BlockNumber:  uint64(i),
			Type:         1,
		})
		prevHash = hash
	}

	_, _, ok := s.LookupObservedHeader(conn, firstHash)
	require.False(
		t,
		ok,
		"the dynamic three-header limit should evict the oldest",
	)

	limit = 2
	fifthHash := lcommon.NewBlake2b256([]byte("observed-header-5")).Bytes()
	s.RecordObservedHeader(chainsync.ObservedHeader{
		ConnectionId: conn,
		BlockHeader: testBlockHeader{
			hash:        lcommon.NewBlake2b256(fifthHash),
			prevHash:    lcommon.NewBlake2b256(prevHash),
			blockNumber: 5,
			slot:        5,
		},
		Point:       ocommon.NewPoint(5, fifthHash),
		BlockNumber: 5,
		Type:        1,
	})

	thirdHash := lcommon.NewBlake2b256([]byte("observed-header-3")).Bytes()
	_, _, ok = s.LookupObservedHeader(conn, thirdHash)
	require.False(t, ok, "lowering the limit should trim the retained ancestry")
	_, _, ok = s.LookupObservedHeader(conn, fifthHash)
	require.True(t, ok)
}

// --- Blockfetch latency metric tests ---

const blockfetchLatencyMetricName = "dingo_chainsync_blockfetch_latency_seconds"

func TestBlockfetchLatencyMetricDisconnectPreservesSamePeerConnection(
	t *testing.T,
) {
	t.Parallel()
	bus := newTestEventBus(t)
	reg := prometheus.NewRegistry()
	cfg := chainsync.DefaultConfig()
	cfg.PromRegistry = reg
	s := newTestState(t, bus, cfg)

	remoteA := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001}
	remoteB := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001}
	connA := ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4001},
		RemoteAddr: remoteA,
	}
	connB := ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4002},
		RemoteAddr: remoteB,
	}
	require.Equal(t, connA.RemoteAddr.String(), connB.RemoteAddr.String())
	require.NotEqual(t, connA.String(), connB.String())
	require.True(t, s.AddClientConnId(connA))
	require.True(t, s.AddClientConnId(connB))

	s.RecordBlockfetchLatency(connA, 200*time.Millisecond)
	s.RecordBlockfetchLatency(connB, 500*time.Millisecond)

	labelsA := map[string]string{
		"peer":          connA.RemoteAddr.String(),
		"connection_id": connA.String(),
	}
	labelsB := map[string]string{
		"peer":          connB.RemoteAddr.String(),
		"connection_id": connB.String(),
	}
	gotA, ok := gaugeValueForLabels(
		t, reg, blockfetchLatencyMetricName, labelsA,
	)
	require.True(t, ok, "precondition: first connection series should exist")
	require.InDelta(t, 0.2, gotA, 1e-9)
	gotB, ok := gaugeValueForLabels(
		t, reg, blockfetchLatencyMetricName, labelsB,
	)
	require.True(t, ok, "precondition: second connection series should exist")
	require.InDelta(t, 0.5, gotB, 1e-9)

	s.RemoveClientConnId(connA)

	_, ok = gaugeValueForLabels(
		t, reg, blockfetchLatencyMetricName, labelsA,
	)
	require.False(t, ok, "removed connection series should be deleted")
	gotB, ok = gaugeValueForLabels(
		t, reg, blockfetchLatencyMetricName, labelsB,
	)
	require.True(t, ok, "same-peer live connection series should remain")
	require.InDelta(t, 0.5, gotB, 1e-9)
}

// gaugeValueForLabels gathers from reg and returns the gauge value for the
// metric family `name` whose labels include all entries in `labels`, plus
// whether such a series exists.
func gaugeValueForLabels(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
	labels map[string]string,
) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range families {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			matchedLabels := 0
			for _, lp := range m.GetLabel() {
				if expectedValue, ok := labels[lp.GetName()]; ok &&
					expectedValue == lp.GetValue() {
					matchedLabels++
				}
			}
			if matchedLabels == len(labels) {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// A raw header callback still in flight when the connection is removed must
// not recreate the observed-header history. RemoveClientConnId is the only
// thing that clears it, so an entry created after that runs is never removed
// again and leaks one per disconnect.
func TestObservedHeader_LateCallbackDoesNotResurrectHistory(t *testing.T) {
	t.Parallel()
	bus := newTestEventBus(t)
	s := newTestState(t, bus, chainsync.DefaultConfig())

	conn := newTestConnId(7)
	require.True(t, s.AddClientConnId(conn))

	hash := []byte("late-hash")
	prev := []byte("late-prev")
	point := ocommon.NewPoint(300, hash)
	observed := chainsync.ObservedHeader{
		ConnectionId: conn,
		BlockHeader: testBlockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(prev),
			blockNumber: 9,
			slot:        300,
		},
		Point:       point,
		Tip:         ochainsync.Tip{Point: point, BlockNumber: 9},
		ArrivalTime: time.Now(),
		BlockNumber: 9,
		Type:        1,
	}

	// Recording while tracked is the control.
	s.RecordObservedHeader(observed)
	_, _, ok := s.LookupObservedHeader(conn, hash)
	require.True(t, ok, "a tracked connection must record its headers")

	s.RemoveClientConnId(conn)
	_, _, ok = s.LookupObservedHeader(conn, hash)
	require.False(t, ok, "disconnect must clear the observed history")

	// The in-flight callback lands after cleanup.
	s.RecordObservedHeader(observed)
	_, _, ok = s.LookupObservedHeader(conn, hash)
	require.False(
		t,
		ok,
		"a late callback must not recreate observed history after disconnect",
	)
}

// A chain-selection decision for a client that has not delivered a header yet
// is refused, but the client must become active once its first header arrives
// because the selector will not publish the same selection again.
func TestPendingSelectionActivatesOnFirstHeader(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		deliver func(s *chainsync.State, c ouroboros.ConnectionId)
	}{
		{
			name: "admitted tip",
			deliver: func(s *chainsync.State, c ouroboros.ConnectionId) {
				p := ocommon.NewPoint(10, []byte("h"))
				s.UpdateClientTipWithoutDedup(
					c, p, ochainsync.Tip{Point: p},
				)
			},
		},
		{
			name: "recorded delivery",
			deliver: func(s *chainsync.State, c ouroboros.ConnectionId) {
				s.RecordClientDelivery(c, ocommon.NewPoint(10, []byte("h")))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newTestState(
				t, newTestEventBus(t), chainsync.DefaultConfig(),
			)
			conn := newTestConnId(1)
			require.True(t, s.AddClientConnId(conn))

			require.False(t, s.TrySetClientConnId(conn))
			require.Nil(t, s.GetClientConnId())

			tc.deliver(s, conn)
			active := s.GetClientConnId()
			require.NotNil(t, active, "first header must activate selection")
			require.Equal(t, conn, *active)
		})
	}
}

func TestPendingSelectionIsSupersededOrDropped(t *testing.T) {
	t.Parallel()
	deliver := func(s *chainsync.State, c ouroboros.ConnectionId) {
		p := ocommon.NewPoint(10, []byte("h"))
		s.UpdateClientTipWithoutDedup(c, p, ochainsync.Tip{Point: p})
	}
	setup := func(t *testing.T) (
		*chainsync.State, ouroboros.ConnectionId, ouroboros.ConnectionId,
	) {
		s := newTestState(t, newTestEventBus(t), chainsync.DefaultConfig())
		a, b := newTestConnId(1), newTestConnId(2)
		require.True(t, s.AddClientConnId(a))
		require.True(t, s.AddClientConnId(b))
		require.False(t, s.TrySetClientConnId(a))
		return s, a, b
	}

	t.Run("later decision supersedes", func(t *testing.T) {
		t.Parallel()
		s, a, b := setup(t)
		deliver(s, b)
		require.True(t, s.TrySetClientConnId(b))
		deliver(s, a)
		require.Equal(t, &b, s.GetClientConnId())
	})
	t.Run("refused later decision drops pending", func(t *testing.T) {
		t.Parallel()
		s, a, b := setup(t)
		require.False(t, s.TrySetClientConnId(b))
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
		deliver(s, b)
		require.Equal(t, &b, s.GetClientConnId())
	})
	t.Run("removed client", func(t *testing.T) {
		t.Parallel()
		s, a, _ := setup(t)
		s.RemoveClientConnId(a)
		s.AddClientConnId(a)
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
	})
	t.Run("cleared selection", func(t *testing.T) {
		t.Parallel()
		s, a, _ := setup(t)
		s.ClearClientConnId(a)
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
	})
	t.Run("cleared pending selection", func(t *testing.T) {
		t.Parallel()
		s, a, _ := setup(t)
		s.ClearPendingClientConnId()
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
	})
	t.Run("observability only", func(t *testing.T) {
		t.Parallel()
		s, a, _ := setup(t)
		s.SetClientObservabilityOnly(a, true)
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
	})
	t.Run("demotion drops pending", func(t *testing.T) {
		t.Parallel()
		s, a, _ := setup(t)
		require.True(t, s.SetClientObservabilityOnly(a, true))
		deliver(s, a)
		require.True(t, s.SetClientObservabilityOnly(a, false))
		deliver(s, a)
		require.Nil(t, s.GetClientConnId())
	})
	t.Run("does not displace active", func(t *testing.T) {
		t.Parallel()
		s, a, b := setup(t)
		deliver(s, b)
		s.SetClientConnId(b)
		deliver(s, a)
		require.Equal(t, &b, s.GetClientConnId())
	})
}

// A held decision is the latest chain selection, so the client it names
// replaces the previously selected client on its first header.
func TestPendingSelectionReplacesPreviousActiveOnFirstHeader(t *testing.T) {
	t.Parallel()
	s := newTestState(t, newTestEventBus(t), chainsync.DefaultConfig())
	prev, next := newTestConnId(1), newTestConnId(2)
	require.True(t, s.AddClientConnId(prev))
	require.True(t, s.AddClientConnId(next))
	p := ocommon.NewPoint(10, []byte("h"))
	s.UpdateClientTipWithoutDedup(prev, p, ochainsync.Tip{Point: p})
	require.True(t, s.TrySetClientConnId(prev))

	require.False(t, s.TrySetClientConnId(next))
	require.Equal(t, &prev, s.GetClientConnId())

	s.UpdateClientTipWithoutDedup(next, p, ochainsync.Tip{Point: p})
	require.Equal(t, &next, s.GetClientConnId())
}
