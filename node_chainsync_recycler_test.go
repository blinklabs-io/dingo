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
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/chainsyncrecycler"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRecyclerComponentsTestNode builds the minimal node the recycler component
// provider reads, without starting anything.
func newRecyclerComponentsTestNode(t *testing.T) *Node {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Stop)
	return &Node{
		config: Config{
			logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
		// The provider only hands the pointer to the recycler, so an empty
		// LedgerState is enough here -- no database fixture required.
		ledgerState: &ledger.LedgerState{},
		chainsyncState: chainsync.NewStateWithConfig(
			bus,
			nil,
			chainsync.Config{MaxClients: 1, StallTimeout: time.Minute},
		),
		eventBus: bus,
	}
}

func TestRecyclerComponentsProvidesLiveComponents(t *testing.T) {
	t.Parallel()

	n := newRecyclerComponentsTestNode(t)
	n.chainSelector = chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{},
	)
	provider := n.recyclerComponents()

	called := false
	ok := provider.WithLiveComponents(
		func(live chainsyncrecycler.LiveComponents) {
			called = true
			assert.NotNil(t, live.Ledger)
			assert.NotNil(t, live.ChainsyncState)
			assert.NotNil(t, live.ChainSelector)
			// The lifecycle lock must be held for the whole callback so a live
			// restore/truncate cannot swap the components mid-tick.
			assert.False(
				t,
				n.liveLifecycleMu.TryLock(),
				"liveLifecycleMu must be held while the callback runs",
			)
		},
	)
	assert.True(t, ok)
	assert.True(t, called)
	assert.True(
		t,
		n.liveLifecycleMu.TryLock(),
		"liveLifecycleMu must be released once the callback returns",
	)
	n.liveLifecycleMu.Unlock()
}

func TestRecyclerComponentsLeavesChainSelectorNilWhenUnset(t *testing.T) {
	t.Parallel()

	n := newRecyclerComponentsTestNode(t)
	provider := n.recyclerComponents()

	ok := provider.WithLiveComponents(
		func(live chainsyncrecycler.LiveComponents) {
			// A typed-nil *ChainSelector stored in the interface would make this
			// non-nil and defeat every nil check in the recycler.
			assert.Nil(t, live.ChainSelector)
		},
	)
	assert.True(t, ok)
}

func TestChainsyncObservePeerTipStagesUntilAdmission(
	t *testing.T,
) {
	t.Parallel()

	selector := chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{
			GenesisMode:   true,
			SecurityParam: 10,
		},
	)
	n := &Node{chainSelector: selector}
	connId := newNodeTestConnId(1)
	point := ocommon.NewPoint(42, []byte("genesis-frontier"))
	tip := ochainsync.Tip{Point: point, BlockNumber: 7}

	update := chainselection.PeerTipUpdateEvent{
		ConnectionId: connId,
		AdmissionID:  1,
		Tip:          tip,
		ObservedTip:  tip,
	}
	require.Equal(t, chainselection.PeerTipUpdateAccepted, n.chainsyncObservePeerTip(update))
	peerTip := selector.GetPeerTip(connId)
	require.Nil(t, peerTip)
	admissionCtx, cancelAdmission := context.WithTimeout(t.Context(), time.Second)
	defer cancelAdmission()
	require.NoError(t, selector.AwaitEagernessLimit(admissionCtx, connId, tip.BlockNumber, nil))

	n.chainsyncResolvePeerTip(update, true)
	peerTip = selector.GetPeerTip(connId)
	require.NotNil(t, peerTip)
	require.Equal(t, point, peerTip.ObservedTip.Point)

	origin := ocommon.NewPointOrigin()
	require.True(t, n.chainsyncObservePeerRollback(
		chainselection.PeerRollbackEvent{
			ConnectionId: connId,
			Point:        origin,
			Tip:          tip,
		},
	))
	peerTip = selector.GetPeerTip(connId)
	require.NotNil(t, peerTip)
	require.Equal(t, origin, peerTip.ObservedTip.Point)
}

func TestChainsyncObservePeerTipRejectsAtAdmissionCapacity(t *testing.T) {
	t.Parallel()

	selector := chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{MaxTrackedPeers: 1},
	)
	n := &Node{chainSelector: selector}
	update := func(
		connNum uint,
		admissionID uint64,
	) chainselection.PeerTipUpdateEvent {
		point := ocommon.NewPoint(42, []byte("capacity-frontier"))
		tip := ochainsync.Tip{Point: point, BlockNumber: 7}
		return chainselection.PeerTipUpdateEvent{
			ConnectionId: newNodeTestConnId(connNum),
			AdmissionID:  admissionID,
			Tip:          tip,
			ObservedTip:  tip,
		}
	}

	first := update(1, 1)
	second := update(2, 2)
	require.Equal(t, chainselection.PeerTipUpdateAccepted, n.chainsyncObservePeerTip(first))
	assert.Equal(t, chainselection.PeerTipUpdateRejected, n.chainsyncObservePeerTip(second))
	assert.Nil(t, selector.GetPeerTip(second.ConnectionId))
}

func TestRecyclerComponentsSkipsWhenLifecycleOpHoldsLock(t *testing.T) {
	t.Parallel()

	n := newRecyclerComponentsTestNode(t)
	provider := n.recyclerComponents()

	n.liveLifecycleMu.Lock()
	t.Cleanup(n.liveLifecycleMu.Unlock)

	called := false
	ok := provider.WithLiveComponents(func(chainsyncrecycler.LiveComponents) {
		called = true
	})
	assert.False(t, ok, "a contended lifecycle lock must skip the tick")
	assert.False(t, called)
}

// lookupHeader is a block header that only names its parent, which is all the
// observed header history reads.
type lookupHeader struct {
	gledger.BlockHeader
	prevHash lcommon.Blake2b256
}

func (h lookupHeader) PrevHash() lcommon.Blake2b256 { return h.prevHash }

func (h lookupHeader) Cbor() []byte { return nil }

// While a node syncs, the header verification of every peer looks ancestors up
// through the lifecycle lock thousands of times per second. A user of the lock
// must not take another user for a restore or truncate in progress: a refused
// lookup reports a retained header absent, which drops the peer's next header
// and with it the queue behind it.
func TestLifecycleLockUsersDoNotRefuseEachOther(t *testing.T) {
	t.Parallel()

	active, next := newNodeTestConnId(3001), newNodeTestConnId(3002)
	point := ocommon.NewPoint(100, []byte("retained header"))
	newNode := func(t *testing.T) *Node {
		t.Helper()
		n := newRecyclerComponentsTestNode(t)
		n.config.cfg = &internalconfig.Config{}
		n.chainsyncState = chainsync.NewStateWithConfig(
			nil, nil, chainsync.DefaultConfig(),
		)
		for _, connId := range []ouroboros.ConnectionId{active, next} {
			require.True(t, n.chainsyncState.AddClientConnId(connId))
			n.chainsyncState.UpdateClientTipWithoutDedup(
				connId, point, ochainsync.Tip{Point: point},
			)
		}
		require.True(t, n.chainsyncState.TrySetClientConnId(active))
		return n
	}
	for name, use := range map[string]func(*testing.T, *Node){
		"header lookup": func(t *testing.T, n *Node) {
			_, _, found := n.ledgerStateConfig().PeerHeaderLookupFunc(
				active, point.Hash,
			)
			assert.True(t, found, "a retained header must be found")
		},
		"active connection": func(t *testing.T, n *Node) {
			got := n.ledgerStateConfig().GetActiveConnectionFunc()
			require.NotNil(t, got)
			assert.Equal(t, active, *got)
		},
		"chain switch": func(t *testing.T, n *Node) {
			n.handleChainSwitchEvent(event.NewEvent(
				chainselection.ChainSwitchEventType,
				chainselection.ChainSwitchEvent{
					PreviousConnectionId: active,
					NewConnectionId:      next,
				},
			))
			got := n.chainsyncState.GetClientConnId()
			require.NotNil(t, got)
			assert.Equal(t, next, *got, "the switch must not be lost")
		},
		"stall recycler": func(t *testing.T, n *Node) {
			assert.True(t, n.recyclerComponents().WithLiveComponents(
				func(chainsyncrecycler.LiveComponents) {},
			), "the tick must not be skipped")
		},
		"readiness probe": func(t *testing.T, n *Node) {
			n.db = newReadinessTestDB(t)
			assert.NoError(t, n.DatabaseReady())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			n := newNode(t)
			n.chainsyncState.RecordObservedHeader(chainsync.ObservedHeader{
				ConnectionId: active,
				Point:        point,
				BlockHeader: lookupHeader{
					prevHash: lcommon.NewBlake2b256([]byte("parent")),
				},
			})
			require.True(t, n.withLiveChainsyncState(
				func(*chainsync.State) { use(t, n) },
			))
		})
	}
}

func TestRecyclerComponentsSkipsWhenStorageIsMidReinitialization(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		prepare func(n *Node)
	}{
		{
			name:    "nil ledger state",
			prepare: func(n *Node) { n.ledgerState = nil },
		},
		{
			name:    "nil chainsync state",
			prepare: func(n *Node) { n.chainsyncState = nil },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			n := newRecyclerComponentsTestNode(t)
			tc.prepare(n)
			provider := n.recyclerComponents()

			called := false
			ok := provider.WithLiveComponents(
				func(chainsyncrecycler.LiveComponents) { called = true },
			)
			assert.False(t, ok)
			assert.False(t, called)
			assert.True(
				t,
				n.liveLifecycleMu.TryLock(),
				"a skipped tick must still release the lifecycle lock",
			)
			n.liveLifecycleMu.Unlock()
		})
	}
}

func TestRecyclerComponentsReleasesLockOnPanic(t *testing.T) {
	t.Parallel()

	n := newRecyclerComponentsTestNode(t)
	provider := n.recyclerComponents()

	require.Panics(t, func() {
		provider.WithLiveComponents(func(chainsyncrecycler.LiveComponents) {
			panic("boom")
		})
	})
	assert.True(
		t,
		n.liveLifecycleMu.TryLock(),
		"a panicking tick must not leak the lifecycle lock",
	)
	n.liveLifecycleMu.Unlock()
}

// TestRecyclerComponentsIgnoresSnapshotMu pins the boundary between the two
// node locks: Snapshot no longer holds liveLifecycleMu, so a snapshot in
// progress must not stop the recycler from ticking.
func TestRecyclerComponentsIgnoresSnapshotMu(t *testing.T) {
	t.Parallel()

	n := newRecyclerComponentsTestNode(t)
	provider := n.recyclerComponents()

	n.snapshotMu.Lock()
	t.Cleanup(n.snapshotMu.Unlock)

	called := false
	ok := provider.WithLiveComponents(func(chainsyncrecycler.LiveComponents) {
		called = true
	})
	assert.True(t, ok, "only liveLifecycleMu may skip a tick")
	assert.True(t, called)
}

// blockingComponents holds a tick inside WithLiveComponents until released, so
// shutdown ordering can be asserted without sleeping.
type blockingComponents struct {
	entered chan struct{}
	release chan struct{}
}

func (b *blockingComponents) WithLiveComponents(
	func(chainsyncrecycler.LiveComponents),
) bool {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return false
}

func TestStopWaitsForChainsyncStallRecycler(t *testing.T) {
	t.Parallel()

	phaseStarted := make(chan struct{}, 1)
	blocking := &blockingComponents{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	n := &Node{
		config: Config{
			logger: slog.New(nodeTestLogSignalHandler{
				message: "shutdown phase 1: stopping new work",
				seen:    phaseStarted,
			}),
			// No shutdown timeout is set: Config.cfg is nil here, so
			// configuredShutdownTimeout falls back to its 30s default and any
			// value set on the struct field would be inert. The test's own
			// RequireReceive bounds are what fail it if Stop never returns.
		},
	}
	n.chainsyncStallRecycler = chainsyncrecycler.New(chainsyncrecycler.Config{
		Components:   blocking,
		EventBus:     event.NewEventBus(nil, nil),
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		StallTimeout: time.Minute,
		Interval:     time.Millisecond,
		Grace:        time.Second,
		Cooldown:     time.Minute,
	})
	require.NoError(t, n.chainsyncStallRecycler.Start(t.Context()))
	testutil.RequireReceive(
		t,
		blocking.entered,
		2*time.Second,
		"recycler tick should be in flight",
	)

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- n.Stop()
	}()

	// Once phase 1 starts, Stop must still be waiting on the in-flight tick.
	testutil.RequireReceive(
		t,
		phaseStarted,
		2*time.Second,
		"shutdown phase 1 start",
	)
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before recycler exited: %v", err)
	default:
	}

	close(blocking.release)
	require.NoError(
		t,
		testutil.RequireReceive(t, stopDone, 2*time.Second, "node Stop"),
	)
}

func TestChainsyncAwaitEagernessDelegatesToChainSelector(t *testing.T) {
	t.Parallel()

	n := &Node{}
	require.NoError(
		t,
		n.chainsyncAwaitEagerness(t.Context(), newNodeTestConnId(1), 99, nil),
		"without a chain selector no limit applies",
	)

	n.chainSelector = chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{
			GenesisMode:   true,
			SecurityParam: 5,
		},
	)
	tipAt := func(prefix string, block uint64) ochainsync.Tip {
		return ochainsync.Tip{
			Point: ocommon.NewPoint(
				block*100,
				[]byte(fmt.Sprintf("%s%d", prefix, block)),
			),
			BlockNumber: block,
		}
	}
	a := newNodeTestConnId(1)
	b := newNodeTestConnId(2)
	for block := uint64(1); block <= 20; block++ {
		n.chainSelector.UpdatePeerTip(a, tipAt("c", block), nil)
	}
	for block := uint64(1); block <= 12; block++ {
		n.chainSelector.UpdatePeerTip(b, tipAt("c", block), nil)
	}
	n.chainSelector.SetLocalTip(tipAt("c", 10))

	require.NoError(
		t,
		n.chainsyncAwaitEagerness(t.Context(), a, 17, nil),
		"a header within k of the shared point is admitted",
	)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(
		t,
		n.chainsyncAwaitEagerness(ctx, a, 18, nil),
		context.Canceled,
		"a header past the limit waits and honors cancellation",
	)
}

// The Limit on Eagerness gates a header on a limit that must already include
// that header's tip, and it treats a peer the selector does not track as one
// it declined. So while the cap is active (Genesis mode), the tip and rollback
// hooks must observe synchronously even with corroboration disabled;
// otherwise a new peer's first headers pass before its asynchronous tip event
// registers it. The rollback hook is synchronous in Praos mode too, so it stays
// ordered before the roll-forwards staged after it.
func TestChainsyncObserveHooksAreSynchronousInGenesisModeWithoutCorroboration(
	t *testing.T,
) {
	t.Parallel()
	for _, genesis := range []bool{true, false} {
		n := &Node{}
		n.chainSelector = chainselection.NewChainSelector(
			chainselection.ChainSelectorConfig{
				GenesisMode:   genesis,
				SecurityParam: 5,
			},
		)
		conn := newNodeTestConnId(1)
		tip := ochainsync.Tip{
			Point:       ocommon.NewPoint(100, []byte("h1")),
			BlockNumber: 1,
		}
		disposition := n.chainsyncObservePeerTip(
			chainselection.PeerTipUpdateEvent{
				ConnectionId: conn,
				Tip:          tip,
				ObservedTip:  tip,
			},
		)
		rolledBack := n.chainsyncObservePeerRollback(
			chainselection.PeerRollbackEvent{
				ConnectionId: conn,
				Point:        tip.Point,
				Tip:          tip,
			},
		)
		assert.True(t, rolledBack, "rollback observation must be synchronous")
		if !genesis {
			assert.Equal(t, chainselection.PeerTipUpdateUnhandled, disposition,
				"Praos mode keeps the async path for an unadmitted tip")
			assert.Equal(t, 1, n.chainSelector.PeerCount(),
				"the rollback registers the peer")
			continue
		}
		assert.Equal(t, chainselection.PeerTipUpdateAccepted, disposition)
		assert.Equal(t, 1, n.chainSelector.PeerCount(),
			"the peer must be tracked before the eagerness wait")
	}
}

func TestChainsyncObservePeerTipReportsSelectorRejection(t *testing.T) {
	t.Parallel()
	selector := chainselection.NewChainSelector(
		chainselection.ChainSelectorConfig{
			GenesisMode:     true,
			SecurityParam:   5,
			MaxTrackedPeers: 1,
		},
	)
	n := &Node{chainSelector: selector}
	update := func(connId ouroboros.ConnectionId) chainselection.PeerTipUpdateEvent {
		tip := ochainsync.Tip{
			Point:       ocommon.NewPoint(100, []byte(connId.String())),
			BlockNumber: 1,
		}
		return chainselection.PeerTipUpdateEvent{
			ConnectionId: connId,
			Tip:          tip,
			ObservedTip:  tip,
		}
	}

	first := update(newNodeTestConnId(1))
	second := update(newNodeTestConnId(2))
	require.Equal(t,
		chainselection.PeerTipUpdateAccepted,
		n.chainsyncObservePeerTip(first),
	)
	assert.Equal(t,
		chainselection.PeerTipUpdateRejected,
		n.chainsyncObservePeerTip(second),
	)
	assert.Nil(t, selector.GetPeerTip(second.ConnectionId))
}
