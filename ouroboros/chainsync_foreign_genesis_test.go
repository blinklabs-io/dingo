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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	dchainsync "github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/peergov"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A header (observer or ingress) whose verification proves a different Byron genesis
// holds the peer out of peer governance before the connection is recycled, so
// the close is not redialed. Every other verification failure only recycles.
// The recycle is carried through the connection manager, and the peer is
// turned away when it connects again only if it was denied. The peer here
// arrives inbound, which is never redialed; the outbound close accounting is
// covered in peergov (TestDenyDifferentChainPeerStopsRedial).
func TestChainsyncForeignGenesisDeniesPeer(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		err    error
		denied bool
	}{
		{
			name: "foreign genesis",
			err: fmt.Errorf(
				"verify header: %w",
				ledger.ErrByronGenesisMismatch,
			),
			denied: true,
		},
		{
			name:   "generic verification failure",
			err:    errors.New("invalid VRF proof"),
			denied: false,
		},
	} {
		for _, ingress := range []bool{false, true} {
			name := tc.name + "/observer"
			if ingress {
				name = tc.name + "/ingress"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				runForeignGenesisCase(t, tc.err, tc.denied, ingress)
			})
		}
	}
}

func runForeignGenesisCase(
	t *testing.T,
	verifyErr error,
	denied bool,
	ingress bool,
) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	_, recycleCh := bus.Subscribe(
		ledger.ConnectionRecycleRequestedEventType,
	)
	connManager := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{
			EventBus: bus,
			Logger:   logger,
		},
	)
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()
		_ = connManager.Stop(stopCtx)
	})
	netConn := newChainsyncResyncTestConnection(t, "10.0.0.1:3001")
	conn := netConn.Id()
	remote := conn.RemoteAddr.String()
	require.True(t, connManager.AddConnection(netConn, false, remote))
	peerGov := peergov.NewPeerGovernor(peergov.PeerGovernorConfig{
		Logger:      logger,
		EventBus:    bus,
		ConnManager: connManager,
	})
	require.NoError(t, peerGov.Start(t.Context()))
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(
			context.Background(), 5*time.Second,
		)
		defer cancel()
		_ = peerGov.Stop(stopCtx)
	})
	bus.Publish(
		connmanager.InboundConnectionEventType,
		event.NewEvent(
			connmanager.InboundConnectionEventType,
			connmanager.InboundConnectionEvent{
				ConnectionId: conn,
				LocalAddr:    conn.LocalAddr,
				RemoteAddr:   conn.RemoteAddr,
			},
		),
	)
	require.Eventually(t, func() bool {
		for _, p := range peerGov.GetPeers() {
			if p.Connection != nil && p.Connection.Id == conn {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond,
		"the peer must be known to peer governance")

	state := dchainsync.NewStateWithConfig(
		bus, nil, dchainsync.DefaultConfig(),
	)
	require.True(t, state.AddClientConnId(conn))
	o := newOuroboros(OuroborosConfig{
		EventBus: bus,
		Logger:   logger,
		ChainsyncIngressEligible: func(ouroboros.ConnectionId) bool {
			return ingress
		},
		ChainsyncApplyEligible: func(ouroboros.ConnectionId) bool {
			return ingress
		},
	})
	o.chainsyncState = state
	o.peerGov = peerGov
	testHeaderCrypto(o).shouldVerify = func(ocommon.Point) bool {
		return true
	}
	testHeaderCrypto(o).verify = func(
		ouroboros.ConnectionId, gledger.BlockHeader,
	) (uint64, error) {
		return 0, verifyErr
	}
	o.config.ChainsyncRecordDeliveredPeerTip = func(
		chainselection.PeerTipUpdateEvent,
	) {
	}
	header := newTestBlockHeader(100, 1, 0xaa)
	require.NoError(t, o.chainsyncClientRollForwardAt(
		ochainsync.CallbackContext{ConnectionId: conn},
		0,
		header,
		ochainsync.Tip{
			Point:       ocommon.NewPoint(1_000_000, []byte("far")),
			BlockNumber: 1_000_000,
		},
		time.Now(),
	))

	recycleEvt := testutil.RequireReceive(
		t,
		recycleCh,
		time.Second,
		"a definite verification failure must request recycling",
	)
	// The close handler reads the denial once when the recycle's
	// close arrives, so it must already hold here.
	require.Equal(t, denied, peerGov.IsDenied(remote))

	// Hand the request to the connection manager as the node does
	// (subscribeLedgerConnectionRecycleTranslation), so the connection
	// closes and peer governance handles the close.
	recycle, ok := recycleEvt.Data.(ledger.ConnectionRecycleRequestedEvent)
	require.True(t, ok)
	require.Equal(t, conn, recycle.ConnectionId)
	_, done := connManager.GetConnectionWithDone(conn)
	require.NotNil(t, done)
	connManager.HandleConnectionRecycleRequestedEvent(event.NewEvent(
		connmanager.ConnectionRecycleRequestedEventType,
		connmanager.ConnectionRecycleRequestedEvent{
			ConnectionId: recycle.ConnectionId,
			Reason:       recycle.Reason,
		},
	))
	testutil.RequireReceive(
		t, done, 5*time.Second, "the recycled connection must close",
	)
	testutil.WaitForCondition(
		t,
		func() bool { return connManager.GetConnectionById(conn) == nil },
		testutil.AsyncWait,
		"the recycled connection must be removed",
	)
	testutil.WaitForCondition(
		t,
		func() bool { return foreignGenesisPeerClosed(peerGov, remote) },
		testutil.AsyncWait,
		"peer governance must hold the peer cold without a connection",
	)
	require.Equal(t, denied, peerGov.IsDenied(remote),
		"the close must not change the denial")

	// The peer comes back from the same address. A denied peer is turned
	// away and stays disconnected; any other peer is admitted again.
	again := newChainsyncResyncTestConnection(t, remote)
	require.True(t, connManager.AddConnection(again, false, remote))
	_, againDone := connManager.GetConnectionWithDone(again.Id())
	require.NotNil(t, againDone)
	bus.Publish(
		connmanager.InboundConnectionEventType,
		event.NewEvent(
			connmanager.InboundConnectionEventType,
			connmanager.InboundConnectionEvent{
				ConnectionId: again.Id(),
				LocalAddr:    again.Id().LocalAddr,
				RemoteAddr:   again.Id().RemoteAddr,
			},
		),
	)
	if denied {
		testutil.RequireReceive(
			t, againDone, 5*time.Second,
			"a denied peer's new connection must be closed",
		)
		require.True(t, foreignGenesisPeerClosed(peerGov, remote),
			"a denied peer must stay disconnected and cold")
		return
	}
	testutil.WaitForCondition(
		t,
		func() bool {
			for _, p := range peerGov.GetPeers() {
				if p.Address == remote && p.Connection != nil {
					return true
				}
			}
			return false
		},
		testutil.AsyncWait,
		"a peer that is not denied must be admitted again",
	)
}

// foreignGenesisPeerClosed reports whether peer governance knows the peer at
// address, holds it cold, and holds no connection for it.
func foreignGenesisPeerClosed(
	peerGov *peergov.PeerGovernor,
	address string,
) bool {
	for _, p := range peerGov.GetPeers() {
		if p.Address == address {
			return p.Connection == nil && p.State == peergov.PeerStateCold
		}
	}
	return false
}
