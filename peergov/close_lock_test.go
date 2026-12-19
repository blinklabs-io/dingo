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

package peergov

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// closeObservation tracks a real connection's protocol callback during Close.
type closeObservation struct {
	underLock      atomic.Bool
	beganShutdown  chan struct{}
	callbackDone   chan struct{}
	finishCallback func()
}

func registerCloseLockConnection(
	t *testing.T,
	pg *PeerGovernor,
	id ouroboros.ConnectionId,
) *closeObservation {
	t.Helper()
	callbackRunning := make(chan struct{})
	allowReturn := make(chan struct{})
	obs := &closeObservation{
		beganShutdown:  make(chan struct{}),
		callbackDone:   make(chan struct{}),
		finishCallback: sync.OnceFunc(func() { close(allowReturn) }),
	}
	muxerDone := make(chan (<-chan bool), 1)
	cfg, err := blockfetch.NewConfig(blockfetch.WithRequestRangeFunc(func(
		ctx blockfetch.CallbackContext, _, _ pcommon.Point,
	) error {
		defer close(obs.callbackDone)
		close(callbackRunning)
		done := <-muxerDone
		select {
		case <-done:
		case <-allowReturn:
			return nil
		}
		// This pass is the only user of pg.mu before shutdown. On the
		// broken path, report its lock ownership without deadlocking the
		// fixture. On the good path, run the actual governor callback.
		if !pg.mu.TryLock() {
			obs.underLock.Store(true)
			close(obs.beganShutdown)
			return nil
		}
		pg.mu.Unlock()
		pg.UpdatePeerChainSyncObservation(ctx.ConnectionId, 1, 0)
		close(obs.beganShutdown)
		<-allowReturn
		return nil
	}))
	require.NoError(t, err)

	conn, peer := newGovernorTestConnectionPair(
		t, id, ouroboros.WithBlockFetchConfig(cfg),
	)
	muxerDone <- conn.Muxer().DoneChan()
	cm := connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		Logger:   pg.config.Logger,
		EventBus: pg.config.EventBus,
	})
	pg.config.ConnManager = cm
	t.Cleanup(func() { _ = cm.Stop(context.Background()) })
	t.Cleanup(obs.finishCallback)
	require.True(t, cm.AddConnection(conn, false, id.RemoteAddr.String()))

	go func() {
		_, _ = peer.BlockFetch().Client.GetBlock(
			pcommon.NewPoint(1, make([]byte, 32)),
		)
	}()
	testutil.RequireReceive(t, callbackRunning, 5*time.Second,
		"the real BlockFetch callback must start before the pass")
	return obs
}

func closeLockConnId(n int) ouroboros.ConnectionId {
	return gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 7000 + n},
		&net.TCPAddr{IP: net.ParseIP("44.0.1.1"), Port: 3001 + n},
	)
}

// A governor pass that drops a peer's connection must call Close with p.mu
// released: Close may wait for the connection's running callbacks, and a
// chain-sync or keep-alive callback takes p.mu. Each case drives one pass
// that closes a connection and requires it to finish, the connection to have
// been closed, and the callback to have run.
func TestGovernorPassesCloseConnectionsOutsideLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// setup returns the governor, the id of the connection the pass
		// closes, and the pass.
		setup func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func())
	}{
		{
			name: "gossip churn demotes a hot peer",
			setup: func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func()) {
				pg := NewPeerGovernor(PeerGovernorConfig{
					Logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
					EventBus:           newMockEventBus(),
					GossipChurnPercent: 1.0,
					MinScoreThreshold:  0.3,
				})
				id := closeLockConnId(1)
				pg.peers = []*Peer{
					{
						Address:          "44.0.1.1:3002",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateHot,
						PerformanceScore: 0.2,
						Connection:       &PeerConnection{Id: id, IsClient: true},
					},
					{
						Address:          "44.0.1.2:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateHot,
						PerformanceScore: 0.9,
						Connection:       &PeerConnection{Id: closeLockConnId(2), IsClient: true},
					},
					{
						Address:          "44.0.1.3:3001",
						Source:           PeerSourceP2PLedger,
						State:            PeerStateWarm,
						PerformanceScore: 0.5,
						Connection:       &PeerConnection{Id: closeLockConnId(3), IsClient: true},
					},
				}
				return pg, id, pg.gossipChurn
			},
		},
		{
			name: "reconcile closes a bootstrap peer after bootstrap exit",
			setup: func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func()) {
				noRecovery := false
				pg := NewPeerGovernor(PeerGovernorConfig{
					Logger:                slog.New(slog.NewJSONHandler(io.Discard, nil)),
					EventBus:              newMockEventBus(),
					DisableOutbound:       true,
					AutoBootstrapRecovery: &noRecovery,
				})
				id := closeLockConnId(4)
				pg.bootstrapExited = true
				pg.peers = []*Peer{
					{
						Address:    "44.0.1.4:3001",
						Source:     PeerSourceTopologyBootstrapPeer,
						State:      PeerStateCold,
						Connection: &PeerConnection{Id: id, IsClient: true},
					},
				}
				return pg, id, func() { pg.reconcile(context.Background()) }
			},
		},
		{
			name: "reconcile removes a hot peer over the active target",
			setup: func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func()) {
				pg := NewPeerGovernor(PeerGovernorConfig{
					Logger:                    slog.New(slog.NewJSONHandler(io.Discard, nil)),
					EventBus:                  newMockEventBus(),
					DisableOutbound:           true,
					TargetNumberOfActivePeers: 1,
				})
				id := closeLockConnId(5)
				pg.peers = []*Peer{
					{
						Address:          "44.0.1.5:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateHot,
						PerformanceScore: 0.1,
						LastActivity:     time.Now(),
						Connection:       &PeerConnection{Id: id, IsClient: true},
					},
					{
						Address:          "44.0.1.6:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateHot,
						PerformanceScore: 0.9,
						LastActivity:     time.Now(),
						Connection:       &PeerConnection{Id: closeLockConnId(6), IsClient: true},
					},
				}
				return pg, id, func() { pg.reconcile(context.Background()) }
			},
		},
		{
			name: "reconcile demotes a warm peer over the established target",
			setup: func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func()) {
				pg := NewPeerGovernor(PeerGovernorConfig{
					Logger:                         slog.New(slog.NewJSONHandler(io.Discard, nil)),
					EventBus:                       newMockEventBus(),
					DisableOutbound:                true,
					MinHotPeers:                    1,
					TargetNumberOfEstablishedPeers: 1,
				})
				id := closeLockConnId(8)
				// The hot peer meets MinHotPeers, so reconcile promotes
				// neither warm peer before the established limit runs.
				pg.peers = []*Peer{
					{
						Address:          "44.0.1.10:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateHot,
						PerformanceScore: 0.9,
						LastActivity:     time.Now(),
						Connection:       &PeerConnection{Id: closeLockConnId(10), IsClient: true},
					},
					{
						Address:          "44.0.1.8:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateWarm,
						PerformanceScore: 0.1,
						LastActivity:     time.Now(),
						Connection:       &PeerConnection{Id: id, IsClient: true},
					},
					{
						Address:          "44.0.1.9:3001",
						Source:           PeerSourceP2PGossip,
						State:            PeerStateWarm,
						PerformanceScore: 0.9,
						LastActivity:     time.Now(),
						Connection:       &PeerConnection{Id: closeLockConnId(9), IsClient: true},
					},
				}
				return pg, id, func() { pg.reconcile(context.Background()) }
			},
		},
		{
			name: "topology reload removes a local root",
			setup: func(t *testing.T) (*PeerGovernor, ouroboros.ConnectionId, func()) {
				pg := NewPeerGovernor(PeerGovernorConfig{
					Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
					EventBus: newMockEventBus(),
				})
				id := closeLockConnId(7)
				pg.peers = []*Peer{
					{
						Address:    "44.0.1.7:3001",
						Source:     PeerSourceTopologyLocalRoot,
						State:      PeerStateHot,
						Connection: &PeerConnection{Id: id, IsClient: true},
					},
				}
				return pg, id, func() {
					pg.LoadTopologyConfig(&topology.TopologyConfig{})
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				pg, id, pass := tc.setup(t)
				bus := pg.config.EventBus
				t.Cleanup(bus.Close)
				_, events := bus.Subscribe(connmanager.ConnectionClosedEventType)
				conn := registerCloseLockConnection(t, pg, id)

				passDone := make(chan struct{})
				go func() {
					defer close(passDone)
					pass()
				}()
				testutil.RequireReceive(t, conn.beganShutdown, time.Second,
					"the pass must close the managed connection")
				require.False(t, conn.underLock.Load(), "Close ran with pg.mu held")

				// The callback has acquired pg.mu and now deliberately
				// waits. The real Close must still be joining it.
				synctest.Wait()
				select {
				case <-passDone:
					t.Fatal("the pass returned before the connection callback finished")
				default:
				}
				conn.finishCallback()
				testutil.RequireReceive(t, passDone, 10*time.Second,
					"the pass must finish once the callback returns")
				testutil.RequireReceive(t, conn.callbackDone, time.Second,
					"Close must join the connection callback")
				evt := testutil.RequireReceive(t, events, time.Second,
					"the connection manager must publish closure")
				data, ok := evt.Data.(connmanager.ConnectionClosedEvent)
				require.True(t, ok)
				require.True(t, sameConnectionId(data.ConnectionId, id))

				pg.mu.Lock()
				defer pg.mu.Unlock()
				idx := pg.peerIndexByConnId(id)
				require.Equal(t, -1, idx, "a peer still holds the closed connection")
			})
		})
	}
}

// The inbound arrival that replaces a peer's client-capable connection must
// close the replaced connection with p.mu released, as the governor passes
// above do: its running callbacks may take p.mu.
func TestHandleInboundConnection_ClosesReplacedConnectionOutsideLock(
	t *testing.T,
) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		pg := NewPeerGovernor(PeerGovernorConfig{
			Logger:   slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EventBus: newMockEventBus(),
		})
		bus := pg.config.EventBus
		t.Cleanup(bus.Close)
		_, events := bus.Subscribe(connmanager.ConnectionClosedEventType)
		outboundId := closeLockConnId(11)
		peerAddr := outboundId.RemoteAddr.String()
		normalized := connmanager.NormalizePeerAddr(peerAddr)
		seedTopologyPeer(
			pg, peerAddr, normalized, "group-0", PeerSourceTopologyLocalRoot,
		)
		pg.peers[0].Connection = &PeerConnection{Id: outboundId, IsClient: true}
		obs := registerCloseLockConnection(t, pg, outboundId)

		inboundId := gouroboros_connection.NewConnectionId(
			&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
			outboundId.RemoteAddr,
		)
		inbound, _ := newGovernorTestConnectionPair(t, inboundId)
		require.True(t, pg.config.ConnManager.AddConnection(
			inbound, true, peerAddr,
		))

		passDone := make(chan struct{})
		go func() {
			defer close(passDone)
			pg.handleInboundConnectionEvent(event.Event{
				Type: connmanager.InboundConnectionEventType,
				Data: connmanager.InboundConnectionEvent{
					ConnectionId:         inboundId,
					LocalAddr:            inboundId.LocalAddr,
					RemoteAddr:           inboundId.RemoteAddr,
					NormalizedRemoteAddr: normalized,
					IsDuplex:             true,
				},
			})
		}()
		testutil.RequireReceive(t, obs.beganShutdown, time.Second,
			"the arrival must close the replaced connection")
		require.False(t, obs.underLock.Load(), "Close ran with pg.mu held")

		synctest.Wait()
		select {
		case <-passDone:
			t.Fatal("the handler returned before the connection callback finished")
		default:
		}
		obs.finishCallback()
		testutil.RequireReceive(t, passDone, 10*time.Second,
			"the handler must finish once the callback returns")
		testutil.RequireReceive(t, obs.callbackDone, time.Second,
			"Close must join the connection callback")
		evt := testutil.RequireReceive(t, events, time.Second,
			"the connection manager must publish closure")
		data, ok := evt.Data.(connmanager.ConnectionClosedEvent)
		require.True(t, ok)
		require.True(t, sameConnectionId(data.ConnectionId, outboundId))

		pg.mu.Lock()
		defer pg.mu.Unlock()
		require.Equal(t, -1, pg.peerIndexByConnId(outboundId))
		require.Equal(t, 0, pg.peerIndexByConnId(inboundId))
	})
}
