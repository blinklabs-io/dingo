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
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A topology peer that restarts on a new address can dial this node before its
// name resolves there, leaving an inbound-only record. This node's own dial then
// looks the name up fresh, dials the new address from its listening port and
// collides with that connection. The connection is the topology peer's: it must
// move to the topology entry without the failure being charged. Only the exact
// dialed address matches.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestOutboundCollisionAttributesInboundToTopologyPeer(t *testing.T) {
	const (
		name    = "relay.topology.test:3001"
		oldAddr = "44.0.0.1:3001"
		newIP   = "44.0.3.2"
		waiting = "outbound: dial failed while exact inbound peer address is still negotiating, waiting"
	)
	tests := []struct {
		name   string
		remote *net.TCPAddr
		// handled reports whether the inbound arrival event was processed
		// before the dial.
		handled bool
		// duringDial processes the arrival while the dial is in progress,
		// after the name has moved.
		duringDial bool
		// gossip holds the arrival on a gossip record at the remote address.
		gossip  bool
		adopted bool
		charged bool
	}{
		{
			name:    "stray inbound record at the dialed address",
			remote:  &net.TCPAddr{IP: net.ParseIP(newIP), Port: 3001},
			handled: true,
			adopted: true,
		},
		{
			name:   "arrival not yet handled",
			remote: &net.TCPAddr{IP: net.ParseIP(newIP), Port: 3001},
		},
		{
			name:       "arrival handled while dialing",
			remote:     &net.TCPAddr{IP: net.ParseIP(newIP), Port: 3001},
			duringDial: true,
		},
		{
			name:    "another record holds the connection",
			remote:  &net.TCPAddr{IP: net.ParseIP(newIP), Port: 3001},
			handled: true,
			gossip:  true,
			charged: true,
		},
		{
			name:    "same host on another port",
			remote:  &net.TCPAddr{IP: net.ParseIP(newIP), Port: 51000},
			handled: true,
			charged: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dns := usePeerDNS(t)
			// Still the old address when the peer's connection arrives.
			dns.setAddresses("relay.topology.test", net.ParseIP("44.0.0.1"))

			waitingLogged := make(chan struct{})
			logger := slog.New(logHook{
				msg:  waiting,
				once: &sync.Once{},
				fn:   func() { close(waitingLogged) },
			})
			var duringDial func()
			connMgr := connmanager.NewConnectionManager(
				connmanager.ConnectionManagerConfig{
					Logger: slog.New(
						slog.NewJSONHandler(io.Discard, nil),
					),
					OutboundSourcePort: 3001,
					OutboundDialer: func(context.Context, string) (net.Conn, error) {
						if duringDial != nil {
							duringDial()
						}
						return nil, os.NewSyscallError(
							"connect",
							syscall.EADDRNOTAVAIL,
						)
					},
				},
			)
			bus := event.NewEventBus(nil, nil)
			pg := NewPeerGovernor(PeerGovernorConfig{
				Logger:       logger,
				EventBus:     bus,
				PromRegistry: prometheus.NewRegistry(),
				ConnManager:  connMgr,
			})
			pg.mu.Lock()
			pg.ctx = t.Context()
			pg.stopCh = make(chan struct{})
			pg.mu.Unlock()
			seedTopologyPeer(
				pg, name, oldAddr, "local-root-0", PeerSourceTopologyLocalRoot,
			)
			pg.mu.Lock()
			target := pg.peers[0]
			pg.mu.Unlock()

			local := &net.TCPAddr{IP: net.ParseIP("44.0.0.9"), Port: 3001}
			connId := gouroboros_connection.NewConnectionId(local, tc.remote)
			server, _ := newGovernorTestConnectionPair(t, connId)
			require.True(
				t,
				connMgr.AddConnection(server, true, tc.remote.String()),
			)
			arrive := func() {
				pg.handleInboundConnectionEvent(event.Event{
					Type: connmanager.InboundConnectionEventType,
					Data: connmanager.InboundConnectionEvent{
						ConnectionId: connId,
						LocalAddr:    local,
						RemoteAddr:   tc.remote,
						NormalizedRemoteAddr: connmanager.NormalizePeerAddr(
							tc.remote.String(),
						),
						IsDuplex: true,
					},
				})
			}
			if tc.gossip {
				seedTopologyPeer(
					pg, tc.remote.String(), tc.remote.String(),
					"", PeerSourceP2PGossip,
				)
			}
			if tc.duringDial {
				duringDial = arrive
			}
			if tc.handled {
				arrive()
				require.Len(t, pg.GetPeers(), 2)
				require.Equal(t, tc.gossip, pg.IsChainSelectionEligible(connId))
			}
			_, eligibility := bus.Subscribe(PeerEligibilityChangedEventType)
			_, removed := bus.Subscribe(PeerRemovedEventType)
			dns.setAddresses("relay.topology.test", net.ParseIP(newIP))

			done := make(chan struct{})
			go func() {
				defer close(done)
				pg.createOutboundConnection(target, false)
			}()
			t.Cleanup(func() {
				_ = pg.Stop(context.Background())
				testutil.RequireReceive(
					t, done, testutil.AsyncWait, "the dial worker must exit",
				)
				_ = connMgr.Stop(context.Background())
				bus.Close()
			})

			// The worker ends by adopting the connection, waits for the
			// arrival to be handled, or charges the failed dial.
			testutil.WaitForCondition(t, func() bool {
				select {
				case <-done:
					return true
				case <-waitingLogged:
					return true
				default:
				}
				pg.mu.Lock()
				defer pg.mu.Unlock()
				return target.ReconnectCount > 0
			}, testutil.AsyncWait, "the dial must reach an outcome")

			pg.mu.Lock()
			reconnectCount := target.ReconnectCount
			pg.mu.Unlock()
			if tc.charged {
				assert.Positive(t, reconnectCount)
			} else {
				assert.Zero(t, reconnectCount, "the collision must not be charged")
			}
			if tc.duringDial {
				testutil.RequireReceive(
					t, done, testutil.AsyncWait, "the dial worker must exit",
				)
				peers := pg.GetPeers()
				require.Len(t, peers, 1)
				assert.False(t, peers[0].Reconnecting)
				assert.True(t, pg.IsChainSelectionEligible(connId))
				return
			}
			if !tc.adopted {
				pg.mu.Lock()
				defer pg.mu.Unlock()
				assert.Nil(t, target.Connection)
				assert.Empty(t, target.InboundTopologyMatch)
				return
			}

			peers := pg.GetPeers()
			require.Len(t, peers, 1,
				"the inbound-only record for the connection must be removed")
			require.NotNil(t, peers[0].Connection)
			assert.True(t, sameConnectionId(connId, peers[0].Connection.Id))
			assert.EqualValues(t, PeerSourceTopologyLocalRoot, peers[0].Source)
			assert.EqualValues(t, PeerStateWarm, peers[0].State)
			assert.Equal(t, "local-root-0", peers[0].InboundTopologyMatch)
			assert.True(t, peers[0].EverConnected)
			assert.False(t, peers[0].Reconnecting)
			assert.False(t, peers[0].InboundConnectedAt.IsZero())
			assert.True(t, pg.IsChainSelectionEligible(connId))
			evt := testutil.RequireReceive(
				t, eligibility, testutil.AsyncWait, "eligibility change",
			)
			assert.Equal(
				t,
				PeerEligibilityChangedEvent{
					ConnectionId: connId,
					Eligible:     true,
				},
				evt.Data,
			)
			evt = testutil.RequireReceive(
				t, removed, testutil.AsyncWait, "inbound-only record removal",
			)
			removal, ok := evt.Data.(PeerStateChangeEvent)
			require.True(t, ok)
			assert.Equal(t, tc.remote.String(), removal.Address)
		})
	}
}
