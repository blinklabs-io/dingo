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
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mutualDialNode is one end of a pair of nodes that list each other as
// local roots. Dials leave through a counting dialer that always fails, so a
// dial is observable without a network.
type mutualDialNode struct {
	pg      *PeerGovernor
	connMgr *connmanager.ConnectionManager
	dials   atomic.Int32
	// local is this node's listening address and remote the peer's, as the
	// peer's dial to this node reports them.
	local, remote *net.TCPAddr
	// dialPort is the local port of this node's own dials.
	dialPort   int
	serverConn *ouroboros.Connection
}

// newMutualDialNode builds a governor with the peer as a local root.
// sourcePort is the connection manager's OutboundSourcePort: nonzero means
// the node dials from its listening port.
func newMutualDialNode(
	t *testing.T,
	sourcePort uint,
	local, remote *net.TCPAddr,
) *mutualDialNode {
	t.Helper()
	n := &mutualDialNode{local: local, remote: remote, dialPort: int(sourcePort)}
	if sourcePort == 0 {
		n.dialPort = mutualDialEphemeralPort
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	n.connMgr = connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{
			Logger:             logger,
			OutboundSourcePort: sourcePort,
			OutboundDialer: func(context.Context, string) (net.Conn, error) {
				n.dials.Add(1)
				return nil, io.EOF
			},
		},
	)
	bus := newMockEventBus()
	n.pg = NewPeerGovernor(PeerGovernorConfig{
		Logger:       logger,
		EventBus:     bus,
		PromRegistry: prometheus.NewRegistry(),
		ConnManager:  n.connMgr,
	})
	n.pg.mu.Lock()
	n.pg.ctx = t.Context()
	n.pg.stopCh = make(chan struct{})
	n.pg.mu.Unlock()
	seedTopologyPeer(
		n.pg, remote.String(), connmanager.NormalizePeerAddr(remote.String()),
		"group-0", PeerSourceTopologyLocalRoot,
	)
	t.Cleanup(func() {
		_ = n.pg.Stop(context.Background())
		_ = n.connMgr.Stop(context.Background())
		bus.Close()
	})
	return n
}

// topologyPeerLocked returns the peer's topology entry. Callers must hold
// n.pg.mu.
func (n *mutualDialNode) topologyPeerLocked(t *testing.T) *Peer {
	t.Helper()
	idx := n.pg.peerIndexByAddress(
		connmanager.NormalizePeerAddr(n.remote.String()),
	)
	if idx == -1 || n.pg.peers[idx].Source != PeerSourceTopologyLocalRoot {
		n.pg.mu.Unlock()
		t.Fatal("the topology entry of the peer is missing")
	}
	return n.pg.peers[idx]
}

// peerDials has the peer's dial from its listening address arrive as a
// full-duplex inbound connection.
func (n *mutualDialNode) peerDials(t *testing.T) {
	t.Helper()
	n.peerDialsFrom(t, n.remote)
}

// peerDialsFrom has the peer's dial from remote arrive as a full-duplex
// inbound connection.
func (n *mutualDialNode) peerDialsFrom(t *testing.T, remote *net.TCPAddr) {
	t.Helper()
	id := gouroboros_connection.NewConnectionId(
		n.local,
		remote,
	)
	server, _ := newGovernorTestConnectionPair(t, id)
	n.serverConn = server
	require.True(t, n.connMgr.AddConnection(server, true, remote.String()))
	n.pg.handleInboundConnectionEvent(event.Event{
		Type: connmanager.InboundConnectionEventType,
		Data: connmanager.InboundConnectionEvent{
			ConnectionId: id,
			LocalAddr:    n.local,
			RemoteAddr:   remote,
			NormalizedRemoteAddr: connmanager.NormalizePeerAddr(
				remote.String(),
			),
			IsDuplex: true,
		},
	})
}

// dialsPeer has this node's own dial reach the peer as a full-duplex
// outbound connection that has been up long enough to count as stable. The
// dial leaves from dialPort.
func (n *mutualDialNode) dialsPeer(t *testing.T) {
	t.Helper()
	id := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: n.local.IP, Port: n.dialPort},
		n.remote,
	)
	server, _ := newGovernorTestConnectionPair(t, id)
	n.serverConn = server
	n.pg.mu.Lock()
	n.topologyPeerLocked(t).recordOutboundConnected(
		server, time.Now().Add(-time.Hour),
	)
	n.pg.mu.Unlock()
}

// connectionCloses ends the connection the peer dialed.
func (n *mutualDialNode) connectionCloses() {
	id := n.serverConn.Id()
	n.connMgr.RemoveConnection(id, n.serverConn)
	n.pg.handleConnectionClosedEvent(event.Event{
		Type: connmanager.ConnectionClosedEventType,
		Data: connmanager.ConnectionClosedEvent{ConnectionId: id},
	})
}

func mutualAddrs() (a, b *net.TCPAddr) {
	return &net.TCPAddr{IP: net.ParseIP("44.0.3.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("44.0.3.2"), Port: 3001}
}

// mutualDialEphemeralPort is the local port of a dial that does not leave
// from the listening port.
const mutualDialEphemeralPort = 40123

// mutualDialShapes are the dial-port shapes of a node: the OutboundSourcePort
// of its connection manager, zero meaning an ephemeral port. The shape sets
// whether the connection manager tracks inbound peer addresses and the local
// port of the connection ids of this node's own dials.
var mutualDialShapes = map[string]uint{
	"ephemeral-port-dial": 0,
	"listening-port-dial": 3001,
}

// The peer dialed the connection that closed, so it holds the connection as
// its outbound and redials it. This node must leave the redial to the peer:
// a dial of its own crosses the peer's, and one of the two connections is
// closed on arrival. The rule must not depend on the address order or on the
// port this node dials from, as the peer's addresses may be rewritten on the
// way.
func TestMutualDial_RedialYieldsToPeerThatDialedTheClosedConnection(
	t *testing.T,
) {
	t.Parallel()
	for name, port := range mutualDialShapes {
		for _, lowerLocal := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/lowerLocal=%t", name, lowerLocal),
				func(t *testing.T) {
					t.Parallel()
					synctest.Test(t, func(t *testing.T) {
						a, b := mutualAddrs()
						if !lowerLocal {
							a, b = b, a
						}
						n := newMutualDialNode(t, port, a, b)
						n.peerDials(t)
						n.connectionCloses()

						synctest.Wait()
						assert.Zero(t, n.dials.Load(),
							"the redial must wait for the peer's own dial")

						// The peer's dial arrives within the grace period.
						time.Sleep(mutualDialGrace / 2)
						synctest.Wait()
						n.peerDials(t)
						time.Sleep(2 * mutualDialGrace)
						synctest.Wait()
						assert.Zero(t, n.dials.Load(),
							"a node holding the peer's duplex connection "+
								"must not dial")
					})
				})
		}
	}
}

// A peer that never redials must not stay unreachable: the node dials once
// the grace period has passed.
func TestMutualDial_RedialFallsBackWhenPeerDoesNotDial(t *testing.T) {
	t.Parallel()
	for name, port := range mutualDialShapes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a, b := mutualAddrs()
				n := newMutualDialNode(t, port, a, b)
				n.peerDials(t)
				n.connectionCloses()

				time.Sleep(mutualDialGrace - time.Millisecond)
				synctest.Wait()
				require.Zero(t, n.dials.Load())

				time.Sleep(mutualDialGrace)
				synctest.Wait()
				assert.Positive(t, n.dials.Load(),
					"the node must dial once the peer has had its chance")
			})
		})
	}
}

// Negative control: a node that dialed the connection that closed is the one
// that redials, and does so at once.
func TestMutualDial_RedialAtOnceAfterOwnDialedConnectionCloses(t *testing.T) {
	t.Parallel()
	for name, port := range mutualDialShapes {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				a, b := mutualAddrs()
				n := newMutualDialNode(t, port, a, b)
				n.dialsPeer(t)
				n.connectionCloses()
				synctest.Wait()
				assert.Positive(t, n.dials.Load(),
					"the dialing side redials without waiting")
			})
		})
	}
}

// The decision follows the direction of the connection that closed last, so a
// close of this node's own dial after an earlier close of the peer's dial
// does not leave the node yielding.
func TestMutualDial_DirectionFollowsTheLastClosedConnection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := mutualAddrs()
		n := newMutualDialNode(t, 3001, a, b)
		yields := func() bool {
			n.pg.mu.Lock()
			defer n.pg.mu.Unlock()
			return n.pg.yieldsDialToPeerLocked(n.pg.peers[0])
		}
		require.False(t, yields(), "no connection has closed yet")

		n.peerDials(t)
		n.connectionCloses()
		require.True(t, yields(), "the peer's dial closed")

		n.dialsPeer(t)
		n.connectionCloses()
		assert.False(t, yields(), "this node's own dial closed last")
	})
}

// Two nodes share one connection: A dialed it and B accepted it. When it
// closes, exactly A redials at once and B leaves the redial to A, whichever
// address sorts first and whatever port either dials from.
func TestMutualDial_OnlyTheDialerRedialsWhenSharedConnectionCloses(
	t *testing.T,
) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := mutualAddrs()
		nodeA := newMutualDialNode(t, 3001, a, b)
		nodeB := newMutualDialNode(t, 3001, b, a)
		nodeA.dialsPeer(t)
		nodeB.peerDials(t)
		nodeA.connectionCloses()
		nodeB.connectionCloses()
		synctest.Wait()
		assert.Positive(t, nodeA.dials.Load(),
			"the node that dialed the connection redials at once")
		assert.Zero(t, nodeB.dials.Load(),
			"the node that accepted the connection yields")

		nodeB.peerDials(t)
		time.Sleep(2 * mutualDialGrace)
		synctest.Wait()
		assert.Zero(t, nodeB.dials.Load(),
			"B holds A's new connection and must not dial")
	})
}

// A redial worker that is already waiting when another connection of the
// peer closes follows that close. The peer's dial arrives and closes while
// the worker of an earlier close of this node's own dial waits out a failed
// dial's backoff, so the peer redials and the worker must yield to it rather
// than dial on the old direction.
func TestMutualDial_WaitingRedialFollowsALaterPeerDialedClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := mutualAddrs()
		n := newMutualDialNode(t, 3001, a, b)
		n.dialsPeer(t)
		n.connectionCloses()
		synctest.Wait()
		require.Equal(t, int32(1), n.dials.Load(),
			"the dialing side redials at once")

		// The worker now waits initialReconnectDelay after its failed dial.
		n.peerDials(t)
		n.connectionCloses()
		n.pg.mu.Lock()
		reconnecting := n.pg.peers[0].Reconnecting
		n.pg.mu.Unlock()
		require.True(t, reconnecting,
			"the close must find the first worker still waiting")

		time.Sleep(initialReconnectDelay + mutualDialGrace/2)
		synctest.Wait()
		assert.Equal(t, int32(1), n.dials.Load(),
			"the worker must leave the redial to the peer")

		time.Sleep(initialReconnectDelay + mutualDialGrace)
		synctest.Wait()
		assert.Greater(t, n.dials.Load(), int32(1),
			"the worker dials once the peer has had its chance")
	})
}

// Two closes of the peer's dial during one worker's wait: the grace period
// runs from the later close, so the worker does not dial on the deadline of
// the first while the peer redials after the second.
func TestMutualDial_GraceRestartsOnASecondPeerDialedClose(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := mutualAddrs()
		n := newMutualDialNode(t, 3001, a, b)
		n.peerDials(t)
		n.connectionCloses()
		synctest.Wait()
		require.Zero(t, n.dials.Load())

		// The peer's next dial arrives and closes between two polls of the
		// wait, so the worker never sees it held.
		time.Sleep(mutualDialGrace/2 + mutualDialPoll/2)
		n.peerDials(t)
		n.connectionCloses()
		n.pg.mu.Lock()
		reconnecting := n.pg.peers[0].Reconnecting
		n.pg.mu.Unlock()
		require.True(t, reconnecting,
			"the close must find the first worker still waiting")

		// Past the first close's deadline, inside the second's.
		time.Sleep(mutualDialGrace/2 + mutualDialPoll)
		synctest.Wait()
		assert.Zero(t, n.dials.Load(),
			"the grace period runs from the later close")

		time.Sleep(mutualDialGrace)
		synctest.Wait()
		assert.Positive(t, n.dials.Load(),
			"the worker dials once the later grace period has passed")
	})
}

// A dial from an ephemeral port of the peer's host is not the topology
// peer's connection: the peer does not hold it as a redial it will repeat,
// so its close leaves this node redialing the topology peer at once.
func TestMutualDial_EphemeralPortPeerDialDoesNotYield(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		a, b := mutualAddrs()
		n := newMutualDialNode(t, 3001, a, b)
		ephemeral := &net.TCPAddr{IP: b.IP, Port: mutualDialEphemeralPort}
		n.peerDialsFrom(t, ephemeral)
		n.connectionCloses()
		n.pg.mu.Lock()
		yields := n.pg.yieldsDialToPeerLocked(n.topologyPeerLocked(t))
		n.pg.mu.Unlock()
		assert.False(t, yields,
			"a dial from another port of the host is not the peer's redial")

		n.dialsPeer(t)
		n.connectionCloses()
		synctest.Wait()
		assert.Positive(t, n.dials.Load(),
			"the node redials its own closed dial at once")
	})
}
