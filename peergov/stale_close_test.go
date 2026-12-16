// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

type addressedConn struct {
	net.Conn
	local, remote net.Addr
}

func (c addressedConn) LocalAddr() net.Addr  { return c.local }
func (c addressedConn) RemoteAddr() net.Addr { return c.remote }

// newAddressedConnection returns a connection with the given ConnectionId.
// Two calls with the same id model a reconnect over the same 4-tuple.
func newAddressedConnection(
	t *testing.T,
	id ouroboros.ConnectionId,
) *ouroboros.Connection {
	t.Helper()
	conn, err := ouroboros.New(
		ouroboros.WithConnection(addressedConn{
			Conn: ouroboros_mock.NewConnection(
				ouroboros_mock.ProtocolRoleClient,
				ouroboros_mock.ConversationKeepAlive,
			),
			local:  id.LocalAddr,
			remote: id.RemoteAddr,
		}),
		ouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithKeepAlive(false),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func TestHandleConnectionClosedEvent_IgnoresClosedPredecessor(t *testing.T) {
	t.Parallel()

	connId := outboundTestConnId()
	closed := newAddressedConnection(t, connId)
	replacement := newAddressedConnection(t, connId)
	require.NotSame(t, closed, replacement)
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	require.True(t, cm.AddConnection(replacement, false, "192.168.12.101:3003"))

	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ConnManager: cm,
	})
	peer := &Peer{
		Address:           "192.168.12.101:3003",
		NormalizedAddress: "192.168.12.101:3003",
		Source:            PeerSourceTopologyLocalRoot,
		State:             PeerStateHot,
		Connection:        &PeerConnection{Id: connId, IsClient: true},
		ConnectedAt:       time.Now(),
		Reconnecting:      true,
	}
	pg.mu.Lock()
	pg.peers = []*Peer{peer}
	pg.mu.Unlock()

	pg.handleConnectionClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{
			ConnectionId: connId,
			Connection:   closed,
		},
	))

	pg.mu.Lock()
	defer pg.mu.Unlock()
	require.NotNil(t, peer.Connection,
		"close of a replaced connection cleared the replacement")
	require.Equal(t, PeerStateHot, peer.State)
}
