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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/peergov"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	oprotocol "github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// requireNoWarnOrError fails when the log holds a record above INFO.
func requireNoWarnOrError(t *testing.T, logs string) {
	t.Helper()
	for line := range strings.SplitSeq(logs, "\n") {
		require.NotContains(t, line, `"level":"WARN"`)
		require.NotContains(t, line, `"level":"ERROR"`)
	}
}

// A connection that the other end, or this node's own peer governance,
// closes while the chainsync client starts on it is an expected end, not a
// fault: two nodes that dial each other close the spare connection on
// arrival. The failed start must not log at WARN or ERROR.
func TestOutboundChainsyncStartOnClosingConnectionIsNotAFault(t *testing.T) {
	t.Parallel()
	logBuf := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(
		logBuf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()
	o, connManager, _ := newOutboundStartTestOuroboros(t, logger, bus)
	ls, _ := newTestLedgerStateWithChain(t, 5)
	installTestLedger(o, ls)
	publishTestAppliedTip(t, testLedgerState(t, o), ochainsync.Tip{
		Point:       ocommon.NewPoint(2, ledgerTipHashAbsentFromChain),
		BlockNumber: 2,
	})
	peerId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)
	_, conn := newDuplexConnectionPair(t, gouroboros_connection.NewConnectionId(
		peerId.RemoteAddr,
		peerId.LocalAddr,
	))
	connId := conn.Id()
	require.True(
		t,
		connManager.AddConnection(conn, false, peerId.RemoteAddr.String()),
	)
	require.NoError(t, conn.ChainSync().Client.Stop(t.Context()))

	o.HandleOutboundConnEvent(event.NewEvent(
		peergov.OutboundConnectionEventType,
		peergov.OutboundConnectionEvent{ConnectionId: connId},
	))

	require.Contains(t, logBuf.String(), "protocol is shutting down",
		"the start must fail because the protocol is shutting down")
	requireNoWarnOrError(t, logBuf.String())
	require.False(t, o.chainsyncState.HasClientConnId(connId))
	require.Eventually(t,
		func() bool { return connManager.GetConnectionById(connId) == nil },
		2*time.Second, 20*time.Millisecond,
		"the closing connection must still be closed")
}

// The same for a full-duplex inbound connection, whose client protocols this
// node starts on arrival.
func TestInboundChainsyncStartOnClosingConnectionIsNotAFault(t *testing.T) {
	t.Parallel()
	logBuf := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(
		logBuf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()
	o, connManager, _ := newOutboundStartTestOuroboros(t, logger, bus)
	ls, _ := newTestLedgerStateWithChain(t, 5)
	installTestLedger(o, ls)
	publishTestAppliedTip(t, testLedgerState(t, o), ochainsync.Tip{
		Point:       ocommon.NewPoint(2, ledgerTipHashAbsentFromChain),
		BlockNumber: 2,
	})
	id := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 40123},
	)
	server, _ := newDuplexConnectionPair(t, id)
	require.True(
		t,
		connManager.AddConnection(server, true, id.RemoteAddr.String()),
	)
	require.NoError(t, server.ChainSync().Client.Stop(t.Context()))

	o.HandleInboundConnEvent(event.NewEvent(
		connmanager.InboundConnectionEventType,
		connmanager.InboundConnectionEvent{
			ConnectionId: id,
			LocalAddr:    id.LocalAddr,
			RemoteAddr:   id.RemoteAddr,
			IsDuplex:     true,
		},
	))

	require.Contains(t, logBuf.String(), "full-duplex inbound connection",
		"the handler must reach the client start")
	require.Contains(t, logBuf.String(), "protocol is shutting down",
		"the start must fail because the protocol is shutting down")
	requireNoWarnOrError(t, logBuf.String())
	require.False(t, o.chainsyncState.HasClientConnId(id))
}

// An outbound connection that peer governance closed before its event is
// handled is gone, not faulty: no client start on it may log at WARN or
// ERROR.
func TestOutboundClientStartOnClosedConnectionIsNotAFault(t *testing.T) {
	t.Parallel()
	logBuf := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(
		logBuf, &slog.HandlerOptions{Level: slog.LevelDebug},
	))
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()
	o, connManager, _ := newOutboundStartTestOuroboros(t, logger, bus)
	ls, _ := newTestLedgerStateWithChain(t, 5)
	installTestLedger(o, ls)
	publishTestAppliedTip(t, testLedgerState(t, o), ochainsync.Tip{
		Point:       ocommon.NewPoint(2, ledgerTipHashAbsentFromChain),
		BlockNumber: 2,
	})
	peerId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)
	_, conn := newDuplexConnectionPair(t, gouroboros_connection.NewConnectionId(
		peerId.RemoteAddr,
		peerId.LocalAddr,
	))
	connId := conn.Id()
	require.True(
		t,
		connManager.AddConnection(conn, false, peerId.RemoteAddr.String()),
	)
	require.NoError(t, connmanager.OuroborosCloser{Conn: conn}.Close())
	require.Eventually(t,
		func() bool { return connManager.GetConnectionById(connId) == nil },
		2*time.Second, 20*time.Millisecond,
		"the closed connection must leave the connection manager")

	o.HandleOutboundConnEvent(event.NewEvent(
		peergov.OutboundConnectionEventType,
		peergov.OutboundConnectionEvent{ConnectionId: connId},
	))

	requireNoWarnOrError(t, logBuf.String())
	require.False(t, o.chainsyncState.HasClientConnId(connId))
}

// A start that fails on a connection the connection manager still holds,
// for a reason other than shutdown, remains a fault.
func TestClientStartFailedOnClosedConn(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()
	o, connManager, _ := newOutboundStartTestOuroboros(t, logger, bus)
	peerId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)
	_, conn := newDuplexConnectionPair(t, gouroboros_connection.NewConnectionId(
		peerId.RemoteAddr,
		peerId.LocalAddr,
	))
	connId := conn.Id()
	require.True(
		t,
		connManager.AddConnection(conn, false, peerId.RemoteAddr.String()),
	)
	fault := errors.New("intersect lookup failed")

	require.False(t, o.clientStartFailedOnClosedConn(connId, fault),
		"a failure on a held, open connection is a fault")
	require.True(t, o.clientStartFailedOnClosedConn(
		connId,
		fmt.Errorf("sync chainsync client: %w",
			oprotocol.ErrProtocolShuttingDown),
	), "a protocol shutting down is not a fault")

	require.NoError(t, connmanager.OuroborosCloser{Conn: conn}.Close())
	require.Eventually(t,
		func() bool { return connManager.GetConnectionById(connId) == nil },
		2*time.Second, 20*time.Millisecond)
	require.True(t, o.clientStartFailedOnClosedConn(connId, fault),
		"a failure on a connection no longer held is not a fault")
}

// A connection that replaced the started one under the same id, as a
// redial from the same source port does, may be the one the start ran on: a
// failure there is a fault, not the end of the closed connection.
func TestClientStartFailureOnReplacementConnIsAFault(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	bus := event.NewEventBus(nil, logger)
	defer bus.Close()
	o, connManager, _ := newOutboundStartTestOuroboros(t, logger, bus)
	peerId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("127.0.0.2"), Port: 3001},
	)
	reversed := gouroboros_connection.NewConnectionId(
		peerId.RemoteAddr,
		peerId.LocalAddr,
	)
	_, started := newDuplexConnectionPair(t, reversed)
	connId := started.Id()
	require.True(t, connManager.AddConnection(
		started, false, peerId.RemoteAddr.String(),
	))
	require.NoError(t, connmanager.OuroborosCloser{Conn: started}.Close())
	require.Eventually(t,
		func() bool { return connManager.GetConnectionById(connId) == nil },
		2*time.Second, 20*time.Millisecond)
	_, replacement := newDuplexConnectionPair(t, reversed)
	require.Equal(t, connId, replacement.Id())
	require.True(t, connManager.AddConnection(
		replacement, false, peerId.RemoteAddr.String(),
	))

	require.False(t, o.clientStartFailedOnClosedConn(
		connId, errors.New("intersect lookup failed"),
	), "a failure while a replacement holds the id is a fault")
}

type addressedPipeConn struct {
	net.Conn
	local, remote net.Addr
}

func (c addressedPipeConn) LocalAddr() net.Addr  { return c.local }
func (c addressedPipeConn) RemoteAddr() net.Addr { return c.remote }

// newDuplexConnectionPair negotiates a full-duplex connection over an
// in-memory transport. The server end reports id as its connection id.
func newDuplexConnectionPair(
	t *testing.T,
	id ouroboros.ConnectionId,
) (server, client *ouroboros.Connection) {
	t.Helper()
	serverWire, clientWire := net.Pipe()
	t.Cleanup(func() {
		_ = serverWire.Close()
		_ = clientWire.Close()
	})
	const magic = 42
	type result struct {
		conn *ouroboros.Connection
		err  error
	}
	serverResult := make(chan result, 1)
	go func() {
		conn, err := ouroboros.NewConnection(
			ouroboros.WithConnection(addressedPipeConn{
				Conn: serverWire, local: id.LocalAddr, remote: id.RemoteAddr,
			}),
			ouroboros.WithServer(true),
			ouroboros.WithNetworkMagic(magic),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithFullDuplex(true),
		)
		serverResult <- result{conn: conn, err: err}
	}()
	client, err := ouroboros.NewConnection(
		ouroboros.WithConnection(addressedPipeConn{
			Conn: clientWire, local: id.RemoteAddr, remote: id.LocalAddr,
		}),
		ouroboros.WithNetworkMagic(magic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithFullDuplex(true),
	)
	require.NoError(t, err)
	select {
	case r := <-serverResult:
		require.NoError(t, r.err)
		return r.conn, client
	case <-time.After(5 * time.Second):
		t.Fatal("the server end never completed the handshake")
	}
	return nil, nil
}
