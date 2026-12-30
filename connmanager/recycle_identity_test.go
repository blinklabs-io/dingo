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

package connmanager

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"
)

type closeRecordingConn struct {
	net.Conn
	once   sync.Once
	closed chan struct{}
}

func (c *closeRecordingConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// newRecycleTestConn returns a started connection over an in-memory pipe and a
// channel closed when its transport is closed. Every pipe has the same address
// pair, so any two of these have equal ConnectionIds.
func newRecycleTestConn(
	t *testing.T,
) (*ouroboros.Connection, <-chan struct{}) {
	t.Helper()
	clientWire, serverWire := net.Pipe()
	wire := &closeRecordingConn{Conn: clientWire, closed: make(chan struct{})}
	type result struct {
		conn *ouroboros.Connection
		err  error
	}
	serverDone := make(chan result, 1)
	go func() {
		conn, err := ouroboros.NewConnection(
			ouroboros.WithConnection(serverWire),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithServer(true),
		)
		serverDone <- result{conn: conn, err: err}
	}()
	client, err := ouroboros.NewConnection(
		ouroboros.WithConnection(wire),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithNodeToNode(true),
	)
	require.NoError(t, err)
	server := testutil.RequireReceive(
		t, serverDone, testutil.AsyncWait, "server handshake must finish",
	)
	require.NoError(t, server.err)
	t.Cleanup(func() {
		_ = CloseOuroborosConn(context.Background(), client)
		_ = CloseOuroborosConn(context.Background(), server.conn)
	})
	return client, wire.closed
}

func newRecycleRequest(connId ouroboros.ConnectionId) event.Event {
	return event.NewEvent(
		ConnectionRecycleRequestedEventType,
		ConnectionRecycleRequestedEvent{ConnectionId: connId, Reason: "test"},
	)
}

func requireTransportOpen(t *testing.T, closed <-chan struct{}) {
	t.Helper()
	select {
	case <-closed:
		t.Fatal("late recycle request closed the replacement connection")
	default:
	}
}

func TestLateRecycleRequestKeepsReplacementConnection(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		closeFirst bool
	}{
		{name: "closed then reconnected", closeFirst: true},
		{name: "replaced while registered"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cm, closeEvents := newConnManagerWithCloseEvents(t)
			first, _ := newRecycleTestConn(t)
			require.True(t, cm.AddConnection(first, false, "1.2.3.4:3001"))
			// The request is made now and delivered after the replacement.
			late := newRecycleRequest(first.Id())

			if tc.closeFirst {
				require.NoError(
					t,
					CloseOuroborosConn(context.Background(), first),
				)
				testutil.RequireReceive(
					t, closeEvents, testutil.AsyncWait,
					"first connection must close",
				)
			}
			replacement, closed := newRecycleTestConn(t)
			require.Equal(t, first.Id(), replacement.Id())
			require.True(t, cm.AddConnection(replacement, false, "1.2.3.4:3001"))

			// The handler waits for the close it starts, so the transport
			// state is settled when it returns.
			cm.HandleConnectionRecycleRequestedEvent(late)
			requireTransportOpen(t, closed)

			cm.HandleConnectionRecycleRequestedEvent(
				newRecycleRequest(replacement.Id()),
			)
			testutil.RequireReceive(
				t, closed, testutil.AsyncWait,
				"a request made against the replacement must close it",
			)
			waitForConnectionManagerWatchers(t, cm)
		})
	}
}
