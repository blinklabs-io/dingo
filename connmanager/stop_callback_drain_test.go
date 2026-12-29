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
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol/keepalive"
	"github.com/stretchr/testify/require"
)

// Stop must not report success while a mini-protocol callback of a managed
// connection is still running, even when the peer already dropped the
// connection and the watcher removed it from the connection map.
func TestStopWaitsForCallbackOfPeerClosedConnection(t *testing.T) {
	t.Parallel()

	inCallback := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCallback()
	var enterOnce sync.Once
	var callbackReturned sync.WaitGroup
	callbackReturned.Add(1)
	var returnOnce sync.Once

	removed := make(chan struct{}, 1)
	cm := NewConnectionManager(ConnectionManagerConfig{
		ConnClosedFunc: func(_ ouroboros.ConnectionId, _ bool, _ error) {
			removed <- struct{}{}
		},
	})

	clientWire, serverWire := net.Pipe()
	type result struct {
		conn *ouroboros.Connection
		err  error
	}
	clientDone := make(chan result, 1)
	go func() {
		conn, err := ouroboros.NewConnection(
			ouroboros.WithConnection(clientWire),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithKeepAlive(true),
			ouroboros.WithKeepAliveConfig(keepalive.NewConfig(
				keepalive.WithPeriod(50*time.Millisecond),
				keepalive.WithTimeout(time.Minute),
			)),
		)
		clientDone <- result{conn: conn, err: err}
	}()
	server, err := ouroboros.NewConnection(
		ouroboros.WithConnection(serverWire),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithServer(true),
		ouroboros.WithKeepAlive(true),
		ouroboros.WithKeepAliveConfig(keepalive.NewConfig(
			keepalive.WithOnKeepAliveReceived(
				func(connection.ConnectionId, uint16) {
					enterOnce.Do(func() { close(inCallback) })
					<-release
					returnOnce.Do(callbackReturned.Done)
				},
			),
		)),
	)
	require.NoError(t, err)
	client := testutil.RequireReceive(
		t, clientDone, testutil.AsyncWait, "client handshake must finish",
	)
	require.NoError(t, client.err)
	t.Cleanup(func() {
		releaseCallback()
		_ = CloseOuroborosConn(context.Background(), client.conn)
		_ = CloseOuroborosConn(context.Background(), server)
	})

	require.True(t, cm.AddConnection(server, false, "1.2.3.4:3001"))
	testutil.RequireReceive(
		t, inCallback, testutil.AsyncWait, "keepalive callback never ran",
	)

	// The peer drops the connection while the callback is blocked.
	require.NoError(t, clientWire.Close())
	testutil.RequireReceive(
		t, removed, testutil.AsyncWait,
		"watcher never removed the peer-closed connection",
	)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	require.Error(
		t, cm.Stop(ctx),
		"Stop returned nil while a connection callback was still running",
	)

	releaseCallback()
	callbackReturned.Wait()
	stopCtx, stopCancel := context.WithTimeout(
		context.Background(), testutil.AsyncWait,
	)
	defer stopCancel()
	require.NoError(t, cm.Stop(stopCtx))
}
