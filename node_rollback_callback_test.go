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
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol/keepalive"
	"github.com/stretchr/testify/require"
)

// A startup failure after the connection manager started must not leave Run
// waiting on a callback that never returns: the rollback stops the connection
// manager within the shutdown timeout, so Run still returns its error.
func TestRunStartupRollbackBoundsStuckConnectionCallback(t *testing.T) {
	t.Parallel()
	n := newAPIPluginRuntimeNode(t)
	n.config.cfg.ShutdownTimeout = "300ms"

	inCallback := make(chan struct{})
	release := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCallback)

	errProbe := errors.New("probe failed after a stuck callback")
	rollbackStarts := make(chan struct{})
	probe := &apiLifecycleProbe{onStart: func() error {
		clientWire, serverWire := net.Pipe()
		clientDone := make(chan *ouroboros.Connection, 1)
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
			if err != nil {
				conn = nil
			}
			clientDone <- conn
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
					},
				),
			)),
		)
		if err != nil {
			return err
		}
		var client *ouroboros.Connection
		select {
		case client = <-clientDone:
		case <-time.After(testutil.AsyncWait):
		}
		if client == nil {
			return errors.New("client handshake failed")
		}
		t.Cleanup(func() {
			_ = connmanager.CloseOuroborosConn(context.Background(), client)
		})
		if !n.connManager.AddConnection(server, false, "1.2.3.4:3001") {
			return errors.New("connection manager rejected the connection")
		}
		select {
		case <-inCallback:
		case <-time.After(testutil.AsyncWait):
			return errors.New("keepalive callback never ran")
		}
		// The peer drops the connection while its callback is blocked.
		if err := clientWire.Close(); err != nil {
			return err
		}
		// Run's rollback must stop the manager after the watcher dropped the
		// connection, the case where only the callback is left to wait for.
		deadline := time.Now().Add(testutil.AsyncWait)
		for n.connManager.GetConnectionById(server.Id()) != nil {
			if time.Now().After(deadline) {
				return errors.New("watcher never removed the connection")
			}
			time.Sleep(10 * time.Millisecond)
		}
		close(rollbackStarts)
		return errProbe
	}}
	registerAPIProbe(
		t, n.pluginHost, plugin.CapabilityAPIBlockfrost, "probe", probe,
	)
	selectAPIProbe(n, plugin.CapabilityAPIBlockfrost, "probe", 13017)

	runErr := make(chan error, 1)
	go func() { runErr <- n.Run(context.Background()) }()
	// Startup under a loaded race run can take long; the bound that matters
	// starts when the probe fails and the rollback begins.
	select {
	case <-rollbackStarts:
	case err := <-runErr:
		require.FailNow(t, "Run returned before the probe failed", "%v", err)
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "the probe never failed")
	}
	err := testutil.RequireReceive(
		t, runErr, 30*time.Second,
		"Run did not return while a connection callback was stuck",
	)
	require.ErrorIs(t, err, errProbe)
}
