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
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// peerDisconnectTestBound is a failure bound only: every wait below blocks on
// an event, and a slow connection close must not fail a correct run.
const peerDisconnectTestBound = testutil.AsyncWait

func startPeerDisconnectWorkerForTest(t *testing.T, n *Node) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	n.startPeerDisconnectWorker(ctx)
	t.Cleanup(func() {
		cancel()
		n.waitPeerDisconnectWorker()
	})
}

// drainPeerDisconnects waits until the worker has run every disconnect queued
// before the call.
func drainPeerDisconnects(t *testing.T, n *Node) {
	t.Helper()
	done := make(chan struct{})
	n.queuePeerDisconnect("test drain", func() func() {
		close(done)
		return nil
	})
	testutil.RequireReceive(t, done, peerDisconnectTestBound, "queued disconnects to run")
}

// requireReturnsOrDump fails with every goroutine's stack when done is not
// closed within the bound, so a deadlock shows who waits for whom.
func requireReturnsOrDump(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(peerDisconnectTestBound):
		buf := make([]byte, 1<<20)
		buf = buf[:runtime.Stack(buf, true)]
		t.Fatalf(
			"%s did not return within %s:\n%s",
			what,
			peerDisconnectTestBound,
			buf,
		)
	}
}

func peerDisconnectManager(t *testing.T, n *Node) <-chan ouroboros.ConnectionId {
	t.Helper()
	closed, _ := peerDisconnectManagerChecked(t, n)
	return closed
}

// peerDisconnectManagerChecked also reports whether any close ran while
// networkingCoreMu was held by someone else. A disconnect must run only after
// the worker has released it, so the close callback finding the lock taken
// means the close was not deferred.
func peerDisconnectManagerChecked(
	t *testing.T,
	n *Node,
) (<-chan ouroboros.ConnectionId, *atomic.Bool) {
	t.Helper()
	closed := make(chan ouroboros.ConnectionId, 2)
	closedUnderCoreLock := &atomic.Bool{}
	n.connManager = connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		Logger: n.config.logger,
		ConnClosedOwnerFunc: func(conn *ouroboros.Connection, _ bool, _ error) {
			if n.networkingCoreMu.TryLock() {
				n.networkingCoreMu.Unlock()
			} else {
				closedUnderCoreLock.Store(true)
			}
			closed <- conn.Id()
		},
	})
	t.Cleanup(func() { require.NoError(t, n.connManager.Stop(context.Background())) })
	startPeerDisconnectWorkerForTest(t, n)
	return closed, closedUnderCoreLock
}

func registerPeerDisconnectConnection(
	t *testing.T,
	n *Node,
	id ouroboros.ConnectionId,
	report func(ouroboros.ConnectionId),
) *ouroboros.Connection {
	t.Helper()
	serverWire, clientWire := newLeiosNotifyTestConnPair(id.LocalAddr, id.RemoteAddr)
	t.Cleanup(func() { _ = serverWire.Close(); _ = clientWire.Close() })
	cfg, err := blockfetch.NewConfig(blockfetch.WithRequestRangeFunc(func(
		ctx blockfetch.CallbackContext, _, _ ocommon.Point,
	) error {
		report(ctx.ConnectionId)
		return nil
	}))
	require.NoError(t, err)

	const networkMagic = 42
	connect := func(
		wire net.Conn,
		server bool,
	) (*ouroboros.Connection, error) {
		return ouroboros.NewConnection(
			ouroboros.WithConnection(wire),
			ouroboros.WithServer(server),
			ouroboros.WithNetworkMagic(networkMagic),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithFullDuplex(true),
			ouroboros.WithBlockFetchConfig(cfg),
		)
	}
	type connectionResult struct {
		conn *ouroboros.Connection
		err  error
	}
	serverResult := make(chan connectionResult, 1)
	go func() {
		conn, err := connect(serverWire, true)
		serverResult <- connectionResult{conn, err}
	}()
	client, err := connect(clientWire, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connmanager.CloseOuroborosConn(context.Background(), client) })
	server := testutil.RequireReceive(t, serverResult, peerDisconnectTestBound, "node handshake")
	require.NoError(t, server.err)
	t.Cleanup(func() { _ = connmanager.CloseOuroborosConn(context.Background(), server.conn) })
	require.True(t, n.connManager.AddConnection(server.conn, false, id.RemoteAddr.String()))
	return client
}

func requestPeerDisconnectBlock(client *ouroboros.Connection) {
	_, _ = client.BlockFetch().Client.GetBlock(ocommon.NewPoint(1, make([]byte, 32)))
}

// A Restore or Truncate holds networkingCoreMu while stopping the connection
// manager, and that Stop waits for every running callback of the connections
// it closes. A chain-sync callback that reports a historic peer must
// therefore return without waiting for networkingCoreMu; the disconnect runs
// once the lock is free.
func TestPeerDisconnectHookDoesNotWaitForNetworkingCoreHolder(t *testing.T) {
	t.Parallel()
	n, _ := newMetricsTestNode(t)
	closed, closedUnderCoreLock := peerDisconnectManagerChecked(t, n)
	connID := newNodeTestConnId(3401)
	registerPeerDisconnectConnection(t, n, connID, func(ouroboros.ConnectionId) {})

	n.networkingCoreMu.Lock()
	locked := true
	t.Cleanup(func() {
		if locked {
			n.networkingCoreMu.Unlock()
		}
	})
	callbackDone := make(chan struct{})
	go func() {
		defer close(callbackDone)
		n.onHistoricityDisconnect(chainselection.HistoricityDisconnect{
			ConnectionId: connID,
		})
	}()
	requireReturnsOrDump(
		t,
		callbackDone,
		"callback reporting a historic peer while networkingCoreMu is held",
	)

	locked = false
	n.networkingCoreMu.Unlock()
	got := testutil.RequireReceive(t, closed, peerDisconnectTestBound, "peer close")
	require.Equal(t, connID, got)
	require.False(
		t,
		closedUnderCoreLock.Load(),
		"disconnect ran while networkingCoreMu was held",
	)
}

// The historicity hook usually reports the connection whose own callback ran
// it. A Close that waits for the connection's running callbacks must then not
// be made from that callback, or it waits for itself.
func TestPeerDisconnectHookDoesNotCloseFromReportingCallback(t *testing.T) {
	t.Parallel()
	n, _ := newMetricsTestNode(t)
	closed := peerDisconnectManager(t, n)
	callbackDone := make(chan struct{})
	connID := newNodeTestConnId(3402)
	client := registerPeerDisconnectConnection(t, n, connID, func(id ouroboros.ConnectionId) {
		defer close(callbackDone)
		n.onHistoricityDisconnect(chainselection.HistoricityDisconnect{ConnectionId: id})
	})

	go requestPeerDisconnectBlock(client)
	requireReturnsOrDump(t, callbackDone, "callback reporting its own connection as historic")
	require.Equal(t, connID, testutil.RequireReceive(
		t, closed, peerDisconnectTestBound, "close of the reported connection",
	))
	drainPeerDisconnects(t, n)
}

// A density report from one connection's callback closes another
// connection; that Close waits for the other connection's callback, which
// can be reporting a peer of its own at the same moment.
func TestPeerDisconnectHooksDoNotWaitForEachOther(t *testing.T) {
	t.Parallel()
	n, _ := newMetricsTestNode(t)
	closed := peerDisconnectManager(t, n)
	connA := newNodeTestConnId(3403)
	connB := newNodeTestConnId(3404)
	doneA, doneB := make(chan struct{}), make(chan struct{})
	entered := make(chan struct{}, 2)
	reportNow := make(chan struct{})
	report := func(other ouroboros.ConnectionId, done chan struct{}) func(ouroboros.ConnectionId) {
		return func(ouroboros.ConnectionId) {
			defer close(done)
			entered <- struct{}{}
			select {
			case <-reportNow:
			case <-t.Context().Done():
				return
			}
			n.onGenesisDensityDisconnect(chainselection.GenesisDensityDisconnect{
				ConnectionId: other,
			})
		}
	}
	clientA := registerPeerDisconnectConnection(t, n, connA, report(connB, doneA))
	clientB := registerPeerDisconnectConnection(t, n, connB, report(connA, doneB))

	go requestPeerDisconnectBlock(clientA)
	go requestPeerDisconnectBlock(clientB)
	for range 2 {
		testutil.RequireReceive(t, entered, peerDisconnectTestBound, "running peer callback")
	}
	close(reportNow)
	requireReturnsOrDump(t, doneA, "callback of A")
	requireReturnsOrDump(t, doneB, "callback of B")
	got := []ouroboros.ConnectionId{
		testutil.RequireReceive(t, closed, peerDisconnectTestBound, "close of one reporting peer"),
		testutil.RequireReceive(t, closed, peerDisconnectTestBound, "close of the other reporting peer"),
	}
	require.ElementsMatch(t, []ouroboros.ConnectionId{connA, connB}, got)
	drainPeerDisconnects(t, n)
}
