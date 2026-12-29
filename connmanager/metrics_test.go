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
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	dingotestutil "github.com/blinklabs-io/dingo/internal/test/testutil"
)

func TestUpdateConnectionMetricsRebuildsState(t *testing.T) {
	t.Parallel()

	cm := NewConnectionManager(ConnectionManagerConfig{
		PromRegistry: prometheus.NewRegistry(),
	})
	cm.connections[connectionIDForMetricsTest(1)] = &connectionInfo{
		peerAddr:  "198.51.100.10:3001",
		isInbound: true,
	}
	cm.connections[connectionIDForMetricsTest(2)] = &connectionInfo{
		peerAddr:  "198.51.100.10:3001",
		isInbound: true,
	}
	cm.connections[connectionIDForMetricsTest(3)] = &connectionInfo{
		peerAddr:  "198.51.100.10:3001",
		isInbound: false,
	}
	cm.connections[connectionIDForMetricsTest(4)] = &connectionInfo{
		peerAddr:  "198.51.100.11:4001",
		isInbound: false,
	}

	cm.updateConnectionMetrics()

	if got := testutil.ToFloat64(cm.metrics.incomingConns); got != 2 {
		t.Fatalf("incomingConns = %v, want 2", got)
	}
	if got := testutil.ToFloat64(cm.metrics.outgoingConns); got != 2 {
		t.Fatalf("outgoingConns = %v, want 2", got)
	}
	if got := testutil.ToFloat64(cm.metrics.duplexConns); got != 1 {
		t.Fatalf("duplexConns = %v, want 1", got)
	}
	if got := testutil.ToFloat64(cm.metrics.unidirectionalConns); got != 1 {
		t.Fatalf("unidirectionalConns = %v, want 1", got)
	}
	if got := testutil.ToFloat64(cm.metrics.prunableConns); got != 0 {
		t.Fatalf("prunableConns = %v, want 0", got)
	}
}

func TestUpdatePeerConnectivityLockedNormalizesPeerAddress(t *testing.T) {
	t.Parallel()

	cm := NewConnectionManager(ConnectionManagerConfig{})

	cm.updatePeerConnectivityLocked("Relay.Example.Com:3001", true, false, true)
	cm.updatePeerConnectivityLocked("relay.example.com:3001", false, false, true)

	if got := cm.duplexPeers; got != 1 {
		t.Fatalf("duplexPeers = %d, want 1", got)
	}
	if got := cm.unidirectional; got != 0 {
		t.Fatalf("unidirectional = %d, want 0", got)
	}
	if _, ok := cm.peerConnectivity["Relay.Example.Com:3001"]; ok {
		t.Fatal("expected raw peer address key to be normalized")
	}
	if _, ok := cm.peerConnectivity["relay.example.com:3001"]; !ok {
		t.Fatal("expected normalized peer address key to be present")
	}
}

func connectionIDForMetricsTest(i int) ouroboros.ConnectionId {
	return ouroboros.ConnectionId{
		LocalAddr: &net.TCPAddr{
			IP:   net.IPv4(127, 0, 0, 1),
			Port: 3000 + i,
		},
		RemoteAddr: &net.TCPAddr{
			IP:   net.IPv4(198, 51, 100, byte(i+1)),
			Port: 4000 + i,
		},
	}
}

// negotiatedConnForMetricsTest completes a node-to-node handshake over an
// in-memory pipe and returns the dialing side's connection. The negotiated
// diffusion mode is InitiatorAndResponder when fullDuplex is true and
// InitiatorOnly otherwise.
func negotiatedConnForMetricsTest(
	t *testing.T,
	fullDuplex bool,
) *ouroboros.Connection {
	t.Helper()
	clientWire, serverWire := net.Pipe()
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
			ouroboros.WithFullDuplex(true),
		)
		serverDone <- result{conn: conn, err: err}
	}()
	client, err := ouroboros.NewConnection(
		ouroboros.WithConnection(clientWire),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithFullDuplex(fullDuplex),
	)
	if err != nil {
		t.Fatalf("client handshake: %v", err)
	}
	server := dingotestutil.RequireReceive(
		t,
		serverDone,
		dingotestutil.AsyncWait,
		"server handshake must finish",
	)
	if server.err != nil {
		t.Fatalf("server handshake: %v", server.err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			dingotestutil.AsyncWait,
		)
		defer cancel()
		_ = client.Close(ctx)
		_ = server.conn.Close(ctx)
	})
	return client
}

func TestFullDuplexConnsCountsBothDirections(t *testing.T) {
	t.Parallel()

	duplexConn := negotiatedConnForMetricsTest(t, true)
	onewayConn := negotiatedConnForMetricsTest(t, false)
	if !connectionIsDuplex(duplexConn) || connectionIsDuplex(onewayConn) {
		t.Fatal("handshake did not negotiate the expected diffusion modes")
	}

	cm := NewConnectionManager(ConnectionManagerConfig{
		PromRegistry: prometheus.NewRegistry(),
	})
	infos := []*connectionInfo{
		{conn: duplexConn, peerAddr: "198.51.100.20:3001", isInbound: true},
		{conn: duplexConn, peerAddr: "198.51.100.21:3001", isInbound: false},
		{conn: onewayConn, peerAddr: "198.51.100.22:3001", isInbound: true},
		{conn: onewayConn, peerAddr: "198.51.100.23:3001", isInbound: false},
	}
	// Incremental add path: two full-duplex connections, one per direction.
	for i, info := range infos {
		cm.connections[connectionIDForMetricsTest(10+i)] = info
		cm.updateConnectionMetricsLocked(info, true)
	}
	cm.updateConnectionMetrics()
	if got := testutil.ToFloat64(cm.metrics.fullDuplexConns); got != 2 {
		t.Fatalf("fullDuplexConns after add = %v, want 2 (inbound and outbound)", got)
	}

	// Rebuild path must agree with the incremental path.
	cm.trackedConnCount = -1
	cm.updateConnectionMetrics()
	if got := testutil.ToFloat64(cm.metrics.fullDuplexConns); got != 2 {
		t.Fatalf("fullDuplexConns after rebuild = %v, want 2", got)
	}

	// Removal must be symmetric.
	for i, info := range infos {
		delete(cm.connections, connectionIDForMetricsTest(10+i))
		cm.updateConnectionMetricsLocked(info, false)
	}
	cm.updateConnectionMetrics()
	if got := testutil.ToFloat64(cm.metrics.fullDuplexConns); got != 0 {
		t.Fatalf("fullDuplexConns after remove = %v, want 0", got)
	}
}

// A full-duplex inbound connection carries both directions, so its peer is a
// duplex peer without a second, outbound connection.
func TestDuplexConnsCountsFullDuplexInbound(t *testing.T) {
	t.Parallel()

	cm := NewConnectionManager(ConnectionManagerConfig{
		PromRegistry: prometheus.NewRegistry(),
	})
	infos := []*connectionInfo{
		{
			conn:      negotiatedConnForMetricsTest(t, true),
			peerAddr:  "198.51.100.30:3001",
			isInbound: true,
		},
		{
			conn:      negotiatedConnForMetricsTest(t, false),
			peerAddr:  "198.51.100.31:3001",
			isInbound: true,
		},
	}
	check := func(stage string, duplex, unidirectional float64) {
		t.Helper()
		cm.updateConnectionMetrics()
		if got := testutil.ToFloat64(cm.metrics.duplexConns); got != duplex {
			t.Fatalf("duplexConns after %s = %v, want %v", stage, got, duplex)
		}
		got := testutil.ToFloat64(cm.metrics.unidirectionalConns)
		if got != unidirectional {
			t.Fatalf(
				"unidirectionalConns after %s = %v, want %v",
				stage, got, unidirectional,
			)
		}
	}
	for i, info := range infos {
		cm.connections[connectionIDForMetricsTest(40+i)] = info
		cm.updateConnectionMetricsLocked(info, true)
	}
	check("add", 1, 1)
	cm.trackedConnCount = -1
	check("rebuild", 1, 1)
	for i, info := range infos {
		delete(cm.connections, connectionIDForMetricsTest(40+i))
		cm.updateConnectionMetricsLocked(info, false)
	}
	check("remove", 0, 0)
}
