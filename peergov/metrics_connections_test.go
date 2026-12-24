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
	"testing"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const (
	usageMetricConnections = "dingo_metrics_peerSelection_connections_by_source"
	usageMetricFollowing   = "dingo_metrics_peerSelection_connections_following_chain_by_source"
	usageMetricSending     = "dingo_metrics_peerSelection_connections_sending_txs_by_source"
	usageMetricRootConn    = "dingo_metrics_peerSelection_local_root_connected"
	usageMetricRootFollow  = "dingo_metrics_peerSelection_local_root_following_chain"
	usageMetricRootSend    = "dingo_metrics_peerSelection_local_root_sending_txs"
)

// fakeRemoteSessions answers the governor's session questions from sets the
// test fills in before it scrapes.
type fakeRemoteSessions struct {
	mu        sync.Mutex
	following map[string]bool
	sending   map[string]bool
}

func newFakeRemoteSessions() *fakeRemoteSessions {
	return &fakeRemoteSessions{
		following: make(map[string]bool),
		sending:   make(map[string]bool),
	}
}

func (f *fakeRemoteSessions) set(
	id ouroboros.ConnectionId, follows, sends bool,
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.following[connectionKey(id)] = follows
	f.sending[connectionKey(id)] = sends
}

func (f *fakeRemoteSessions) RemoteFollowsChain(
	id ouroboros.ConnectionId,
) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.following[connectionKey(id)]
}

func (f *fakeRemoteSessions) RemoteSendsTxs(id ouroboros.ConnectionId) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sending[connectionKey(id)]
}

type usageFixture struct {
	pg       *PeerGovernor
	reg      *prometheus.Registry
	cm       *connmanager.ConnectionManager
	sessions *fakeRemoteSessions
	nextPort int
}

func newUsageFixture(t *testing.T) *usageFixture {
	t.Helper()
	f := &usageFixture{
		reg:      prometheus.NewRegistry(),
		sessions: newFakeRemoteSessions(),
		nextPort: 40000,
	}
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	f.cm = connmanager.NewConnectionManager(connmanager.ConnectionManagerConfig{
		Logger: logger,
	})
	t.Cleanup(func() { _ = f.cm.Stop(context.Background()) })
	f.pg = NewPeerGovernor(PeerGovernorConfig{
		Logger:         logger,
		EventBus:       newMockEventBus(),
		PromRegistry:   f.reg,
		ConnManager:    f.cm,
		RemoteSessions: f.sessions,
	})
	return f
}

// addConn registers a real handshaken connection with the remote at
// remoteAddr. initiatorOnly selects the mode the handshake negotiates.
func (f *usageFixture) addConn(
	t *testing.T,
	remoteAddr string,
	inbound, initiatorOnly bool,
) ouroboros.ConnectionId {
	t.Helper()
	remote, err := net.ResolveTCPAddr("tcp", remoteAddr)
	require.NoError(t, err)
	f.nextPort++
	local := &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: f.nextPort}
	var opts []ouroboros.ConnectionOptionFunc
	if initiatorOnly {
		opts = append(opts, ouroboros.WithFullDuplex(false))
	}
	// The pair's server end is the node's side of an inbound connection and
	// its client end is the node's side of an outbound one.
	var conn *ouroboros.Connection
	if inbound {
		conn, _ = newGovernorTestConnectionPair(t, gouroboros_connection.NewConnectionId(
			local,
			remote,
		), opts...)
	} else {
		_, conn = newGovernorTestConnectionPair(t, gouroboros_connection.NewConnectionId(
			remote,
			local,
		), opts...)
	}
	require.True(t, f.cm.AddConnection(conn, inbound, remoteAddr))
	return conn.Id()
}

// attach makes the peer at address hold the connection.
func (f *usageFixture) attach(address string, id ouroboros.ConnectionId) {
	f.pg.mu.Lock()
	defer f.pg.mu.Unlock()
	for _, peer := range f.pg.peers {
		if peer.Address == address {
			peer.Connection = &PeerConnection{Id: id, IsClient: true}
			return
		}
	}
	panic("no peer " + address)
}

func (f *usageFixture) seed(
	address, group string, source PeerSource,
) {
	seedTopologyPeer(
		f.pg, address, connmanager.NormalizePeerAddr(address), group, source,
	)
}

// value returns the gauge with exactly the given labels, and whether the
// series exists.
func (f *usageFixture) value(
	t *testing.T, name string, labels map[string]string,
) (float64, bool) {
	t.Helper()
	families, err := f.reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			got := make(map[string]string, len(m.GetLabel()))
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}
			if len(got) != len(labels) {
				continue
			}
			match := true
			for k, v := range labels {
				if got[k] != v {
					match = false
				}
			}
			if match {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func (f *usageFixture) requireValue(
	t *testing.T, want float64, name string, labels map[string]string,
) {
	t.Helper()
	got, ok := f.value(t, name, labels)
	require.True(t, ok, "series %s%v must exist", name, labels)
	require.Equal(t, want, got, "%s%v", name, labels)
}

func (f *usageFixture) seriesCount(t *testing.T, name string) int {
	t.Helper()
	families, err := f.reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return len(family.GetMetric())
		}
	}
	return 0
}

func connLabels(source, direction, mode string) map[string]string {
	return map[string]string{
		"source": source, "direction": direction, "mode": mode,
	}
}

func TestConnectionUsageCountsBySourceDirectionAndMode(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)

	f.seed("44.0.1.1:3001", "local-root-0", PeerSourceTopologyLocalRoot)
	f.seed("44.0.1.2:3001", "public-root-0", PeerSourceTopologyPublicRoot)
	f.seed("44.0.1.3:51000", "", PeerSourceInboundConn)
	f.attach("44.0.1.1:3001", f.addConn(t, "44.0.1.1:3001", false, false))
	f.attach("44.0.1.2:3001", f.addConn(t, "44.0.1.2:3001", false, true))
	f.attach("44.0.1.3:51000", f.addConn(t, "44.0.1.3:51000", true, false))

	for _, c := range f.cm.PeerConnections() {
		require.Equal(
			t, c.PeerAddr == "44.0.1.2:3001", !c.FullDuplex,
			"fixture must negotiate initiator-only only for the public root",
		)
	}

	f.requireValue(t, 1, usageMetricConnections,
		connLabels("topology-local-root", "outbound", "full_duplex"))
	f.requireValue(t, 1, usageMetricConnections,
		connLabels("topology-public-root", "outbound", "initiator_only"))
	f.requireValue(t, 1, usageMetricConnections,
		connLabels("inbound", "inbound", "full_duplex"))
	f.requireValue(t, 0, usageMetricConnections,
		connLabels("topology-local-root", "inbound", "full_duplex"))
	f.requireValue(t, 0, usageMetricConnections,
		connLabels("gossip", "outbound", "initiator_only"))
	require.Equal(t, 28, f.seriesCount(t, usageMetricConnections),
		"every source, direction and mode series exists from the start")
}

func TestConnectionUsageCountsFollowersAndTxSourcesBySource(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)

	f.seed("44.0.2.1:3001", "local-root-0", PeerSourceTopologyLocalRoot)
	f.seed("44.0.2.2:3001", "", PeerSourceP2PGossip)
	f.seed("44.0.2.3:51000", "", PeerSourceInboundConn)
	local := f.addConn(t, "44.0.2.1:3001", false, false)
	gossip := f.addConn(t, "44.0.2.2:3001", false, false)
	inbound := f.addConn(t, "44.0.2.3:51000", true, false)
	f.attach("44.0.2.1:3001", local)
	f.attach("44.0.2.2:3001", gossip)
	f.attach("44.0.2.3:51000", inbound)
	f.sessions.set(local, true, false)
	f.sessions.set(inbound, true, true)

	src := func(s string) map[string]string { return map[string]string{"source": s} }
	f.requireValue(t, 1, usageMetricFollowing, src("topology-local-root"))
	f.requireValue(t, 1, usageMetricFollowing, src("inbound"))
	f.requireValue(t, 0, usageMetricFollowing, src("gossip"))
	f.requireValue(t, 0, usageMetricSending, src("topology-local-root"))
	f.requireValue(t, 1, usageMetricSending, src("inbound"))
	f.requireValue(t, 0, usageMetricSending, src("gossip"))
	require.Equal(t, len(peerSourceLabels),
		f.seriesCount(t, usageMetricFollowing))
	require.Equal(t, len(peerSourceLabels),
		f.seriesCount(t, usageMetricSending))
}

func TestConnectionUsageLocalRoots(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)

	const (
		solid   = "44.0.3.1:3001" // dialed by us, follows, sends
		silent  = "44.0.3.2:3001" // dialed by us, uses nothing
		pointed = "44.0.3.3:3001" // dialed by us; follows over its own connection
		absent  = "44.0.3.4:3001" // configured, never connected
	)
	f.seed(solid, "local-root-0", PeerSourceTopologyLocalRoot)
	f.seed(silent, "local-root-0", PeerSourceTopologyLocalRoot)
	f.seed(pointed, "local-root-1", PeerSourceTopologyLocalRoot)
	f.seed(absent, "local-root-1", PeerSourceTopologyLocalRoot)

	solidConn := f.addConn(t, solid, false, false)
	f.attach(solid, solidConn)
	f.sessions.set(solidConn, true, true)
	f.attach(silent, f.addConn(t, silent, false, false))
	// The peer holds our outbound connection but follows our chain on a
	// separate connection it opened to us from the same address.
	f.attach(pointed, f.addConn(t, pointed, false, false))
	back := f.addConn(t, pointed, true, true)
	f.sessions.set(back, true, false)

	labels := func(group, ap string) map[string]string {
		return map[string]string{"group": group, "access_point": ap}
	}
	f.requireValue(t, 1, usageMetricRootConn, labels("local-root-0", solid))
	f.requireValue(t, 1, usageMetricRootFollow, labels("local-root-0", solid))
	f.requireValue(t, 1, usageMetricRootSend, labels("local-root-0", solid))
	f.requireValue(t, 1, usageMetricRootConn, labels("local-root-0", silent))
	f.requireValue(t, 0, usageMetricRootFollow, labels("local-root-0", silent))
	f.requireValue(t, 0, usageMetricRootSend, labels("local-root-0", silent))
	f.requireValue(t, 1, usageMetricRootConn, labels("local-root-1", pointed))
	f.requireValue(t, 1, usageMetricRootFollow, labels("local-root-1", pointed))
	f.requireValue(t, 0, usageMetricRootSend, labels("local-root-1", pointed))
	f.requireValue(t, 0, usageMetricRootConn, labels("local-root-1", absent))
	f.requireValue(t, 0, usageMetricRootFollow, labels("local-root-1", absent))
	f.requireValue(t, 0, usageMetricRootSend, labels("local-root-1", absent))
	require.Equal(t, 4, f.seriesCount(t, usageMetricRootConn),
		"one series per configured access point")

	// A root removed from the topology takes its series with it.
	f.pg.mu.Lock()
	kept := f.pg.peers[:0]
	for _, peer := range f.pg.peers {
		if peer.Address != absent {
			kept = append(kept, peer)
		}
	}
	f.pg.peers = kept
	f.pg.mu.Unlock()
	_, ok := f.value(t, usageMetricRootConn, labels("local-root-1", absent))
	require.False(t, ok, "a removed local root must not keep a series")
	require.Equal(t, 3, f.seriesCount(t, usageMetricRootConn))
}

func TestConnectionUsageNonRootPeersHaveNoLocalRootSeries(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)
	f.seed("44.0.4.1:3001", "", PeerSourceP2PGossip)
	f.attach("44.0.4.1:3001", f.addConn(t, "44.0.4.1:3001", false, false))
	require.Zero(t, f.seriesCount(t, usageMetricRootConn))
}

// A re-resolved address can briefly leave two peers carrying one configured
// access point. A duplicate (group, access_point) pair would make every
// scrape fail, so the pair must be reported once.
func TestConnectionUsageDuplicateAccessPointIsReportedOnce(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)
	f.pg.mu.Lock()
	for _, normalized := range []string{"44.0.5.1:3001", "44.0.5.2:3001"} {
		f.pg.peers = append(f.pg.peers, &Peer{
			Address:           "relay.example:3001",
			NormalizedAddress: normalized,
			Source:            PeerSourceTopologyLocalRoot,
			GroupID:           "local-root-0",
		})
	}
	f.pg.mu.Unlock()

	_, err := f.reg.Gather()
	require.NoError(t, err, "a duplicate label pair must not fail the scrape")
	require.Equal(t, 1, f.seriesCount(t, usageMetricRootConn))
}

// Topology loading merges access points that resolve to one endpoint into one
// peer, and an access point listed in two groups is one peer too. Every
// configured (group, access_point) pair keeps its own series and reports the
// state of the peer it merged into.
func TestConnectionUsageLocalRootsMergedByTopologyKeepEverySeries(t *testing.T) {
	t.Parallel()
	f := newUsageFixture(t)

	const (
		spelled = "[2001:db8:0:0::1]:3001" // resolves to merged
		merged  = "[2001:db8::1]:3001"
		shared  = "44.0.6.1:3001" // listed in both groups
	)
	ap := func(addr string) topology.TopologyConfigP2PAccessPoint {
		return topology.TopologyConfigP2PAccessPoint{Address: addr, Port: 3001}
	}
	f.pg.LoadTopologyConfig(&topology.TopologyConfig{
		LocalRoots: []topology.TopologyConfigP2PLocalRoot{
			{
				AccessPoints: []topology.TopologyConfigP2PAccessPoint{
					ap("2001:db8:0:0::1"), ap("2001:db8::1"), ap("44.0.6.1"),
				},
				Valency: 3,
			},
			{
				AccessPoints: []topology.TopologyConfigP2PAccessPoint{
					ap("44.0.6.1"),
				},
				Valency: 1,
			},
		},
	})
	conn := f.addConn(t, merged, false, false)
	f.attach(merged, conn)
	f.sessions.set(conn, true, false)

	labels := func(group, ap string) map[string]string {
		return map[string]string{"group": group, "access_point": ap}
	}
	for _, accessPoint := range []string{spelled, merged} {
		f.requireValue(t, 1, usageMetricRootConn, labels("local-root-0", accessPoint))
		f.requireValue(t, 1, usageMetricRootFollow, labels("local-root-0", accessPoint))
		f.requireValue(t, 0, usageMetricRootSend, labels("local-root-0", accessPoint))
	}
	for _, group := range []string{"local-root-0", "local-root-1"} {
		f.requireValue(t, 0, usageMetricRootConn, labels(group, shared))
	}
	require.Equal(t, 4, f.seriesCount(t, usageMetricRootConn),
		"one series per configured (group, access_point) pair")

	// A reload replaces the configured pairs.
	f.pg.LoadTopologyConfig(&topology.TopologyConfig{
		LocalRoots: []topology.TopologyConfigP2PLocalRoot{{
			AccessPoints: []topology.TopologyConfigP2PAccessPoint{
				ap("2001:db8::1"),
			},
			Valency: 1,
		}},
	})
	f.requireValue(t, 1, usageMetricRootConn, labels("local-root-0", merged))
	require.Equal(t, 1, f.seriesCount(t, usageMetricRootConn))
}
