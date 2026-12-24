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
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"
)

func newInboundIdentityGovernor(t *testing.T) *PeerGovernor {
	t.Helper()
	return NewPeerGovernor(PeerGovernorConfig{
		Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:        event.NewEventBus(nil, nil),
		PromRegistry:    prometheus.NewRegistry(),
		InboundCooldown: 5 * time.Minute,
		DenyDuration:    time.Minute,
	})
}

func inboundArrival(t *testing.T, remote string) event.Event {
	t.Helper()
	localAddr, err := net.ResolveTCPAddr("tcp", "44.0.0.9:3001")
	require.NoError(t, err)
	remoteAddr, err := net.ResolveTCPAddr("tcp", remote)
	require.NoError(t, err)
	return event.Event{
		Type: connmanager.InboundConnectionEventType,
		Data: connmanager.InboundConnectionEvent{
			ConnectionId: gouroboros_connection.NewConnectionId(
				localAddr,
				remoteAddr,
			),
			LocalAddr:  localAddr,
			RemoteAddr: remoteAddr,
			NormalizedRemoteAddr: connmanager.NormalizePeerAddr(
				remoteAddr.String(),
			),
		},
	}
}

func deniedInboundCount(pg *PeerGovernor) float64 {
	return promtestutil.ToFloat64(
		pg.metrics.inboundLifecycle.WithLabelValues("denied"),
	)
}

func connectInboundIdentityPeer(
	pg *PeerGovernor,
	idx int,
	remoteIP net.IP,
	remotePort int,
) ouroboros.ConnectionId {
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{
			IP:   net.IPv4(44, 0, 0, 9),
			Port: 3001,
		},
		&net.TCPAddr{IP: remoteIP, Port: remotePort},
	)
	pg.mu.Lock()
	defer pg.mu.Unlock()
	pg.peers[idx].Connection = &PeerConnection{Id: connId, IsClient: true}
	pg.withholdDeniedUpstreamLocked(pg.peers[idx])
	return connId
}

// Denying an inbound peer must not turn its host away: the peer may be a
// downstream consumer that dials us from a fresh source port, and refusing
// the connection cuts it off. Inbound-only records are never a chain
// selection source, so there is no upstream role to withhold from them.
func TestInboundHostDenialDoesNotRefuseArrival(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.IPv4(44, 0, 0, 9), Port: 3001},
		&net.TCPAddr{IP: net.IPv4(44, 0, 0, 1), Port: 3001},
	)
	pg.mu.Lock()
	pg.peers[0].Connection = &PeerConnection{Id: connId, IsClient: true}
	pg.mu.Unlock()
	first := inboundArrival(t, "44.0.0.1:51000")
	pg.handleInboundConnectionEvent(first)
	require.Equal(t, 2, len(pg.GetPeers()))

	pg.DenyPeer("44.0.0.1:3001", time.Minute)

	for port := 51001; port < 51006; port++ {
		pg.handleInboundConnectionEvent(
			inboundArrival(t, fmt.Sprintf("44.0.0.1:%d", port)),
		)
	}
	assert.Equal(
		t,
		float64(0),
		deniedInboundCount(pg),
		"a host denied on one source port must still be admitted on another",
	)
	assert.Equal(t, 7, len(pg.GetPeers()), "each transport identity is retained")
	peers := pg.GetPeers()
	for _, peer := range peers {
		assert.Empty(t, peer.InboundTopologyMatch,
			"same-host arrivals must not inherit topology privileges")
	}
	require.NotNil(t, peers[0].Connection)
	assert.True(
		t,
		sameConnectionId(connId, peers[0].Connection.Id),
		"host-scoped denial must leave the existing peer connection intact",
	)
}

// A disconnected inbound peer does not capture an unrelated arrival from a
// different source port on the same NAT gateway.
func TestInboundDisconnectedPeerDoesNotCaptureSharedNATArrival(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	pg.mu.Lock()
	pg.peers = append(pg.peers, &Peer{
		Address:                "44.0.0.1:51000",
		NormalizedAddress:      "44.0.0.1:51000",
		Source:                 PeerSourceInboundConn,
		State:                  PeerStateCold,
		FirstSeen:              time.Now().Add(-time.Hour),
		LastInboundDisconnect:  time.Now(),
		InboundShortLivedCount: 3,
	})
	pg.mu.Unlock()

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51001"))

	assert.Equal(t, float64(0), deniedInboundCount(pg))
	peers := pg.GetPeers()
	require.Equal(t, 2, len(peers))
	assert.False(
		t,
		peers[1].InboundConnectedAt.IsZero(),
		"the arrival must get an identity distinct from another NAT peer",
	)
}

// A reconnect from the same transport identity reuses its disconnected record,
// so its short-session history remains effective.
func TestInboundExactRecordReuseKeepsShortSessionHistory(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	pg.mu.Lock()
	pg.peers = append(pg.peers, &Peer{
		Address:                "44.0.0.1:51000",
		NormalizedAddress:      "44.0.0.1:51000",
		Source:                 PeerSourceInboundConn,
		State:                  PeerStateCold,
		FirstSeen:              time.Now().Add(-time.Hour),
		LastInboundDisconnect:  time.Now().Add(-5 * time.Second),
		InboundShortLivedCount: 1,
	})
	pg.mu.Unlock()

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51000"))

	peers := pg.GetPeers()
	require.Equal(t, 1, len(peers))
	assert.Equal(t, uint32(1), peers[0].InboundShortLivedCount)
}

func closeInbound(
	t *testing.T,
	pg *PeerGovernor,
	peerIdx int,
	arrival event.Event,
	closeErr error,
) {
	t.Helper()
	connId := arrival.Data.(connmanager.InboundConnectionEvent).ConnectionId
	pg.mu.Lock()
	pg.peers[peerIdx].Connection = &PeerConnection{Id: connId, IsClient: true}
	pg.mu.Unlock()
	pg.handleConnectionClosedEvent(event.Event{
		Type: connmanager.ConnectionClosedEventType,
		Data: connmanager.ConnectionClosedEvent{
			ConnectionId: connId,
			Error:        closeErr,
		},
	})
}

// A peer that completes the handshake and disconnects reaches this node as a
// close with no error, because the connection layer suppresses the close
// error when every protocol is still idle. Those sessions are the flapping
// pattern and must accumulate.
func TestInboundShortSessionCleanCloseIsCounted(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	for range 4 {
		arrival := inboundArrival(t, "44.0.0.1:51000")
		pg.handleInboundConnectionEvent(arrival)
		closeInbound(t, pg, 0, arrival, nil)
	}
	peers := pg.GetPeers()
	require.Equal(t, 1, len(peers))
	assert.Equal(t, uint32(4), peers[0].InboundShortLivedCount)
}

// A short session the peer ended with an error counts as well.
func TestInboundShortSessionEndedByPeerErrorIsCounted(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	for range 3 {
		arrival := inboundArrival(t, "44.0.0.1:51000")
		pg.handleInboundConnectionEvent(arrival)
		closeInbound(t, pg, 0, arrival, io.ErrUnexpectedEOF)
	}
	peers := pg.GetPeers()
	require.Equal(t, 1, len(peers))
	assert.Equal(t, uint32(3), peers[0].InboundShortLivedCount)
}

func TestInboundShortSessionPortRotationHitsHostBackstop(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	limit := pg.inboundHostChurnLimit()
	hostKey := inboundFlapHostKey("44.0.0.1:51000")
	pg.mu.Lock()
	pg.inboundHostChurn[hostKey] = inboundHostChurnRecord{
		shortLivedCount: uint32(limit - 1),
		windowStarted:   time.Now(),
		expiresAt:       time.Now().Add(pg.config.InboundCooldown),
	}
	pg.mu.Unlock()

	arrival := inboundArrival(t, "44.0.0.1:51000")
	pg.handleInboundConnectionEvent(arrival)
	closeInbound(t, pg, 0, arrival, nil)
	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51001"))

	assert.Equal(t, float64(1), deniedInboundCount(pg))
	require.Len(t, pg.GetPeers(), 1)
}

func TestInboundIPv6RotationWithinPrefixHitsHostBackstop(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	limit := pg.inboundHostChurnLimit()
	hostKey := inboundFlapHostKey("[2001:db8:1::1]:51000")
	pg.mu.Lock()
	pg.inboundHostChurn[hostKey] = inboundHostChurnRecord{
		shortLivedCount: uint32(limit - 1),
		windowStarted:   time.Now(),
		expiresAt:       time.Now().Add(pg.config.InboundCooldown),
	}
	pg.mu.Unlock()

	arrival := inboundArrival(t, "[2001:db8:1::2]:51001")
	pg.handleInboundConnectionEvent(arrival)
	closeInbound(t, pg, 0, arrival, nil)
	pg.handleInboundConnectionEvent(
		inboundArrival(t, "[2001:db8:1::1]:51002"),
	)

	assert.Equal(t, float64(1), deniedInboundCount(pg))
	require.Len(t, pg.GetPeers(), 1)
}

func TestInboundHostChurnActiveCooldownSurvivesWindowExpiry(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	now := time.Now()
	hostKey := inboundFlapHostKey("44.0.0.1:51000")
	windowStarted := now.Add(-2 * pg.config.InboundCooldown)
	pg.inboundHostChurn[hostKey] = inboundHostChurnRecord{
		shortLivedCount: uint32(pg.inboundHostChurnLimit()),
		windowStarted:   windowStarted,
		cooldownUntil:   now.Add(pg.config.InboundCooldown / 2),
		expiresAt:       now.Add(pg.config.InboundCooldown / 2),
	}

	pg.rememberInboundHostChurnLocked(&Peer{
		NormalizedAddress: "44.0.0.1:51000",
	}, now)

	record := pg.inboundHostChurn[hostKey]
	assert.Equal(t, windowStarted, record.windowStarted)
	assert.Equal(
		t,
		uint32(pg.inboundHostChurnLimit()+1),
		record.shortLivedCount,
	)
	assert.Equal(t, now.Add(pg.config.InboundCooldown), record.cooldownUntil)
}

func TestInboundHostChurnCapacityFailsClosed(t *testing.T) {
	t.Parallel()
	now := time.Now()
	pg := newInboundIdentityGovernor(t)
	pg.mu.Lock()
	for i := range pg.maxPeerListSize() {
		pg.inboundHostChurn[fmt.Sprintf("host-%d", i)] =
			inboundHostChurnRecord{expiresAt: now.Add(time.Minute)}
	}
	pg.mu.Unlock()

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51000"))
	assert.Equal(t, float64(1), deniedInboundCount(pg))
	assert.Empty(t, pg.GetPeers())

	pg.mu.Lock()
	expired := pg.inboundHostChurn["host-0"]
	expired.expiresAt = time.Now().Add(-time.Second)
	pg.inboundHostChurn["host-0"] = expired
	pg.mu.Unlock()
	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.2:51000"))
	assert.Equal(t, float64(1), deniedInboundCount(pg))
	require.Len(t, pg.GetPeers(), 1)

	topologyPG := newInboundIdentityGovernor(t)
	topologyPG.mu.Lock()
	for i := range topologyPG.maxPeerListSize() {
		topologyPG.inboundHostChurn[fmt.Sprintf("host-%d", i)] =
			inboundHostChurnRecord{expiresAt: now.Add(time.Minute)}
	}
	topologyPG.mu.Unlock()
	seedTopologyPeer(
		topologyPG, "44.0.0.3:3001", "44.0.0.3:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)
	topologyPG.handleInboundConnectionEvent(
		inboundArrival(t, "44.0.0.3:3001"),
	)
	assert.Equal(t, float64(0), deniedInboundCount(topologyPG))
	require.Len(t, topologyPG.GetPeers(), 1)
}

func TestInboundStableNATPeerDoesNotSpendHostBackstop(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	arrival := inboundArrival(t, "44.0.0.1:51000")
	pg.handleInboundConnectionEvent(arrival)
	pg.mu.Lock()
	pg.peers[0].InboundConnectedAt = time.Now().Add(
		-minStableConnectionDuration,
	)
	pg.mu.Unlock()
	closeInbound(t, pg, 0, arrival, nil)

	pg.mu.Lock()
	_, tracked := pg.inboundHostChurn[inboundFlapHostKey("44.0.0.1:51000")]
	pg.mu.Unlock()
	assert.False(t, tracked)
	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51001"))
	assert.Equal(t, float64(0), deniedInboundCount(pg))
}

// Pruning a flapping warm peer cools down that transport identity without
// refusing another peer that arrives through the same NAT gateway.
func TestInboundFlappingPruneDoesNotCooldownSharedNAT(t *testing.T) {
	t.Parallel()
	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:          event.NewEventBus(nil, nil),
		PromRegistry:      prometheus.NewRegistry(),
		InboundPruneAfter: time.Minute,
		InboundCooldown:   2 * time.Minute,
		DenyDuration:      30 * time.Second,
	})
	now := time.Now()
	pg.mu.Lock()
	pg.peers = []*Peer{{
		Address:                "44.0.0.1:51000",
		NormalizedAddress:      "44.0.0.1:51000",
		Source:                 PeerSourceInboundConn,
		State:                  PeerStateWarm,
		FirstSeen:              now.Add(-time.Hour),
		LastActivity:           now.Add(-time.Hour),
		LastInboundDisconnect:  now.Add(-30 * time.Second),
		InboundShortLivedCount: 4,
	}}
	pg.mu.Unlock()
	pg.reconcile(t.Context())
	require.Equal(t, 0, len(pg.GetPeers()), "flapping peer is pruned")

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51001"))
	assert.Equal(t, float64(0), deniedInboundCount(pg))
	require.Len(t, pg.GetPeers(), 1)

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51000"))
	assert.Equal(t, float64(1), deniedInboundCount(pg))
	require.Len(t, pg.GetPeers(), 1)

	pg.mu.Lock()
	flapKey := "44.0.0.1:51000"
	history := pg.inboundFlapHistory[flapKey]
	require.Equal(t, uint32(4), history.shortLivedCount)
	history.cooldownUntil = time.Now().Add(-time.Second)
	pg.inboundFlapHistory[flapKey] = history
	pg.denyList["44.0.0.1:51000"] = time.Now().Add(-time.Second)
	pg.mu.Unlock()

	arrival := inboundArrival(t, "44.0.0.1:51000")
	pg.handleInboundConnectionEvent(arrival)
	peers := pg.GetPeers()
	require.Len(t, peers, 2)
	assert.Equal(t, uint32(4), peers[1].InboundShortLivedCount)
	pg.mu.Lock()
	flapping, _ := pg.inboundFlappingStateLocked(pg.peers[1], time.Now())
	pg.mu.Unlock()
	assert.False(t, flapping, "the admitted session can prove stability")
	closeInbound(t, pg, 1, arrival, nil)
	peers = pg.GetPeers()
	require.Len(t, peers, 2)
	assert.Equal(t, uint32(5), peers[1].InboundShortLivedCount)
}

// A denied topology peer that reconnects from a new source port keeps its
// connection but is not a chain selection source; an undenied one is.
func TestWithholdDeniedUpstreamKeepsConnectionOutOfChainSelection(
	t *testing.T,
) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)
	arrival := inboundArrival(t, "44.0.0.1:51001")
	connId := arrival.Data.(connmanager.InboundConnectionEvent).ConnectionId
	attach := func() {
		pg.mu.Lock()
		defer pg.mu.Unlock()
		pg.peers[0].Connection = &PeerConnection{Id: connId, IsClient: true}
		pg.withholdDeniedUpstreamLocked(pg.peers[0])
	}

	attach()
	assert.True(t, pg.IsChainSelectionEligible(connId), "control: not denied")

	pg.DenyPeer("44.0.0.1:3001", time.Minute)
	attach()
	assert.False(t, pg.IsChainSelectionEligible(connId))
	assert.NotNil(t, pg.peers[0].Connection, "the connection stays open")
}

// A denial on a topology peer's configured address does not follow the host
// to another source port: the arrival is a fresh inbound identity, admitted
// rather than closed, and never inherits the topology peer's identity.
func TestInboundTopologyDenialDoesNotRefuseArrival(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)
	pg.DenyPeer("44.0.0.1:3001", time.Minute)

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.1:51001"))

	assert.Equal(t, float64(0), deniedInboundCount(pg))
	peers := pg.GetPeers()
	require.Len(t, peers, 2)
	assert.True(t, peers[0].InboundConnectedAt.IsZero())
	assert.Empty(t, peers[1].InboundTopologyMatch)
	assert.True(t, PeerSourceInboundConn == peers[1].Source)
}

// A peer denied while connected stays withheld from chain selection, and a
// reconnect from a new source port is a separate inbound-only identity that is
// never chain-selection eligible, so selection recovers on the honest peer.
func TestDeniedPeerStaysWithheldAcrossSourcePorts(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"bad-root", PeerSourceTopologyPublicRoot,
	)
	seedTopologyPeer(
		pg, "44.0.0.2:3001", "44.0.0.2:3001",
		"honest-root", PeerSourceTopologyPublicRoot,
	)
	badId := connectInboundIdentityPeer(
		pg, 0, net.IPv4(44, 0, 0, 1), 51000,
	)
	honestId := connectInboundIdentityPeer(
		pg, 1, net.IPv4(44, 0, 0, 2), 3001,
	)
	require.True(t, pg.IsChainSelectionEligible(badId), "control")
	require.True(t, pg.IsChainSelectionEligible(honestId), "control")

	pg.DenyPeer(badId.RemoteAddr.String(), time.Minute)
	assert.False(t, pg.IsChainSelectionEligible(badId))

	for port := 51001; port < 51004; port++ {
		arrival := inboundArrival(t, fmt.Sprintf("44.0.0.1:%d", port))
		pg.handleInboundConnectionEvent(arrival)
		reconnectId := arrival.Data.(connmanager.InboundConnectionEvent).ConnectionId
		assert.False(
			t,
			pg.IsChainSelectionEligible(reconnectId),
			"reconnect from source port %d is not an upstream",
			port,
		)
		assert.False(t, pg.IsChainSelectionEligible(badId))
		assert.True(
			t,
			pg.IsChainSelectionEligible(honestId),
			"the honest peer remains the eligible upstream",
		)
	}
}

func TestStalePortDenialDoesNotCollapseSharedTopologyHost(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"first-root", PeerSourceTopologyPublicRoot,
	)
	seedTopologyPeer(
		pg, "44.0.0.1:3002", "44.0.0.1:3002",
		"second-root", PeerSourceTopologyPublicRoot,
	)
	first := connectInboundIdentityPeer(pg, 0, net.IPv4(44, 0, 0, 1), 51001)
	second := connectInboundIdentityPeer(pg, 1, net.IPv4(44, 0, 0, 1), 51002)

	pg.DenyPeer("44.0.0.1:51000", time.Minute)

	assert.True(t, pg.IsChainSelectionEligible(first))
	assert.True(t, pg.IsChainSelectionEligible(second))
}

func TestStalePortDenialDoesNotDenyUnrelatedPeerOnSharedHost(t *testing.T) {
	t.Parallel()
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.1:3001", "44.0.0.1:3001",
		"bad-root", PeerSourceTopologyPublicRoot,
	)
	pg.peers = append(pg.peers, &Peer{
		Address:           "44.0.0.1:3002",
		NormalizedAddress: "44.0.0.1:3002",
		Source:            PeerSourceP2PGossip,
	})
	bad := connectInboundIdentityPeer(pg, 0, net.IPv4(44, 0, 0, 1), 51001)
	unrelated := connectInboundIdentityPeer(
		pg, 1, net.IPv4(44, 0, 0, 1), 51002,
	)

	pg.DenyPeer("44.0.0.1:51000", time.Minute)

	assert.True(t, pg.IsChainSelectionEligible(bad))
	assert.True(t, pg.IsChainSelectionEligible(unrelated))
}

// A topology peer configured by DNS name is resolved once at load. When the
// name later resolves to a different address, an inbound connection from that
// address must still be attributed to the topology peer, not recorded as an
// unsolicited inbound peer that chain selection ignores.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestInboundFromReresolvedTopologyNameKeepsTopologyIdentity(t *testing.T) {
	const name = "relay.topology.test:3001"
	tests := []struct {
		name      string
		resolveTo string
		remote    string
		matched   bool
	}{
		{"name now resolves to the connecting address", "44.0.0.2", "44.0.0.2:3001", true},
		{"name resolves elsewhere", "44.0.0.3", "44.0.0.2:3001", false},
		{"port differs from the configured port", "44.0.0.2", "44.0.0.2:51000", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dns := usePeerDNS(t)
			dns.setAddresses("relay.topology.test", net.ParseIP(tc.resolveTo))
			pg := newInboundIdentityGovernor(t)
			// Resolved to 44.0.0.1 when the topology was loaded.
			seedTopologyPeer(
				pg, name, "44.0.0.1:3001",
				"local-root-0", PeerSourceTopologyLocalRoot,
			)

			pg.handleInboundConnectionEvent(inboundArrival(t, tc.remote))

			peers := pg.GetPeers()
			if !tc.matched {
				require.Len(t, peers, 2)
				assert.EqualValues(t, PeerSourceInboundConn, peers[1].Source)
				assert.Empty(t, peers[0].InboundTopologyMatch)
				return
			}
			require.Len(t, peers, 1,
				"the inbound must not create a second, inbound-only peer")
			assert.EqualValues(t, PeerSourceTopologyLocalRoot, peers[0].Source)
			assert.Equal(t, "local-root-0", peers[0].InboundTopologyMatch)
			assert.False(t, peers[0].InboundConnectedAt.IsZero())
			assert.True(t, chainSelectionEligible(
				peers[0].Source, &PeerConnection{IsClient: true},
			))
		})
	}
}

// The topology re-resolution runs on the serial inbound event handler. A name
// whose lookup hangs must cost that handler one lookup deadline per negative
// cache period, not one per inbound arrival, and a governor that is shutting
// down must not wait for the lookup at all.
func TestInboundReresolveHungTopologyNameDoesNotStallEveryArrival(t *testing.T) {
	newGovernor := func(t *testing.T) *PeerGovernor {
		t.Helper()
		pg := NewPeerGovernor(PeerGovernorConfig{
			Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
			PromRegistry:    prometheus.NewRegistry(),
			InboundCooldown: 5 * time.Minute,
			DenyDuration:    time.Minute,
		})
		seedTopologyPeer(
			pg, "relay.topology.test:3001", "44.0.0.1:3001",
			"local-root-0", PeerSourceTopologyLocalRoot,
		)
		return pg
	}
	handled := func(pg *PeerGovernor, remote string) <-chan struct{} {
		done := make(chan struct{})
		evt := inboundArrival(t, remote)
		go func() {
			defer close(done)
			pg.handleInboundConnectionEvent(evt)
		}()
		return done
	}
	requireDone := func(t *testing.T, done <-chan struct{}, msg string) {
		t.Helper()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Fatal(msg)
		}
	}

	t.Run("failed lookup is negatively cached", func(t *testing.T) {
		testPeerDNSWithClock(t, func(t *testing.T) {
			started := blockPeerDNS(t)
			pg := newGovernor(t)

			first := handled(pg, "44.0.0.5:3001")
			<-started
			time.Sleep(dialDNSResolveTimeout)
			requireDone(t, first, "the first lookup must end at its deadline")

			second := handled(pg, "44.0.0.6:3001")
			requireDone(t, second,
				"a name that just failed to resolve must not be looked up again")
		})
	})

	t.Run("fast lookup failure is retried on the next arrival", func(t *testing.T) {
		dns := usePeerDNS(t)
		pg := newGovernor(t)

		// No record yet: the name fails to resolve without hanging.
		<-handled(pg, "44.0.0.2:3001")
		dns.setAddresses("relay.topology.test", net.ParseIP("44.0.0.2"))
		<-handled(pg, "44.0.0.2:3001")

		peers := pg.GetPeers()
		require.NotEmpty(t, peers)
		assert.Equal(t, "local-root-0", peers[0].InboundTopologyMatch,
			"a name that briefly failed to resolve must still be matched")
	})

	t.Run("shutdown cancels the lookup", func(t *testing.T) {
		testPeerDNSWithClock(t, func(t *testing.T) {
			started := blockPeerDNS(t)
			pg := newGovernor(t)
			ctx, cancel := context.WithCancel(context.Background())
			pg.mu.Lock()
			pg.ctx = ctx
			pg.mu.Unlock()

			done := handled(pg, "44.0.0.5:3001")
			<-started
			cancel()
			requireDone(t, done, "a stopping governor must not wait for DNS")
			assert.False(t, pg.topologyNegativeDNSCached("relay.topology.test"),
				"a canceled lookup says nothing about the name")
		})
	})
}

// An arrival that exactly matches a topology peer already has its identity.
// The serial inbound handler must not wait on lookups of other topology names
// configured on the same port.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestInboundExactTopologyMatchSkipsReresolution(t *testing.T) {
	dns := usePeerDNS(t)
	dns.setAddresses("relay.topology.test", net.ParseIP("44.0.0.7"))
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(
		pg, "44.0.0.2:3001", "44.0.0.2:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)
	seedTopologyPeer(
		pg, "relay.topology.test:3001", "44.0.0.1:3001",
		"local-root-1", PeerSourceTopologyLocalRoot,
	)

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.2:3001"))

	assert.Zero(t, dns.count(dnsmessage.TypeA, "relay.topology.test"),
		"an exact topology match must not trigger topology re-resolution")
	peers := pg.GetPeers()
	require.Len(t, peers, 2)
	assert.Equal(t, "local-root-0", peers[0].InboundTopologyMatch)
}

// Identity precedence: an exact topology match, then a topology peer whose
// name re-resolves to the remote, then an exact match on any other peer.
func TestResolveInboundIdentityReboundPrecedence(t *testing.T) {
	t.Parallel()
	const (
		name   = "relay.topology.test:3001"
		remote = "44.0.0.2:3001"
	)
	rebound := map[string]struct{}{name: {}}
	tests := []struct {
		name      string
		seed      func(pg *PeerGovernor)
		rebound   map[string]struct{}
		wantIdx   int
		wantGroup string
	}{
		{
			name: "exact topology match beats an earlier rebound match",
			seed: func(pg *PeerGovernor) {
				seedTopologyPeer(pg, name, "44.0.0.1:3001",
					"local-root-0", PeerSourceTopologyLocalRoot)
				seedTopologyPeer(pg, remote, remote,
					"local-root-1", PeerSourceTopologyLocalRoot)
			},
			rebound:   rebound,
			wantIdx:   1,
			wantGroup: "local-root-1",
		},
		{
			name: "rebound topology match beats an earlier inbound-only record",
			seed: func(pg *PeerGovernor) {
				seedTopologyPeer(pg, remote, remote, "", PeerSourceInboundConn)
				seedTopologyPeer(pg, name, "44.0.0.1:3001",
					"local-root-0", PeerSourceTopologyLocalRoot)
			},
			rebound:   rebound,
			wantIdx:   1,
			wantGroup: "local-root-0",
		},
		{
			name: "exact inbound-only record is the fallback",
			seed: func(pg *PeerGovernor) {
				seedTopologyPeer(pg, name, "44.0.0.1:3001",
					"local-root-0", PeerSourceTopologyLocalRoot)
				seedTopologyPeer(pg, remote, remote, "", PeerSourceInboundConn)
			},
			wantIdx:   1,
			wantGroup: "",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			pg := newInboundIdentityGovernor(t)
			tc.seed(pg)
			pg.mu.Lock()
			idx, group := pg.resolveInboundIdentityRebound(
				remote, remote, tc.rebound,
			)
			pg.mu.Unlock()
			assert.Equal(t, tc.wantIdx, idx)
			assert.Equal(t, tc.wantGroup, group)
		})
	}
}

// A topology peer that connected from its new address before its DNS record
// changed leaves an inbound-only record at that address. Once the name
// resolves there, a later arrival belongs to the topology peer.
//
// Not t.Parallel: usePeerDNS replaces the process-wide net.DefaultResolver.
func TestInboundReresolvedTopologyBeatsEarlierInboundOnlyRecord(t *testing.T) {
	dns := usePeerDNS(t)
	dns.setAddresses("relay.topology.test", net.ParseIP("44.0.0.2"))
	pg := newInboundIdentityGovernor(t)
	seedTopologyPeer(pg, "44.0.0.2:3001", "44.0.0.2:3001", "",
		PeerSourceInboundConn)
	seedTopologyPeer(
		pg, "relay.topology.test:3001", "44.0.0.1:3001",
		"local-root-0", PeerSourceTopologyLocalRoot,
	)

	pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.2:3001"))

	peers := pg.GetPeers()
	require.Len(t, peers, 2)
	assert.True(t, peers[0].InboundConnectedAt.IsZero(),
		"the inbound-only record must not take the arrival")
	assert.False(t, peers[1].InboundConnectedAt.IsZero())
	assert.Equal(t, "local-root-0", peers[1].InboundTopologyMatch)
}

// Topology re-resolution and ledger relay discovery keep separate negative
// caches: a failure cached by either path must not suppress the other.
//
// Not t.Parallel: the DNS fixtures replace the process-wide resolver.
func TestInboundReresolveNegativeCacheIsSeparateFromLedger(t *testing.T) {
	t.Run("ledger failure does not suppress topology re-resolution", func(t *testing.T) {
		dns := usePeerDNS(t)
		pg := newInboundIdentityGovernor(t)
		seedTopologyPeer(
			pg, "relay.topology.test:3001", "44.0.0.1:3001",
			"local-root-0", PeerSourceTopologyLocalRoot,
		)
		// Ledger discovery fails fast on the same hostname and caches it.
		pg.resolveLedgerDiscoveryAddress(
			context.Background(), "relay.topology.test:3001",
		)
		require.True(t, pg.negativeDNSCached("relay.topology.test"))
		dns.setAddresses("relay.topology.test", net.ParseIP("44.0.0.2"))

		pg.handleInboundConnectionEvent(inboundArrival(t, "44.0.0.2:3001"))

		peers := pg.GetPeers()
		require.Len(t, peers, 1)
		assert.Equal(t, "local-root-0", peers[0].InboundTopologyMatch)
	})

	t.Run("topology timeout does not suppress ledger resolution", func(t *testing.T) {
		testPeerDNSWithClock(t, func(t *testing.T) {
			started := blockPeerDNS(t)
			// No event bus: its workers would outlive the synctest bubble.
			pg := NewPeerGovernor(PeerGovernorConfig{
				Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
				PromRegistry:    prometheus.NewRegistry(),
				InboundCooldown: 5 * time.Minute,
				DenyDuration:    time.Minute,
			})
			seedTopologyPeer(
				pg, "relay.topology.test:3001", "44.0.0.1:3001",
				"local-root-0", PeerSourceTopologyLocalRoot,
			)
			inbound := make(chan struct{})
			evt := inboundArrival(t, "44.0.0.5:3001")
			go func() {
				defer close(inbound)
				pg.handleInboundConnectionEvent(evt)
			}()
			<-started
			time.Sleep(dialDNSResolveTimeout)
			synctest.Wait()
			select {
			case <-inbound:
			default:
				t.Fatal("the inbound lookup must end at its deadline")
			}

			ledger := make(chan struct{})
			go func() {
				defer close(ledger)
				pg.resolveLedgerDiscoveryAddress(
					context.Background(), "relay.topology.test:3001",
				)
			}()
			synctest.Wait()
			select {
			case <-ledger:
				t.Error("ledger discovery must look the name up itself")
			default:
			}
			time.Sleep(dialDNSResolveTimeout)
			<-ledger
		})
	})
}
