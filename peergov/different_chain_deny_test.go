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
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	"github.com/blinklabs-io/gouroboros/protocol/handshake"
	"github.com/stretchr/testify/require"
)

func newDifferentChainTestPeer(
	pg *PeerGovernor,
	source PeerSource,
) (*Peer, connmanager.ConnectionClosedEvent) {
	id := outboundTestConnId()
	peer := &Peer{
		Address:           "192.168.12.101:3003",
		NormalizedAddress: "192.168.12.101:3003",
		Source:            source,
		State:             PeerStateHot,
		Connection:        &PeerConnection{Id: id, IsClient: true},
		ConnectedAt:       time.Now().Add(-time.Second),
		// Suppress the reconnect goroutine; the close accounting and the
		// denial are what is observed.
		Reconnecting: true,
	}
	pg.mu.Lock()
	pg.peers = []*Peer{peer}
	pg.mu.Unlock()
	return peer, connmanager.ConnectionClosedEvent{ConnectionId: id}
}

// A peer proven to be on a different chain is denied for the long
// network-mismatch bound, stays cold in the known set, is not redialed after
// its connection closes.
func TestDenyDifferentChainPeerStopsRedial(t *testing.T) {
	t.Parallel()

	for _, source := range []PeerSource{
		PeerSourceP2PGossip,
		PeerSourceP2PLedger,
	} {
		t.Run(source.String(), func(t *testing.T) {
			t.Parallel()
			pg := NewPeerGovernor(PeerGovernorConfig{
				Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			})
			peer, closed := newDifferentChainTestPeer(pg, source)

			require.True(t, pg.DenyDifferentChainPeer(closed.ConnectionId))
			require.True(t, pg.IsDenied(peer.Address))

			pg.mu.Lock()
			expiry := pg.differentChainDenyList[peer.NormalizedAddress]
			pg.mu.Unlock()
			require.Greater(
				t,
				time.Until(expiry),
				time.Hour,
				"a different-chain denial must outlast the ordinary deny duration",
			)

			pg.handleConnectionClosedEvent(event.NewEvent(
				connmanager.ConnectionClosedEventType, closed,
			))
			pg.mu.Lock()
			shortLived := peer.OutboundShortLivedCount
			delay := peer.ReconnectDelay
			state := peer.State
			known := len(pg.peers)
			pg.mu.Unlock()
			require.Zero(t, shortLived,
				"a denied peer must not enter the short-lived redial backoff")
			require.Zero(t, delay)
			require.Equal(t, PeerStateCold, state)
			require.Equal(t, 1, known,
				"the peer stays in the known set, held cold")

			// Rediscovery cannot re-add it while the denial holds.
			pg.mu.Lock()
			pg.peers = nil
			pg.mu.Unlock()
			require.False(t, pg.addLedgerPeerContext(
				t.Context(), peer.Address, 0, false, "",
			))
		})
	}
}

// Control: the same close without a denial takes the short-lived redial
// backoff, so the assertions above observe the denial and nothing else.
func TestDifferentChainPeerCloseWithoutDenialBacksOff(t *testing.T) {
	t.Parallel()

	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	peer, closed := newDifferentChainTestPeer(pg, PeerSourceP2PGossip)
	pg.handleConnectionClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType, closed,
	))
	pg.mu.Lock()
	defer pg.mu.Unlock()
	require.Equal(t, uint32(1), peer.OutboundShortLivedCount)
	require.False(t, pg.isPeerDeniedLocked(peer))
}

// A peer the operator configured is never denied as a different chain.
func TestDenyDifferentChainPeerSparesTopologyPeers(t *testing.T) {
	t.Parallel()

	for _, source := range []PeerSource{
		PeerSourceTopologyLocalRoot,
		PeerSourceTopologyPublicRoot,
		PeerSourceTopologyBootstrapPeer,
	} {
		t.Run(source.String(), func(t *testing.T) {
			t.Parallel()
			pg := NewPeerGovernor(PeerGovernorConfig{
				Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
			})
			peer, closed := newDifferentChainTestPeer(pg, source)

			require.False(t, pg.DenyDifferentChainPeer(closed.ConnectionId))
			require.False(t, pg.IsDenied(peer.Address))
			pg.mu.Lock()
			defer pg.mu.Unlock()
			require.False(t, pg.isPeerDeniedLocked(peer))
			require.Empty(t, pg.differentChainDenyList)
		})
	}
}

// A connection that maps to no known peer denies nothing.
func TestDenyDifferentChainPeerUnknownConnection(t *testing.T) {
	t.Parallel()

	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	require.False(t, pg.DenyDifferentChainPeer(outboundTestConnId()))
	require.Empty(t, pg.differentChainDenyList)
}

// A different-chain denial is keyed on endpoints, and a topology peer can sit
// on the same endpoint as the denied peer (its hostname resolves to that
// IP:port). The operator's peer must stay dialable, re-addable and admitted
// inbound, while discovered peers on that endpoint stay denied.
func TestDifferentChainDenialSparesTopologyPeerOnSameEndpoint(t *testing.T) {
	t.Parallel()

	const endpoint = "44.0.0.1:3001"
	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("44.0.0.250"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("44.0.0.1"), Port: 3001},
	)
	gossip := &Peer{
		Address:           endpoint,
		NormalizedAddress: endpoint,
		Source:            PeerSourceP2PGossip,
		State:             PeerStateHot,
		Connection:        &PeerConnection{Id: connId, IsClient: true},
		Reconnecting:      true,
	}
	topology := &Peer{
		Address:           "relay.topology.example:3001",
		NormalizedAddress: endpoint,
		Source:            PeerSourceTopologyLocalRoot,
		State:             PeerStateCold,
		Reconnecting:      true,
	}
	pg.mu.Lock()
	pg.peers = []*Peer{gossip, topology}
	pg.mu.Unlock()

	require.True(t, pg.DenyDifferentChainPeer(connId))

	pg.mu.Lock()
	gossipDenied := pg.isPeerDeniedLocked(gossip)
	topologyDenied := pg.isPeerDeniedLocked(topology)
	pg.mu.Unlock()
	require.True(t, gossipDenied)
	require.False(t, topologyDenied,
		"a topology peer on the denied endpoint must stay dialable")
	require.False(t, pg.IsDenied(topology.Address))

	// The endpoint is admitted inbound when it is the topology peer's.
	pg.mu.Lock()
	pg.peers = []*Peer{topology}
	pg.mu.Unlock()
	pg.handleInboundConnectionEvent(event.NewEvent(
		connmanager.InboundConnectionEventType,
		connmanager.InboundConnectionEvent{
			ConnectionId: connId,
			LocalAddr:    connId.LocalAddr,
			RemoteAddr:   connId.RemoteAddr,
		},
	))
	pg.mu.Lock()
	inboundAt := topology.InboundConnectedAt
	pg.mu.Unlock()
	require.False(t, inboundAt.IsZero(),
		"an inbound from the topology peer's endpoint must be admitted")

	// A topology reload re-adds the endpoint; discovery does not.
	pg.mu.Lock()
	pg.peers = nil
	pg.mu.Unlock()
	require.NoError(t, pg.AddPeer(endpoint, PeerSourceP2PGossip))
	require.Empty(t, pg.GetPeers(),
		"discovery must not re-add the denied endpoint")
	require.NoError(t, pg.AddPeer(endpoint, PeerSourceTopologyPublicRoot))
	require.Len(t, pg.GetPeers(), 1,
		"a topology source must re-add the denied endpoint")
}

// The topology exemption is specific to different-chain denials: a peer
// proven to be on another network is still denied whatever its source.
func TestNetworkMagicDenialStillAppliesToTopologyPeers(t *testing.T) {
	t.Parallel()

	const endpoint = "44.0.0.1:3001"
	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	topology := &Peer{
		Address:           endpoint,
		NormalizedAddress: endpoint,
		Source:            PeerSourceTopologyLocalRoot,
		State:             PeerStateCold,
	}
	pg.mu.Lock()
	pg.peers = []*Peer{topology}
	pg.mu.Unlock()

	err := &handshake.RefusedError{
		Version: 13,
		Message: "version data mismatch: " +
			"NodeToNodeVersionData {networkMagic = NetworkMagic " +
			"{unNetworkMagic = 764824073}} /= " +
			"NodeToNodeVersionData {networkMagic = NetworkMagic " +
			"{unNetworkMagic = 2}}",
	}
	require.True(t, pg.denyNetworkMagicMismatch(topology, endpoint, err))
	pg.mu.Lock()
	denied := pg.isPeerDeniedLocked(topology)
	pg.mu.Unlock()
	require.True(t, denied)
}

// A ledger relay is known by its on-chain hostname as well as the address it
// resolved to. When the hostname later resolves to a new address, discovery
// must not re-add the relay while the different-chain denial holds.
func TestDenyDifferentChainPeerCoversLedgerRelayHostname(t *testing.T) {
	t.Parallel()

	const (
		endpoint = "44.0.0.2:3001"
		relay    = "relay.example.com:3001"
		moved    = "44.0.0.3:3001"
	)
	pg := NewPeerGovernor(PeerGovernorConfig{
		Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
	})
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.ParseIP("44.0.0.250"), Port: 3001},
		&net.TCPAddr{IP: net.ParseIP("44.0.0.2"), Port: 3001},
	)
	peer := &Peer{
		Address:           endpoint,
		NormalizedAddress: endpoint,
		Source:            PeerSourceP2PLedger,
		State:             PeerStateHot,
		Connection:        &PeerConnection{Id: connId, IsClient: true},
		Reconnecting:      true,
	}
	pg.mu.Lock()
	pg.peers = []*Peer{peer}
	pg.ledgerKnownAddrs[endpoint] = relay
	pg.mu.Unlock()

	require.True(t, pg.DenyDifferentChainPeer(connId))

	require.True(t, pg.ledgerPeerRejectedWithoutDNS(relay, 0, false, ""),
		"the relay hostname must be rejected before resolution")
	require.False(t, pg.addResolvedLedgerPeerContext(
		t.Context(), moved, moved, relay, 0, false, "",
	), "the relay must not be re-added under its new address")
	pg.mu.Lock()
	known := len(pg.peers)
	pg.mu.Unlock()
	require.Equal(t, 1, known)
}

// The transport can close, and the close handler clear the peer's
// connection, before verification reports the different genesis. The
// denial must still be recorded against the peer that held the connection,
// so its pending redial stops, without touching a topology peer or a peer
// that has already reconnected.
func TestDenyDifferentChainPeerAfterConnectionClosed(t *testing.T) {
	t.Parallel()

	newPG := func() *PeerGovernor {
		return NewPeerGovernor(PeerGovernorConfig{
			Logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		})
	}
	closeFirst := func(
		pg *PeerGovernor,
		closed connmanager.ConnectionClosedEvent,
	) {
		pg.handleConnectionClosedEvent(event.NewEvent(
			connmanager.ConnectionClosedEventType, closed,
		))
	}

	t.Run("discovered peer", func(t *testing.T) {
		t.Parallel()
		pg := newPG()
		peer, closed := newDifferentChainTestPeer(pg, PeerSourceP2PGossip)
		closeFirst(pg, closed)

		require.True(t, pg.DenyDifferentChainPeer(closed.ConnectionId))
		pg.mu.Lock()
		denied := pg.isPeerDeniedLocked(peer)
		pg.mu.Unlock()
		require.True(t, denied,
			"the pending redial must find the peer denied")
	})

	t.Run("topology peer", func(t *testing.T) {
		t.Parallel()
		pg := newPG()
		peer, closed := newDifferentChainTestPeer(
			pg, PeerSourceTopologyLocalRoot,
		)
		closeFirst(pg, closed)

		require.False(t, pg.DenyDifferentChainPeer(closed.ConnectionId))
		pg.mu.Lock()
		defer pg.mu.Unlock()
		require.False(t, pg.isPeerDeniedLocked(peer))
		require.Empty(t, pg.differentChainDenyList)
	})

	t.Run("peer already reconnected", func(t *testing.T) {
		t.Parallel()
		pg := newPG()
		peer, closed := newDifferentChainTestPeer(pg, PeerSourceP2PGossip)
		closeFirst(pg, closed)
		replacement := outboundTestConnId()
		replacement.LocalAddr = &net.TCPAddr{
			IP:   net.ParseIP("192.168.12.201"),
			Port: 3006,
		}
		pg.mu.Lock()
		peer.Connection = &PeerConnection{Id: replacement, IsClient: true}
		pg.mu.Unlock()

		require.False(t, pg.DenyDifferentChainPeer(closed.ConnectionId))
		pg.mu.Lock()
		defer pg.mu.Unlock()
		require.False(t, pg.isPeerDeniedLocked(peer))
		require.Empty(t, pg.differentChainDenyList)
	})
}
