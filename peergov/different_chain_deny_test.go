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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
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
			expiry := pg.networkMismatchDenyList[peer.NormalizedAddress]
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
			require.Empty(t, pg.networkMismatchDenyList)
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
	require.Empty(t, pg.networkMismatchDenyList)
}
