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
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	gconway "github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	oprotocol "github.com/blinklabs-io/gouroboros/protocol"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
	oleiosnotify "github.com/blinklabs-io/gouroboros/protocol/leiosnotify"
	"github.com/stretchr/testify/require"
)

// pparamsLedger is a ledger whose only answer is its current parameters.
type pparamsLedger struct {
	ProtocolLedger
	pparams lcommon.ProtocolParameters
}

func (l pparamsLedger) GetCurrentPParams() lcommon.ProtocolParameters {
	return l.pparams
}

// newNegotiatedLeiosConn returns an instance following the chain and a client
// connection of it that negotiated the highest node-to-node version with a
// peer running leios-notify.
func newNegotiatedLeiosConn(
	t *testing.T,
	pparams lcommon.ProtocolParameters,
) (*Ouroboros, *gouroboros.Connection) {
	t.Helper()
	return newNegotiatedLeiosConnAt(t, pparams, 0)
}

// newNegotiatedLeiosConnAt is newNegotiatedLeiosConn with both sides offering
// only the given node-to-node version. Zero offers every version.
func newNegotiatedLeiosConnAt(
	t *testing.T,
	pparams lcommon.ProtocolParameters,
	version uint16,
) (*Ouroboros, *gouroboros.Connection) {
	t.Helper()
	var versionOpts []gouroboros.ConnectionOptionFunc
	if version != 0 {
		versions := oprotocol.GetProtocolVersionMap(
			oprotocol.ProtocolModeNodeToNode,
			42,
			oprotocol.DiffusionModeInitiatorOnly,
			false,
			false,
		)
		require.Contains(t, versions, version)
		versionOpts = append(versionOpts,
			gouroboros.WithProtocolVersionMap(oprotocol.ProtocolVersionMap{
				version: versions[version],
			}),
		)
	}
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{},
	)
	o := newOuroboros(OuroborosConfig{
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConnManager:       cm,
		EnableLeios:       true,
		LeiosFollowsChain: true,
	})
	// A nil pparams leaves the instance without a ledger.
	if pparams != nil {
		o.ledgerState = pparamsLedger{pparams: pparams}
	}
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	o.eventBus = bus
	left, right := net.Pipe()
	serverCh := make(chan *gouroboros.Connection, 1)
	serverErr := make(chan error, 1)
	go func() {
		server, err := gouroboros.NewConnection(append([]gouroboros.ConnectionOptionFunc{
			gouroboros.WithConnection(right),
			gouroboros.WithServer(true),
			gouroboros.WithNetworkMagic(42),
			gouroboros.WithNodeToNode(true),
			gouroboros.WithLeiosNotifyConfig(oleiosnotify.NewConfig()),
		}, versionOpts...)...)
		serverErr <- err
		serverCh <- server
	}()
	client, err := gouroboros.NewConnection(append([]gouroboros.ConnectionOptionFunc{
		gouroboros.WithConnection(left),
		gouroboros.WithNetworkMagic(42),
		gouroboros.WithNodeToNode(true),
		gouroboros.WithLeiosNotifyConfig(oleiosnotify.NewConfig(
			o.leiosnotifyClientConnOpts()...,
		)),
	}, versionOpts...)...)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireReceive(
		t, serverErr, testutil.AsyncWait, "server handshake",
	))
	server := testutil.RequireReceive(
		t, serverCh, testutil.AsyncWait, "server connection",
	)
	t.Cleanup(func() {
		_ = client.Close(context.Background())
		_ = server.Close(context.Background())
	})
	require.True(t, cm.AddConnection(client, false, ""))
	return o, client
}

func leiosNotifyStarted(o *Ouroboros, conn *gouroboros.Connection) bool {
	o.leiosEBLog.mu.Lock()
	defer o.leiosEBLog.mu.Unlock()
	return o.leiosEBLog.owners[leiosConnectionIdString(conn.Id())] != nil
}

// A chain-following node asks for endorser blocks once its ledger is in an era
// with Leios, and not before.
func TestLeiosNotifyFollowsLedgerEra(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name    string
		pparams lcommon.ProtocolParameters
		want    bool
	}{
		{
			name:    "before dijkstra",
			pparams: &gconway.ConwayProtocolParameters{},
		},
		{
			name:    "dijkstra",
			pparams: &gdijkstra.DijkstraProtocolParameters{},
			want:    true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			o, conn := newNegotiatedLeiosConn(t, tt.pparams)
			require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
			require.Equal(t, tt.want, leiosNotifyStarted(o, conn))
			// A repeat must not restart the running client, which would
			// drop its server cursor.
			require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
			require.Equal(t, tt.want, leiosNotifyStarted(o, conn))
		})
	}
}

// The lowest node-to-node version that carries the Leios mini-protocols is
// admitted: Preview relays negotiate exactly it.
func TestLeiosNotifyStartsOnLowestLeiosVersion(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	version, _ := conn.ProtocolVersion()
	require.EqualValues(t, 16, version)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	require.True(t, leiosNotifyStarted(o, conn))
}

// A connection opened before the fork starts leios-notify when its peer
// delivers a Dijkstra header.
func TestLeiosNotifyStartsOnDijkstraHeader(t *testing.T) {
	t.Parallel()

	fixture, err := testfixtures.GenerateCertifiedEndorserBlock(100)
	require.NoError(t, err)
	o, conn := newNegotiatedLeiosConn(t, nil)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	require.False(t, leiosNotifyStarted(o, conn))

	require.NoError(t, o.chainsyncClientRollForwardRaw(
		ochainsync.CallbackContext{ConnectionId: conn.Id()},
		gledger.BlockTypeDijkstra,
		fixture.Certifier.BlockHeader.Cbor(),
		ochainsync.Tip{
			Point: ocommon.NewPoint(101, fixture.Certifier.Hash().Bytes()),
		},
	))
	require.True(t, leiosNotifyStarted(o, conn))
}

// A peer that negotiated a version without the Leios mini-protocols resets the
// connection on a request, so a chain-following node sends it none.
func TestLeiosRequestsSkipPeerWithoutLeios(t *testing.T) {
	t.Parallel()

	cm, peers := newLeiosBackfillSelectorPeers(t, "old-peer")
	o := newOuroboros(OuroborosConfig{
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		ConnManager:       cm,
		EnableLeios:       true,
		LeiosFollowsChain: true,
	})
	o.ledgerState = pparamsLedger{
		pparams: &gdijkstra.DijkstraProtocolParameters{},
	}
	conn := peers[0]
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	require.False(t, leiosNotifyStarted(o, conn))

	// The peer counts as a holder, so only its version rules it out.
	offerLeiosClosureForTest(
		t, o, ocommon.NewPoint(100, make([]byte, 32)), conn.Id(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), testutil.AsyncWait)
	defer cancel()
	var requested bool
	err := o.fetchEndorserBlockWithCandidates(
		ctx,
		100,
		make([]byte, 32),
		[]gouroboros.ConnectionId{conn.Id()},
		cm.GetConnectionById,
		func(
			context.Context,
			gouroboros.ConnectionId,
			*oleiosfetch.Client,
			ocommon.Point,
			time.Time,
		) error {
			requested = true
			return nil
		},
	)
	require.Error(t, err)
	require.False(t, requested)
}

// A connection opened before the fork starts leios-notify when the applied
// ledger enters Dijkstra, even if its peer delivers no Dijkstra header.
func TestLeiosNotifyStartsOnLedgerHardFork(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConn(
		t, &gconway.ConwayProtocolParameters{},
	)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	require.False(t, leiosNotifyStarted(o, conn))
	o.subscribeLeiosActivation()

	// A hard fork into an era without Leios starts nothing.
	o.startLeiosOnHardFork(event.NewEvent(
		event.HardForkEventType,
		event.HardForkEvent{
			FromEra: gconway.EraIdConway - 1,
			ToEra:   gconway.EraIdConway,
		},
	))
	require.False(t, leiosNotifyStarted(o, conn))

	o.eventBus.Publish(
		event.HardForkEventType,
		event.NewEvent(
			event.HardForkEventType,
			event.HardForkEvent{
				FromEra: gconway.EraIdConway,
				ToEra:   gdijkstra.EraIdDijkstra,
			},
		),
	)
	require.Eventually(t, func() bool {
		return leiosNotifyStarted(o, conn)
	}, testutil.AsyncWait, 5*time.Millisecond)
}

var errPeerReset = errors.New(
	"muxer error: read tcp 192.0.2.1:3001: read: connection reset by peer",
)

// A version 16 peer that closes the connection soon after leios-notify started
// runs no Leios mini-protocols, so it is sent no more Leios requests.
func TestLeiosRequestsSkipV16PeerThatRejectedOne(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	require.True(t, leiosNotifyStarted(o, conn))
	require.True(t, o.leiosPeerSpeaks(conn))

	o.noteLeiosConnClosed(connmanager.ConnectionClosedEvent{
		ConnectionId: conn.Id(),
		Connection:   conn,
		Error:        errPeerReset,
	})
	require.False(t, o.leiosPeerSpeaks(conn))
}

// A peer on version 17 or later always runs the mini-protocols.
func TestLeiosRejectionDoesNotAffectNewerVersions(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConn(
		t, &gdijkstra.DijkstraProtocolParameters{},
	)
	version, _ := conn.ProtocolVersion()
	require.Greater(t, version, uint16(leiosMinNodeToNodeVersion))
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	o.noteLeiosConnClosed(connmanager.ConnectionClosedEvent{
		ConnectionId: conn.Id(),
		Connection:   conn,
		Error:        errPeerReset,
	})
	require.True(t, o.leiosPeerSpeaks(conn))
}

// A close that does not show the peer rejecting a request leaves the peer
// eligible: a local close, a clean close, a fault that is not the peer ending
// the connection, and a close long after leios-notify started.
func TestLeiosV16PeerMemoryIgnoresOtherCloses(t *testing.T) {
	t.Parallel()

	now := time.Now()
	connId := gouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 1000},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 3001},
	}
	remote := leiosRemoteAddr(connId)
	for name, tc := range map[string]struct {
		err     error
		after   time.Duration
		version uint16
	}{
		"clean close":     {nil, time.Second, 16},
		"orderly hang-up": {fmt.Errorf("muxer: %w", io.EOF), time.Second, 16},
		"local fault":     {errors.New("protocol error: bad message"), time.Second, 16},
		"closed too late": {errPeerReset, leiosResetWindow + time.Second, 16},
		"newer version":   {errPeerReset, time.Second, 17},
		"older version":   {errPeerReset, time.Second, 15},
	} {
		t.Run(name, func(t *testing.T) {
			var p leiosV16Peers
			p.noteStart(connId, now)
			require.False(t, p.noteClose(
				connId, remote, tc.version, tc.err, now.Add(tc.after),
			))
			require.False(t, p.rejected(remote, now.Add(tc.after)))
		})
	}

	t.Run("rejection", func(t *testing.T) {
		var p leiosV16Peers
		p.noteStart(connId, now)
		require.True(t, p.noteClose(
			connId, remote, 16, errPeerReset, now.Add(time.Second),
		))
		require.True(t, p.rejected(remote, now.Add(time.Minute)))
		require.False(t, p.rejected("192.0.2.3:3001", now.Add(time.Minute)))
		// The peer is tried again once the memory expires.
		require.False(t, p.rejected(
			remote, now.Add(leiosUnsupportedTTL+2*time.Second),
		))
	})

	t.Run("close without a start", func(t *testing.T) {
		var p leiosV16Peers
		require.False(t, p.noteClose(
			connId, remote, 16, errPeerReset, now.Add(time.Second),
		))
	})

	t.Run("expired entries are dropped when one is added", func(t *testing.T) {
		var p leiosV16Peers
		p.noteStart(connId, now)
		require.True(t, p.noteClose(
			connId, remote, 16, errPeerReset, now.Add(time.Second),
		))
		later := now.Add(leiosUnsupportedTTL + time.Minute)
		other := gouroboros.ConnectionId{
			LocalAddr:  connId.LocalAddr,
			RemoteAddr: &net.TCPAddr{IP: net.IPv4(192, 0, 2, 3), Port: 3001},
		}
		p.noteStart(other, later)
		require.True(t, p.noteClose(
			other, leiosRemoteAddr(other), 16, errPeerReset,
			later.Add(time.Second),
		))
		p.mu.Lock()
		defer p.mu.Unlock()
		require.Len(t, p.unsupported, 1)
		require.Contains(t, p.unsupported, leiosRemoteAddr(other))
	})
}

// A close the node asked for leaves the peer eligible even if a reset raced it.
func TestLeiosLocalCloseLeavesV16PeerEligible(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	o.noteLeiosConnClosed(connmanager.ConnectionClosedEvent{
		ConnectionId:     conn.Id(),
		Connection:       conn,
		Error:            errPeerReset,
		LocalCloseReason: "chainsync recycle",
	})
	require.True(t, o.leiosPeerSpeaks(conn))
}

// A peer that hangs up in an orderly way stays eligible.
func TestLeiosOrderlyHangUpLeavesV16PeerEligible(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	o.noteLeiosConnClosed(connmanager.ConnectionClosedEvent{
		ConnectionId: conn.Id(),
		Connection:   conn,
		Error:        fmt.Errorf("muxer: %w", io.EOF),
	})
	require.True(t, o.leiosPeerSpeaks(conn))
}

// The close of a connection that a newer one has replaced leaves the
// replacement's record alone.
func TestLeiosStaleCloseKeepsReplacementRecord(t *testing.T) {
	t.Parallel()

	o, conn := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	_, previous := newNegotiatedLeiosConnAt(
		t, &gdijkstra.DijkstraProtocolParameters{}, 16,
	)
	require.NoError(t, o.leiosnotifyClientStart(conn.Id()))
	o.noteLeiosConnClosed(connmanager.ConnectionClosedEvent{
		ConnectionId: conn.Id(),
		Connection:   previous,
		Error:        errPeerReset,
	})
	require.True(t, o.leiosPeerSpeaks(conn))
	o.leiosV16Peers.mu.Lock()
	_, kept := o.leiosV16Peers.startedAt[conn.Id()]
	o.leiosV16Peers.mu.Unlock()
	require.True(t, kept, "the replacement's start time was dropped")
}
