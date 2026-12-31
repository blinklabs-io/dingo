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
