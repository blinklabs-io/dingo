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
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/mempool"
	ouroborosPkg "github.com/blinklabs-io/dingo/ouroboros"
	"github.com/blinklabs-io/dingo/peergov"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// gaugeBySource returns the value of the per-source gauge series.
func gaugeBySource(
	t *testing.T, reg *prometheus.Registry, name, source string,
) (float64, bool) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if hasLabel(m, "source", source) {
				return m.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

func hasLabel(m *dto.Metric, name, value string) bool {
	for _, l := range m.GetLabel() {
		if l.GetName() == name && l.GetValue() == value {
			return true
		}
	}
	return false
}

// TestPeerGovernorReportsRemoteSessionsOfTheNodesOuroboros builds the peer
// governor the way the node does and runs a remote through a real
// tx-submission session against the node's Ouroboros instance. The governor's
// connection usage metrics must report it, which holds only when the node
// wires its Ouroboros instance in as the governor's session provider.
func TestPeerGovernorReportsRemoteSessionsOfTheNodesOuroboros(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Stop)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) })
	chainManager, err := chain.NewManager(context.Background(), db, nil)
	require.NoError(t, err)
	ledgerState, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database: db, ChainManager: chainManager, Logger: logger,
		UtxoSet: livesettest.OpenLedgerDB(t, db),
	})
	require.NoError(t, err)
	pool, err := mempool.NewFIFO(mempool.MempoolConfig{
		Logger: logger, PromRegistry: prometheus.NewRegistry(),
		Validator: ledgerState, MempoolCapacity: 1024 * 1024,
	})
	require.NoError(t, err)

	reg := prometheus.NewRegistry()
	cfg := NewConfig()
	cfg.promRegistry = reg
	n := &Node{
		config:      cfg,
		eventBus:    bus,
		ledgerState: ledgerState,
	}
	n.connManager = connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{Logger: logger},
	)
	t.Cleanup(func() {
		require.NoError(t, n.connManager.Stop(context.Background()))
	})
	n.setPeerGovernor(n.newPeerGovernor())

	o, err := ouroborosPkg.NewOuroboros(ouroborosPkg.OuroborosConfig{
		Logger: logger, EventBus: bus, LedgerState: ledgerState,
		ChainLedger:    newSDKLedgerRole(ledgerState),
		Mempool:        pool,
		ChainsyncState: chainsync.NewStateWithConfig(bus, ledgerState, chainsync.DefaultConfig()),
		ConnManager:    n.connManager,
		PeerGov: peergov.NewPeerGovernor(peergov.PeerGovernorConfig{
			Logger: logger, EventBus: bus, ConnManager: n.connManager,
		}),
		NetworkMagic: ouroboros_mock.MockNetworkMagic,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.Close()) })
	n.ouroborosRef.Store(o)

	listener := o.ConfigureListeners(
		context.Background(), []connmanager.ListenerConfig{{}},
	)[0]
	release := make(chan struct{})
	peerOpts := []gouroboros.ConnectionOptionFunc{
		gouroboros.WithTxSubmissionConfig(txsubmission.NewConfig(
			// The remote has nothing to offer: its blocking request for
			// IDs stays parked, which keeps the session open.
			txsubmission.WithRequestTxIdsFunc(func(
				txsubmission.CallbackContext, bool, uint16, uint16,
			) ([]txsubmission.TxIdAndSize, error) {
				<-release
				return nil, txsubmission.ErrStopServerProcess
			}),
		)),
	}
	localAddr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001}
	remoteAddr := &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3002}
	left, right := newLeiosNotifyTestConnPair(localAddr, remoteAddr)
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	type result struct {
		conn *gouroboros.Connection
		err  error
	}
	localCh, peerCh := make(chan result, 1), make(chan result, 1)
	go func() {
		conn, err := gouroboros.NewConnection(append([]gouroboros.ConnectionOptionFunc{
			gouroboros.WithConnection(left), gouroboros.WithServer(true),
			gouroboros.WithNodeToNode(true),
		}, listener.ConnectionOpts...)...)
		localCh <- result{conn, err}
	}()
	go func() {
		conn, err := gouroboros.NewConnection(append([]gouroboros.ConnectionOptionFunc{
			gouroboros.WithConnection(right),
			gouroboros.WithNodeToNode(true), gouroboros.WithFullDuplex(true),
			gouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
		}, peerOpts...)...)
		peerCh <- result{conn, err}
	}()
	localResult := testutil.RequireReceive(t, localCh, 10*time.Second, "node handshake")
	peerResult := testutil.RequireReceive(t, peerCh, 10*time.Second, "remote handshake")
	require.NoError(t, localResult.err)
	require.NoError(t, peerResult.err)
	t.Cleanup(func() {
		_ = localResult.conn.Close(context.Background())
		_ = peerResult.conn.Close(context.Background())
	})
	// Registered last so it runs first: the remote's parked callback must
	// return before its connection can close.
	t.Cleanup(func() { close(release) })
	require.True(t, n.connManager.AddConnection(
		localResult.conn, true, remoteAddr.String(),
	))

	const sending = "dingo_metrics_peerSelection_connections_sending_txs_by_source"
	got, ok := gaugeBySource(t, reg, sending, "unknown")
	require.True(t, ok)
	require.Zero(t, got, "no session has started yet")

	peerResult.conn.TxSubmission().Client.Init()
	testutil.WaitForCondition(t, func() bool {
		v, _ := gaugeBySource(t, reg, sending, "unknown")
		return v == 1
	}, 10*time.Second, "a remote sending the node transactions must be reported")
}
