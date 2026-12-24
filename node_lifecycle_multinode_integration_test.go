//go:build dingo_db_integration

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
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/topology"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// This file is the Phase 3 substitute for Docker-based DevNet validation:
// DevNet's harness only ever talks to a dingo-producer container over real
// Ouroboros network protocols from outside the process, with no channel to
// trigger the new in-process Truncate/Restore methods on it. Since a real
// trigger surface for that is Phase 4's job (the gRPC surface), this file
// instead builds two real, full *dingo.Node instances in the same test
// process — one an actual block producer using the devnet genesis
// delegate's real VRF/KES/OpCert credentials (internal/devnetkeys/keys),
// the other a normal-mode node syncing from it over a real loopback TCP
// connection using the real Ouroboros NtN handshake/chainsync/blockfetch
// stack — and calls Truncate/Restore on the syncing node while blocks are
// actively arriving, verifying it recovers and keeps syncing afterward.
// Both nodes go through the real, unmodified Run(), so this is the first
// exercise of the live-lifecycle code against a node that wasn't
// hand-assembled by a test.
//
// Dev-mode forging (ledger/forging/forger.go's ModeDev) was tried first and
// rejected: it forges with zero-value VRF/OpCert/IssuerVkey fields, which a
// real header-verifying peer always rejects ("VRF verification failed") —
// ModeDev is documented as single-node-only. Production-mode forging
// instead uses real leader election, so the devnet genesis's single stake
// pool (100% of stake, activeSlotsCoeff=1.0, so it is elected leader for
// effectively every slot) needs its own credentials, which devnetCredPaths
// (node_forging_test.go) already points at. See devnetSystemStartLeadTime's
// doc comment for why genesis's SystemStart is set a few seconds into the
// future rather than to "now".

// devnetSystemStartLeadTime buffers SystemStart into the near future
// (rather than "now") so real node startup — genesis/ledger/snapshot/
// leader-election/forger construction, done twice (forger then syncer) —
// finishes before genesis slot 0 actually arrives.
const devnetSystemStartLeadTime = 3 * time.Second

// devnetTestEpochLength widens the checked-in devnet genesis's epoch from
// 5 slots (500ms) to 100 (10s). Leader election for epoch 0 and 1 relies
// solely on the genesis stake snapshot (CaptureGenesisSnapshot, done at
// startup regardless of block activity); every later epoch instead needs
// a mark snapshot captured at the PRIOR epoch's boundary, which only
// happens inside actual block processing — so if the forger never
// produces a block during epoch 0 or 1, the ledger's own epoch
// bookkeeping never advances past 0 and no block ever gets forged: a
// permanent bootstrap deadlock, not a transient miss. With the real
// 500ms epoch, hitting even one of epoch 0/1's leader slots requires the
// forger's first tick to land within ~1 real second of genesis — which
// two real nodes' full startup (ledger/snapshot/leader-election/forger,
// done twice) cannot reliably guarantee under -race's scheduling jitter,
// no matter how devnetSystemStartLeadTime is tuned (observed drifting
// 1-4+ real seconds past genesis run to run). Widening the epoch to 10
// real seconds gives the same startup jitter a much bigger target to
// land in, without touching production defaults (this only mutates this
// test's in-memory config copy, not the checked-in devnet/*.json files).
const devnetTestEpochLength = 100

// liveNodeSyncTimeout allows the production-mode forging and real networking
// checks below to make progress while `go test -race ./...` runs many
// CPU- and I/O-heavy packages concurrently. The root package has taken more
// than twice as long on loaded Linux CI runners as it does in isolation, so a
// 90-second wall-clock deadline can expire even though the node is still
// making progress. Polling remains condition-based and returns immediately
// once the requested tip is reached.
const liveNodeSyncTimeout = 5 * time.Minute

// liveNodeStartupTimeout covers database initialization on loaded race-enabled
// runners before the test begins polling node state.
const liveNodeStartupTimeout = 30 * time.Second

// devnetCardanoConfig loads the embedded devnet network config: sub-second
// slots and activeSlotsCoeff=1.0, tuned for fast in-process iteration. The
// checked-in genesis's SystemStart is whatever fixed instant it was
// generated at; with 100ms slots, real wall-clock time is now billions of
// slots past it, which corrupts forged blocks (the slot clock computes an
// astronomical "current slot"). The real DevNet Docker harness sidesteps
// this by regenerating genesis fresh on every run; here it's simplest to
// just rewrite SystemStart to shortly after "now" (see
// devnetSystemStartLeadTime), and to widen the epoch length (see
// devnetTestEpochLength), after loading.
func devnetCardanoConfig(t testing.TB) *cardano.CardanoNodeConfig {
	t.Helper()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		"devnet/config.json",
		"devnet",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	cfg.ShelleyGenesis().SystemStart = time.Now().UTC().
		Add(devnetSystemStartLeadTime)
	cfg.ShelleyGenesis().EpochLength = devnetTestEpochLength
	return cfg
}

// dbReadySignalHandler wraps a real slog.Handler and additionally signals
// once (non-blocking) when a specific log message is emitted. Used here for
// two distinct synchronization needs: (1) knowing when the forger's
// database.New() has finished before constructing its syncer, which gives the
// test deterministic topology setup; each Node has its own instance-owned
// plugin.Host, so this ordering is not serialization around process-global
// plugin-option state; (2) giving a background-started Run() goroutine's n.db
// assignment (node.go's `n.db = db`, itself unsynchronized — nothing in
// normal operation needs to read it that early) a real happens-before edge
// against a test goroutine that starts polling n.db immediately after, as
// waitForTipSlotAtLeast does. A channel receive on the same log line
// establishes that edge (Go's memory model); a raw poll loop would not, and
// a log line that fires from inside database.New() itself — before Run()'s
// own `n.db = db` executes — would establish the wrong edge, which is why
// the watched message below is logged later, from LedgerState.Start
// (ledger/state.go), synchronously further down the same Run() call chain.
// Modeled on node_test.go's nodeTestLogSignalHandler, extended to also
// forward to a real handler.
type dbReadySignalHandler struct {
	slog.Handler
	message string
	seen    chan struct{}
}

func (h dbReadySignalHandler) Handle(
	ctx context.Context,
	record slog.Record,
) error {
	if record.Message == h.message {
		select {
		case h.seen <- struct{}{}:
		default:
		}
	}
	return h.Handler.Handle(ctx, record)
}

func (h dbReadySignalHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h dbReadySignalHandler) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// newDBReadyLogger returns a logger that signals on dbReady once Run()'s
// `n.db = db` assignment (node.go) has definitely already happened: the
// "database worker pool initialized" log line is emitted from
// LedgerState.Start (ledger/state.go), which Run() calls synchronously,
// on the same goroutine, strictly after that assignment.
func newDBReadyLogger(w io.Writer) (*slog.Logger, <-chan struct{}) {
	dbReady := make(chan struct{}, 1)
	return slog.New(dbReadySignalHandler{
		Handler: slog.NewTextHandler(
			w,
			&slog.HandlerOptions{Level: slog.LevelDebug},
		),
		message: "database worker pool initialized",
		seen:    dbReady,
	}), dbReady
}

// newLoopbackListener opens a real TCP listener on an OS-assigned loopback
// port, handing the listener itself (not just an address string) to the
// node so there's no port-discovery race between creating it and a peer
// dialing it.
func newLoopbackListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return ln
}

type devnetProducerListener struct {
	net.Listener
	mu     sync.Mutex
	resume chan struct{}
}

func (l *devnetProducerListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	resume := l.resume
	l.mu.Unlock()
	if resume != nil {
		<-resume
	}
	return conn, nil
}

func (l *devnetProducerListener) pauseNewPeers() func() {
	resume := make(chan struct{})
	l.mu.Lock()
	l.resume = resume
	l.mu.Unlock()
	return sync.OnceFunc(func() { close(resume) })
}

// newDevnetForgerNode builds a real production-mode block-producer Node
// using the devnet genesis delegate's real VRF/KES/OpCert credentials, and
// accepts inbound connections on ln. It has no bootstrap peers configured —
// it only needs to accept the syncing node's inbound connection.
func newDevnetForgerNode(
	t *testing.T,
	cardanoCfg *cardano.CardanoNodeConfig,
	logger *slog.Logger,
	ln net.Listener,
) *Node {
	t.Helper()
	vrfPath, kesPath, opcertPath := devnetCredPaths(t)
	cfg := NewConfig(
		WithDatabasePath(t.TempDir()),
		WithLogger(logger),
		WithPrometheusRegistry(prometheus.NewRegistry()),
		WithNetwork("devnet"),
		WithNetworkMagic(42),
		WithCardanoNodeConfig(cardanoCfg),
		WithListeners(ListenerConfig{Listener: ln}),
		WithShutdownTimeout(5*time.Second),
		// UTxO RPC starts on core nodes at a fixed default port, which the
		// two nodes in this process would both claim.
		withBuiltinAPIPort(plugin.CapabilityAPIUtxorpc, 0),
		WithBlockProducer(true),
		WithShelleyVRFKey(vrfPath),
		WithShelleyKESKey(kesPath),
		WithShelleyOperationalCertificate(opcertPath),
	)
	n, err := New(cfg)
	require.NoError(t, err)
	return n
}

// newDevnetSyncNode builds a real normal-mode Node configured to dial
// forgerAddr as its sole bootstrap peer, accepting inbound connections on
// ln (mirroring newDevnetForgerNode's own explicit-listener parameter, so
// a caller can capture ln and later verify the syncer itself still
// accepts inbound connections after a live Restore/Truncate).
func newDevnetSyncNode(
	t *testing.T,
	cardanoCfg *cardano.CardanoNodeConfig,
	logger *slog.Logger,
	forgerAddr *net.TCPAddr,
	ln net.Listener,
) *Node {
	t.Helper()
	cfg := NewConfig(
		WithDatabasePath(t.TempDir()),
		WithLogger(logger),
		WithPrometheusRegistry(prometheus.NewRegistry()),
		WithNetwork("devnet"),
		WithNetworkMagic(42),
		WithCardanoNodeConfig(cardanoCfg),
		WithGenesisBootstrap(false),
		WithIntersectTip(false),
		WithListeners(ListenerConfig{Listener: ln}),
		WithTopologyConfig(&topology.TopologyConfig{
			BootstrapPeers: []topology.TopologyConfigP2PBootstrapPeer{
				{
					Address: forgerAddr.IP.String(),
					Port:    uint(forgerAddr.Port),
				},
			},
		}),
		WithShutdownTimeout(5*time.Second),
		withBuiltinAPIPort(plugin.CapabilityAPIUtxorpc, 0),
	)
	n, err := New(cfg)
	require.NoError(t, err)
	return n
}

// runNodeInBackground starts n.Run in a goroutine and registers cleanup to
// stop it, mirroring how cmd/dingo actually runs a node (Run blocks until
// shutdown). A Run that returns before cleanup fails the test with its
// error, so a startup failure is reported as itself rather than as a later
// wait timing out.
func runNodeInBackground(t *testing.T, n *Node) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		err := n.Run(ctx)
		if ctx.Err() == nil {
			t.Errorf("node Run returned before cleanup: %v", err)
		}
		done <- err
	}()
	t.Cleanup(func() {
		cancel()
		_ = n.Stop()
		<-done
	})
}

// startTwoNodeDevnet builds and starts a dev-mode forger and a syncing
// node pointed at it, staging their startup so the forger's database has
// initialized before constructing the syncer. This reduces early topology
// startup overlap; it is not protection for plugin configuration, because each
// Node owns an instance-owned plugin.Host. The signal comes from the forger's
// logger rather than a raw field poll or a sleep.
//
// It also waits for the syncer's own database.New() to finish before
// returning. Run() assigns n.db without holding liveLifecycleMu (nothing
// else touches it that early in normal operation), so a test goroutine
// that starts polling n.db immediately — as waitForTipSlotAtLeast does —
// would otherwise race that assignment. The dbReady channel receive gives
// the race detector a real happens-before edge; a raw poll loop would not.
//
// syncerLn is the syncer's own inbound listener's original address (the
// listener object itself is single-use — see ConnectionManager.
// ResolvedListeners's doc comment — so a caller that wants to dial the
// syncer after a live Restore/Truncate must redial syncerLn.Addr(), not
// reuse the object).
func startTwoNodeDevnet(
	t *testing.T,
) (syncer *Node, syncerLn net.Listener, producerLn *devnetProducerListener) {
	t.Helper()
	cardanoCfg := devnetCardanoConfig(t)
	producerLn = &devnetProducerListener{Listener: newLoopbackListener(t)}
	forgerAddr, ok := producerLn.Addr().(*net.TCPAddr)
	require.True(t, ok)

	forgerLogger, forgerDBReady := newDBReadyLogger(nodeLogTail(t, "forger"))
	forger := newDevnetForgerNode(t, cardanoCfg, forgerLogger, producerLn)
	runNodeInBackground(t, forger)

	select {
	case <-forgerDBReady:
	case <-time.After(liveNodeStartupTimeout):
		t.Fatal("timed out waiting for forger node's database to initialize")
	}

	syncerLogger, syncerDBReady := newDBReadyLogger(nodeLogTail(t, "syncer"))
	syncerLn = newLoopbackListener(t)
	syncer = newDevnetSyncNode(
		t,
		cardanoCfg,
		syncerLogger,
		forgerAddr,
		syncerLn,
	)
	runNodeInBackground(t, syncer)

	select {
	case <-syncerDBReady:
	case <-time.After(liveNodeStartupTimeout):
		t.Fatal("timed out waiting for syncer node's database to initialize")
	}

	return syncer, syncerLn, producerLn
}

// waitForTipSlotAtLeast polls n's persisted tip (direct field access —
// this test file is in package dingo) until it reaches at least minSlot,
// per CLAUDE.md's no-time.Sleep-for-sync convention.
func waitForTipSlotAtLeast(t *testing.T, n *Node, minSlot uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		if t.Failed() {
			return true
		}
		n.liveLifecycleMu.Lock()
		db := n.db
		n.liveLifecycleMu.Unlock()
		if db == nil {
			return false
		}
		tip, err := db.GetTip(nil)
		if err != nil {
			return false
		}
		return tip.Point.Slot >= minSlot
	}, liveNodeSyncTimeout, 20*time.Millisecond)
	if t.Failed() {
		t.FailNow()
	}
}

// requireInboundListenerAcceptsConnections dials ln's own resolved address
// -- not the ln object itself, which a live Restore/Truncate's quiesce step
// always closes, single-use, regardless of who created it (see
// ConnectionManager.ResolvedListeners's doc comment) -- and requires the
// dial to succeed, proving the node behind it still accepts new inbound
// connections. Guards a real regression: a live Restore/Truncate used to
// leave the node's own listener permanently dead (the accept loop launched
// straight onto the already-closed original object, exiting immediately on
// net.ErrClosed) while still reporting the operation as fully successful --
// invisible to every existing assertion here, since none of them ever
// dialed back into the node they'd just operated on.
func requireInboundListenerAcceptsConnections(t *testing.T, ln net.Listener) {
	t.Helper()
	addr := ln.Addr()
	require.Eventually(
		t,
		func() bool {
			conn, err := net.DialTimeout(
				addr.Network(),
				addr.String(),
				time.Second,
			)
			if err != nil {
				return false
			}
			_ = conn.Close()
			return true
		},
		5*time.Second,
		50*time.Millisecond,
		"node must still accept inbound connections on %s after the live operation",
		addr,
	)
}

// TestLiveTruncateUnderRealForgingAndNetworking is the Phase 3 core
// verification: the syncing node is truncated mid-flight, while the
// forger keeps producing blocks over a real network connection, and must
// resume syncing correctly afterward — not just reconstruct its own
// storage in isolation (already proven by node_lifecycle_test.go), but do
// so while a real peer connection is live and blocks keep arriving.
func TestLiveTruncateUnderRealForgingAndNetworking(t *testing.T) {
	t.Parallel()

	syncer, syncerLn, producerLn := startTwoNodeDevnet(t)
	waitForTipSlotAtLeast(t, syncer, 10)

	// Capture an actually-observed early tip to use as the truncate
	// target, rather than computing an arbitrary midpoint slot: real
	// production-mode leader election only ramps up over the first
	// couple of epochs (see this file's top doc comment), so a computed
	// slot could fall before any block the forger actually produced.
	syncer.liveLifecycleMu.Lock()
	earlyTip, err := syncer.db.GetTip(nil)
	syncer.liveLifecycleMu.Unlock()
	require.NoError(t, err)

	waitForTipSlotAtLeast(t, syncer, earlyTip.Point.Slot+5)

	syncer.liveLifecycleMu.Lock()
	tipBeforeTruncate, err := syncer.db.GetTip(nil)
	syncer.liveLifecycleMu.Unlock()
	require.NoError(t, err)

	// Truncate disconnects the old peer. Hold its reconnection until the
	// truncate's persisted tip can be read through the reopened store.
	resumePeers := producerLn.pauseNewPeers()
	defer resumePeers()

	targetSlot := earlyTip.Point.Slot
	blocksRemoved, err := syncer.Truncate(
		context.Background(),
		dblifecycle.TruncateTarget{
			Slot: &targetSlot,
		},
	)
	require.NoError(t, err)
	require.NotZero(t, blocksRemoved)
	requireInboundListenerAcceptsConnections(t, syncerLn)
	syncer.liveLifecycleMu.Lock()
	tipAfterTruncate, err := syncer.db.GetTip(nil)
	syncer.liveLifecycleMu.Unlock()
	require.NoError(t, err)
	require.NotZero(t, tipAfterTruncate.Point.Slot)
	require.LessOrEqual(t, tipAfterTruncate.Point.Slot, targetSlot)
	resumePeers()

	// The forger keeps producing blocks throughout; the syncer must pick
	// back up and advance past its pre-truncate tip, proving the
	// real network connection and full chainsync/blockfetch pipeline
	// still work after a live in-process rebuild.
	waitForTipSlotAtLeast(t, syncer, tipBeforeTruncate.Point.Slot+5)

	// Restore on the same pair: snapshot the live syncer, restore that
	// snapshot onto it mid-flight, and confirm it keeps syncing.
	snapshotDir := snapshotTestDir(t, "snap")
	syncer.liveLifecycleMu.Lock()
	manifest, err := lifecycleSnapshot(t, syncer, snapshotDir)
	tipBeforeRestore, tipErr := syncer.db.GetTip(nil)
	syncer.liveLifecycleMu.Unlock()
	require.NoError(t, err)
	require.NoError(t, tipErr)

	_, err = syncer.Restore(context.Background(), snapshotDir)
	require.NoError(t, err)
	// The node keeps advancing between the snapshot's manifest tip and the
	// later GetTip, so only an upper bound holds.
	require.LessOrEqual(t, manifest.TipSlot, tipBeforeRestore.Point.Slot)
	requireInboundListenerAcceptsConnections(t, syncerLn)

	waitForTipSlotAtLeast(t, syncer, tipBeforeRestore.Point.Slot+5)
}

// nodeLogTailLines bounds how much of each node's log a failing test prints.
// The stalls these tests have hit run for minutes, so the tail has to reach
// back past the last progress the node made, not only its final seconds.
const nodeLogTailLines = 10000

// lineTail keeps the last limit lines written to it.
type lineTail struct {
	mu      sync.Mutex
	limit   int
	lines   []string
	partial []byte
}

func (l *lineTail) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data := append(l.partial, p...)
	for {
		i := bytes.IndexByte(data, '\n')
		if i < 0 {
			break
		}
		l.lines = append(l.lines, string(data[:i]))
		data = data[i+1:]
	}
	l.partial = append([]byte(nil), data...)
	if over := len(l.lines) - l.limit; over > 0 {
		l.lines = append([]string(nil), l.lines[over:]...)
	}
	return len(p), nil
}

func (l *lineTail) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// nodeLogTail returns a writer for a node's log that keeps its last
// nodeLogTailLines lines and prints them if the test fails. A stalled sync
// otherwise fails with nothing but "Condition never satisfied": the node logs
// are the only record of which peer, protocol or gate stopped it.
func nodeLogTail(t *testing.T, name string) io.Writer {
	t.Helper()
	tail := &lineTail{limit: nodeLogTailLines}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		lines := tail.snapshot()
		t.Logf("last %d lines of the %s log:", len(lines), name)
		for _, line := range lines {
			t.Logf("%s: %s", name, line)
		}
	})
	return tail
}
