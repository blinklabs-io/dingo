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

package integration

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/node"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/blinklabs-io/ouroboros-mock/peer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
)

// The chains, genesis and transactions below are ouroboros-mock's reference
// capture: two cardano-node branches that share no block, so switching
// between them rolls back to the origin. Both stay valid at any wall-clock
// time once the genesis start time is moved next to the present.
const (
	relayMagic = 42
	// relayShutdownTimeout is the node's graceful shutdown deadline. The
	// second shutdown deliberately outlasts it with a promotion in flight.
	relayShutdownTimeout = 10 * time.Second
	relayWait            = 30 * time.Second

	forkPointLen = 8  // blocks of branch one before the switch
	switchLen    = 12 // blocks of branch two that win the switch
	overtakeLen  = 16 // blocks of branch two the second upstream offers
	restartLen   = 40 // blocks synced before the restarts

	// The transaction offered to the relay, which spends an output of
	// branchOneTx and is not yet in a block at forkPointLen.
	offeredTx = "89be271307b75db9c3ab2c336925009f2a374c50557a0068022f748c07b0c103"
	// branchOneTx is confirmed by branch one only within forkPointLen.
	branchOneTx = "859691b3337d1def471d5323b931b162baf00ba2cffa7e7c9fe15d611b3e74ac"
	// sharedTx is confirmed by block 13 of branch two, and its output 0 is
	// spent by block 16.
	sharedTx = "1f60ffff143ec527bfdc2780da81ff302ef7d2e4a665f22b5370f2fead5157f2"
	// lateTx is confirmed by block 23 of branch two.
	lateTx = "b5e24f45432c1714b17dbfb78951389a174af491908a3daa2c2b18316b9e0515"

	promotionStartLog = "moving block bodies into the ImmutableDB"
	// promotionHoldLog is logged inside a promotion write, between syncing
	// the appended chunk bytes and committing the markers that replace the
	// bodies.
	promotionHoldLog = "committing ImmutableDB markers for promoted blocks"
	promotionWaitLog = "waiting for the running promotion write past the stop deadline"
)

// TestRelayLifecycle runs a core-mode relay through sync, a competing-chain
// switch, transaction relay, downstream serving, shutdown with a block
// promotion in flight, and restart on the same database.
//
// Not t.Parallel: goleak.VerifyNone inspects process-wide goroutines.
func TestRelayLifecycle(t *testing.T) {
	defer goleak.VerifyNone(t, goleak.IgnoreCurrent())

	ref := filepath.Join(
		fixtures.NewHarness(fixtures.HarnessConfig{}).FixturesRoot(),
		"..", "..", "benchmark", "testdata", "reference",
	)
	one := referenceBlocks(t, ref, "chain1", forkPointLen)
	two := referenceBlocks(t, ref, "chain2", 84)
	cardanoCfg := referenceCardanoConfig(t, ref, two[len(two)-1].SlotNumber())
	logs := newRelayLog()
	defer logs.dumpOnFailure(t)

	upstreamA, lnA, addrA := newUpstream(t, one)
	require.NoError(t, upstreamA.Accept(lnA))
	defer func() { require.NoError(t, upstreamA.Close()) }()
	// The second upstream is reachable but does not answer until the first
	// has moved to the competing chain.
	upstreamB, lnB, addrB := newUpstream(t, one)
	defer func() { require.NoError(t, upstreamB.Close()) }()
	relayCfg := relayConfig{
		dir:     t.TempDir(),
		cardano: cardanoCfg,
		peers:   []*net.TCPAddr{addrA, addrB},
		logger:  slog.New(logs),
	}

	relay := startRelay(t, relayCfg)
	// A startup that fails while the write is held waits for that write, so
	// the hold is released before the relay is abandoned.
	defer func() {
		logs.releasePromotion()
		relay.abandon()
	}()

	// Sync from the deterministic upstream.
	relay.requireTip(t, one[forkPointLen-1])
	relay.requireUtxo(t, branchOneTx, true)
	relay.requireUtxo(t, sharedTx, false)

	follower := startFollower(t, relay.ntnAddr)
	defer func() { require.NoError(t, follower.Close()) }()
	requireFollowed(t, follower, one)

	// A downstream peer offers a transaction, which the relay admits and
	// passes on to its upstreams.
	tx := referenceTx(t, ref, offeredTx)
	txPeer, err := peer.NewTxPeer(peer.TxPeerConfig{
		Conn:         dial(t, relay.ntnAddr),
		NetworkMagic: relayMagic,
		KeepAlive:    true,
		Txs:          []peer.Tx{tx},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, txPeer.Close()) }()
	relay.requireInMempool(t, tx.ID)
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(
			upstreamA.RelayedTxs(),
			func(got peer.Tx) bool {
				return got.ID == tx.ID
			},
		)
	}, relayWait, 10*time.Millisecond, "transaction relayed upstream")

	// The followed upstream switches to a longer competing chain, which
	// rolls the relay back to the origin.
	point, err := upstreamA.SwitchFork(two[:switchLen])
	require.NoError(t, err)
	require.Equal(t, pcommon.NewPointOrigin(), point)
	relay.requireTip(t, two[switchLen-1])
	relay.requireUtxo(t, branchOneTx, false)
	requireFollowed(t, follower, two[:switchLen])
	require.Contains(t, follower.Rollbacks(), pcommon.NewPointOrigin())

	// The second upstream offers the abandoned chain, which the relay must
	// not return to, then overtakes the first one, which the relay must
	// follow for the new blocks.
	require.NoError(t, upstreamB.Accept(lnB))
	requireServing(t, upstreamB)
	relay.requireTip(t, two[switchLen-1])
	_, err = upstreamB.SwitchFork(two[:overtakeLen])
	require.NoError(t, err)

	relay.requireTip(t, two[overtakeLen-1])
	relay.requireUtxo(t, sharedTx, true)
	require.NoError(t, upstreamB.Append(two[overtakeLen:restartLen]...))
	relay.requireTip(t, two[restartLen-1])
	relay.requireUtxo(t, lateTx, true)
	requireFollowed(t, follower, two[:restartLen])
	relay.stop(t)

	// The restarted relay promotes the blocks now behind its immutable point.
	// Hold its first batch inside the write, chunk bytes synced and markers
	// not committed, until shutdown waits for it past the deadline.
	held := logs.holdPromotion()
	relay = startRelay(t, relayCfg)
	relay.requireTip(t, two[restartLen-1])
	select {
	case <-held:
	case <-time.After(relayWait):
		t.Fatal("block promotion did not start")
	}
	relay.stop(t)
	require.True(
		t,
		logs.saw(promotionWaitLog),
		"shutdown did not overlap the write",
	)
	require.False(t, logs.saw("database close skipped"))
	require.False(t, logs.saw("skipping database close"))

	// Restart on the same database: same tip and state, and sync resumes.
	relay = startRelay(t, relayCfg)
	relay.requireTip(t, two[restartLen-1])
	// The held batch committed before storage closed: the next promotion,
	// against the same ceiling, starts after it.
	pending := logs.requirePending(t, 2)
	require.Equal(t, pending[0]-logs.heldTip(), pending[1])
	// Spent by block 16.
	relay.requireUtxo(t, sharedTx, false)
	relay.requireUtxo(t, lateTx, true)
	relay.requireUtxo(t, branchOneTx, false)
	require.NoError(t, upstreamB.Append(two[restartLen:]...))
	relay.requireTip(t, two[len(two)-1])
	restarted := startFollower(t, relay.ntnAddr)
	defer func() { require.NoError(t, restarted.Close()) }()
	requireFollowed(t, restarted, two)
	relay.stop(t)
}

type relayConfig struct {
	dir     string
	cardano *cardano.CardanoNodeConfig
	peers   []*net.TCPAddr
	logger  *slog.Logger
}

type testRelay struct {
	node    *dingo.Node
	cancel  context.CancelFunc
	runErr  chan error
	ntnAddr string
	ntcAddr string
	stopped bool
}

// startRelay runs a core-mode relay with the IndexerDB writer cmd/dingo uses and
// both upstreams as trusted local roots.
func startRelay(t *testing.T, cfg relayConfig) *testRelay {
	t.Helper()
	ntn := listen(t)
	ntc := listen(t)
	accessPoints := make(
		[]topology.TopologyConfigP2PAccessPoint,
		0,
		len(cfg.peers),
	)
	for _, addr := range cfg.peers {
		accessPoints = append(
			accessPoints,
			topology.TopologyConfigP2PAccessPoint{
				Address: addr.IP.String(),
				Port:    uint(addr.Port), //nolint:gosec
			},
		)
	}
	n, err := dingo.New(dingo.NewConfig(
		dingo.WithDatabasePath(cfg.dir),
		dingo.WithLogger(cfg.logger),
		dingo.WithPrometheusRegistry(prometheus.NewRegistry()),
		dingo.WithNetworkMagic(relayMagic),
		dingo.WithCardanoNodeConfig(cfg.cardano),
		dingo.WithStorageMode(dingo.StorageModeCore),
		dingo.WithIndexerWriterFactory(node.NewIndexerService),
		dingo.WithIntersectTip(false),
		// Praos selection: Genesis selection treats a peer whose tip is more
		// than one Genesis window behind the wall clock as stale, and the
		// capture's tip is older than that.
		dingo.WithGenesisBootstrap(false),
		// One promotion attempt at startup and none afterwards, so that the
		// held write is the only one.
		dingo.WithImmutableDB(dingo.ImmutableDBConfig{
			PromoteBatch:     1,
			PromoteFrequency: time.Hour,
		}),
		dingo.WithPluginSelection(plugin.CapabilityAPIUtxorpc, plugin.Selection{
			Provider: "builtin",
			Config:   map[string]any{"port": uint(0)},
		}),
		dingo.WithListeners(
			dingo.ListenerConfig{Listener: ntn},
			dingo.ListenerConfig{
				Listener:     ntc,
				UseNtC:       true,
				TrustedLocal: true,
			},
		),
		dingo.WithTopologyConfig(&topology.TopologyConfig{
			LocalRoots: []topology.TopologyConfigP2PLocalRoot{{
				AccessPoints: accessPoints,
				Trustable:    true,
				Valency:      uint(len(accessPoints)),
			}},
			UseLedgerAfterSlot: -1,
		}),
		dingo.WithShutdownTimeout(relayShutdownTimeout),
	))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	r := &testRelay{
		node:    n,
		cancel:  cancel,
		runErr:  make(chan error, 1),
		ntnAddr: ntn.Addr().String(),
		ntcAddr: ntc.Addr().String(),
	}
	go func() { r.runErr <- n.Run(ctx) }()
	return r
}

// stop requires a clean, bounded graceful shutdown.
func (r *testRelay) stop(t *testing.T) {
	t.Helper()
	r.stopped = true
	defer r.cancel()
	stopErr := make(chan error, 1)
	go func() { stopErr <- r.node.Stop() }()
	ctx, cancel := context.WithTimeout(context.Background(), relayWait)
	defer cancel()
	select {
	case err := <-stopErr:
		require.NoError(t, err, "graceful shutdown")
	case <-ctx.Done():
		t.Fatal("shutdown did not return")
	}
	select {
	case <-r.runErr:
	case <-ctx.Done():
		t.Fatal("run did not return")
	}
}

// abandon stops a relay that a failed assertion left running.
func (r *testRelay) abandon() {
	if r.stopped {
		return
	}
	_ = r.node.Stop()
	r.cancel()
	<-r.runErr
}

// ntc runs query over a fresh node-to-client connection, reporting false when
// the relay cannot answer yet.
func (r *testRelay) ntc(query func(*ouroboros.Connection) (bool, error)) bool {
	raw, err := net.DialTimeout("tcp", r.ntcAddr, time.Second)
	if err != nil {
		return false
	}
	conn, err := ouroboros.New(
		ouroboros.WithConnection(raw),
		ouroboros.WithNetworkMagic(relayMagic),
	)
	if err != nil {
		_ = raw.Close()
		return false
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), relayWait)
		defer cancel()
		_ = conn.Close(ctx)
		for range conn.ErrorChan() {
		}
	}()
	ok, err := query(conn)
	return err == nil && ok
}

func (r *testRelay) requireTip(t *testing.T, block ledger.Block) {
	t.Helper()
	want := blockPoint(block)
	var got pcommon.Point
	require.Eventually(t, func() bool {
		return r.ntc(func(conn *ouroboros.Connection) (bool, error) {
			point, err := conn.LocalStateQuery().Client.GetChainPoint()
			if err != nil {
				return false, err
			}
			got = *point
			return got.Slot == want.Slot &&
				string(got.Hash) == string(want.Hash), nil
		})
	}, relayWait, 20*time.Millisecond,
		"tip slot %d hash %x", want.Slot, want.Hash)
}

// requireUtxo checks whether output 0 of the transaction is unspent.
func (r *testRelay) requireUtxo(t *testing.T, txHash string, present bool) {
	t.Helper()
	input, err := shelley.NewShelleyTransactionInput(txHash, 0)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return r.ntc(func(conn *ouroboros.Connection) (bool, error) {
			res, err := conn.LocalStateQuery().Client.GetUTxOByTxIn(
				[]ledger.TransactionInput{input},
			)
			if err != nil {
				return false, err
			}
			return (len(res.Results) == 1) == present, nil
		})
	}, relayWait, 20*time.Millisecond, "utxo %s#0 present=%t", txHash, present)
}

func (r *testRelay) requireInMempool(t *testing.T, id [32]byte) {
	t.Helper()
	require.Eventually(t, func() bool {
		return r.ntc(func(conn *ouroboros.Connection) (bool, error) {
			return conn.LocalTxMonitor().Client.HasTxForEra(
				ledger.TxTypeConway,
				id[:],
			)
		})
	}, relayWait, 20*time.Millisecond, "transaction %x admitted", id)
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return ln
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), relayWait)
	defer cancel()
	var conn net.Conn
	require.Eventually(t, func() bool {
		var err error
		conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		return err == nil
	}, relayWait, 20*time.Millisecond, "dial %s", addr)
	return conn
}

// newUpstream returns a peer and the listener it is to accept from.
func newUpstream(
	t *testing.T,
	blocks []ledger.Block,
) (*peer.Upstream, net.Listener, *net.TCPAddr) {
	t.Helper()
	upstream, err := peer.NewUpstream(peer.UpstreamConfig{
		Blocks:       blocks,
		NetworkMagic: relayMagic,
	})
	require.NoError(t, err)
	ln := listen(t)
	addr, ok := ln.Addr().(*net.TCPAddr)
	require.True(t, ok)
	return upstream, ln, addr
}

// requireServing waits until upstream has sent the relay its whole chain.
func requireServing(t *testing.T, upstream *peer.Upstream) {
	t.Helper()
	timeout := time.After(relayWait)
	for {
		select {
		case event := <-upstream.Events():
			if event.Kind == peer.EventAwaitReply {
				return
			}
		case <-timeout:
			t.Fatal("relay did not sync from the second upstream")
		}
	}
}

func startFollower(t *testing.T, addr string) *peer.Follower {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), relayWait)
	defer cancel()
	follower, err := peer.NewFollowerContext(ctx, peer.FollowerConfig{
		Conn:         dial(t, addr),
		NetworkMagic: relayMagic,
		KeepAlive:    true,
		FetchBlocks:  true,
	})
	require.NoError(t, err)
	return follower
}

// requireFollowed waits until the relay has served exactly this chain, headers
// and block bodies, to the downstream peer.
func requireFollowed(t *testing.T, f *peer.Follower, chain []ledger.Block) {
	t.Helper()
	want := make([]pcommon.Point, 0, len(chain))
	for _, block := range chain {
		want = append(want, blockPoint(block))
	}
	require.Eventually(t, func() bool {
		if !slices.EqualFunc(f.Followed(), want, func(a, b pcommon.Point) bool {
			return a.Slot == b.Slot && string(a.Hash) == string(b.Hash)
		}) {
			return false
		}
		for i, point := range want {
			block, ok := f.Block(point)
			if !ok || string(block.Cbor()) != string(chain[i].Cbor()) {
				return false
			}
		}
		return true
	}, relayWait, 20*time.Millisecond, "downstream serves %d blocks", len(chain))
	require.NoError(t, f.Err())
}

func blockPoint(block ledger.Block) pcommon.Point {
	return pcommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
}

func referenceBlocks(
	t *testing.T,
	ref, branch string,
	count int,
) []ledger.Block {
	t.Helper()
	blocks := make([]ledger.Block, 0, count)
	for i := range count {
		raw, err := os.ReadFile(
			filepath.Join(ref, branch, fmt.Sprintf("block-%d.cbor", i)),
		)
		require.NoError(t, err)
		block, err := ledger.NewBlockFromCbor(ledger.BlockTypeConway, raw)
		require.NoError(t, err)
		blocks = append(blocks, block)
	}
	return blocks
}

func referenceTx(t *testing.T, ref, hash string) peer.Tx {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(ref, "transactions", hash+".cbor"))
	require.NoError(t, err)
	tx := peer.Tx{EraId: ledger.TxTypeConway, Raw: raw}
	id, err := hex.DecodeString(hash)
	require.NoError(t, err)
	copy(tx.ID[:], id)
	return tx
}

// referenceCardanoConfig builds a node configuration from the capture's
// genesis files, with the start time moved so that lastSlot is just past.
func referenceCardanoConfig(
	t *testing.T,
	ref string,
	lastSlot uint64,
) *cardano.CardanoNodeConfig {
	t.Helper()
	dir := t.TempDir()
	var config strings.Builder
	config.WriteString(
		`{"Protocol": "Cardano", "RequiresNetworkMagic": "RequiresMagic",` +
			`"ExperimentalHardForksEnabled": true,`,
	)
	for _, era := range []string{
		"Shelley", "Allegra", "Mary", "Alonzo", "Babbage", "Conway",
	} {
		fmt.Fprintf(&config, `"Test%sHardForkAtEpoch": 0,`, era)
	}
	for i, genesis := range []struct{ key, path string }{
		{"Byron", "byron/genesis.json"},
		{"Shelley", "genesis/genesis.json"},
		{"Alonzo", "genesis/genesis.alonzo.json"},
		{"Conway", "genesis/genesis.conway.json"},
		{"Dijkstra", "genesis/genesis.dijkstra.json"},
	} {
		raw, err := os.ReadFile(filepath.Join(ref, genesis.path))
		require.NoError(t, err)
		name := genesis.key + ".json"
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), raw, 0o600))
		if i > 0 {
			config.WriteString(",")
		}
		fmt.Fprintf(&config, `"%sGenesisFile": %q`, genesis.key, name)
	}
	config.WriteString("}")
	path := filepath.Join(dir, "config.json")
	require.NoError(t, os.WriteFile(path, []byte(config.String()), 0o600))
	cfg, err := cardano.NewCardanoNodeConfigFromFile(path)
	require.NoError(t, err)
	start := time.Now().UTC().Truncate(time.Second).
		Add(-time.Duration(lastSlot+1) * time.Second) //nolint:gosec
	cfg.ShelleyGenesis().SystemStart = start
	cfg.ByronGenesis().StartTime = int(start.Unix())
	return cfg
}

// relayLog records what the relay logged and can hold the block promotion
// goroutine inside a write, releasing it once shutdown reports that it is
// waiting past its deadline for that write. Debug records are enabled only
// while a hold is armed, for the one the hold waits on.
type relayLog struct {
	state *relayLogState
	slog.Handler
}

type relayLogState struct {
	mu       sync.Mutex
	messages []string
	tail     strings.Builder
	// pending is blocks_pending of each promotionStartLog record.
	pending []uint64
	// tip is tip_index of the held write.
	tip     uint64
	armed   atomic.Bool
	held    chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *relayLogState) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tail.Write(p)
}

func newRelayLog() relayLog {
	state := &relayLogState{
		held:    make(chan struct{}),
		release: make(chan struct{}),
	}
	return relayLog{
		state: state,
		Handler: slog.NewTextHandler(
			state,
			&slog.HandlerOptions{Level: slog.LevelInfo},
		),
	}
}

func (l relayLog) Enabled(ctx context.Context, level slog.Level) bool {
	return l.Handler.Enabled(ctx, level) || l.state.armed.Load()
}

func (l relayLog) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == promotionHoldLog &&
		l.state.armed.CompareAndSwap(true, false) {
		l.state.mu.Lock()
		l.state.messages = append(l.state.messages, record.Message)
		l.state.tip = recordUint(record, "tip_index")
		l.state.mu.Unlock()
		close(l.state.held)
		<-l.state.release
		return nil
	}
	if !l.Handler.Enabled(ctx, record.Level) {
		return nil
	}
	l.state.mu.Lock()
	l.state.messages = append(l.state.messages, record.Message)
	if record.Message == promotionStartLog {
		l.state.pending = append(
			l.state.pending,
			recordUint(record, "blocks_pending"),
		)
	}
	l.state.mu.Unlock()
	err := l.Handler.Handle(ctx, record)
	if record.Message == promotionWaitLog {
		l.releasePromotion()
	}
	return err
}

func recordUint(record slog.Record, key string) uint64 {
	var v uint64
	record.Attrs(func(attr slog.Attr) bool {
		if attr.Key != key {
			return true
		}
		switch attr.Value.Kind() {
		case slog.KindUint64:
			v = attr.Value.Uint64()
		case slog.KindInt64:
			v = uint64(max(attr.Value.Int64(), 0))
		}
		return false
	})
	return v
}

func (l relayLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	l.Handler = l.Handler.WithAttrs(attrs)
	return l
}

func (l relayLog) WithGroup(name string) slog.Handler {
	l.Handler = l.Handler.WithGroup(name)
	return l
}

// holdPromotion holds the next promotion write and returns a channel closed
// once it is held.
func (l relayLog) holdPromotion() <-chan struct{} {
	l.state.armed.Store(true)
	return l.state.held
}

func (l relayLog) releasePromotion() {
	l.state.once.Do(func() { close(l.state.release) })
}

func (l relayLog) heldTip() uint64 {
	l.state.mu.Lock()
	defer l.state.mu.Unlock()
	return l.state.tip
}

// requirePending waits for count promotionStartLog records and returns their
// blocks_pending values.
func (l relayLog) requirePending(t *testing.T, count int) []uint64 {
	t.Helper()
	var pending []uint64
	require.Eventually(t, func() bool {
		l.state.mu.Lock()
		defer l.state.mu.Unlock()
		pending = slices.Clone(l.state.pending)
		return len(pending) >= count
	}, relayWait, 10*time.Millisecond, "%d promotion steps", count)
	require.Len(t, pending, count)
	return pending
}

func (l relayLog) saw(message string) bool {
	l.state.mu.Lock()
	defer l.state.mu.Unlock()
	return slices.ContainsFunc(l.state.messages, func(got string) bool {
		return strings.HasPrefix(got, message)
	})
}

func (l relayLog) dumpOnFailure(t *testing.T) {
	if !t.Failed() {
		return
	}
	l.state.mu.Lock()
	defer l.state.mu.Unlock()
	out := l.state.tail.String()
	t.Log(out[max(len(out)-20000, 0):])
}
