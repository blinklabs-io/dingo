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
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/plugin"
	"github.com/blinklabs-io/dingo/topology"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/ledger"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/blinklabs-io/ouroboros-mock/peer"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The chains are ouroboros-mock's reference capture: two cardano-node branches
// that share no block, with k=20.
const (
	originForkMagic = 42
	originForkWait  = 60 * time.Second
	// Longer than adoption takes without contention.
	originForkBlockInterval = 5 * time.Second
)

// TestLongerForkFromOriginOfNonFollowedPeerIsAdopted covers a Praos node that
// follows one upstream while another offers a longer chain forking at origin.
// Switching rolls back eight blocks, well within k.
func TestLongerForkFromOriginOfNonFollowedPeerIsAdopted(t *testing.T) {
	t.Parallel()

	ref := filepath.Join(
		fixtures.NewHarness(fixtures.HarnessConfig{}).FixturesRoot(),
		"..", "..", "benchmark", "testdata", "reference",
	)
	for _, tc := range []struct {
		name string
		// switching starts the second upstream on the followed chain and
		// moves it to the fork once the node is connected to it.
		switching bool
	}{
		{name: "upstream connects with the fork"},
		{name: "connected upstream switches to the fork", switching: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			one := originForkBlocks(t, ref, "chain1", 8)
			// The second upstream offers forkLen blocks of the other branch
			// and keeps producing from the rest.
			const forkLen = 12
			two := originForkBlocks(t, ref, "chain2", 2*forkLen)
			cfg := originForkCardanoConfig(t, ref, two[len(two)-1].SlotNumber())

			upstreamA, lnA, addrA := originForkUpstream(t, one)
			require.NoError(t, upstreamA.Accept(lnA))
			t.Cleanup(func() { require.NoError(t, upstreamA.Close()) })
			initial := two[:forkLen]
			if tc.switching {
				initial = one
			}
			upstreamB, lnB, addrB := originForkUpstream(t, initial)
			t.Cleanup(func() { require.NoError(t, upstreamB.Close()) })

			ntcAddr := startOriginForkNode(t, cfg, addrA, addrB)
			requireOriginForkTip(t, ntcAddr, one[len(one)-1])

			require.NoError(t, upstreamB.Accept(lnB))
			if tc.switching {
				awaitOriginForkServed(t, upstreamB)
				_, err := upstreamB.SwitchFork(two[:forkLen])
				require.NoError(t, err)
			}
			requireOriginForkAdopted(t, ntcAddr, upstreamB, two, forkLen)
		})
	}
}

// startOriginForkNode runs a core-mode node with both upstreams as trusted
// local roots and returns its node-to-client address.
func startOriginForkNode(
	t *testing.T,
	cfg *cardano.CardanoNodeConfig,
	peers ...*net.TCPAddr,
) string {
	t.Helper()
	ntn := originForkListener(t)
	ntc := originForkListener(t)
	accessPoints := make(
		[]topology.TopologyConfigP2PAccessPoint,
		0,
		len(peers),
	)
	for _, addr := range peers {
		accessPoints = append(
			accessPoints,
			topology.TopologyConfigP2PAccessPoint{
				Address: addr.IP.String(),
				Port:    uint(addr.Port), //nolint:gosec
			},
		)
	}
	n, err := dingo.New(dingo.NewConfig(
		dingo.WithDatabasePath(t.TempDir()),
		dingo.WithLogger(originForkLogger(t)),
		dingo.WithPrometheusRegistry(prometheus.NewRegistry()),
		dingo.WithNetworkMagic(originForkMagic),
		dingo.WithCardanoNodeConfig(cfg),
		dingo.WithStorageMode(dingo.StorageModeCore),
		dingo.WithIntersectTip(false),
		// Praos selection: the capture's tip is older than one Genesis window.
		dingo.WithGenesisBootstrap(false),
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
	))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- n.Run(ctx) }()
	t.Cleanup(func() {
		defer cancel()
		require.NoError(t, n.Stop())
		select {
		case <-runErr:
		case <-time.After(originForkWait):
			t.Error("node run did not return")
		}
	})
	return ntc.Addr().String()
}

// requireOriginForkAdopted waits for the node's tip to reach block forkLen or
// later of the fork. The upstream, which starts with forkLen blocks, produces
// another one whenever the node has not got there for a while, as a live chain
// would: an idle upstream leaves a chain-sync re-intersect nothing to act on.
func requireOriginForkAdopted(
	t *testing.T,
	ntcAddr string,
	upstream *peer.Upstream,
	chain []ledger.Block,
	forkLen int,
) {
	t.Helper()
	served := forkLen
	nextBlock := time.Now().Add(originForkBlockInterval)
	require.Eventually(t, func() bool {
		point, err := originForkChainPoint(ntcAddr)
		if err == nil && slices.ContainsFunc(
			chain[forkLen-1:],
			func(block ledger.Block) bool {
				return block.SlotNumber() == point.Slot &&
					bytes.Equal(block.Hash().Bytes(), point.Hash)
			},
		) {
			return true
		}
		if served < len(chain) && time.Now().After(nextBlock) {
			if err := upstream.Append(chain[served]); err != nil {
				return false
			}
			served++
			nextBlock = time.Now().Add(originForkBlockInterval)
		}
		return false
	}, originForkWait, 20*time.Millisecond, "node did not adopt the fork")
}

// originForkLogger keeps the node's log and prints its tail if the test fails.
func originForkLogger(t *testing.T) *slog.Logger {
	t.Helper()
	file, err := os.Create(filepath.Join(t.TempDir(), "node.log"))
	require.NoError(t, err)
	t.Cleanup(func() {
		defer func() { _ = file.Close() }()
		if !t.Failed() {
			return
		}
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			return
		}
		raw, err := io.ReadAll(file)
		if err != nil {
			return
		}
		lines := strings.Split(string(raw), "\n")
		t.Log(strings.Join(lines[max(len(lines)-60, 0):], "\n"))
	})
	return slog.New(slog.NewTextHandler(file, nil))
}

func requireOriginForkTip(t *testing.T, ntcAddr string, block ledger.Block) {
	t.Helper()
	want := fmt.Sprintf("%d %x", block.SlotNumber(), block.Hash().Bytes())
	require.Eventually(t, func() bool {
		point, err := originForkChainPoint(ntcAddr)
		if err != nil {
			return false
		}
		return fmt.Sprintf("%d %x", point.Slot, point.Hash) == want
	}, originForkWait, 20*time.Millisecond,
		"node tip did not reach %s", want)
}

func originForkChainPoint(ntcAddr string) (*pcommon.Point, error) {
	raw, err := net.DialTimeout("tcp", ntcAddr, time.Second)
	if err != nil {
		return nil, err
	}
	conn, err := ouroboros.New(
		ouroboros.WithConnection(raw),
		ouroboros.WithNetworkMagic(originForkMagic),
	)
	if err != nil {
		_ = raw.Close()
		return nil, err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), originForkWait)
		defer cancel()
		_ = conn.Close(ctx)
		for range conn.ErrorChan() {
		}
	}()
	return conn.LocalStateQuery().Client.GetChainPoint()
}

func originForkListener(t *testing.T) net.Listener {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return ln
}

func originForkUpstream(
	t *testing.T,
	blocks []ledger.Block,
) (*peer.Upstream, net.Listener, *net.TCPAddr) {
	t.Helper()
	upstream, err := peer.NewUpstream(peer.UpstreamConfig{
		Blocks:       blocks,
		NetworkMagic: originForkMagic,
	})
	require.NoError(t, err)
	ln := originForkListener(t)
	addr, ok := ln.Addr().(*net.TCPAddr)
	require.True(t, ok)
	return upstream, ln, addr
}

// awaitOriginForkServed waits until the node has been sent upstream's whole
// chain.
func awaitOriginForkServed(t *testing.T, upstream *peer.Upstream) {
	t.Helper()
	timeout := time.After(originForkWait)
	for {
		select {
		case event := <-upstream.Events():
			if event.Kind == peer.EventAwaitReply {
				return
			}
		case <-timeout:
			t.Fatal("node did not sync from the second upstream")
		}
	}
}

func originForkBlocks(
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

// originForkCardanoConfig builds a node configuration from the capture's
// genesis files, with the start time moved so that lastSlot is just past.
func originForkCardanoConfig(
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
