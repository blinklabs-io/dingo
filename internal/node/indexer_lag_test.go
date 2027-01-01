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

package node

import (
	"context"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/indexer"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// heldSource is a ledger whose tip the test moves and whose next block read it
// can hold, which keeps the writer inside one pass.
type heldSource struct {
	indexer.ChainSource

	mu      sync.Mutex
	tip     ochainsync.Tip
	gate    chan struct{}
	entered chan struct{}
}

func (s *heldSource) LedgerTip(context.Context) (ochainsync.Tip, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tip, nil
}

func (s *heldSource) advance(b models.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tip = ochainsync.Tip{
		Point:       ocommon.NewPoint(b.Slot, b.Hash),
		BlockNumber: b.Number,
	}
}

// hold makes block reads wait until release, and reports the first one.
func (s *heldSource) hold() (entered <-chan struct{}, release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gate, first := make(chan struct{}), make(chan struct{}, 1)
	s.gate, s.entered = gate, first
	return first, sync.OnceFunc(func() { close(gate) })
}

func (s *heldSource) BlocksAfter(
	ctx context.Context,
	after indexerdb.Tip,
	throughSlot uint64,
	limit int,
) ([]models.Block, error) {
	s.mu.Lock()
	gate, entered := s.gate, s.entered
	s.mu.Unlock()
	if gate != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.ChainSource.BlocksAfter(ctx, after, throughSlot, limit)
}

func gaugeValue(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("metric %s is not registered", name)
	return 0
}

// lagFixture is a ledger database loaded from preview blocks and an empty
// IndexerDB beside it.
type lagFixture struct {
	consensus *database.Database
	indexerDB *database.Database
	nodeCfg   *cardano.CardanoNodeConfig
	logger    *slog.Logger
}

func newLagFixture(t *testing.T) lagFixture {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	dataDir := t.TempDir()
	selections := internalplugins.StorageSelections{
		Blob: plugin.Selection{
			Provider: "badger", Config: testutil.BadgerBlobConfig(),
		},
		Metadata: plugin.Selection{
			Provider: "sqlite",
			Config:   map[string]any{},
		},
	}
	deps := internalplugins.StorageDependencies{
		DataDir: dataDir, StorageMode: "core", Logger: logger,
	}
	dbConfig := &database.Config{
		DataDir: dataDir, Logger: logger, StorageMode: "core",
		IndexerLayout: "split", Network: "preview",
	}
	runtime, err := internalplugins.OpenDatabase(ctx, dbConfig, selections, deps)
	require.NoError(t, err)
	consensus := runtime.Database
	t.Cleanup(func() {
		require.NoError(t, runtime.Close(context.WithoutCancel(ctx)))
	})
	require.NoError(t, LoadWithDB(
		ctx, &config.Config{Network: "preview"}, logger,
		copyImmutableChunkPrefix(t, 4), consensus,
	))
	indexerDB, err := internalplugins.OpenIndexerDatabase(
		ctx, runtime.Host, consensus, dbConfig, selections, deps,
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, indexerDB.Close()) })
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	return lagFixture{
		consensus: consensus, indexerDB: indexerDB,
		nodeCfg: nodeCfg, logger: logger,
	}
}

func (f lagFixture) service(
	t *testing.T,
	src indexer.ChainSource,
	reg *prometheus.Registry,
) *IndexerService {
	t.Helper()
	svc, err := newIndexerService(dingo.IndexerWriterDeps{
		Consensus: f.consensus, Indexer: f.indexerDB,
		NodeConfig: f.nodeCfg, Logger: f.logger, MaxReadyLagBlocks: 10,
		PromRegistry: reg,
	}, src, indexer.DefaultBatchBlocks)
	require.NoError(t, err)
	return svc
}

// The lag gauges must follow the ledger while one writer pass is held, and
// return to zero once the pass is released and catches up.
func TestIndexerLagAdvancesWhileAWriterPassIsHeld(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newLagFixture(t)
	consensus := f.consensus
	ledgerTip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	blockAt := func(index uint64) models.Block {
		t.Helper()
		b, err := consensus.BlockByIndex(index, nil)
		require.NoError(t, err)
		return b
	}
	first, second := blockAt(10), blockAt(11)
	last, err := database.BlockByHash(ctx, consensus, ledgerTip.Point.Hash)
	require.NoError(t, err)
	require.Greater(t, last.Number, second.Number+1)

	reg := prometheus.NewRegistry()
	src := &heldSource{ChainSource: indexer.NewDatabaseSource(consensus)}
	src.advance(first)
	svc := f.service(t, src, reg)
	require.NoError(t, svc.Start(ctx))
	t.Cleanup(func() { require.NoError(t, svc.Stop(context.Background())) })

	lagBlocks := func() float64 {
		return gaugeValue(t, reg, "dingo_indexer_lag_blocks")
	}
	lagSeconds := func() float64 {
		return gaugeValue(t, reg, "dingo_indexer_lag_seconds")
	}
	testutil.WaitForCondition(t, func() bool {
		tip, err := svc.Store().Tip(nil)
		return err == nil && tip.Slot == first.Slot && lagBlocks() == 0
	}, 60*time.Second, "the IndexerDB to reach the first ledger tip")

	entered, release := src.hold()
	t.Cleanup(release) // runs before Stop
	src.advance(second)
	svc.Wake()
	testutil.RequireReceive(t, entered, 30*time.Second, "writer pass held")

	src.advance(last)
	want := float64(last.Number - first.Number)
	testutil.WaitForCondition(t, func() bool {
		return lagBlocks() == want && lagSeconds() > 0
	}, 30*time.Second, "lag to follow the ledger while the writer pass is held")

	release()
	testutil.WaitForCondition(t, func() bool {
		tip, err := svc.Store().Tip(nil)
		return err == nil && tip.Slot == last.Slot &&
			lagBlocks() == 0 && lagSeconds() == 0
	}, 60*time.Second, "lag to return to zero after the pass is released")

	// A stopped writer no longer knows how far behind it is.
	require.NoError(t, svc.Stop(ctx))
	require.True(t, math.IsInf(lagBlocks(), 1), "lag in blocks after stop")
	require.True(t, math.IsInf(lagSeconds(), 1), "lag in seconds after stop")
}

// afterGenesisSource serves the chain as if its stored history began after
// block from, as a restore that kept only recent blocks leaves it.
type afterGenesisSource struct {
	indexer.ChainSource

	from indexerdb.Tip
}

func (s afterGenesisSource) BlocksAfter(
	ctx context.Context,
	after indexerdb.Tip,
	throughSlot uint64,
	limit int,
) ([]models.Block, error) {
	if after.IsZero() {
		after = s.from
	}
	return s.ChainSource.BlocksAfter(ctx, after, throughSlot, limit)
}

// A writer that ends on its own, without Stop, must stop the lag observer:
// the service finishes and both lag gauges read unknown.
func TestIndexerLagIsUnknownOnceTheWriterEnds(t *testing.T) {
	t.Parallel()
	f := newLagFixture(t)
	from, err := f.consensus.BlockByIndex(10, nil)
	require.NoError(t, err)
	reg := prometheus.NewRegistry()
	svc := f.service(t, afterGenesisSource{
		ChainSource: indexer.NewDatabaseSource(f.consensus),
		from: indexerdb.Tip{
			Slot: from.Slot, BlockNumber: from.Number, Hash: from.Hash,
		},
	}, reg)
	require.NoError(t, svc.Start(context.Background()))
	t.Cleanup(func() { _ = svc.Stop(context.Background()) })

	svc.mu.Lock()
	done := svc.done
	svc.mu.Unlock()
	testutil.RequireReceive(t, done, 60*time.Second, "the service to end")
	svc.mu.Lock()
	runErr := svc.runErr
	svc.mu.Unlock()
	require.ErrorIs(t, runErr, indexer.ErrChainNotFromGenesis)
	require.True(t, math.IsInf(
		gaugeValue(t, reg, "dingo_indexer_lag_blocks"), 1,
	), "lag in blocks after the writer ends")
	require.True(t, math.IsInf(
		gaugeValue(t, reg, "dingo_indexer_lag_seconds"), 1,
	), "lag in seconds after the writer ends")
}
