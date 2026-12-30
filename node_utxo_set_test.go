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
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	internalconfig "github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func init() {
	utxoset.DefaultMemTableSize = 8 << 20
	utxoset.DefaultBlockCacheSize = 1 << 20
}

// TestCheckUtxoSetMigratedMarksAFreshDatabase marks a v0.94.2 database at
// origin as holding its UTxO set only in the live UTxO set.
// checkUtxoSetMigrated alone refuses an unmarked synced database;
// migrateUtxoRows is what marks one.
func TestCheckUtxoSetMigratedMarksAFreshDatabase(t *testing.T) {
	t.Parallel()
	node := func(db *database.Database) *Node {
		n := &Node{db: db}
		n.config.dataDir = t.TempDir()
		return n
	}

	fresh, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(fresh) })
	require.NoError(t, node(fresh).checkUtxoSetMigrated())
	require.NoError(t, node(fresh).checkUtxoSetMigrated(), "already marked")

	synced, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(synced) })
	require.NoError(t, synced.SetTip(ochainsync.Tip{
		Point: ocommon.Point{Slot: 10, Hash: bytes.Repeat([]byte{1}, 32)},
	}, nil))
	require.Error(t, node(synced).checkUtxoSetMigrated())
}

// TestMigrateUtxoRowsMarksASyncedDatabase moves a synced v0.94.2 database that
// holds its UTxO set in the metadata store into the live UTxO set instead of
// refusing it, and leaves a marked database that has no move pending alone.
func TestMigrateUtxoRowsMarksASyncedDatabase(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	tip := ocommon.Point{Slot: 10, Hash: bytes.Repeat([]byte{1}, 32)}
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	n := &Node{db: db, utxoSet: set}
	n.config.dataDir = t.TempDir()
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))

	require.Error(t, n.checkUtxoSetMigrated(), "unmarked before the move")
	require.NoError(t, n.migrateUtxoRows(t.Context()))
	require.NoError(t, n.checkUtxoSetMigrated())
	setTip, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, tip, setTip)
	progress, err := db.GetSyncState(utxoset.MigrationSyncKey, nil)
	require.NoError(t, err)
	require.Empty(t, progress)
	require.NoError(t, n.migrateUtxoRows(t.Context()), "nothing pending")

	n.utxoSet = nil
	require.NoError(
		t,
		n.migrateUtxoRows(t.Context()),
		"marked: nothing to move",
	)
}

// TestMigrateUtxoRowsNeedsTheSet requires an unmarked synced v0.94.2 database
// to name the missing live UTxO set rather than tell the operator to resync.
func TestMigrateUtxoRowsNeedsTheSet(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewReleasedDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.Point{Slot: 10, Hash: bytes.Repeat([]byte{1}, 32)},
	}, nil))
	n := &Node{db: db}
	n.config.dataDir = t.TempDir()
	err = n.migrateUtxoRows(t.Context())
	require.ErrorContains(t, err, "live UTxO set")
	require.NotContains(t, err.Error(), "resync")
}

// TestReinitializeCoreStorageClearsTheUtxoSetReconciledMark requires a live
// Restore or Truncate rebuild to invalidate the set's reconcile, so the
// startup stake backfill waits for the reconcile of the rebuilt ledger.
func TestReinitializeCoreStorageClearsTheUtxoSetReconciledMark(t *testing.T) {
	t.Parallel()
	n := &Node{utxoSetReconciled: true}
	n.config.cfg = &internalconfig.Config{}

	// The rebuild cannot complete for a Node with no resolved storage
	// plugins; the mark is cleared before that failure returns.
	require.Error(t, n.reinitializeCoreStorage(t.Context()))
	require.False(t, n.utxoSetReconciled)
}

func TestCheckpointPolicyWaitsForTheWallClockTip(t *testing.T) {
	t.Parallel()
	p := checkpointPolicy{every: 2}
	// Replaying history: nothing is written and no epoch is counted.
	for epoch := range uint64(50) {
		require.False(t, p.due(epoch, false, utxoSetCheckpointNearTipSlots+1))
	}
	// First pass near the tip with no checkpoint writes one at once.
	require.True(t, p.due(50, false, 0))
	require.False(t, p.due(51, true, 0))
	require.True(t, p.due(52, true, 0))
	// Falling behind again pauses it without losing the count.
	require.False(t, p.due(60, true, utxoSetCheckpointNearTipSlots+1))
	require.True(t, p.due(60, true, utxoSetCheckpointNearTipSlots))
}

func TestCheckpointPolicyCountsAnEarlierRunsCheckpointFromNow(t *testing.T) {
	t.Parallel()
	p := checkpointPolicy{every: 1}
	require.False(t, p.due(10, true, 0))
	require.True(t, p.due(11, true, 0))
}

// TestCloseUtxoSetStopsARunningCheckpointCopy requires closing the set to
// cancel a checkpoint copy and wait for its goroutine, so the copy never runs
// against a closed set.
func TestCloseUtxoSetStopsARunningCheckpointCopy(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{
		Dir: t.TempDir(), CheckpointDir: t.TempDir(), CheckpointKeep: 2,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	entered := make(chan struct{})
	set.SetCheckpointBarrier(func(ctx context.Context) (func(), error) {
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	n := &Node{utxoSet: set}
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	n.anchoredUtxoSet.Store(set)
	tip := ocommon.Point{Slot: 1, Hash: bytes.Repeat([]byte{1}, 32)}
	require.NoError(t, set.LoadUtxoSet(tip,
		func(func([]byte, uint32, []byte) error) error { return nil }))
	ended := make(chan struct{})
	require.True(
		t,
		n.launchUtxoSetCheckpoint(t.Context(), set, func() { close(ended) }),
	)
	<-entered

	require.NoError(t, n.closeUtxoSet())

	select {
	case <-ended:
	default:
		t.Fatal("the checkpoint copy was still running when the set closed")
	}
	require.False(t, n.launchUtxoSetCheckpoint(t.Context(), set, func() {}),
		"a copy started after the set closed")
}

// TestUtxoSetSizeIsReported requires dingo_database_size_bytes to carry the
// live UTxO set's data bytes as store="utxoset".
func TestUtxoSetSizeIsReported(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), PromRegistry: reg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	// Badger sizes its files when it opens, so a set reopened after its
	// first close reports the tables that close flushed.
	dir := t.TempDir()
	first, err := utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)
	require.NoError(t, first.Close())
	set, err := utxoset.Open(utxoset.Config{Dir: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	require.Positive(t, set.DataBytes())
	n := &Node{db: db}

	n.registerUtxoSetDiskSizes(set)

	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, mf := range families {
		if mf.GetName() != "dingo_database_size_bytes" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "store" {
					got[l.GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
	}
	require.Contains(t, got, "utxoset")
	require.Contains(t, got, "utxoset_checkpoint")
	require.Equal(t, float64(set.DataBytes()), got["utxoset"])
	require.Positive(t, got["utxoset"])
}

func TestUtxoSetConfigCarriesTheStorageSizes(t *testing.T) {
	t.Parallel()
	cfg := NewConfig(WithLedgerUtxoStorage(5<<20, 12<<20))
	n := &Node{config: cfg}
	got := n.utxoSetConfig()
	require.Equal(t, int64(5<<20), got.BlockCacheSize)
	require.Equal(t, int64(12<<20), got.MemTableSize)

	unset := (&Node{config: NewConfig()}).utxoSetConfig()
	require.Zero(t, unset.BlockCacheSize)
	require.Zero(t, unset.MemTableSize)
}

func TestRestoreStorageConfigCarriesTheStorageSizes(t *testing.T) {
	t.Parallel()
	n := &Node{config: NewConfig(WithLedgerUtxoStorage(5<<20, 12<<20))}
	got := n.restoreStorageConfig()
	require.Equal(t, int64(5<<20), got.UtxoSetBlockCacheSize)
	require.Equal(t, int64(12<<20), got.UtxoSetMemTableSize)
}

func TestConfigValidateChecksTheLedgerUtxoStorageSizes(t *testing.T) {
	t.Parallel()
	validConfig := func(blockCache, memTable int64) Config {
		return NewConfig(
			WithNetworkMagic(1),
			WithListeners(ListenerConfig{
				ListenNetwork: "tcp",
				ListenAddress: "127.0.0.1:0",
			}),
			WithLedgerUtxoStorage(blockCache, memTable),
		)
	}
	for _, tc := range []struct {
		name                 string
		blockCache, memTable int64
		wantError            string
	}{
		{name: "unset"},
		{name: "memtable at the minimum", memTable: 6990507},
		{
			name: "negative block cache", blockCache: -1,
			wantError: "ledgerUtxoBlockCacheSize must not be negative",
		},
		{
			name: "negative memtable", memTable: -1,
			wantError: "ledgerUtxoMemTableSize must not be negative",
		},
		{
			name: "memtable below the minimum", memTable: 6990506,
			wantError: "ledgerUtxoMemTableSize must be zero or at least",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			n := &Node{config: validConfig(tc.blockCache, tc.memTable)}
			err := n.configValidate()
			if tc.wantError == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

// Bark verifies a snapshot by restoring it, so its lifecycle service opens the
// live UTxO set with the node's sizes.
func TestBarkLifecycleServiceCarriesTheStorageSizes(t *testing.T) {
	t.Parallel()
	n := &Node{config: NewConfig(WithLedgerUtxoStorage(5<<20, 12<<20))}
	got := n.barkLifecycleService().RestoreStorageConfig()
	require.Equal(t, int64(5<<20), got.UtxoSetBlockCacheSize)
	require.Equal(t, int64(12<<20), got.UtxoSetMemTableSize)
}

func TestNodeReleasedMigrationPopulatesMetadataDataDirOverride(t *testing.T) {
	t.Parallel()
	utxoDir := t.TempDir()
	metaDir := t.TempDir()

	n := &Node{
		config: Config{
			dataDir: utxoDir,
			pluginSelections: map[plugin.Capability]plugin.Selection{
				plugin.CapabilityStorageBlob: {
					Provider: "badger",
					Config:   testutil.BadgerBlobConfig(),
				},
				plugin.CapabilityStorageMetadata: {
					Provider: "sqlite",
					Config:   map[string]any{"dataDir": metaDir},
				},
			},
		},
	}
	m, err := n.releasedMigration()
	require.NoError(t, err)
	require.Equal(t, utxoDir, m.UtxoSet.DataDir)
	require.Equal(t, metaDir, m.MetadataDataDir)

	// Non-SQLite providers must not fail or populate MetadataDataDir.
	for _, provider := range []string{"", "postgres", "mysql"} {
		n.config.pluginSelections[plugin.CapabilityStorageMetadata] = plugin.Selection{
			Provider: provider,
			Config:   map[string]any{"unknownSQLiteField": "ignored"},
		}
		m, err := n.releasedMigration()
		require.NoError(t, err)
		require.Empty(t, m.MetadataDataDir)
	}
}

func TestNodeMigrateReleasedLedgerCleansOverriddenMetadataDir(t *testing.T) {
	t.Parallel()
	utxoDir := t.TempDir()
	metaDir := t.TempDir()
	indexerDir := filepath.Join(utxoDir, internalplugins.IndexerDirName)
	require.NoError(t, os.MkdirAll(indexerDir, 0o755))
	indexerDB := filepath.Join(indexerDir, "metadata.sqlite")
	require.NoError(t, os.WriteFile(indexerDB, []byte("indexer"), 0o600))

	// Seed a released-state blob store in utxoDir.
	blobDB, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:        utxoDir,
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	require.NoError(t, blobDB.DeleteChainState(database.LedgerMigratedKey, nil))
	require.NoError(t, dbtest.CloseDatabase(blobDB))

	// Seed a legacy metadata.sqlite in the overridden metaDir.
	metaDB, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:        metaDir,
		Network:        "preview",
		Role:           database.RoleReleased,
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	require.NoError(t, dbtest.CloseDatabase(metaDB))
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(metaDir, "metadata.sqlite"+suffix),
			[]byte("stale"),
			0o600,
		))
	}

	// Place sentinel files in utxoDir to ensure they are not touched.
	for _, name := range []string{
		"metadata.sqlite",
		"metadata.sqlite-wal",
		"metadata.sqlite-shm",
	} {
		require.NoError(t, os.WriteFile(
			filepath.Join(utxoDir, name),
			[]byte("utxo-sentinel"),
			0o600,
		))
	}

	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)

	host, err := internalplugins.NewHost()
	require.NoError(t, err)
	t.Cleanup(func() { _ = host.Stop(context.Background()) })

	n := &Node{
		pluginHost: host,
		config: Config{
			dataDir:           utxoDir,
			network:           "preview",
			cardanoNodeConfig: nodeCfg,
			logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
			pluginSelections: map[plugin.Capability]plugin.Selection{
				plugin.CapabilityStorageBlob: {
					Provider: "badger",
					Config:   testutil.BadgerBlobConfig(),
				},
				plugin.CapabilityStorageMetadata: {
					Provider: "sqlite",
					Config:   map[string]any{"dataDir": metaDir},
				},
			},
		},
	}

	deps, err := n.storageDependencies(utxoDir)
	require.NoError(t, err)
	stores, err := internalplugins.ResolveStorage(
		t.Context(), host, n.storageSelections(), deps,
	)
	require.NoError(t, err)

	require.NoError(t, n.migrateReleasedLedger(t.Context(), stores, deps))

	pending, err := nodestorage.HasReleasedSQLiteCleanupPending(stores.Blob)
	require.NoError(t, err)
	require.False(t, pending)

	for _, name := range []string{
		"metadata.sqlite",
		"metadata.sqlite-wal",
		"metadata.sqlite-shm",
	} {
		_, statErr := os.Stat(filepath.Join(metaDir, name))
		require.ErrorIs(t, statErr, os.ErrNotExist, "%s in overridden dir should be removed", name)
		require.FileExists(t, filepath.Join(utxoDir, name), "sentinel %s in UTxO dir must remain untouched", name)
	}
	require.FileExists(t, indexerDB)
}
