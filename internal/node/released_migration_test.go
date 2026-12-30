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
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/nodestorage"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

var errMigrationStopped = errors.New("stopped")

// releasedOpen opens the ledger's database of dir as every opener does,
// moving a v0.94.2 database's ledger state first; hook is the migration's
// step hook.
func releasedOpen(
	t *testing.T,
	dir string,
	hook func(step string) error,
) (*internalplugins.DatabaseRuntime, error) {
	t.Helper()
	cfg := parityConfig(dir)
	dbConfig := &database.Config{
		DataDir: dir, StorageMode: "core", Network: "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
	}
	return internalplugins.OpenDatabase(
		t.Context(),
		dbConfig,
		internalplugins.StorageSelections{
			Blob:     cfg.Plugins.Storage.Blob,
			Metadata: cfg.Plugins.Storage.Metadata,
		},
		internalplugins.StorageDependencies{
			DataDir: dir, StorageMode: "core",
			MigrateReleased: func(
				ctx context.Context,
				stores database.Stores,
				openMetadata func(context.Context) (metadata.MetadataStore, func() error, error),
			) error {
				_, err := nodestorage.ReleasedMigration{
					Config:       dbConfig,
					Blob:         stores.Blob,
					Immutable:    stores.Immutable,
					OpenMetadata: openMetadata,
					UtxoSet: nodestorage.UtxoSetConfig{
						DataDir:           dir,
						CardanoNodeConfig: previewNodeConfig(t),
					},
					RewindBlocks: previewSecurityParam(t),
					Hook:         hook,
				}.Run(ctx)
				return err
			},
		},
	)
}

// migratedSetState is what a finished migration leaves in the live UTxO set.
type migratedSetState struct {
	tip     ocommon.Point
	outputs uint64
}

func readMigratedSet(t *testing.T, dir string) migratedSetState {
	t.Helper()
	set, _, err := nodestorage.OpenUtxoSet(nodestorage.UtxoSetConfig{
		DataDir:           dir,
		CardanoNodeConfig: previewNodeConfig(t),
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, set.Close()) }()
	tip, ok, err := set.Tip()
	require.NoError(t, err)
	require.True(t, ok)
	outputs, err := set.Count()
	require.NoError(t, err)
	return migratedSetState{tip: tip, outputs: outputs}
}

func adoptedReleasedDatabase(t *testing.T) string {
	t.Helper()
	dir := unpackLegacyDatabase(t, legacyParityArchive)
	require.NoError(t, MigrateToIndexerDB(
		t.Context(), parityConfig(dir),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	))
	return dir
}

// A v0.94.2 database's ledger state moves once, the first time it is opened.
// A start that stops after any step of the move opens nothing, and the start
// after it finishes the move to the same state an uninterrupted one reaches.
// The ledger's database refuses the block store until the move has finished,
// and no later open runs a step again.
func TestReleasedMigrationResumesAfterAStopAtEachStep(t *testing.T) {
	t.Parallel()
	refDir := adoptedReleasedDatabase(t)
	// The reference run goes through the migration every opener installs.
	refCfg := parityConfig(refDir)
	refDBConfig := &database.Config{
		DataDir: refDir, StorageMode: "core", Network: "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     refCfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: refCfg.Plugins.Storage.Metadata.Provider,
	}
	refCfg.CardanoConfig = ""
	rt, err := internalplugins.OpenDatabase(
		t.Context(),
		refDBConfig,
		internalplugins.ConfiguredStorageSelections(refCfg),
		internalplugins.StorageDependencies{
			DataDir: refDir, StorageMode: "core",
			MigrateReleased: nodestorage.MigrateReleased(
				refCfg, refDBConfig, previewNodeConfig(t), nil,
			),
		},
	)
	require.NoError(t, err)
	require.NoError(t, rt.Close(context.Background()))
	want := readMigratedSet(t, refDir)

	for _, step := range []string{
		nodestorage.ReleasedStepOpened,
		nodestorage.ReleasedStepRewound,
		nodestorage.ReleasedStepRewards,
		nodestorage.ReleasedStepOutputs,
		nodestorage.ReleasedStepLoaded,
		nodestorage.ReleasedStepVerified,
	} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			dir := adoptedReleasedDatabase(t)
			_, err := releasedOpen(t, dir, func(s string) error {
				if s == step {
					return errMigrationStopped
				}
				return nil
			})
			require.ErrorIs(t, err, errMigrationStopped)

			_, err = internalplugins.OpenDatabase(
				t.Context(),
				&database.Config{
					DataDir: dir, StorageMode: "core", Network: "preview",
					IndexerLayout: config.IndexerLayoutIndexerDB,
				},
				internalplugins.StorageSelections{
					Blob:     parityConfig(dir).Plugins.Storage.Blob,
					Metadata: parityConfig(dir).Plugins.Storage.Metadata,
				},
				internalplugins.StorageDependencies{
					DataDir: dir, StorageMode: "core",
				},
			)
			require.ErrorIs(t, err, database.ErrLedgerNotMigrated)

			rt, err := releasedOpen(t, dir, nil)
			require.NoError(t, err)
			require.NoError(t, rt.Close(context.Background()))
			require.Equal(t, want, readMigratedSet(t, dir))

			rt, err = releasedOpen(t, dir, func(s string) error {
				return errors.New("the move ran again at " + s)
			})
			require.NoError(t, err)
			require.NoError(t, rt.Close(context.Background()))
		})
	}
}

// The migration is one-way: it upgrades the v0.94.2 metadata store's schema
// past the last version v0.94.2 knows, so that release refuses the store it
// leaves if the migration is interrupted before completion and cleanup.
func TestReleasedMigrationLeavesAStoreV0942Refuses(t *testing.T) {
	t.Parallel()
	dir := unpackLegacyDatabase(t, legacyParityArchive)
	_, err := dbtest.ReleasedMetadataSyncStatus(dir)
	require.NoError(t, err, "v0.94.2 opens the store it wrote")
	require.NoError(t, MigrateToIndexerDB(
		t.Context(), parityConfig(dir),
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	))

	_, err = releasedOpen(t, dir, func(step string) error {
		if step == nodestorage.ReleasedStepVerified {
			return errMigrationStopped
		}
		return nil
	})
	require.ErrorIs(t, err, errMigrationStopped)

	_, err = dbtest.ReleasedMetadataSyncStatus(dir)
	require.ErrorIs(t, err, migrations.ErrNewerSchema)
}

func TestReleasedMigrationReadsPromotedBlocks(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	cfg := parityConfig(dir)
	dbConfig := &database.Config{
		Role:    database.RoleReleased,
		DataDir: dir, StorageMode: "core", Network: "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
		Immutable:      database.ImmutableConfig{Enabled: true, ChunkSlots: 4320, CanContainEBB: true},
	}
	rt, err := internalplugins.OpenDatabase(t.Context(), dbConfig,
		internalplugins.ConfiguredStorageSelections(cfg),
		internalplugins.StorageDependencies{DataDir: dir, StorageMode: "core"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rt.Close(context.Background())) })
	want, err := rt.Database.BlockByIndex(1, nil)
	require.NoError(t, err)
	require.NotEmpty(t, want.Cbor)
	promoted, err := rt.Database.PromoteThrough(t.Context(), 1<<20)
	require.NoError(t, err)
	// Past the rewind target (SecurityParam blocks below the tip), so the
	// migration resolves a promoted marker on its rewind read.
	require.Greater(t, promoted.Promoted, 432)
	require.NoError(t, rt.Close(context.Background()))
	dbConfig.Role = ""
	dbConfig.Immutable = database.ImmutableConfig{}
	for range 2 {
		reopened, err := internalplugins.OpenDatabase(t.Context(), dbConfig,
			internalplugins.ConfiguredStorageSelections(cfg),
			internalplugins.StorageDependencies{DataDir: dir, StorageMode: "core",
				MigrateReleased: nodestorage.MigrateReleased(cfg, dbConfig, previewNodeConfig(t), nil)})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reopened.Close(context.Background())) })
		got, err := reopened.Database.BlockByIndex(1, nil)
		require.NoError(t, err)
		require.Equal(t, want.Hash, got.Hash)
		require.Equal(t, want.Cbor, got.Cbor)
		require.NoError(t, reopened.Close(context.Background()))
	}
}

func TestReleasedMigrationRetainsInlineParameterUpdates(t *testing.T) {
	t.Parallel()
	for _, stop := range []string{"", nodestorage.ReleasedStepOutputs} {
		t.Run("stop_at_"+stop, func(t *testing.T) {
			t.Parallel()
			dir := adoptedReleasedDatabase(t)
			// The IndexerDB copy is already adopted. Its released ledger source
			// still stores proposals inline, including ones predating the rewind.
			raw, err := sql.Open("sqlite", filepath.Join(dir, "metadata.sqlite"))
			require.NoError(t, err)
			want := []models.PParamUpdate{
				{GenesisHash: bytes.Repeat([]byte{1}, 28), Cbor: []byte{0xa1, 0x0e, 0x82, 0x03, 0x00}},
				{GenesisHash: bytes.Repeat([]byte{2}, 28), Cbor: []byte{0xa1, 0x00, 0x01}},
			}
			for _, u := range want {
				_, err = raw.Exec("INSERT INTO pparam_update (genesis_hash, cbor, added_slot, epoch) VALUES (?, ?, 0, 0)", u.GenesisHash, u.Cbor)
				require.NoError(t, err)
			}
			require.NoError(t, raw.Close())
			if stop != "" {
				_, err := releasedOpen(t, dir, func(step string) error {
					if step == stop {
						return errMigrationStopped
					}
					return nil
				})
				require.ErrorIs(t, err, errMigrationStopped)
			}
			rt, err := releasedOpen(t, dir, nil)
			require.NoError(t, err, "released proposals must load as inline CBOR, not offsets")
			require.NoError(t, rt.Close(context.Background()))
			set, _, err := nodestorage.OpenUtxoSet(nodestorage.UtxoSetConfig{DataDir: dir, CardanoNodeConfig: previewNodeConfig(t)})
			require.NoError(t, err)
			defer func() { require.NoError(t, set.Close()) }()
			var got []models.PParamUpdate
			require.NoError(t, set.PParamUpdates(func(u models.PParamUpdate) error { got = append(got, u); return nil }))
			require.Equal(t, want, got, "migration retains every proposal and its original payload")
		})
	}
}

func TestReleasedMigrationRemovesObsoleteSQLiteFiles(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, "metadata.sqlite"+suffix),
			[]byte("stale"),
			0o600,
		))
	}
	indexerDB := filepath.Join(dir, internalplugins.IndexerDirName, "metadata.sqlite")
	require.FileExists(t, indexerDB)

	rt, err := releasedOpen(t, dir, nil)
	require.NoError(t, err)
	require.NoError(t, rt.Close(context.Background()))

	for _, name := range []string{
		"metadata.sqlite",
		"metadata.sqlite-wal",
		"metadata.sqlite-shm",
	} {
		_, err := os.Stat(filepath.Join(dir, name))
		require.ErrorIs(t, err, os.ErrNotExist, "%s should be removed", name)
	}
	require.FileExists(t, indexerDB, "indexer/metadata.sqlite must never be removed")
}

func TestReleasedMigrationSQLiteCleanupIgnoresMissingFiles(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	for _, suffix := range []string{"-wal", "-shm"} {
		err := os.Remove(filepath.Join(dir, "metadata.sqlite"+suffix))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			require.NoError(t, err)
		}
	}

	rt, err := releasedOpen(t, dir, nil)
	require.NoError(t, err)
	require.NoError(t, rt.Close(context.Background()))

	_, err = os.Stat(filepath.Join(dir, "metadata.sqlite"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestReleasedMigrationNonSQLiteProviderPreservesSQLiteFiles(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, "metadata.sqlite"+suffix),
			[]byte("keep"),
			0o600,
		))
	}

	cfg := parityConfig(dir)
	dbConfig := &database.Config{
		DataDir:       dir,
		StorageMode:   "core",
		Network:       "preview",
		IndexerLayout: config.IndexerLayoutIndexerDB,
		BlobPlugin:    cfg.Plugins.Storage.Blob.Provider,
		// Non-sqlite MetadataPlugin must not trigger SQLite file cleanup.
		MetadataPlugin: "",
	}
	selections := internalplugins.StorageSelections{
		Blob:     cfg.Plugins.Storage.Blob,
		Metadata: cfg.Plugins.Storage.Metadata,
	}
	deps := internalplugins.StorageDependencies{
		DataDir:     dir,
		StorageMode: "core",
		MigrateReleased: func(
			ctx context.Context,
			stores database.Stores,
			openMetadata func(context.Context) (metadata.MetadataStore, func() error, error),
		) error {
			migrated, err := nodestorage.ReleasedMigration{
				Config:       dbConfig,
				Blob:         stores.Blob,
				Immutable:    stores.Immutable,
				OpenMetadata: openMetadata,
				UtxoSet: nodestorage.UtxoSetConfig{
					DataDir:           dir,
					CardanoNodeConfig: previewNodeConfig(t),
				},
				RewindBlocks: previewSecurityParam(t),
			}.Run(ctx)
			require.NoError(t, err)
			require.True(t, migrated)
			pending, pendingErr := nodestorage.HasReleasedSQLiteCleanupPending(stores.Blob)
			require.NoError(t, pendingErr)
			require.False(t, pending)
			return nil
		},
	}

	rt, err := internalplugins.OpenDatabase(t.Context(), dbConfig, selections, deps)
	require.NoError(t, err)
	defer func() { require.NoError(t, rt.Close(context.Background())) }()

	require.FileExists(t, filepath.Join(dir, "metadata.sqlite"))

	// Also verify explicit non-sqlite providers ("postgres", "mysql") never
	// delete SQLite files or clear the cleanup-pending marker when entering
	// the LedgerStoreCurrent pending-cleanup recovery path.
	for _, provider := range []string{"postgres", "mysql"} {
		state, stateErr := database.ReadLedgerStoreState(rt.Database.Blob())
		require.NoError(t, stateErr)
		require.Equal(t, database.LedgerStoreCurrent, state)

		require.NoError(t, rt.Database.SetChainStateSynced(
			"released_sqlite_cleanup_pending", "1",
		))
		pending, pendingErr := nodestorage.HasReleasedSQLiteCleanupPending(
			rt.Database.Blob(),
		)
		require.NoError(t, pendingErr)
		require.True(t, pending)

		for _, suffix := range []string{"-wal", "-shm"} {
			require.NoError(t, os.WriteFile(
				filepath.Join(dir, "metadata.sqlite"+suffix),
				[]byte("keep"),
				0o600,
			))
		}
		for _, name := range []string{
			"metadata.sqlite",
			"metadata.sqlite-wal",
			"metadata.sqlite-shm",
		} {
			require.FileExists(t, filepath.Join(dir, name))
		}

		migrated, runErr := nodestorage.ReleasedMigration{
			Config: &database.Config{MetadataPlugin: provider},
			Blob:   rt.Database.Blob(),
			UtxoSet: nodestorage.UtxoSetConfig{
				DataDir: dir,
			},
		}.Run(t.Context())
		require.NoError(t, runErr)
		require.False(t, migrated)

		for _, name := range []string{
			"metadata.sqlite",
			"metadata.sqlite-wal",
			"metadata.sqlite-shm",
		} {
			require.FileExists(t, filepath.Join(dir, name))
		}
		pending, pendingErr = nodestorage.HasReleasedSQLiteCleanupPending(
			rt.Database.Blob(),
		)
		require.NoError(t, pendingErr)
		require.True(t, pending)
	}
}

func TestReleasedMigrationInterruptedBeforeCommitRetainsSourceDB(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)

	_, err := releasedOpen(t, dir, func(step string) error {
		if step == nodestorage.ReleasedStepVerified {
			return errMigrationStopped
		}
		return nil
	})
	require.ErrorIs(t, err, errMigrationStopped)

	require.FileExists(t, filepath.Join(dir, "metadata.sqlite"))

	cfg := parityConfig(dir)
	_, err = internalplugins.OpenDatabase(
		t.Context(),
		&database.Config{
			DataDir: dir, StorageMode: "core", Network: "preview",
			IndexerLayout: config.IndexerLayoutIndexerDB,
		},
		internalplugins.StorageSelections{
			Blob:     cfg.Plugins.Storage.Blob,
			Metadata: cfg.Plugins.Storage.Metadata,
		},
		internalplugins.StorageDependencies{DataDir: dir, StorageMode: "core"},
	)
	require.ErrorIs(t, err, database.ErrLedgerNotMigrated)
}

func TestReleasedMigrationResumesCleanupAfterInterruption(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	indexerDB := filepath.Join(dir, internalplugins.IndexerDirName, "metadata.sqlite")
	require.FileExists(t, indexerDB)

	_, err := releasedOpen(t, dir, func(step string) error {
		if step == nodestorage.ReleasedStepMigrated {
			return errMigrationStopped
		}
		return nil
	})
	require.ErrorIs(t, err, errMigrationStopped)

	// Migration committed, so the source DB remains until cleanup resumes.
	// Recreate -wal and -shm to simulate an unclean crash before file removal.
	require.FileExists(t, filepath.Join(dir, "metadata.sqlite"))
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, "metadata.sqlite"+suffix),
			[]byte("stale"),
			0o600,
		))
	}

	cfg := parityConfig(dir)
	dbConfig := &database.Config{
		DataDir: dir, StorageMode: "core", Network: "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
	}
	cfg.CardanoConfig = ""
	rt, err := internalplugins.OpenDatabase(
		t.Context(),
		dbConfig,
		internalplugins.ConfiguredStorageSelections(cfg),
		internalplugins.StorageDependencies{
			DataDir: dir, StorageMode: "core",
			MigrateReleased: nodestorage.MigrateReleased(
				cfg, dbConfig, previewNodeConfig(t), nil,
			),
		},
	)
	require.NoError(t, err)
	pending, err := nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, rt.Close(context.Background()))

	for _, name := range []string{
		"metadata.sqlite",
		"metadata.sqlite-wal",
		"metadata.sqlite-shm",
	} {
		_, err := os.Stat(filepath.Join(dir, name))
		require.ErrorIs(t, err, os.ErrNotExist, "%s should be removed on resume", name)
	}
	require.FileExists(t, indexerDB)
}

func TestReleasedMigrationCleanupFailureDoesNotInvalidateLedger(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	indexerDB := filepath.Join(dir, internalplugins.IndexerDirName, "metadata.sqlite")
	require.FileExists(t, indexerDB)
	metaPath := filepath.Join(dir, "metadata.sqlite")
	walPath := filepath.Join(dir, "metadata.sqlite-wal")
	shmPath := filepath.Join(dir, "metadata.sqlite-shm")

	// Obsolete-file removal failure after MarkLedgerMigrated is non-fatal:
	// OpenDatabase with MigrateReleased still succeeds, continues removing
	// remaining obsolete files, and retains the pending marker for retry.
	rt, err := releasedOpen(t, dir, func(step string) error {
		if step == nodestorage.ReleasedStepMigrated {
			// Replace metadata.sqlite with a non-empty directory after
			// MarkLedgerMigrated so os.Remove fails on it while -wal and -shm
			// remain removable regular files.
			if err := os.Remove(metaPath); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Join(metaPath, "keep"), 0o755); err != nil {
				return err
			}
			for _, p := range []string{walPath, shmPath} {
				if err := os.WriteFile(p, []byte("stale"), 0o600); err != nil {
					return err
				}
			}
		}
		return nil
	})
	require.NoError(t, err)

	state, err := database.ReadLedgerStoreState(rt.Database.Blob())
	require.NoError(t, err)
	require.Equal(t, database.LedgerStoreCurrent, state)

	pending, err := nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
	require.NoError(t, err)
	require.True(t, pending)
	require.NoError(t, rt.Close(context.Background()))

	_, err = os.Stat(metaPath)
	require.NoError(t, err, "failed file must remain present")
	for _, p := range []string{walPath, shmPath} {
		_, err = os.Stat(p)
		require.ErrorIs(t, err, os.ErrNotExist, "remaining obsolete file %s should be removed", p)
	}
	require.FileExists(t, indexerDB)

	// Once the filesystem blocker is cleared, MigrateReleased finishes cleanup
	// and clears the pending marker.
	require.NoError(t, os.RemoveAll(metaPath))
	cfg := parityConfig(dir)
	cfg.CardanoConfig = ""
	dbConfig := &database.Config{
		DataDir: dir, StorageMode: "core", Network: "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
	}
	rt, err = internalplugins.OpenDatabase(
		t.Context(),
		dbConfig,
		internalplugins.ConfiguredStorageSelections(cfg),
		internalplugins.StorageDependencies{
			DataDir: dir, StorageMode: "core",
			MigrateReleased: nodestorage.MigrateReleased(
				cfg, dbConfig, previewNodeConfig(t), nil,
			),
		},
	)
	require.NoError(t, err)
	pending, err = nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, rt.Close(context.Background()))

	for _, p := range []string{metaPath, walPath, shmPath} {
		_, err = os.Stat(p)
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	require.FileExists(t, indexerDB)
}

func TestReleasedMigrationResumesCleanupWithoutCardanoConfig(t *testing.T) {
	t.Parallel()
	dir := adoptedReleasedDatabase(t)
	indexerDB := filepath.Join(dir, internalplugins.IndexerDirName, "metadata.sqlite")
	require.FileExists(t, indexerDB)

	_, err := releasedOpen(t, dir, func(step string) error {
		if step == nodestorage.ReleasedStepMigrated {
			return errMigrationStopped
		}
		return nil
	})
	require.ErrorIs(t, err, errMigrationStopped)

	require.FileExists(t, filepath.Join(dir, "metadata.sqlite"))
	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(dir, "metadata.sqlite"+suffix),
			[]byte("stale"),
			0o600,
		))
	}

	// Custom non-embedded NetworkMagic with no CardanoConfig and nil nodeCfg
	// would fail LoadNodeConfig; cleanup-only recovery must not load it.
	cfg := parityConfig(dir)
	cfg.CardanoConfig = ""
	cfg.NetworkMagic = 999999999
	dbConfig := &database.Config{
		DataDir:        dir,
		StorageMode:    "core",
		Network:        "preview",
		IndexerLayout:  config.IndexerLayoutIndexerDB,
		BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
		MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
	}
	rt, err := internalplugins.OpenDatabase(
		t.Context(),
		dbConfig,
		internalplugins.ConfiguredStorageSelections(cfg),
		internalplugins.StorageDependencies{
			DataDir: dir, StorageMode: "core",
			MigrateReleased: nodestorage.MigrateReleased(
				cfg, dbConfig, nil, nil,
			),
		},
	)
	require.NoError(t, err)
	pending, err := nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, rt.Close(context.Background()))

	for _, name := range []string{
		"metadata.sqlite",
		"metadata.sqlite-wal",
		"metadata.sqlite-shm",
	} {
		_, err := os.Stat(filepath.Join(dir, name))
		require.ErrorIs(t, err, os.ErrNotExist, "%s should be removed on resume", name)
	}
	require.FileExists(t, indexerDB)
}

func TestReleasedMigrationCleanupUsesMetadataDataDirOverride(t *testing.T) {
	t.Parallel()

	setupOverride := func(t *testing.T) (dir string, metaDir string, indexerDB string, cfg *config.Config, dbConfig *database.Config) {
		t.Helper()
		dir = adoptedReleasedDatabase(t)
		metaDir = t.TempDir()
		indexerDB = filepath.Join(dir, internalplugins.IndexerDirName, "metadata.sqlite")
		require.FileExists(t, indexerDB)

		// Move the legacy metadata.sqlite into the overridden metadata directory.
		require.NoError(t, os.Rename(
			filepath.Join(dir, "metadata.sqlite"),
			filepath.Join(metaDir, "metadata.sqlite"),
		))
		for _, suffix := range []string{"-wal", "-shm"} {
			require.NoError(t, os.WriteFile(
				filepath.Join(metaDir, "metadata.sqlite"+suffix),
				[]byte("stale"),
				0o600,
			))
		}
		// Place sentinel files in the UTxO set directory to ensure cleanup
		// does not target UtxoSet.DataDir when metadata dataDir is overridden.
		for _, name := range []string{
			"metadata.sqlite",
			"metadata.sqlite-wal",
			"metadata.sqlite-shm",
		} {
			require.NoError(t, os.WriteFile(
				filepath.Join(dir, name),
				[]byte("utxo-dir-sentinel"),
				0o600,
			))
		}

		cfg = parityConfig(dir)
		cfg.CardanoConfig = ""
		if cfg.Plugins.Storage.Metadata.Config == nil {
			cfg.Plugins.Storage.Metadata.Config = map[string]any{}
		}
		cfg.Plugins.Storage.Metadata.Config["dataDir"] = metaDir
		dbConfig = &database.Config{
			DataDir:        dir,
			StorageMode:    "core",
			Network:        "preview",
			IndexerLayout:  config.IndexerLayoutIndexerDB,
			BlobPlugin:     cfg.Plugins.Storage.Blob.Provider,
			MetadataPlugin: cfg.Plugins.Storage.Metadata.Provider,
		}
		return dir, metaDir, indexerDB, cfg, dbConfig
	}

	t.Run("initial_migration", func(t *testing.T) {
		t.Parallel()
		dir, metaDir, indexerDB, cfg, dbConfig := setupOverride(t)

		rt, err := internalplugins.OpenDatabase(
			t.Context(),
			dbConfig,
			internalplugins.ConfiguredStorageSelections(cfg),
			internalplugins.StorageDependencies{
				DataDir: dir, StorageMode: "core",
				MigrateReleased: nodestorage.MigrateReleased(
					cfg, dbConfig, previewNodeConfig(t), nil,
				),
			},
		)
		require.NoError(t, err)
		pending, err := nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
		require.NoError(t, err)
		require.False(t, pending)
		require.NoError(t, rt.Close(context.Background()))

		for _, name := range []string{
			"metadata.sqlite",
			"metadata.sqlite-wal",
			"metadata.sqlite-shm",
		} {
			_, err := os.Stat(filepath.Join(metaDir, name))
			require.ErrorIs(t, err, os.ErrNotExist, "%s in overridden dir should be removed", name)
			require.FileExists(t, filepath.Join(dir, name), "sentinel %s in UTxO dir must remain untouched", name)
		}
		require.FileExists(t, indexerDB)
	})

	t.Run("resumed_cleanup", func(t *testing.T) {
		t.Parallel()
		dir, metaDir, indexerDB, cfg, dbConfig := setupOverride(t)

		_, err := internalplugins.OpenDatabase(
			t.Context(),
			dbConfig,
			internalplugins.ConfiguredStorageSelections(cfg),
			internalplugins.StorageDependencies{
				DataDir: dir, StorageMode: "core",
				MigrateReleased: func(
					ctx context.Context,
					stores database.Stores,
					openMetadata func(context.Context) (metadata.MetadataStore, func() error, error),
				) error {
					_, runErr := nodestorage.ReleasedMigration{
						Config:          dbConfig,
						Blob:            stores.Blob,
						Immutable:       stores.Immutable,
						OpenMetadata:    openMetadata,
						MetadataDataDir: metaDir,
						UtxoSet: nodestorage.UtxoSetConfig{
							DataDir:           dir,
							CardanoNodeConfig: previewNodeConfig(t),
						},
						RewindBlocks: previewSecurityParam(t),
						Hook: func(step string) error {
							if step == nodestorage.ReleasedStepMigrated {
								return errMigrationStopped
							}
							return nil
						},
					}.Run(ctx)
					return runErr
				},
			},
		)
		require.ErrorIs(t, err, errMigrationStopped)

		require.FileExists(t, filepath.Join(metaDir, "metadata.sqlite"))
		for _, suffix := range []string{"-wal", "-shm"} {
			require.NoError(t, os.WriteFile(
				filepath.Join(metaDir, "metadata.sqlite"+suffix),
				[]byte("stale"),
				0o600,
			))
		}

		rt, err := internalplugins.OpenDatabase(
			t.Context(),
			dbConfig,
			internalplugins.ConfiguredStorageSelections(cfg),
			internalplugins.StorageDependencies{
				DataDir: dir, StorageMode: "core",
				MigrateReleased: nodestorage.MigrateReleased(
					cfg, dbConfig, nil, nil,
				),
			},
		)
		require.NoError(t, err)
		pending, err := nodestorage.HasReleasedSQLiteCleanupPending(rt.Database.Blob())
		require.NoError(t, err)
		require.False(t, pending)
		require.NoError(t, rt.Close(context.Background()))

		for _, name := range []string{
			"metadata.sqlite",
			"metadata.sqlite-wal",
			"metadata.sqlite-shm",
		} {
			_, err := os.Stat(filepath.Join(metaDir, name))
			require.ErrorIs(t, err, os.ErrNotExist, "%s in overridden dir should be removed on resume", name)
			require.FileExists(t, filepath.Join(dir, name), "sentinel %s in UTxO dir must remain untouched", name)
		}
		require.FileExists(t, indexerDB)
	})
}
