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

package nodestorage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/fsyncdir"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

func TestResumeSQLiteCleanupSyncsResolvedDirBeforeClearingMarker(t *testing.T) {
	t.Parallel()
	blobDir := t.TempDir()
	utxoDir := t.TempDir()
	metaDir := t.TempDir()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: blobDir})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	store := db.Blob()

	require.NoError(t, markReleasedSQLiteCleanupPending(store, metaDir))
	for _, name := range releasedSQLiteFiles {
		require.NoError(t, os.WriteFile(
			filepath.Join(metaDir, name),
			[]byte("stale"),
			0o600,
		))
	}

	var syncedDirs []string
	var pendingDuringSync []bool
	syncErr := errors.New("dir sync failed")
	failNextSync := true

	migration := ReleasedMigration{
		Config:          &database.Config{MetadataPlugin: "sqlite"},
		Blob:            store,
		UtxoSet:         UtxoSetConfig{DataDir: utxoDir},
		MetadataDataDir: metaDir,
		syncCleanupDir: func(path string) error {
			syncedDirs = append(syncedDirs, path)
			pending, pendingErr := HasReleasedSQLiteCleanupPending(store)
			if pendingErr != nil {
				return pendingErr
			}
			pendingDuringSync = append(pendingDuringSync, pending)
			if failNextSync {
				failNextSync = false
				return syncErr
			}
			return fsyncdir.SyncStrict(path)
		},
	}

	// Sync failure is non-fatal and preserves the pending marker for retry.
	err = migration.ResumeSQLiteCleanup()
	require.NoError(t, err)
	require.Equal(t, []string{metaDir}, syncedDirs)
	require.Equal(t, []bool{true}, pendingDuringSync)

	pending, err := HasReleasedSQLiteCleanupPending(store)
	require.NoError(t, err)
	require.True(t, pending)

	// Retry succeeds, syncs the resolved metadata directory before clearing the
	// marker, and clears the marker.
	err = migration.ResumeSQLiteCleanup()
	require.NoError(t, err)
	require.Equal(t, []string{metaDir, metaDir}, syncedDirs)
	require.Equal(t, []bool{true, true}, pendingDuringSync)

	pending, err = HasReleasedSQLiteCleanupPending(store)
	require.NoError(t, err)
	require.False(t, pending)
}

func TestReleasedMigrationInitialCleanupSyncFailureDoesNotFailRun(t *testing.T) {
	t.Parallel()
	blobDir := t.TempDir()
	utxoDir := t.TempDir()
	metaDir := t.TempDir()

	// Seed a released-state blob store (has nodesettings/storeid, lacks
	// chainstate/ledger_migrated).
	blobDB, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:        blobDir,
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, blobDB.Close()) })
	require.NoError(t, blobDB.DeleteChainState(database.LedgerMigratedKey, nil))

	state, err := database.ReadLedgerStoreState(blobDB.Blob())
	require.NoError(t, err)
	require.Equal(t, database.LedgerStoreReleased, state)

	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	syncErr := errors.New("dir sync failed")
	var syncedDirs []string
	var pendingDuringSync []bool

	migration := ReleasedMigration{
		Config: &database.Config{
			DataDir:        blobDir,
			Network:        "preview",
			BlobPlugin:     "badger",
			MetadataPlugin: "sqlite",
		},
		Blob: blobDB.Blob(),
		OpenMetadata: func(ctx context.Context) (metadata.MetadataStore, func() error, error) {
			metaDB, openErr := dbtest.NewDatabase(t, &database.Config{
				DataDir:        metaDir,
				Network:        "preview",
				Role:           database.RoleReleased,
				BlobPlugin:     "badger",
				MetadataPlugin: "sqlite",
			})
			if openErr != nil {
				return nil, nil, openErr
			}
			return metaDB.Metadata(), metaDB.Close, nil
		},
		UtxoSet: UtxoSetConfig{
			DataDir:           utxoDir,
			CardanoNodeConfig: nodeCfg,
		},
		MetadataDataDir: metaDir,
		syncCleanupDir: func(path string) error {
			syncedDirs = append(syncedDirs, path)
			pending, pendingErr := HasReleasedSQLiteCleanupPending(blobDB.Blob())
			if pendingErr != nil {
				return pendingErr
			}
			pendingDuringSync = append(pendingDuringSync, pending)
			return syncErr
		},
	}

	// Directory sync failure after MarkLedgerMigrated must not make Run fail.
	migrated, err := migration.Run(t.Context())
	require.NoError(t, err)
	require.True(t, migrated)
	require.Equal(t, []string{metaDir}, syncedDirs)
	require.Equal(t, []bool{true}, pendingDuringSync)

	state, err = database.ReadLedgerStoreState(blobDB.Blob())
	require.NoError(t, err)
	require.Equal(t, database.LedgerStoreCurrent, state)

	pending, err := HasReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.True(t, pending)
}

func TestReleasedMigrationPersistedDirUsedAcrossConfigChange(t *testing.T) {
	t.Parallel()
	blobDir := t.TempDir()
	utxoDir := t.TempDir()
	oldMetaDir := t.TempDir()
	newMetaDir := t.TempDir()
	indexerDir := filepath.Join(utxoDir, "indexer")
	require.NoError(t, os.MkdirAll(indexerDir, 0o755))
	indexerDB := filepath.Join(indexerDir, "metadata.sqlite")
	require.NoError(t, os.WriteFile(indexerDB, []byte("indexer"), 0o600))

	blobDB, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:        blobDir,
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, blobDB.Close()) })
	require.NoError(t, blobDB.DeleteChainState(database.LedgerMigratedKey, nil))

	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)

	errStopped := errors.New("stopped after migrate")
	_, err = ReleasedMigration{
		Config: &database.Config{
			DataDir:        blobDir,
			Network:        "preview",
			BlobPlugin:     "badger",
			MetadataPlugin: "sqlite",
		},
		Blob: blobDB.Blob(),
		OpenMetadata: func(ctx context.Context) (metadata.MetadataStore, func() error, error) {
			metaDB, openErr := dbtest.NewDatabase(t, &database.Config{
				DataDir:        oldMetaDir,
				Network:        "preview",
				Role:           database.RoleReleased,
				BlobPlugin:     "badger",
				MetadataPlugin: "sqlite",
			})
			if openErr != nil {
				return nil, nil, openErr
			}
			return metaDB.Metadata(), metaDB.Close, nil
		},
		UtxoSet: UtxoSetConfig{
			DataDir:           utxoDir,
			CardanoNodeConfig: nodeCfg,
		},
		MetadataDataDir: oldMetaDir,
		Hook: func(step string) error {
			if step == ReleasedStepMigrated {
				return errStopped
			}
			return nil
		},
	}.Run(t.Context())
	require.ErrorIs(t, err, errStopped)

	persistedDir, pending, err := readReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, oldMetaDir, persistedDir)

	for _, suffix := range []string{"-wal", "-shm"} {
		require.NoError(t, os.WriteFile(
			filepath.Join(oldMetaDir, "metadata.sqlite"+suffix),
			[]byte("stale"),
			0o600,
		))
	}
	for _, name := range releasedSQLiteFiles {
		require.NoError(t, os.WriteFile(
			filepath.Join(newMetaDir, name),
			[]byte("keep-new"),
			0o600,
		))
	}

	var syncedDirs []string
	var pendingDuringSync []bool
	failSync := true

	resumed := ReleasedMigration{
		Config: &database.Config{
			DataDir:        blobDir,
			BlobPlugin:     "badger",
			MetadataPlugin: "sqlite",
		},
		Blob:            blobDB.Blob(),
		UtxoSet:         UtxoSetConfig{DataDir: utxoDir},
		MetadataDataDir: newMetaDir,
		syncCleanupDir: func(path string) error {
			syncedDirs = append(syncedDirs, path)
			_, p, pErr := readReleasedSQLiteCleanupPending(blobDB.Blob())
			if pErr != nil {
				return pErr
			}
			pendingDuringSync = append(pendingDuringSync, p)
			if failSync {
				failSync = false
				return errors.New("transient sync error")
			}
			return fsyncdir.SyncStrict(path)
		},
	}

	// First resume fails dir sync: marker stays set, old dir was targeted.
	require.NoError(t, resumed.ResumeSQLiteCleanup())
	require.Equal(t, []string{oldMetaDir}, syncedDirs)
	require.Equal(t, []bool{true}, pendingDuringSync)

	persistedDir, pending, err = readReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.True(t, pending)
	require.Equal(t, oldMetaDir, persistedDir)

	// Retry succeeds, syncs oldMetaDir, and clears the marker.
	require.NoError(t, resumed.ResumeSQLiteCleanup())
	require.Equal(t, []string{oldMetaDir, oldMetaDir}, syncedDirs)
	require.Equal(t, []bool{true, true}, pendingDuringSync)

	_, pending, err = readReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.False(t, pending)

	for _, name := range releasedSQLiteFiles {
		_, statErr := os.Stat(filepath.Join(oldMetaDir, name))
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.FileExists(t, filepath.Join(newMetaDir, name))
	}
	require.FileExists(t, indexerDB)
}

func TestReleasedSQLiteCleanupLegacyAndMalformedMarkers(t *testing.T) {
	t.Parallel()
	blobDir := t.TempDir()
	metaDir := t.TempDir()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: blobDir})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	store := db.Blob()

	// Legacy "1" marker falls back to the currently resolved metadata directory.
	require.NoError(t, db.SetChainStateSynced(
		"released_sqlite_cleanup_pending", "1",
	))
	for _, name := range releasedSQLiteFiles {
		require.NoError(t, os.WriteFile(
			filepath.Join(metaDir, name),
			[]byte("legacy"),
			0o600,
		))
	}
	migration := ReleasedMigration{
		Config:          &database.Config{MetadataPlugin: "sqlite"},
		Blob:            store,
		UtxoSet:         UtxoSetConfig{DataDir: t.TempDir()},
		MetadataDataDir: metaDir,
	}
	require.NoError(t, migration.ResumeSQLiteCleanup())
	pending, err := HasReleasedSQLiteCleanupPending(store)
	require.NoError(t, err)
	require.False(t, pending)
	for _, name := range releasedSQLiteFiles {
		_, statErr := os.Stat(filepath.Join(metaDir, name))
		require.ErrorIs(t, statErr, os.ErrNotExist)
	}

	// Malformed or unsupported markers return a descriptive error and stay set.
	for _, tc := range []struct {
		name    string
		payload string
		errSub  string
	}{
		{
			name:    "invalid_json",
			payload: "not-json",
			errSub:  "decode the released SQLite cleanup marker",
		},
		{
			name:    "unsupported_version",
			payload: `{"version":2,"data_dir":"/tmp/x"}`,
			errSub:  "unsupported released SQLite cleanup marker version 2",
		},
		{
			name:    "empty_data_dir",
			payload: `{"version":1,"data_dir":""}`,
			errSub:  "released SQLite cleanup marker has empty data_dir",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, db.SetChainStateSynced(
				"released_sqlite_cleanup_pending", tc.payload,
			))
			err := migration.ResumeSQLiteCleanup()
			require.ErrorContains(t, err, tc.errSub)

			txn := store.NewTransaction(false)
			raw, getErr := store.Get(txn, releasedSQLiteCleanupPendingKey)
			_ = txn.Rollback()
			require.NoError(t, getErr)
			require.Equal(t, tc.payload, string(raw))
		})
	}
}

func TestReleasedMigrationRecoveryProceedsAfterProviderChange(t *testing.T) {
	t.Parallel()
	blobDir := t.TempDir()
	utxoDir := t.TempDir()
	oldMetaDir := t.TempDir()
	newMetaDir := t.TempDir()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: blobDir})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	store := db.Blob()

	require.NoError(t, markReleasedSQLiteCleanupPending(store, oldMetaDir))
	for _, name := range releasedSQLiteFiles {
		require.NoError(t, os.WriteFile(
			filepath.Join(oldMetaDir, name),
			[]byte("stale"),
			0o600,
		))
		require.NoError(t, os.WriteFile(
			filepath.Join(newMetaDir, name),
			[]byte("keep"),
			0o600,
		))
	}

	// Even when MetadataPlugin changes to "postgres", the persisted marker
	// remains the authority and cleans only oldMetaDir.
	migrated, err := ReleasedMigration{
		Config:          &database.Config{MetadataPlugin: "postgres"},
		Blob:            store,
		UtxoSet:         UtxoSetConfig{DataDir: utxoDir},
		MetadataDataDir: newMetaDir,
	}.Run(t.Context())
	require.NoError(t, err)
	require.False(t, migrated)

	pending, err := HasReleasedSQLiteCleanupPending(store)
	require.NoError(t, err)
	require.False(t, pending)

	for _, name := range releasedSQLiteFiles {
		_, statErr := os.Stat(filepath.Join(oldMetaDir, name))
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.FileExists(t, filepath.Join(newMetaDir, name))
	}
}

// Not t.Parallel: changes the process working directory via t.Chdir.
func TestReleasedMigrationPersistsAbsolutePathForRelativeDataDir(t *testing.T) {
	baseDir := t.TempDir()
	t.Chdir(baseDir)

	blobDir := filepath.Join(baseDir, "blob")
	utxoDir := filepath.Join(baseDir, "utxo")
	relMetaDir := filepath.Join("rel", "meta")
	absMetaDir := filepath.Join(baseDir, relMetaDir)
	require.NoError(t, os.MkdirAll(absMetaDir, 0o755))

	blobDB, err := dbtest.NewDatabase(t, &database.Config{
		DataDir:        blobDir,
		BlobPlugin:     "badger",
		MetadataPlugin: "sqlite",
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, blobDB.Close()) })
	require.NoError(t, blobDB.DeleteChainState(database.LedgerMigratedKey, nil))

	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)

	errStopped := errors.New("stopped after migrate")
	_, err = ReleasedMigration{
		Config: &database.Config{
			DataDir:        blobDir,
			Network:        "preview",
			BlobPlugin:     "badger",
			MetadataPlugin: "sqlite",
		},
		Blob: blobDB.Blob(),
		OpenMetadata: func(ctx context.Context) (metadata.MetadataStore, func() error, error) {
			metaDB, openErr := dbtest.NewDatabase(t, &database.Config{
				DataDir:        relMetaDir,
				Network:        "preview",
				Role:           database.RoleReleased,
				BlobPlugin:     "badger",
				MetadataPlugin: "sqlite",
			})
			if openErr != nil {
				return nil, nil, openErr
			}
			return metaDB.Metadata(), metaDB.Close, nil
		},
		UtxoSet: UtxoSetConfig{
			DataDir:           utxoDir,
			CardanoNodeConfig: nodeCfg,
		},
		MetadataDataDir: relMetaDir,
		Hook: func(step string) error {
			if step == ReleasedStepMigrated {
				return errStopped
			}
			return nil
		},
	}.Run(t.Context())
	require.ErrorIs(t, err, errStopped)

	persistedDir, pending, err := readReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.True(t, pending)
	require.True(t, filepath.IsAbs(persistedDir))
	require.Equal(t, absMetaDir, persistedDir)

	// Switch to a different working directory before resuming cleanup.
	otherDir := t.TempDir()
	t.Chdir(otherDir)
	otherRelMeta := filepath.Join(otherDir, relMetaDir)
	require.NoError(t, os.MkdirAll(otherRelMeta, 0o755))
	for _, name := range releasedSQLiteFiles {
		require.NoError(t, os.WriteFile(
			filepath.Join(absMetaDir, name),
			[]byte("stale"),
			0o600,
		))
		require.NoError(t, os.WriteFile(
			filepath.Join(otherRelMeta, name),
			[]byte("keep-other-cwd"),
			0o600,
		))
	}

	require.NoError(t, ReleasedMigration{
		Config:          &database.Config{MetadataPlugin: "sqlite"},
		Blob:            blobDB.Blob(),
		UtxoSet:         UtxoSetConfig{DataDir: utxoDir},
		MetadataDataDir: relMetaDir,
	}.ResumeSQLiteCleanup())

	pending, err = HasReleasedSQLiteCleanupPending(blobDB.Blob())
	require.NoError(t, err)
	require.False(t, pending)

	for _, name := range releasedSQLiteFiles {
		_, statErr := os.Stat(filepath.Join(absMetaDir, name))
		require.ErrorIs(t, statErr, os.ErrNotExist)
		require.FileExists(t, filepath.Join(otherRelMeta, name))
	}
}
