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
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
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

	require.NoError(t, markReleasedSQLiteCleanupPending(store))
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

	// Sync failure propagates and preserves the pending marker.
	err = migration.ResumeSQLiteCleanup()
	require.ErrorIs(t, err, syncErr)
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
