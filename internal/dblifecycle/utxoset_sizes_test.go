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
package dblifecycle_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/dblifecycle"
	"github.com/stretchr/testify/require"
)

// newSetDir returns a data directory holding an empty live UTxO set
// directory, which OpenUtxoSet opens rather than skipping.
func newSetDir(t *testing.T) string {
	t.Helper()
	dataDir := t.TempDir()
	require.NoError(t, os.MkdirAll(badgerutxo.DirFor(dataDir), 0o750))
	return dataDir
}

// memTableFileSize returns the size of the memtable file Badger maps under
// dataDir's live UTxO set, which is twice the configured memtable size.
func memTableFileSize(t *testing.T, dataDir string) int64 {
	t.Helper()
	files, err := filepath.Glob(
		filepath.Join(badgerutxo.DirFor(dataDir), "*.mem"),
	)
	require.NoError(t, err)
	require.Len(t, files, 1)
	info, err := os.Stat(files[0])
	require.NoError(t, err)
	return info.Size()
}

func TestOpenUtxoSetAppliesTheStorageSizes(t *testing.T) {
	t.Parallel()
	dataDir := newSetDir(t)
	store, err := dblifecycle.OpenUtxoSet(
		dataDir, dblifecycle.UtxoSetSizes(5<<20, 12<<20)...,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.Equal(t, int64(2*12<<20), memTableFileSize(t, dataDir))
}

func TestTruncateAndSnapshotOptionsApplyTheStorageSizes(t *testing.T) {
	t.Parallel()
	truncateDir := newSetDir(t)
	_, closeTruncate, err := dblifecycle.TruncateOptions(
		truncateDir, dblifecycle.UtxoSetSizes(5<<20, 12<<20)...,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeTruncate() })
	require.Equal(t, int64(2*12<<20), memTableFileSize(t, truncateDir))

	snapshotDir := newSetDir(t)
	_, closeSnapshot, err := dblifecycle.SnapshotOptions(
		snapshotDir, dblifecycle.UtxoSetSizes(5<<20, 12<<20)...,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeSnapshot() })
	require.Equal(t, int64(2*12<<20), memTableFileSize(t, snapshotDir))
}

func TestRestoreStorageConfigCarriesTheStorageSizes(t *testing.T) {
	t.Parallel()
	svc := dblifecycle.NewService(&config.Config{
		LedgerUtxoBlockCacheSize: 5 << 20,
		LedgerUtxoMemTableSize:   12 << 20,
	}, nil, nil)
	got := svc.RestoreStorageConfig()
	require.Equal(t, int64(5<<20), got.UtxoSetBlockCacheSize)
	require.Equal(t, int64(12<<20), got.UtxoSetMemTableSize)
}
