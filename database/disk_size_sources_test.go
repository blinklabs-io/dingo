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

package database_test

import (
	"context"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// sizeSeries returns the dingo_database_size_bytes series in reg by store.
func sizeSeries(
	t *testing.T,
	reg *prometheus.Registry,
) map[string]float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	out := map[string]float64{}
	for _, mf := range families {
		if mf.GetName() != "dingo_database_size_bytes" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "store" {
					out[l.GetValue()] = m.GetGauge().GetValue()
				}
			}
		}
	}
	return out
}

// dirBytes sums the regular files under dir.
func dirBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	require.NoError(t, filepath.WalkDir(dir,
		func(_ string, e fs.DirEntry, err error) error {
			if err != nil || e.IsDir() {
				return err
			}
			info, err := e.Info()
			if err != nil {
				return err
			}
			total += info.Size()
			return nil
		}))
	return total
}

// TestImmutableStoreSizeIsReported requires dingo_database_size_bytes to carry
// the chunk files' bytes as store="immutable".
func TestImmutableStoreSizeIsReported(t *testing.T) {
	t.Parallel()
	blocks := fixtureModels(t, 30)
	db, dir := newImmutableDB(t, 0)
	seedBlocks(t, db, blocks)
	_, err := db.PromoteThrough(context.Background(), 30)
	require.NoError(t, err)
	require.NoError(t, dbtest.CloseDatabase(db))
	want := dirBytes(t, filepath.Join(dir, database.ImmutableDirName))
	require.Positive(t, want)

	reg := prometheus.NewRegistry()
	db2, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: dir, Immutable: testImmutableConfig, PromRegistry: reg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db2) })
	got, ok := sizeSeries(t, reg)["immutable"]
	require.True(t, ok, "no store=immutable series")
	require.Equal(t, float64(want), got)
}

// TestImmutableStoreSizeIsZeroWithoutChunks covers a node with no ImmutableDB
// directory, as under history expiry.
func TestImmutableStoreSizeIsZeroWithoutChunks(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	db, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), PromRegistry: reg,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(db) })
	got, ok := sizeSeries(t, reg)["immutable"]
	require.True(t, ok, "no store=immutable series")
	require.Zero(t, got)
}

// TestIndexerHasNoImmutableStoreSize keeps store="immutable" off an IndexerDB,
// which reads blocks through the ledger database and has no ImmutableDB.
func TestIndexerHasNoImmutableStoreSize(t *testing.T) {
	t.Parallel()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbtest.CloseDatabase(consensus) })
	reg := prometheus.NewRegistry()
	_, err = dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{PromRegistry: reg},
	)
	require.NoError(t, err)
	got := sizeSeries(t, reg)
	require.Contains(t, got, "blob", "the indexer registers its size series")
	require.NotContains(t, got, "immutable")
}
