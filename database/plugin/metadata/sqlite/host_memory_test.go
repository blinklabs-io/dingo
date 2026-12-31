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

package sqlite

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

func TestResolveSQLiteMemorySizesScalesAPIWriteCacheWithHost(t *testing.T) {
	t.Parallel()
	const gib = uint64(1) << 30
	cases := []struct {
		name        string
		config      Config
		storageMode string
		hostMemory  uint64
		wantWriteMb uint64
	}{
		{"unknown host", Config{}, types.StorageModeAPI, 0, 256},
		{"small host", Config{}, types.StorageModeAPI, 2 * gib, 256},
		{"at the floor", Config{}, types.StorageModeAPI, 4 * gib, 256},
		{"above the floor", Config{}, types.StorageModeAPI, 8 * gib, 512},
		{"mid host", Config{}, types.StorageModeAPI, 16 * gib, 1024},
		{"at the cap", Config{}, types.StorageModeAPI, 32 * gib, 2048},
		{"huge host", Config{}, types.StorageModeAPI, 512 * gib, 2048},
		{"core ignores host", Config{}, types.StorageModeCore, 512 * gib, 128},
		{
			"explicit below host size",
			Config{WriteCacheSizeMb: 300},
			types.StorageModeAPI, 512 * gib, 300,
		},
		{
			"explicit above cap",
			Config{WriteCacheSizeMb: 8192},
			types.StorageModeAPI, 2 * gib, 8192,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sizes, err := resolveSQLiteMemorySizes(
				tc.config, tc.storageMode, "", tc.hostMemory,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantWriteMb, sizes.writeCacheMb)
			require.Equal(t, uint64(32), sizes.readCacheMb)
		})
	}
}

// Only a core-mode node opens the datum_index profile store, and it opens it
// in API mode, so the store takes the core sizes whatever the host.
func TestResolveSQLiteMemorySizesGivesProfileStoreCoreSizes(t *testing.T) {
	t.Parallel()
	sizes, err := resolveSQLiteMemorySizes(
		Config{}, types.StorageModeAPI, "datum_index", 512<<30,
	)
	require.NoError(t, err)
	require.Equal(t, sqliteMemorySizes{
		writeCacheMb: 128,
		readCacheMb:  32,
		mmapMb:       256,
	}, sizes)
}

// The profile has to reach the sizing and the pool from the store's own open
// path. Configured values still win, and an in-memory store, whose one pool
// also writes, keeps its connections.
func TestOpenSQLStoreSizesProfileStoreAsCore(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		config        Config
		inMemory      bool
		wantReadConns int
		wantCacheKiB  int64
	}{
		{name: "defaults", wantReadConns: 1, wantCacheKiB: 128 * 1024},
		{
			name:          "configured",
			config:        Config{MaxConnections: 3, WriteCacheSizeMb: 300},
			wantReadConns: 3,
			wantCacheKiB:  300 * 1024,
		},
		{name: "in memory", inMemory: true, wantReadConns: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.config
			if !tc.inMemory {
				cfg.DataDir = t.TempDir()
			}
			store, writeDB, readDB, err := openSQLStoreWithDialectProfile(
				cfg,
				metadata.ProviderDependencies{
					StorageMode:    types.StorageModeAPI,
					MaxConnections: 5,
				},
				sqlstore.SQLiteDialect(),
				"datum_index",
			)
			require.NoError(t, err)
			require.NoError(t, store.Start(t.Context()))
			t.Cleanup(func() { require.NoError(t, store.Close()) })
			require.Equal(
				t,
				tc.wantReadConns,
				readDB.Stats().MaxOpenConnections,
			)
			if tc.inMemory {
				return
			}
			var cacheSize int64
			require.NoError(t, writeDB.QueryRowContext(
				t.Context(), "PRAGMA cache_size",
			).Scan(&cacheSize))
			require.Equal(t, -tc.wantCacheKiB, cacheSize)
		})
	}
}
