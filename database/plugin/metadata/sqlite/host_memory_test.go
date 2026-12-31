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

// A core-mode node opens the datum_index profile store in API mode, so its
// write cache must not grow with the host.
func TestResolveSQLiteMemorySizesKeepsProfileStoreFixed(t *testing.T) {
	t.Parallel()
	sizes, err := resolveSQLiteMemorySizes(
		Config{}, types.StorageModeAPI, "datum_index", 512<<30,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(256), sizes.writeCacheMb)
	require.Equal(t, uint64(32), sizes.readCacheMb)
	require.Equal(t, uint64(1024), sizes.mmapMb)
}

// The profile has to reach the sizing from the store's own open path.
func TestOpenSQLStoreKeepsProfileStoreWriteCacheFixed(t *testing.T) {
	t.Parallel()
	store, writeDB, _, err := openSQLStoreWithDialectProfile(
		Config{DataDir: t.TempDir()},
		metadata.ProviderDependencies{StorageMode: types.StorageModeAPI},
		sqlstore.SQLiteDialect(),
		"datum_index",
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	var cacheSize int64
	require.NoError(t, writeDB.QueryRowContext(
		t.Context(), "PRAGMA cache_size",
	).Scan(&cacheSize))
	require.Equal(t, int64(-256*1024), cacheSize)
}
