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
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/stretchr/testify/require"
)

// openReportingStore starts a file-backed store requesting mmapMb and returns
// the mmap_size its write connection applied with the memory report it logged.
func openReportingStore(
	t *testing.T,
	mmapMb uint64,
) (int64, slog.Level, map[string]slog.Value) {
	t.Helper()
	handler := &recordingHandler{}
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: t.TempDir(), MmapSizeMb: mmapMb},
		metadata.ProviderDependencies{Logger: slog.New(handler)},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	var applied int64
	conn, err := writeDB.Conn(t.Context())
	require.NoError(t, err)
	require.NoError(t, conn.QueryRowContext(
		t.Context(), "PRAGMA mmap_size",
	).Scan(&applied))
	require.NoError(t, conn.Close())

	var report map[string]slog.Value
	var level slog.Level
	handler.mu.Lock()
	defer handler.mu.Unlock()
	for _, record := range handler.records {
		if record.Message != "SQLite memory map and page cache" {
			continue
		}
		level = record.Level
		report = make(map[string]slog.Value)
		record.Attrs(func(attr slog.Attr) bool {
			report[attr.Key] = attr.Value
			return true
		})
	}
	require.NotNil(t, report, "no memory map report was logged")
	return applied, level, report
}

// A request above what SQLite compiled in as its maximum map size is applied
// clamped, and the report must carry the size SQLite applied, read back from
// the connection, next to the size requested.
func TestOpenSQLStoreReportsEffectiveMmapSize(t *testing.T) {
	t.Parallel()
	const requestedBytes = int64(maxSQLiteMemorySizeMb) << 20
	applied, level, report := openReportingStore(t, maxSQLiteMemorySizeMb)
	require.Less(t, applied, requestedBytes,
		"the request must exceed the SQLite ceiling for this test to apply")
	require.Equal(t, slog.LevelWarn, level)
	require.Equal(t, requestedBytes, report["requested_mmap_bytes"].Int64())
	require.Equal(t, applied, report["write_mmap_bytes"].Int64())
	require.Equal(t, applied, report["read_mmap_bytes"].Int64())
	require.True(t, report["clamped"].Bool())
	// The pools get different cache defaults, so these also show each value
	// was read from its own pool.
	writeCache := int64(defaultCoreWriteCacheSizeMb * 1024)
	readCache := int64(defaultReadCacheSizeMb * 1024)
	require.Equal(t, writeCache, report["requested_write_cache_kib"].Int64())
	require.Equal(t, writeCache, report["write_cache_kib"].Int64())
	require.Equal(t, readCache, report["requested_read_cache_kib"].Int64())
	require.Equal(t, readCache, report["read_cache_kib"].Int64())
}

// The default map size is below the ceiling, so it is applied as requested and
// reported at info level.
func TestOpenSQLStoreReportsUnclampedMmapSize(t *testing.T) {
	t.Parallel()
	const requestedBytes = int64(defaultCoreMmapSizeMb) << 20
	applied, level, report := openReportingStore(t, 0)
	require.Equal(t, requestedBytes, applied)
	require.Equal(t, slog.LevelInfo, level)
	require.Equal(t, requestedBytes, report["requested_mmap_bytes"].Int64())
	require.Equal(t, applied, report["write_mmap_bytes"].Int64())
	require.Equal(t, applied, report["read_mmap_bytes"].Int64())
	require.False(t, report["clamped"].Bool())
}
