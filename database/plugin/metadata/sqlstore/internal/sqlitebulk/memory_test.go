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

package sqlitebulk

import (
	"context"
	"database/sql"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

func TestRunRestoresSQLitePragmasAfterCancellation(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "metadata.sqlite"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	for _, settings := range []string{
		"PRAGMA temp_store = MEMORY",
		"PRAGMA cache_size = -262144",
		"PRAGMA mmap_size = 1073741824",
		"PRAGMA threads = 7",
	} {
		_, err := conn.ExecContext(t.Context(), settings)
		require.NoError(t, err)
	}
	pragmas := func(ctx context.Context) [4]int64 {
		t.Helper()
		var values [4]int64
		for i, name := range []string{"temp_store", "cache_size", "mmap_size", "threads"} {
			require.NoError(
				t,
				conn.QueryRowContext(ctx, "PRAGMA "+name).Scan(&values[i]),
			)
		}
		return values
	}
	configured := pragmas(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = Run(ctx, conn, func() error {
		require.Equal(
			t,
			[4]int64{1, -16 * 1024, 0, workerThreads(runtime.GOMAXPROCS(0))},
			pragmas(ctx),
		)
		cancel()
		return ctx.Err()
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, configured, pragmas(t.Context()))
}

// TestRunSizesSorterWorkersFromGOMAXPROCS is not parallel because it sets
// the process-wide GOMAXPROCS, which reflects a container CPU limit where
// the host CPU count does not.
func TestRunSizesSorterWorkersFromGOMAXPROCS(t *testing.T) {
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "metadata.sqlite"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	threads := func() int64 {
		t.Helper()
		var value int64
		require.NoError(t, conn.QueryRowContext(
			t.Context(), "PRAGMA threads",
		).Scan(&value))
		return value
	}
	require.Zero(t, threads())
	previous := runtime.GOMAXPROCS(3)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })

	var during int64
	require.NoError(t, Run(t.Context(), conn, func() error {
		during = threads()
		return nil
	}))
	require.Equal(t, int64(2), during, "sorter workers during bulk work")
	require.Zero(t, threads(), "sorter workers after bulk work")
}

func TestWorkerThreadsLeavesOneCPUAndIsCapped(t *testing.T) {
	t.Parallel()
	for cpus, want := range map[int]int64{
		0: 0, 1: 0, 2: 1, 4: 3, 5: 4, 128: 4,
	} {
		require.Equal(t, want, workerThreads(cpus), "%d CPUs", cpus)
	}
}

func TestRunReportsAFailedRestore(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "metadata.sqlite"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	// Settings the run changes, so the restore has something to write.
	_, err = conn.ExecContext(t.Context(), "PRAGMA cache_size = -262144")
	require.NoError(t, err)

	// Closing the connection inside the run leaves nothing to restore the
	// settings on, so the restore fails and the connection cannot be reused.
	err = Run(t.Context(), conn, func() error {
		return conn.Close()
	})
	require.ErrorContains(t, err, "restore SQLite bulk settings")
	require.ErrorIs(t, err, sql.ErrConnDone)
	_, err = conn.ExecContext(t.Context(), "SELECT 1")
	require.ErrorIs(t, err, sql.ErrConnDone)
}

func TestRunPreservesTemporarySchema(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	for _, statement := range []string{
		"PRAGMA temp_store = MEMORY",
		"CREATE TEMP TABLE sample (value TEXT)",
		"INSERT INTO sample VALUES ('retained')",
	} {
		_, err := conn.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	err = Run(t.Context(), conn, func() error {
		t.Fatal("bulk operation would require deleting the existing temp table")
		return nil
	})
	require.ErrorContains(t, err, "temporary schema objects exist")
	var value string
	require.NoError(
		t,
		conn.QueryRowContext(t.Context(), "SELECT value FROM sample").
			Scan(&value),
	)
	require.Equal(t, "retained", value)
}
