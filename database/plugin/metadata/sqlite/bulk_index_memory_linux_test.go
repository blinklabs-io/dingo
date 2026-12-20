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

//go:build linux

package sqlite

import (
	"database/sql"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const (
	bulkIndexTestDir   = "DINGO_TEST_SQLITE_BULK_INDEX_DIR"
	bulkIndexTestPhase = "DINGO_TEST_SQLITE_BULK_INDEX_PHASE"
	bulkIndexRows      = 400_000
)

// Each bulk operation gets a fresh process so RSS includes SQLite's mapped and
// native pages and excludes fixture creation and the other operation's peak.
func TestSQLiteBulkIndexMemoryBudget(t *testing.T) {
	if dir := os.Getenv(bulkIndexTestDir); dir != "" {
		testSQLiteBulkIndexMemory(t, dir, os.Getenv(bulkIndexTestPhase))
		return
	}
	dir := t.TempDir()
	seedSQLiteBulkIndexUpgrade(t, filepath.Join(dir, "metadata.sqlite"))
	for _, phase := range []string{"upgrade", "rebuild"} {
		cmd := exec.CommandContext(
			t.Context(), os.Args[0],
			"-test.run=^TestSQLiteBulkIndexMemoryBudget$", "-test.v",
		)
		cmd.Env = append(os.Environ(),
			bulkIndexTestDir+"="+dir, bulkIndexTestPhase+"="+phase,
			"GOMAXPROCS=4",
		)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s: %s", phase, output)
		t.Logf("%s", output)
	}
}

func seedSQLiteBulkIndexUpgrade(t *testing.T, path string) {
	t.Helper()
	ctx := t.Context()
	dsn := sqliteFileURI(path) +
		"?_pragma=journal_mode(MEMORY)&_pragma=synchronous(OFF)"
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()
	registry, err := migrations.SQLiteRegistry()
	require.NoError(t, err)
	require.EqualValues(t, 71, registry[70].Version)
	runner := migrations.Runner{
		DB:       db,
		Dialect:  "sqlite",
		Registry: registry[:70],
		Locker:   migrations.NewProcessLocker(),
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	require.NoError(t, runner.Run(ctx))

	// Use full-length address keys and a distinct output identity per row.
	// Random addresses avoid a presorted input that hides SQLite sorter costs.
	for _, step := range []struct {
		query string
		args  []any
	}{
		{
			query: `WITH RECURSIVE seq(n) AS (
				VALUES(1) UNION ALL SELECT n + 1 FROM seq WHERE n < ?
			)
			INSERT INTO "transaction" (id, hash)
			SELECT n, CAST(printf('%032x', n) AS BLOB) FROM seq`,
			args: []any{(bulkIndexRows + 63) / 64},
		},
		{
			query: `INSERT INTO applied_transaction (tx_id, slot, block_index)
			VALUES (1, 40, 3)`,
		},
		{
			query: `WITH RECURSIVE seq(n) AS (
				VALUES(1) UNION ALL SELECT n + 1 FROM seq WHERE n < ?
			)
			INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot)
			SELECT n, ((n-1)/64)+1, (n-1)%64, n, 0 FROM seq`,
			args: []any{bulkIndexRows},
		},
		{
			query: `INSERT INTO utxo_address (utxo_id, address)
			SELECT id, randomblob(57) FROM utxo`,
		},
	} {
		_, err := db.ExecContext(ctx, step.query, step.args...)
		require.NoError(t, err)
	}
}

func testSQLiteBulkIndexMemory(t *testing.T, dir, phase string) {
	t.Helper()
	ctx := t.Context()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: dir},
		metadata.ProviderDependencies{
			StorageMode: types.StorageModeAPI,
			Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		},
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, store.Close()) }()
	require.NoError(t, store.Start(ctx))

	if phase == "rebuild" {
		require.NoError(t, store.DropDeferredIndexesContext(ctx))
		require.NoError(t, store.BuildDeferredIndexesContext(ctx))
	}
	peakRSSKiB := sqliteBulkIndexPeakRSSKiB(t)
	t.Logf("%s peak RSS: %d KiB", phase, peakRSSKiB)
	require.Less(
		t, peakRSSKiB, int64(192*1024),
		"SQLite %s memory budget (KiB)", phase,
	)

	var indexRows int
	require.NoError(t, writeDB.QueryRowContext(ctx, `
		SELECT count(*) FROM utxo_address INDEXED BY idx_utxo_address_order
	`).Scan(&indexRows))
	require.Equal(t, bulkIndexRows, indexRows)
	var slot, blockIndex int
	require.NoError(t, writeDB.QueryRowContext(ctx, `
		SELECT slot, block_index FROM utxo_address WHERE utxo_id = 1
	`).Scan(&slot, &blockIndex))
	require.Equal(t, 40, slot)
	require.Equal(t, 3, blockIndex)
}

func sqliteBulkIndexPeakRSSKiB(t *testing.T) int64 {
	t.Helper()

	// VmHWM follows the current address space. getrusage's Maxrss can
	// include the peak from the parent process image before exec.
	const path = "/proc/self/status"
	status, err := os.ReadFile(path)
	require.NoError(t, err, "read %s for peak RSS", path)
	for line := range strings.Lines(string(status)) {
		value, found := strings.CutPrefix(line, "VmHWM:")
		if !found {
			continue
		}
		fields := strings.Fields(value)
		require.Len(t, fields, 2, "invalid VmHWM in %s: %q", path, line)
		require.Equal(t, "kB", fields[1], "invalid VmHWM unit in %s", path)
		peakRSSKiB, err := strconv.ParseInt(fields[0], 10, 64)
		require.NoError(t, err, "parse VmHWM in %s", path)
		require.Positive(t, peakRSSKiB, "invalid VmHWM in %s", path)
		return peakRSSKiB
	}
	t.Fatalf("VmHWM missing from %s", path)
	return 0
}
