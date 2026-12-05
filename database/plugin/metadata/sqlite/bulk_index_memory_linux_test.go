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
	"bufio"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

const (
	bulkIndexTestDir   = "DINGO_TEST_SQLITE_BULK_INDEX_DIR"
	bulkIndexTestPhase = "DINGO_TEST_SQLITE_BULK_INDEX_PHASE"
	bulkIndexRows      = 400_000
	bulkIndexRSSBudget = int64(192 * 1024)
	bulkIndexRSSPoll   = time.Millisecond
)

type processRSSSample struct {
	peak int64
	err  error
}

type processRSSSampler struct {
	stop   chan struct{}
	done   chan processRSSSample
	once   sync.Once
	result processRSSSample
}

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

func TestSQLiteBulkIndexRSSMeasurementIgnoresPriorHighWater(t *testing.T) {
	mapping, err := unix.Mmap(
		-1,
		0,
		int(bulkIndexRSSBudget+1024)*1024,
		unix.PROT_READ|unix.PROT_WRITE,
		unix.MAP_PRIVATE|unix.MAP_ANON,
	)
	require.NoError(t, err)
	released := false
	t.Cleanup(func() {
		if !released {
			require.NoError(t, unix.Munmap(mapping))
		}
	})
	highSampler := startProcessRSSSampler(bulkIndexRSSPoll)
	t.Cleanup(func() {
		_, stopErr := highSampler.Stop()
		require.NoError(t, stopErr)
	})
	pageSize := os.Getpagesize()
	for offset := 0; offset < len(mapping); offset += pageSize {
		mapping[offset] = 1
	}
	mapping[len(mapping)-1] = 1
	time.Sleep(5 * bulkIndexRSSPoll)
	require.NoError(t, unix.Munmap(mapping))
	released = true
	highPeakRSSKiB, err := highSampler.Stop()
	require.NoError(t, err)
	require.Greater(t, highPeakRSSKiB, bulkIndexRSSBudget)

	var usage unix.Rusage
	require.NoError(t, unix.Getrusage(unix.RUSAGE_SELF, &usage))
	require.Greater(t, int64(usage.Maxrss), bulkIndexRSSBudget)

	sampler := startProcessRSSSampler(bulkIndexRSSPoll)
	time.Sleep(5 * bulkIndexRSSPoll)
	peakRSSKiB, err := sampler.Stop()
	require.NoError(t, err)
	require.Less(
		t,
		peakRSSKiB,
		bulkIndexRSSBudget,
		"current RSS measurement retained an earlier high-water value",
	)
}

func startProcessRSSSampler(interval time.Duration) *processRSSSampler {
	sampler := &processRSSSampler{
		stop: make(chan struct{}),
		done: make(chan processRSSSample, 1),
	}
	initial, err := currentProcessRSSKiB()
	go func() {
		result := processRSSSample{peak: initial, err: err}
		if result.err != nil {
			sampler.done <- result
			return
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				current, sampleErr := currentProcessRSSKiB()
				if sampleErr != nil {
					result.err = sampleErr
					sampler.done <- result
					return
				}
				result.peak = max(result.peak, current)
			case <-sampler.stop:
				current, sampleErr := currentProcessRSSKiB()
				if sampleErr != nil {
					result.err = sampleErr
				} else {
					result.peak = max(result.peak, current)
				}
				sampler.done <- result
				return
			}
		}
	}()
	return sampler
}

func (s *processRSSSampler) Stop() (int64, error) {
	s.once.Do(func() {
		close(s.stop)
		s.result = <-s.done
	})
	return s.result.peak, s.result.err
}

func currentProcessRSSKiB() (int64, error) {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, err
	}
	scanner := bufio.NewScanner(strings.NewReader(string(raw)))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 || fields[0] != "VmRSS:" || fields[2] != "kB" {
			return 0, fmt.Errorf("invalid VmRSS status line %q", line)
		}
		return strconv.ParseInt(fields[1], 10, 64)
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("scan process status: %w", err)
	}
	return 0, errors.New("process status lacks VmRSS")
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
	// SQLite retains its sorter and mapped index footprint across repeated
	// samples. Poll current RSS so an inherited lifetime high-water value does
	// not become part of the operation's budget.
	sampler := startProcessRSSSampler(bulkIndexRSSPoll)
	defer func() {
		_, stopErr := sampler.Stop()
		require.NoError(t, stopErr)
	}()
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

	switch phase {
	case "upgrade":
	case "rebuild":
		require.NoError(t, store.DropDeferredIndexesContext(ctx))
		require.NoError(t, store.BuildDeferredIndexesContext(ctx))
	default:
		require.FailNow(t, "unknown SQLite bulk index memory phase", phase)
	}
	peakRSSKiB, err := sampler.Stop()
	require.NoError(t, err)
	t.Logf("%s sampled peak RSS: %d KiB", phase, peakRSSKiB)
	require.Less(
		t, peakRSSKiB, bulkIndexRSSBudget,
		"SQLite %s sampled memory budget (KiB)", phase,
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
