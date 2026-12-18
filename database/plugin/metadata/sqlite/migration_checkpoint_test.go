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
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestMigrationCheckpointAtCommittedBoundary(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	uri := sqliteFileURI(path)
	db, err := sql.Open("sqlite", uri+"?_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	observer, err := sql.Open("sqlite", uri+"?mode=rw&_pragma=busy_timeout(0)")
	require.NoError(t, err)
	defer observer.Close()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reset := migrationCheckpointWAL(uri, path, logger, 0, 0)
	committed := 0
	var maximum int64
	sentinel := errors.New("maintenance interrupted")
	rollbackErr := errors.New("batch interrupted")
	failBatch := true
	runner := migrations.Runner{DB: db, Dialect: "sqlite", Locker: migrations.NewFileLocker(path + ".lock"), Logger: logger, Registry: []migrations.Migration{{Version: 1, Name: "bounded-copy", BackfillRevision: "1", BatchSize: 1, SQL: map[string]migrations.SQL{"sqlite": {Expand: []string{"CREATE TABLE payload(id INTEGER PRIMARY KEY, value BLOB)"}}}, Backfill: func(ctx context.Context, b migrations.Batch) (migrations.BatchResult, error) {
		n := 0
		if b.Cursor != "" {
			var err error
			n, err = strconv.Atoi(b.Cursor)
			if err != nil {
				return migrations.BatchResult{}, err
			}
		}
		n++
		if _, err := b.Tx.ExecContext(ctx, "INSERT INTO payload VALUES (?, zeroblob(16384))", n); err != nil {
			return migrations.BatchResult{}, err
		}
		if n == 8 && failBatch {
			failBatch = false
			return migrations.BatchResult{}, rollbackErr
		}
		return migrations.BatchResult{Rows: 1, Cursor: strconv.Itoa(n), Done: n == 20}, nil
	}}}}
	runner.AfterBackfillCommit = func(ctx context.Context) error {
		var cursor string
		var count int
		if err := observer.QueryRowContext(ctx, "SELECT cursor FROM schema_migrations WHERE version=1").Scan(&cursor); err != nil {
			return err
		}
		if err := observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM payload").Scan(&count); err != nil {
			return err
		}
		if cursor != strconv.Itoa(count) {
			return fmt.Errorf("cursor %s differs from committed rows %d", cursor, count)
		}
		committed = count
		info, err := os.Stat(path + "-wal")
		if err != nil {
			return err
		}
		maximum = max(maximum, info.Size())
		if err := reset(ctx); err != nil {
			return err
		}
		info, err = os.Stat(path + "-wal")
		if err != nil {
			return err
		}
		if info.Size() != 0 {
			return fmt.Errorf("WAL not reset: %d", info.Size())
		}
		if count == 7 {
			return sentinel
		}
		return nil
	}
	require.ErrorIs(t, runner.Run(ctx), sentinel)
	require.Equal(t, 7, committed)
	// The next batch writes before failing: it must roll back without calling
	// the hook or advancing the durable cursor.
	require.ErrorIs(t, runner.Run(ctx), rollbackErr)
	require.Equal(t, 7, committed)
	// Re-enter the same runner: committed rows must not be copied again.
	require.NoError(t, runner.Run(ctx))
	// The hook does not run after the final batch (row 20), so the last
	// observed commit is row 19.
	require.Equal(t, 19, committed)
	require.NoError(t, observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM payload").Scan(&committed))
	require.Equal(t, 20, committed)
	require.Less(t, maximum, int64(256<<10))
	var result string
	require.NoError(t, observer.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&result))
	require.Equal(t, "ok", result)
}

func TestMigrationCheckpointPinnedReader(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	uri := sqliteFileURI(path)
	db, err := sql.Open("sqlite", uri+"?_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.Exec("CREATE TABLE item(id INTEGER); INSERT INTO item VALUES(1)")
	require.NoError(t, err)
	reader, err := sql.Open("sqlite", uri+"?mode=ro")
	require.NoError(t, err)
	defer reader.Close()
	tx, err := reader.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	var count int
	require.NoError(t, tx.QueryRow("SELECT COUNT(*) FROM item").Scan(&count))
	_, err = db.Exec("INSERT INTO item VALUES(2)")
	require.NoError(t, err)
	reset := migrationCheckpointWAL(uri, path, slog.New(slog.NewTextHandler(io.Discard, nil)), 0, 0)
	require.NoError(t, reset(t.Context()))
	info, err := os.Stat(path + "-wal")
	require.NoError(t, err)
	require.Positive(t, info.Size())
	require.NoError(t, tx.Rollback())
	require.NoError(t, reset(t.Context()))
	info, err = os.Stat(path + "-wal")
	require.NoError(t, err)
	require.Zero(t, info.Size())
}

func TestMigrationCheckpointBackgroundContention(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), testutil.AsyncWait)
	defer cancel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	uri := sqliteFileURI(path)
	db, err := sql.Open("sqlite", uri+"?_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)&_pragma=busy_timeout(0)")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.ExecContext(ctx, "CREATE TABLE item(id INTEGER PRIMARY KEY, value BLOB)")
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reset := migrationCheckpointWAL(uri, path, logger, 0, 0)
	passive := passiveCheckpointWAL(uri, logger)
	bgCtx, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	wg.Add(1)
	ready := make(chan struct{})
	failures := make(chan error, 1)
	go func() {
		defer wg.Done()
		close(ready)
		for bgCtx.Err() == nil {
			if err := passive(bgCtx); err != nil && !isSQLiteBusy(err) && bgCtx.Err() == nil {
				select {
				case failures <- err:
				default:
				}
				return
			}
		}
	}()
	<-ready
	for range 30 {
		_, err = db.ExecContext(ctx, "INSERT INTO item(value) VALUES(zeroblob(16384))")
		require.NoError(t, err)
		require.NoError(t, reset(ctx))
	}
	stop()
	wg.Wait()
	select {
	case err := <-failures:
		require.NoError(t, err)
	default:
	}
	require.NoError(t, reset(ctx))
	var count int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM item").Scan(&count))
	require.Equal(t, 30, count)
	var integrity string
	require.NoError(t, db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity))
	require.Equal(t, "ok", integrity)
	// Force the driver's actual BUSY error independently of timing, then verify
	// the same classifier used for a competing checkpoint preserves cancellation.
	other, err := sql.Open("sqlite", uri+"?mode=rw&_pragma=busy_timeout(0)")
	require.NoError(t, err)
	defer other.Close()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, "INSERT INTO item(value) VALUES(NULL)")
	require.NoError(t, err)
	_, busyErr := other.ExecContext(ctx, "INSERT INTO item(value) VALUES(NULL)")
	require.Error(t, busyErr)
	require.True(t, isSQLiteBusy(busyErr))
	require.NoError(t, migrationCheckpointError(ctx, fmt.Errorf("checkpoint: %w", busyErr)))
	canceled, doCancel := context.WithCancel(ctx)
	doCancel()
	require.ErrorIs(t, migrationCheckpointError(canceled, busyErr), context.Canceled)
	storageErr := errors.New("storage failed")
	require.ErrorIs(t, migrationCheckpointError(ctx, storageErr), storageErr)
}

// recordingHandler keeps every record it receives.
type recordingHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}
func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

// walWithGrowth creates a WAL-mode database with an uncheckpointed WAL and
// returns the connection, database path and URI.
func walWithGrowth(t *testing.T) (*sql.DB, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	uri := sqliteFileURI(path)
	db, err := sql.Open("sqlite", uri+"?_pragma=journal_mode(WAL)&_pragma=wal_autocheckpoint(0)")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	_, err = db.Exec("CREATE TABLE item(id INTEGER PRIMARY KEY, value BLOB)")
	require.NoError(t, err)
	_, err = db.Exec("INSERT INTO item(value) VALUES(zeroblob(16384))")
	require.NoError(t, err)
	return db, path, uri
}

func walSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path + "-wal")
	require.NoError(t, err)
	return info.Size()
}

func TestMigrationCheckpointBlockedAttemptsDoNotWarn(t *testing.T) {
	t.Parallel()
	db, path, uri := walWithGrowth(t)
	reader, err := sql.Open("sqlite", uri+"?mode=ro")
	require.NoError(t, err)
	defer reader.Close()
	tx, err := reader.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	var count int
	require.NoError(t, tx.QueryRow("SELECT COUNT(*) FROM item").Scan(&count))
	// Frames written after the reader's snapshot cannot be fully checkpointed.
	_, err = db.Exec("INSERT INTO item(value) VALUES(zeroblob(16384))")
	require.NoError(t, err)

	handler := &recordingHandler{}
	logger := slog.New(handler)
	reset := migrationCheckpointWAL(uri, path, logger, 0, 0)
	for range 5 {
		require.NoError(t, reset(t.Context()))
	}
	require.Positive(t, walSize(t, path), "pinned reader must keep the WAL")
	handler.mu.Lock()
	defer handler.mu.Unlock()
	for _, r := range handler.records {
		require.Less(t, r.Level, slog.LevelWarn, "blocked attempt logged: %s", r.Message)
	}

	// Once the reader releases, the same path resets the WAL.
	require.NoError(t, tx.Rollback())
	require.NoError(t, reset(t.Context()))
	require.Zero(t, walSize(t, path))
}

func TestMigrationCheckpointIntervalGate(t *testing.T) {
	t.Parallel()
	db, path, uri := walWithGrowth(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// The zero time makes the first call eligible for any interval; every
	// later call is inside it, whatever the clock reads.
	reset := migrationCheckpointWAL(uri, path, logger, math.MaxInt64, 0)
	require.NoError(t, reset(t.Context()))
	require.Zero(t, walSize(t, path))
	_, err := db.Exec("INSERT INTO item(value) VALUES(zeroblob(16384))")
	require.NoError(t, err)
	grown := walSize(t, path)
	require.Positive(t, grown)
	require.NoError(t, reset(t.Context()))
	require.Equal(t, grown, walSize(t, path), "second call inside the interval must not reset")

	// Control: the same WAL is reset when the interval does not apply.
	require.NoError(t, migrationCheckpointWAL(uri, path, logger, 0, 0)(t.Context()))
	require.Zero(t, walSize(t, path))
}

func TestMigrationCheckpointMinBytesGate(t *testing.T) {
	t.Parallel()
	_, path, uri := walWithGrowth(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	size := walSize(t, path)
	require.Positive(t, size)
	require.NoError(t, migrationCheckpointWAL(uri, path, logger, 0, size+1)(t.Context()))
	require.Equal(t, size, walSize(t, path), "WAL below minBytes must be left alone")
	// Boundary: a WAL exactly at minBytes is eligible.
	require.NoError(t, migrationCheckpointWAL(uri, path, logger, 0, size)(t.Context()))
	require.Zero(t, walSize(t, path))
}

func TestMigrationCheckpointProductionGates(t *testing.T) {
	t.Parallel()
	_, path, uri := walWithGrowth(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	size := walSize(t, path)
	reset := migrationCheckpointWAL(uri, path, logger, migrationCheckpointInterval, migrationCheckpointMinWAL)
	require.NoError(t, reset(t.Context()))
	require.Equal(t, size, walSize(t, path), "a small WAL is below the production size gate")
	// The documented production gates: a reset at most every two seconds and
	// only once the -wal file reaches 64 MiB.
	require.Equal(t, 2*time.Second, migrationCheckpointInterval)
	require.Equal(t, int64(64<<20), migrationCheckpointMinWAL)
}
