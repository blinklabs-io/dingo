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
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func TestCheckpointWALDoesNotTruncateBusyPassiveCheckpoint(t *testing.T) {
	var modes []string
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))

	err := checkpointWALWith(
		context.Background(),
		logger,
		func(_ context.Context, mode string) (int, int, int, error) {
			modes = append(modes, mode)
			if mode == "PASSIVE" {
				return 1, 10, 5, nil
			}
			t.Fatal("TRUNCATE must not run after an incomplete PASSIVE checkpoint")
			return 0, 0, 0, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"PASSIVE"}, modes)
}

func TestCheckpointWALTruncatesOnlyAfterPassiveDrainsWAL(t *testing.T) {
	var modes []string
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))

	err := checkpointWALWith(
		context.Background(),
		logger,
		func(_ context.Context, mode string) (int, int, int, error) {
			modes = append(modes, mode)
			return 0, 10, 10, nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"PASSIVE", "TRUNCATE"}, modes)
}

// TestCheckpointWALDoesNotHoldWriterLockBehindReaderSnapshot is the
// regression test for PRAGMA wal_checkpoint(TRUNCATE) being issued directly.
// TRUNCATE (unlike PASSIVE) acquires SQLite's WAL writer lock before it
// copies anything and holds it while its busy handler waits out the reader
// snapshot that prevents backfill, so every write arriving inside that window
// is stalled for the checkpoint connection's whole busy_timeout. Measured
// against the direct-TRUNCATE code with the WAL holding frames a reader
// snapshot pins: the checkpoint call ran 298-519ms and a write issued inside
// that window blocked 229-429ms; with the PASSIVE gate the same write
// completes in well under a millisecond because TRUNCATE is never reached.
//
// A writer started alongside the checkpoint does not reproduce this: it wins
// the race against opening the checkpoint connection and completes before the
// writer lock is taken. The probe below instead samples the writer lock
// continuously for the whole checkpoint call.
func TestCheckpointWALDoesNotHoldWriterLockBehindReaderSnapshot(t *testing.T) {
	t.Parallel()
	assertCheckpointWALDoesNotHoldWriterLock(t, true)
}

func assertCheckpointWALDoesNotHoldWriterLock(
	t *testing.T,
	pinFrames bool,
) {
	t.Helper()
	dataDir := t.TempDir()
	store, writeDB, readDB, err := openSQLStore(
		Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	_, err = writeDB.ExecContext(
		t.Context(),
		"CREATE TABLE checkpoint_probe (n INTEGER, payload BLOB)",
	)
	require.NoError(t, err)
	payload := make([]byte, 4096)
	writeRows := func(from, count int) {
		tx, beginErr := writeDB.BeginTx(t.Context(), nil)
		require.NoError(t, beginErr)
		for i := range count {
			_, execErr := tx.ExecContext(
				t.Context(),
				"INSERT INTO checkpoint_probe (n, payload) VALUES (?, ?)",
				from+i,
				payload,
			)
			require.NoError(t, execErr)
		}
		require.NoError(t, tx.Commit())
	}
	// Enough frames that a checkpoint has real work to do while it holds the
	// writer lock.
	writeRows(0, 400)

	// A reader opened after the initial writes is either at the WAL tip or,
	// below, made stale by additional frames. Both shapes must avoid holding
	// SQLite's writer lock while TRUNCATE waits for the reader.
	readTx, err := readDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = readTx.Rollback()
	})
	var pinned int
	require.NoError(
		t,
		readTx.QueryRowContext(
			t.Context(),
			"SELECT n FROM checkpoint_probe LIMIT 1",
		).Scan(&pinned),
	)
	if pinFrames {
		writeRows(100_000, 200)
	}

	// Probe the writer lock from a dedicated connection that never waits, so
	// a single observation of SQLITE_BUSY means the checkpoint was holding
	// it at that moment rather than that the probe was impatient.
	probeDB, err := sqlstore.OpenDB(
		"sqlite",
		sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite"))+
			"?_pragma=busy_timeout(0)&_pragma=synchronous(OFF)",
		"sqlite",
		false,
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, probeDB.Close())
	})
	probeDB.SetMaxOpenConns(1)

	done := make(chan struct{})
	probeDone := make(chan struct{})
	stopProbe := func() {
		select {
		case <-done:
		default:
			close(done)
		}
	}
	defer func() {
		stopProbe()
		<-probeDone
	}()
	blockedCh := make(chan time.Duration, 1)
	probeReadyCh := make(chan error, 1)
	go func() {
		var blockedSince time.Time
		var longestBlocked time.Duration
		ready := false
		defer func() {
			if !blockedSince.IsZero() {
				longestBlocked = max(longestBlocked, time.Since(blockedSince))
			}
			blockedCh <- longestBlocked
			close(probeDone)
		}()
		for {
			select {
			case <-done:
				return
			default:
			}
			tx, beginErr := probeDB.BeginTx(context.Background(), nil)
			if beginErr != nil {
				if !ready {
					probeReadyCh <- beginErr
					return
				}
				if blockedSince.IsZero() {
					blockedSince = time.Now()
				}
				continue
			}
			_, execErr := tx.ExecContext(
				context.Background(),
				"INSERT INTO checkpoint_probe (n, payload) VALUES (?, ?)",
				-1,
				nil,
			)
			_ = tx.Rollback()
			if execErr != nil {
				if !ready {
					probeReadyCh <- execErr
					return
				}
				if blockedSince.IsZero() {
					blockedSince = time.Now()
				}
				continue
			}
			if !blockedSince.IsZero() {
				longestBlocked = max(longestBlocked, time.Since(blockedSince))
				blockedSince = time.Time{}
			}
			if !ready {
				ready = true
				probeReadyCh <- nil
			}
		}
	}()
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			probeReadyCh,
			10*time.Second,
			"writer-lock probe must complete a write before checkpoint starts",
		),
	)

	databaseURI := sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite"))
	// Run the TRUNCATE tick directly: checkpointWAL's first ticks are
	// PASSIVE-only and would never reach the TRUNCATE attempt.
	checkpointErr := checkpointWALRunner(databaseURI, slog.New(
		slog.NewTextHandler(&bytes.Buffer{}, nil),
	))(t.Context(), true)
	stopProbe()

	blocked := testutil.RequireReceive(
		t, blockedCh, 10*time.Second,
		"writer-lock probe must finish once the checkpoint returns",
	)
	require.NoError(t, checkpointErr)
	require.Less(
		t, blocked, 50*time.Millisecond,
		"checkpointWAL must not hold SQLite's writer lock for a sustained "+
			"period while a reader snapshot prevents the WAL from draining",
	)
}

// TestWriteConnectionDoesNotAutoCheckpoint pins the write connection's
// automatic WAL checkpoint off: SQLite would otherwise run it inside COMMIT
// on the writer. The store's own checkpointer keeps the WAL bounded.
func TestWriteConnectionDoesNotAutoCheckpoint(t *testing.T) {
	t.Parallel()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: t.TempDir()},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})

	autoCheckpointPages := func() int {
		var pages int
		require.NoError(
			t,
			writeDB.QueryRowContext(
				t.Context(),
				"PRAGMA wal_autocheckpoint",
			).Scan(&pages),
		)
		return pages
	}
	require.Zero(t, autoCheckpointPages(), "fresh write connection")
}

// TestNormalModeCheckpointsWAL pins that the scheduled checkpoint backfills
// committed frames outside bulk mode: the write connection never checkpoints
// at commit, so this ticker is the only thing that moves the WAL into
// metadata.sqlite during normal operation.
func TestNormalModeCheckpointsWAL(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	require.NoError(t, store.Start(t.Context()))
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	_, err = writeDB.ExecContext(
		t.Context(),
		"CREATE TABLE normal_probe (n INTEGER, payload BLOB)",
	)
	require.NoError(t, err)
	_, err = writeDB.ExecContext(t.Context(), "PRAGMA wal_checkpoint(TRUNCATE)")
	require.NoError(t, err)
	mainSize := func() int64 {
		info, statErr := os.Stat(filepath.Join(dataDir, "metadata.sqlite"))
		require.NoError(t, statErr)
		return info.Size()
	}
	before := mainSize()

	const rows = 400
	payload := make([]byte, 4096)
	tx, err := writeDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	for i := range rows {
		_, err = tx.ExecContext(
			t.Context(),
			"INSERT INTO normal_probe (n, payload) VALUES (?, ?)",
			i,
			payload,
		)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())

	testutil.WaitForCondition(
		t,
		func() bool {
			return mainSize()-before >= rows*int64(len(payload))
		},
		3*checkpointInterval,
		"committed WAL frames were not checkpointed into the database file",
	)
}

func TestCheckpointWALSchedulesTruncateEveryNthTick(t *testing.T) {
	t.Parallel()
	var modes []string
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	checkpoint := checkpointWALEvery(
		3,
		func(ctx context.Context, truncate bool) error {
			return checkpointTick(
				ctx,
				logger,
				truncate,
				func(_ context.Context, mode string) (int, int, int, error) {
					modes = append(modes, mode)
					return 0, 10, 10, nil
				},
			)
		},
	)
	for range 6 {
		require.NoError(t, checkpoint(t.Context()))
	}
	require.Equal(
		t,
		[]string{
			"PASSIVE", "PASSIVE", "PASSIVE", "TRUNCATE",
			"PASSIVE", "PASSIVE", "PASSIVE", "TRUNCATE",
		},
		modes,
	)
}

// TestCheckpointWALResetsWALUnderSaturatedWriter drives the TRUNCATE tick
// against a writer that is inside a write transaction every time a tick
// starts, as the IndexerDB catch-up writer is. TRUNCATE needs an instant with
// no write transaction open; a tick that only tries finds the writer lock held
// and the WAL is never reset, so it grows with the whole catch-up. A tick that
// holds the writer connection queues behind the open transaction, and
// TRUNCATE then runs once it has committed.
//
// The writer is gated on explicit signals. For each tick it opens a write
// transaction and parks before committing; the tick starts while that
// transaction is open. The test commits it only once the tick is waiting for
// the write connection, and releases the writer's next transaction only after
// the tick has finished, so no interleaving depends on scheduling.
func TestCheckpointWALResetsWALUnderSaturatedWriter(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, store.Close())
	})
	// Run the checkpoint tick under test without a second checkpoint
	// competing for the same SQLite lock on the store's background ticker.
	databaseURI := sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite"))
	require.NoError(t, ensureWALJournalMode(t.Context(), databaseURI))
	_, err = writeDB.ExecContext(
		t.Context(),
		"CREATE TABLE saturated_probe (n INTEGER, payload BLOB)",
	)
	require.NoError(t, err)

	const (
		rowsPerCommit = 4
		pageSize      = 4096
		ticks         = 8
	)
	var (
		begin     = make(chan struct{})
		open      = make(chan error, 1)
		commit    = make(chan struct{})
		committed = make(chan error, 1)
		quit      = make(chan struct{})
		writerEnd = make(chan struct{})
	)
	go func() {
		defer close(writerEnd)
		payload := make([]byte, pageSize)
		for {
			select {
			case <-quit:
				return
			case <-begin:
			}
			tx, beginErr := writeDB.BeginTx(context.Background(), nil)
			if beginErr != nil {
				open <- beginErr
				return
			}
			for i := range rowsPerCommit {
				if _, execErr := tx.ExecContext(
					context.Background(),
					"INSERT INTO saturated_probe (n, payload) VALUES (?, ?)",
					i,
					payload,
				); execErr != nil {
					_ = tx.Rollback()
					open <- execErr
					return
				}
			}
			open <- nil
			select {
			case <-quit:
				_ = tx.Rollback()
				return
			case <-commit:
			}
			committed <- tx.Commit()
		}
	}()
	// Runs before the store is closed, so a failing assertion cannot leave
	// the writer parked on an open transaction.
	defer func() {
		close(quit)
		<-writerEnd
	}()

	var logs bytes.Buffer
	tick := checkpointWALRunnerHoldingWriter(
		databaseURI,
		writeDB,
		slog.New(slog.NewTextHandler(&logs, nil)),
	)
	walPath := filepath.Join(dataDir, "metadata.sqlite-wal")
	for i := range ticks {
		logs.Reset()
		// The writer holds a write transaction when the tick starts.
		begin <- struct{}{}
		require.NoError(t, testutil.RequireReceive(
			t, open, 30*time.Second, "writer did not open a transaction",
		))
		waitsBefore := writeDB.Stats().WaitCount
		tickDone := make(chan error, 1)
		go func() {
			tickDone <- tick(t.Context(), true)
		}()
		// The tick either finishes without waiting for the writer
		// connection, which leaves the writer's lock in its way, or queues
		// for the connection behind the open transaction.
		var tickErr error
		finished := false
		testutil.WaitForCondition(
			t,
			func() bool {
				if writeDB.Stats().WaitCount > waitsBefore {
					return true
				}
				select {
				case tickErr = <-tickDone:
					finished = true
					return true
				default:
					return false
				}
			},
			30*time.Second,
			"tick neither finished nor queued for the write connection",
		)
		if finished {
			require.NoError(t, tickErr)
			info, statErr := os.Stat(walPath)
			require.NoError(t, statErr)
			require.FailNowf(
				t,
				"tick did not reserve the writer connection",
				"tick %d ran TRUNCATE beside the writer's open "+
					"transaction and left a %d byte WAL (%s)",
				i,
				info.Size(),
				logs.String(),
			)
		}
		// The writer commits, then parks until the next tick, so TRUNCATE
		// runs with the commit's frames in the WAL and no other writer.
		commit <- struct{}{}
		require.NoError(t, testutil.RequireReceive(
			t, committed, 30*time.Second, "writer did not commit",
		))
		require.NoError(t, testutil.RequireReceive(
			t, tickDone, 30*time.Second, "tick did not finish",
		))
		require.NotContains(
			t,
			logs.String(),
			"will retry next tick",
			"tick %d did not reset the WAL (%s)",
			i,
			logs.String(),
		)
		info, statErr := os.Stat(walPath)
		require.NoError(t, statErr)
		require.Zero(
			t,
			info.Size(),
			"tick %d left %d bytes in the WAL; TRUNCATE did not reset it (%s)",
			i,
			info.Size(),
			logs.String(),
		)
	}
}
