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
	"database/sql"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/stretchr/testify/require"
)

type lateCheckpointFixture struct {
	walPath string
	writeDB *sql.DB
	ckDB    *sql.DB
}

func newLateCheckpointFixture(t *testing.T) *lateCheckpointFixture {
	t.Helper()
	dataDir := t.TempDir()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	databaseURI := sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite"))
	require.NoError(t, ensureWALJournalMode(t.Context(), databaseURI))
	_, err = writeDB.ExecContext(
		t.Context(),
		"CREATE TABLE late_probe (n INTEGER, payload BLOB)",
	)
	require.NoError(t, err)
	ckDB, err := openMaintenanceDB(databaseURI, checkpointBusyTimeout)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ckDB.Close() })
	return &lateCheckpointFixture{
		walPath: filepath.Join(dataDir, "metadata.sqlite-wal"),
		writeDB: writeDB,
		ckDB:    ckDB,
	}
}

// commit writes rows 4 KiB rows in one transaction; each row costs at least
// one WAL frame.
func (f *lateCheckpointFixture) commit(t *testing.T, rows int) {
	t.Helper()
	tx, err := f.writeDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	payload := make([]byte, 4096)
	for i := range rows {
		_, err = tx.ExecContext(
			t.Context(),
			"INSERT INTO late_probe (n, payload) VALUES (?, ?)",
			i,
			payload,
		)
		require.NoError(t, err)
	}
	require.NoError(t, tx.Commit())
}

func (f *lateCheckpointFixture) walSize(t *testing.T) int64 {
	t.Helper()
	info, err := os.Stat(f.walPath)
	require.NoError(t, err)
	return info.Size()
}

func (f *lateCheckpointFixture) uncheckpointed(t *testing.T) int {
	t.Helper()
	busy, walLog, checkpointed, err := walCheckpoint(
		t.Context(), f.ckDB, "NOOP",
	)
	require.NoError(t, err)
	require.Zero(t, busy)
	return walLog - checkpointed
}

// TestWALCheckpointNoopReportsFramesWithoutCopying validates the driver's
// NOOP mode against a real database: it returns (busy, log, checkpointed)
// and leaves the frames in the WAL.
func TestWALCheckpointNoopReportsFramesWithoutCopying(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 10)
	busy, walLog, checkpointed, err := walCheckpoint(
		t.Context(), f.ckDB, "NOOP",
	)
	require.NoError(t, err)
	require.Zero(t, busy)
	require.GreaterOrEqual(t, walLog, 10)
	require.Zero(t, checkpointed)
	// A second NOOP sees the same frames: nothing was copied.
	_, again, ckAgain, err := walCheckpoint(t.Context(), f.ckDB, "NOOP")
	require.NoError(t, err)
	require.Equal(t, walLog, again)
	require.Zero(t, ckAgain)

	_, walLog, checkpointed, err = walCheckpoint(
		t.Context(), f.ckDB, "PASSIVE",
	)
	require.NoError(t, err)
	require.Equal(t, walLog, checkpointed)
	require.Zero(t, f.uncheckpointed(t))
}

func TestLateWALTailAllowsTruncate(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name                       string
		busy, walLog, checkpointed int
		want                       bool
	}{
		{"drained", 0, 100, 100, true},
		{"below limit", 0, 100, 100 - maxLateWALFrames + 1, true},
		{"at limit", 0, 100, 100 - maxLateWALFrames, true},
		{"above limit", 0, 100, 100 - maxLateWALFrames - 1, false},
		{"busy", 1, 100, 100, false},
		{"unknown log", 0, -1, -1, false},
		{"unknown checkpointed", 0, 10, -1, false},
		{"checkpointed beyond log", 0, 10, 11, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(
				t,
				tc.want,
				lateWALTailAllowsTruncate(
					tc.busy, tc.walLog, tc.checkpointed, maxLateWALFrames,
				),
			)
		})
	}
}

// lateCommitTick runs the production tick logic with rows committed after the
// PASSIVE step and before the TRUNCATE step, the window the writer
// reservation does not cover.
func lateCommitTick(
	t *testing.T,
	f *lateCheckpointFixture,
	lateRows int,
) string {
	t.Helper()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	err := checkpointWALWith(
		t.Context(),
		logger,
		func(ctx context.Context, mode string) (int, int, int, error) {
			if mode == "TRUNCATE" {
				f.commit(t, lateRows)
				return truncateHoldingWriter(
					ctx, f.ckDB, f.writeDB, &lateTruncateGate{},
				)
			}
			return walCheckpoint(ctx, f.ckDB, mode)
		},
	)
	require.NoError(t, err)
	return logs.String()
}

func TestTruncateDefersWhenLateCommitExceedsLimit(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 4)
	logs := lateCommitTick(t, f, 2*maxLateWALFrames)
	require.Contains(t, logs, "will retry next tick")
	require.Greater(
		t, f.uncheckpointed(t), maxLateWALFrames,
		"late frames must be left in the WAL, not copied by TRUNCATE",
	)
	require.Positive(t, f.walSize(t), "WAL must not have been truncated")
}

func TestTruncateResetsWALWhenLateTailWithinLimit(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 4)
	logs := lateCommitTick(t, f, 2)
	require.NotContains(t, logs, "will retry next tick")
	require.Zero(t, f.walSize(t), "a small tail must still reset the WAL")
}

func TestTruncateHoldingWriterReleasesWriterConnection(t *testing.T) {
	t.Parallel()
	for _, rows := range []int{2, 2 * maxLateWALFrames} {
		f := newLateCheckpointFixture(t)
		f.commit(t, 4)
		_, _, _, err := walCheckpoint(t.Context(), f.ckDB, "PASSIVE")
		require.NoError(t, err)
		f.commit(t, rows)
		_, _, _, err = truncateHoldingWriter(
			t.Context(), f.ckDB, f.writeDB, &lateTruncateGate{},
		)
		require.NoError(t, err)
		// The sole write connection is free again. A leaked reservation
		// fails here at the deadline instead of hanging the package.
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		conn, err := f.writeDB.Conn(ctx)
		cancel()
		require.NoError(t, err, "writer reservation was not released")
		require.NoError(t, conn.Close())
	}
}

func TestLateTruncateGateLimit(t *testing.T) {
	t.Parallel()
	var g lateTruncateGate
	require.Equal(t, maxLateWALFrames, g.limit())
	g.record(true)
	require.Equal(t, maxLateWALFrames*lateWALGrowth, g.limit())
	for g.deferrals.Load() < maxTruncateDeferrals-1 {
		g.record(true)
	}
	require.Equal(t, maxLateWALFramesCeiling, g.limit())
	g.record(true)
	require.Equal(t, math.MaxInt, g.limit(),
		"the deferral bound must accept any tail")
	g.record(false)
	require.Equal(t, maxLateWALFrames, g.limit())
}

// TestTruncateResetsWALUnderPersistentLateCommits commits more than
// maxLateWALFrames frames between PASSIVE and the reservation on every tick,
// as a saturated writer does. The first attempt is deferred; the escalating
// limit must let a later one reset the WAL.
func TestTruncateResetsWALUnderPersistentLateCommits(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 4)
	var gate lateTruncateGate
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	const maxTicks = 8
	deferred := 0
	reset := false
	for range maxTicks {
		err := checkpointWALWith(
			t.Context(),
			logger,
			func(ctx context.Context, mode string) (int, int, int, error) {
				if mode == "TRUNCATE" {
					f.commit(t, 2*maxLateWALFrames)
					return truncateHoldingWriter(
						ctx, f.ckDB, f.writeDB, &gate,
					)
				}
				return walCheckpoint(ctx, f.ckDB, mode)
			},
		)
		require.NoError(t, err)
		if f.walSize(t) == 0 {
			reset = true
			break
		}
		deferred++
	}
	require.Positive(t, deferred, "the first attempt must honor the limit")
	require.True(t, reset, "WAL never reset under persistent late commits")
}

// TestTruncateResetsWALWhenEveryLateTailExceedsCeiling commits more than
// maxLateWALFramesCeiling frames between PASSIVE and the reservation on every
// tick, as an IndexerDB catch-up batch does. Escalation alone never reaches
// such a tail; the bounded deferral count must still let an attempt reset the
// WAL.
func TestTruncateResetsWALWhenEveryLateTailExceedsCeiling(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 4)
	var gate lateTruncateGate
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	deferred := 0
	reset := false
	for range maxTruncateDeferrals + 1 {
		err := checkpointWALWith(
			t.Context(),
			logger,
			func(ctx context.Context, mode string) (int, int, int, error) {
				if mode == "TRUNCATE" {
					f.commit(t, maxLateWALFramesCeiling+1)
					return truncateHoldingWriter(
						ctx, f.ckDB, f.writeDB, &gate,
					)
				}
				return walCheckpoint(ctx, f.ckDB, mode)
			},
		)
		require.NoError(t, err)
		if f.walSize(t) == 0 {
			reset = true
			break
		}
		deferred++
	}
	require.Equal(
		t, maxTruncateDeferrals, deferred,
		"attempts below the deferral bound must honor the ceiling",
	)
	require.True(t, reset, "WAL never reset under ceiling-sized late commits")
}

// TestTruncateKeepsDeferralsWhenReaderMakesTruncateBusy lets the attempt past
// maxTruncateDeferrals find a reader on the WAL, so its TRUNCATE is busy and
// the WAL is not reset. The next attempt must still accept a tail above
// maxLateWALFramesCeiling instead of restarting the escalation.
func TestTruncateKeepsDeferralsWhenReaderMakesTruncateBusy(t *testing.T) {
	t.Parallel()
	f := newLateCheckpointFixture(t)
	f.commit(t, 4)
	readDB, err := openMaintenanceDB(
		sqliteFileURI(filepath.Join(filepath.Dir(f.walPath), "metadata.sqlite")),
		checkpointBusyTimeout,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = readDB.Close() })
	var gate lateTruncateGate
	gate.deferrals.Store(maxTruncateDeferrals)
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	tick := func(withReader bool) {
		t.Helper()
		err := checkpointWALWith(
			t.Context(),
			logger,
			func(ctx context.Context, mode string) (int, int, int, error) {
				if mode != "TRUNCATE" {
					return walCheckpoint(ctx, f.ckDB, mode)
				}
				f.commit(t, maxLateWALFramesCeiling+1)
				if !withReader {
					return truncateHoldingWriter(
						ctx, f.ckDB, f.writeDB, &gate,
					)
				}
				tx, err := readDB.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer func() { _ = tx.Rollback() }()
				var n int
				require.NoError(t, tx.QueryRowContext(
					ctx, "SELECT count(*) FROM late_probe",
				).Scan(&n))
				return truncateHoldingWriter(ctx, f.ckDB, f.writeDB, &gate)
			},
		)
		require.NoError(t, err)
	}
	tick(true)
	require.Positive(t, f.walSize(t), "a reader on the WAL must make TRUNCATE busy")
	tick(false)
	require.Zero(
		t, f.walSize(t),
		"a busy TRUNCATE must not restart the deferral escalation",
	)
}

// TestLateTruncateGateLiftsLimitAfterCeilingAttempt pins the deferral bound
// to the first attempt past the one that reaches maxLateWALFramesCeiling, so
// a tail above the ceiling waits for one ceiling attempt and no more.
func TestLateTruncateGateLiftsLimitAfterCeilingAttempt(t *testing.T) {
	t.Parallel()
	var g lateTruncateGate
	g.deferrals.Store(3)
	require.Equal(t, maxLateWALFramesCeiling, g.limit())
	g.deferrals.Store(4)
	require.Equal(t, math.MaxInt, g.limit(),
		"the attempt after the ceiling attempt must accept any tail")
}
