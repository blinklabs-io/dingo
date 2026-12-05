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
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// newVacuumFixture opens a file-backed store whose database holds free pages
// left behind by a dropped table, plus a small table for concurrent writes.
func newVacuumFixture(
	t *testing.T,
) (dataDir string, writeDB, readDB *sql.DB) {
	t.Helper()
	dataDir = t.TempDir()
	store, writeDB, readDB, err := openSQLStore(
		Config{DataDir: dataDir},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	for _, statement := range []string{
		"CREATE TABLE vacuum_probe (payload BLOB)",
		"CREATE TABLE vacuum_writes (id INTEGER)",
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
INSERT INTO vacuum_probe SELECT zeroblob(8192) FROM n`,
		"DROP TABLE vacuum_probe",
	} {
		_, err = writeDB.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	require.Positive(
		t,
		pragmaInt(t, readDB, "freelist_count"),
		"dropping the table must free pages",
	)
	return dataDir, writeDB, readDB
}

func pragmaInt(t *testing.T, db *sql.DB, pragma string) int {
	t.Helper()
	var value int
	require.NoError(
		t,
		db.QueryRowContext(t.Context(), "PRAGMA "+pragma).Scan(&value),
	)
	return value
}

// A ledger write that arrives while VACUUM is due waits for the write pool.
// A VACUUM on any other connection takes SQLite's database-wide lock while
// the pool believes it is idle, and a writer then fails with SQLITE_BUSY
// after its busy_timeout instead of queueing.
func TestSQLiteVacuumRunsThroughWritePool(t *testing.T) {
	t.Parallel()
	dataDir, writeDB, readDB := newVacuumFixture(t)
	vacuum, _, err := sqliteVacuum(writeDB, 1)
	require.NoError(t, err)

	// A probe with no busy timeout reports any database-wide write lock
	// held by someone else the moment it is taken.
	probeDB, err := sql.Open(
		"sqlite",
		sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite"))+
			"?_pragma=busy_timeout(0)&_pragma=synchronous(OFF)",
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = probeDB.Close() })
	probe, err := probeDB.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = probe.Close() })
	writeLockHeld := func() bool {
		if _, err := probe.ExecContext(
			t.Context(),
			"BEGIN IMMEDIATE",
		); err != nil {
			return true
		}
		_, err := probe.ExecContext(t.Context(), "ROLLBACK")
		require.NoError(t, err)
		return false
	}

	held, err := writeDB.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = held.Close() })
	done := make(chan error, 1)
	go func() { done <- vacuum(context.Background()) }()

	// writeLockHeld opens a transaction, so no check may still be running
	// once the wait ends: one that is would hold the lock against the VACUUM
	// below and roll back after the test's context is gone.
	testutil.RequireNever(
		t,
		writeLockHeld,
		time.Second,
		2*time.Millisecond,
		"VACUUM took the database write lock while the write pool's only connection was in use",
	)
	require.Positive(t, pragmaInt(t, readDB, "freelist_count"))
	require.NoError(t, held.Close())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("VACUUM did not finish once the write pool was free")
	}
	require.Zero(t, pragmaInt(t, readDB, "freelist_count"))
	require.Equal(t, 2, pragmaInt(t, readDB, "auto_vacuum"))
}

type vacuumTestConnector struct {
	driver       driver.Driver
	dsn          string
	observeChunk func(context.Context)
}

func (c vacuumTestConnector) Driver() driver.Driver { return c.driver }

func (c vacuumTestConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return vacuumTestConnection{
		Conn:           conn,
		QueryerContext: conn.(driver.QueryerContext),
		exec:           conn.(driver.ExecerContext),
		observeChunk:   c.observeChunk,
	}, nil
}

type vacuumTestConnection struct {
	driver.Conn
	driver.QueryerContext
	exec         driver.ExecerContext
	observeChunk func(context.Context)
}

func (c vacuumTestConnection) ExecContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Result, error) {
	result, err := c.exec.ExecContext(ctx, query, args)
	if err == nil && strings.HasPrefix(query, "PRAGMA incremental_vacuum(") {
		c.observeChunk(ctx)
	}
	return result, err
}

// observeVacuumWriter pauses successful incremental vacuums in the actual
// SQLite connection, while database/sql still holds that connection.
func observeVacuumWriter(
	t *testing.T,
	writeDB *sql.DB,
	dataDir string,
	pauses int64,
) (*sql.DB, <-chan chan struct{}, *atomic.Int64) {
	t.Helper()
	var chunks atomic.Int64
	reached := make(chan chan struct{}, pauses)
	db := sql.OpenDB(vacuumTestConnector{
		driver: writeDB.Driver(),
		dsn: sqliteFileURI(filepath.Join(dataDir, "metadata.sqlite")) +
			"?_txlock=immediate" + sqliteCommonPragmas + sqliteWritePragmas,
		observeChunk: func(ctx context.Context) {
			if chunks.Add(1) > pauses {
				return
			}
			resume := make(chan struct{})
			reached <- resume
			select {
			case <-resume:
			case <-ctx.Done():
			}
		},
	})
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db, reached, &chunks
}

// queueBetweenVacuumSteps waits until the pool has queued the writer behind
// the vacuum's connection. Releasing that connection must admit the writer
// before the next incremental chunk runs.
func queueBetweenVacuumSteps(
	t *testing.T,
	db *sql.DB,
	resume chan struct{},
	write func(context.Context, *sql.Conn) error,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	before := db.Stats().WaitCount
	done := make(chan error, 1)
	go func() {
		conn, err := db.Conn(ctx)
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		done <- write(ctx, conn)
	}()
	require.Eventually(t, func() bool {
		return db.Stats().WaitCount > before
	}, testutil.AsyncWait, time.Millisecond, "writer must queue behind the vacuum")
	close(resume)
	require.NoError(t, testutil.RequireReceive(t, done, testutil.AsyncWait, "queued SQLite writer"))
}

// Between incremental steps the write connection is back in the pool, so a
// queued ledger write completes before the reclaim does.
func TestSQLiteVacuumYieldsWritePoolBetweenChunks(t *testing.T) {
	t.Parallel()
	dataDir, writeDB, readDB := newVacuumFixture(t)
	// Convert first so the loop under test is the incremental one.
	require.NoError(t, vacuumWith(t.Context(), writeDB, 1<<20))
	_, err := writeDB.ExecContext(
		t.Context(),
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100)
INSERT INTO vacuum_writes SELECT zeroblob(8192) FROM n`,
	)
	require.NoError(t, err)
	_, err = writeDB.ExecContext(t.Context(), "DELETE FROM vacuum_writes")
	require.NoError(t, err)
	require.Positive(t, pragmaInt(t, readDB, "freelist_count"))

	const writers = 3
	observed, reached, chunks := observeVacuumWriter(t, writeDB, dataDir, writers)
	done := make(chan error, 1)
	go func() { done <- vacuumWith(t.Context(), observed, 16) }()
	for i := range writers {
		resume := testutil.RequireReceive(t, reached, testutil.AsyncWait, "incremental vacuum")
		queueBetweenVacuumSteps(t, observed, resume, func(ctx context.Context, conn *sql.Conn) error {
			_, err := conn.ExecContext(ctx, "INSERT INTO vacuum_writes VALUES (?)", i+1)
			return err
		})
	}
	require.NoError(t, testutil.RequireReceive(t, done, testutil.AsyncWait, "finished vacuum"))
	require.Greater(t, chunks.Load(), int64(writers), "reclaim must proceed in several steps")
	require.Zero(t, pragmaInt(t, readDB, "freelist_count"))
}

func TestSQLiteVacuumStopsWhenWritesReplenishFreelist(t *testing.T) {
	t.Parallel()
	dataDir, writeDB, readDB := newVacuumFixture(t)
	require.NoError(t, vacuumWith(t.Context(), writeDB, 1<<20))
	for _, statement := range []string{
		"CREATE TABLE vacuum_replenish (payload BLOB)",
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
INSERT INTO vacuum_replenish SELECT zeroblob(8192) FROM n`,
		"DELETE FROM vacuum_replenish",
	} {
		_, err := writeDB.ExecContext(t.Context(), statement)
		require.NoError(t, err)
	}
	free := pragmaInt(t, readDB, "freelist_count")
	require.Positive(t, free)

	observed, reached, chunks := observeVacuumWriter(t, writeDB, dataDir, 1)
	done := make(chan error, 1)
	go func() { done <- vacuumWith(t.Context(), observed, free) }()
	resume := testutil.RequireReceive(t, reached, testutil.AsyncWait, "incremental vacuum")
	queueBetweenVacuumSteps(t, observed, resume, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(
			ctx,
			fmt.Sprintf(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d)
INSERT INTO vacuum_replenish SELECT zeroblob(8192) FROM n`, free+1),
		)
		if err != nil {
			return err
		}
		_, err = conn.ExecContext(ctx, "DELETE FROM vacuum_replenish")
		return err
	})
	err := testutil.RequireReceive(t, done, testutil.AsyncWait, "stalled vacuum")
	require.ErrorContains(t, err, "incremental vacuum made no progress")
	require.GreaterOrEqual(t, pragmaInt(t, readDB, "freelist_count"), free)
	require.EqualValues(t, 1, chunks.Load())
}

// TestSQLiteWriterAllowsSorterThreads checks the effective threads pragma on a
// live writer connection: the deferred index rebuild needs helper threads.
func TestSQLiteWriterAllowsSorterThreads(t *testing.T) {
	t.Parallel()
	store, writeDB, _, err := openSQLStore(
		Config{DataDir: t.TempDir()},
		metadata.ProviderDependencies{},
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	require.Equal(t, 4, pragmaInt(t, writeDB, "threads"))
}
