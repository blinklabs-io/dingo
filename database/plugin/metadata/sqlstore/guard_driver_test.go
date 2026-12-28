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

package sqlstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

var errGuarded = errors.New("guarded statement")

// refusingGuard refuses any statement containing needle and records every
// statement it was shown.
type refusingGuard struct {
	needle string
	mu     sync.Mutex
	seen   []string
}

func (g *refusingGuard) CheckStatement(query string) error {
	g.mu.Lock()
	g.seen = append(g.seen, query)
	g.mu.Unlock()
	if strings.Contains(query, g.needle) {
		return errGuarded
	}
	return nil
}

var guardDBSequence atomic.Int64

func TestGuardedDBVetsEveryStatementPath(t *testing.T) {
	t.Parallel()
	guard := &refusingGuard{needle: "forbidden"}
	dsn := fmt.Sprintf(
		"file:guard_driver_%d?mode=memory&cache=shared",
		guardDBSequence.Add(1),
	)
	db, err := OpenGuardedDB("sqlite", dsn, "sqlite", false, guard)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := context.Background()

	_, err = db.ExecContext(ctx, "CREATE TABLE allowed (id INTEGER)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "CREATE TABLE forbidden (id INTEGER)")
	require.ErrorIs(t, err, errGuarded, "exec")

	_, err = db.QueryContext(ctx, "SELECT id FROM forbidden")
	require.ErrorIs(t, err, errGuarded, "query")

	_, err = db.PrepareContext(ctx, "SELECT id FROM forbidden")
	require.ErrorIs(t, err, errGuarded, "prepare")

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = tx.PrepareContext(ctx, "SELECT id FROM forbidden")
	require.ErrorIs(t, err, errGuarded, "prepare in a transaction")
	_, err = tx.ExecContext(ctx, "DELETE FROM forbidden")
	require.ErrorIs(t, err, errGuarded, "exec in a transaction")
	require.NoError(t, tx.Rollback())

	stmt, err := db.PrepareContext(ctx, "INSERT INTO allowed (id) VALUES (?)")
	require.NoError(t, err)
	_, err = stmt.ExecContext(ctx, 7)
	require.NoError(t, err, "an allowed statement still runs, with arguments")
	require.NoError(t, stmt.Close())
	var id int
	require.NoError(
		t,
		db.QueryRowContext(ctx, "SELECT id FROM allowed").Scan(&id),
	)
	require.Equal(t, 7, id)
}

func TestOpenGuardedDBWithoutAGuardIsPlain(t *testing.T) {
	t.Parallel()
	dsn := fmt.Sprintf(
		"file:guard_driver_%d?mode=memory&cache=shared",
		guardDBSequence.Add(1),
	)
	db, err := OpenGuardedDB("sqlite", dsn, "sqlite", false, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	_, err = db.Exec("CREATE TABLE forbidden (id INTEGER)")
	require.NoError(t, err)
}

// stallingDriver opens SQLite connections, stalling the first open after the
// connection exists until release is closed.
type stallingDriver struct {
	inner   driver.Driver
	opened  chan struct{}
	release chan struct{}
	opens   atomic.Int64
}

func (d *stallingDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.inner.Open(dsn)
	if err != nil {
		return nil, err
	}
	if d.opens.Add(1) == 1 {
		close(d.opened)
		<-d.release
	}
	return conn, nil
}

var stallingDriverSequence atomic.Int64

func TestRetirableDBRefusesConnectionOpenedAcrossAdvance(t *testing.T) {
	t.Parallel()
	probe, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	drv := &stallingDriver{
		inner:   probe.Driver(),
		opened:  make(chan struct{}),
		release: make(chan struct{}),
	}
	require.NoError(t, probe.Close())
	name := fmt.Sprintf("sqlite_stalling_%d", stallingDriverSequence.Add(1))
	sql.Register(name, drv)

	epoch := &ConnEpoch{}
	dsn := "file:" + filepath.Join(t.TempDir(), "retire.sqlite")
	db, err := OpenRetirableDB(name, dsn, "sqlite", false, nil, epoch)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	// The first connection has opened, and so may have loaded statistics,
	// when the epoch advances; database/sql then hands it to this query
	// without calling IsValid or ResetSession.
	done := make(chan error, 1)
	go func() {
		var one int
		done <- db.QueryRowContext(context.Background(), "SELECT 1").Scan(&one)
	}()
	<-drv.opened
	epoch.Advance()
	close(drv.release)
	require.NoError(t, <-done)
	require.Equal(
		t, int64(2), drv.opens.Load(),
		"the query must run on a connection opened after the advance",
	)
}
