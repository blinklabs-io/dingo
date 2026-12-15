//go:build dingo_extra_plugins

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

package mysql

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

const lockFakeDriverName = "dingo-mysql-lock-fake"

// lockFakeServer simulates the pieces of a MySQL server the migration locker
// touches: per-database secret tables with INSERT IGNORE semantics, users
// without the CREATE privilege, and the GET_LOCK names taken, keyed by
// connection name.
type lockFakeServer struct {
	mu      sync.Mutex
	tables  map[string]bool   // database -> lock table exists
	noDDL   map[string]bool   // database -> user lacks CREATE
	secrets map[string]string // database -> stored secret
	locks   map[string]string // connection name -> GET_LOCK name
}

var lockFake = &lockFakeServer{
	tables:  map[string]bool{},
	noDDL:   map[string]bool{},
	secrets: map[string]string{},
	locks:   map[string]string{},
}

func init() {
	sql.Register(lockFakeDriverName, lockFakeDriver{})
}

type lockFakeDriver struct{}

// Open treats the connection name as "<test>|<database>"; two names sharing a
// test and database are the same schema, as on one server.
func (lockFakeDriver) Open(name string) (driver.Conn, error) {
	return lockFakeConn{name: name}, nil
}

type lockFakeConn struct{ name string }

func (lockFakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, driver.ErrSkip
}
func (lockFakeConn) Close() error              { return nil }
func (lockFakeConn) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }

func (c lockFakeConn) ExecContext(
	_ context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Result, error) {
	lockFake.mu.Lock()
	defer lockFake.mu.Unlock()
	switch {
	case strings.HasPrefix(query, "CREATE TABLE"):
		// MySQL checks CREATE even when IF NOT EXISTS makes it a no-op.
		if lockFake.noDDL[c.name] {
			return nil, &mysqldriver.MySQLError{
				Number:  1142,
				Message: "CREATE command denied",
			}
		}
		lockFake.tables[c.name] = true
	case strings.HasPrefix(query, "INSERT IGNORE INTO dingo_migration_lock"):
		if !lockFake.tables[c.name] {
			return nil, &mysqldriver.MySQLError{Number: 1146}
		}
		if _, ok := lockFake.secrets[c.name]; !ok {
			lockFake.secrets[c.name] = args[0].Value.(string)
		}
	}
	return driver.RowsAffected(0), nil
}

func (c lockFakeConn) QueryContext(
	_ context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	lockFake.mu.Lock()
	defer lockFake.mu.Unlock()
	switch query {
	case migrationLockSelect:
		if !lockFake.tables[c.name] {
			return nil, &mysqldriver.MySQLError{
				Number:  1146,
				Message: "Table doesn't exist",
			}
		}
		secret, ok := lockFake.secrets[c.name]
		return &lockFakeRows{col: "secret", val: secret, done: !ok}, nil
	case "SELECT GET_LOCK(?, ?)":
		lockFake.locks[c.name] = args[0].Value.(string)
		return &lockFakeRows{col: "r", val: int64(1)}, nil
	}
	return &lockFakeRows{col: "r", val: int64(1)}, nil
}

type lockFakeRows struct {
	col  string
	val  driver.Value
	done bool
}

func (r *lockFakeRows) Columns() []string { return []string{r.col} }
func (*lockFakeRows) Close() error        { return nil }
func (r *lockFakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = r.val
	return nil
}

// acquiredLockName acquires the migration lock on the fake schema identified
// by schema and returns the GET_LOCK name sent to the server.
func acquiredLockName(t *testing.T, schema string) string {
	t.Helper()
	name := t.Name() + "|" + schema
	db, err := sql.Open(lockFakeDriverName, name)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	release, err := mysqlMigrationLocker().Acquire(context.Background(), conn)
	require.NoError(t, err)
	require.NoError(t, release())
	lockFake.mu.Lock()
	defer lockFake.mu.Unlock()
	lock, ok := lockFake.locks[name]
	require.True(t, ok, "GET_LOCK was not issued")
	return lock
}

// publicLockName is the lock name an outsider can compute from the database
// name alone, as the unfixed derivation produced.
func publicLockName(dbName string) string {
	digest := sha256.Sum256([]byte(dbName))
	return fmt.Sprintf(
		"dingo-metadata-%d",
		int64(binary.BigEndian.Uint64(digest[:8])), //nolint:gosec // test mirror of a wraparound key
	)
}

func TestMigrationLockNameIsNotComputableFromDatabaseName(t *testing.T) {
	t.Parallel()
	first := acquiredLockName(t, "dingo")
	require.NotEqual(t, publicLockName("dingo"), first)
	// MySQL rejects lock names longer than 64 characters.
	require.LessOrEqual(t, len(first), 64)
	// Re-acquiring in the same database reuses the stored secret.
	require.Equal(t, first, acquiredLockName(t, "dingo"))
	// Another database gets its own lock.
	require.NotEqual(t, first, acquiredLockName(t, "other"))
}

// A database migrated by a privileged user stays startable by a user holding
// only table and data privileges: MySQL demands CREATE even for CREATE TABLE
// IF NOT EXISTS, so the locker must not issue DDL for a table already present.
func TestMigrationLockSkipsDDLWhenTableExists(t *testing.T) {
	t.Parallel()
	const stored = "0123456789abcdef0123456789abcdef" +
		"0123456789abcdef0123456789abcdef"
	withRow := t.Name() + "|withrow"
	emptyTable := t.Name() + "|empty"
	lockFake.mu.Lock()
	lockFake.tables[withRow] = true
	lockFake.secrets[withRow] = stored
	lockFake.noDDL[withRow] = true
	lockFake.tables[emptyTable] = true
	lockFake.noDDL[emptyTable] = true
	lockFake.mu.Unlock()

	digest := sha256.Sum256([]byte(stored))
	want := fmt.Sprintf(
		"dingo-metadata-%d",
		int64(binary.BigEndian.Uint64(digest[:8])), //nolint:gosec // test mirror of a wraparound key
	)
	require.Equal(t, want, acquiredLockName(t, "withrow"))
	require.NotEmpty(t, acquiredLockName(t, "empty"))
}

// The lock table holds a row once any store has started, so restore and reset
// must not read it as a live database's data.
func TestRefuseIfTargetHasDataIgnoresMigrationLockTable(t *testing.T) {
	t.Parallel()
	db, err := sql.Open(lockFakeDriverName, t.Name()+"|dingo")
	require.NoError(t, err)
	defer db.Close()
	// The fake reports a row for every EXISTS probe, so only a table the
	// check skips can pass.
	require.NoError(
		t,
		refuseIfTargetHasData(
			context.Background(), db, "dingo",
			[]string{"schema_migrations", migrations.LockTableName},
		),
	)
	require.ErrorContains(
		t,
		refuseIfTargetHasData(
			context.Background(), db, "dingo", []string{"account"},
		),
		"already contains data",
	)
}
