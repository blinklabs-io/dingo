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
	"database/sql"
	"database/sql/driver"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const lockRecorderDriverName = "dingo-mysql-lock-recorder"

// lockRecorded maps a recorder connection name to the GET_LOCK name it saw.
var lockRecorded sync.Map

func init() {
	sql.Register(lockRecorderDriverName, lockRecorderDriver{})
}

type lockRecorderDriver struct{}

func (lockRecorderDriver) Open(name string) (driver.Conn, error) {
	return lockRecorderConn{name: name}, nil
}

type lockRecorderConn struct{ name string }

func (lockRecorderConn) Prepare(string) (driver.Stmt, error) {
	return nil, driver.ErrSkip
}
func (lockRecorderConn) Close() error              { return nil }
func (lockRecorderConn) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }

func (c lockRecorderConn) QueryContext(
	_ context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	if query == "SELECT GET_LOCK(?, ?)" {
		lockRecorded.Store(c.name, args[0].Value.(string))
	}
	return &lockRecorderRows{}, nil
}

type lockRecorderRows struct{ done bool }

func (*lockRecorderRows) Columns() []string { return []string{"r"} }
func (*lockRecorderRows) Close() error      { return nil }
func (r *lockRecorderRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(1)
	return nil
}

// acquiredLockName acquires the migration lock the provider would use for
// dsn and returns the GET_LOCK name sent to the server.
func acquiredLockName(t *testing.T, dsn string) string {
	t.Helper()
	locker, err := mysqlMigrationLocker(dsn)
	require.NoError(t, err)
	db, err := sql.Open(lockRecorderDriverName, t.Name()+"/"+dsn)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	release, err := locker.Acquire(context.Background(), conn)
	require.NoError(t, err)
	require.NoError(t, release())
	name, ok := lockRecorded.Load(t.Name() + "/" + dsn)
	require.True(t, ok, "GET_LOCK was not issued")
	return name.(string)
}

func TestMigrationLockNameIsScopedToDatabase(t *testing.T) {
	t.Parallel()
	a1 := acquiredLockName(t, "u:p@tcp(h:3306)/db_a")
	a2 := acquiredLockName(t, "other:x@tcp(h2:3307)/db_a")
	b := acquiredLockName(t, "u:p@tcp(h:3306)/db_b")
	require.Equal(t, a1, a2, "same database must share one lock")
	require.NotEqual(t, a1, b, "different databases must not share a lock")
	// MySQL rejects lock names longer than 64 characters.
	require.LessOrEqual(t, len(a1), 64)
}
