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

package migrations

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const userTablesFakeDriverName = "dingo-user-tables-fake"

var (
	userTablesFakeMu     sync.Mutex
	userTablesFakeTables = map[string][]string{}
)

func init() {
	sql.Register(userTablesFakeDriverName, userTablesFakeDriver{})
}

type userTablesFakeDriver struct{}

func (userTablesFakeDriver) Open(name string) (driver.Conn, error) {
	return userTablesFakeConn{name: name}, nil
}

type userTablesFakeConn struct{ name string }

func (userTablesFakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, driver.ErrSkip
}
func (userTablesFakeConn) Close() error              { return nil }
func (userTablesFakeConn) Begin() (driver.Tx, error) { return nil, driver.ErrSkip }

// QueryContext answers the information_schema.tables existence probe against
// the tables the test declared, excluding the names bound as arguments, as a
// MySQL server would for a NOT IN list.
func (c userTablesFakeConn) QueryContext(
	_ context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	if !strings.Contains(query, "information_schema.tables") {
		return nil, driver.ErrSkip
	}
	excluded := make([]string, 0, len(args))
	for _, arg := range args {
		excluded = append(excluded, arg.Value.(string))
	}
	userTablesFakeMu.Lock()
	defer userTablesFakeMu.Unlock()
	for _, table := range userTablesFakeTables[c.name] {
		if !slices.Contains(excluded, table) {
			return &userTablesFakeRows{}, nil
		}
	}
	return &userTablesFakeRows{done: true}, nil
}

type userTablesFakeRows struct{ done bool }

func (*userTablesFakeRows) Columns() []string { return []string{"found"} }
func (*userTablesFakeRows) Close() error      { return nil }
func (r *userTablesFakeRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	dest[0] = int64(1)
	return nil
}

func mysqlHasUserTables(t *testing.T, tables ...string) bool {
	t.Helper()
	name := t.Name()
	userTablesFakeMu.Lock()
	userTablesFakeTables[name] = tables
	userTablesFakeMu.Unlock()
	db, err := sql.Open(userTablesFakeDriverName, name)
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	defer conn.Close()
	runner := &Runner{Dialect: "mysql"}
	found, err := runner.hasUserTables(context.Background(), conn)
	require.NoError(t, err)
	return found
}

// The MySQL migration locker creates LockTableName before the runner inspects
// the database, so a fresh database must not read as a legacy one.
func TestMySQLHasUserTablesIgnoresMigrationLockTable(t *testing.T) {
	t.Parallel()
	require.False(t, mysqlHasUserTables(t, LockTableName))
	require.False(
		t,
		mysqlHasUserTables(t, LockTableName, "schema_migrations"),
	)
	require.True(t, mysqlHasUserTables(t, LockTableName, "account"))
}
