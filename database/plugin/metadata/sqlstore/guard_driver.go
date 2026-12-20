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
	"fmt"
	"sync/atomic"

	"github.com/XSAM/otelsql"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
)

// OpenGuardedDB opens a database whose every statement is vetted by guard
// before a connection prepares or runs it. With a nil guard it is OpenDB.
func OpenGuardedDB(
	driverName, dataSourceName, systemName string,
	tracingEnabled bool,
	guard metadata.StatementGuard,
) (*sql.DB, error) {
	return OpenRetirableDB(
		driverName, dataSourceName, systemName, tracingEnabled, guard, nil,
	)
}

// ConnEpoch retires a pool's connections in bulk. Advance marks every
// connection the pool has opened so far as retired: database/sql closes each
// one when it is next returned to the pool or checked out of it, instead of
// reusing it, and one that has never run a statement is refused at its first.
// Connections in use keep working until they are returned.
type ConnEpoch struct {
	current atomic.Uint64
}

// Advance retires every connection opened before this call. A nil epoch
// retires nothing.
func (e *ConnEpoch) Advance() {
	if e != nil {
		e.current.Add(1)
	}
}

// OpenRetirableDB is OpenGuardedDB for a pool whose connections epoch can
// retire. With a nil guard and a nil epoch it is OpenDB.
func OpenRetirableDB(
	driverName, dataSourceName, systemName string,
	tracingEnabled bool,
	guard metadata.StatementGuard,
	epoch *ConnEpoch,
) (*sql.DB, error) {
	if guard == nil && epoch == nil {
		return OpenDB(driverName, dataSourceName, systemName, tracingEnabled)
	}
	probe, err := sql.Open(driverName, dataSourceName)
	if err != nil {
		return nil, err
	}
	drv := probe.Driver()
	if err := probe.Close(); err != nil {
		return nil, err
	}
	var inner driver.Connector = dsnConnector{drv: drv, dsn: dataSourceName}
	if dc, ok := drv.(driver.DriverContext); ok {
		inner, err = dc.OpenConnector(dataSourceName)
		if err != nil {
			return nil, fmt.Errorf("open connector: %w", err)
		}
	}
	connector := guardConnector{inner: inner, guard: guard, epoch: epoch}
	if guard == nil && tracingEnabled {
		// A guarded pool has never been traced; an unguarded one keeps the
		// tracing OpenDB would give it.
		return otelsql.OpenDB(connector, otelOptions(systemName)...), nil
	}
	return sql.OpenDB(connector), nil
}

type dsnConnector struct {
	drv driver.Driver
	dsn string
}

func (c dsnConnector) Connect(context.Context) (driver.Conn, error) {
	return c.drv.Open(c.dsn)
}

func (c dsnConnector) Driver() driver.Driver { return c.drv }

// guardConnector wraps every connection in a guardConn. guard and epoch are
// each optional.
type guardConnector struct {
	inner driver.Connector
	guard metadata.StatementGuard
	epoch *ConnEpoch
}

func (c guardConnector) Connect(ctx context.Context) (driver.Conn, error) {
	// Read the epoch before connecting: an Advance racing the connect then
	// retires this connection rather than missing it.
	var opened uint64
	if c.epoch != nil {
		opened = c.epoch.current.Load()
	}
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &guardConn{Conn: conn, guard: c.guard, epoch: c.epoch, opened: opened}, nil
}

func (c guardConnector) Driver() driver.Driver { return c.inner.Driver() }

// guardConn vets statement text on every path a statement can take to the
// driver: prepare, and the direct query and exec shortcuts. It also reports
// itself invalid once its epoch has advanced past the one it opened in.
type guardConn struct {
	driver.Conn
	guard  metadata.StatementGuard
	epoch  *ConnEpoch
	opened uint64
	// used is set by the first statement or transaction. database/sql runs
	// neither IsValid nor ResetSession when it hands out a connection that
	// has never been used: a freshly opened one goes straight to its caller,
	// to a waiting caller, or to the idle list and from there to a later
	// caller. A connection opened across an Advance may have loaded the old
	// statistics during its open pragmas, so the epoch is checked again at
	// first use. database/sql serializes calls on one driver.Conn, so this
	// needs no lock.
	used bool
}

// begin refuses the first statement on a retired connection with
// driver.ErrBadConn, which makes database/sql close it and retry on another.
// Nothing has run on the connection, so the retry cannot repeat work.
func (c *guardConn) begin() error {
	if c.used {
		return nil
	}
	c.used = true
	if c.retired() {
		return driver.ErrBadConn
	}
	return nil
}

func (c *guardConn) checkStatement(query string) error {
	if c.guard == nil {
		return nil
	}
	return c.guard.CheckStatement(query)
}

func (c *guardConn) retired() bool {
	return c.epoch != nil && c.epoch.current.Load() != c.opened
}

func (c *guardConn) PrepareContext(
	ctx context.Context,
	query string,
) (driver.Stmt, error) {
	if err := c.checkStatement(query); err != nil {
		return nil, err
	}
	if err := c.begin(); err != nil {
		return nil, err
	}
	if p, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return p.PrepareContext(ctx, query)
	}
	return c.Conn.Prepare(query)
}

func (c *guardConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *guardConn) QueryContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Rows, error) {
	if err := c.checkStatement(query); err != nil {
		return nil, err
	}
	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	if err := c.begin(); err != nil {
		return nil, err
	}
	return q.QueryContext(ctx, query, args)
}

func (c *guardConn) ExecContext(
	ctx context.Context,
	query string,
	args []driver.NamedValue,
) (driver.Result, error) {
	if err := c.checkStatement(query); err != nil {
		return nil, err
	}
	e, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	if err := c.begin(); err != nil {
		return nil, err
	}
	return e.ExecContext(ctx, query, args)
}

func (c *guardConn) BeginTx(
	ctx context.Context,
	opts driver.TxOptions,
) (driver.Tx, error) {
	if err := c.begin(); err != nil {
		return nil, err
	}
	if b, ok := c.Conn.(driver.ConnBeginTx); ok {
		return b.BeginTx(ctx, opts)
	}
	return c.Conn.Begin() //nolint:staticcheck
}

func (c *guardConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *guardConn) ResetSession(ctx context.Context) error {
	if c.retired() {
		return driver.ErrBadConn
	}
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *guardConn) IsValid() bool {
	if c.retired() {
		return false
	}
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func (c *guardConn) CheckNamedValue(nv *driver.NamedValue) error {
	if n, ok := c.Conn.(driver.NamedValueChecker); ok {
		return n.CheckNamedValue(nv)
	}
	return driver.ErrSkip
}
