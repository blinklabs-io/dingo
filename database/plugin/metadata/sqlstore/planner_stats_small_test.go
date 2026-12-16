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
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	sqliteDriver "modernc.org/sqlite"
)

type nativeAnalyzeWriterProbe struct {
	*sql.Conn
	other     *sql.DB
	attempted bool
	blocked   error
}

func (p *nativeAnalyzeWriterProbe) ExecContext(
	ctx context.Context,
	query string,
	args ...any,
) (sql.Result, error) {
	if query == "ANALYZE main" {
		p.attempted = true
		_, p.blocked = p.other.ExecContext(
			ctx,
			"INSERT INTO native_guard_probe VALUES(2,zeroblob(8*1024*1024))",
		)
		if p.blocked == nil {
			return nil, fmt.Errorf(
				"native analysis began without owning the SQLite writer",
			)
		}
	}
	return p.Conn.ExecContext(ctx, query, args...)
}

func TestSmallNativeAnalyzeLocksWriterBeforeBoundedScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	name := filepath.Join(t.TempDir(), "metadata.sqlite")
	db, err := sql.Open("sqlite", name)
	require.NoError(t, err)
	defer db.Close()
	_, err = db.ExecContext(
		ctx,
		"PRAGMA journal_mode=WAL;CREATE TABLE native_guard_probe(k INTEGER,payload BLOB);INSERT INTO native_guard_probe VALUES(1,NULL);ANALYZE",
	)
	require.NoError(t, err)
	other, err := sql.Open("sqlite", name+"?_pragma=busy_timeout(0)")
	require.NoError(t, err)
	defer other.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	probe := &nativeAnalyzeWriterProbe{Conn: conn, other: other}
	supported, err := SQLiteDialect().OptimizePlannerStats(ctx, probe)
	require.NoError(t, err)
	require.True(t, supported)
	require.True(t, probe.attempted)
	var busy *sqliteDriver.Error
	require.ErrorAs(t, probe.blocked, &busy)
	require.Equal(
		t,
		5,
		busy.Code()&0xff,
		"the writer lock must exclude another connection before native analysis",
	)
}

func TestSmallNativeAnalyzeLeavesAttachedDatabasesUntouched(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(
		ctx,
		`CREATE TABLE primary_probe(k INTEGER);INSERT INTO primary_probe VALUES(1);ATTACH ':memory:' AS other;CREATE TABLE other.large_probe(payload BLOB);INSERT INTO other.large_probe VALUES(zeroblob(8*1024*1024));`,
	)
	require.NoError(t, err)
	supported, err := SQLiteDialect().OptimizePlannerStats(ctx, conn)
	require.NoError(t, err)
	require.True(t, supported)
	var present int
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM other.sqlite_schema WHERE name='sqlite_stat1'").
			Scan(&present),
	)
	require.Zero(
		t,
		present,
		"a main-database byte bound cannot permit analysis of an attached database",
	)
	var count string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE tbl='primary_probe'").
			Scan(&count),
	)
	require.Equal(t, "1", count)
}
