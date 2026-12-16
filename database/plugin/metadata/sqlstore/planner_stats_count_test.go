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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type rejectExactAnalyze struct{ *sql.Conn }

func (c rejectExactAnalyze) ExecContext(
	ctx context.Context,
	query string,
	args ...any,
) (sql.Result, error) {
	if strings.HasPrefix(query, "ANALYZE") {
		rows, err := c.Conn.QueryContext(ctx, "EXPLAIN "+query, args...)
		if err != nil {
			return nil, err
		}
		exact := false
		for rows.Next() {
			var address, p1, p2, p3, p5 int
			var opcode string
			var p4, comment any
			if err = rows.Scan(&address, &opcode, &p1, &p2, &p3, &p4, &p5, &comment); err != nil {
				rows.Close()
				return nil, err
			}
			if opcode == "Count" && p3 == 0 {
				exact = true
			}
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if exact {
			return nil, fmt.Errorf(
				"ANALYZE would traverse an entire persisted B-tree",
			)
		}
	}
	return c.Conn.ExecContext(ctx, query, args...)
}

func TestBoundedAnalyzeAvoidsExactPersistedCounts(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_indexed(id INTEGER PRIMARY KEY,k INTEGER); CREATE INDEX bounded_k ON bounded_indexed(k); CREATE TABLE bounded_unindexed(id INTEGER PRIMARY KEY); CREATE TABLE bounded_large(payload BLOB); INSERT INTO bounded_large VALUES(zeroblob(8*1024*1024)); WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000) INSERT INTO bounded_indexed SELECT x,x%4 FROM n; INSERT INTO bounded_unindexed SELECT id FROM bounded_indexed;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, sqliteBoundedAnalyze(ctx, rejectExactAnalyze{conn}))
	var stat string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_k'").
			Scan(&stat),
	)
	var count, average int
	_, err = fmt.Sscan(stat, &count, &average)
	require.NoError(t, err)
	require.InDelta(t, 10000, count, 3000)
	require.InDelta(t, 2500, average, 750)
}

func TestBoundedAnalyzeEstimatesRepeatedNoncategoricalKeys(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_pools(id INTEGER PRIMARY KEY,pool INTEGER); CREATE INDEX bounded_pool ON bounded_pools(pool); WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<100000) INSERT INTO bounded_pools SELECT x,x%3000 FROM n;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, sqliteSampledAnalyze(ctx, conn, "", 1000))
	var stat string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_pool'").
			Scan(&stat),
	)
	var count, average int
	_, err = fmt.Sscan(stat, &count, &average)
	require.NoError(t, err)
	require.InDelta(t, 100000, count, 30000)
	require.InDelta(
		t,
		34,
		average,
		12,
		"a repeated pool key must not look unique: %s",
		stat,
	)
}

func TestBoundedAnalyzeEstimatesRepeatedHighCardinalityKeys(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_owners(id INTEGER PRIMARY KEY,owner INTEGER); CREATE INDEX bounded_owner ON bounded_owners(owner); WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<30000) INSERT INTO bounded_owners SELECT x,x%10000 FROM n;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "PRAGMA analysis_limit=10")
	require.NoError(t, err)
	require.NoError(t, sqliteSampledAnalyze(ctx, conn, "", 10))
	var stat string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_owner'").
			Scan(&stat),
	)
	var count, average int
	_, err = fmt.Sscan(stat, &count, &average)
	require.NoError(t, err)
	require.InDelta(t, 30000, count, 9000)
	require.Equal(t, 3, average)
}

func TestBoundedAnalyzeDoesNotCountSkippedRowids(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_sparse(id INTEGER PRIMARY KEY,k INTEGER); CREATE INDEX bounded_sparse_k ON bounded_sparse(k); WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<300) INSERT INTO bounded_sparse SELECT x*1000000,x%3 FROM n;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, sqliteSampledAnalyze(ctx, conn, "", 1000))
	var stat string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_sparse_k'").
			Scan(&stat),
	)
	require.Equal(t, "300 100", stat)
}

func TestBoundedAnalyzeIncludesPartialIndexMissedBySample(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_rare(id INTEGER PRIMARY KEY,k INTEGER,active INTEGER); CREATE INDEX bounded_rare_k ON bounded_rare(k) WHERE active=1; WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000) INSERT INTO bounded_rare SELECT x,x,x=10000 FROM n;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	_, err = conn.ExecContext(ctx, "PRAGMA analysis_limit=1")
	require.NoError(t, err)
	require.NoError(t, sqliteSampledAnalyze(ctx, conn, "", 1))
	var stat string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_rare_k'").
			Scan(&stat),
	)
	require.Equal(t, "1 1", stat)
}

func TestPlannerCatchUpDoesNotRescaleUnchangedSparseTable(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE bounded_sparse_growth(id INTEGER PRIMARY KEY,k INTEGER); CREATE INDEX bounded_sparse_growth_k ON bounded_sparse_growth(k); CREATE TABLE bounded_other_growth(id INTEGER PRIMARY KEY); WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<300) INSERT INTO bounded_sparse_growth SELECT x*1000000,x%3 FROM n; INSERT INTO bounded_other_growth VALUES(1);`,
	)
	require.NoError(t, err)
	_, err = store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	var before string
	require.NoError(
		t,
		store.writeDB.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_sparse_growth_k'").
			Scan(&before),
	)
	require.Equal(t, "300 100", before)
	_, err = store.writeDB.ExecContext(
		ctx,
		`WITH RECURSIVE n(x) AS(SELECT 2 UNION ALL SELECT x+1 FROM n WHERE x<3000) INSERT INTO bounded_other_growth SELECT x FROM n;`,
	)
	require.NoError(t, err)
	_, err = store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.NoError(t, err)
	var after string
	require.NoError(
		t,
		store.writeDB.QueryRowContext(ctx, "SELECT stat FROM sqlite_stat1 WHERE idx='bounded_sparse_growth_k'").
			Scan(&after),
	)
	require.Equal(
		t,
		before,
		after,
		"another table's growth must not count skipped IDs as new rows",
	)
}

func TestBoundedAnalyzeSupportsExpressionIndexes(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(
		ctx,
		`CREATE TABLE expression_probe(id INTEGER PRIMARY KEY,k TEXT);
 CREATE INDEX expression_lower ON expression_probe(lower(k) COLLATE NOCASE DESC);
 CREATE INDEX expression_compound ON expression_probe(length(k),lower(k),id DESC) WHERE k IS NOT NULL;
 CREATE INDEX expression_empty ON expression_probe(upper(k)) WHERE k='absent';
 CREATE INDEX expression_plain ON expression_probe(k);
 WITH RECURSIVE n(x) AS(SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<10000)
 INSERT INTO expression_probe SELECT x,CASE x%4 WHEN 0 THEN 'ALPHA' WHEN 1 THEN 'BETA' WHEN 2 THEN 'GAMMA' ELSE 'DELTA' END FROM n;`,
	)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, sqliteSampledAnalyze(ctx, conn, "", 1000))
	var lower string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE idx='expression_lower'").
			Scan(&lower),
	)
	var count, average int
	_, err = fmt.Sscan(lower, &count, &average)
	require.NoError(t, err)
	require.InDelta(t, 10000, count, 3000)
	require.InDelta(t, 2500, average, 750)
	var compound string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE idx='expression_compound'").
			Scan(&compound),
	)
	var byLength, byLower, byID int
	_, err = fmt.Sscan(compound, &count, &byLength, &byLower, &byID)
	require.NoError(t, err)
	require.Greater(t, byLength, byLower)
	require.Equal(t, 1, byID, "the unique full prefix must remain selective")
	var empty string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE idx='expression_empty'").
			Scan(&empty),
	)
	require.Equal(t, "0 0", empty)
	var plain string
	require.NoError(
		t,
		conn.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE idx='expression_plain'").
			Scan(&plain),
	)
	require.NotEmpty(
		t,
		plain,
		"an expression index must not abort other statistics",
	)
}
