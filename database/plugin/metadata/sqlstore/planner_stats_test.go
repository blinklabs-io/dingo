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
	"strings"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// newFilePlannerStatsStore mirrors production's file-backed topology: a
// single-connection WAL write pool and a separate read-only pool.
func newFilePlannerStatsStore(
	tb testing.TB,
	reg prometheus.Registerer,
) *Store {
	tb.Helper()
	uri := "file:" + tb.TempDir() + "/metadata.sqlite"
	writeDB, err := OpenDB(
		"sqlite",
		uri+"?_txlock=immediate&_pragma=busy_timeout(30000)&_pragma=synchronous(OFF)",
		"sqlite",
		false,
	)
	require.NoError(tb, err)
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	_, err = writeDB.Exec("PRAGMA journal_mode=WAL")
	require.NoError(tb, err)
	readDB, err := OpenDB(
		"sqlite",
		uri+"?mode=ro&_pragma=busy_timeout(30000)",
		"sqlite",
		false,
	)
	require.NoError(tb, err)
	readDB.SetMaxOpenConns(4)
	readDB.SetMaxIdleConns(4)
	seedMigratedSQLite(tb, writeDB)
	registry, err := migrations.SQLiteRegistry()
	require.NoError(tb, err)
	store, err := New(Config{
		WriteDB:         writeDB,
		ReadDB:          readDB,
		Dialect:         SQLiteDialect(),
		Migrations:      registry,
		MigrationLocker: migrations.NewProcessLocker(),
		PromRegistry:    reg,
	})
	require.NoError(tb, err)
	require.NoError(tb, store.Start(context.Background()))
	tb.Cleanup(func() { require.NoError(tb, store.Close()) })
	return store
}

func stat1Rows(tb testing.TB, db *sql.DB) (int, bool) {
	tb.Helper()
	var present int
	require.NoError(tb, db.QueryRow(
		"SELECT COUNT(*) FROM sqlite_schema WHERE name = 'sqlite_stat1'",
	).Scan(&present))
	if present == 0 {
		return 0, false
	}
	var rows int
	require.NoError(tb, db.QueryRow(
		"SELECT COUNT(*) FROM sqlite_stat1",
	).Scan(&rows))
	return rows, true
}

// Uniform liveness lets the cache-refresh probe depend on stat1 alone.
// Bounded analysis samples indexes and does not collect stat4 histograms.
// The production spend-plan tests keep their mixed live/spent distributions.
func seedPlannerStatsProbeUtxos(t *testing.T, store *Store) {
	t.Helper()
	seedStakeRefLookupUtxos(t, store, 3_000, 256)
	_, err := store.writeDB.Exec(
		`INSERT INTO applied_transaction (tx_id, slot)
SELECT tx_id, MIN(added_slot) FROM utxo GROUP BY tx_id`,
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec("DELETE FROM utxo_spend")
	require.NoError(t, err)
}

// statsSensitiveSQL is a lookup of two outputs by producer and index, written
// as a row-value IN beside a predicate on a credential. Its plan depends on
// planner statistics: without them SQLite drives it from the credential
// index, with them from idx_utxo_tx_id_output_idx. It is kept here as a fixed
// probe so these tests keep observing the statistics refresh whatever shape
// the production queries take.
const statsSensitiveSQL = `SELECT id FROM utxo
WHERE credential_tag = ? AND staking_key IS NOT NULL
  AND (tx_id, output_idx) IN ((?,?),(?,?))`

// statsSensitivePlan returns the plan statsSensitiveSQL gets on conn.
func statsSensitivePlan(tb testing.TB, conn *sql.Conn) string {
	tb.Helper()
	rows, err := conn.QueryContext(
		context.Background(),
		"EXPLAIN QUERY PLAN "+statsSensitiveSQL,
		int64(0), int64(1), 0, int64(2), 1,
	)
	require.NoError(tb, err)
	defer func() { require.NoError(tb, rows.Close()) }()
	var lines []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(tb, rows.Scan(&id, &parent, &notUsed, &detail))
		lines = append(lines, detail)
	}
	require.NoError(tb, rows.Err())
	return strings.Join(lines, "\n")
}

// poolPlans opens every connection the pool allows at once, so each pooled
// connection reports its own plan, then returns them all.
func poolPlans(tb testing.TB, db *sql.DB, n int) []string {
	tb.Helper()
	conns := make([]*sql.Conn, 0, n)
	defer func() {
		for _, conn := range conns {
			require.NoError(tb, conn.Close())
		}
	}()
	plans := make([]string, 0, n)
	for range n {
		conn, err := db.Conn(context.Background())
		require.NoError(tb, err)
		conns = append(conns, conn)
		plans = append(plans, statsSensitivePlan(tb, conn))
	}
	return plans
}

func TestOptimizePlannerStatsCreatesStat1OnGenesisStyleDatabase(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	seedStakeRefLookupUtxos(t, store, 300, 16)
	_, exists := stat1Rows(t, store.writeDB)
	require.False(t, exists, "fixture must start without sqlite_stat1")

	result, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.True(t, result.Supported)
	require.True(t, result.Changed)
	rows, exists := stat1Rows(t, store.writeDB)
	require.True(t, exists, "sqlite_stat1 must exist after the first run")
	require.Positive(t, rows)
	require.Equal(t, rows, result.Stat1Rows)

	again, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)
	require.True(t, again.Supported)
	require.False(t, again.Changed, "a repeat run must find nothing to do")
}

func TestOptimizePlannerStatsRefreshesPooledReadConnections(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	seedPlannerStatsProbeUtxos(t, store)

	// Park every read connection in the idle pool holding pre-statistics
	// schema state.
	stale := poolPlans(t, store.readDB, 4)
	for _, plan := range stale {
		require.Contains(
			t,
			plan,
			"idx_utxo_staking_amount",
			"fixture must show the trap",
		)
	}

	result, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.True(t, result.Changed)

	for i, plan := range poolPlans(t, store.readDB, 4) {
		require.Contains(
			t,
			plan,
			"idx_utxo_tx_id_output_idx",
			"read connection %d: %s",
			i,
			plan,
		)
		require.NotContains(
			t,
			plan,
			"idx_utxo_staking_amount",
			"read connection %d",
			i,
		)
	}
}

func TestOptimizePlannerStatsRefreshesAfterUpdateOnlyRun(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	seedStakeRefLookupUtxos(t, store, 200, 16)
	first, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)
	require.True(t, first.Changed)
	_ = poolPlans(t, store.readDB, 4)

	// Grow the table far enough that SQLite re-analyzes it: sqlite_stat1
	// already exists, so this run creates no schema object.
	tx, err := store.writeDB.Begin()
	require.NoError(t, err)
	_, err = tx.Exec(
		"WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c " +
			"WHERE i < 3000) INSERT INTO \"transaction\" (id, hash) " +
			"SELECT 1000000 + i, randomblob(32) FROM c",
	)
	require.NoError(t, err)
	_, err = tx.Exec(
		"WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c " +
			"WHERE i < 3000) INSERT INTO utxo (tx_id, output_idx, " +
			"staking_key, credential_tag, added_slot, amount) " +
			"SELECT 1000000 + i, i % 4, randomblob(28), 0, i, '1' FROM c",
	)
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	second, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.True(t, second.Changed, "growth must change the statistics")
	for i, plan := range poolPlans(t, store.readDB, 4) {
		require.Contains(
			t,
			plan,
			"idx_utxo_tx_id_output_idx",
			"read connection %d: %s",
			i,
			plan,
		)
	}
}

func TestOptimizePlannerStatsReloadsSharedCacheStatistics(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.Same(t, store.readDB, store.writeDB)
	seedPlannerStatsProbeUtxos(t, store)
	store.writeDB.SetMaxIdleConns(2)

	// Hold two connections so the pool has idle ones carrying old state.
	stale := poolPlans(t, store.writeDB, 2)
	for _, plan := range stale {
		require.Contains(t, plan, "idx_utxo_staking_amount")
	}

	result, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.True(t, result.Changed)

	for i, plan := range poolPlans(t, store.writeDB, 2) {
		require.Contains(
			t,
			plan,
			"idx_utxo_tx_id_output_idx",
			"connection %d: %s",
			i,
			plan,
		)
	}
	// The in-memory database dies with its last connection, so the refresh
	// must not have dropped them all.
	var live int
	require.NoError(t, store.writeDB.QueryRow(
		"SELECT COUNT(*) FROM utxo",
	).Scan(&live))
	require.Equal(t, 3_000, live)
}

func TestOptimizePlannerStatsRepreparesHotStatements(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	seedStakeRefLookupUtxos(t, store, 300, 16)
	query := sqliteUtxoSQL.spendInsert(2)
	before, ok := store.lookupCachedStmt(query)
	require.True(t, ok, "hot statement must be cached at start")

	changed, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.True(t, changed.Changed)
	after, ok := store.lookupCachedStmt(query)
	require.True(t, ok, "cache must be repopulated, not left empty")
	require.NotSame(
		t,
		before,
		after,
		"changed statistics must replace the cached statement",
	)

	unchanged, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)
	require.False(t, unchanged.Changed)
	same, ok := store.lookupCachedStmt(query)
	require.True(t, ok)
	require.Same(
		t,
		after,
		same,
		"an unchanged run must keep the cached statement",
	)
}

// SQLite re-plans a statement that was prepared before sqlite_stat1 existed
// once the connection that prepared it runs the analysis, so the reprepare
// hook is a defence for plans on other connections rather than a requirement
// on the write connection. The probe is a SQL function evaluated for every
// row the plan visits: the trap plan visits all live UTxOs, the good plan one.
func TestPreparedStatementReplansAfterOptimizeOnSameConnection(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	// The probe function is registered once at init: the SQLite driver's
	// function registry is not safe to mutate while other tests open
	// connections.
	token := rowProbeTokens.Add(1)
	var visitedCounter atomic.Int64
	rowProbeCounters.Store(token, &visitedCounter)
	t.Cleanup(func() { rowProbeCounters.Delete(token) })
	name := fmt.Sprintf("%s(%d)", rowProbeName, token)
	visited := &visitedCounter
	store := newFilePlannerStatsStore(t, nil)
	seedPlannerStatsProbeUtxos(t, store)
	ctx := context.Background()
	stmt, err := store.writeDB.PrepareContext(
		ctx,
		"SELECT COUNT(*) FROM utxo WHERE credential_tag = 0 AND "+
			"staking_key IS NOT NULL AND "+
			"(tx_id, output_idx) IN ((?, ?), (?, ?)) AND "+
			name+" = 1",
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = stmt.Close() })
	run := func() int64 {
		visited.Store(0)
		var n int
		require.NoError(t, stmt.QueryRowContext(
			ctx, int64(1), 0, int64(2), 1,
		).Scan(&n))
		return visited.Load()
	}
	require.Greater(t, run(), int64(1_000), "stale plan must scan the table")

	_, err = store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerEpoch)
	require.NoError(t, err)
	require.Equal(t, int64(2), run(), "prepared statement must re-plan")
}

func TestOptimizePlannerStatsMetrics(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	store := newFilePlannerStatsStore(t, reg)
	seedStakeRefLookupUtxos(t, store, 300, 16)
	for _, trigger := range []string{
		PlannerStatsTriggerStartup, PlannerStatsTriggerEpoch,
	} {
		_, err := store.OptimizePlannerStatsContext(
			context.Background(),
			trigger,
		)
		require.NoError(t, err)
	}
	families, err := reg.Gather()
	require.NoError(t, err)
	got := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "dingo_database_sql_planner_stats_runs_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			key := ""
			for _, label := range metric.GetLabel() {
				key += label.GetName() + "=" + label.GetValue() + ","
			}
			got[key] = metric.GetCounter().GetValue()
		}
	}
	require.Equal(t, map[string]float64{
		"result=changed,trigger=startup,":   1,
		"result=unchanged,trigger=startup,": 0,
		"result=skipped,trigger=startup,":   0,
		"result=error,trigger=startup,":     0,
		"result=changed,trigger=epoch,":     0,
		"result=unchanged,trigger=epoch,":   0,
		"result=skipped,trigger=epoch,":     1,
		"result=error,trigger=epoch,":       0,
		"result=changed,trigger=catchup,":   0,
		"result=unchanged,trigger=catchup,": 0,
		"result=skipped,trigger=catchup,":   0,
		"result=error,trigger=catchup,":     0,
	}, got)
}

type recordingExecer struct{ statements []string }

func (r *recordingExecer) ExecContext(
	_ context.Context,
	query string,
	_ ...any,
) (sql.Result, error) {
	r.statements = append(r.statements, query)
	return driver.RowsAffected(0), nil
}

func TestNonSQLiteDialectsAreLeftUntouchedByOptimize(t *testing.T) {
	t.Parallel()
	for name, dialect := range map[string]Dialect{
		"postgres": PostgresDialect(),
		"mysql":    MySQLDialect(),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			exec := &recordingExecer{}
			supported, err := dialect.OptimizePlannerStats(
				context.Background(),
				exec,
			)
			require.NoError(t, err)
			require.False(t, supported)
			require.Empty(t, exec.statements, "no statement may be issued")
		})
	}
	sqliteExec := &recordingExecer{}
	supported, err := SQLiteDialect().OptimizePlannerStats(context.Background(), sqliteExec)
	require.NoError(t, err)
	require.True(t, supported)
	require.Equal(t, []string{
		"PRAGMA analysis_limit = 1000",
		"ANALYZE",
		"PRAGMA analysis_limit = 0",
	}, sqliteExec.statements)

	// Explicit full ANALYZE remains available; fresh Mithril bootstraps prefer
	// incremental planner-stat maintenance on supported backends.
	pg := &recordingExecer{}
	require.NoError(
		t,
		PostgresDialect().UpdatePlannerStats(context.Background(), pg),
	)
	require.Equal(t, []string{"ANALYZE"}, pg.statements)
	my := &recordingExecer{}
	require.NoError(
		t,
		MySQLDialect().UpdatePlannerStats(context.Background(), my),
	)
	require.Empty(t, my.statements)
	lite := &recordingExecer{}
	require.NoError(
		t,
		SQLiteDialect().UpdatePlannerStats(context.Background(), lite),
	)
	require.Equal(t, []string{"ANALYZE"}, lite.statements)
}

// A caller holds a cached statement between looking it up and executing it.
// Retiring the cache in that window must not close the statement under the
// caller; it closes once the caller releases it.
func TestRetiringCacheKeepsBorrowedStatementOpen(t *testing.T) {
	t.Parallel()
	for name, retire := range map[string]func(*Store){
		"reprepare": func(s *Store) {
			s.reprepareHotStatements(context.Background())
		},
		"close": func(s *Store) { s.closePreparedStatements() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newFilePlannerStatsStore(t, nil)
			stmt, release, ok := store.borrowCachedStmt(store.utxoSQL().getLiveByRef)
			require.True(t, ok, "hot statement must be cached at start")

			retire(store)
			zero := make([]byte, 32)
			rows, err := stmt.QueryContext(
				context.Background(),
				store.utxoSQL().refArgs(zero, 0)...,
			)
			require.NoError(t, err, "a borrowed statement must stay open")
			require.NoError(t, rows.Close())

			release()
			_, err = stmt.QueryContext(
				context.Background(),
				store.utxoSQL().refArgs(zero, 0)...,
			)
			require.True(
				t,
				isClosedStmtErr(err),
				"a retired statement must close once released, got %v",
				err,
			)
		})
	}
}

// A backend without incremental statistics must take the unsupported path
// without issuing any statement, including the SQLite-only fingerprint. The
// closed handle fails any statement that is issued.
func TestOptimizePlannerStatsUnsupportedDialectIssuesNoStatement(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	require.NoError(t, db.Close())
	store := &Store{
		dialect: PostgresDialect(),
		writeDB: db,
		readDB:  db,
	}
	store.ready.Store(true)
	result, err := store.OptimizePlannerStatsContext(
		context.Background(), PlannerStatsTriggerEpoch,
	)
	require.NoError(t, err)
	require.False(t, result.Supported)
}

// Every trigger and result series exists from the start, so a scrape before
// the first run, or before a given outcome, sees zero rather than nothing.
func TestPlannerStatsRunSeriesExistBeforeAnyRun(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	newFilePlannerStatsStore(t, reg)
	families, err := reg.Gather()
	require.NoError(t, err)
	series := 0
	for _, family := range families {
		if family.GetName() == "dingo_database_sql_planner_stats_runs_total" {
			series = len(family.GetMetric())
		}
	}
	require.Equal(t, 12, series, "3 triggers x 4 results")
}

// BenchmarkPlannerStatsResume compares the full ANALYZE a resumed backfill
// used to run with the incremental path. The grown cases analyze utxo, then
// double it before the timed run, as an interrupted backfill does; each
// iteration builds that state afresh, because one run refreshes the
// statistics and a second would measure the unchanged case instead.
func BenchmarkPlannerStatsResume(b *testing.B) {
	const rows = 500_000
	grownStore := func(b *testing.B) *Store {
		b.Helper()
		store := newFilePlannerStatsStore(b, prometheus.NewRegistry())
		seedStakeRefLookupUtxos(b, store, rows, 4096)
		require.NoError(b, store.UpdatePlannerStats())
		_, err := store.writeDB.Exec(`INSERT INTO utxo (tx_id, output_idx,
  staking_key, credential_tag, added_slot, amount)
SELECT tx_id, output_idx + 4, staking_key, credential_tag,
  added_slot + ?, amount FROM utxo`, rows)
		require.NoError(b, err)
		return store
	}
	b.Run("grown/full_analyze", func(b *testing.B) {
		for range b.N {
			b.StopTimer()
			store := grownStore(b)
			b.StartTimer()
			require.NoError(b, store.UpdatePlannerStats())
		}
	})
	b.Run("grown/incremental", func(b *testing.B) {
		for range b.N {
			b.StopTimer()
			store := grownStore(b)
			b.StartTimer()
			_, err := store.OptimizePlannerStatsContext(
				b.Context(), PlannerStatsTriggerStartup,
			)
			require.NoError(b, err)
		}
	})
	b.Run("unchanged/incremental", func(b *testing.B) {
		store := newFilePlannerStatsStore(b, prometheus.NewRegistry())
		seedStakeRefLookupUtxos(b, store, rows, 4096)
		require.NoError(b, store.UpdatePlannerStats())
		b.ResetTimer()
		for range b.N {
			_, err := store.OptimizePlannerStatsContext(
				b.Context(), PlannerStatsTriggerStartup,
			)
			require.NoError(b, err)
		}
	})
}

// A resumed backfill runs the incremental optimizer over statistics collected
// before the interrupted run, after that run grew the tables. The batched
// spend lookup, and the statistics-sensitive probe, must plan as they would
// after a full ANALYZE of the same data.
func TestResumedPlannerStatsKeepFullAnalyzeSpendPlan(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	seedPlannerStatsProbeUtxos(t, store)
	require.NoError(t, store.UpdatePlannerStats())
	// Grow utxo 32x so the resumed statistics describe a much smaller table.
	for shift := range 5 {
		_, err := store.writeDB.Exec(`INSERT INTO utxo (tx_id, output_idx,
  staking_key, credential_tag, added_slot, amount)
SELECT tx_id, output_idx + ?, staking_key, credential_tag,
  added_slot + ?, amount FROM utxo`,
			4<<shift, 3000<<shift)
		require.NoError(t, err)
	}

	result, err := store.OptimizePlannerStatsContext(
		t.Context(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)
	require.True(t, result.Supported)
	require.True(t, result.Changed, "the optimizer must re-analyze utxo")
	resumed := poolPlans(t, store.writeDB, 1)[0]
	resumedSpend := spendLookupPlan(t, store)

	require.NoError(t, store.UpdatePlannerStats())
	full := poolPlans(t, store.writeDB, 1)[0]
	require.Contains(t, full, "idx_utxo_tx_id_output_idx")
	require.Equal(t, full, resumed)
	fullSpend := spendLookupPlan(t, store)
	require.Contains(t, fullSpend, "idx_utxo_tx_id_output_idx")
	require.Equal(t, fullSpend, resumedSpend)
}

// spendLookupPlan returns the plan of the production spend lookup for two
// stored producers.
func spendLookupPlan(t *testing.T, store *Store) string {
	t.Helper()
	var hashes [][]byte
	rows, err := store.writeDB.Query(
		`SELECT hash FROM "transaction" ORDER BY id LIMIT 2`,
	)
	require.NoError(t, err)
	for rows.Next() {
		var hash []byte
		require.NoError(t, rows.Scan(&hash))
		hashes = append(hashes, hash)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Len(t, hashes, 2)
	query, args := store.utxoSQL().spendLookup(hashes)
	return queryPlan(t, store.writeDB, query, args...)
}

// countingOptimizeDialect returns the SQLite dialect with its planner
// statistics pass wrapped to count the ANALYZE passes that actually run.
func countingOptimizeDialect(passes *atomic.Int64) Dialect {
	d := SQLiteDialect().(dialect)
	inner := d.optimize
	d.optimize = func(ctx context.Context, exec Execer) error {
		passes.Add(1)
		return inner(ctx, exec)
	}
	return d
}

// insertGrowthRows appends n rows to the table, creating it first.
func insertGrowthRows(tb testing.TB, db *sql.DB, table string, n int) {
	tb.Helper()
	_, err := db.Exec(
		"CREATE TABLE IF NOT EXISTS " + table +
			" (id INTEGER PRIMARY KEY, v INTEGER, payload BLOB)",
	)
	require.NoError(tb, err)
	_, err = db.Exec(
		"WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s "+
			"WHERE i < ?) INSERT INTO "+table+" (v, payload) "+
			"SELECT i, randomblob(8) FROM s",
		n,
	)
	require.NoError(tb, err)
}

// An epoch pass re-analyzes every table, so it runs only once some table
// has grown by a quarter (and by at least the minimum row count) since the
// last pass; a startup pass always runs.
func TestOptimizePlannerStatsEpochPassWaitsForGrowth(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	var passes atomic.Int64
	store.dialect = countingOptimizeDialect(&passes)
	ctx := t.Context()
	optimize := func(trigger string) types.PlannerStatsResult {
		result, err := store.OptimizePlannerStatsContext(ctx, trigger)
		require.NoError(t, err)
		return result
	}
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 8000)
	insertGrowthRows(t, store.writeDB, "planner_growth_small", 10)

	first := optimize(PlannerStatsTriggerEpoch)
	require.False(t, first.Skipped, "a database with no previous pass must run")
	require.Equal(t, int64(1), passes.Load())

	skipped := optimize(PlannerStatsTriggerEpoch)
	require.True(t, skipped.Skipped, "no growth must skip the epoch pass")
	require.True(t, skipped.Supported)
	require.Equal(t, int64(1), passes.Load(), "a skipped pass issued ANALYZE")

	// 8000 rows need 2000 more; a small table needs only the minimum.
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 1999)
	insertGrowthRows(t, store.writeDB, "planner_growth_small", 999)
	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"growth under every table's threshold must skip the epoch pass")
	require.Equal(t, int64(1), passes.Load())

	insertGrowthRows(t, store.writeDB, "planner_growth_small", 1)
	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a small table past the minimum growth must run the epoch pass")
	require.Equal(t, int64(2), passes.Load())

	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"the threshold is measured from the latest pass")
	require.Equal(t, int64(2), passes.Load())

	// The big table stood at 9999 rows at the last pass.
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 2499)
	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a table just under a quarter of its size must wait")
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 1)
	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a table past a quarter of its size must run the epoch pass")
	require.Equal(t, int64(3), passes.Load())

	require.False(t, optimize(PlannerStatsTriggerStartup).Skipped,
		"the startup pass must run without growth")
	require.Equal(t, int64(4), passes.Load())
}

// A large file whose tables are small must still be re-analyzed once a table
// that the last pass recorded at almost no rows fills, as happens when block
// application fills tables a Mithril bootstrap left empty. Growth of the
// file is not the measure, and neither a shrinking file nor a vacuum may
// change the answer.
func TestOptimizePlannerStatsEpochPassRunsForSmallTableInLargeDatabase(
	t *testing.T,
) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	var passes atomic.Int64
	store.dialect = countingOptimizeDialect(&passes)
	ctx := t.Context()
	optimize := func(trigger string) types.PlannerStatsResult {
		result, err := store.OptimizePlannerStatsContext(ctx, trigger)
		require.NoError(t, err)
		return result
	}
	_, err := store.writeDB.Exec(
		"CREATE TABLE planner_growth_filler " +
			"(id INTEGER PRIMARY KEY, payload BLOB)",
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		"WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s " +
			"WHERE i < 4000) INSERT INTO planner_growth_filler (payload) " +
			"SELECT randomblob(4000) FROM s",
	)
	require.NoError(t, err)
	insertGrowthRows(t, store.writeDB, "planner_growth_small", 10)
	require.False(t, optimize(PlannerStatsTriggerStartup).Skipped)
	require.Equal(t, int64(1), passes.Load())

	insertGrowthRows(t, store.writeDB, "planner_growth_small", 2000)
	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a table that grew past its threshold must be re-analyzed "+
			"however large the file is")
	require.Equal(t, int64(2), passes.Load())

	_, err = store.writeDB.Exec("DELETE FROM planner_growth_filler")
	require.NoError(t, err)
	_, err = store.writeDB.Exec("VACUUM")
	require.NoError(t, err)
	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped)
	insertGrowthRows(t, store.writeDB, "planner_growth_small", 2000)
	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"shrinking the file must not suppress a later pass")
	require.Equal(t, int64(3), passes.Load())
}

// A table whose highest rowid falls, as after a rollback deletes its newest
// rows, is measured from the lower value. Measured from the last pass
// instead, it would wait until it outgrew a size it no longer has.
func TestOptimizePlannerStatsEpochPassCountsGrowthFromAShrunkTable(
	t *testing.T,
) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	var passes atomic.Int64
	store.dialect = countingOptimizeDialect(&passes)
	ctx := t.Context()
	optimize := func(trigger string) types.PlannerStatsResult {
		result, err := store.OptimizePlannerStatsContext(ctx, trigger)
		require.NoError(t, err)
		return result
	}
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 10000)
	require.False(t, optimize(PlannerStatsTriggerStartup).Skipped)
	require.Equal(t, int64(1), passes.Load())

	_, err := store.writeDB.Exec(
		"DELETE FROM planner_growth_big WHERE id > 5000",
	)
	require.NoError(t, err)
	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a table that shrank has not grown")

	insertGrowthRows(t, store.writeDB, "planner_growth_big", 1249)
	require.True(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"growth under a quarter of the lowered size must wait")
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 1)
	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"growth of a quarter from the lowered size must run the epoch pass")
	require.Equal(t, int64(2), passes.Load())
}

// A catch-up pass is gated on growth like an epoch pass: the IndexerDB writer
// requests one every minute while it catches up, and most of those must cost
// only the rowid reads. It never runs ANALYZE.
func TestOptimizePlannerStatsCatchUpPassWaitsForGrowth(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	var passes atomic.Int64
	store.dialect = countingOptimizeDialect(&passes)
	ctx := t.Context()
	optimize := func(trigger string) types.PlannerStatsResult {
		result, err := store.OptimizePlannerStatsContext(ctx, trigger)
		require.NoError(t, err)
		return result
	}
	insertGrowthRows(t, store.writeDB, "planner_growth_big", 8000)
	require.False(t, optimize(PlannerStatsTriggerStartup).Skipped)
	require.Equal(t, int64(1), passes.Load())

	require.True(t, optimize(PlannerStatsTriggerCatchUp).Skipped,
		"no growth since the startup pass must skip the catch-up pass")

	insertGrowthRows(t, store.writeDB, "planner_growth_big", 2000)
	grown := optimize(PlannerStatsTriggerCatchUp)
	require.False(t, grown.Skipped,
		"a table grown by a quarter must run the catch-up pass")
	require.True(t, grown.Changed)
	require.True(t, optimize(PlannerStatsTriggerCatchUp).Skipped,
		"the threshold is measured from the latest catch-up pass")
	require.Equal(t, int64(1), passes.Load(), "a catch-up pass ran ANALYZE")

	require.False(t, optimize(PlannerStatsTriggerEpoch).Skipped,
		"a catch-up pass must not hold back the next epoch pass")
	require.Equal(t, int64(2), passes.Load())
}

// identityLookupPlan returns the plan of the transaction identity lookup the
// IndexerDB writer runs for every batch.
func identityLookupPlan(tb testing.TB, db *sql.DB) string {
	tb.Helper()
	size := sqliteInListSizes[len(sqliteInListSizes)-1]
	args := make([]any, size)
	for i := range args {
		args[i] = []byte{byte(i)}
	}
	rows, err := db.Query(
		"EXPLAIN QUERY PLAN "+transactionIdentityTable.lookupQuery(size),
		args...,
	)
	require.NoError(tb, err)
	defer func() { require.NoError(tb, rows.Close()) }()
	var lines []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(tb, rows.Scan(&id, &parent, &notUsed, &detail))
		lines = append(lines, detail)
	}
	require.NoError(tb, rows.Err())
	return strings.Join(lines, "\n")
}

func insertTransactions(tb testing.TB, db *sql.DB, n int) {
	tb.Helper()
	_, err := db.Exec(
		`WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < ?)
INSERT INTO "transaction" (hash) SELECT randomblob(32) FROM s`,
		n,
	)
	require.NoError(tb, err)
}

// Statistics taken while the transaction table held a few rows make SQLite
// scan it for a hash lookup once it holds many. A catch-up pass must bring the
// lookup back to the hash index on the writer's and the readers' connections
// without a full ANALYZE.
func TestOptimizePlannerStatsCatchUpRescalesStaleRowCounts(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	insertTransactions(t, store.writeDB, 3)
	_, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	insertTransactions(t, store.writeDB, 50_000)
	require.Contains(
		t, identityLookupPlan(t, store.writeDB), "SCAN",
		"fixture must show the stale-statistics scan",
	)

	var passes atomic.Int64
	analyze := store.dialect
	store.dialect = countingOptimizeDialect(&passes)
	result, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	store.dialect = analyze
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.Zero(t, passes.Load(), "a catch-up pass must not run ANALYZE")

	for name, db := range map[string]*sql.DB{
		"write": store.writeDB, "read": store.readDB,
	} {
		plan := identityLookupPlan(t, db)
		require.Contains(t, plan, "idx_transaction_hash", "%s: %s", name, plan)
		require.NotContains(t, plan, "SCAN", "%s: %s", name, plan)
	}
}

// A catch-up pass commits the rescaled counts before it reloads them. When the
// reload fails the counts already match the tables, so the next pass must
// still load them rather than find nothing to change.
func TestOptimizePlannerStatsCatchUpRetriesAFailedReload(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	insertTransactions(t, store.writeDB, 3)
	_, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	insertTransactions(t, store.writeDB, 50_000)
	require.Contains(t, identityLookupPlan(t, store.writeDB), "SCAN",
		"fixture must show the stale-statistics scan")

	// The state a pass leaves when its reload fails after the commit.
	sizes, err := store.sqliteTableSizes(ctx)
	require.NoError(t, err)
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	changed, _, err := sqliteRescaleStat1(ctx, conn, sizes)
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, conn.Close())
	store.plannerStatsMu.Lock()
	store.plannerStatsReloadDue = true
	store.plannerStatsMu.Unlock()
	require.Contains(t, identityLookupPlan(t, store.writeDB), "SCAN",
		"the writer's connection must not have loaded the committed counts")

	result, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.NoError(t, err)
	require.False(t, result.Skipped)
	require.True(t, result.Changed)
	plan := identityLookupPlan(t, store.writeDB)
	require.Contains(t, plan, "idx_transaction_hash", plan)
	require.NotContains(t, plan, "SCAN", plan)
}

// The rescale commits before the pass analyzes the entries recorded empty.
// When that analyze fails, the committed counts still need loading: the next
// pass finds them matching the tables and must reload them anyway.
func TestOptimizePlannerStatsCatchUpReloadsAfterAFailedAnalyze(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	insertTransactions(t, store.writeDB, 3)
	_, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	insertTransactions(t, store.writeDB, 50_000)
	require.Contains(t, identityLookupPlan(t, store.writeDB), "SCAN",
		"fixture must show the stale-statistics scan")
	// A zero-count entry naming no index makes the analyze of the empty
	// entries fail after the rescale has committed.
	_, err = store.writeDB.Exec(
		"INSERT INTO sqlite_stat1 (tbl, idx, stat) " +
			"VALUES ('transaction', 'idx_absent', '0')",
	)
	require.NoError(t, err)

	_, err = store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.ErrorContains(t, err, "idx_absent")
	_, err = store.writeDB.Exec(
		"DELETE FROM sqlite_stat1 WHERE idx = 'idx_absent'",
	)
	require.NoError(t, err)

	result, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.NoError(t, err)
	require.True(t, result.Changed)
	for name, db := range map[string]*sql.DB{
		"write": store.writeDB, "read": store.readDB,
	} {
		plan := identityLookupPlan(t, db)
		require.Contains(t, plan, "idx_transaction_hash", "%s: %s", name, plan)
		require.NotContains(t, plan, "SCAN", "%s: %s", name, plan)
	}
}

// SQLite records a zero count for a partial index that is empty when it is
// analyzed. Scaling keeps a zero at zero, so a catch-up pass must analyze such
// an index again once its table has grown, or the planner keeps treating it as
// empty after it fills.
func TestOptimizePlannerStatsCatchUpAnalyzesAnIndexRecordedEmpty(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	seedStakeRefLookupUtxos(t, store, 3_000, 256)
	_, err := store.writeDB.Exec("UPDATE utxo SET staking_key = NULL")
	require.NoError(t, err)
	_, err = store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	stat := func() string {
		var value string
		require.NoError(t, store.writeDB.QueryRow(
			"SELECT stat FROM sqlite_stat1 WHERE idx = 'idx_utxo_staking_amount'",
		).Scan(&value))
		return value
	}
	require.True(t, strings.HasPrefix(stat(), "0"),
		"fixture must record the partial index as empty: %s", stat())

	_, err = store.writeDB.Exec(`INSERT INTO utxo
 (tx_id, output_idx, staking_key, credential_tag, added_slot, amount)
SELECT tx_id, output_idx + 100000, randomblob(28), 0, added_slot, amount
FROM utxo`)
	require.NoError(t, err)
	result, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.NoError(t, err)
	require.True(t, result.Changed)
	require.False(t, strings.HasPrefix(stat(), "0 "), stat())
}

func insertAccounts(tb testing.TB, db *sql.DB, n int) {
	tb.Helper()
	_, err := db.Exec(
		`WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM s WHERE i < ?)
INSERT INTO account (staking_key, credential_tag, active)
SELECT randomblob(28), 0, i % 2 = 0 FROM s`,
		n,
	)
	require.NoError(tb, err)
}

func accountLookupPlan(tb testing.TB, db *sql.DB) string {
	tb.Helper()
	keys := make([][]byte, 500)
	for i := range keys {
		keys[i] = []byte{byte(i), byte(i >> 8)}
	}
	query, args := accountsByCredentialChunkQuery(0, keys, false)
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(tb, err)
	defer func() { require.NoError(tb, rows.Close()) }()
	var lines []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(tb, rows.Scan(&id, &parent, &notUsed, &detail))
		lines = append(lines, detail)
	}
	require.NoError(tb, rows.Err())
	return strings.Join(lines, "\n")
}

// An average over a column with few distinct values, such as account.active,
// grows with its table, while an average over a key stays put. A catch-up
// pass that scaled only the row count left active = TRUE looking as selective
// as it was at a thousand rows, and every credential lookup scanned the active
// accounts instead of seeking the credential index.
func TestOptimizePlannerStatsCatchUpScalesLowCardinalityAverages(t *testing.T) {
	t.Parallel()
	store := newFilePlannerStatsStore(t, nil)
	ctx := t.Context()
	insertAccounts(t, store.writeDB, 1_000)
	_, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerStartup)
	require.NoError(t, err)
	insertAccounts(t, store.writeDB, 100_000)

	result, err := store.OptimizePlannerStatsContext(ctx, PlannerStatsTriggerCatchUp)
	require.NoError(t, err)
	require.True(t, result.Changed)
	for name, db := range map[string]*sql.DB{
		"write": store.writeDB, "read": store.readDB,
	} {
		plan := accountLookupPlan(t, db)
		require.Contains(t, plan, "idx_account_credential", "%s: %s", name, plan)
	}
}
