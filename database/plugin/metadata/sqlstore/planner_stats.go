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
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	// PlannerStatsTriggerStartup labels the run made when the node starts.
	PlannerStatsTriggerStartup = types.PlannerStatsTriggerStartup
	// PlannerStatsTriggerEpoch labels a run made after an epoch rollover.
	PlannerStatsTriggerEpoch = types.PlannerStatsTriggerEpoch
	// PlannerStatsTriggerCatchUp labels a run requested as the IndexerDB
	// writer advances its tip.
	PlannerStatsTriggerCatchUp = types.PlannerStatsTriggerCatchUp

	// plannerStatsGrowthNumerator and plannerStatsGrowthDenominator express
	// the growth threshold, 25%, as a fraction, and plannerStatsMinGrowthRows
	// is the least a table must grow by. A pass re-analyzes every table and
	// holds the only write connection while it analyzes each one, yet
	// between epochs most tables barely change and the statistics barely
	// move. An epoch or catch-up pass therefore runs only once some table's highest rowid
	// has grown by the fraction, and by the minimum, since the last completed
	// pass. The measure is per table and not the file size: a large database
	// whose transaction and certificate tables were empty when the last pass
	// ran must be re-analyzed as they fill, though the file grows by little.
	// The minimum stops a table that was empty from forcing a pass on its
	// first few rows.
	plannerStatsGrowthNumerator   = 1
	plannerStatsGrowthDenominator = 4
	plannerStatsMinGrowthRows     = 1000

	// readConnMaxLifetime bounds how long a pooled read connection of a store
	// without Config.ReadConnEpoch keeps the statistics it loaded when a
	// refresh could not reach it, for example a connection checked out across
	// the refresh. database/sql only retires an expired connection when it is
	// idle or returned, never mid-use.
	readConnMaxLifetime = 5 * time.Minute
)

// sqlitePlannerStatsMetrics holds the planner-statistics collectors. The
// zero value is a no-op, matching a Store built without a Prometheus
// registry.
type sqlitePlannerStatsMetrics struct {
	runs     *prometheus.CounterVec
	duration *prometheus.HistogramVec
	errors   prometheus.Counter
}

func newPlannerStatsMetrics(
	reg prometheus.Registerer,
) sqlitePlannerStatsMetrics {
	if reg == nil {
		return sqlitePlannerStatsMetrics{}
	}
	metrics := sqlitePlannerStatsMetrics{
		runs: registerOrReuse(reg, prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Name: sqlMetricNamePrefix + "planner_stats_runs_total",
				Help: "Incremental planner-statistics runs by trigger " +
					"(startup, epoch, catchup) and result " +
					"(changed, unchanged, skipped, error).",
			}, []string{"trigger", "result"},
		)),
		duration: registerOrReuse(reg, prometheus.NewHistogramVec(
			prometheus.HistogramOpts{
				Name: sqlMetricNamePrefix + "planner_stats_duration_seconds",
				Help: "Wall time of incremental planner-statistics runs " +
					"by trigger, including the connection refresh.",
				Buckets: []float64{
					0.01, 0.1, 1, 5, 15, 60, 180, 600, 1000,
				},
			}, []string{"trigger"},
		)),
		errors: registerOrReuse(reg, prometheus.NewCounter(
			prometheus.CounterOpts{
				Name: sqlMetricNamePrefix + "planner_stats_errors_total",
				Help: "Failed incremental planner-statistics runs.",
			},
		)),
	}
	// Export every series at zero, so a rate or alert over an outcome that
	// has not happened yet reads zero instead of no data.
	for _, trigger := range []string{
		PlannerStatsTriggerStartup, PlannerStatsTriggerEpoch,
		PlannerStatsTriggerCatchUp,
	} {
		for _, result := range []string{
			"changed", "unchanged", "skipped", "error",
		} {
			metrics.runs.WithLabelValues(trigger, result)
		}
	}
	return metrics
}

func registerOrReuse[C prometheus.Collector](
	reg prometheus.Registerer,
	collector C,
) C {
	if err := reg.Register(collector); err != nil {
		if already, ok := errors.AsType[prometheus.AlreadyRegisteredError](err); ok {
			if existing, ok := already.ExistingCollector.(C); ok {
				return existing
			}
		}
		panic(err)
	}
	return collector
}

func (m sqlitePlannerStatsMetrics) observe(
	trigger string,
	result string,
	elapsed time.Duration,
) {
	if m.runs == nil {
		return
	}
	m.runs.WithLabelValues(trigger, result).Inc()
	m.duration.WithLabelValues(trigger).Observe(elapsed.Seconds())
	if result == "error" {
		m.errors.Inc()
	}
}

// OptimizePlannerStatsContext runs the backend's incremental planner
// statistics maintenance (a bounded ANALYZE on SQLite). When the stored
// statistics changed it then refreshes the read pool and the cached hot
// statements so no connection keeps planning with the old numbers. Backends
// without an incremental form report Supported=false and are left alone.
//
// The run takes the write connection and so pauses writers, though on a
// large SQLite database only for one table at a time; it never runs inside a
// transaction. An epoch or catch-up run is
// skipped until a table has grown by
// plannerStatsGrowthNumerator/plannerStatsGrowthDenominator, and at least
// plannerStatsMinGrowthRows, since the last completed run, unless a failed
// run left the read-pool reload due; a startup run always executes. The table sizes of the last run are kept in
// memory only: a restart runs a startup pass anyway, so nothing needs to
// survive one.
func (s *Store) OptimizePlannerStatsContext(
	ctx context.Context,
	trigger string,
) (types.PlannerStatsResult, error) {
	var result types.PlannerStatsResult
	if s.closed.Load() || !s.ready.Load() {
		return result, errors.New("sqlstore: store is not ready")
	}
	// Before the fingerprint: it reads
	// SQLite's catalog, which other backends do not have.
	if !s.dialect.HasIncrementalPlannerStats() {
		return result, nil
	}
	s.plannerStatsMu.Lock()
	defer s.plannerStatsMu.Unlock()
	started := time.Now()
	sizes, err := s.sqliteTableSizes(ctx)
	if err != nil {
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	if trigger == PlannerStatsTriggerCatchUp {
		return s.rescalePlannerStats(ctx, trigger, started, sizes)
	}
	// A reload left due by a failed pass is not skipped: that pass may have
	// published statistics after the sizes it is measured from were recorded,
	// so no growth may ever follow to load them.
	if trigger == PlannerStatsTriggerEpoch && !s.plannerStatsReloadDue &&
		s.plannerStatsSizes != nil &&
		!plannerStatsGrown(s.plannerStatsSizes, sizes) {
		result.Supported = true
		result.Skipped = true
		s.plannerStats.observe(trigger, "skipped", time.Since(started))
		return result, nil
	}
	before, _, err := s.plannerStatsFingerprint(ctx)
	if err != nil {
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	// A held connection rather than writeDB: SQLite's optimize sets and
	// restores a per-connection limit around each ANALYZE, which a pooled
	// writeDB (the in-memory topology) would otherwise spread over several
	// connections.
	held, err := s.writeDB.Conn(ctx)
	if err != nil {
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	conn := &plannerStatsConn{Conn: held, db: s.writeDB}
	supported, err := s.dialect.OptimizePlannerStats(ctx, conn)
	if cerr := conn.Close(); err == nil {
		err = cerr
	}
	if !supported {
		return result, err
	}
	result.Supported = true
	if err != nil {
		// A sampled pass publishes each table as it finishes it, so one that
		// fails part way has committed statistics no reader has loaded, and
		// the next pass may find them unchanged.
		s.plannerStatsReloadDue = true
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	after, rows, err := s.plannerStatsFingerprint(ctx)
	if err != nil {
		s.plannerStatsReloadDue = true
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	// The sizes read before the pass, not after: growth during the pass
	// counts toward the next one.
	s.plannerStatsSizes = sizes
	s.plannerStatsScaledSizes = maps.Clone(sizes)
	result.Stat1Rows = rows
	result.Changed = before != after || s.plannerStatsReloadDue
	if result.Changed {
		s.plannerStatsReloadDue = true
		if err := s.refreshReadPool(ctx); err != nil {
			return s.plannerStatsFailed(trigger, started, result, err)
		}
		s.reprepareHotStatements(ctx)
		s.plannerStatsReloadDue = false
	}
	result.Duration = time.Since(started)
	outcome := "unchanged"
	if result.Changed {
		outcome = "changed"
	}
	s.plannerStats.observe(trigger, outcome, result.Duration)
	return result, nil
}

// sqliteTableSizes returns the highest rowid of every rowid table. Each is a
// descent of one b-tree path, so reading all of them costs nothing next to a
// pass, unlike a row count. It overstates a table that has had rows deleted
// from below its top, which can only start a pass early, never withhold one.
// The sizes are read by a few compound statements rather than one per table:
// the IndexerDB writer holds the write pool's only connection for a whole
// batch, and a statement per table queued behind it held a catch-up pass for
// minutes.
func (s *Store) sqliteTableSizes(
	ctx context.Context,
) (map[string]int64, error) {
	tables, err := s.sqliteRowidTables(ctx)
	if err != nil {
		return nil, err
	}
	sizes := make(map[string]int64, len(tables))
	// SQLite's default limit on the terms of a compound SELECT is 500.
	const perStatement = 400
	for start := 0; start < len(tables); start += perStatement {
		part := tables[start:min(start+perStatement, len(tables))]
		terms := make([]string, 0, len(part))
		args := make([]any, 0, len(part))
		for _, table := range part {
			terms = append(terms, `SELECT ?, COALESCE(MAX(rowid), 0) FROM main."`+
				strings.ReplaceAll(table, `"`, `""`)+`"`)
			args = append(args, table)
		}
		if err := s.readTableSizes(
			ctx, strings.Join(terms, " UNION ALL "), args, sizes,
		); err != nil {
			return nil, err
		}
	}
	return sizes, nil
}

func (s *Store) readTableSizes(
	ctx context.Context,
	query string,
	args []any,
	sizes map[string]int64,
) error {
	rows, err := s.writeDB.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("read table sizes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			table string
			top   int64
		)
		if err := rows.Scan(&table, &top); err != nil {
			return fmt.Errorf("read table sizes: %w", err)
		}
		sizes[table] = top
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read table sizes: %w", err)
	}
	return nil
}

func (s *Store) sqliteRowidTables(ctx context.Context) ([]string, error) {
	return sqliteListTables(ctx, s.writeDB, true)
}

// sqliteListTables lists the main schema's ordinary tables, the ones a
// sampled pass analyzes, or with rowidOnly only those with a rowid, the ones
// whose size MAX(rowid) measures.
func sqliteListTables(
	ctx context.Context,
	source interface {
		QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	},
	rowidOnly bool,
) ([]string, error) {
	rows, err := source.QueryContext(
		ctx,
		"SELECT s.name FROM main.sqlite_schema s WHERE s.type = 'table' "+
			"AND s.name NOT LIKE 'sqlite\\_%' ESCAPE '\\' "+
			"AND s.sql NOT LIKE 'CREATE VIRTUAL%' "+
			"AND (NOT ? OR NOT EXISTS (SELECT 1 FROM pragma_table_list l "+
			"WHERE l.schema = 'main' AND l.name = s.name AND l.wr)) "+
			"ORDER BY s.name",
		rowidOnly,
	)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan table name: %w", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	return tables, nil
}

// plannerStatsConn is the write connection a full planner pass runs on. The
// SQLite pass hands it back to its pool between tables (yield), so a writer
// waiting on the single write connection runs there instead of after the
// whole pass.
type plannerStatsConn struct {
	*sql.Conn
	db *sql.DB
}

// yield returns the connection to the pool, which hands it to a request
// already waiting, such as the writer's, and then takes a connection again.
func (c *plannerStatsConn) yield(ctx context.Context) error {
	err := c.Conn.Close()
	c.Conn = nil
	if err != nil {
		return err
	}
	c.Conn, err = c.db.Conn(ctx)
	return err
}

// Close returns the connection held now, if a failed yield left one.
func (c *plannerStatsConn) Close() error {
	if c.Conn == nil {
		return nil
	}
	return c.Conn.Close()
}

// plannerStatsGrown reports whether any table has outgrown its size in
// recorded. A table whose size fell, after a rollback or a vacuum that
// renumbers rowids, lowers its recorded size so that growth is counted from
// the new floor. Callers hold plannerStatsMu.
func plannerStatsGrown(recorded, sizes map[string]int64) bool {
	grown := false
	for table, top := range sizes {
		was := recorded[table]
		if top < was {
			recorded[table] = top
			continue
		}
		growth := top - was
		if growth >= plannerStatsMinGrowthRows &&
			growth*plannerStatsGrowthDenominator >=
				was*plannerStatsGrowthNumerator {
			grown = true
		}
	}
	return grown
}

func (s *Store) plannerStatsFailed(
	trigger string,
	started time.Time,
	result types.PlannerStatsResult,
	err error,
) (types.PlannerStatsResult, error) {
	result.Duration = time.Since(started)
	s.plannerStats.observe(trigger, "error", result.Duration)
	return result, fmt.Errorf("planner statistics: %w", err)
}

// rescalePlannerStats refreshes entry counts during catch-up without scanning
// persisted B-trees. A table's highest rowid triggers maintenance, but is not
// its cardinality: deletes and AUTOINCREMENT conflicts leave gaps. Each table
// and index instead uses a bounded physical B-tree estimate, preserving a
// partial index's own growth rather than assuming it follows the table.
// Low-cardinality prefix averages grow with their index (scaleStat1), and
// stale STAT4 samples are dropped. Callers hold plannerStatsMu.
func (s *Store) rescalePlannerStats(
	ctx context.Context,
	trigger string,
	started time.Time,
	sizes map[string]int64,
) (types.PlannerStatsResult, error) {
	result := types.PlannerStatsResult{Supported: true}
	if !s.plannerStatsReloadDue && s.plannerStatsScaledSizes != nil &&
		!plannerStatsGrown(s.plannerStatsScaledSizes, sizes) {
		result.Skipped = true
		s.plannerStats.observe(trigger, "skipped", time.Since(started))
		return result, nil
	}
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	changed, rows, err := sqliteRescaleStat1(ctx, conn, sizes)
	// The rescale and each analyze commit before the reload, so a pass that
	// fails after them leaves sqlite_stat1 already matching sizes: the next
	// pass would find nothing to change and never load it. The reload stays
	// due until it succeeds, even when this pass ends in an error.
	if changed {
		s.plannerStatsReloadDue = true
	}
	changed = s.plannerStatsReloadDue
	if err == nil && changed {
		err = reloadStatistics(ctx, conn)
	}
	if cerr := conn.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return s.plannerStatsFailed(trigger, started, result, err)
	}
	s.plannerStatsScaledSizes = sizes
	result.Stat1Rows = rows
	result.Changed = changed
	if changed {
		if err := s.refreshReadPool(ctx); err != nil {
			return s.plannerStatsFailed(trigger, started, result, err)
		}
		s.reprepareHotStatements(ctx)
		s.plannerStatsReloadDue = false
	}
	result.Duration = time.Since(started)
	outcome := "unchanged"
	if changed {
		outcome = "changed"
	}
	s.plannerStats.observe(trigger, outcome, result.Duration)
	return result, nil
}

type stat1Row struct {
	rowid int64
	tbl   string
	idx   string
	count int64
	rest  string
}

// sqliteRescaleStat1 scales each sqlite_stat1 entry count to its current
// physical B-tree estimate, in one transaction on conn, and reports
// whether any changed and how many sqlite_stat1 rows there are. A zero count,
// which SQLite records for an index or table that was empty when analyzed,
// stays zero under any scale, and the planner keeps treating the index as
// empty after it fills; each such entry of a table that has rows is analyzed
// again instead, bounded like a full pass and limited to that one name.
func sqliteRescaleStat1(
	ctx context.Context,
	conn *sql.Conn,
	sizes map[string]int64,
) (bool, int, error) {
	var present int
	if err := conn.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM main.sqlite_schema WHERE name = 'sqlite_stat1'",
	).Scan(&present); err != nil {
		return false, 0, fmt.Errorf("probe sqlite_stat1: %w", err)
	}
	if present == 0 {
		return false, 0, nil
	}
	stat1, err := readStat1(ctx, conn)
	if err != nil {
		return false, 0, err
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, 0, fmt.Errorf("begin statistics rescale: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck
	var stat4 int
	if err := tx.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM main.sqlite_schema WHERE name = 'sqlite_stat4'",
	).Scan(&stat4); err != nil {
		return false, 0, fmt.Errorf("probe sqlite_stat4: %w", err)
	}
	scaled := make(map[string]bool)
	physical := make(map[string]int64)
	var empty []string
	for _, row := range stat1 {
		top, rowid := sizes[row.tbl]
		ref := row.count
		if row.count == 0 {
			// sizes measures rowid tables only; analyzeEmptyStat1 reads a
			// WITHOUT ROWID table's own B-tree to tell whether it filled.
			if top > 0 || !rowid {
				empty = append(empty, cmp.Or(row.idx, row.tbl))
			}
			continue
		}
		name := cmp.Or(row.idx, row.tbl)
		estimate, ok := physical[name]
		if !ok {
			estimate, _, err = sqliteBtreeCardinality(ctx, tx, name)
			if err != nil {
				return false, 0, fmt.Errorf("estimate cardinality of %s: %w", name, err)
			}
			physical[name] = estimate
		}
		top = estimate
		if top <= ref {
			continue
		}
		if _, err := tx.ExecContext(
			ctx,
			"UPDATE main.sqlite_stat1 SET stat = ? WHERE rowid = ?",
			scaleStat1(row, float64(top)/float64(ref)), row.rowid,
		); err != nil {
			return false, 0, fmt.Errorf("rescale statistics of %s: %w", row.tbl, err)
		}
		scaled[row.tbl] = true
	}
	if len(scaled) == 0 {
		if err := tx.Commit(); err != nil {
			return false, 0, fmt.Errorf("commit statistics rescale: %w", err)
		}
		analyzed, err := analyzeEmptyStat1(ctx, conn, empty)
		return analyzed, len(stat1), err
	}
	if stat4 > 0 {
		for tbl := range scaled {
			if _, err := tx.ExecContext(
				ctx, "DELETE FROM main.sqlite_stat4 WHERE tbl = ?", tbl,
			); err != nil {
				return false, 0, fmt.Errorf("drop samples of %s: %w", tbl, err)
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return false, 0, fmt.Errorf("commit statistics rescale: %w", err)
	}
	_, err = analyzeEmptyStat1(ctx, conn, empty)
	return true, len(stat1), err
}

// stat1FewDistinct is the most distinct values a column prefix may have held
// when it was analyzed for scaleStat1 to treat it as a category whose rows per
// value grow with its table.
const stat1FewDistinct = 16

// scaleStat1 returns row's stat with its entry count multiplied by growth.
// Each later field is the average number of entries sharing one value of an
// index prefix. A prefix with few distinct values (a flag, a tag, a type)
// keeps that number of values as its table grows, so its average grows with
// the table; left unscaled, active = TRUE on a large table looks as selective
// as it did on a small one and the planner scans it instead of seeking a key.
// Every other average is kept, since a key's values grow with its table. So is
// a prefix that held a single value, which is as likely a column still all
// NULL or zero that fills with distinct values later.
// Fields that are not numbers, such as "unordered", are kept as they are.
func scaleStat1(row stat1Row, growth float64) string {
	fields := strings.Fields(row.rest)
	for i, field := range fields {
		avg, err := strconv.ParseInt(field, 10, 64)
		if err != nil || avg <= 1 || avg*stat1FewDistinct < row.count ||
			avg*2 > row.count {
			continue
		}
		fields[i] = strconv.FormatInt(int64(float64(avg)*growth), 10)
	}
	out := strconv.FormatInt(int64(float64(row.count)*growth), 10)
	if len(fields) > 0 {
		out += " " + strings.Join(fields, " ")
	}
	return out
}

// analyzeEmptyStat1 analyzes each of names, the zero-count sqlite_stat1
// entries of tables that now hold rows, and reports whether it analyzed any.
// Each ANALYZE commits on its own, so a failure still reports the ones before
// it.
func analyzeEmptyStat1(
	ctx context.Context,
	conn *sql.Conn,
	names []string,
) (bool, error) {
	analyzed := false
	for _, name := range names {
		count, _, err := sqliteBtreeCardinality(ctx, conn, name)
		if err != nil {
			return analyzed, fmt.Errorf("inspect %s: %w", name, err)
		}
		// A still-empty index has valid zero statistics; copying its whole
		// owner table cannot improve them. A prior target may also have
		// refreshed every index belonging to that table already.
		if count == 0 {
			continue
		}
		var recorded int64
		err = conn.QueryRowContext(ctx, "SELECT CAST(stat AS INTEGER) FROM main.sqlite_stat1 WHERE idx=? OR (idx IS NULL AND tbl=?) LIMIT 1", name, name).Scan(&recorded)
		if err != nil {
			return analyzed, fmt.Errorf("read statistics of %s: %w", name, err)
		}
		if recorded > 0 {
			continue
		}
		if err = sqliteBoundedAnalyzeTarget(ctx, conn, name); err != nil {
			return analyzed, fmt.Errorf("analyze %s: %w", name, err)
		}
		analyzed = true
	}
	return analyzed, nil
}

// readStat1 reads the sqlite_stat1 rows whose stat starts with an entry
// count.
func readStat1(ctx context.Context, conn *sql.Conn) ([]stat1Row, error) {
	rows, err := conn.QueryContext(
		ctx,
		"SELECT rowid, tbl, COALESCE(idx, ''), COALESCE(stat, '') "+
			"FROM main.sqlite_stat1",
	)
	if err != nil {
		return nil, fmt.Errorf("read sqlite_stat1: %w", err)
	}
	defer rows.Close()
	var out []stat1Row
	for rows.Next() {
		var (
			row  stat1Row
			stat string
		)
		if err := rows.Scan(&row.rowid, &row.tbl, &row.idx, &stat); err != nil {
			return nil, fmt.Errorf("scan sqlite_stat1: %w", err)
		}
		head, rest, _ := strings.Cut(stat, " ")
		count, err := strconv.ParseInt(head, 10, 64)
		if err != nil {
			continue
		}
		if rest != "" {
			rest = " " + rest
		}
		row.count, row.rest = count, rest
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read sqlite_stat1: %w", err)
	}
	return out, nil
}

// plannerStatsFingerprint folds sqlite_stat1 into a 64-bit value plus its row
// count. A database that has never been analyzed has no such table and
// fingerprints as empty.
func (s *Store) plannerStatsFingerprint(
	ctx context.Context,
) (uint64, int, error) {
	var present int
	if err := s.writeDB.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM main.sqlite_schema WHERE name = 'sqlite_stat1'",
	).Scan(&present); err != nil {
		return 0, 0, fmt.Errorf("probe sqlite_stat1: %w", err)
	}
	if present == 0 {
		return 0, 0, nil
	}
	rows, err := s.writeDB.QueryContext(
		ctx,
		"SELECT tbl, COALESCE(idx, ''), COALESCE(stat, '') "+
			"FROM main.sqlite_stat1 ORDER BY tbl, idx, stat",
	)
	if err != nil {
		return 0, 0, fmt.Errorf("read sqlite_stat1: %w", err)
	}
	defer rows.Close()
	hash := fnv.New64a()
	count := 0
	for rows.Next() {
		var tbl, idx, stat string
		if err := rows.Scan(&tbl, &idx, &stat); err != nil {
			return 0, 0, fmt.Errorf("scan sqlite_stat1: %w", err)
		}
		// NUL separators keep ("ab","c") and ("a","bc") distinct.
		_, _ = hash.Write([]byte(tbl + "\x00" + idx + "\x00" + stat + "\x00"))
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, 0, fmt.Errorf("read sqlite_stat1: %w", err)
	}
	return hash.Sum64(), count, nil
}

// refreshReadPool makes every pooled read connection pick up statistics that
// just changed. A connection keeps the statistics it loaded when it opened,
// and only the creation of sqlite_stat1 invalidates other connections'
// schemas, so later updates are otherwise invisible to them.
//
// A file-backed store has a separate read pool. Advancing its connection
// epoch retires every connection opened so far: one checked out now is closed
// when returned rather than rejoining the pool with the old statistics, where
// the read-pool statements reprepared next would plan on it. Dropping the idle
// connections makes the next reader open one that loads the new statistics.
// When readDB is writeDB
// (in-memory, shared-cache) idle connections must never reach zero, because
// the database is destroyed when its last connection closes; there the
// statistics are reloaded in place through a held connection, and the shared
// cache hands the reloaded schema to the others.
func (s *Store) refreshReadPool(ctx context.Context) error {
	if s.readDB != s.writeDB {
		s.readConnEpoch.Advance()
		idle := s.readDB.Stats().MaxOpenConnections
		if idle <= 0 {
			idle = 2
		}
		s.readDB.SetMaxIdleConns(0)
		s.readDB.SetMaxIdleConns(idle)
		return nil
	}
	conn, err := s.writeDB.Conn(ctx)
	if err != nil {
		return fmt.Errorf("hold connection for statistics reload: %w", err)
	}
	defer conn.Close()
	return reloadStatistics(ctx, conn)
}

func reloadStatistics(ctx context.Context, conn *sql.Conn) error {
	if _, err := conn.ExecContext(ctx, "ANALYZE main.sqlite_schema"); err != nil {
		return fmt.Errorf("reload statistics: %w", err)
	}
	return nil
}

// reprepareHotStatements replaces the cached statements with freshly prepared
// ones. The replacements are built before the swap so callers never see an
// empty cache while a prepare waits for the write connection, and a canceled
// context leaves the existing cache in place. It must not be called from a
// goroutine holding a write transaction: preparing against writeDB needs the
// connection that transaction holds.
func (s *Store) reprepareHotStatements(ctx context.Context) {
	if s.lazyHotStatements {
		// Drop the cache; borrowStmt prepares against the new statistics on
		// next use. Failures are forgotten because the schema may differ.
		s.stmtMu.Lock()
		idle := s.retireStatementsLocked(s.stmts)
		s.stmts = nil
		s.stmtFailed = nil
		s.stmtMu.Unlock()
		for _, stmt := range idle {
			_ = stmt.Close()
		}
		return
	}
	fresh := s.buildHotStatements(ctx)
	freshRead := s.buildReadStatements(ctx)
	if ctx.Err() != nil || s.closed.Load() {
		for _, stmt := range fresh {
			_ = stmt.Close()
		}
		for _, stmt := range freshRead {
			_ = stmt.Close()
		}
		return
	}
	s.stmtMu.Lock()
	idle := s.retireStatementsLocked(s.stmts)
	idle = append(idle, s.retireStatementsLocked(s.readStmts)...)
	s.stmts = fresh
	s.readStmts = freshRead
	s.stmtMu.Unlock()
	for _, stmt := range idle {
		_ = stmt.Close()
	}
}
