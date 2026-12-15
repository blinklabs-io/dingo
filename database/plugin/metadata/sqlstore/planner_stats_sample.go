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
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"unicode"
)

type sqliteStatsQueryer interface {
	Execer
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// sqliteSampledAnalyze never analyzes a persisted data B-tree. SQLite's
// analysis_limit bounds sampling but not the preliminary OP_Count, which
// traverses every leaf page. Derive prefix estimates from a bounded copy.
// WITHOUT ROWID tables are sampled too: with no statistics the planner takes
// such a table for a small one and scans it to drive a join.
func sqliteSampledAnalyze(
	ctx context.Context,
	exec Execer,
	target string,
	limit int,
) (err error) {
	source, ok := exec.(sqliteStatsQueryer)
	if !ok {
		return errors.New(
			"sampled SQLite analysis requires a query-capable connection",
		)
	}
	rows, err := source.QueryContext(
		ctx,
		`SELECT s.name,s.sql,COALESCE((SELECT l.wr FROM pragma_table_list l WHERE l.schema='main' AND l.name=s.name),0) FROM main.sqlite_schema s WHERE s.type='table' AND s.name NOT LIKE 'sqlite\_%' ESCAPE '\' AND s.sql NOT LIKE 'CREATE VIRTUAL%' AND (?='' OR s.name=? OR s.name=(SELECT tbl_name FROM main.sqlite_schema WHERE type='index' AND name=?)) ORDER BY s.name`,
		target,
		target,
		target,
	)
	if err != nil {
		return err
	}
	type table struct {
		name, schema string
		withoutRowid bool
	}
	var tables []table
	defer rows.Close()
	for rows.Next() {
		var t table
		if err = rows.Scan(&t.name, &t.schema, &t.withoutRowid); err != nil {
			rows.Close()
			return err
		}
		tables = append(tables, t)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if target != "" && len(tables) == 0 {
		return fmt.Errorf("no such table or index: %s", target)
	}
	if _, err = source.ExecContext(ctx, "SAVEPOINT bounded_planner_pass"); err != nil {
		return err
	}
	committed := false
	defer func() {
		if !committed {
			cleanup := context.WithoutCancel(ctx)
			_, rollbackErr := source.ExecContext(
				cleanup,
				"ROLLBACK TO bounded_planner_pass",
			)
			_, releaseErr := source.ExecContext(
				cleanup,
				"RELEASE bounded_planner_pass",
			)
			_, reloadErr := source.ExecContext(
				cleanup,
				"ANALYZE main.sqlite_schema",
			)
			err = errors.Join(err, rollbackErr, releaseErr, reloadErr)
		}
	}()
	// Creating and reloading statistics for sqlite_schema does not analyze data.
	if _, err = source.ExecContext(ctx, "ANALYZE main.sqlite_schema"); err != nil {
		return err
	}
	var stat4 int
	if err = source.QueryRowContext(ctx, "SELECT COUNT(*) FROM main.sqlite_schema WHERE name='sqlite_stat4'").Scan(&stat4); err != nil {
		return err
	}
	for _, t := range tables {
		if err = sqliteSampleTable(ctx, source, t.name, t.schema, t.withoutRowid, limit, stat4 > 0); err != nil {
			return fmt.Errorf("sample %s: %w", t.name, err)
		}
	}
	if _, err = source.ExecContext(ctx, "ANALYZE main.sqlite_schema"); err != nil {
		return err
	}
	if _, err = source.ExecContext(ctx, "RELEASE bounded_planner_pass"); err != nil {
		return err
	}
	committed = true
	return nil
}

// sqliteSampleTable copies a bounded sample of table into a scratch database
// and publishes statistics derived from it. A rowid table is sampled in
// windows of its rowid range. A WITHOUT ROWID table has no rowid: it is
// sampled in windows of its leading primary key column when that column holds
// integers, and otherwise as the first rows in key order, since the range of
// a text or blob key cannot be divided evenly. Its primary key's statistics
// go under the table's own name, with no table-only row, as native ANALYZE
// writes them.
func sqliteSampleTable(
	ctx context.Context,
	source sqliteStatsQueryer,
	table, schema string,
	withoutRowid bool,
	limit int,
	hasStat4 bool,
) error {
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	key, order, primary := "rowid", "rowid", ""
	if withoutRowid {
		var err error
		primary, order, err = sqlitePrimaryKey(ctx, source, table)
		if err != nil {
			return err
		}
		key, _, _ = strings.Cut(order, ",")
	}
	// Separate statements: SQLite reads a lone MIN or MAX from one end of a
	// B-tree, but scans the whole table for the two together.
	var maximum, minimum any
	if err := source.QueryRowContext(ctx, "SELECT MAX("+key+") FROM main."+quote(table)).Scan(&maximum); err != nil {
		return err
	}
	if err := source.QueryRowContext(ctx, "SELECT MIN("+key+") FROM main."+quote(table)).Scan(&minimum); err != nil {
		return err
	}
	if maximum == nil {
		if _, err := source.ExecContext(ctx, "DELETE FROM main.sqlite_stat1 WHERE tbl=?", table); err != nil {
			return err
		}
		if hasStat4 {
			_, err := source.ExecContext(
				ctx,
				"DELETE FROM main.sqlite_stat4 WHERE tbl=?",
				table,
			)
			return err
		}
		return nil
	}
	top, ranged := maximum.(int64)
	bottom, ok := minimum.(int64)
	ranged = ranged && ok
	cardinality, exact, err := sqliteBtreeCardinality(ctx, source, table)
	if err != nil {
		return err
	}

	scratch, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return err
	}
	defer scratch.Close()
	scratch.SetMaxOpenConns(1)
	if _, err = scratch.ExecContext(ctx, schema); err != nil {
		return err
	}
	columns, err := source.QueryContext(
		ctx,
		"SELECT name FROM pragma_table_xinfo(?, 'main') WHERE hidden=0 ORDER BY cid",
		table,
	)
	if err != nil {
		return err
	}
	var names []string
	defer columns.Close()
	for columns.Next() {
		var name string
		if err = columns.Scan(&name); err != nil {
			columns.Close()
			return err
		}
		names = append(names, quote(name))
	}
	err = columns.Err()
	columns.Close()
	if err != nil {
		return err
	}
	// #nosec G202 -- Identifiers come from the schema and are quoted.
	insert := "INSERT INTO " + quote(
		table,
	) + " (" + strings.Join(
		names,
		",",
	) + ") VALUES (" + strings.TrimSuffix(
		strings.Repeat("?,", len(names)),
		",",
	) + ")"
	stmt, err := scratch.PrepareContext(ctx, insert)
	if err != nil {
		return err
	}
	defer stmt.Close()
	seen := make(map[int64]struct{}, limit)
	var sampledBytes int
	const sampleByteBudget = 16 << 20
	windows := limit
	perWindow := 1
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(table))
	// #nosec G404 -- Reproducible statistical sampling, not a security boundary.
	random := rand.New(
		rand.NewPCG(hash.Sum64(), hash.Sum64()^0x9e3779b97f4a7c15),
	)
	if !ranged || exact && cardinality <= int64(limit) {
		windows = 1
		perWindow = limit
	}
	// A WITHOUT ROWID window takes every row of the key it lands on, up to
	// sqliteSampleClusterRows. Its first row alone is the one with the
	// lowest second key column: for asset_holding, the lowest asset_id of
	// each output, which is an early and widely held asset far more often
	// than a random holding is, so the sample saw few distinct assets.
	where := " WHERE " + key + ">=?"
	if withoutRowid && windows > 1 {
		perWindow = sqliteSampleClusterRows
		where = " WHERE " + key + "=(SELECT " + key + " FROM main." +
			quote(table) + " WHERE " + key + ">=? ORDER BY " + key +
			" LIMIT 1)"
	}
	for window := 0; window < windows; window++ {
		start := minimum
		if ranged {
			// Divide before multiplying to avoid overflowing near the rowid
			// limit.
			width := max(int64(1), (top-bottom+1)/int64(windows))
			offset := bottom + width*int64(window)
			if windows > 1 {
				offset += random.Int64N(width)
			}
			start = offset
		}
		sample, err := source.QueryContext(
			ctx,
			"SELECT "+key+","+strings.Join(
				names,
				",",
			)+" FROM main."+quote(
				table,
			)+where+" ORDER BY "+order+" LIMIT ?",
			start,
			perWindow,
		)
		if err != nil {
			return err
		}
		defer sample.Close()
		// A window's rows are the first at or after its start, so two
		// windows can land on one key. Only an integer range has more than
		// one window.
		landed, landedInteger := int64(0), false
		for sample.Next() {
			var id any
			values := make([]any, len(names))
			dest := make([]any, len(names)+1)
			dest[0] = &id
			for i := range values {
				dest[i+1] = &values[i]
			}
			if err = sample.Scan(dest...); err != nil {
				sample.Close()
				return err
			}
			number, integer := id.(int64)
			if _, exists := seen[number]; integer && exists {
				break
			}
			landed, landedInteger = number, integer
			if _, err = stmt.ExecContext(ctx, values...); err != nil {
				sample.Close()
				return err
			}
			for _, value := range values {
				switch value := value.(type) {
				case []byte:
					sampledBytes += len(value)
				case string:
					sampledBytes += len(value)
				default:
					sampledBytes += 8
				}
			}
			if sampledBytes >= sampleByteBudget {
				break
			}
		}
		err = sample.Err()
		sample.Close()
		if err != nil {
			return err
		}
		if landedInteger {
			seen[landed] = struct{}{}
		}
		if sampledBytes >= sampleByteBudget {
			break
		}
	}
	indexes, err := source.QueryContext(
		ctx,
		"SELECT sql FROM main.sqlite_schema WHERE type='index' AND tbl_name=? AND sql IS NOT NULL",
		table,
	)
	if err != nil {
		return err
	}
	var definitions []string
	defer indexes.Close()
	for indexes.Next() {
		var definition string
		if err = indexes.Scan(&definition); err != nil {
			indexes.Close()
			return err
		}
		definitions = append(definitions, definition)
	}
	err = indexes.Err()
	indexes.Close()
	if err != nil {
		return err
	}
	for _, definition := range definitions {
		if _, err = scratch.ExecContext(ctx, definition); err != nil {
			return err
		}
	}
	stats, err := scratch.QueryContext(
		ctx,
		"SELECT name FROM main.sqlite_schema WHERE type='index' AND tbl_name=? ORDER BY name",
		table,
	)
	if err != nil {
		return err
	}
	defer stats.Close()
	var namesIndex []string
	for stats.Next() {
		var name string
		if err = stats.Scan(&name); err != nil {
			return err
		}
		namesIndex = append(namesIndex, name)
	}
	err = stats.Err()
	stats.Close()
	if err != nil {
		return err
	}
	type stat struct {
		index sql.NullString
		value string
	}
	var collected []stat
	for _, index := range namesIndex {
		value, err := sqliteSampleIndexStat(ctx, source, scratch, table, index, index, order)
		if err != nil {
			return err
		}
		if value != "" {
			collected = append(
				collected,
				stat{
					index: sql.NullString{String: index, Valid: true},
					value: value,
				},
			)
		}
	}
	if withoutRowid {
		value, err := sqliteSampleIndexStat(ctx, source, scratch, table, primary, table, order)
		if err != nil {
			return err
		}
		collected = append(
			collected,
			stat{
				index: sql.NullString{String: table, Valid: true},
				value: value,
			},
		)
	} else {
		collected = append(
			collected,
			stat{value: strconv.FormatInt(cardinality, 10)},
		)
	}
	if _, err = source.ExecContext(ctx, "DELETE FROM main.sqlite_stat1 WHERE tbl=?", table); err != nil {
		return err
	}
	for _, s := range collected {
		var idx any
		if s.index.Valid {
			idx = s.index.String
		}
		if _, err = source.ExecContext(ctx, "INSERT INTO main.sqlite_stat1(tbl,idx,stat) VALUES(?,?,?)", table, idx, s.value); err != nil {
			return err
		}
	}
	if hasStat4 {
		if _, err = source.ExecContext(ctx, "DELETE FROM main.sqlite_stat4 WHERE tbl=?", table); err != nil {
			return err
		}
	}

	return nil
}

// sqliteSampleIndexStat estimates distinct prefix counts from singleton and
// doubleton frequencies (the bias-corrected Chao1 lower-bound estimator).
// Merely scaling the native sample averages makes a key shared by thousands
// of pools look unique when only a few of those pools repeat in the sample.
// btree names the schema object that stores the index: the index itself, or
// the table for a WITHOUT ROWID table's primary key, which has no schema row
// of its own. order is the scratch table's row order.
func sqliteSampleIndexStat(
	ctx context.Context,
	source sqliteStatsQueryer,
	db *sql.DB,
	table, index, btree, order string,
) (string, error) {
	entries, _, err := sqliteBtreeCardinality(ctx, source, btree)
	if err != nil {
		return "", err
	}
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	rows, err := db.QueryContext(
		ctx,
		"SELECT name,coll FROM pragma_index_xinfo(?, 'main') WHERE key=1 ORDER BY seqno",
		index,
	)
	if err != nil {
		return "", err
	}
	var keys []string
	hasExpression := false
	defer rows.Close()
	for rows.Next() {
		var name sql.NullString
		var coll string
		if err = rows.Scan(&name, &coll); err != nil {
			rows.Close()
			return "", err
		}
		if !name.Valid {
			hasExpression = true
			keys = append(keys, "")
			continue
		}
		keys = append(keys, quote(name.String)+" COLLATE "+quote(coll))
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", err
	}
	if entries == 0 {
		return strings.TrimSpace(strings.Repeat("0 ", len(keys)+1)), nil
	}
	if hasExpression {
		return sqliteExpressionSampleStat(ctx, db, index, entries, len(keys))
	}
	var definition sql.NullString
	if btree == index {
		if err = db.QueryRowContext(ctx, "SELECT sql FROM main.sqlite_schema WHERE type='index' AND name=?", index).Scan(&definition); err != nil {
			return "", err
		}
	}
	predicate := sqliteIndexPredicate(definition.String)
	var sampleEntries int64
	if err = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM main."+quote(table)+predicate).Scan(&sampleEntries); err != nil {
		return "", err
	}
	fields := []string{strconv.FormatInt(entries, 10)}
	previousAverage := max(int64(1), entries)
	for prefix := range keys {
		var distinct, singletons, doubletons int64
		query := "SELECT COUNT(*),COALESCE(SUM(n=1),0),COALESCE(SUM(n=2),0) FROM (SELECT COUNT(*) n FROM main." + quote(
			table,
		) + predicate + " GROUP BY " + strings.Join(
			keys[:prefix+1],
			",",
		) + ")"
		if err = db.QueryRowContext(ctx, query).Scan(&distinct, &singletons, &doubletons); err != nil {
			return "", err
		}
		estimated := float64(distinct)
		if sampleEntries == 0 {
			estimated = 1
		} else if singletons == sampleEntries {
			estimated = float64(entries)
		} else {
			estimated += float64(singletons) * float64(max(0, singletons-1)) / (2 * float64(doubletons+1))
		}
		average := int64(1)
		if estimated > 0 {
			average = max(1, int64(math.Ceil(float64(entries)/estimated)))
		}
		refined, resolved, err := sqliteRefinePrefix(
			ctx,
			source,
			db,
			table,
			index,
			predicate, order,
			keys[:prefix+1], sampleEntries,
		)
		if err != nil {
			return "", err
		}
		if resolved {
			average = refined
		} else {
			average = max(average, refined)
		}
		average = min(average, previousAverage)
		previousAverage = average
		fields = append(fields, strconv.FormatInt(average, 10))
	}
	return strings.Join(fields, " "), nil
}

func sqliteIndexPredicate(definition string) string {
	depth := 0
	var quote rune
	runes := []rune(definition)
	for i := 0; i < len(runes); i++ {
		r := runes[i]
		if quote != 0 {
			if r == quote {
				if i+1 < len(runes) && runes[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
			continue
		}
		switch r {
		case '\'', '"', '`':
			quote = r
		case '[':
			quote = ']'
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && (i == 0 || unicode.IsSpace(runes[i-1])) &&
			i+5 <= len(runes) &&
			strings.EqualFold(string(runes[i:i+5]), "WHERE") &&
			(i+5 == len(runes) || unicode.IsSpace(runes[i+5])) {
			return " " + string(runes[i:])
		}
	}
	return ""
}

// Row sampling selects a key in proportion to its group size. The harmonic
// mean of fully counted groups therefore estimates entries per distinct key.
// Capping every covered-index seek prevents refinement from scanning a large
// pool or category. A capped group adds at most 1/1024 to the harmonic sum,
// which any fully counted group outweighs, so the mean stands once one group
// is counted fully (resolved). Only when every group is capped does the
// sample's distinct-key estimate stand instead: that estimate, from a
// sample dominated by a few widely held keys, overstated the entries per
// asset of asset_holding a thousandfold.
func sqliteRefinePrefix(
	ctx context.Context,
	source sqliteStatsQueryer,
	scratch *sql.DB,
	table, index, predicate, order string,
	keys []string,
	sampleEntries int64,
) (int64, bool, error) {
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	var err error
	var samples [][]any
	if sampleEntries == 0 {
		rows, e := source.QueryContext(
			ctx,
			"SELECT "+strings.Join(
				keys,
				",",
			)+" FROM main."+quote(
				table,
			)+" INDEXED BY "+quote(
				index,
			)+predicate+" LIMIT 8",
		)
		if e != nil {
			return 0, false, e
		}
		defer rows.Close()
		for rows.Next() {
			values := make([]any, len(keys))
			dest := make([]any, len(keys))
			for i := range values {
				dest[i] = &values[i]
			}
			if e = rows.Scan(dest...); e != nil {
				return 0, false, e
			}
			samples = append(samples, values)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return 0, false, e
		}
	}
	// The first probes, every fourth offset, spread over the whole sample;
	// the rest are taken only when those first ones mix capped and fully
	// counted groups. There the harmonic mean hinges on how many probes land
	// on a widely held key, and eight left it off by half or more.
	probes := min(sqliteRefineProbes, sampleEntries)
	offsets := make([]int64, 0, probes)
	for stride := range int64(4) {
		for i := stride; i < probes; i += 4 {
			offsets = append(offsets, i*sampleEntries/probes)
		}
	}
	first := (probes + 3) / 4
	for _, offset := range offsets {
		values := make([]any, len(keys))
		dest := make([]any, len(keys))
		for j := range values {
			dest[j] = &values[j]
		}
		query := "SELECT " + strings.Join(
			keys,
			",",
		) + " FROM main." + quote(
			table,
		) + predicate + " ORDER BY " + order + " LIMIT 1 OFFSET ?"
		if err = scratch.QueryRowContext(ctx, query, offset).Scan(dest...); err != nil {
			return 0, false, err
		}
		samples = append(samples, values)
	}
	clauses := make([]string, 0, len(keys)+1)
	if predicate != "" {
		clauses = append(
			clauses,
			"("+strings.TrimSpace(strings.TrimSpace(predicate)[5:])+")",
		)
	}
	for _, key := range keys {
		clauses = append(clauses, key+" IS ?")
	}
	query := "SELECT COUNT(*) FROM (SELECT 1 FROM main." + quote(
		table,
	) + " INDEXED BY " + quote(
		index,
	) + " WHERE " + strings.Join(
		clauses,
		" AND ",
	) + " LIMIT 1024)"
	inverse := float64(0)
	resolved, capped := false, false
	probed := 0
	for i, values := range samples {
		if sampleEntries > 0 && int64(i) == first && (!resolved || !capped) {
			break
		}
		probed++
		var count int64
		if err = source.QueryRowContext(ctx, query, values...).Scan(&count); err != nil {
			return 0, false, err
		}
		if count == 0 {
			return 0, false, nil
		}
		if count < 1024 {
			resolved = true
		} else {
			capped = true
		}
		inverse += 1 / float64(count)
	}
	if len(samples) == 0 {
		return 0, false, nil
	}
	return int64(math.Ceil(float64(probed) / inverse)), resolved, nil
}

// sqlitePrimaryKey returns the name of a WITHOUT ROWID table's primary key
// index and its quoted key columns in key order, joined by commas.
func sqlitePrimaryKey(
	ctx context.Context,
	source sqliteStatsQueryer,
	table string,
) (string, string, error) {
	var index string
	if err := source.QueryRowContext(ctx, "SELECT name FROM pragma_index_list(?, 'main') WHERE origin='pk'", table).Scan(&index); err != nil {
		return "", "", fmt.Errorf("primary key of %s: %w", table, err)
	}
	rows, err := source.QueryContext(ctx, "SELECT name FROM pragma_index_xinfo(?, 'main') WHERE key=1 ORDER BY seqno", index)
	if err != nil {
		return "", "", err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return "", "", err
		}
		columns = append(columns, `"`+strings.ReplaceAll(name, `"`, `""`)+`"`)
	}
	if err := rows.Err(); err != nil {
		return "", "", err
	}
	if len(columns) == 0 {
		return "", "", fmt.Errorf("primary key of %s has no columns", table)
	}
	return index, strings.Join(columns, ","), nil
}

// sqliteSampleClusterRows bounds the rows one window of a WITHOUT ROWID
// table's sample takes from the key it lands on.
const sqliteSampleClusterRows = 16

// sqliteRefineProbes bounds the covered-index group probes per index prefix.
const sqliteRefineProbes = 32

// sqliteBtreeCardinalityPaths is how many root-to-leaf descents
// sqliteBtreeCardinality averages.
const sqliteBtreeCardinalityPaths = 16

// sqliteBtreeCardinality estimates the entries of a B-tree from random
// root-to-leaf descents (Knuth's estimator): each descent multiplies the
// cells it meets by the fanouts above them, and their mean is unbiased. One
// descent down the leftmost path, as sqlite3BtreeRowCountEst takes, is not:
// keys are appended in order, so the first leaf holds the smallest varints
// and packs the most cells per page, and on a large index it overstated the
// count more than twofold. An index B-tree's interior cells are entries too;
// a table B-tree's are only separators. sqlite_dbpage reads through SQLite's
// pager, including WAL and this connection's transaction. Unlike MAX(rowid),
// the estimate does not count deleted or skipped IDs. exact reports a
// B-tree that is a single leaf, whose count is exact.
func sqliteBtreeCardinality(
	ctx context.Context,
	source sqliteStatsQueryer,
	name string,
) (int64, bool, error) {
	var root uint32
	if err := source.QueryRowContext(ctx, "SELECT rootpage FROM main.sqlite_schema WHERE name=? AND type IN ('table','index')", name).Scan(&root); err != nil {
		return 0, false, err
	}
	type page struct {
		kind     byte
		cells    int64
		children []uint32
	}
	pages := make(map[uint32]page)
	read := func(number uint32) (page, error) {
		if cached, ok := pages[number]; ok {
			return cached, nil
		}
		var data []byte
		if err := source.QueryRowContext(ctx, "SELECT data FROM sqlite_dbpage('main') WHERE pgno=?", number).Scan(&data); err != nil {
			return page{}, err
		}
		offset := 0
		if number == 1 {
			offset = 100
		}
		if len(data) < offset+8 {
			return page{}, fmt.Errorf("short B-tree page for %s", name)
		}
		p := page{
			kind:  data[offset],
			cells: int64(binary.BigEndian.Uint16(data[offset+3 : offset+5])),
		}
		switch p.kind {
		case 10, 13:
		case 2, 5:
			if len(data) < offset+12+2*int(p.cells) {
				return page{}, fmt.Errorf(
					"short B-tree interior page for %s",
					name,
				)
			}
			for i := range int(p.cells) {
				cell := int(binary.BigEndian.Uint16(
					data[offset+12+2*i : offset+14+2*i],
				))
				if cell+4 > len(data) {
					return page{}, fmt.Errorf("invalid B-tree child for %s", name)
				}
				p.children = append(
					p.children,
					binary.BigEndian.Uint32(data[cell:cell+4]),
				)
			}
			p.children = append(
				p.children,
				binary.BigEndian.Uint32(data[offset+8:offset+12]),
			)
		default:
			return page{}, fmt.Errorf("invalid B-tree page type for %s", name)
		}
		pages[number] = p
		return p, nil
	}
	top, err := read(root)
	if err != nil {
		return 0, false, err
	}
	if top.kind == 10 || top.kind == 13 {
		return top.cells, true, nil
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(name))
	// #nosec G404 -- Reproducible statistical sampling, not a security boundary.
	random := rand.New(rand.NewPCG(hash.Sum64(), hash.Sum64()^0x9e3779b97f4a7c15))
	total := 0.0
	for range sqliteBtreeCardinalityPaths {
		current, factor, estimate := top, 1.0, 0.0
		for depth := 0; ; depth++ {
			if depth >= 20 {
				return 0, false, fmt.Errorf(
					"b-tree depth exceeds SQLite's limit for %s",
					name,
				)
			}
			if current.kind == 10 || current.kind == 13 {
				estimate += factor * float64(current.cells)
				break
			}
			if current.kind == 2 {
				estimate += factor * float64(current.cells)
			}
			factor *= float64(len(current.children))
			next := current.children[random.IntN(len(current.children))]
			if current, err = read(next); err != nil {
				return 0, false, err
			}
		}
		total += estimate
	}
	mean := total / sqliteBtreeCardinalityPaths
	if mean >= math.MaxInt64 {
		return 0, false, fmt.Errorf("b-tree cardinality overflow for %s", name)
	}
	return int64(math.Round(mean)), false, nil
}

// sqliteFitsNativeAnalyze reports whether the main database is small enough,
// at most 4 MiB, for sqliteSmallNativeAnalyze to analyze it natively.
func sqliteFitsNativeAnalyze(
	ctx context.Context,
	source sqliteStatsQueryer,
) (bool, error) {
	var pages, size int64
	if err := source.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return false, err
	}
	if err := source.QueryRowContext(ctx, "PRAGMA page_size").Scan(&size); err != nil {
		return false, err
	}
	return size > 0 && pages <= (4<<20)/size, nil
}

// sqliteSmallNativeAnalyze keeps native statistics for small databases. The
// byte cap bounds exact page-count work; acquiring a write lock and checking
// again prevents another connection growing the database past that cap.
func sqliteSmallNativeAnalyze(
	ctx context.Context,
	exec Execer,
	target string,
) (done bool, err error) {
	source, ok := exec.(sqliteStatsQueryer)
	if !ok {
		return false, errors.New(
			"sampled SQLite analysis requires a query-capable connection",
		)
	}
	small := func() (bool, error) { return sqliteFitsNativeAnalyze(ctx, source) }
	fits, err := small()
	if err != nil || !fits {
		return false, err
	}
	if _, err = source.ExecContext(ctx, "SAVEPOINT small_native_planner_pass"); err != nil {
		return false, err
	}
	committed, analyzed := false, false
	defer func() {
		if !committed {
			cleanup := context.WithoutCancel(ctx)
			_, rollbackErr := source.ExecContext(
				cleanup,
				"ROLLBACK TO small_native_planner_pass",
			)
			_, releaseErr := source.ExecContext(
				cleanup,
				"RELEASE small_native_planner_pass",
			)
			err = errors.Join(err, rollbackErr, releaseErr)
			if analyzed {
				_, reloadErr := source.ExecContext(
					cleanup,
					"ANALYZE main.sqlite_schema",
				)
				err = errors.Join(err, reloadErr)
			}
		}
	}()
	if _, err = source.ExecContext(ctx, "ANALYZE main.sqlite_schema"); err != nil {
		return false, err
	}
	if _, err = source.ExecContext(ctx, "UPDATE main.sqlite_stat1 SET stat=stat WHERE 0"); err != nil {
		return false, err
	}
	if fits, err = small(); err != nil || !fits {
		return false, err
	}
	statement := "ANALYZE main"
	if target != "" {
		statement += `."` + strings.ReplaceAll(target, `"`, `""`) + `"`
	}
	analyzed = true
	if _, err = source.ExecContext(ctx, statement); err != nil {
		return false, err
	}
	if _, err = source.ExecContext(ctx, "RELEASE small_native_planner_pass"); err != nil {
		return false, err
	}
	committed = true
	return true, nil
}

// SQLite does not expose expression text through index_xinfo. Analyze those
// keys on the bounded scratch database to retain native expression/collation
// semantics. Repeated prefix averages scale conservatively; unique prefixes
// across multiple sampled rows stay at one. Singleton and unsampled indexes
// are treated as one group because their distinctness is unknown.
func sqliteExpressionSampleStat(
	ctx context.Context,
	sample *sql.DB,
	index string,
	entries int64,
	keyCount int,
) (string, error) {
	quote := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	// The scratch database owns no caller settings and needs no STAT4 payloads.
	if _, err := sample.ExecContext(ctx, "PRAGMA analysis_limit = "+strconv.Itoa(sqliteAnalysisLimit)); err != nil {
		return "", err
	}
	if _, err := sample.ExecContext(ctx, "ANALYZE main."+quote(index)); err != nil {
		return "", err
	}
	fields := make([]string, keyCount+1)
	for i := range fields {
		fields[i] = strconv.FormatInt(entries, 10)
	}
	var stat string
	err := sample.QueryRowContext(ctx, "SELECT stat FROM main.sqlite_stat1 WHERE idx=?", index).
		Scan(&stat)
	if errors.Is(err, sql.ErrNoRows) {
		return strings.Join(fields, " "), nil
	}
	if err != nil {
		return "", err
	}
	native := strings.Fields(stat)
	if len(native) < keyCount+1 {
		return "", fmt.Errorf("incomplete expression statistics for %s", index)
	}
	count, err := strconv.ParseInt(native[0], 10, 64)
	if err != nil {
		return "", err
	}
	if count == 0 {
		return strings.Join(fields, " "), nil
	}
	previous := entries
	for i := range keyCount {
		average, err := strconv.ParseInt(native[i+1], 10, 64)
		if err != nil {
			return "", err
		}
		scaled := int64(1)
		if average >= count {
			scaled = entries
		} else if average > 1 {
			scaled = max(1, int64(math.Ceil(float64(average)*float64(entries)/float64(count))))
		}
		scaled = min(scaled, previous)
		previous = scaled
		fields[i+1] = strconv.FormatInt(scaled, 10)
	}
	result := strings.Join(fields, " ")
	if len(native) > keyCount+1 {
		result += " " + strings.Join(native[keyCount+1:], " ")
	}
	return result, nil
}
