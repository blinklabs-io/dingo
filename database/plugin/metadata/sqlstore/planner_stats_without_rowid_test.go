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
	"database/sql"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireSampledPass fails unless store's database is too large for the
// native ANALYZE, so the planner pass under test is the sampled one.
func requireSampledPass(t *testing.T, store *Store) {
	t.Helper()
	conn, err := store.writeDB.Conn(t.Context())
	require.NoError(t, err)
	defer conn.Close()
	small, err := sqliteFitsNativeAnalyze(t.Context(), conn)
	require.NoError(t, err)
	require.False(t, small, "fixture must take the sampled planner pass")
}

// A WITHOUT ROWID table has no rowid to sample by, but its planner
// statistics matter as much as any other table's. Native ANALYZE records its
// primary key under the table's own name and each other index under its
// name, with no table-only row; the sampled pass must write the same shape.
func TestOptimizePlannerStatsSamplesWithoutRowidTables(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store, _, _ := newAssetPlanStore(t, true)
	requireSampledPass(t, store)

	rows, err := store.writeDB.QueryContext(t.Context(),
		`SELECT name FROM pragma_table_list WHERE schema = 'main' AND wr = 1
		 ORDER BY name`)
	require.NoError(t, err)
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Contains(t, tables, "asset_holding")

	checked := 0
	for _, table := range tables {
		var populated int
		require.NoError(t, store.writeDB.QueryRowContext(t.Context(),
			`SELECT EXISTS (SELECT 1 FROM main."`+table+`")`,
		).Scan(&populated))
		if populated == 0 {
			continue
		}
		checked++
		stats := map[string]string{}
		statRows, err := store.writeDB.QueryContext(t.Context(),
			`SELECT COALESCE(idx, ''), stat FROM sqlite_stat1 WHERE tbl = ?`,
			table)
		require.NoError(t, err)
		for statRows.Next() {
			var idx, stat string
			require.NoError(t, statRows.Scan(&idx, &stat))
			stats[idx] = stat
		}
		require.NoError(t, statRows.Err())
		require.NoError(t, statRows.Close())
		assert.NotContains(t, stats, "",
			"%s: a WITHOUT ROWID table has no table-only statistics row", table)
		want := []string{table}
		indexes, err := store.writeDB.QueryContext(t.Context(),
			`SELECT name FROM pragma_index_list(?) WHERE origin <> 'pk'`, table)
		require.NoError(t, err)
		for indexes.Next() {
			var name string
			require.NoError(t, indexes.Scan(&name))
			want = append(want, name)
		}
		require.NoError(t, indexes.Err())
		require.NoError(t, indexes.Close())
		for _, idx := range want {
			stat, ok := stats[idx]
			if !assert.True(t, ok, "%s: no statistics for %s", table, idx) {
				continue
			}
			count, err := strconv.ParseInt(strings.Fields(stat)[0], 10, 64)
			require.NoError(t, err)
			assert.Positive(t, count, "%s: %s = %q", table, idx, stat)
		}
	}
	require.Positive(t, checked)

	var pk string
	require.NoError(t, store.writeDB.QueryRowContext(t.Context(),
		`SELECT stat FROM sqlite_stat1
		 WHERE tbl = 'asset_holding' AND idx = 'asset_holding'`,
	).Scan(&pk))
	fields := strings.Fields(pk)
	require.Len(t, fields, 3, "asset_holding primary key: %q", pk)
	assert.Equal(t, "1", fields[2],
		"(utxo_id, asset_id) is unique: %q", pk)
}

// A database indexed from genesis is thousands of times this fixture, so the
// statistics the pass wrote are scaled up as the catch-up rescale scales them.
// The utxo and utxo_spend rows are a Preprod API database's. Without any
// asset_holding statistics SQLite assumes the table is small, and reads every
// holding to find the few whose outputs fall in the slot range.
func TestAssetHoldingChangeDrivesFromSlotRangeAtScale(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store, _, _ := newAssetPlanStore(t, true)
	requireSampledPass(t, store)
	ctx := t.Context()
	conn, err := store.writeDB.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	stat1, err := readStat1(ctx, conn)
	require.NoError(t, err)
	growth := float64(44588544) / float64(assetPlanUtxos)
	for _, row := range stat1 {
		if row.count == 0 {
			continue
		}
		_, err := conn.ExecContext(ctx,
			"UPDATE sqlite_stat1 SET stat = ? WHERE rowid = ?",
			scaleStat1(row, growth), row.rowid)
		require.NoError(t, err)
	}
	_, err = conn.ExecContext(ctx,
		"DELETE FROM sqlite_stat1 WHERE tbl IN ('utxo', 'utxo_spend')")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `INSERT INTO sqlite_stat1 (tbl, idx, stat)
VALUES ('utxo', NULL, '44588544'),
       ('utxo', 'idx_utxo_added_slot', '40525056 6'),
       ('utxo_spend', NULL, '34043295'),
       ('utxo_spend', 'idx_utxo_spend_slot', '26827200 4'),
       ('utxo_spend', 'idx_utxo_spend_spender_tx_id', '32777584 2')`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "DELETE FROM sqlite_stat4")
	if err != nil {
		require.ErrorContains(t, err, "no such table")
	}
	require.NoError(t, reloadStatistics(ctx, conn))

	for _, read := range []struct{ label, query, index string }{
		{"added", assetHoldingAddedQuery, "idx_utxo_added_slot"},
		{"spent", assetHoldingSpentQuery, "idx_utxo_spend_slot"},
	} {
		plan := queryPlanConn(t, conn, read.query, 100, 200)
		for _, line := range planLines(plan) {
			step := strings.TrimLeft(line, "|-` ")
			assert.False(t, strings.HasPrefix(step, "SCAN "),
				"%s holdings read scans a table:\n%s", read.label, plan)
		}
		assert.Contains(t, plan, read.index,
			"%s holdings read does not drive from its slot range", read.label)
	}
}

// queryPlanConn is queryPlan on a held connection.
func queryPlanConn(
	t *testing.T,
	conn *sql.Conn,
	query string,
	args ...any,
) string {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+query, args...)
	require.NoError(t, err)
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notUsed, &detail))
		lines = append(lines, detail)
	}
	require.NoError(t, rows.Err())
	return strings.Join(lines, "\n")
}

// A zero entry count stays zero under any rescale, so a catch-up pass
// analyzes such an entry again once its index holds rows. MAX(rowid) cannot
// tell whether a WITHOUT ROWID table holds rows; its entries must still be
// retaken.
func TestPlannerStatsCatchUpRetakesEmptyWithoutRowidEntries(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	store, _, _ := newAssetPlanStore(t, false)
	requireSampledPass(t, store)
	ctx := t.Context()
	_, err := store.writeDB.ExecContext(ctx, `ANALYZE main.sqlite_schema;
INSERT INTO sqlite_stat1 (tbl, idx, stat)
VALUES ('asset_holding', 'idx_asset_holding_asset_id', '0 0')`)
	require.NoError(t, err)

	result, err := store.OptimizePlannerStatsContext(
		ctx, PlannerStatsTriggerCatchUp,
	)
	require.NoError(t, err)
	assert.True(t, result.Changed)
	var stat string
	require.NoError(t, store.writeDB.QueryRowContext(ctx,
		`SELECT stat FROM sqlite_stat1
		 WHERE tbl = 'asset_holding' AND idx = 'idx_asset_holding_asset_id'`,
	).Scan(&stat))
	count, err := strconv.ParseInt(strings.Fields(stat)[0], 10, 64)
	require.NoError(t, err)
	assert.Positive(t, count, "idx_asset_holding_asset_id = %q", stat)
}

// Holdings cluster as they do on chain: most outputs carry one of a few early,
// widely held assets, whose ids are below every other, plus one or two assets
// of a collection that nearby outputs share. The sampled statistics must stay
// within a factor of two of native ANALYZE's, both the entry counts and the
// entries per key: an inflated average steers asset reads off
// idx_asset_holding_asset_id.
func TestOptimizePlannerStatsEstimatesClusteredHoldings(t *testing.T) {
	skipPlanTestUnderRace(t)
	t.Parallel()
	const utxos = 100000
	store := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	for _, query := range []string{
		`INSERT INTO "transaction" (id, hash) SELECT i, randomblob(32) FROM n`,
		`INSERT INTO utxo
    (id, tx_id, output_idx, credential_tag, staking_key, added_slot, amount)
SELECT i, i, 0, 0, randomblob(28), i, '1' FROM n`,
		`INSERT INTO asset_identity (id, policy_id, name)
SELECT i, randomblob(28), CAST(printf('a%07d', i) AS BLOB) FROM n
WHERE i <= 25011`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT i, i % 10 + 1, '7' FROM n WHERE i % 10 <> 0`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT i, (i / 20) * 5 + k + 11, '1000000' FROM n JOIN (
    SELECT 0 AS k UNION ALL SELECT 1
) ON k <= i % 2`,
	} {
		_, err := store.writeDB.Exec(`WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ` +
			strconv.Itoa(utxos) + `) ` + query)
		require.NoError(t, err, query)
	}
	requireSampledPass(t, store)
	_, err := store.OptimizePlannerStatsContext(
		t.Context(), PlannerStatsTriggerStartup,
	)
	require.NoError(t, err)

	native := filepath.Join(t.TempDir(), "native.sqlite")
	_, err = store.writeDB.Exec(`VACUUM INTO '` + native + `'`)
	require.NoError(t, err)
	copied, err := sql.Open("sqlite", native)
	require.NoError(t, err)
	defer copied.Close()
	_, err = copied.Exec("ANALYZE asset_holding")
	require.NoError(t, err)

	stats := func(db *sql.DB) map[string][]string {
		rows, err := db.Query(`SELECT COALESCE(idx, ''), stat
FROM sqlite_stat1 WHERE tbl = 'asset_holding'`)
		require.NoError(t, err)
		defer rows.Close()
		out := map[string][]string{}
		for rows.Next() {
			var idx, stat string
			require.NoError(t, rows.Scan(&idx, &stat))
			out[idx] = strings.Fields(stat)
		}
		require.NoError(t, rows.Err())
		return out
	}
	sampled, want := stats(store.writeDB), stats(copied)
	require.Len(t, want, 2)
	for idx, wantFields := range want {
		got := sampled[idx]
		require.Len(t, got, len(wantFields), "%s: %v", idx, got)
		for i := range wantFields {
			g, err := strconv.ParseFloat(got[i], 64)
			require.NoError(t, err)
			w, err := strconv.ParseFloat(wantFields[i], 64)
			require.NoError(t, err)
			assert.True(t, g <= 2*w && w <= 2*g,
				"%s field %d: sampled %v, native %v", idx, i, got, wantFields)
		}
		t.Logf("%s: sampled %v, native %v", idx, got, wantFields)
	}
}
