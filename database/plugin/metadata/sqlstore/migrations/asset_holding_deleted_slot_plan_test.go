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
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type holdingDeletedSlotFixture struct {
	db       *sql.DB
	capture  *queryCapture
	backfill Backfill
}

// newHoldingDeletedSlotFixture opens a capturing SQLite database at the
// schema the asset-holding-deleted-slot migration starts from, with its
// expand phase applied, and returns the registry's own backfill callback.
// Output ids and holdings:
//
//	10 spent(40): assets 1,2   11 live: 1,2   12 spent(41): 1
//	13 live: 1                 14 spent(42): 2   15 NULL: 1
//	16 no utxo row: 1          17 spent(43): 1,2
func newHoldingDeletedSlotFixture(t *testing.T) *holdingDeletedSlotFixture {
	t.Helper()
	registry, err := SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(
		registry,
		func(m Migration) bool {
			return m.Name == assetHoldingDeletedSlotSchemaRelease
		},
	)
	require.GreaterOrEqual(t, index, 0)
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	SeedMigratedPrefix(t, path, index)
	capture := &queryCapture{}
	db := sql.OpenDB(captureConnector{
		dsn:     "file:" + path + "?" + testDBPragmas,
		capture: capture,
	})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, statement := range registry[index].SQL["sqlite"].Expand {
		_, err := db.Exec(statement)
		require.NoError(t, err, statement)
	}
	for _, statement := range []string{
		`INSERT INTO "transaction" (id, hash) VALUES (1, x'01')`,
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, deleted_slot)
VALUES (10, 1, 0, 5, 40), (11, 1, 1, 5, 0), (12, 1, 2, 5, 41),
       (13, 1, 3, 5, 0), (14, 1, 4, 5, 42), (15, 1, 5, 5, NULL),
       (17, 1, 7, 5, 43)`,
		`INSERT INTO asset_identity (id, policy_id, name)
VALUES (1, x'aa', x''), (2, x'bb', x'01')`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount)
VALUES (10, 1, '1'), (10, 2, '2'), (11, 1, '3'), (11, 2, '4'),
       (12, 1, '5'), (13, 1, '6'), (14, 2, '7'), (15, 1, '8'),
       (16, 1, '9'), (17, 1, '10'), (17, 2, '11')`,
	} {
		_, err := db.Exec(statement)
		require.NoError(t, err, statement)
	}
	require.NotNil(t, registry[index].Backfill)
	return &holdingDeletedSlotFixture{
		db:       db,
		capture:  capture,
		backfill: registry[index].Backfill,
	}
}

// holdingSlots returns "utxo_id/asset_id" to deleted_slot, with -1 for NULL.
func (f *holdingDeletedSlotFixture) holdingSlots(
	t *testing.T,
) map[string]int64 {
	t.Helper()
	rows, err := f.db.Query(
		`SELECT utxo_id, asset_id, deleted_slot FROM asset_holding`,
	)
	require.NoError(t, err)
	defer rows.Close()
	got := map[string]int64{}
	for rows.Next() {
		var utxoID, assetID int64
		var slot sql.NullInt64
		require.NoError(t, rows.Scan(&utxoID, &assetID, &slot))
		value := int64(-1)
		if slot.Valid {
			value = slot.Int64
		}
		got[strconv.FormatInt(utxoID, 10)+"/"+
			strconv.FormatInt(assetID, 10)] = value
	}
	require.NoError(t, rows.Err())
	return got
}

func (f *holdingDeletedSlotFixture) runBatch(
	t *testing.T,
	cursor string,
	limit int,
	commit bool,
) BatchResult {
	t.Helper()
	tx, err := f.db.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	result, err := f.backfill(context.Background(), Batch{
		Tx:     tx,
		Cursor: cursor,
		Limit:  limit,
		Rebind: func(q string) string { return q },
	})
	require.NoError(t, err)
	if commit {
		require.NoError(t, tx.Commit())
	} else {
		require.NoError(t, tx.Rollback())
	}
	return result
}

// The update must read the output once per holding, through the join, with no
// correlated subquery per holding.
func TestAssetHoldingDeletedSlotBackfillReadsOutputOnce(t *testing.T) {
	t.Parallel()
	f := newHoldingDeletedSlotFixture(t)
	f.runBatch(t, "", 100, true)
	var checked int
	for i, query := range f.capture.queries {
		if !strings.Contains(query, "UPDATE asset_holding") {
			continue
		}
		args := make([]any, len(f.capture.args[i]))
		for n, arg := range f.capture.args[i] {
			args[n] = arg.Value
		}
		rows, err := f.db.Query("EXPLAIN QUERY PLAN "+query, args...)
		require.NoError(t, err)
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			plan = append(plan, detail)
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		joined := strings.Join(plan, "\n")
		require.NotContains(t, joined, "SUBQUERY", joined)
		utxoReads := 0
		for _, detail := range plan {
			if strings.Contains(detail, " u ") ||
				strings.HasSuffix(detail, " u") ||
				strings.Contains(detail, "TABLE utxo") {
				utxoReads++
			}
		}
		require.Equal(t, 1, utxoReads, "utxo reads in plan:\n%s", joined)
		require.NotContains(t, joined, "SCAN u", joined)
		checked++
	}
	require.Equal(t, 1, checked, "plan the UPDATE the batch executed")
}

func TestAssetHoldingDeletedSlotBackfillStates(t *testing.T) {
	t.Parallel()
	f := newHoldingDeletedSlotFixture(t)
	result := f.runBatch(t, "", 100, true)
	require.False(t, result.Done)
	require.Equal(t, "17", result.Cursor)
	// Rows rewritten: spent 10(x2), 12, 14, 17(x2) and NULL 15; live
	// holdings and the output-less holding are not matched.
	require.Equal(t, int64(7), result.Rows)
	require.Equal(t, map[string]int64{
		"10/1": 40, "10/2": 40, "11/1": 0, "11/2": 0,
		"12/1": 41, "13/1": 0, "14/2": 42, "15/1": -1,
		"16/1": 0, "17/1": 43, "17/2": 43,
	}, f.holdingSlots(t))
	done := f.runBatch(t, result.Cursor, 100, true)
	require.True(t, done.Done)
	require.Equal(t, "17", done.Cursor)
}

func TestAssetHoldingDeletedSlotBackfillBoundsRange(t *testing.T) {
	t.Parallel()
	f := newHoldingDeletedSlotFixture(t)
	// Cursor 10 excludes holdings of output 10; limit 4 covers
	// (10,13] by holding count: 11/1, 11/2, 12/1, 13/1.
	result := f.runBatch(t, "10", 4, true)
	require.Equal(t, "13", result.Cursor)
	require.Equal(t, int64(1), result.Rows)
	got := f.holdingSlots(t)
	require.Equal(t, int64(0), got["10/1"], "at or below cursor")
	require.Equal(t, int64(0), got["10/2"], "at or below cursor")
	require.Equal(t, int64(41), got["12/1"])
	require.Equal(t, int64(0), got["14/2"], "above the range")
	require.Equal(t, int64(0), got["17/1"], "above the range")
}

func TestAssetHoldingDeletedSlotBackfillRollbackAndResume(t *testing.T) {
	t.Parallel()
	f := newHoldingDeletedSlotFixture(t)
	// An interrupted batch leaves nothing behind.
	first := f.runBatch(t, "", 3, false)
	for key, slot := range f.holdingSlots(t) {
		require.Equal(t, int64(0), slot, key)
	}
	// Resuming from the same cursor repeats the batch exactly.
	again := f.runBatch(t, "", 3, true)
	require.Equal(t, first, again)
	require.Equal(t, "11", again.Cursor)
	// Resume from the committed cursor until done.
	cursor := again.Cursor
	for range 10 {
		next := f.runBatch(t, cursor, 3, true)
		if next.Done {
			break
		}
		cursor = next.Cursor
	}
	require.Equal(t, map[string]int64{
		"10/1": 40, "10/2": 40, "11/1": 0, "11/2": 0,
		"12/1": 41, "13/1": 0, "14/2": 42, "15/1": -1,
		"16/1": 0, "17/1": 43, "17/2": 43,
	}, f.holdingSlots(t))
}

// The statement Postgres and MySQL run must produce the same rows, cursor and
// affected count as the SQLite join for every cursor and limit, so each is run
// against its own copy of the same fixture.
func TestAssetHoldingDeletedSlotCorrelatedUpdateMatchesJoin(t *testing.T) {
	t.Parallel()
	for _, window := range []struct {
		cursor string
		limit  int
	}{{"", 100}, {"10", 4}, {"13", 100}} {
		joined := newHoldingDeletedSlotFixture(t)
		correlated := newHoldingDeletedSlotFixture(t)
		run := func(
			f *holdingDeletedSlotFixture,
			update string,
		) BatchResult {
			tx, err := f.db.BeginTx(context.Background(), nil)
			require.NoError(t, err)
			result, err := runAssetHoldingDeletedSlotBatch(
				context.Background(),
				Batch{
					Tx:     tx,
					Cursor: window.cursor,
					Limit:  window.limit,
					Rebind: func(q string) string { return q },
				},
				update,
			)
			require.NoError(t, err)
			require.NoError(t, tx.Commit())
			return result
		}
		want := run(joined, assetHoldingDeletedSlotJoinUpdate)
		got := run(correlated, assetHoldingDeletedSlotCorrelatedUpdate)
		require.Equal(t, want, got, "cursor %q limit %d", window.cursor, window.limit)
		require.Equal(
			t,
			joined.holdingSlots(t),
			correlated.holdingSlots(t),
			"cursor %q limit %d", window.cursor, window.limit,
		)
	}
}
