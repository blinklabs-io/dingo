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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAssetHoldingBackfillBoundsJoinDrivers(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "metadata.sqlite")
	SeedMigratedPrefix(t, path, 72)
	capture := &queryCapture{}
	db := sql.OpenDB(
		captureConnector{
			dsn:     "file:" + path + "?" + testDBPragmas,
			capture: capture,
		},
	)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	registry, err := SQLiteRegistry()
	require.NoError(t, err)
	index := slices.IndexFunc(
		registry,
		func(m Migration) bool { return m.Name == assetIdentityHoldingsSchemaRelease },
	)
	require.GreaterOrEqual(t, index, 0)
	for _, statement := range registry[index].SQL["sqlite"].Expand {
		_, err := db.Exec(statement)
		require.NoError(t, err)
	}
	for _, statement := range []string{
		`INSERT INTO utxo (id,tx_id,output_idx,amount) VALUES (1,1,0,'1'),(2,1,1,'1'),(3,1,2,'1')`,
		`INSERT INTO asset (utxo_id,policy_id,name,amount) VALUES (1,x'01',x'02','3'),(2,x'01',x'02','4'),(3,x'01',x'02','5')`,
		`ANALYZE`,
		// Legacy statistics describe retained history, while the new holdings
		// table has no statistics until copying finishes.
		`UPDATE sqlite_stat1 SET stat='1000000000 8' WHERE tbl='asset'`,
		`UPDATE sqlite_stat1 SET stat='1000000 1' WHERE tbl='utxo'`,
		`ANALYZE sqlite_schema`,
	} {
		_, err := db.Exec(statement)
		require.NoError(t, err, statement)
	}
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	result, err := registry[index].Backfill(context.Background(), Batch{
		Tx: tx, Limit: 2, Rebind: func(q string) string { return q },
	})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.Equal(t, int64(2), result.Rows)
	require.False(t, result.Done)
	var checked int
	for i, query := range capture.queries {
		if !strings.Contains(query, "INSERT INTO asset_holding") &&
			!strings.Contains(query, "JOIN asset_holding AS h") {
			continue
		}
		args := make([]any, len(capture.args[i]))
		for n, arg := range capture.args[i] {
			args[n] = arg.Value
		}
		rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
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
		require.NotEmpty(t, plan)
		require.Contains(
			t,
			plan[0],
			"SEARCH a USING INTEGER PRIMARY KEY (rowid>? AND rowid<?)",
			"%v",
			plan,
		)
		joined := strings.Join(plan, "\n")
		require.NotContains(t, joined, "SCAN u", joined)
		require.NotContains(t, joined, "SCAN h", joined)
		checked++
	}
	require.Equal(
		t,
		2,
		checked,
		"plan both statements the actual batch executed",
	)
}
