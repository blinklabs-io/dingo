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
	"fmt"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// newImportedLedgerStatsStore returns a store whose planner statistics were
// gathered while the spend table was empty, as after a ledger-state import,
// and which has since spent an output. The spends do not grow utxo enough for
// the incremental refresh to re-analyze it. It returns the spender's id.
func newImportedLedgerStatsStore(t *testing.T) (*Store, int64) {
	t.Helper()
	store := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.Exec(query, args...)
		require.NoError(t, err, query)
	}
	exec(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000
)
INSERT INTO "transaction" (id, hash) SELECT i, randomblob(32) FROM n`)
	exec(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000
)
INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key,
     added_slot, amount)
SELECT i, 0, i % 2, randomblob(28), 1, '1' FROM n`)
	exec("ANALYZE")

	spender := []byte(fmt.Sprintf("%032d", 1))
	spenderID := testutil.InsertAppliedTransaction(t, store.writeDB,
		testutil.AppliedTransaction{Hash: spender, Slot: 10})
	exec(
		"INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) VALUES (1, ?, 10)",
		spenderID,
	)
	require.NoError(t, store.refreshReadPool(context.Background()))
	return store, spenderID
}

func writeQueryPlan(
	t *testing.T,
	store *Store,
	query string,
	args ...any,
) string {
	t.Helper()
	rows, err := store.writeDB.QueryContext(
		context.Background(), "EXPLAIN QUERY PLAN "+query, args...,
	)
	require.NoError(t, err)
	var details []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notUsed, &detail))
		details = append(details, detail)
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	return strings.Join(details, "\n")
}

// Statistics gathered while the spend table was empty describe its spender
// index as holding nothing, and a one-hash rollback statement must still
// search that index rather than scan the spend table.
func TestRollbackSpenderLookupsSearchIndexUnderImportStatistics(
	t *testing.T,
) {
	t.Parallel()
	store, spenderID := newImportedLedgerStatsStore(t)
	stakeRefs, err := store.rollbackSpentStakeRefsQuery(
		context.Background(), store.writeDB, 1,
	)
	require.NoError(t, err)
	for name, query := range map[string]string{
		"stake refs": stakeRefs,
		"unspend":    "DELETE FROM utxo_spend WHERE spender_tx_id IN (?)",
	} {
		plan := writeQueryPlan(t, store, query, spenderID)
		require.NotContains(t, plan, "SCAN",
			"%s must not scan, plan:\n%s", name, plan)
		require.Contains(t, plan, "idx_utxo_spend_spender_tx_id",
			"%s must search the spender index, plan:\n%s", name, plan)
	}
}
