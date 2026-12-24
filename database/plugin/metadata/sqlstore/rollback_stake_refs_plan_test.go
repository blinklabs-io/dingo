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

// importedUtxoRows is the size of the never-spent UTxO set analyzed before
// any spend exists, the shape a ledger-state import leaves behind.
const importedUtxoRows = 2000

// newImportStatsStore returns a store whose spend statistics were taken over
// a spend table in which one spender covers every row and are now stale:
// idx_utxo_spend_spender_tx_id is recorded as a single value covering the
// whole table, and the spends added afterwards do not grow the table enough
// for the incremental refresh to revisit it. The fixture writes that
// statistic itself rather than relying on ANALYZE to produce it, so the test
// keeps exercising the worst case if the index stops analyzing that way.
func newImportStatsStore(t *testing.T, spenders int) (*Store, []int64) {
	t.Helper()
	store := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := store.writeDB.Exec(query, args...)
		require.NoError(t, err, query)
	}
	exec(fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO "transaction" (id, hash) SELECT i, randomblob(32) FROM n`,
		importedUtxoRows))
	exec(fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id,
     added_slot, amount)
SELECT i, 0, i %% 2, i, 1, '1' FROM n`,
		importedUtxoRows))
	exec(`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
SELECT id, 1, 1 FROM utxo`)
	exec("ANALYZE")
	exec(`DELETE FROM utxo_spend`)
	exec(
		`UPDATE sqlite_stat1 SET stat = ? WHERE idx = 'idx_utxo_spend_spender_tx_id'`,
		fmt.Sprintf("%d %d", importedUtxoRows, importedUtxoRows),
	)

	ids := make([]int64, 0, spenders)
	for i := range spenders {
		hash := []byte(fmt.Sprintf("%032d", i))
		id := testutil.InsertAppliedTransaction(t, store.writeDB,
			testutil.AppliedTransaction{Hash: hash, Slot: 10})
		ids = append(ids, id)
		exec(
			`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (?, ?, 10)`,
			i+1,
			id,
		)
	}
	require.NoError(t, store.refreshReadPool(context.Background()))

	var stat string
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT stat FROM sqlite_stat1 WHERE idx = 'idx_utxo_spend_spender_tx_id'`,
	).Scan(&stat))
	want := fmt.Sprintf("%d %d", importedUtxoRows, importedUtxoRows)
	require.Equal(
		t,
		want,
		stat,
		"idx_utxo_spend_spender_tx_id statistics must describe the single-spender table",
	)
	return store, ids
}

func explainQueryPlan(
	t *testing.T,
	store *Store,
	query string,
	args ...any,
) string {
	t.Helper()
	rows, err := store.readDB.QueryContext(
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

// A rollback whose chunk holds a single transaction hash could plan this
// lookup as a pass over every spend row when the spender column is recorded as
// one value. On a mainnet-sized table that holds the ledger write lock for
// tens of seconds per rollback. The lookup must search the spender index
// whatever the statistics say.
func TestRollbackSpentStakeRefsQuerySearchesSpenderIndex(t *testing.T) {
	t.Parallel()
	store, ids := newImportStatsStore(t, 3)
	ctx := context.Background()
	for _, n := range []int{1, 3} {
		query, err := store.rollbackSpentStakeRefsQuery(ctx, store.readDB, n)
		require.NoError(t, err)
		args := make([]any, n)
		for i := range n {
			args[i] = ids[i]
		}
		plan := explainQueryPlan(t, store, query, args...)
		require.NotContains(t, plan, "SCAN",
			"%d spender(s) must not scan, plan:\n%s", n, plan)
		require.Contains(t, plan, "idx_utxo_spend_spender_tx_id",
			"%d spender(s) must search the spender index, plan:\n%s", n, plan)
	}
}

// legacyDistinctSpentStakeRefsQuery is the statement the rollback stake
// lookup used before it named the spender index and moved DISTINCT into Go.
func legacyDistinctSpentStakeRefsQuery(n int) string {
	return `
SELECT DISTINCT utxo.credential_tag, ` + utxoStakingKeyExpr + ` FROM utxo` +
		utxoSpentJoin + `
WHERE s.spender_tx_id IN (` + bindPlaceholders(n) + `)`
}

// The rewritten lookup, deduplicated in Go, must return exactly the
// credential set the DISTINCT statement returned, including repeated
// credentials and a staking key shared by both credential tags.
func TestRollbackSpentStakeRefsMatchLegacyDistinct(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keyA := make([]byte, 28)
	keyA[0] = 0xAA
	keyB := make([]byte, 28)
	keyB[0] = 0xBB
	var spenderIDs []int64
	for i := 1; i <= 3; i++ {
		id := testutil.InsertAppliedTransaction(t, store.writeDB,
			testutil.AppliedTransaction{
				Hash: []byte(fmt.Sprintf("%032d", i)), Slot: 10,
			})
		spenderIDs = append(spenderIDs, id)
	}
	spender1, spender2, other := spenderIDs[0], spenderIDs[1], spenderIDs[2]
	rows := []struct {
		spender any
		tag     int64
		key     []byte
	}{
		{spender1, 0, keyA},
		{spender1, 0, keyA}, // repeat within one spender
		{spender2, 0, keyA}, // repeat across spenders
		{spender2, 1, keyA}, // same key, other credential tag
		{spender2, 0, keyB},
		{other, 1, keyB}, // spent by a transaction not rolled back
		{nil, 0, keyB},   // unspent
	}
	for i, row := range rows {
		result, err := store.writeDB.Exec(
			`INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id, added_slot, amount)
VALUES (?, 0, ?, ?, 1, '1')`,
			testutil.TransactionID(t, store.writeDB, []byte{byte(i)}),
			row.tag, testutil.CredentialID(t, store.writeDB, row.key),
		)
		require.NoError(t, err)
		if row.spender != nil {
			utxoID, err := result.LastInsertId()
			require.NoError(t, err)
			_, err = store.writeDB.Exec(
				`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (?, ?, 0)`, utxoID, row.spender)
			require.NoError(t, err)
		}
	}

	ctx := context.Background()
	args := []any{spender1, spender2}
	query, err := store.rollbackSpentStakeRefsQuery(
		ctx,
		store.writeDB,
		len(args),
	)
	require.NoError(t, err)
	got, err := queryStakeRefs(ctx, store.writeDB, query, args...)
	require.NoError(t, err)
	want, err := queryStakeRefs(
		ctx,
		store.writeDB,
		legacyDistinctSpentStakeRefsQuery(len(args)),
		args...,
	)
	require.NoError(t, err)
	require.ElementsMatch(t, want, mergeStakeCredentialRefs(got))
	require.Len(t, want, 3)
}

// The spender index is deferred, so it is absent while a bulk-load rebuild
// is pending. The lookup must still run then rather than fail the rollback
// on an INDEXED BY naming a missing index.
func TestRollbackSpentStakeRefsQueryWithoutSpenderIndex(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	_, err := store.writeDB.Exec(
		"DROP INDEX " + rollbackSpentStakeRefsIndex.Name,
	)
	require.NoError(t, err)

	ctx := context.Background()
	query, err := store.rollbackSpentStakeRefsQuery(ctx, store.writeDB, 1)
	require.NoError(t, err)
	require.NotContains(t, query, "INDEXED BY")
	_, err = queryStakeRefs(ctx, store.writeDB, query, int64(-1))
	require.NoError(t, err)
}

// The rollback sweep refreshes each affected credential's live stake with a
// full scan of its UTxOs while the ledger write lock is held. The stake lookup
// returns one row per spent UTxO, so the sweep must deduplicate before the
// refresh: a credential with several UTxOs spent by rolled-back transactions
// is scanned once.
func TestDeleteTransactionsAfterSlotRefreshesEachCredentialOnce(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	keyA := make([]byte, 28)
	keyA[0] = 0xAA
	keyB := make([]byte, 28)
	keyB[0] = 0xBB
	spender := testutil.InsertAppliedTransaction(t, store.writeDB,
		testutil.AppliedTransaction{
			Hash: []byte(fmt.Sprintf("%032d", 1)), Slot: 10,
		})
	for i, key := range [][]byte{keyA, keyA, keyB} {
		result, err := store.writeDB.Exec(
			`INSERT INTO utxo
    (tx_id, output_idx, credential_tag, staking_key_id, added_slot, amount)
VALUES (?, 0, 0, ?, 1, '1')`,
			testutil.TransactionID(t, store.writeDB, []byte{byte(i)}),
			testutil.CredentialID(t, store.writeDB, key),
		)
		require.NoError(t, err)
		utxoID, err := result.LastInsertId()
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (?, ?, 10)`, utxoID, spender)
		require.NoError(t, err)
	}

	before := store.sumCredentialUtxoStakeCalls.Load()
	require.NoError(t, store.DeleteTransactionsAfterSlot(5, nil))
	require.Equal(
		t,
		before+2,
		store.sumCredentialUtxoStakeCalls.Load(),
		"two distinct credentials must be refreshed once each",
	)
}

// "transaction".id is AUTOINCREMENT so that utxo.tx_id, spender_tx_id and the
// edge tables, which name a transaction by id, cannot come to name a
// different transaction after a rollback deletes its row. A rolled-back
// transaction applied again takes a new id, and the output it spent is
// unspent rather than silently re-bound to the new row.
func TestRollbackAndReapplyNeverReusesTransactionID(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := []byte(fmt.Sprintf("%032d", 1))
	insert := func() int64 {
		t.Helper()
		id, _, err := store.insertTransactionUnbatched(
			context.Background(), store.writeDB,
			hash, nil, nil, 10, 0, "0", "0", "0", 0, true, nil,
		)
		require.NoError(t, err)
		return id
	}
	first := insert()
	result, err := store.writeDB.Exec(
		`INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, 0, 1, '1')`,
		testutil.TransactionID(t, store.writeDB, bytes32(0x44)),
	)
	require.NoError(t, err)
	utxoID, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (?, ?, 10)`, utxoID, first)
	require.NoError(t, err)

	require.NoError(t, store.DeleteTransactionsAfterSlot(5, nil))
	second := insert()
	require.Greater(t, second, first, "a deleted transaction id must not be reused")

	var spends int
	require.NoError(t, store.writeDB.QueryRow(
		"SELECT COUNT(*) FROM utxo_spend").Scan(&spends))
	require.Zero(t, spends, "rollback must unspend the output")
}
