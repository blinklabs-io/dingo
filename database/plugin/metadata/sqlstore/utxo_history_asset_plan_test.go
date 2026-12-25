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
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

const historyAssetUtxos = 20_000

// seedHistoryAssetUtxos inserts n outputs created at slot i, every fifth one
// spent, and two assets: asset 1 (policy p1, name n1) held by outputs 7 and
// 9, asset 2 (policy p1, name n2) held by output 11, and asset 3 (policy p2)
// held by every output.
func seedHistoryAssetUtxos(t *testing.T, store *Store, n int, analyze bool) {
	t.Helper()
	for _, statement := range []string{
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO "transaction" (id, hash) SELECT i, randomblob(32) FROM n`, n),
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO utxo
    (id, tx_id, output_idx, credential_tag, staking_key, added_slot,
     created_slot, created_block_index, amount)
SELECT i, i, 0, 0, randomblob(28), i, i, 0, '1' FROM n`, n),
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 5 UNION ALL SELECT i + 5 FROM n WHERE i + 5 <= %d
)
INSERT INTO utxo_spend (utxo_id, slot) SELECT i, i + 1 FROM n`, n),
		`INSERT INTO asset_identity (id, policy_id, name) VALUES
    (1, x'7031', x'6e31'), (2, x'7031', x'6e32'), (3, x'7032', x'6e31')`,
		`INSERT INTO asset_holding (utxo_id, asset_id, amount) VALUES
    (7, 1, '1'), (9, 1, '1'), (10, 1, '1'), (11, 2, '1')`,
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT i, 3, '1' FROM n`, n),
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	if analyze {
		_, err := store.writeDB.Exec("ANALYZE")
		require.NoError(t, err)
	}
	require.NoError(t, store.refreshReadPool(t.Context()))
}

// Kupo reads an asset pattern as a history query over every address. The
// asset's holdings are a handful among all outputs ever created, so the read
// must start from the asset's rows in idx_asset_holding_asset_id and reach
// utxo by primary key; walking the creation order and probing the holdings of
// each output visits every output before the first match.
func TestUtxoHistoryAssetFilterDrivesFromAssetHoldings(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	for _, analyze := range []bool{false, true} {
		t.Run(fmt.Sprintf("analyze=%t", analyze), func(t *testing.T) {
			t.Parallel()
			assertHistoryAssetPlans(t, analyze)
		})
	}
}

// A policy held by most outputs is read in creation order from the cursor,
// stopping at the page limit. Reading all of its holdings first would cost
// every page a read and sort of every holder, and Kupo pages 512 rows at a
// time, so paging the asset would be quadratic in its holders.
func TestUtxoHistoryCommonAssetPagesFromCursor(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	store, recorder := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, historyAssetUtxos, true)
	for label, descending := range map[string]bool{
		"oldest first": false, "newest first": true,
	} {
		query := models.UtxoHistoryQuery{
			MatchAllAddresses: true,
			FilterByAsset:     true,
			AssetPolicyID:     []byte("p2"),
			Limit:             512,
			Descending:        descending,
			After: &models.UtxoOrderingCursor{
				Slot: historyAssetUtxos / 2, TxId: make([]byte, 32),
			},
		}
		mark := len(recorder.snapshot())
		_, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		var statement string
		for _, recorded := range recorder.snapshot()[mark:] {
			if strings.Contains(recorded, "created_transaction") {
				statement = recorded
			}
		}
		require.NotEmpty(t, statement, label)
		args := make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = []byte("p2")
		}
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.NotContains(t, plan, "LIST SUBQUERY",
			"%s reads every holding of the asset.\nplan: %s", label, plan)
		require.Contains(t, plan, "idx_utxo_created_position",
			"%s must read the creation order.\nplan: %s", label, plan)
	}
}

// A creation bound narrows the page to a window of the creation index, which
// the creation order seeks, but the holdings path still reads every holding
// of the asset on every page. An asset held by far more outputs than
// historyAssetHoldingsBound therefore pages in creation order however few of
// its holders fall inside the window.
func TestUtxoHistoryCreatedWindowDoesNotMakeDenseAssetRare(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	store, recorder := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, historyAssetUtxos, true)
	utxoStatement := regexp.MustCompile(`\bFROM utxo\b`)
	window := uint64(historyAssetUtxos - 100)
	for label, query := range map[string]models.UtxoHistoryQuery{
		"created_after": {CreatedAfter: &window},
		"created_before": {
			CreatedBefore: &window, Descending: true,
		},
	} {
		query.MatchAllAddresses = true
		query.FilterByAsset = true
		query.AssetPolicyID = []byte("p2")
		query.Limit = 512
		mark := len(recorder.snapshot())
		rows, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		require.NotEmpty(t, rows, label)
		var statement string
		for _, recorded := range recorder.snapshot()[mark:] {
			if utxoStatement.MatchString(recorded) &&
				strings.Contains(recorded, "created_transaction") {
				statement = recorded
			}
		}
		require.NotEmpty(t, statement, label)
		args := make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = int64(window)
		}
		args[0] = []byte("p2")
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.NotContains(t, plan, "LIST SUBQUERY",
			"%s reads every holding of the asset.\nplan: %s", label, plan)
		require.Contains(t, plan, "idx_utxo_created_position",
			"%s must read the creation order.\nplan: %s", label, plan)
	}
}

// seedSparseLiveAsset adds asset 4 (policy p4) held by outputs 1 through
// holders, every one spent except output live.
func seedSparseLiveAsset(t *testing.T, store *Store, holders, live int) {
	t.Helper()
	for _, statement := range []string{
		`INSERT INTO asset_identity (id, policy_id, name) VALUES
    (4, x'7034', x'6e31')`,
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO asset_holding (utxo_id, asset_id, amount)
SELECT i, 4, '1' FROM n`, holders),
		fmt.Sprintf(`
WITH RECURSIVE n(i) AS (
    SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d
)
INSERT INTO utxo_spend (utxo_id, slot)
SELECT i, i + 1 FROM n
WHERE i <> %d AND i NOT IN (SELECT utxo_id FROM utxo_spend)`,
			holders, live),
		"ANALYZE",
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	require.NoError(t, store.refreshReadPool(t.Context()))
}

// The holdings path reads every holding of the asset, live or spent, on every
// page, so the bound is on the asset's total holdings and not on the ones
// that satisfy the status filter. An asset with one holding more than
// historyAssetHoldingsBound pages in creation order whatever the status, even
// when a single holding is live, and an asset with exactly the bound reads
// its holdings first for every status.
func TestUtxoHistoryAssetPathBoundCountsSpentHoldings(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	utxoStatement := regexp.MustCompile(`\bFROM utxo\b`)
	for _, tc := range []struct {
		label   string
		holders int
		want    models.UtxoHistoryAssetPath
	}{
		{
			"at the bound", historyAssetHoldingsBound,
			models.UtxoHistoryAssetPathHoldings,
		},
		{
			"past the bound", historyAssetHoldingsBound + 1,
			models.UtxoHistoryAssetPathCreationOrder,
		},
	} {
		t.Run(tc.label, func(t *testing.T) {
			t.Parallel()
			live := tc.holders/2 + 1
			store, recorder := newRecordingSQLiteStore(t)
			seedHistoryAssetUtxos(t, store, historyAssetUtxos, true)
			seedSparseLiveAsset(t, store, tc.holders, live)
			for _, tcStatus := range []struct {
				label  string
				status models.UtxoHistoryStatus
				rows   int
			}{
				{"unspent", models.UtxoHistoryStatusUnspent, 1},
				{"spent", models.UtxoHistoryStatusSpent, tc.holders - 1},
				{"all", models.UtxoHistoryStatusAll, tc.holders},
			} {
				query := models.UtxoHistoryQuery{
					MatchAllAddresses: true,
					FilterByAsset:     true,
					AssetPolicyID:     []byte("p4"),
					Status:            tcStatus.status,
					Limit:             tc.holders + 1,
				}
				mark := len(recorder.snapshot())
				rows, err := store.GetUtxosWithHistory(&query, nil)
				require.NoError(t, err)
				require.Len(t, rows, tcStatus.rows, tcStatus.label)
				require.Equal(t, tc.want, query.AssetPath,
					"%s: wrong access path", tcStatus.label)
				var statement string
				for _, recorded := range recorder.snapshot()[mark:] {
					if utxoStatement.MatchString(recorded) &&
						strings.Contains(recorded, "created_transaction") {
						statement = recorded
					}
				}
				require.NotEmpty(t, statement, tcStatus.label)
				args := make([]any, strings.Count(statement, "?"))
				for i := range args {
					args[i] = []byte("p4")
				}
				plan := queryPlan(t, store.writeDB, statement, args...)
				if tc.want == models.UtxoHistoryAssetPathHoldings {
					require.Contains(t, plan, "idx_asset_holding_asset_id",
						"%s must start from the asset's holdings.\nplan: %s",
						tcStatus.label, plan)
					require.NotContains(t, plan, "idx_utxo_created_position",
						"%s walks the creation order.\nplan: %s",
						tcStatus.label, plan)
				} else {
					require.Contains(t, plan, "idx_utxo_created_position",
						"%s must read the creation order.\nplan: %s",
						tcStatus.label, plan)
					require.NotContains(t, plan, "LIST SUBQUERY",
						"%s reads every holding of the asset.\nplan: %s",
						tcStatus.label, plan)
				}
			}
		})
	}
}

// A query pinned to one transaction reads through the transaction index and
// tests the asset on that transaction's outputs, whatever the asset's holdings
// are, so the store neither counts the asset's holdings nor reads them first.
func TestUtxoHistoryTransactionQualifiedAssetReadSkipsHoldings(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	store, recorder := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, historyAssetUtxos, true)
	// Output 7 holds asset 1 (policy p1, rare) and asset 3 (policy p2,
	// common).
	var hash []byte
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT hash FROM "transaction" WHERE id = 7`,
	).Scan(&hash))
	utxoStatement := regexp.MustCompile(`\bFROM utxo\b`)
	zero := uint32(0)
	for _, policy := range []string{"p1", "p2"} {
		for label, outputIndex := range map[string]*uint32{
			"transaction": nil, "transaction and output": &zero,
		} {
			label = policy + " " + label
			query := models.UtxoHistoryQuery{
				MatchAllAddresses: true,
				FilterByAsset:     true,
				AssetPolicyID:     []byte(policy),
				TransactionID:     hash,
				OutputIndex:       outputIndex,
				Status:            models.UtxoHistoryStatusUnspent,
				Limit:             512,
			}
			mark := len(recorder.snapshot())
			rows, err := store.GetUtxosWithHistory(&query, nil)
			require.NoError(t, err, label)
			require.Len(t, rows, 1, label)
			require.Equal(t, hash, rows[0].TxId, label)
			require.Equal(t, models.UtxoHistoryAssetPathCreationOrder,
				query.AssetPath, label)
			var statement string
			for _, recorded := range recorder.snapshot()[mark:] {
				require.NotContains(t, recorded, "AS bounded",
					"%s counts the asset's holdings.", label)
				if utxoStatement.MatchString(recorded) &&
					strings.Contains(recorded, "created_transaction") {
					statement = recorded
				}
			}
			require.NotEmpty(t, statement, label)
			args := make([]any, strings.Count(statement, "?"))
			for i := range args {
				args[i] = []byte(policy)
			}
			plan := queryPlan(t, store.writeDB, statement, args...)
			require.NotContains(t, plan, "LIST SUBQUERY",
				"%s reads every holding of the asset.\nplan: %s", label, plan)
		}
	}
}

func assertHistoryAssetPlans(t *testing.T, analyze bool) {
	store, recorder := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, historyAssetUtxos, analyze)
	utxoStatement := regexp.MustCompile(`\bFROM utxo\b`)
	before := uint64(historyAssetUtxos)
	name := []byte("n1")
	for label, query := range map[string]models.UtxoHistoryQuery{
		"exact name unspent": {
			AssetName: name, Status: models.UtxoHistoryStatusUnspent,
		},
		"wildcard unspent": {Status: models.UtxoHistoryStatusUnspent},
		"wildcard all":     {Status: models.UtxoHistoryStatusAll},
		"exact name created_before newest first": {
			AssetName: name, CreatedBefore: &before, Descending: true,
		},
	} {
		query.MatchAllAddresses = true
		query.FilterByAsset = true
		query.AssetPolicyID = []byte("p1")
		query.Limit = 100
		mark := len(recorder.snapshot())
		_, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		var statement string
		var args []any
		for _, recorded := range recorder.snapshot()[mark:] {
			if utxoStatement.MatchString(recorded) &&
				strings.Contains(recorded, "created_transaction") {
				statement = recorded
			}
		}
		require.NotEmpty(t, statement, label)
		args = make([]any, strings.Count(statement, "?"))
		for i := range args {
			args[i] = []byte("p1")
		}
		plan := queryPlan(t, store.writeDB, statement, args...)
		require.Contains(t, plan, "idx_asset_holding_asset_id",
			"%s must start from the asset's holdings.\nplan: %s", label, plan)
		require.NotRegexp(t, utxoTableScan, plan,
			"%s scans utxo.\nplan: %s", label, plan)
		require.NotContains(t, plan, "idx_utxo_created_position",
			"%s walks the creation order.\nplan: %s", label, plan)
	}
}

// The asset filter admits an output holding any asset of the policy, or only
// the named one, and composes with status, a creation bound, order and paging.
func TestUtxoHistoryAssetFilterResults(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, 20, false)
	slots := func(rows []models.UtxoWithHistory) []uint64 {
		out := make([]uint64, len(rows))
		for i := range rows {
			out[i] = rows[i].TxSlot
		}
		return out
	}
	before := uint64(9)
	name := []byte("n1")
	for _, tc := range []struct {
		label  string
		policy string
		name   []byte
		query  models.UtxoHistoryQuery
		want   []uint64
	}{
		{"exact name any status", "p1", name,
			models.UtxoHistoryQuery{Descending: true}, []uint64{10, 9, 7}},
		{"exact name unspent", "p1", name,
			models.UtxoHistoryQuery{
				Status: models.UtxoHistoryStatusUnspent, Descending: true,
			}, []uint64{9, 7}},
		{"exact name spent", "p1", name,
			models.UtxoHistoryQuery{Status: models.UtxoHistoryStatusSpent},
			[]uint64{10}},
		{"wildcard any status", "p1", nil,
			models.UtxoHistoryQuery{Descending: true}, []uint64{11, 10, 9, 7}},
		{"wildcard unspent", "p1", nil,
			models.UtxoHistoryQuery{
				Status: models.UtxoHistoryStatusUnspent, Descending: true,
			}, []uint64{11, 9, 7}},
		{"wildcard oldest first", "p1", nil,
			models.UtxoHistoryQuery{},
			[]uint64{7, 9, 10, 11}},
		{"wildcard created_before", "p1", nil,
			models.UtxoHistoryQuery{CreatedBefore: &before, Descending: true},
			[]uint64{9, 7}},
		{"name absent under policy", "p2", []byte("n2"),
			models.UtxoHistoryQuery{}, []uint64{}},
		{"unheld policy", "p3", nil,
			models.UtxoHistoryQuery{}, []uint64{}},
	} {
		query := tc.query
		query.MatchAllAddresses = true
		query.FilterByAsset = true
		query.AssetPolicyID = []byte(tc.policy)
		query.AssetName = tc.name
		rows, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err, tc.label)
		require.Equal(t, tc.want, slots(rows), tc.label)
	}

	// Pages of one resume after each page's last row and cover every holder
	// once.
	query := models.UtxoHistoryQuery{
		MatchAllAddresses: true,
		FilterByAsset:     true,
		AssetPolicyID:     []byte("p1"),
		Limit:             3,
	}
	var paged []uint64
	for {
		rows, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		paged = append(paged, slots(rows)...)
		if len(rows) < query.Limit {
			break
		}
		last := rows[len(rows)-1]
		query.After = &models.UtxoOrderingCursor{
			Slot:       last.TxSlot,
			BlockIndex: last.TxBlockIndex,
			OutputIdx:  last.OutputIdx,
			TxId:       last.TxId,
		}
	}
	require.Equal(t, []uint64{7, 9, 10, 11}, paged)
}

// A caller paging with one query counts the asset's holdings on the first
// page only: the store records the access path on the query and later pages
// keep it, so a common asset pays the count once rather than once per page.
func TestUtxoHistoryAssetPathCountedOncePerQuery(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	seedHistoryAssetUtxos(t, store, historyAssetHoldingsBound+808, false)
	counts := func(mark int) int {
		n := 0
		for _, recorded := range recorder.snapshot()[mark:] {
			if strings.Contains(recorded, "AS bounded") {
				n++
			}
		}
		return n
	}
	for _, tc := range []struct {
		label  string
		policy string
		want   models.UtxoHistoryAssetPath
	}{
		{"rare", "p1", models.UtxoHistoryAssetPathHoldings},
		{"common", "p2", models.UtxoHistoryAssetPathCreationOrder},
	} {
		query := models.UtxoHistoryQuery{
			MatchAllAddresses: true,
			FilterByAsset:     true,
			AssetPolicyID:     []byte(tc.policy),
			Limit:             2,
		}
		mark := len(recorder.snapshot())
		pages := 0
		for {
			rows, err := store.GetUtxosWithHistory(&query, nil)
			require.NoError(t, err, tc.label)
			pages++
			require.Equal(t, tc.want, query.AssetPath, tc.label)
			if len(rows) < query.Limit || pages == 3 {
				break
			}
			last := rows[len(rows)-1]
			query.After = &models.UtxoOrderingCursor{
				Slot:       last.TxSlot,
				BlockIndex: last.TxBlockIndex,
				OutputIdx:  last.OutputIdx,
				TxId:       last.TxId,
			}
		}
		require.Greater(t, pages, 1, tc.label)
		require.Equal(t, 1, counts(mark), tc.label)
	}

	// With an address pattern the asset is always probed per row, so the
	// store neither counts nor records a path.
	query := models.UtxoHistoryQuery{
		AddressPatterns: []models.UtxoAddressPattern{
			{PaymentPart: make([]byte, 28)},
		},
		FilterByAsset: true,
		AssetPolicyID: []byte("p1"),
		Limit:         2,
	}
	mark := len(recorder.snapshot())
	_, err := store.GetUtxosWithHistory(&query, nil)
	require.NoError(t, err)
	require.Zero(t, counts(mark))
	require.Equal(t, models.UtxoHistoryAssetPathUnset, query.AssetPath)
}
