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
	"bytes"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

// TestUtxoHistoryReadsCreationPositionIndex checks that the history read
// walks idx_utxo_created_position in order for every creation-ordered form
// Kupo issues: oldest or newest first, with or without a creation bound, and
// resuming after a page cursor in either direction. Ordering by the creation
// position computed from applied_transaction is indexable by nothing, so each
// such page read every candidate row and sorted the survivors. The plans are
// taken with no planner statistics and again after ANALYZE.
func TestUtxoHistoryReadsCreationPositionIndex(t *testing.T) {
	t.Parallel()
	skipPlanTestUnderRace(t)
	store, recorder := newRecordingSQLiteStore(t)
	const rows = 20_000
	seedChurnUtxos(t, store, "shelley", rows)
	// Every seeded producer applied in the block that added its output.
	for _, statement := range []string{
		`INSERT INTO applied_transaction (tx_id, slot, block_index, valid)
SELECT tx_id, added_slot, 0, TRUE FROM utxo`,
		`UPDATE utxo SET created_slot = added_slot, created_block_index = 0`,
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err)
	}
	floor := uint64(rows - 100)
	cursor := &models.UtxoOrderingCursor{
		Slot: floor,
		TxId: churnHash('t', floor, 0, 32),
	}
	queries := map[string]models.UtxoHistoryQuery{
		"oldest first":                    {},
		"newest first":                    {Descending: true},
		"created_after":                   {CreatedAfter: &floor},
		"created_after newest first":      {CreatedAfter: &floor, Descending: true},
		"created_before newest first":     {CreatedBefore: &floor, Descending: true},
		"ascending page cursor":           {After: cursor},
		"descending page cursor":          {After: cursor, Descending: true},
		"descending cursor created_after": {After: cursor, CreatedAfter: &floor, Descending: true},
	}
	utxoStatement := regexp.MustCompile(`\bFROM utxo\b`)
	for _, stage := range []string{"no statistics", "analyzed"} {
		if stage == "analyzed" {
			_, err := store.writeDB.Exec("ANALYZE")
			require.NoError(t, err)
			require.NoError(t, store.refreshReadPool(t.Context()))
		}
		for name, query := range queries {
			for _, status := range []models.UtxoHistoryStatus{
				models.UtxoHistoryStatusAll,
				models.UtxoHistoryStatusUnspent,
			} {
				query.MatchAllAddresses = true
				query.Status = status
				query.Limit = 100
				mark := len(recorder.snapshot())
				_, err := store.GetUtxosWithHistory(&query, nil)
				require.NoError(t, err)
				var statement string
				for _, recorded := range recorder.snapshot()[mark:] {
					if utxoStatement.MatchString(recorded) &&
						strings.Contains(recorded, "created_transaction") {
						statement = recorded
					}
				}
				require.NotEmpty(t, statement, "%s/%s", stage, name)
				args := make([]any, strings.Count(statement, "?"))
				for i := range args {
					args[i] = int64(floor)
				}
				plan := queryPlan(t, store.writeDB, statement, args...)
				label := fmt.Sprintf("%s/%s/status %d", stage, name, status)
				require.NotRegexp(t, utxoTableScan, plan,
					"%s scans utxo.\nplan: %s", label, plan)
				require.Contains(t, plan, "idx_utxo_created_position",
					"%s must walk the creation-position index.\nplan: %s",
					label, plan)
				require.NotContains(t, plan, "TEMP B-TREE FOR ORDER BY",
					"%s must read in index order.\nplan: %s", label, plan)
			}
		}
	}
}

// TestUtxoHistoryOrdersImportedOutputsByCreationPosition pins the rows and
// order the history read returns when an output's added_slot is not its
// creation slot: an output imported from a ledger-state snapshot takes the
// snapshot slot, and its producer, applied afterwards, sits at an earlier
// slot. Its creation position is the producer's, so a creation bound, either
// order and paging judge it by that position.
func TestUtxoHistoryOrdersImportedOutputsByCreationPosition(t *testing.T) {
	t.Parallel()
	store := withAPIStorage(newManagementTestStore(t))
	const snapshotSlot = 500
	// Producer slots: 100 and 300 for imported outputs applied later, 600
	// and 700 for outputs added in the block that applied their producer.
	producerSlots := []uint64{100, 300, 600, 700}
	addedSlots := []uint64{snapshotSlot, snapshotSlot, 600, 700}
	for i := range producerSlots {
		hash := bytes.Repeat([]byte{byte(i + 1)}, 32)
		_, err := testutil.ExecTransactionInsert(store.writeDB, `
INSERT INTO "transaction" (
    id, hash, block_hash, slot, block_index, type, fee, collateral_fee,
    ttl, valid
) VALUES (?, ?, ?, ?, 0, 0, '0', '0', '0', TRUE)`,
			i+1, hash, bytes.Repeat([]byte{0xa0 + byte(i)}, 32),
			producerSlots[i],
		)
		require.NoError(t, err)
		transactionID := uint(i + 1)
		require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
			TransactionID: &transactionID,
			TxId:          hash,
			Address:       []byte{byte(i + 1)},
			PaymentKey:    bytes.Repeat([]byte{0xca}, 28),
			AddedSlot:     addedSlots[i],
			Amount:        types.Uint64(1_000_000),
		}))
	}
	// An imported output whose producer was never applied takes its
	// added_slot.
	require.NoError(t, store.CreateUtxo(nil, &models.Utxo{
		TxId:       bytes.Repeat([]byte{0x05}, 32),
		Address:    []byte{0x05},
		PaymentKey: bytes.Repeat([]byte{0xca}, 28),
		AddedSlot:  snapshotSlot,
		Amount:     types.Uint64(1_000_000),
	}))
	firstBytes := func(rows []models.UtxoWithHistory) []byte {
		out := make([]byte, len(rows))
		for i := range rows {
			out[i] = rows[i].TxId[0]
		}
		return out
	}
	read := func(query models.UtxoHistoryQuery) []byte {
		query.MatchAllAddresses = true
		rows, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		return firstBytes(rows)
	}
	for _, tc := range []struct {
		floor uint64
		want  []byte
	}{
		{floor: 0, want: []byte{1, 2, 5, 3, 4}},
		{floor: 200, want: []byte{2, 5, 3, 4}},
		{floor: 400, want: []byte{5, 3, 4}},
		{floor: snapshotSlot, want: []byte{5, 3, 4}},
		{floor: 650, want: []byte{4}},
	} {
		floor := tc.floor
		require.Equal(t, tc.want,
			read(models.UtxoHistoryQuery{CreatedAfter: &floor}),
			"created_after %d", floor)
		reversed := make([]byte, len(tc.want))
		for i, b := range tc.want {
			reversed[len(tc.want)-1-i] = b
		}
		require.Equal(t, reversed,
			read(models.UtxoHistoryQuery{
				CreatedAfter: &floor, Descending: true,
			}),
			"created_after %d most recent first", floor)
	}
	// Ascending pages resume after each page's last row and still return
	// every row once, in creation order.
	var paged []byte
	query := models.UtxoHistoryQuery{MatchAllAddresses: true, Limit: 2}
	for {
		rows, err := store.GetUtxosWithHistory(&query, nil)
		require.NoError(t, err)
		paged = append(paged, firstBytes(rows)...)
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
	require.Equal(t, []byte{1, 2, 5, 3, 4}, paged)
}
