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
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// The statistics are a Preview IndexerDB's: an account averages about a
// thousand rows and a payment key four, in address_transaction and in utxo,
// so the planner rates a payment-key lookup as the cheaper one. A script payment key is shared by every account
// staking under it (150k rows for one Preview script), so a per-row lookup by
// payment key reads all of them for each row of the account. The account's
// rows must be read on the stake index alone.
func TestAccountTransactionsQueryPlansOnStakeIndex(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	_, err := store.writeDB.Exec("ANALYZE")
	require.NoError(t, err)
	for _, stat := range [][3]string{
		{"address_transaction", "idx_addr_tx_payment_position", "23664070 4 1 1 1"},
		{"address_transaction", "idx_addr_tx_stake_position", "23664070 1001 42 2 2 1"},
		{"utxo", "idx_utxo_payment_key", "27255431 4"},
		{"utxo", "idx_utxo_staking_key", "12129585 13"},
		{"utxo", "idx_utxo_staking_amount", "12129585 1001 16 2"},
		{"utxo", "idx_utxo_tx_id_output_idx", "27255431 63 1"},
	} {
		_, err = store.writeDB.Exec(
			"INSERT OR REPLACE INTO sqlite_stat1(tbl,idx,stat) VALUES (?,?,?)",
			stat[0], stat[1], stat[2],
		)
		require.NoError(t, err)
	}
	_, err = store.writeDB.Exec("ANALYZE sqlite_schema")
	require.NoError(t, err)

	bound := &models.AddressTransactionPosition{Slot: 100, TxIndex: 1}
	for _, tc := range []struct {
		order    string
		from, to *models.AddressTransactionPosition
	}{
		{"asc", nil, nil},
		{"desc", nil, nil},
		{"asc", bound, bound},
		{"desc", bound, bound},
	} {
		order := tc.order
		query, args := accountTransactionsQuery(
			1, make([]byte, 28), order, tc.from, tc.to,
		)
		plan := queryPlan(t, store.writeDB, query, args...)
		require.NotContains(t, plan, "idx_addr_tx_payment_position",
			"%s plan:\n%s", order, plan)
		require.Contains(t, plan, "idx_addr_tx_stake_position",
			"%s plan:\n%s", order, plan)
		require.NotContains(t, plan, "idx_utxo_payment_key",
			"%s plan:\n%s", order, plan)
		require.NotContains(t, plan, "idx_utxo_staking",
			"%s plan:\n%s", order, plan)
		require.Contains(t, plan, "idx_utxo_tx_id_output_idx",
			"%s plan:\n%s", order, plan)
		// The page reads the rows in position order and sorts only the
		// rows sharing one position, so it stops after its offset plus its
		// limit; a sort of the whole ORDER BY orders the account's whole
		// history first.
		require.NotContains(t, plan, "USE TEMP B-TREE FOR ORDER BY",
			"%s plan:\n%s", order, plan)
		require.Contains(t, plan, "TERMS OF ORDER BY",
			"%s plan:\n%s", order, plan)
		// Each address's first row is looked up once, before the account's
		// rows are read. Looked up inside the row loop, it is repeated for
		// every row the page passes.
		lines := strings.Split(plan, "\n")
		rowLoop := slices.IndexFunc(lines, func(l string) bool {
			return strings.Contains(l, "SEARCH at USING")
		})
		require.Positive(t, rowLoop, "%s plan:\n%s", order, plan)
		for _, l := range lines[rowLoop:] {
			require.NotContains(t, l, "slot=?",
				"%s plan:\n%s", order, plan)
		}
	}
}
