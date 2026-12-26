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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The exact-address count must find the address's outputs through the
// utxo_address index and the credential's candidates through an
// address_transaction key index, never by scanning a history table.
func TestExactAddressTransactionCountSearchesIndexes(t *testing.T) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	paymentID := fixtureCredentialID(t, s, []byte{0xaa})
	for _, q := range []string{
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000)
INSERT INTO "transaction"(id,hash) SELECT i,randomblob(32) FROM n`,
		`INSERT INTO applied_transaction(tx_id,slot,block_index)
SELECT id,id,0 FROM "transaction"`,
		`INSERT INTO utxo(tx_id,output_idx,added_slot,amount)
SELECT id,0,id,'1' FROM "transaction"`,
		// One output in 2,000 is at the counted address; the rest are at a
		// pointer sibling sharing its payment key. Every writer copies the
		// producer's id onto the row.
		`INSERT INTO address(id,address) VALUES (1,x'01'),(2,x'02')`,
		`INSERT INTO utxo_address(utxo_id,address_id,tx_id)
SELECT id, CASE WHEN id % 2000 = 0 THEN 1 ELSE 2 END, tx_id FROM utxo`,
	} {
		_, err := s.writeDB.Exec(q)
		require.NoError(t, err)
	}
	_, err := s.writeDB.Exec(`INSERT INTO address_transaction(
    payment_key_id,payment_script,staking_key_id,credential_tag,
    transaction_id,slot,tx_index)
SELECT ?,0,NULL,0,id,id,0 FROM "transaction"`, paymentID)
	require.NoError(t, err)
	predicate, keyArgs := addressTransactionPredicate([]byte{0xaa}, 0, nil)
	query, args := exactAddressTransactionCountQuery(
		predicate, keyArgs, []byte{0x01}, nil, nil,
	)
	for _, analyzed := range []bool{false, true} {
		if analyzed {
			_, err := s.writeDB.Exec("ANALYZE")
			require.NoError(t, err)
		}
		plan := explainQueryPlan(t, s, query, args...)
		require.Contains(t, plan,
			"SEARCH utxo_address USING COVERING INDEX idx_utxo_address_order (address_id=?)")
		require.Contains(t, plan, "SEARCH address_transaction USING")
		for _, table := range []string{
			"address_transaction", "utxo", "utxo_address", "applied_transaction",
		} {
			require.NotRegexp(t, `SCAN `+table+`\b`, plan, "analyzed=%v", analyzed)
		}
	}
	got, err := s.CountTransactionsByExactAddress(
		[]byte{0x01}, []byte{0xaa}, 0, nil, nil, nil, nil,
	)
	require.NoError(t, err)
	require.Equal(t, 10, got)

	// An address the dictionary does not hold matches no output.
	got, err = s.CountTransactionsByExactAddress(
		[]byte{0x03}, []byte{0xaa}, 0, nil, nil, nil, nil,
	)
	require.NoError(t, err)
	require.Zero(t, got)
	// A page reaches the candidates through the same indexes, whichever side
	// the planner drives from, and cuts the page before reading any
	// transaction. Its sort covers only the candidates found at the address.
	for _, analyzed := range []bool{false, true} {
		if !analyzed {
			_, err := s.writeDB.Exec("DELETE FROM sqlite_stat1")
			require.NoError(t, err)
			_, err = s.writeDB.Exec("ANALYZE sqlite_schema")
			require.NoError(t, err)
		} else {
			_, err := s.writeDB.Exec("ANALYZE")
			require.NoError(t, err)
		}
		for _, order := range []string{"desc", "asc"} {
			rows, rowArgs := exactAddressTransactionRows(
				predicate, keyArgs, []byte{0x01}, nil, nil,
			)
			pageQuery, pageArgs := pagedTransactionPositionsQuery(
				rows, rowArgs, order, 3, 8,
			)
			plan := explainQueryPlan(t, s, pageQuery, pageArgs...)
			require.Contains(t, plan,
				"SEARCH utxo_address USING COVERING INDEX idx_utxo_address_order (address_id=?)",
				"%s analyzed=%v", order, analyzed)
			// The page starts from the address's own transactions and probes
			// the credential's rows by transaction id; walking the payment
			// index would read the credential's whole history.
			require.Contains(t, plan,
				"SEARCH address_transaction USING INDEX idx_address_transaction_transaction_id (transaction_id=?)",
				"%s analyzed=%v", order, analyzed)
			require.NotContains(t, plan, "idx_addr_tx_payment_position",
				"%s analyzed=%v", order, analyzed)
			// The IN list's UNION orders its own branches. Outside it, the
			// only sort is the DISTINCT over the address's candidates: none
			// before the list and none after it, so the page is never cut
			// from a sort of more than those candidates.
			lines := strings.Split(plan, "\n")
			list := slices.IndexFunc(lines, func(l string) bool {
				return strings.Contains(l, "LIST SUBQUERY")
			})
			distinct := slices.IndexFunc(lines, func(l string) bool {
				return strings.Contains(l, "USE TEMP B-TREE FOR DISTINCT")
			})
			require.Positive(t, list, "%s analyzed=%v:\n%s", order, analyzed, plan)
			require.Greater(t, distinct, list,
				"%s analyzed=%v:\n%s", order, analyzed, plan)
			for _, l := range append(lines[:list:list], lines[distinct+1:]...) {
				require.NotContains(t, l, "USE TEMP B-TREE",
					"%s analyzed=%v:\n%s", order, analyzed, plan)
			}
			for _, table := range []string{
				"address_transaction", "utxo", "utxo_address", "applied_transaction",
			} {
				require.NotRegexp(t, `SCAN `+table+`\b`, plan,
					"%s analyzed=%v", order, analyzed)
			}
		}
	}
	for order, want := range map[string][]uint64{
		"desc": {4000, 2000},
		"asc":  {18000, 20000},
	} {
		page, err := s.GetTransactionsByExactAddress(
			[]byte{0x01}, []byte{0xaa}, 0, nil, 3, 8, order, nil, nil, nil,
		)
		require.NoError(t, err)
		slots := make([]uint64, 0, len(page))
		for _, tx := range page {
			slots = append(slots, tx.Slot)
		}
		require.Equal(t, want, slots, order)
	}
}
