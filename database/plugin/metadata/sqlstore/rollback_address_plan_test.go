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
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestRollbackAddressLookupUsesSpendSlotRange(t *testing.T) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	_, err := s.writeDB.Exec(`WITH RECURSIVE n(i) AS (
 SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20003
) INSERT INTO "transaction"(id,hash) SELECT i,randomblob(32) FROM n`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`WITH RECURSIVE n(i) AS (
 SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000
) INSERT INTO utxo(id,tx_id,output_idx,added_slot,amount)
SELECT i,i,0,1,'1' FROM n`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO utxo(id,tx_id,output_idx,added_slot,amount)
 VALUES(20001,20001,0,1,'1'),(20002,20002,0,1,'1'),(20003,20003,0,1,'1')`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`WITH RECURSIVE n(i) AS (
 SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000
) INSERT INTO utxo_spend(utxo_id,slot) SELECT i,2 FROM n`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO utxo_spend(utxo_id,slot)
 VALUES(20001,101),(20002,102),(20003,103)`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO address(address) VALUES(x'01')`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO utxo_address(utxo_id,address_id)
SELECT 20002, id FROM address WHERE address = x'01'`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec("ANALYZE")
	require.NoError(t, err)
	// An import's stale statistics can describe all historical spends as one
	// spend-slot value, so LIMIT/rowid ordering beats the useful range index.
	_, err = s.writeDB.Exec("UPDATE sqlite_stat1 SET stat='20003 20003' WHERE idx = 'idx_utxo_spend_slot'")
	require.NoError(t, err)
	var hasStat4 int
	require.NoError(t, s.writeDB.QueryRow("SELECT count(*) FROM sqlite_master WHERE name='sqlite_stat4'").Scan(&hasStat4))
	if hasStat4 > 0 {
		_, err = s.writeDB.Exec("DELETE FROM sqlite_stat4 WHERE idx = 'idx_utxo_spend_slot'")
		require.NoError(t, err)
	}
	require.NoError(t, s.refreshReadPool(context.Background()))
	query := spentUtxosMissingAddressAfterSlotSQL("sqlite")
	legacy := strings.Replace(query, spentUtxosFromSQL("sqlite"),
		"FROM utxo"+utxoSpentJoin, 1)
	legacy = strings.ReplaceAll(legacy, "+s.utxo_id", "utxo.id")
	require.Contains(t, explainQueryPlan(t, s, legacy, 100, 0, 128), "SEARCH utxo USING INTEGER PRIMARY KEY", "fixture must reproduce the retained-history scan")
	plan := explainQueryPlan(t, s, query, 100, 0, 128)
	require.Contains(t, plan, "idx_utxo_spend_slot (slot>?)")
	require.NotContains(t, plan, "SEARCH utxo USING INTEGER PRIMARY KEY (rowid>?)")
	require.NotContains(t, plan, "SCAN")
	got, err := s.GetSpentUtxosMissingAddressAfterSlot(100, 0, 1, nil)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, uint(20001), got[0].ID)
	next, err := s.GetSpentUtxosMissingAddressAfterSlot(100, got[0].ID, 128, nil)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.Equal(t, uint(20003), next[0].ID)
	empty, err := s.GetSpentUtxosMissingAddressAfterSlot(103, 0, 128, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestRollbackAddressLookupKeepsNonSQLiteQueryShape(t *testing.T) {
	t.Parallel()
	for _, d := range []string{"postgres", "mysql"} {
		q := spentUtxosMissingAddressAfterSlotSQL(d)
		require.Contains(t, q, "AND utxo.id > ?")
		require.Contains(t, q, "ORDER BY utxo.id LIMIT ?")
		require.NotContains(t, q, "+utxo.id")
		require.NotContains(t, q, "INDEXED BY")
		require.NotContains(t, q, "CROSS JOIN")
	}
}

func TestRollbackDatumCarrierLookupUsesPayloadIndex(t *testing.T) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	query := carrierQueries["datum"][0].query
	plan := explainQueryPlan(t, s, query, []byte{1})
	require.Contains(t, plan, "idx_plutus_data_carrier (data=?)")
	require.NotContains(t, plan, "SCAN p")
	_, err := s.writeDB.Exec(`INSERT INTO "transaction"(id,hash) VALUES
 (1,randomblob(32)),(2,randomblob(32)),(3,randomblob(32))`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO applied_transaction(tx_id,slot) VALUES(1,10),(2,20)`)
	require.NoError(t, err)
	_, err = s.writeDB.Exec(`INSERT INTO plutus_data(data,transaction_id) VALUES
 (x'01',1),(x'01',1),(x'01',2),(x'01',3),(x'02',2)`)
	require.NoError(t, err)
	slots, err := carrierSlots(context.Background(), s.writeDB, query, []byte{1})
	require.NoError(t, err)
	require.ElementsMatch(t, []uint64{10, 20}, slots)
}
