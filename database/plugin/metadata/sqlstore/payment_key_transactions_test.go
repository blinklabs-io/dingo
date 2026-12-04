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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A payment hash's transactions come from every address form carrying it:
// base and enterprise forms, and the hash flagged as a script. A transaction
// with several rows is listed once, and the order is the chain position, not
// the transaction id.
func TestTransactionsByPaymentKeyListEveryAddressFormInChainOrder(
	t *testing.T,
) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	payment := bytes.Repeat([]byte{0xaa}, 28)
	other := bytes.Repeat([]byte{0xbb}, 28)
	stake := bytes.Repeat([]byte{0xcc}, 28)
	// id: slot, block index. Transaction 3 precedes 2 in its block.
	for _, q := range []string{
		`INSERT INTO "transaction"(id,hash) VALUES
(1,x'01'),(2,x'02'),(3,x'03'),(4,x'04'),(5,x'05')`,
		`INSERT INTO applied_transaction(tx_id,slot,block_index) VALUES
(1,10,0),(2,20,1),(3,20,0),(4,30,0),(5,40,0)`,
	} {
		_, err := s.writeDB.Exec(q)
		require.NoError(t, err)
	}
	for _, row := range []struct {
		payment []byte
		script  bool
		staking []byte
		tag     int
		txID    int
		slot    int
		index   int
	}{
		{payment, false, stake, 0, 1, 10, 0},
		{payment, false, nil, 0, 2, 20, 1},
		// Transaction 2 also spends an output of the base form.
		{payment, false, stake, 0, 2, 20, 1},
		{payment, false, stake, 0, 3, 20, 0},
		{payment, true, nil, 0, 4, 30, 0},
		{other, false, nil, 0, 5, 40, 0},
	} {
		_, err := s.writeDB.Exec(`INSERT INTO address_transaction(
    payment_key,payment_script,staking_key,credential_tag,
    transaction_id,slot,tx_index) VALUES (?,?,?,?,?,?,?)`,
			row.payment, row.script, row.staking, row.tag, row.txID,
			row.slot, row.index,
		)
		require.NoError(t, err)
	}
	hashes := func(txs []models.Transaction) []byte {
		ret := make([]byte, 0, len(txs))
		for _, tx := range txs {
			ret = append(ret, tx.Hash...)
		}
		return ret
	}
	for _, tc := range []struct {
		name          string
		limit, offset int
		order         string
		from, to      *models.AddressTransactionPosition
		want          []byte
		total         int
	}{
		{name: "asc", order: "asc", want: []byte{1, 3, 2, 4}, total: 4},
		{name: "desc", order: "desc", want: []byte{4, 2, 3, 1}, total: 4},
		{
			name: "second asc page", limit: 2, offset: 2, order: "asc",
			want: []byte{2, 4}, total: 4,
		},
		{
			name: "second desc page", limit: 3, offset: 3, order: "desc",
			want: []byte{1}, total: 4,
		},
		{
			name: "range", order: "asc",
			from: &models.AddressTransactionPosition{Slot: 20, TxIndex: 1},
			to:   &models.AddressTransactionPosition{Slot: 30},
			want: []byte{2, 4}, total: 2,
		},
	} {
		txs, err := s.GetTransactionsByPaymentKey(
			payment, tc.limit, tc.offset, tc.order, tc.from, tc.to, nil,
		)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.want, hashes(txs), tc.name)
		total, err := s.CountTransactionsByPaymentKey(
			payment, tc.from, tc.to, nil,
		)
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.total, total, tc.name)
	}
}

// A busy credential has over a million address_transaction rows, so the page
// must read them from the payment position index in order and stop, and the
// count must read only that index.
func TestTransactionsByPaymentKeyReadThePaymentPositionIndex(t *testing.T) {
	t.Parallel()
	s := newFilePlannerStatsStore(t, prometheus.NewRegistry())
	for _, q := range []string{
		`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<20000)
INSERT INTO "transaction"(id,hash) SELECT i,randomblob(32) FROM n`,
		`INSERT INTO applied_transaction(tx_id,slot,block_index)
SELECT id,id,0 FROM "transaction"`,
		`INSERT INTO address_transaction(
    payment_key,payment_script,staking_key,credential_tag,
    transaction_id,slot,tx_index)
SELECT CASE WHEN id % 2 = 0 THEN x'aa' ELSE x'bb' END,0,NULL,0,id,id,0
FROM "transaction"`,
	} {
		_, err := s.writeDB.Exec(q)
		require.NoError(t, err)
	}
	from := &models.AddressTransactionPosition{Slot: 100}
	to := &models.AddressTransactionPosition{Slot: 9000, TxIndex: 3}
	rows, args := paymentKeyTransactionRows([]byte{0xaa}, from, to)
	page, pageArgs := addLimitOffset(
		paymentKeyPageQuery(rows, "DESC"), args, 10, 20,
	)
	page += `
) AS p
JOIN "transaction" AS t ON t.id = p.transaction_id
JOIN applied_transaction AS a ON a.tx_id = t.id
ORDER BY p.slot DESC, p.tx_index DESC, p.transaction_id DESC`
	for _, analyzed := range []bool{false, true} {
		if analyzed {
			_, err := s.writeDB.Exec("ANALYZE")
			require.NoError(t, err)
		}
		plan := explainQueryPlan(t, s, page, pageArgs...)
		require.Contains(t, plan,
			"SEARCH address_transaction USING COVERING INDEX "+
				"idx_addr_tx_payment_position (payment_key=?",
			"analyzed=%v", analyzed)
		require.NotContains(t, plan, "TEMP B-TREE", "analyzed=%v", analyzed)
		require.NotRegexp(t, `SCAN (address_transaction|t|a)\b`, plan,
			"analyzed=%v", analyzed)
		plan = explainQueryPlan(t, s,
			`SELECT COUNT(DISTINCT transaction_id) FROM `+rows, args...)
		require.Contains(t, plan,
			"SEARCH address_transaction USING COVERING INDEX "+
				"idx_addr_tx_payment_position (payment_key=?",
			"analyzed=%v", analyzed)
	}
	txs, err := s.GetTransactionsByPaymentKey(
		[]byte{0xaa}, 10, 20, "desc", from, to, nil,
	)
	require.NoError(t, err)
	require.Len(t, txs, 10)
	require.Equal(t, uint64(8960), txs[0].Slot)
	total, err := s.CountTransactionsByPaymentKey([]byte{0xaa}, from, to, nil)
	require.NoError(t, err)
	require.Equal(t, 4451, total)
}
