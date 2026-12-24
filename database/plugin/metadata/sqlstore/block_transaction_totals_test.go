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
	"encoding/binary"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

func seedBlockAmountRows(tb testing.TB, store *Store, count int) []byte {
	tb.Helper()
	hash := bytes.Repeat([]byte{0xa4}, 32)
	txn, err := store.writeDB.BeginTx(tb.Context(), nil)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = txn.Rollback() })
	insertTx, err := txn.Prepare(`INSERT INTO "transaction" (hash) VALUES (?)`)
	require.NoError(tb, err)
	defer insertTx.Close()
	_, err = txn.Exec(`INSERT INTO block_identity (hash) VALUES (?)`, hash)
	require.NoError(tb, err)
	insertApplied, err := txn.Prepare(`INSERT INTO applied_transaction
(tx_id, block_id, fee, block_index, valid)
VALUES (?, (SELECT id FROM block_identity WHERE hash = ?), '7', ?, TRUE)`)
	require.NoError(tb, err)
	defer insertApplied.Close()
	insertOutput, err := txn.Prepare(`INSERT INTO utxo
(tx_id, output_idx, amount) VALUES (?, ?, '1000')`)
	require.NoError(tb, err)
	defer insertOutput.Close()
	for i := range count {
		txHash := make([]byte, 32)
		binary.BigEndian.PutUint64(txHash[24:], uint64(i+1))
		result, err := insertTx.Exec(txHash)
		require.NoError(tb, err)
		id, err := result.LastInsertId()
		require.NoError(tb, err)
		_, err = insertApplied.Exec(id, hash, i)
		require.NoError(tb, err)
		for out := range 2 {
			_, err := insertOutput.Exec(id, out)
			require.NoError(tb, err)
		}
	}
	require.NoError(tb, txn.Commit())
	return hash
}

func TestBlockTransactionTotalsSumsOutputsAndFees(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := seedBlockAmountRows(t, store, 5)
	totals, err := store.GetBlockTransactionTotals(hash, nil)
	require.NoError(t, err)
	require.Equal(t, models.BlockTransactionTotals{
		Output: "10000", Fees: "35", TxCount: 5,
	}, totals)
}

// A phase-2 invalid transaction pays its collateral, not its body fee, so the
// block's fees count the collateral it forfeited, as Preprod block 1922997's
// only transaction (body fee 2 ADA, collateral 3 ADA) shows.
func TestBlockTransactionTotalsInvalidTransactionPaysCollateral(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := bytes.Repeat([]byte{0xa5}, 32)
	db := store.writeDB
	_, err := db.Exec(`INSERT INTO block_identity (hash) VALUES (?)`, hash)
	require.NoError(t, err)
	for i, row := range []struct {
		fee, collateralFee string
		valid              bool
	}{
		{"7", "0", true},
		{"2000000", "3000000", false},
	} {
		result, err := db.Exec(
			`INSERT INTO "transaction" (hash) VALUES (?)`,
			bytes.Repeat([]byte{byte(i + 1)}, 32),
		)
		require.NoError(t, err)
		id, err := result.LastInsertId()
		require.NoError(t, err)
		_, err = db.Exec(`INSERT INTO applied_transaction
(tx_id, block_id, fee, collateral_fee, block_index, valid)
VALUES (?, (SELECT id FROM block_identity WHERE hash = ?), ?, ?, ?, ?)`,
			id, hash, row.fee, row.collateralFee, i, row.valid)
		require.NoError(t, err)
	}
	totals, err := store.GetBlockTransactionTotals(hash, nil)
	require.NoError(t, err)
	require.Equal(t, "3000007", totals.Fees)
	require.Equal(t, 2, totals.TxCount)
}

// TestBlockTransactionTotalsQueryIsIndexBacked guards the projection's stated
// contract: reads stay rooted at the block's transactions and reach outputs
// and collateral returns through their indexes, never by scanning all output
// history.
func TestBlockTransactionTotalsQueryIsIndexBacked(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := seedBlockAmountRows(t, store, 5)
	rows, err := store.writeDB.QueryContext(t.Context(),
		"EXPLAIN QUERY PLAN "+blockTransactionAmountRows, hash, hash, hash)
	require.NoError(t, err)
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var id, parent, unused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
		plan.WriteString(detail + "\n")
	}
	require.NoError(t, rows.Err())
	require.Contains(t, plan.String(), "idx_applied_transaction_block_id")
	require.Contains(t, plan.String(), "idx_utxo_tx_id_output_idx")
	require.Contains(t, plan.String(), "idx_utxo_collateral_return_for_tx_id")
	require.NotContains(t, plan.String(), "SCAN utxo")
	require.NotContains(t, plan.String(), "SCAN u\n")
	require.NotContains(t, plan.String(), "SCAN cr\n")
	require.NotContains(t, plan.String(), "AUTOMATIC")
}

func BenchmarkBlockTransactionTotals(b *testing.B) {
	store := newMigratedSQLiteStore(b)
	hash := seedBlockAmountRows(b, store, 1000)
	want := models.BlockTransactionTotals{
		Output: "2000000", Fees: "7000", TxCount: 1000,
	}
	project := func() (models.BlockTransactionTotals, error) {
		return store.GetBlockTransactionTotals(hash, nil)
	}
	hydrate := func() (models.BlockTransactionTotals, error) {
		txs, err := store.GetTransactionsByBlockHash(hash, nil)
		if err != nil {
			return models.BlockTransactionTotals{}, err
		}
		output, fees := new(big.Int), new(big.Int)
		var amount big.Int
		for _, tx := range txs {
			fees.Add(fees, amount.SetUint64(uint64(tx.Fee)))
			for _, out := range tx.Outputs {
				output.Add(output, amount.SetUint64(uint64(out.Amount)))
			}
		}
		return models.BlockTransactionTotals{
			Output: output.String(), Fees: fees.String(), TxCount: len(txs),
		}, nil
	}
	for _, test := range []struct {
		name string
		run  func() (models.BlockTransactionTotals, error)
	}{{"hydrated", hydrate}, {"projected", project}} {
		b.Run(test.name, func(b *testing.B) {
			got, err := test.run()
			require.NoError(b, err)
			require.Equal(b, want, got)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				got, err := test.run()
				if err != nil || got != want {
					b.Fatalf("totals = %+v, err = %v", got, err)
				}
			}
		})
	}
}
