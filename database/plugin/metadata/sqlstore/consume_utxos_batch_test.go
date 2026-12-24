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
	"database/sql"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/stretchr/testify/require"
)

func skewedUtxoTxID(i int) []byte {
	txID := make([]byte, 32)
	txID[0] = byte(i >> 24)
	txID[1] = byte(i >> 16)
	txID[2] = byte(i >> 8)
	txID[3] = byte(i)
	return txID
}

// seedSkewedUtxos inserts n rows of which one in ten is unspent. Every spent
// row has its own utxo_spend row with its own slot and spender, so those
// columns have many distinct values with few rows each, the distribution that
// makes SQLite statistics report the spend columns as selective.
func seedSkewedUtxos(tb testing.TB, store *Store, n int) {
	tb.Helper()
	tx, err := store.writeDB.Begin()
	require.NoError(tb, err)
	ids := testutil.NewTransactionIDs(tb, tx)
	stmt, err := tx.Prepare(
		"INSERT INTO utxo (tx_id, output_idx, staking_key_id, credential_tag, " +
			"added_slot, amount, payment_script) VALUES (?, ?, ?, ?, ?, ?, ?)",
	)
	require.NoError(tb, err)
	spend, err := tx.Prepare(
		"INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) " +
			"VALUES (?, ?, ?)",
	)
	require.NoError(tb, err)
	for i := range n {
		result, err := stmt.Exec(
			ids.ID(skewedUtxoTxID(i)), i%4,
			testutil.CredentialID(tb, tx, make([]byte, 28)), int64(i%2),
			int64(i), "1000000", i%2,
		)
		require.NoError(tb, err)
		if i%10 != 0 {
			id, err := result.LastInsertId()
			require.NoError(tb, err)
			_, err = spend.Exec(id, int64(i+1), int64(1_000+i))
			require.NoError(tb, err)
		}
	}
	require.NoError(tb, stmt.Close())
	require.NoError(tb, spend.Close())
	require.NoError(tb, tx.Commit())
}

func connQueryPlan(
	tb testing.TB,
	conn *sql.Conn,
	query string,
	args ...any,
) string {
	tb.Helper()
	rows, err := conn.QueryContext(
		context.Background(), "EXPLAIN QUERY PLAN "+query, args...,
	)
	require.NoError(tb, err)
	defer func() { require.NoError(tb, rows.Close()) }()
	var lines []string
	for rows.Next() {
		var id, parent, notUsed int
		var detail string
		require.NoError(tb, rows.Scan(&id, &parent, &notUsed, &detail))
		lines = append(lines, detail)
	}
	require.NoError(tb, rows.Err())
	return strings.Join(lines, "\n")
}
