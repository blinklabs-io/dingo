//go:build dingo_db_integration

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
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestPostgresBatchWritesEdgesTogether(t *testing.T) {
	t.Parallel()
	testBatchWritesEdgesOnEngine(t, "postgres")
}

func TestMySQLBatchWritesEdgesTogether(t *testing.T) {
	t.Parallel()
	testBatchWritesEdgesOnEngine(t, "mysql")
}

// testBatchWritesEdgesOnEngine applies edgeChain per transaction and in a
// replay batch on engine and requires the same edges from both.
func testBatchWritesEdgesOnEngine(t *testing.T, engine string) {
	t.Helper()
	seed := func(store *Store) []byte {
		tx, point := edgeTx(t, 0x58, models.UtxoId{
			Hash: bytes.Repeat([]byte{0x7f}, 32),
		}, nil, nil)
		require.NoError(t, store.SetTransaction(tx, point, 0, nil, true, nil, 0))
		return tx.Hash().Bytes()
	}
	perRow := newAssetIntegrationStore(t, engine)
	edgeChain(t, seed(perRow), func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, perRow.SetTransaction(tx, point, 0, nil, true, nil, 0))
	})

	store := newAssetIntegrationStore(t, engine)
	stored := seed(store)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	acc := store.NewBatchAccumulator()
	bindTestPayloads(t, store, acc)
	defer acc.Reset()
	edgeChain(t, stored, func(tx lcommon.Transaction, point ocommon.Point) {
		require.NoError(t, store.SetTransactionBatchedHistorical(
			tx, point, 0, nil, true, true, acc, txn, 0,
		))
	})
	require.NoError(t, store.FlushBatch(acc, txn))
	require.NoError(t, txn.Commit())

	want := engineEdgeRows(t, perRow)
	require.Len(t, want, 7)
	require.Equal(t, want, engineEdgeRows(t, store))
}

// engineEdgeRows lists the collateral and reference edges by the output and
// the transaction they name, sorted.
func engineEdgeRows(t *testing.T, store *Store) []string {
	t.Helper()
	txTable := store.dialect.QuoteIdentifier("transaction")
	var out []string
	for _, table := range []string{
		utxoCollateralEdgeTable, utxoReferenceEdgeTable,
	} {
		rows, err := store.writeDB.Query(`
SELECT p.hash, u.output_idx, n.hash
FROM ` + table + ` e
JOIN utxo u ON u.id = e.utxo_id
JOIN ` + txTable + ` p ON p.id = u.tx_id
JOIN ` + txTable + ` n ON n.id = e.tx_id`)
		require.NoError(t, err)
		for rows.Next() {
			var (
				producer, naming []byte
				idx              int64
			)
			require.NoError(t, rows.Scan(&producer, &idx, &naming))
			out = append(out, fmt.Sprintf("%s %s:%d %s", table,
				hex.EncodeToString(producer), idx, hex.EncodeToString(naming)))
		}
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
	}
	slices.Sort(out)
	return out
}
