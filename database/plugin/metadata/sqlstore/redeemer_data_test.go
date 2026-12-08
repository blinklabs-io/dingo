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
	"testing"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// Plutus data a transaction passes only as a redeemer argument has no datum
// row; GetRedeemerData finds it by the hash of its bytes, and replaying or
// rolling back the transaction keeps the lookup consistent with redeemer.
func TestGetRedeemerDataByHash(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	bindTestPayloads(t, store, txn)

	spendData := []byte{0xd8, 0x79, 0x9f, 0x01, 0xff}
	mintData := []byte{0xd8, 0x7a, 0x80}
	value := func(data []byte) lcommon.RedeemerValue {
		var datum lcommon.Datum
		datum.SetCbor(data)
		return lcommon.RedeemerValue{
			Data:    datum,
			ExUnits: lcommon.ExUnits{Memory: 1, Steps: 2},
		}
	}
	tx, point := redeemerTx(t, redeemerTxOptions{
		seed: 0x71,
		redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: value(spendData),
			{Tag: lcommon.RedeemerTagMint, Index: 0}:  value(mintData),
		},
	})
	require.NoError(t, store.SetTransaction(tx, point, 0, nil, true, txn, 0))

	for _, data := range [][]byte{spendData, mintData} {
		got, err := store.GetRedeemerData(lcommon.Blake2b256Hash(data), txn)
		require.NoError(t, err)
		require.Equal(t, data, got)
	}
	missing, err := store.GetRedeemerData(
		lcommon.NewBlake2b256(bytes.Repeat([]byte{0x01}, 32)), txn,
	)
	require.NoError(t, err)
	require.Nil(t, missing)

	countRows := func() int {
		var rows int
		require.NoError(t, rawDB(t, store, txn).QueryRowContext(
			context.Background(), `SELECT COUNT(*) FROM redeemer_data`,
		).Scan(&rows))
		return rows
	}
	require.NoError(t, store.SetTransaction(tx, point, 0, nil, true, txn, 0))
	require.Equal(t, 2, countRows(), "a replay rewrites rather than duplicates")

	require.NoError(t, store.DeleteTransactionsAfterSlot(point.Slot-1, txn))
	require.Zero(t, countRows(), "a rollback removes the rows")
	got, err := store.GetRedeemerData(lcommon.Blake2b256Hash(spendData), txn)
	require.NoError(t, err)
	require.Nil(t, got)
}
