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
	"github.com/stretchr/testify/require"
)

// A range's upper bound drops later rows before first appearance is
// computed, which cannot change it; the lower bound keeps the earlier rows,
// which decide it. An address first seen before the range still orders
// ahead of one first paid inside it, whatever their key bytes.
func TestAccountTransactionsRangeKeepsFirstSeenOrder(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	stake := bytes.Repeat([]byte{0x90}, 28)
	older := bytes.Repeat([]byte{0xf1}, 28) // first seen in slot 10
	newer := bytes.Repeat([]byte{0x01}, 28) // first seen in slot 20
	later := bytes.Repeat([]byte{0x02}, 28) // only in slot 30

	type assoc struct {
		hash     byte
		slot     uint64
		payments [][]byte
	}
	for _, a := range []assoc{
		{0xa1, 10, [][]byte{older}},
		{0xa2, 20, [][]byte{newer, older}},
		{0xa3, 30, [][]byte{later}},
	} {
		res, err := store.writeDB.Exec(
			`INSERT INTO "transaction" (hash) VALUES (?)`,
			bytes.Repeat([]byte{a.hash}, 32),
		)
		require.NoError(t, err)
		txID, err := res.LastInsertId()
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			`INSERT INTO applied_transaction (tx_id, slot, block_index, valid) VALUES (?, ?, 0, TRUE)`,
			txID, a.slot,
		)
		require.NoError(t, err)
		for _, payment := range a.payments {
			_, err = store.writeDB.Exec(`
INSERT INTO address_transaction (
    payment_key, payment_script, staking_key, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, ?, 0, ?, ?, 0)`,
				payment, stake, txID, a.slot,
			)
			require.NoError(t, err)
		}
	}

	list := func(from, to *models.AddressTransactionPosition) []string {
		rows, err := store.GetAddressTransactionsByCredential(
			0, stake, 100, 0, "asc", from, to, nil,
		)
		require.NoError(t, err)
		ret := make([]string, 0, len(rows))
		for _, r := range rows {
			ret = append(ret, string([]byte{r.PaymentKey[0], r.TxHash[0]}))
		}
		return ret
	}
	row := func(payment []byte, hash byte) string {
		return string([]byte{payment[0], hash})
	}
	at := func(slot uint64) *models.AddressTransactionPosition {
		return &models.AddressTransactionPosition{Slot: slot}
	}

	require.Equal(t, []string{
		row(older, 0xa1), row(older, 0xa2), row(newer, 0xa2),
	}, list(nil, at(20)))
	require.Equal(t, []string{
		row(older, 0xa2), row(newer, 0xa2),
	}, list(at(20), at(20)))
	require.Equal(t, []string{
		row(older, 0xa2), row(newer, 0xa2), row(later, 0xa3),
	}, list(at(20), nil))
}
