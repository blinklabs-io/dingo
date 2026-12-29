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
	"database/sql"
	"fmt"
	"slices"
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
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, ?, 0, ?, ?, 0)`,
				fixtureCredentialID(t, store, payment),
				fixtureCredentialID(t, store, stake), txID, a.slot,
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

// The page is cut while the rows are read in position order, sorting only the
// rows of one transaction by their addresses' first appearance. Every page, in
// either order, must be the matching slice of the whole listing, including
// pages that start or end inside a transaction with several addresses.
func TestAccountTransactionsPagesMatchWholeListing(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	stake := bytes.Repeat([]byte{0x91}, 28)
	payments := [][]byte{
		bytes.Repeat([]byte{0xf2}, 28),
		bytes.Repeat([]byte{0x03}, 28),
		bytes.Repeat([]byte{0x7a}, 28),
	}
	for i, a := range []struct {
		slot     uint64
		payments []int
	}{
		{10, []int{0}},
		{20, []int{1, 0}},
		{20, []int{2, 1, 0}},
		{30, []int{2}},
		{40, []int{0, 2}},
	} {
		res, err := store.writeDB.Exec(
			`INSERT INTO "transaction" (hash) VALUES (?)`,
			bytes.Repeat([]byte{byte(0xb0 + i)}, 32),
		)
		require.NoError(t, err)
		txID, err := res.LastInsertId()
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			`INSERT INTO applied_transaction (tx_id, slot, block_index, valid) VALUES (?, ?, ?, TRUE)`,
			txID, a.slot, i,
		)
		require.NoError(t, err)
		for _, p := range a.payments {
			_, err = store.writeDB.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, ?, 0, ?, ?, ?)`,
				fixtureCredentialID(t, store, payments[p]),
				fixtureCredentialID(t, store, stake), txID, a.slot, i,
			)
			require.NoError(t, err)
		}
	}
	list := func(order string, limit, offset int) []string {
		rows, err := store.GetAddressTransactionsByCredential(
			0, stake, limit, offset, order, nil, nil, nil,
		)
		require.NoError(t, err)
		ret := make([]string, 0, len(rows))
		for _, r := range rows {
			ret = append(ret, string([]byte{r.PaymentKey[0], r.TxHash[0]}))
		}
		return ret
	}
	for _, order := range []string{"asc", "desc"} {
		whole := list(order, 0, 0)
		require.Len(t, whole, 9, order)
		for limit := 1; limit <= len(whole); limit++ {
			for offset := 0; offset <= len(whole); offset++ {
				require.Equal(t,
					whole[offset:min(offset+limit, len(whole))],
					list(order, limit, offset),
					"order=%s limit=%d offset=%d", order, limit, offset,
				)
			}
		}
	}
	// Within a transaction the addresses list by first appearance, whatever
	// their key bytes: f2 (slot 10), then 03 (slot 20), then 7a.
	require.Equal(t, []string{
		"\xf2\xb0", "\xf2\xb1", "\x03\xb1", "\xf2\xb2", "\x03\xb2", "\x7a\xb2",
		"\x7a\xb3", "\xf2\xb4", "\x7a\xb4",
	}, list("asc", 0, 0))
}

// Rows written before payment_script existed hold NULL there, and a payment
// key can be NULL too. The account's rows group NULLs into one address, as a
// window partition does, so such rows keep their place and their first
// appearance. Two addresses first paid by one transaction order by output
// index, whatever their key bytes. Every page, in either order, is the
// matching slice of the whole listing, including pages that cut that
// transaction.
func TestAccountTransactionsKeepNullCredentialsAndOutputOrder(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	stake := bytes.Repeat([]byte{0x92}, 28)
	type address struct {
		key    []byte
		script any
		name   string
	}
	a := address{bytes.Repeat([]byte{0xf2}, 28), false, "A"}
	nullKey := address{nil, false, "K"}
	x := address{bytes.Repeat([]byte{0xe0}, 28), false, "X"}
	y := address{bytes.Repeat([]byte{0x05}, 28), false, "Y"}
	nullScript := address{bytes.Repeat([]byte{0x7a}, 28), nil, "S"}
	for i, tx := range []struct {
		addresses []address
		outputs   []address
	}{
		{addresses: []address{a}},
		{addresses: []address{nullKey, a}},
		// X and Y are first paid here; Y's key sorts first but X is
		// output 0.
		{addresses: []address{y, x}, outputs: []address{x, y}},
		{addresses: []address{nullScript, x, a}},
		{addresses: []address{y, nullKey}},
	} {
		slot := uint64(10 * (i + 1))
		res, err := store.writeDB.Exec(
			`INSERT INTO "transaction" (hash) VALUES (?)`,
			bytes.Repeat([]byte{byte(0xc0 + i)}, 32),
		)
		require.NoError(t, err)
		txID, err := res.LastInsertId()
		require.NoError(t, err)
		_, err = store.writeDB.Exec(
			`INSERT INTO applied_transaction (tx_id, slot, block_index, valid) VALUES (?, ?, ?, TRUE)`,
			txID, slot, i,
		)
		require.NoError(t, err)
		for _, addr := range tx.addresses {
			_, err = store.writeDB.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, ?, ?, 0, ?, ?, ?)`,
				fixtureCredentialID(t, store, addr.key), addr.script,
				fixtureCredentialID(t, store, stake), txID, slot, i,
			)
			require.NoError(t, err)
		}
		for idx, addr := range tx.outputs {
			_, err = store.writeDB.Exec(`
INSERT INTO utxo (
    tx_id, output_idx, added_slot, amount, payment_key_id, payment_script,
    staking_key_id, credential_tag
) VALUES (?, ?, ?, '1', ?, ?, ?, 0)`,
				txID, idx, slot, fixtureCredentialID(t, store, addr.key),
				addr.script, fixtureCredentialID(t, store, stake),
			)
			require.NoError(t, err)
		}
	}

	names := map[string]string{}
	for _, addr := range []address{a, nullKey, x, y, nullScript} {
		names[fmt.Sprintf("%x/%v", addr.key, addr.script)] = addr.name
	}
	list := func(order string, limit, offset int) []string {
		query, args := accountTransactionsQuery(0, stake, order, nil, nil)
		query, args = addLimitOffset(query, args, limit, offset)
		rows, err := store.writeDB.Query(query, args...)
		require.NoError(t, err)
		defer rows.Close()
		ret := []string{}
		for rows.Next() {
			var (
				key, hash, blockHash []byte
				script               sql.NullBool
				slot, index          int64
			)
			require.NoError(t, rows.Scan(
				&key, &script, &hash, &slot, &index, &blockHash,
			))
			var scriptValue any
			if script.Valid {
				scriptValue = script.Bool
			}
			name := names[fmt.Sprintf("%x/%v", key, scriptValue)]
			ret = append(ret, fmt.Sprintf("%s%x", name, hash[0]&0x0f))
		}
		require.NoError(t, rows.Err())
		return ret
	}
	want := []string{
		"A0", "A1", "K1", "X2", "Y2", "A3", "X3", "S3", "K4", "Y4",
	}
	require.Equal(t, want, list("asc", 0, 0))
	reversed := slices.Clone(want)
	slices.Reverse(reversed)
	require.Equal(t, reversed, list("desc", 0, 0))
	for _, order := range []string{"asc", "desc"} {
		whole := list(order, 0, 0)
		for limit := 1; limit <= len(whole); limit++ {
			for offset := 0; offset <= len(whole); offset++ {
				require.Equal(t,
					whole[offset:min(offset+limit, len(whole))],
					list(order, limit, offset),
					"order=%s limit=%d offset=%d", order, limit, offset,
				)
			}
		}
	}

	// A page holding the NULL payment_script row cannot be returned as a
	// key-or-script address; the pages around it are unaffected by it.
	_, err := store.GetAddressTransactionsByCredential(
		0, stake, 1, 7, "asc", nil, nil, nil,
	)
	require.Error(t, err)
	rows, err := store.GetAddressTransactionsByCredential(
		0, stake, 3, 3, "asc", nil, nil, nil,
	)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, x.key, rows[0].PaymentKey)
	require.Equal(t, y.key, rows[1].PaymentKey)
	require.Equal(t, a.key, rows[2].PaymentKey)
}
