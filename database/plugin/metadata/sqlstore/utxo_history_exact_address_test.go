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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// seedExactAddressHistory writes, for row i, one output paid to
// addrFor(i) with the credential columns and utxo_address row an API-mode
// writer stores, its producer applied at slot i+1. Every third output is
// spent. It returns each row's cursor in creation order.
func seedExactAddressHistory(
	t *testing.T,
	store *Store,
	rows int,
	addrFor func(row int) lcommon.Address,
) []models.UtxoOrderingCursor {
	t.Helper()
	tx, err := store.writeDB.Begin()
	require.NoError(t, err)
	noStake := lcommon.NewBlake2b224(nil)
	cursors := make([]models.UtxoOrderingCursor, rows)
	for i := range rows {
		addr := addrFor(i)
		slot := uint64(i) + 1 // #nosec G115 -- small fixture index
		txHash := churnHash('x', slot, 0, 32)
		res, err := tx.Exec(
			`INSERT INTO "transaction" (hash) VALUES (?)`,
			txHash,
		)
		require.NoError(t, err)
		txID, err := res.LastInsertId()
		require.NoError(t, err)
		_, err = tx.Exec(
			`INSERT INTO applied_transaction (tx_id, slot, block_index, valid)
VALUES (?, ?, 0, TRUE)`,
			txID, slot,
		)
		require.NoError(t, err)
		var paymentKey, stakingKey []byte
		var credentialTag uint8
		if payment := addr.PaymentKeyHash(); payment != noStake {
			paymentKey = payment.Bytes()
		}
		if stake := addr.StakeKeyHash(); stake != noStake {
			stakingKey = stake.Bytes()
			tag, ok := models.StakeCredentialTagFromAddress(addr)
			require.True(t, ok)
			credentialTag = tag
		}
		res, err = tx.Exec(`
INSERT INTO utxo (
    tx_id, output_idx, payment_key_id, staking_key_id, credential_tag,
    payment_script, added_slot, amount, created_slot, created_block_index
) VALUES (?, 0, ?, ?, ?, ?, ?, '1000000', ?, 0)`,
			txID, testutil.CredentialID(t, tx, paymentKey),
			testutil.CredentialID(t, tx, stakingKey), credentialTag,
			models.PaymentScriptFromAddress(addr), slot, slot,
		)
		require.NoError(t, err)
		utxoID, err := res.LastInsertId()
		require.NoError(t, err)
		_, err = tx.Exec(`
INSERT INTO address (address) VALUES (?)
ON CONFLICT (address) DO NOTHING`, []byte(addr.String()))
		require.NoError(t, err)
		_, err = tx.Exec(`
INSERT INTO utxo_address (utxo_id, address_id, tx_id, output_idx, slot, block_index)
SELECT ?, id, ?, 0, ?, 0 FROM address WHERE address = ?`,
			utxoID, txID, slot, []byte(addr.String()),
		)
		require.NoError(t, err)
		if i%3 == 0 {
			_, err = tx.Exec(
				`INSERT INTO utxo_spend (utxo_id, slot) VALUES (?, ?)`,
				utxoID, slot+1_000,
			)
			require.NoError(t, err)
		}
		cursors[i] = models.UtxoOrderingCursor{Slot: slot, TxId: txHash}
	}
	require.NoError(t, tx.Commit())
	return cursors
}

func mustParseAddress(t *testing.T, value string) lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddress(value)
	require.NoError(t, err)
	return addr
}

// TestUtxoHistoryExactAddressReadsOnlyThatAddress seeds a few outputs of
// each target address among many of an address that shares its credential
// columns: a base address beside the same credentials on another network,
// and a Byron address beside another Byron address (neither has credential
// columns). With the address index complete, the history read must page
// through only the target's outputs in both orders, and its plan must drive
// from idx_utxo_address_order rather than any index that holds the other
// address's outputs.
func TestUtxoHistoryExactAddressReadsOnlyThatAddress(t *testing.T) {
	t.Parallel()
	payment := bytes.Repeat([]byte{0x41}, lcommon.AddressHashSize)
	stake := bytes.Repeat([]byte{0x42}, lcommon.AddressHashSize)
	baseAddr := func(network uint8) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyKey, network, payment, stake,
		)
		require.NoError(t, err)
		return addr
	}
	cases := map[string][2]lcommon.Address{
		"base": {
			baseAddr(lcommon.AddressNetworkTestnet),
			baseAddr(lcommon.AddressNetworkMainnet),
		},
		"byron": {
			mustParseAddress(
				t,
				"Ae2tdPwUPEZDoUnyXuAgqzhkjNXNJeiZ5nqwprg9sArZmRNjySfJ5uz4FjB",
			),
			mustParseAddress(
				t,
				"Ae2tdPwUPEZKQuZh2UndEoTKEakMYHGNjJVYmNZgJk2qqgHouxDsA5oT83n",
			),
		},
	}
	const rows = 400
	for name, addrs := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, recorder := newRecordingSQLiteStore(t)
			// One target output in every 40, so the other address's history
			// dwarfs the target's.
			isTarget := func(row int) bool { return row%40 == 7 }
			cursors := seedExactAddressHistory(
				t, store, rows,
				func(row int) lcommon.Address {
					if isTarget(row) {
						return addrs[0]
					}
					return addrs[1]
				},
			)
			var want []string
			for row, cursor := range cursors {
				if isTarget(row) {
					want = append(want, fmt.Sprintf("%x", cursor.TxId))
				}
			}
			pattern, err := models.ExactUtxoAddressPattern(addrs[0])
			require.NoError(t, err)

			for _, descending := range []bool{false, true} {
				expected := slices.Clone(want)
				if descending {
					slices.Reverse(expected)
				}
				query := models.UtxoHistoryQuery{
					AddressPatterns:     []models.UtxoAddressPattern{pattern},
					ExactAddressIndexed: true,
					Descending:          descending,
					Limit:               3,
				}
				var got []string
				var statement string
				for {
					mark := len(recorder.snapshot())
					page, err := store.GetUtxosWithHistory(&query, nil)
					require.NoError(t, err)
					for _, recorded := range recorder.snapshot()[mark:] {
						if strings.Contains(recorded, "created_transaction") {
							statement = recorded
						}
					}
					for _, utxo := range page {
						got = append(got, fmt.Sprintf("%x", utxo.TxId))
					}
					// The page holds only target outputs, so a short page
					// ends the stream.
					if len(page) < query.Limit {
						break
					}
					last := page[len(page)-1]
					query.After = &models.UtxoOrderingCursor{
						Slot:       last.TxSlot,
						BlockIndex: last.TxBlockIndex,
						OutputIdx:  last.OutputIdx,
						TxId:       last.TxId,
					}
				}
				require.Equal(t, expected, got, "descending=%v", descending)

				require.NotEmpty(t, statement)
				args := make([]any, strings.Count(statement, "?"))
				for i := range args {
					args[i] = int64(1)
				}
				plan := queryPlan(t, store.writeDB, statement, args...)
				label := fmt.Sprintf(
					"descending=%v\nplan: %s",
					descending,
					plan,
				)
				require.Contains(t, plan, "idx_utxo_address_order", label)
				require.NotRegexp(t, utxoTableScan, plan, label)
				for line := range strings.SplitSeq(plan, "\n") {
					if strings.Contains(line, " utxo ") ||
						strings.HasSuffix(line, " utxo") {
						require.Contains(
							t, line, "INTEGER PRIMARY KEY",
							"utxo must be read by row id only: %s", label,
						)
					}
				}
				require.NotContains(t, plan, "TEMP B-TREE FOR ORDER BY", label)
			}
		})
	}
}

// TestUtxoHistoryIndexedExactBranchRejectsSharedCredentials covers queries the
// address index cannot drive alone. Address A shares every credential column
// with A' on another network; C has its own payment key. With the index
// complete, each exact branch must reject A' in SQL, whether it is combined
// with a credential pattern or with another exact address.
func TestUtxoHistoryIndexedExactBranchRejectsSharedCredentials(t *testing.T) {
	t.Parallel()
	payment := bytes.Repeat([]byte{0x51}, lcommon.AddressHashSize)
	otherPayment := bytes.Repeat([]byte{0x53}, lcommon.AddressHashSize)
	stake := bytes.Repeat([]byte{0x52}, lcommon.AddressHashSize)
	newAddr := func(
		kind uint8, network uint8, pay []byte, stk []byte,
	) lcommon.Address {
		addr, err := lcommon.NewAddressFromParts(kind, network, pay, stk)
		require.NoError(t, err)
		return addr
	}
	addrA := newAddr(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet, payment, stake,
	)
	addrShared := newAddr(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkMainnet, payment, stake,
	)
	addrC := newAddr(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet,
		otherPayment, nil,
	)
	exactA, err := models.ExactUtxoAddressPattern(addrA)
	require.NoError(t, err)
	exactC, err := models.ExactUtxoAddressPattern(addrC)
	require.NoError(t, err)
	cases := map[string][]models.UtxoAddressPattern{
		"exact and credential": {
			exactA,
			{PaymentPart: otherPayment},
		},
		"several exact": {exactA, exactC},
	}
	for name, patterns := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, _ := newRecordingSQLiteStore(t)
			addrs := []lcommon.Address{addrA, addrShared, addrC}
			cursors := seedExactAddressHistory(
				t, store, 30,
				func(row int) lcommon.Address { return addrs[row%3] },
			)
			var want []string
			for row, cursor := range cursors {
				if row%3 != 1 {
					want = append(want, fmt.Sprintf("%x", cursor.TxId))
				}
			}
			for _, indexed := range []bool{true, false} {
				rows, err := store.GetUtxosWithHistory(
					&models.UtxoHistoryQuery{
						AddressPatterns:     patterns,
						ExactAddressIndexed: indexed,
					},
					nil,
				)
				require.NoError(t, err)
				var got []string
				for _, utxo := range rows {
					got = append(got, fmt.Sprintf("%x", utxo.TxId))
				}
				if indexed {
					require.Equal(t, want, got)
					continue
				}
				// Without the index the store narrows only by credential
				// and leaves A' for the CBOR match, which shows the seeded
				// rows do share A's credential columns.
				require.Len(t, got, len(cursors))
			}
		})
	}
}
