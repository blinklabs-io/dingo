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

package database

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// TestGetTransactionWithAddressesReportsOnChainAddress reads transactions
// through the store. Byron and pointer outputs carry no credential columns
// that identify the address, so the on-chain address must come from the
// output CBOR for outputs and for the inputs that spend them.
func TestGetTransactionWithAddressesReportsOnChainAddress(t *testing.T) {
	t.Parallel()

	db := openTestDBWithStorageMode(t, types.StorageModeAPI)
	raw := rawSQLiteMetadataFixture(t, db)
	payment := bytes.Repeat([]byte{0x71}, lcommon.AddressHashSize)
	pointer := exactAddressTestPointer(t, payment, 0x01)
	byron, err := lcommon.NewAddress(
		"Ae2tdPwUPEZ5uzkzh1o2DHECiUi3iugvnnKHRisPgRRP3CTF4KCMvy54Xd3",
	)
	require.NoError(t, err)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet, payment, nil,
	)
	require.NoError(t, err)

	pointerOut := seedExactAddressUtxo(t, db, raw, pointer, 5, 0x05)
	byronOut := seedExactAddressUtxo(t, db, raw, byron, 6, 0x06)
	spender := seedExactAddressUtxo(t, db, raw, enterprise, 7, 0x07)
	spendInput(t, raw, 5, 7, payment)
	spendInput(t, raw, 6, 7, payment)

	t.Run("outputs", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			hash []byte
			want lcommon.Address
		}{
			{"pointer", pointerOut.TxId, pointer},
			{"byron", byronOut.TxId, byron},
		} {
			tx, err := db.GetTransactionByHashWithAddresses(
				t.Context(), tc.hash, nil,
			)
			require.NoError(t, err, tc.name)
			require.NotNil(t, tx, tc.name)
			require.Len(t, tx.Outputs, 1, tc.name)
			require.Equal(
				t, tc.want.String(), string(tx.Outputs[0].Address), tc.name,
			)
		}
	})
	t.Run("inputs", func(t *testing.T) {
		tx, err := db.GetTransactionByHashWithAddresses(
			t.Context(), spender.TxId, nil,
		)
		require.NoError(t, err)
		require.NotNil(t, tx)
		got := map[string]bool{}
		for _, in := range tx.Inputs {
			got[string(in.Address)] = true
		}
		require.Equal(
			t,
			map[string]bool{pointer.String(): true, byron.String(): true},
			got,
		)
	})
	t.Run("block transactions", func(t *testing.T) {
		blockHash := bytes.Repeat([]byte{0xb1}, 32)
		_, err := raw.Exec(
			`INSERT INTO block_identity (id, hash) VALUES (1, ?)`, blockHash,
		)
		require.NoError(t, err)
		_, err = raw.Exec(
			`UPDATE applied_transaction SET block_id = 1 WHERE tx_id = 7`,
		)
		require.NoError(t, err)
		txs, err := db.GetTransactionsByBlockHashWithAddresses(
			t.Context(), blockHash, nil,
		)
		require.NoError(t, err)
		require.Len(t, txs, 1)
		got := map[string]bool{}
		for _, in := range txs[0].Inputs {
			got[string(in.Address)] = true
		}
		require.Equal(
			t,
			map[string]bool{pointer.String(): true, byron.String(): true},
			got,
		)
		require.Len(t, txs[0].Outputs, 1)
		require.Equal(
			t, enterprise.String(), string(txs[0].Outputs[0].Address),
		)
	})
}
