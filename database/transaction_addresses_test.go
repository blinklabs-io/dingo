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
	"database/sql"
	"testing"

	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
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

// TestGetTransactionWithAddressesReadsIndexWithoutCbor asserts a spent input
// whose output CBOR is gone, as history expiry leaves it, is reported with the
// address the utxo_address index holds instead of failing the read.
func TestGetTransactionWithAddressesReadsIndexWithoutCbor(t *testing.T) {
	t.Parallel()

	db := openTestDBWithStorageMode(t, types.StorageModeAPI)
	raw := rawSQLiteMetadataFixture(t, db)
	payment := bytes.Repeat([]byte{0x72}, lcommon.AddressHashSize)
	byron, err := lcommon.NewAddress(
		"Ae2tdPwUPEZ5uzkzh1o2DHECiUi3iugvnnKHRisPgRRP3CTF4KCMvy54Xd3",
	)
	require.NoError(t, err)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet, payment, nil,
	)
	require.NoError(t, err)

	spent := seedExactAddressUtxo(t, db, raw, byron, 5, 0x15)
	spender := seedExactAddressUtxo(t, db, raw, enterprise, 7, 0x17)
	spendInput(t, raw, 5, 7, payment)
	indexUtxoAddress(t, raw, 5, 0, byron)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *Txn) error {
		return db.Blob().DeleteUtxo(txn.Blob(), spent.TxId, spent.OutputIdx)
	}))

	tx, err := db.GetTransactionByHashWithAddresses(
		t.Context(), spender.TxId, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, tx)
	require.Len(t, tx.Inputs, 1)
	require.Equal(t, byron.String(), string(tx.Inputs[0].Address))
}

// TestGetTransactionWithAddressesFillsCollateral asserts the collateral input
// and collateral return of a phase-2-invalid transaction, which Mesh reports
// as its operations, carry their on-chain addresses.
func TestGetTransactionWithAddressesFillsCollateral(t *testing.T) {
	t.Parallel()

	db := openTestDBWithStorageMode(t, types.StorageModeAPI)
	raw := rawSQLiteMetadataFixture(t, db)
	payment := bytes.Repeat([]byte{0x73}, lcommon.AddressHashSize)
	pointer := exactAddressTestPointer(t, payment, 0x02)
	byron, err := lcommon.NewAddress(
		"Ae2tdPwUPEZ5uzkzh1o2DHECiUi3iugvnnKHRisPgRRP3CTF4KCMvy54Xd3",
	)
	require.NoError(t, err)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet, payment, nil,
	)
	require.NoError(t, err)

	seedExactAddressUtxo(t, db, raw, byron, 5, 0x25)
	spender := seedExactAddressUtxo(t, db, raw, enterprise, 7, 0x27)
	addInputEdge(t, raw, "utxo_collateral_edge", 5, 7, payment)
	_, err = raw.Exec(`UPDATE applied_transaction SET valid = FALSE WHERE tx_id = 7`)
	require.NoError(t, err)
	_, err = raw.Exec(`
INSERT INTO utxo (
    tx_id, collateral_return_for_tx_id, payment_key_id, added_slot, amount,
    output_idx, payment_script
) VALUES (7, 7, ?, 7, '1000000', 1, FALSE)`,
		testutil.CredentialID(t, raw, payment))
	require.NoError(t, err)
	indexUtxoAddress(t, raw, 7, 1, pointer)

	tx, err := db.GetTransactionByHashWithAddresses(
		t.Context(), spender.TxId, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, tx)
	require.False(t, tx.Valid)
	require.Len(t, tx.Collateral, 1)
	require.Equal(t, byron.String(), string(tx.Collateral[0].Address))
	require.NotNil(t, tx.CollateralReturn)
	require.Equal(t, pointer.String(), string(tx.CollateralReturn.Address))
}

// indexUtxoAddress writes the utxo_address row of the output of producer at
// outputIdx.
func indexUtxoAddress(
	t *testing.T,
	raw *sql.DB,
	producer uint,
	outputIdx uint32,
	addr lcommon.Address,
) {
	t.Helper()
	var utxoID int64
	require.NoError(t, raw.QueryRow(
		`SELECT id FROM utxo WHERE tx_id = ? AND output_idx = ?`,
		producer, outputIdx,
	).Scan(&utxoID))
	testutil.InsertUtxoAddress(t, raw, utxoID, []byte(addr.String()))
}
