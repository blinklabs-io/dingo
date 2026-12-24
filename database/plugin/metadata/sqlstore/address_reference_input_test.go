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
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/require"
)

// TestAddressTransactionIndexOmitsReferenceInputs indexes a transaction that
// spends one output, pledges another as collateral and only references a
// third, as Preview transaction cd0d3c20… references an output of the
// script address addr_test1xznnmfk4…. db-sync's address history is a
// transaction's inputs and outputs, so the referenced address gets no row.
func TestAddressTransactionIndexOmitsReferenceInputs(t *testing.T) {
	t.Parallel()
	store := newAPIModeSQLiteStore(t, nil)
	ctx := context.Background()
	referenced, err := hex.DecodeString(
		"a73da6d58ba98ea23bf64b39a72f76208a7cc7ea595e178b95a22330",
	)
	require.NoError(t, err)
	spent := bytes.Repeat([]byte{0x71}, 28)
	pledged := bytes.Repeat([]byte{0x72}, 28)
	var inputs []shelley.ShelleyTransactionInput
	for i, payment := range [][]byte{spent, pledged, referenced} {
		producer := bytes.Repeat([]byte{byte(0x11 + i)}, 32)
		_, err := testutil.ExecTransactionInsert(store.writeDB, `
INSERT INTO "transaction" (hash, block_hash, slot, type, block_index, valid)
VALUES (?, ?, 1, 6, ?, TRUE)`, producer, bytes.Repeat([]byte{0xaa}, 32), i)
		require.NoError(t, err)
		_, err = store.writeDB.ExecContext(ctx, `
INSERT INTO utxo (
    tx_id, output_idx, payment_key_id, payment_script, credential_tag,
    added_slot, amount
) VALUES (?, 0, ?, ?, 0, 1, '1000000')`,
			testutil.TransactionID(t, store.writeDB, producer),
			testutil.CredentialID(t, store.writeDB, payment),
			bytes.Equal(payment, referenced),
		)
		require.NoError(t, err)
		input, err := shelley.NewShelleyTransactionInput(
			hex.EncodeToString(producer), 0,
		)
		require.NoError(t, err)
		inputs = append(inputs, input)
	}
	tx := &babbage.BabbageTransaction{
		Body: babbage.BabbageTransactionBody{
			TxInputs:          shelley.NewShelleyTransactionInputSet(inputs[:1]),
			TxCollateral:      cbor.NewSetType(inputs[1:2], false),
			TxReferenceInputs: cbor.NewSetType(inputs[2:], false),
		},
		TxIsValid: true,
	}
	hash := bytes.Repeat([]byte{0x33}, 32)
	result, err := testutil.ExecTransactionInsert(store.writeDB, `
INSERT INTO "transaction" (hash, block_hash, slot, type, block_index, valid)
VALUES (?, ?, 2, 6, 0, TRUE)`, hash, bytes.Repeat([]byte{0xab}, 32))
	require.NoError(t, err)
	id, err := result.LastInsertId()
	require.NoError(t, err)
	rows := &rowBatch{}
	require.NoError(t, store.indexTransactionAddresses(
		ctx, store.writeDB, rows, id, tx, 2, 0, nil,
		store.dialect.ParameterLimit(), true,
	))
	require.NoError(t, rows.flush(
		ctx, newDialectQueryer(store.writeDB, store.dialect.Name()),
		nil, store.dialect.ParameterLimit(),
	))

	found, err := store.readDB.QueryContext(ctx,
		`SELECT c.hash FROM address_transaction at
JOIN credential c ON c.id = at.payment_key_id
WHERE at.transaction_id = ? ORDER BY c.hash`, id)
	require.NoError(t, err)
	defer found.Close()
	var got [][]byte
	for found.Next() {
		var payment []byte
		require.NoError(t, found.Scan(&payment))
		got = append(got, payment)
	}
	require.NoError(t, found.Err())
	require.Equal(t, [][]byte{spent, pledged}, got)
}
