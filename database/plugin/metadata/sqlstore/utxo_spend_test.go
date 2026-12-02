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
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func testutilTransactionID(t *testing.T, store *Store, hash []byte) int64 {
	t.Helper()
	return testutil.TransactionID(t, store.writeDB, hash)
}

func mockInput(t *testing.T, hash []byte, idx int) ledger.TransactionInput {
	t.Helper()
	return shelley.MustNewShelleyTransactionInput(hex.EncodeToString(hash), idx)
}

// spendRowOf returns the spend row of the output (hash, idx): its slot and
// the spender's hash. found is false while the output is live.
func spendRowOf(
	t *testing.T,
	store *Store,
	hash []byte,
	idx uint32,
) (slot int64, spender []byte, found bool) {
	t.Helper()
	var spenderHash []byte
	err := store.writeDB.QueryRow(`
SELECT s.slot, (SELECT hash FROM "transaction" WHERE id = s.spender_tx_id)
FROM utxo JOIN utxo_spend s ON s.utxo_id = utxo.id
WHERE utxo.tx_id = (SELECT id FROM "transaction" WHERE hash = ?)
  AND utxo.output_idx = ?`, hash, int64(idx)).Scan(&slot, &spenderHash)
	if err == sql.ErrNoRows {
		return 0, nil, false
	}
	require.NoError(t, err)
	return slot, spenderHash, true
}

// spenderOf builds a transaction that spends the single output (hash, idx).
func spenderOf(
	t *testing.T,
	seed byte,
	hash []byte,
	idx uint32,
) (lcommon.Transaction, ocommon.Point) {
	t.Helper()
	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(hash).WithIndex(idx).Build()
	require.NoError(t, err)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{seed}, 28),
		nil,
	)
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(addr.String()).
		WithLovelace(1_000_000).
		Build()
	require.NoError(t, err)
	txID := bytes.Repeat([]byte{seed}, 32)
	tx, err := mockledger.NewTransactionBuilder().
		WithId(txID).
		WithInputs(input).
		WithOutputs(output).
		WithValid(true).
		Build()
	require.NoError(t, err)
	return tx, ocommon.Point{Slot: 100 + uint64(seed), Hash: txID}
}

func applySpender(
	t *testing.T,
	store *Store,
	tx lcommon.Transaction,
	point ocommon.Point,
) error {
	t.Helper()
	return store.SetTransaction(tx, point, 0, nil, false, nil, 0)
}

// A spend is a row appended to utxo_spend: the output's row is untouched, the
// output stops being live, and a read that includes spent outputs reports the
// spend slot and spender.
func TestSpendIsAnAppendedRow(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	fx := buildSharedCredentialTx(t, 0x61)
	seedConsumedUtxo(t, store, fx)

	live, err := store.GetUtxo(fx.consumedTxID, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, live, "an unspent output is live")
	require.Zero(t, live.DeletedSlot)
	_, _, found := spendRowOf(t, store, fx.consumedTxID, 0)
	require.False(t, found, "an unspent output has no spend row")
	before := utxoRowsOf(t, store, fx.consumedTxID)

	require.NoError(t, store.SetTransaction(
		fx.tx, fx.point, 0, fx.certDeposits, false, nil, 0,
	))

	slot, spender, found := spendRowOf(t, store, fx.consumedTxID, 0)
	require.True(t, found)
	require.EqualValues(t, fx.point.Slot, slot)
	require.Equal(t, fx.point.Hash, spender)
	gone, err := store.GetUtxo(fx.consumedTxID, 0, nil)
	require.NoError(t, err)
	require.Nil(t, gone, "a spent output is not live")
	spent, err := store.GetUtxoIncludingSpent(fx.consumedTxID, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, spent)
	require.Equal(t, fx.point.Slot, spent.DeletedSlot)
	require.EqualValues(t, fx.point.Hash, spent.SpentAtTxHash)
	state, err := store.GetUtxoSpendState(fx.consumedTxID, 0, nil)
	require.NoError(t, err)
	require.Equal(t, fx.point.Slot, state.DeletedSlot)
	require.Equal(t, before, utxoRowsOf(t, store, fx.consumedTxID),
		"a spend must not rewrite the output row")
}

// utxoRowsOf renders every column of the outputs of the transaction hash
// names, so a comparison sees a change to any of them.
func utxoRowsOf(t *testing.T, store *Store, hash []byte) []string {
	t.Helper()
	rows, err := store.writeDB.Query(
		`SELECT * FROM utxo WHERE tx_id =
(SELECT id FROM "transaction" WHERE hash = ?) ORDER BY id`, hash,
	)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	var out []string
	for rows.Next() {
		values := make([]any, len(cols))
		dest := make([]any, len(cols))
		for i := range values {
			dest[i] = &values[i]
		}
		require.NoError(t, rows.Scan(dest...))
		out = append(out, fmt.Sprintf("%v", values))
	}
	require.NoError(t, rows.Err())
	require.NotEmpty(t, out)
	return out
}

// A rollback to a slot removes the spend rows above it and no others, and the
// outputs those spends covered are live again.
func TestRollbackDeletesSpendRowsAboveTheSlot(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	early := bytes.Repeat([]byte{0x71}, 32)
	late := bytes.Repeat([]byte{0x72}, 32)
	for _, hash := range [][]byte{early, late} {
		_, err := store.writeDB.Exec(
			`INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, 0, 1, '1000000')`,
			testutilTransactionID(t, store, hash),
		)
		require.NoError(t, err)
	}
	for seed, hash := range map[byte][]byte{0x01: early, 0x02: late} {
		tx, point := spenderOf(t, seed, hash, 0)
		require.NoError(t, applySpender(t, store, tx, point))
	}
	earlySlot, _, found := spendRowOf(t, store, early, 0)
	require.True(t, found)
	lateSlot, _, found := spendRowOf(t, store, late, 0)
	require.True(t, found)
	require.Less(t, earlySlot, lateSlot)

	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(uint64(earlySlot), nil))

	_, _, found = spendRowOf(t, store, early, 0)
	require.True(t, found, "a spend at the rollback slot stays")
	_, _, found = spendRowOf(t, store, late, 0)
	require.False(t, found, "a spend above the rollback slot is deleted")
	utxo, err := store.GetUtxo(late, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, utxo, "the output is live again")
	utxo, err = store.GetUtxo(early, 0, nil)
	require.NoError(t, err)
	require.Nil(t, utxo)
}

// An output is spent once: a second spender is a conflict, and the primary key
// of utxo_spend refuses a second row for the output even when a writer skips
// the lookup.
func TestSecondSpendOfAnOutputIsRejected(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := bytes.Repeat([]byte{0x81}, 32)
	_, err := store.writeDB.Exec(
		`INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, 0, 1, '1000000')`,
		testutilTransactionID(t, store, hash),
	)
	require.NoError(t, err)

	first, firstPoint := spenderOf(t, 0x01, hash, 0)
	require.NoError(t, applySpender(t, store, first, firstPoint))
	second, secondPoint := spenderOf(t, 0x02, hash, 0)
	err = applySpender(t, store, second, secondPoint)
	require.ErrorIs(t, err, types.ErrUtxoConflict)
	_, spender, found := spendRowOf(t, store, hash, 0)
	require.True(t, found)
	require.Equal(t, firstPoint.Hash, spender, "the first spend stands")

	var utxoID int64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT id FROM utxo WHERE tx_id =
(SELECT id FROM "transaction" WHERE hash = ?)`, hash,
	).Scan(&utxoID))
	_, err = store.writeDB.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
VALUES (?, NULL, 5)`, utxoID,
	)
	require.Error(t, err)
	require.True(t, isUniqueViolation(err), "got %v", err)

	// The same transaction applied again is not a conflict.
	require.NoError(t, applySpender(t, store, first, firstPoint))
}

// An input with no stored output spends nothing and is not an error, as for
// an output pruned before the spend.
func TestSpendOfAnAbsentOutputIsIgnored(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	tx, point := spenderOf(t, 0x03, bytes.Repeat([]byte{0x91}, 32), 4)
	require.NoError(t, applySpender(t, store, tx, point))
	var rows int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM utxo_spend`).Scan(&rows))
	require.Zero(t, rows)
}

// The direct spend of one output fills in a spender an earlier write left out
// and refuses an output spent by another transaction.
func TestSetUtxoDeletedAtSlotNamesTheSpender(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := bytes.Repeat([]byte{0xa1}, 32)
	_, err := store.writeDB.Exec(
		`INSERT INTO utxo (tx_id, output_idx, added_slot, amount)
VALUES (?, 0, 1, '1000000')`,
		testutilTransactionID(t, store, hash),
	)
	require.NoError(t, err)
	spenderHash := bytes.Repeat([]byte{0xa2}, 32)
	testutilTransactionID(t, store, spenderHash)
	other := bytes.Repeat([]byte{0xa3}, 32)
	testutilTransactionID(t, store, other)
	input := mockInput(t, hash, 0)

	// An unnamed spend at slot 50, as MarkUtxosDeletedAtSlot records it.
	require.NoError(t, store.MarkUtxosDeletedAtSlot(
		nil, []types.UtxoKey{{TxId: hash, OutputIdx: 0}}, 50,
	))
	slot, spender, found := spendRowOf(t, store, hash, 0)
	require.True(t, found)
	require.EqualValues(t, 50, slot)
	require.Nil(t, spender)

	require.ErrorIs(t, store.SetUtxoDeletedAtSlot(input, 51, spenderHash, nil),
		types.ErrUtxoConflict, "a different slot is another spend")
	require.NoError(t, store.SetUtxoDeletedAtSlot(input, 50, spenderHash, nil))
	_, spender, _ = spendRowOf(t, store, hash, 0)
	require.Equal(t, spenderHash, spender)
	require.ErrorIs(t, store.SetUtxoDeletedAtSlot(input, 50, other, nil),
		types.ErrUtxoConflict, "a named spender is final")
	require.ErrorIs(t, store.SetUtxoDeletedAtSlot(
		mockInput(t, bytes.Repeat([]byte{0xa4}, 32), 0), 50, spenderHash, nil,
	), types.ErrUtxoNotFound)
}

// An import of an output that already carries a spend keeps one spend row, and
// a live re-import of it clears the spend.
func TestImportedSpentOutputGetsASpendRow(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	hash := bytes.Repeat([]byte{0xb1}, 32)
	spender := bytes.Repeat([]byte{0xb2}, 32)
	testutilTransactionID(t, store, spender)
	model := models.Utxo{
		TxId: hash, OutputIdx: 0, AddedSlot: 10, Amount: 7,
		DeletedSlot: 20, SpentAtTxHash: spender,
	}
	require.NoError(t, store.ImportUtxos([]models.Utxo{model}, nil))
	slot, got, found := spendRowOf(t, store, hash, 0)
	require.True(t, found)
	require.EqualValues(t, 20, slot)
	require.Equal(t, spender, got)
	require.NoError(t, store.ImportUtxos([]models.Utxo{model}, nil))
	var rows int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM utxo_spend`).Scan(&rows))
	require.Equal(t, 1, rows)

	model.DeletedSlot, model.SpentAtTxHash = 0, nil
	require.NoError(t, store.ImportUtxos([]models.Utxo{model}, nil))
	_, _, found = spendRowOf(t, store, hash, 0)
	require.False(t, found)
}
