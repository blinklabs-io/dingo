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
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func supplyRows(t testing.TB, store *Store) map[int64]int64 {
	t.Helper()
	rows, err := store.writeDB.QueryContext(
		context.Background(), `SELECT slot, total FROM script_locked_supply`,
	)
	require.NoError(t, err)
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var slot, total int64
		require.NoError(t, rows.Scan(&slot, &total))
		out[slot] = total
	}
	require.NoError(t, rows.Err())
	return out
}

func applySupply(t testing.TB, store *Store, deltas map[int64]int64) error {
	t.Helper()
	return store.withWriteTransaction(
		nil,
		func(db queryer, ctx context.Context) error {
			return store.applyScriptLockedDeltas(
				ctx, db, scriptLockedDeltas{bySlot: deltas},
			)
		},
	)
}

func insertSupplyRows(t testing.TB, store *Store, rows map[int64]int64) {
	t.Helper()
	for slot, total := range rows {
		_, err := store.writeDB.Exec(
			`INSERT INTO script_locked_supply (slot, total) VALUES (?, ?)`,
			slot, total,
		)
		require.NoError(t, err)
	}
}

func TestScriptLockedSupplyEmptyReadsZero(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.Zero(t, got)
}

// A row is the total after its slot, so a change at a slot below the newest
// row moves every row from there on.
func TestScriptLockedSupplyOutOfOrderSlotsShiftLaterRows(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, applySupply(t, store, map[int64]int64{10: 5}))
	require.NoError(t, applySupply(t, store, map[int64]int64{30: 7}))
	require.NoError(t, applySupply(t, store, map[int64]int64{20: 3}))
	require.NoError(t, applySupply(t, store, map[int64]int64{10: 1}))
	require.Equal(
		t, map[int64]int64{10: 6, 20: 9, 30: 16}, supplyRows(t, store),
	)
	// One flush with several slots lands the same rows as one flush each. The
	// change at slot 5 is older than every row, so it only moves the rows
	// above it.
	require.NoError(t, applySupply(t, store, map[int64]int64{
		5: 2, 25: 4, 40: -1,
	}))
	require.Equal(
		t,
		map[int64]int64{10: 8, 20: 11, 25: 15, 30: 22, 40: 21},
		supplyRows(t, store),
	)
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.EqualValues(t, 21, got)
}

// A change older than every row has no base to sum from: the oldest row
// already counts what the change describes, so it only moves the rows above.
// Writing the change alone as a row would leave a total a rollback would
// then trust.
func TestScriptLockedSupplyBelowOldestRowShiftsWithoutARow(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertSupplyRows(t, store, map[int64]int64{100: 1000})

	require.NoError(t, applySupply(t, store, map[int64]int64{50: -10}))
	require.Equal(t, map[int64]int64{100: 990}, supplyRows(t, store))
	require.NoError(t, applySupply(t, store, map[int64]int64{60: 4}))
	require.Equal(t, map[int64]int64{100: 994}, supplyRows(t, store))
}

func TestScriptLockedSupplyRejectsOverflow(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertSupplyRows(t, store, map[int64]int64{10: math.MaxInt64 - 5})
	require.ErrorContains(
		t, applySupply(t, store, map[int64]int64{11: 10}), "out of range",
	)
	require.ErrorContains(
		t, applySupply(t, store, map[int64]int64{10: 10}), "out of range",
	)
	require.Equal(
		t, map[int64]int64{10: math.MaxInt64 - 5}, supplyRows(t, store),
	)
}

func TestScriptLockedSupplyReadRejectsNegativeTotal(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertSupplyRows(t, store, map[int64]int64{10: -1})
	_, err := store.GetScriptLockedSupply(nil)
	require.ErrorContains(t, err, "negative")
}

func insertRawScriptUtxo(
	t testing.TB, store *Store, id int64, added int64, spentAt int64,
	amount string, script bool,
) {
	t.Helper()
	_, err := store.writeDB.Exec(
		`INSERT INTO "transaction" (id, hash) VALUES (?, ?)
ON CONFLICT (hash) DO NOTHING`,
		id, hash32(byte(id)),
	)
	require.NoError(t, err)
	_, err = store.writeDB.Exec(
		`INSERT INTO utxo (id, tx_id, output_idx, added_slot, amount, payment_script)
VALUES (?, ?, 0, ?, ?, ?)`,
		id, id, added, amount, script,
	)
	require.NoError(t, err)
	if spentAt > 0 {
		_, err = store.writeDB.Exec(
			`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) VALUES (?, ?, ?)`,
			id, id, spentAt,
		)
		require.NoError(t, err)
	}
}

// A rollback to a slot keeps the rows at or below it.
func TestRollbackKeepsSupplyRowsAtOrBelowSlot(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertSupplyRows(t, store, map[int64]int64{10: 100, 20: 150, 30: 90, 40: 200})
	insertRawScriptUtxo(t, store, 1, 10, 0, "100", true)

	require.NoError(t, store.DeleteUtxosAfterSlot(20, nil))
	require.NoError(t, store.DeleteTransactionsAfterSlot(20, nil))
	require.Len(
		t, supplyRows(t, store), 4,
		"only the last step of the sweep drops rows",
	)
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(20, nil))
	require.Equal(
		t, map[int64]int64{10: 100, 20: 150}, supplyRows(t, store),
	)
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.EqualValues(t, 150, got)
}

// A rollback below the only aggregate row (a seed written at a later slot)
// rebuilds the base from the restored rows instead of reading zero.
func TestRollbackBelowSeedRowRebuildsFromRestoredRows(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertRawScriptUtxo(t, store, 1, 10, 0, "400", true)
	insertRawScriptUtxo(t, store, 2, 20, 90, "250", true)
	insertRawScriptUtxo(t, store, 3, 20, 0, "999", false)
	insertRawScriptUtxo(t, store, 4, 95, 0, "70", true)
	insertSupplyRows(t, store, map[int64]int64{100: 470})

	require.NoError(t, store.DeleteUtxosAfterSlot(50, nil))
	require.NoError(t, store.DeleteTransactionsAfterSlot(50, nil))
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(50, nil))

	require.Equal(t, map[int64]int64{50: 650}, supplyRows(t, store))
	require.EqualValues(t, 650, fullScanScriptLockedSupply(t, store))
}

// An output of a rolled-back transaction that carries an older added slot (an
// output an import stored before its producer was applied) leaves the rows it
// was live at, which the slot-based trim does not reach.
func TestRollbackRemovesOldOutputOfRolledBackTransaction(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertRawScriptUtxo(t, store, 1, 10, 0, "400", true)
	insertRawScriptUtxo(t, store, 2, 20, 0, "250", true)
	_, err := store.writeDB.Exec(
		`INSERT INTO applied_transaction (tx_id, slot, block_index, valid)
VALUES (2, 80, 0, TRUE)`,
	)
	require.NoError(t, err)
	insertSupplyRows(t, store, map[int64]int64{10: 400, 20: 650, 90: 650})

	require.NoError(t, store.DeleteUtxosAfterSlot(50, nil))
	require.NoError(t, store.DeleteTransactionsAfterSlot(50, nil))
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(50, nil))

	require.Equal(
		t, map[int64]int64{10: 400, 20: 400}, supplyRows(t, store),
	)
	require.EqualValues(t, 400, fullScanScriptLockedSupply(t, store))
}

func hash32(id byte) []byte {
	h := make([]byte, 32)
	h[0] = id
	return h
}

func scriptModel(
	id byte,
	slot uint64,
	amount uint64,
	script bool,
) *models.Utxo {
	return &models.Utxo{
		TxId:          hash32(id),
		OutputIdx:     0,
		PaymentKey:    lcommon.NewBlake2b224([]byte{id}).Bytes(),
		AddedSlot:     slot,
		Amount:        types.Uint64(amount),
		PaymentScript: script,
	}
}

// Every primitive that creates a live output or takes one out of the live
// set keeps the aggregate equal to a full scan: CreateUtxo, the single-row
// spend, the bulk mark, and a delete of a row that is live or spent.
func TestScriptLockedSupplyDirectUtxoPrimitives(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	check := func(step string, want uint64) {
		t.Helper()
		require.Equal(t, want, fullScanScriptLockedSupply(t, store), step)
		got, err := store.GetScriptLockedSupply(nil)
		require.NoError(t, err)
		require.Equal(t, want, got, step)
	}
	for i, amount := range []uint64{100, 200, 400, 800} {
		require.NoError(
			t,
			store.CreateUtxo(nil, scriptModel(byte(i+1), 10, amount, true)),
		)
	}
	require.NoError(t, store.CreateUtxo(nil, scriptModel(9, 10, 5000, false)))
	check("create", 1500)
	require.Equal(t, map[int64]int64{10: 1500}, supplyRows(t, store))

	require.NoError(t, store.SetUtxoDeletedAtSlot(
		overlayTxInput(t, hash32(1), 0), 20, nil, nil,
	))
	check("SetUtxoDeletedAtSlot", 1400)

	require.NoError(t, store.MarkUtxosDeletedAtSlot(
		nil,
		[]types.UtxoKey{
			{TxId: hash32(2), OutputIdx: 0},
			{TxId: hash32(9), OutputIdx: 0},
		},
		21,
	))
	check("MarkUtxosDeletedAtSlot", 1200)
	require.Equal(
		t, map[int64]int64{10: 1500, 20: 1400, 21: 1200}, supplyRows(t, store),
	)

	// Deleting a live output takes it out of every row it was live at;
	// deleting a spent one takes it out of the rows before its spend.
	require.NoError(t, store.SetTip(ochainsync.Tip{
		Point: ocommon.Point{Slot: 30, Hash: hash32(0xEE)}, BlockNumber: 3,
	}, nil))
	require.NoError(t, store.DeleteUtxos(
		[]models.UtxoId{
			{Hash: hash32(3), Idx: 0},
			{Hash: hash32(1), Idx: 0},
		},
		nil,
	))
	check("DeleteUtxos live and spent", 800)
	require.Equal(
		t, map[int64]int64{10: 1000, 20: 1000, 21: 800}, supplyRows(t, store),
	)
}

// An output imported already spent is live between its slots and nets zero
// from the spend on; re-importing it as live clears the spend and returns the
// amount to the rows from the spend's slot.
func TestScriptLockedSupplyImportSpentAndReimportLive(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	txID := hash32(0xa1)

	require.NoError(t, store.ImportUtxos([]models.Utxo{{
		TxId: txID, OutputIdx: 0, AddedSlot: 100, Amount: 5_000_000,
		PaymentScript: true,
	}}, nil))
	require.Equal(t, map[int64]int64{100: 5_000_000}, supplyRows(t, store))

	require.NoError(t, store.MarkUtxosDeletedAtSlot(
		nil, []types.UtxoKey{{TxId: txID, OutputIdx: 0}}, 150,
	))
	require.Equal(
		t, map[int64]int64{100: 5_000_000, 150: 0}, supplyRows(t, store),
	)

	require.NoError(t, store.ImportUtxos([]models.Utxo{{
		TxId: txID, OutputIdx: 0, AddedSlot: 100, Amount: 5_000_000,
		PaymentScript: true,
	}}, nil))
	require.Equal(
		t, map[int64]int64{100: 5_000_000, 150: 5_000_000}, supplyRows(t, store),
	)
	require.EqualValues(t, 5_000_000, fullScanScriptLockedSupply(t, store))

	// An output created already spent never adds to the newest row.
	require.NoError(t, store.ImportUtxos([]models.Utxo{{
		TxId: hash32(0xa3), OutputIdx: 0, AddedSlot: 200, DeletedSlot: 210,
		Amount: 7_000_000, PaymentScript: true,
	}}, nil))
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.EqualValues(t, 5_000_000, got)
	require.EqualValues(t, 5_000_000, fullScanScriptLockedSupply(t, store))
}

// The overlay's own row writer credits the script outputs it inserts. The
// closure overlay stages only plain outputs today, so nothing else reaches
// this statement with a script output.
func TestScriptLockedSupplyOverlayInsertCreditsScriptOutputs(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	_, err := store.writeDB.Exec(
		`INSERT INTO "transaction" (id, hash) VALUES (7, ?)`, hash32(7),
	)
	require.NoError(t, err)
	producer := uint(7)
	var outputs []*overlayOutput
	for i, spec := range []struct {
		amount uint64
		script bool
		slot   uint64
	}{{100, true, 10}, {50, true, 12}, {900, false, 12}} {
		model := scriptModel(7, spec.slot, spec.amount, spec.script)
		model.OutputIdx = uint32(i)
		model.TransactionID = &producer
		outputs = append(outputs, &overlayOutput{model: *model, id: int64(i + 1)})
	}
	require.NoError(t, store.withWriteTransaction(
		nil,
		func(db queryer, ctx context.Context) error {
			return store.insertOverlayUtxos(ctx, db, &utxoOverlay{}, outputs)
		},
	))
	require.Equal(t, map[int64]int64{10: 100, 12: 150}, supplyRows(t, store))
	require.EqualValues(t, 150, fullScanScriptLockedSupply(t, store))
}

// A rollback below a zero seed (the migration's row when every script output
// was spent before it ran) restores the outputs spent above the slot and
// rebuilds their total, rather than leaving the zero in place.
func TestRollbackBelowZeroSeedRebuildsFromRestoredRows(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertRawScriptUtxo(t, store, 1, 10, 60, "400", true)
	insertRawScriptUtxo(t, store, 2, 20, 70, "250", true)
	insertSupplyRows(t, store, map[int64]int64{100: 0})

	require.NoError(t, store.DeleteUtxosAfterSlot(50, nil))
	require.NoError(t, store.DeleteTransactionsAfterSlot(50, nil))
	require.NoError(t, store.SetUtxosNotDeletedAfterSlot(50, nil))

	require.Equal(t, map[int64]int64{50: 650}, supplyRows(t, store))
	got, err := store.GetScriptLockedSupply(nil)
	require.NoError(t, err)
	require.EqualValues(t, 650, got)
}

// A slot can equal math.MaxInt64, so a live output has no end slot to compare
// against: deleting one leaves every row from its slot on, the row at
// math.MaxInt64 included.
func TestScriptLockedSupplyDeleteLiveOutputsAtMaxSlot(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	require.NoError(t, store.SetTip(ochainsync.Tip{
		Point: ocommon.Point{Slot: 30, Hash: hash32(0xEE)}, BlockNumber: 3,
	}, nil))
	require.NoError(t, store.CreateUtxo(nil, scriptModel(1, 10, 100, true)))
	require.NoError(
		t,
		store.CreateUtxo(nil, scriptModel(2, math.MaxInt64, 50, true)),
	)
	require.Equal(
		t, map[int64]int64{10: 100, math.MaxInt64: 150}, supplyRows(t, store),
	)

	require.NoError(t, store.DeleteUtxos(
		[]models.UtxoId{{Hash: hash32(2), Idx: 0}}, nil,
	))
	require.Equal(
		t, map[int64]int64{10: 100, math.MaxInt64: 100}, supplyRows(t, store),
	)
	require.NoError(t, store.DeleteUtxos(
		[]models.UtxoId{{Hash: hash32(1), Idx: 0}}, nil,
	))
	require.Equal(
		t, map[int64]int64{10: 0, math.MaxInt64: 0}, supplyRows(t, store),
	)
	require.Zero(t, fullScanScriptLockedSupply(t, store))
}

// An import applies the aggregate once for the outputs it inserts at a slot,
// not once for each output.
func TestScriptLockedSupplyImportWritesAggregateOncePerSlot(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	for _, statement := range []string{
		`CREATE TABLE supply_writes (slot INTEGER)`,
		`CREATE TRIGGER supply_insert AFTER INSERT ON script_locked_supply
BEGIN INSERT INTO supply_writes VALUES (NEW.slot); END`,
		`CREATE TRIGGER supply_update AFTER UPDATE ON script_locked_supply
BEGIN INSERT INTO supply_writes VALUES (NEW.slot); END`,
	} {
		_, err := store.writeDB.Exec(statement)
		require.NoError(t, err, statement)
	}
	var batch []models.Utxo
	for i := range 6 {
		batch = append(batch, models.Utxo{
			TxId: hash32(byte(0xb0 + i)), OutputIdx: 0, AddedSlot: 100,
			Amount: types.Uint64(1000 + i), PaymentScript: true,
		})
	}
	// A key output and an output at another slot ride in the same batch.
	batch = append(batch,
		models.Utxo{
			TxId: hash32(0xc0), OutputIdx: 0, AddedSlot: 100, Amount: 9,
		},
		models.Utxo{
			TxId: hash32(0xc1), OutputIdx: 0, AddedSlot: 120, Amount: 7,
			PaymentScript: true,
		},
	)
	require.NoError(t, store.ImportUtxos(batch, nil))

	require.Equal(
		t, map[int64]int64{100: 6015, 120: 6022}, supplyRows(t, store),
	)
	var writes int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM supply_writes`,
	).Scan(&writes))
	require.Equal(t, 2, writes, "one write for each distinct slot")
	require.EqualValues(t, 6022, fullScanScriptLockedSupply(t, store))
}

// A rebuild that finds no live script output still leaves its zero row at the
// rollback slot, so a deeper rollback that restores outputs spent in between
// deletes a row and rebuilds again.
func TestRollbackRebuildOfZeroTotalLeavesRowForDeeperRollback(t *testing.T) {
	t.Parallel()
	store := newMigratedSQLiteStore(t)
	insertRawScriptUtxo(t, store, 1, 10, 20, "400", true)
	insertRawScriptUtxo(t, store, 2, 10, 40, "250", true)
	insertSupplyRows(t, store, map[int64]int64{100: 0})
	rollback := func(slot uint64) {
		t.Helper()
		require.NoError(t, store.DeleteUtxosAfterSlot(slot, nil))
		require.NoError(t, store.DeleteTransactionsAfterSlot(slot, nil))
		require.NoError(t, store.SetUtxosNotDeletedAfterSlot(slot, nil))
	}

	rollback(50)
	require.Equal(t, map[int64]int64{50: 0}, supplyRows(t, store))

	rollback(30)
	require.Equal(t, map[int64]int64{30: 250}, supplyRows(t, store))
	require.EqualValues(t, 250, fullScanScriptLockedSupply(t, store))
}
