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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// seedSlotZeroSpend stores an output holding one asset for stakingKey, spent
// at slot 0 with no recorded spender, and returns it. Its spend row is the
// only thing that says it is spent.
func seedSlotZeroSpend(
	t *testing.T,
	store *Store,
	seed byte,
	stakingKey []byte,
) models.Utxo {
	t.Helper()
	utxo := accountLimitsUtxo(t, seed, stakingKey)
	utxo.Assets = []models.Asset{{
		PolicyId: bytes.Repeat([]byte{seed}, 28),
		Name:     []byte("zero"),
		Amount:   types.Uint64(5),
	}}
	require.NoError(t, store.ImportUtxos([]models.Utxo{utxo}, nil))
	stored, err := store.GetUtxo(utxo.TxId, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, stored)
	_, err = store.writeDB.Exec(
		store.dialect.Rebind(
			"INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) "+
				"VALUES (?, NULL, 0)",
		),
		stored.ID,
	)
	require.NoError(t, err)
	return utxo
}

// testSlotZeroSpendIsSpent checks the readers that decide liveness from a
// spend row's slot: an output spent at slot 0 with no recorded spender is
// spent, because it has a spend row.
func testSlotZeroSpendIsSpent(t *testing.T, store *Store) {
	t.Helper()
	stakingKey := bytes.Repeat([]byte{0x7a}, 28)
	utxo := seedSlotZeroSpend(t, store, 0x7b, stakingKey)

	totals, err := store.GetAccountAddressTotals(
		0, stakingKey, models.AccountAggregateLimits{}, nil,
	)
	require.NoError(t, err)
	require.Equal(t, "1000000", totals.SentLovelace.String())
	require.Len(t, totals.SentAssets, 1,
		"the holding of an output with a spend row is sent")
	require.Equal(t, "5", totals.SentAssets[0].Quantity.String())

	// Marking it spent again is a no-op, not a second spend row.
	require.NoError(t, store.MarkUtxosDeletedAtSlot(nil,
		[]types.UtxoKey{{TxId: utxo.TxId, OutputIdx: 0}}, 9,
	))
	var slot int64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT s.slot FROM utxo_spend s JOIN utxo u ON u.id = s.utxo_id
JOIN "transaction" t ON t.id = u.tx_id WHERE t.hash = `+
			store.dialect.Rebind("?"),
		utxo.TxId,
	).Scan(&slot))
	require.Zero(t, slot, "the slot-0 spend row is kept")
}

func TestSlotZeroSpendIsSpent(t *testing.T) {
	t.Parallel()
	testSlotZeroSpendIsSpent(t, withAPIStorage(newMigratedSQLiteStore(t)))
}

// The closure overlay reads a pre-batch input's spend from its spend row: an
// input spent at slot 0 with no recorded spender is not live.
func TestOverlayInputSpentAtSlotZeroIsNotLive(t *testing.T) {
	t.Parallel()
	store := withAPIStorage(newMigratedSQLiteStore(t))
	utxo := seedSlotZeroSpend(t, store, 0x7c, bytes.Repeat([]byte{0x7d}, 28))
	overlay := &utxoOverlay{
		inputs: map[overlayKey]*overlayInput{},
		absent: map[overlayKey]struct{}{},
	}
	in, err := overlay.lookupInput(
		t.Context(), store.writeDB,
		models.UtxoId{Hash: utxo.TxId, Idx: 0},
	)
	require.NoError(t, err)
	require.NotNil(t, in)
	require.False(t, in.live(), "an input with a spend row is spent")
}

// The primary key of utxo_spend is what refuses a spend that another
// transaction inserted after this one's lookup found the output live. That
// second insert is the conflict the spend contract names.
func TestInsertUtxoSpendsReportsASecondSpendAsAConflict(t *testing.T) {
	t.Parallel()
	testSecondSpendInsertConflicts(t, withAPIStorage(newMigratedSQLiteStore(t)))
}

func testSecondSpendInsertConflicts(t *testing.T, store *Store) {
	t.Helper()
	utxo := accountLimitsUtxo(t, 0x7e, bytes.Repeat([]byte{0x7f}, 28))
	require.NoError(t, store.ImportUtxos([]models.Utxo{utxo}, nil))
	stored, err := store.GetUtxo(utxo.TxId, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, stored)
	row := []utxoSpendRow{{
		utxoID: int64(stored.ID), //nolint:gosec // row ids are positive
		slot:   3,
	}}
	require.NoError(t, store.insertUtxoSpends(t.Context(), store.writeDB, row))
	row[0].spenderTxID = sql.NullInt64{}
	row[0].slot = 4
	require.ErrorIs(t,
		store.insertUtxoSpends(t.Context(), store.writeDB, row),
		types.ErrUtxoConflict,
	)
}
