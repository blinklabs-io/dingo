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

package blockfrost

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// /network's supply.locked is the lovelace in live script-addressed outputs.
// The settled slot is the immutable point, set here at slot 146980 (the
// fixture's IndexerDB tip is 172900): the supply up to it is read once and the
// outputs added and spent after it on every request. The output planted below
// the settled slot after the first request stands for history no request may
// re-read; a full sum would count it.
func TestNodeAdapterNetworkLockedSupplyReadsChangeSinceSettledSlot(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	immutable := uint64(146980)
	fx.adapter.immutablePoint = func(context.Context) (ocommon.Point, bool, error) {
		return ocommon.Point{Slot: immutable, Hash: fill32(0xab)}, true, nil
	}
	scriptOutput := func(hash byte, slot uint64, amount uint64, script bool) *models.Transaction {
		tx := &models.Transaction{
			Hash: fill32(hash), Slot: slot, Valid: true,
			Outputs: []models.Utxo{{
				TxId: fill32(hash), Amount: types.Uint64(amount),
				AddedSlot: slot, PaymentScript: script,
			}},
		}
		insertAdapterTransaction(t, fx.raw, tx)
		return tx
	}
	spend := func(output, spender *models.Transaction, slot any) {
		_, err := fx.raw.Exec(
			`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
SELECT id, ?, ? FROM utxo WHERE tx_id = ?`,
			spender.ID, slot, output.ID,
		)
		require.NoError(t, err)
	}
	locked := func() string {
		network, err := fx.adapter.Network(ctx)
		require.NoError(t, err)
		return network.Supply.Locked
	}

	early := scriptOutput(0x41, 100, 1000, true)
	scriptOutput(0x42, 160000, 2000, true)
	scriptOutput(0x43, 160000, 500, false)
	assert.Equal(t, "3000", locked())

	newer := scriptOutput(0x44, 170000, 3000, true)
	spend(early, newer, 171000)
	planted := scriptOutput(0x45, 50, 7, true)
	// A spend with no recorded slot counts as spent, as in the full sum.
	unknown := scriptOutput(0x46, 165000, 400, true)
	spend(unknown, newer, nil)
	assert.Equal(t, "5000", locked(), "the settled supply is not summed again")

	// A rollback to before slot 170000 deletes the newer output and the
	// spend at slot 171000, so the early output is live again.
	_, err := fx.raw.Exec(`DELETE FROM utxo_spend WHERE spender_tx_id = ? AND slot IS NOT NULL`, newer.ID)
	require.NoError(t, err)
	_, err = fx.raw.Exec(`DELETE FROM utxo WHERE tx_id = ?`, newer.ID)
	require.NoError(t, err)
	assert.Equal(t, "3000", locked())

	// A settled slot behind the base rebuilds it from the full sum, which
	// now reads the planted output; remove it first.
	_, err = fx.raw.Exec(`DELETE FROM utxo WHERE tx_id = ?`, planted.ID)
	require.NoError(t, err)
	immutable = 140000
	assert.Equal(t, "3000", locked())
	assert.Equal(t, uint64(140000), fx.adapter.scriptLocked.slot)

	// The base follows the settled slot forward.
	immutable = 172000
	assert.Equal(t, "3000", locked())
	assert.Equal(t, uint64(172000), fx.adapter.scriptLocked.slot)
}
