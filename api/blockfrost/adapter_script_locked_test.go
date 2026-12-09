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
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// /network's supply.locked is the lovelace in live script-addressed outputs.
// The fixture's tip is slot 172900 and Preview's stability window 25920
// slots, so slot 146980 is settled: the supply up to it is read once and the
// outputs added and spent after it on every request. The output planted below
// the settled slot after the first request stands for history no request may
// re-read; a full sum would count it.
func TestNodeAdapterNetworkLockedSupplyReadsChangeSinceSettledSlot(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	scriptOutput := func(hash byte, slot uint64, amount uint64, script bool) *models.Transaction {
		return &models.Transaction{
			Hash: fill32(hash), Slot: slot, Valid: true,
			Outputs: []models.Utxo{{
				TxId: fill32(hash), Amount: types.Uint64(amount),
				AddedSlot: slot, PaymentScript: script,
			}},
		}
	}
	early := scriptOutput(0x41, 100, 1000, true)
	recent := scriptOutput(0x42, 160000, 2000, true)
	for _, tx := range []*models.Transaction{
		early, recent, scriptOutput(0x43, 160000, 500, false),
	} {
		insertAdapterTransaction(t, fx.raw, tx)
	}

	network, err := fx.adapter.Network(ctx)
	require.NoError(t, err)
	assert.Equal(t, "3000", network.Supply.Locked)

	newer := scriptOutput(0x44, 170000, 3000, true)
	insertAdapterTransaction(t, fx.raw, newer)
	_, err = fx.raw.Exec(
		`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
SELECT id, ?, 171000 FROM utxo WHERE tx_id = ?`,
		newer.ID, early.ID,
	)
	require.NoError(t, err)
	insertAdapterTransaction(t, fx.raw, scriptOutput(0x45, 50, 7, true))

	network, err = fx.adapter.Network(ctx)
	require.NoError(t, err)
	assert.Equal(t, "5000", network.Supply.Locked,
		"the settled supply is not summed again")

	// A rollback to before slot 170000 deletes the newer output and the spend
	// at slot 171000, so the early output is live again.
	_, err = fx.raw.Exec(`DELETE FROM utxo_spend WHERE spender_tx_id = ?`, newer.ID)
	require.NoError(t, err)
	_, err = fx.raw.Exec(`DELETE FROM utxo WHERE tx_id = ?`, newer.ID)
	require.NoError(t, err)
	network, err = fx.adapter.Network(ctx)
	require.NoError(t, err)
	assert.Equal(t, "3000", network.Supply.Locked)

	// Two stability windows on, the settled slot passes every row: the base
	// absorbs the change and the supply is unchanged.
	setChainTip(t, fx.adapter, ochainsync.Tip{
		Point:       ocommon.Point{Slot: 200000, Hash: fill32(0xef)},
		BlockNumber: 6,
	})
	network, err = fx.adapter.Network(ctx)
	require.NoError(t, err)
	assert.Equal(t, "3000", network.Supply.Locked)
	assert.Equal(t, uint64(200000-25920), fx.adapter.scriptLocked.slot)
}
