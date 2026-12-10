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
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The asset list's count and quantities come from a base at the settled slot,
// the immutable point, set here at slot 146980 (the fixture's IndexerDB tip
// is 172900), and the assets minted and holdings added and spent after it.
// The asset and holding planted below the settled slot after the first
// request stand for history no request may re-read; a full count and sum
// would include them.
func TestNodeAdapterAssetListReadsChangeSinceSettledSlot(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	immutable := uint64(146980)
	fx.adapter.immutablePoint = func(context.Context) (ocommon.Point, bool, error) {
		return ocommon.Point{Slot: immutable, Hash: fill32(0xab)}, true, nil
	}
	p1 := bytes.Repeat([]byte{0xc1}, lcommon.AddressHashSize)
	p2 := bytes.Repeat([]byte{0xc2}, lcommon.AddressHashSize)
	holding := func(hash byte, slot uint64, assets ...models.Asset) *models.Transaction {
		tx := &models.Transaction{
			Hash: fill32(hash), Slot: slot, Valid: true,
			Outputs: []models.Utxo{{
				TxId: fill32(hash), Amount: types.Uint64(1_000_000),
				AddedSlot: slot, Assets: assets,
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
	assetA := func(amount uint64) models.Asset {
		return models.Asset{PolicyId: p1, Name: []byte("A"), Amount: types.Uint64(amount)}
	}
	quantities := func() (int, map[string]string) {
		items, total, err := fx.adapter.Assets(
			ctx, PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
		)
		require.NoError(t, err)
		ret := map[string]string{}
		for _, item := range items {
			ret[item.Asset] = item.Quantity
		}
		return total, ret
	}

	seedMintBurn(t, fx.raw, fill32(0x51), p1, "A", 100, "12")
	seedMintBurn(t, fx.raw, fill32(0x52), p1, "B", 160000, "3")
	early := holding(0x53, 100, assetA(5))
	holding(0x54, 160000, assetA(7),
		models.Asset{PolicyId: p1, Name: []byte("B"), Amount: 3})

	total, got := quantities()
	assert.Equal(t, 2, total)
	assert.Equal(t, "12", got[assetUnit(p1, "A")])
	assert.Equal(t, "3", got[assetUnit(p1, "B")])

	seedMintBurn(t, fx.raw, fill32(0x55), p2, "C", 50, "1")
	planted := holding(0x56, 50, assetA(100))
	recent := holding(0x57, 170000, assetA(1))
	spend(early, recent, 171000)
	// A spend with no recorded slot counts as spent, as in the full sum.
	unknown := holding(0x58, 165000, assetA(40))
	spend(unknown, recent, nil)

	total, got = quantities()
	assert.Equal(t, 2, total, "the settled count is not read again")
	assert.Equal(t, "8", got[assetUnit(p1, "A")],
		"the settled quantity is not summed again")

	// A rollback to before slot 170000 deletes the recent output and the
	// spend at slot 171000, so the early holding is live again.
	_, err := fx.raw.Exec(`DELETE FROM utxo_spend WHERE spender_tx_id = ? AND slot IS NOT NULL`, recent.ID)
	require.NoError(t, err)
	_, err = fx.raw.Exec(`DELETE FROM utxo WHERE tx_id = ?`, recent.ID)
	require.NoError(t, err)
	_, got = quantities()
	assert.Equal(t, "12", got[assetUnit(p1, "A")])

	// A settled slot behind the base rebuilds it from the full count and
	// sum, which now read the planted rows; remove them first.
	_, err = fx.raw.Exec(`DELETE FROM utxo WHERE tx_id = ?`, planted.ID)
	require.NoError(t, err)
	_, err = fx.raw.Exec(`DELETE FROM minted_asset WHERE policy_id = ?`, p2)
	require.NoError(t, err)
	immutable = 140000
	total, got = quantities()
	assert.Equal(t, 2, total)
	assert.Equal(t, "12", got[assetUnit(p1, "A")])
	assert.Equal(t, uint64(140000), fx.adapter.assetList.slot)

	// The base follows the settled slot forward.
	immutable = 172000
	total, got = quantities()
	assert.Equal(t, 2, total)
	assert.Equal(t, "12", got[assetUnit(p1, "A")])
	assert.Equal(t, "3", got[assetUnit(p1, "B")])
	assert.Equal(t, uint64(172000), fx.adapter.assetList.slot)
}

// When a page's new assets would overflow the quantity cache it starts again
// empty, and every asset on the page, the ones it held included, is summed
// again rather than read from the cleared cache.
func TestNodeAdapterAssetListRefillsPageAfterClearingCache(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	ctx := context.Background()
	fx.adapter.immutablePoint = func(context.Context) (ocommon.Point, bool, error) {
		return ocommon.Point{Slot: 146980, Hash: fill32(0xab)}, true, nil
	}
	fx.adapter.assetList.capacity = 2
	p1 := bytes.Repeat([]byte{0xd1}, lcommon.AddressHashSize)
	for i, name := range []string{"A", "B", "C"} {
		seedMintBurn(t, fx.raw, fill32(byte(0x70+i)), p1, name, uint64(100+i), "1")
	}
	list := func(count, page int) []AssetListItemInfo {
		items, _, err := fx.adapter.Assets(
			ctx, PaginationParams{Count: count, Page: page, Order: PaginationOrderAsc},
		)
		require.NoError(t, err)
		return items
	}
	require.Len(t, list(2, 1), 2)
	items := list(3, 1)
	require.Len(t, items, 3)
	for _, item := range items {
		assert.Equal(t, "0", item.Quantity)
	}
}
