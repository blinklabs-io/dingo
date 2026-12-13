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
	"encoding/hex"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// Every page of an exact address's history, in either order and at every
// page size, must be the matching slice of the whole history in that order,
// with the whole history's total. A page nearer the far end is read from
// that end, so this pins the pages read either way, the page that straddles
// the middle, and the pages at and past the end.
func TestAddressTransactionsPagesMatchWholeHistory(t *testing.T) {
	t.Parallel()

	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("mainnet"),
	)
	require.NoError(t, err)
	adapter, raw, db := newDBBackedAdapter(t, nodeConfig)
	payment := bytes.Repeat([]byte{0x32}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	// Three blocks of two transactions each, in chain order.
	var history []string
	for height := uint64(1); height <= 3; height++ {
		blockHash := fill32(byte(0x40 + height))
		slot := height * 10
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(
			models.Block{
				Hash: blockHash, Slot: slot, Number: height,
				ID:   height + database.BlockInitialIndex,
				Type: 0, Cbor: []byte{byte(height)},
			}, nil,
		))
		for index := range uint32(2) {
			txHash := fill32(byte(0x50 + 2*height + uint64(index)))
			tx := &models.Transaction{
				Hash: txHash, BlockHash: blockHash, Slot: 0,
				BlockIndex: index, Valid: true,
				Outputs: []models.Utxo{{
					TxId: txHash, OutputIdx: 0, PaymentKey: payment,
					AddedSlot: slot, Amount: types.Uint64(1_000_000),
				}},
			}
			insertAdapterTransaction(t, raw, tx)
			storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)
			// An API-mode writer stores the rendered address and the
			// producing transaction with the output.
			_, err := raw.Exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id)
SELECT id, ?, tx_id FROM utxo WHERE tx_id = ? AND output_idx = 0`,
				[]byte(addr.String()), tx.ID)
			require.NoError(t, err)
			_, err = raw.Exec(`
INSERT INTO address_transaction (
    payment_key, payment_script, staking_key, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, NULL, 0, ?, ?, ?)`, payment, tx.ID, slot, index)
			require.NoError(t, err)
			history = append(history, hex.EncodeToString(txHash))
		}
		setIndexerTip(t, adapter, ochainsync.Tip{
			Point:       ocommon.NewPoint(slot, blockHash),
			BlockNumber: height,
		})
	}

	for _, order := range []string{PaginationOrderAsc, PaginationOrderDesc} {
		want := slices.Clone(history)
		if order == PaginationOrderDesc {
			slices.Reverse(want)
		}
		for count := 1; count <= len(want)+1; count++ {
			for page := 1; (page-1)*count <= len(want); page++ {
				rows, total, err := adapter.AddressTransactions(
					t.Context(),
					addr.String(),
					TransactionRangeParams{
						Pagination: PaginationParams{
							Count: count, Page: page, Order: order,
						},
					},
				)
				require.NoError(t, err)
				require.Equal(t, len(want), total)
				got := make([]string, 0, len(rows))
				for _, row := range rows {
					got = append(got, row.TxHash)
				}
				start := (page - 1) * count
				require.Equal(t,
					want[start:min(start+count, len(want))], got,
					"order=%s count=%d page=%d", order, count, page,
				)
			}
		}
	}
}
