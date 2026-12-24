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
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
)

// A bare payment credential lists the transactions of every address carrying
// the hash -- a base and an enterprise form, and the hash as a script -- each
// once, in block order then block index, under either credential prefix.
func TestNodeAdapterAddressTransactionsByPaymentCredential(t *testing.T) {
	t.Parallel()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("mainnet"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	payment := bytes.Repeat([]byte{0x61}, lcommon.AddressHashSize)
	stake := bytes.Repeat([]byte{0x62}, lcommon.AddressHashSize)
	other := bytes.Repeat([]byte{0x63}, lcommon.AddressHashSize)

	blockHashes := make([][]byte, 4)
	for i := range blockHashes {
		height := uint64(i + 1)
		blockHashes[i] = fill32(byte(0x40 + i))
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash: blockHashes[i], Slot: height * 10, Number: height,
			ID:   height + database.BlockInitialIndex,
			Cbor: []byte{byte(height)},
		}, nil))
	}
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(40, blockHashes[3]),
		BlockNumber: 4,
	})
	type addressRow struct {
		payment []byte
		script  bool
		staking []byte
	}
	// Inserted in this order, so the second transaction's id is below the
	// third's although the third comes first in their block.
	seeded := []struct {
		hash  []byte
		block int
		index uint32
		rows  []addressRow
	}{
		{fill32(0x51), 0, 0, []addressRow{{payment, false, stake}}},
		{fill32(0x52), 1, 1, []addressRow{
			{payment, false, nil},
			{payment, false, stake},
		}},
		{fill32(0x53), 1, 0, []addressRow{{payment, false, stake}}},
		{fill32(0x54), 2, 0, []addressRow{{payment, true, nil}}},
		{fill32(0x55), 3, 0, []addressRow{{other, false, nil}}},
	}
	for _, s := range seeded {
		// Slot zero keeps the block time at genesis; the association rows
		// carry the chain position the listing orders by.
		tx := &models.Transaction{
			Hash: s.hash, BlockHash: blockHashes[s.block],
			BlockIndex: s.index, Valid: true,
		}
		insertAdapterTransaction(t, raw, tx)
		for _, row := range s.rows {
			_, err := raw.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, ?, ?, 0, ?, ?, ?)`,
				testutil.CredentialID(t, raw, row.payment), row.script,
				testutil.CredentialID(t, raw, row.staking), tx.ID,
				(s.block+1)*10, s.index,
			)
			require.NoError(t, err)
		}
	}

	conv, err := bech32.ConvertBits(payment, 8, 5, true)
	require.NoError(t, err)
	page := func(count, number int, order string) TransactionRangeParams {
		return TransactionRangeParams{Pagination: PaginationParams{
			Count: count, Page: number, Order: order,
		}}
	}
	ranged := page(10, 1, PaginationOrderAsc)
	fromIndex := uint32(1)
	ranged.From = &BlockRangePosition{Block: 2, Index: &fromIndex}
	ranged.To = &BlockRangePosition{Block: 3}
	for _, hrp := range []string{"addr_vkh", "script"} {
		cred, err := bech32.Encode(hrp, conv)
		require.NoError(t, err)
		for _, tc := range []struct {
			name   string
			params TransactionRangeParams
			want   []byte
			height []uint64
			total  int
		}{
			{
				"asc", page(100, 1, PaginationOrderAsc),
				[]byte{0x51, 0x53, 0x52, 0x54}, []uint64{1, 2, 2, 3}, 4,
			},
			{
				"desc", page(100, 1, PaginationOrderDesc),
				[]byte{0x54, 0x52, 0x53, 0x51}, []uint64{3, 2, 2, 1}, 4,
			},
			{
				"second page", page(2, 2, PaginationOrderAsc),
				[]byte{0x52, 0x54}, []uint64{2, 3}, 4,
			},
			{"past the end", page(2, 3, PaginationOrderAsc), nil, nil, 4},
			{"range", ranged, []byte{0x52, 0x54}, []uint64{2, 3}, 2},
		} {
			rows, total, err := adapter.AddressTransactions(
				t.Context(), cred, tc.params,
			)
			require.NoError(t, err, "%s %s", hrp, tc.name)
			require.Equal(t, tc.total, total, "%s %s", hrp, tc.name)
			got := make([]string, 0, len(rows))
			heights := make([]uint64, 0, len(rows))
			for _, row := range rows {
				got = append(got, row.TxHash)
				heights = append(heights, row.BlockHeight)
			}
			want := make([]string, 0, len(tc.want))
			for _, b := range tc.want {
				want = append(want, hex.EncodeToString(fill32(b)))
			}
			require.Equal(t, want, got, "%s %s", hrp, tc.name)
			if tc.height != nil {
				require.Equal(t, tc.height, heights, "%s %s", hrp, tc.name)
			}
		}
	}

	_, _, err = adapter.AddressTransactions(
		t.Context(), "addr_vkh1qqqq", page(10, 1, PaginationOrderAsc),
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
}
