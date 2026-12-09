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
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// addressTransactionPageCase is one exact-address page and the transaction
// slots it must list, in order.
type addressTransactionPageCase struct {
	name          string
	addr          lcommon.Address
	limit, offset int
	order         string
	from, to      *models.AddressTransactionPosition
	want          []uint64
}

// TestGetTransactionsByAddressPagesIndexedAddresses seeds the history of the
// exact-address count test and pages it. The decoding scan and the
// utxo_address page must list the same transactions, and once the index is
// complete a page, deep or not, must not read output CBOR: reading it costs
// hydrating every transaction before the page.
func TestGetTransactionsByAddressPagesIndexedAddresses(t *testing.T) {
	t.Parallel()

	config := &Config{
		DataDir:     t.TempDir(),
		StorageMode: types.StorageModeAPI,
		Role:        RoleIndexer,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	db, err := newTestDatabase(t, config)
	require.NoError(t, err)
	raw := rawSQLiteMetadataFixture(t, db)
	payment := bytes.Repeat([]byte{0x61}, lcommon.AddressHashSize)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet, payment, nil,
	)
	require.NoError(t, err)
	pointer := exactAddressTestPointer(t, payment, 0x01)
	other, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x63}, lcommon.AddressHashSize), nil,
	)
	require.NoError(t, err)

	produced := seedExactAddressUtxo(t, db, raw, enterprise, 1, 0x01)
	for slot := uint64(2); slot <= 4; slot++ {
		seedExactAddressUtxo(t, db, raw, enterprise, slot, byte(slot))
	}
	seedExactAddressUtxo(t, db, raw, pointer, 5, 0x05)
	seedExactAddressUtxo(t, db, raw, pointer, 6, 0x06)
	for slot := uint64(8); slot <= 11; slot++ {
		seedExactAddressUtxo(t, db, raw, other, slot, byte(slot))
	}
	spendInput(t, raw, 1, 8, payment)
	addInputEdge(t, raw, "utxo_reference_edge", 2, 9, payment)
	addInputEdge(t, raw, "utxo_collateral_edge", 3, 10, payment)
	spendInput(t, raw, 5, 11, payment)
	seedExactAddressUtxo(t, db, raw, enterprise, 12, 0x0c)
	_, err = raw.Exec(
		`UPDATE utxo SET collateral_return_for_tx_id = 12 WHERE tx_id = 12`,
	)
	require.NoError(t, err)

	cases := []addressTransactionPageCase{
		{
			name: "enterprise desc", addr: enterprise, order: "desc",
			want: []uint64{12, 10, 8, 4, 3, 2, 1},
		},
		{
			name: "enterprise asc", addr: enterprise, order: "asc",
			want: []uint64{1, 2, 3, 4, 8, 10, 12},
		},
		{
			name: "enterprise deep desc page", addr: enterprise, order: "desc",
			limit: 3, offset: 5, want: []uint64{2, 1},
		},
		{
			name: "enterprise asc page", addr: enterprise, order: "asc",
			limit: 2, offset: 3, want: []uint64{4, 8},
		},
		{
			name: "enterprise past the end", addr: enterprise, order: "desc",
			limit: 2, offset: 7, want: []uint64{},
		},
		{
			name: "enterprise in range", addr: enterprise, order: "desc",
			from: &models.AddressTransactionPosition{Slot: 3},
			to:   &models.AddressTransactionPosition{Slot: 9},
			want: []uint64{8, 4, 3},
		},
		{
			name: "pointer", addr: pointer, order: "desc",
			want: []uint64{11, 6, 5},
		},
	}
	requirePages := func(t *testing.T, db *Database) {
		t.Helper()
		for _, tc := range cases {
			txs, err := db.GetTransactionsByAddressWithOrder(
				t.Context(), tc.addr, tc.limit, tc.offset, tc.order,
				tc.from, tc.to, nil,
			)
			require.NoError(t, err, tc.name)
			got := make([]uint64, 0, len(txs))
			for _, tx := range txs {
				got = append(got, tx.Slot)
			}
			assert.Equal(t, tc.want, got, tc.name)
		}
	}

	require.NoError(t, db.SetSyncState(utxoAddressBackfillSyncKey, "", nil))
	requirePages(t, db)
	require.NoError(t, db.backfillUtxoAddresses(t.Context()))
	requirePages(t, db)

	// Reopen so no cache holds the output CBOR the scan would decode, then
	// remove the oldest output's CBOR, which only the end of a descending
	// history reaches.
	require.NoError(t, closeTestDatabase(db))
	db, err = newTestDatabase(t, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeTestDatabase(db)) })
	require.NoError(t, db.BlobTxn(true).Do(func(txn *Txn) error {
		return db.Blob().DeleteUtxo(
			txn.Blob(), produced.TxId, produced.OutputIdx,
		)
	}))
	requirePages(t, db)
	has, err := db.HasTransactionsByAddress(t.Context(), enterprise, nil)
	require.NoError(t, err)
	require.True(t, has)

	require.NoError(t, db.SetSyncState(utxoAddressBackfillSyncKey, "", nil))
	_, err = db.GetTransactionsByAddressWithOrder(
		t.Context(), enterprise, 3, 5, "desc", nil, nil, nil,
	)
	require.Error(t, err, "the decoding scan reads every candidate's outputs")
}

// TestGetTransactionsByAddressDecodingScanStopsOnCancel pins that the
// decoding scan, which reads output CBOR outside any SQL statement, stops
// when the caller's context ends even though the caller supplied a
// transaction that outlives it.
func TestGetTransactionsByAddressDecodingScanStopsOnCancel(t *testing.T) {
	t.Parallel()

	db := openTestDBWithStorageMode(t, types.StorageModeAPI)
	raw := rawSQLiteMetadataFixture(t, db)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x71}, lcommon.AddressHashSize), nil,
	)
	require.NoError(t, err)
	for slot := uint64(1); slot <= 3; slot++ {
		seedExactAddressUtxo(t, db, raw, addr, slot, byte(slot))
	}
	require.NoError(t, db.SetSyncState(utxoAddressBackfillSyncKey, "", nil))

	txn := db.Transaction(context.Background(), false)
	defer txn.Release()
	txs, err := db.GetTransactionsByAddressWithOrder(
		t.Context(), addr, 0, 0, "desc", nil, nil, txn,
	)
	require.NoError(t, err)
	require.Len(t, txs, 3)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = db.GetTransactionsByAddressWithOrder(
		ctx, addr, 0, 0, "desc", nil, nil, txn,
	)
	require.ErrorIs(t, err, context.Canceled)
	_, err = db.CountTransactionsByAddress(ctx, addr, nil, nil, txn)
	require.ErrorIs(t, err, context.Canceled)
}
