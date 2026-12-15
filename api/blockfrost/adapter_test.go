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
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedStakeCredentialUtxos registers a stake credential's account row, then
// seeds numUtxos live UTxOs against it (each at a distinct payment address
// and slot, so ascending/descending order is unambiguous), returning the
// bech32 stake address and the underlying staking key bytes.
func seedStakeCredentialUtxos(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	db *database.Database,
	numUtxos int,
) (string, []byte) {
	t.Helper()
	stakeKey := bytes.Repeat([]byte{0x77}, lcommon.AddressHashSize)
	stakeAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey,
		lcommon.AddressNetworkTestnet,
		nil,
		stakeKey,
	)
	require.NoError(t, err)
	require.NoError(
		t,
		adapter.db().CreateAccount(
			context.Background(),
			nil,
			&models.Account{StakingKey: stakeKey, Active: true},
		),
	)

	outs := make([]pointerOutput, 0, numUtxos)
	inSQLTransaction(t, raw, func(tx *sql.Tx) {
		for i := range numUtxos {
			payment := make([]byte, lcommon.AddressHashSize)
			binary.BigEndian.PutUint32(payment, uint32(i)+1)
			txHash := make([]byte, 32)
			binary.BigEndian.PutUint32(txHash[28:], uint32(i)+1)
			slot := uint64(i) + 1
			amount := (uint64(i) + 1) * 1_000_000
			insertAdapterTransaction(t, tx, &models.Transaction{
				Hash:       txHash,
				Slot:       slot,
				BlockIndex: 0,
				Outputs: []models.Utxo{{
					TxId:       txHash,
					OutputIdx:  0,
					PaymentKey: payment,
					StakingKey: stakeKey,
					AddedSlot:  slot,
					Amount:     types.Uint64(amount),
				}},
			})
			addr, err := lcommon.NewAddressFromParts(
				lcommon.AddressTypeKeyKey,
				lcommon.AddressNetworkTestnet,
				payment,
				stakeKey,
			)
			require.NoError(t, err)
			outs = append(outs, pointerOutput{txHash, 0, addr, amount})
		}
	})
	storePointerOutputsCbor(t, db, outs)
	return stakeAddr.String(), stakeKey
}

// TestNodeAdapterAccountUTXOsLargeResultSetPagination proves AccountUTXOs
// pages a large stake account's UTxOs without materializing more than the
// requested window (see dingo/3520): it exercises a large result set, an
// ascending and a descending page, and an out-of-range page landing past
// the end.
func TestNodeAdapterAccountUTXOsLargeResultSetPagination(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	const total = 250
	stakeAddr, _ := seedStakeCredentialUtxos(t, adapter, raw, db, total)

	t.Run("ascending page stops at the requested window", func(t *testing.T) {
		items, gotTotal, err := adapter.AccountUTXOs(context.Background(),
			stakeAddr,
			PaginationParams{Count: 10, Page: 3, Order: PaginationOrderAsc},
		)
		require.NoError(t, err)
		assert.Equal(t, total, gotTotal)
		require.Len(t, items, 10)
		// Page 3 with count 10 is items 21..30 (slot order == insertion
		// order); item 21's amount is (21 * 1_000_000).
		assert.Equal(t, "21000000", items[0].Amount[0].Quantity)
		assert.Equal(t, "30000000", items[len(items)-1].Amount[0].Quantity)
	})

	t.Run("descending page returns newest first", func(t *testing.T) {
		items, gotTotal, err := adapter.AccountUTXOs(context.Background(),
			stakeAddr,
			PaginationParams{Count: 10, Page: 1, Order: PaginationOrderDesc},
		)
		require.NoError(t, err)
		assert.Equal(t, total, gotTotal)
		require.Len(t, items, 10)
		assert.Equal(t, "250000000", items[0].Amount[0].Quantity)
		assert.Equal(t, "241000000", items[len(items)-1].Amount[0].Quantity)
	})

	t.Run(
		"a page past the end is empty but reports the real total",
		func(t *testing.T) {
			items, gotTotal, err := adapter.AccountUTXOs(context.Background(),
				stakeAddr,
				PaginationParams{
					Count: 100,
					Page:  4,
					Order: PaginationOrderAsc,
				},
			)
			require.NoError(t, err)
			assert.Equal(t, total, gotTotal)
			assert.Empty(t, items)
		},
	)

	t.Run(
		"a page far beyond the address history is empty, not an error",
		func(t *testing.T) {
			items, gotTotal, err := adapter.AccountUTXOs(context.Background(),
				stakeAddr,
				PaginationParams{
					Count: MaxPaginationCount,
					Page:  MaxPaginationPage,
					Order: PaginationOrderAsc,
				},
			)
			require.NoError(t, err)
			assert.Equal(t, total, gotTotal)
			assert.Empty(t, items)
		},
	)
}

// TestNodeAdapterAccountUTXOsEmpty proves a registered stake credential with
// no live UTxOs returns an empty page and a zero total rather than an error.
func TestNodeAdapterAccountUTXOsEmpty(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	stakeAddr, _ := seedStakeCredentialUtxos(t, adapter, raw, db, 0)

	items, total, err := adapter.AccountUTXOs(context.Background(),
		stakeAddr,
		PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, items)
}

// TestNodeAdapterAddressUTXOsLargeResultSetPagination seeds one address with
// more UTxOs than the public aggregation limit and proves ascending and
// descending pagination both return bounded windows in the requested order.
func TestNodeAdapterAddressUTXOsLargeResultSetPagination(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)

	payment := bytes.Repeat([]byte{0x99}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	const total = 10_000 + 1
	outs := make([]pointerOutput, 0, total)
	inSQLTransaction(t, raw, func(tx *sql.Tx) {
		for i := range total {
			txHash := make([]byte, 32)
			binary.BigEndian.PutUint32(txHash[28:], uint32(i)+1)
			slot := uint64(i) + 1
			amount := (uint64(i) + 1) * 1_000_000
			insertAdapterTransaction(t, tx, &models.Transaction{
				Hash:       txHash,
				Slot:       slot,
				BlockIndex: 0,
				Outputs: []models.Utxo{{
					TxId:       txHash,
					OutputIdx:  0,
					PaymentKey: payment,
					Address:    []byte(addr.String()),
					AddedSlot:  slot,
					Amount:     types.Uint64(amount),
				}},
			})
			outs = append(outs, pointerOutput{txHash, 0, addr, amount})
		}
	})
	storePointerOutputsCbor(t, db, outs)

	t.Run("ascending page stops at the requested window", func(t *testing.T) {
		items, gotTotal, err := adapter.AddressUTXOs(
			context.Background(),
			addr.String(),
			PaginationParams{Count: 10, Page: 3, Order: PaginationOrderAsc},
		)
		require.NoError(t, err)
		assert.Equal(t, -1, gotTotal, "a page short of the end leaves the total unknown")
		require.Len(t, items, 10)
		assert.Equal(t, "21000000", items[0].Amount[0].Quantity)
		assert.Equal(t, "30000000", items[len(items)-1].Amount[0].Quantity)
	})

	t.Run("descending page matches a full-history reverse", func(t *testing.T) {
		items, gotTotal, err := adapter.AddressUTXOs(
			context.Background(),
			addr.String(),
			PaginationParams{Count: 10, Page: 5, Order: PaginationOrderDesc},
		)
		require.NoError(t, err)
		assert.Equal(t, -1, gotTotal, "a page short of the end leaves the total unknown")
		require.Len(t, items, 10)
		// Descending page 5 (count 10) is the 41st-newest through the
		// 50th-newest UTxO.
		assert.Equal(t, "9961000000", items[0].Amount[0].Quantity)
		assert.Equal(t, "9952000000", items[len(items)-1].Amount[0].Quantity)
	})

	t.Run("descending page past the end is empty", func(t *testing.T) {
		items, gotTotal, err := adapter.AddressUTXOs(
			context.Background(),
			addr.String(),
			PaginationParams{Count: 10, Page: 1002, Order: PaginationOrderDesc},
		)
		require.NoError(t, err)
		assert.Equal(t, -1, gotTotal, "a page short of the end leaves the total unknown")
		assert.Empty(t, items)
	})

	// The final page reaches the end of the address, so the total is exact.
	t.Run("ascending page beyond candidate scan limit", func(t *testing.T) {
		items, gotTotal, err := adapter.AddressUTXOs(
			context.Background(),
			addr.String(),
			PaginationParams{
				Count: 1,
				Page:  10_000 + 1,
				Order: PaginationOrderAsc,
			},
		)
		require.NoError(t, err)
		assert.Equal(t, total, gotTotal)
		require.Len(t, items, 1)
		assert.Equal(t, "10001000000", items[0].Amount[0].Quantity)
	})
}

func TestNodeAdapterAddressUTXOsDescendingPageStopsAtRequestedWindow(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)

	payment := bytes.Repeat([]byte{0x97}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	const total = 1000 + 2
	for i := range total {
		txHash := make([]byte, 32)
		binary.BigEndian.PutUint32(txHash[28:], uint32(i)+1)
		amount := (uint64(i) + 1) * 1_000_000
		insertAdapterTransaction(t, raw, &models.Transaction{
			Hash:       txHash,
			Slot:       uint64(i) + 1,
			BlockIndex: 0,
			Outputs: []models.Utxo{{
				TxId:       txHash,
				OutputIdx:  0,
				PaymentKey: payment,
				Address:    []byte(addr.String()),
				AddedSlot:  uint64(i) + 1,
				Amount:     types.Uint64(amount),
			}},
		})
		if i == 0 || i == total-3 {
			// A first-page descending read must not inspect the oldest row or
			// the third-newest row, beyond the requested result window.
			require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
				return db.Blob().SetUtxo(txn.Blob(), txHash, 0, []byte{0xff})
			}))
			continue
		}
		storePointerOutputCbor(t, db, txHash, 0, addr, amount)
	}

	items, resultTotal, err := adapter.AddressUTXOs(
		t.Context(),
		addr.String(),
		PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, -1, resultTotal)
	assert.Equal(t, "1002000000", items[0].Amount[0].Quantity)
}

func TestNodeAdapterAddressUTXOsStopsAfterRequestedWindow(t *testing.T) {
	t.Parallel()

	adapter, raw, db := newDBBackedAdapter(t)
	payment := bytes.Repeat([]byte{0x98}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	for i := range 12 {
		txHash := make([]byte, 32)
		binary.BigEndian.PutUint32(txHash[28:], uint32(i)+1)
		insertAdapterTransaction(t, raw, &models.Transaction{
			Hash:       txHash,
			Slot:       uint64(i) + 1,
			BlockIndex: 0,
			Outputs: []models.Utxo{{
				TxId:       txHash,
				OutputIdx:  0,
				PaymentKey: payment,
				Address:    []byte(addr.String()),
				AddedSlot:  uint64(i) + 1,
				Amount:     types.Uint64(1_000_000),
			}},
		})
		if i < 11 {
			storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)
		} else {
			require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
				return db.Blob().SetUtxo(txn.Blob(), txHash, 0, []byte{0xff})
			}))
		}
	}

	items, total, err := adapter.AddressUTXOs(
		context.Background(),
		addr.String(),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, items, 10)
	assert.Equal(t, -1, total)
}

func TestNodeAdapterAssetAddressesHonorsCancellation(t *testing.T) {
	t.Parallel()

	adapter, _, _ := newDBBackedAdapter(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := adapter.AssetAddresses(
		ctx,
		hex.EncodeToString(bytes.Repeat([]byte{0x44}, lcommon.AddressHashSize)),
		[]byte("TOKEN"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNodeAdapterAssetAddressesHydratesCompleteAssets(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)
	payment := bytes.Repeat([]byte{0x35}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	policyID := bytes.Repeat([]byte{0x45}, lcommon.AddressHashSize)
	assetName := []byte("TOKEN")
	otherPolicyID := bytes.Repeat([]byte{0x46}, lcommon.AddressHashSize)
	txHash := fill32(0x55)
	insertAdapterTransaction(t, store, &models.Transaction{
		Hash: txHash,
		Slot: 1,
		Outputs: []models.Utxo{{
			TxId:       txHash,
			OutputIdx:  0,
			PaymentKey: payment,
			Address:    []byte(addr.String()),
			AddedSlot:  1,
			Amount:     types.Uint64(1_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(9),
			}, {
				PolicyId: otherPolicyID,
				Name:     []byte("OTHER"),
				Amount:   types.Uint64(99),
			}},
		}},
	})
	storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)
	filtered, err := db.UtxosByAddressWithOrdering(
		context.Background(),
		&models.UtxoWithOrderingQuery{
			MatchAllAddresses: true,
			Limit:             10,
			FilterByAsset:     true,
			AssetPolicyID:     policyID,
			AssetName:         assetName,
		},
		nil,
	)
	require.NoError(t, err)
	require.Len(t, filtered, 1)
	require.Len(t, filtered[0].Assets, 2)

	holders, total, err := adapter.AssetAddresses(
		context.Background(),
		hex.EncodeToString(policyID),
		assetName,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, holders, 1)
	assert.Equal(t, 1, total)
	assert.Equal(t, addr.String(), holders[0].Address)
	assert.Equal(t, "9", holders[0].Quantity)
}

func TestNodeAdapterAssetAddressesStreamsWidelyHeldAsset(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)
	payment := bytes.Repeat([]byte{0x36}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	policyID := bytes.Repeat([]byte{0x47}, lcommon.AddressHashSize)
	assetName := []byte("POPULAR")
	txHash := fill32(0x56)
	outputs := make([]models.Utxo, 1000+1)
	for i := range outputs {
		outputs[i] = models.Utxo{
			TxId:       txHash,
			OutputIdx:  uint32(i), //nolint:gosec // bounded test fixture
			PaymentKey: payment,
			Address:    []byte(addr.String()),
			AddedSlot:  1,
			Amount:     types.Uint64(1_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(1),
			}},
		}
	}
	inSQLTransaction(t, store, func(tx *sql.Tx) {
		insertAdapterTransaction(t, tx, &models.Transaction{
			Hash:    txHash,
			Slot:    1,
			Outputs: outputs,
		})
	})
	outs := make([]pointerOutput, len(outputs))
	for i := range outputs {
		outs[i] = pointerOutput{
			txHash,
			uint32(i), //nolint:gosec // bounded test fixture
			addr,
			1_000_000,
		}
	}
	storePointerOutputsCbor(t, db, outs)

	holders, total, err := adapter.AssetAddresses(
		context.Background(),
		hex.EncodeToString(policyID),
		assetName,
		PaginationParams{Count: 1, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, holders, 1)
	assert.Equal(t, 1, total)
	assert.Equal(t, addr.String(), holders[0].Address)
	assert.Equal(
		t,
		strconv.Itoa(1000+1),
		holders[0].Quantity,
	)
}

func seedAssetHolderRows(
	t *testing.T,
	raw *sql.DB,
	policyID []byte,
	assetName []byte,
	addresses []string,
	amounts []string,
) {
	t.Helper()
	require.Len(t, amounts, len(addresses))
	txn, err := raw.Begin()
	require.NoError(t, err)
	t.Cleanup(func() { _ = txn.Rollback() })
	txIDs := testutil.NewTransactionIDs(t, txn)
	utxoStmt, err := txn.Prepare(`
INSERT INTO utxo (tx_id, added_slot, amount, output_idx, payment_script)
VALUES (?, 1, '1', 0, FALSE)`)
	require.NoError(t, err)
	defer utxoStmt.Close()
	addressStmt, err := txn.Prepare(`
INSERT INTO utxo_address (utxo_id, address) VALUES (?, ?)`)
	require.NoError(t, err)
	defer addressStmt.Close()
	for i := range addresses {
		txID := make([]byte, 32)
		binary.BigEndian.PutUint64(txID[24:], uint64(i+1))
		result, err := utxoStmt.Exec(txIDs.ID(txID))
		require.NoError(t, err)
		utxoID, err := result.LastInsertId()
		require.NoError(t, err)
		_, err = addressStmt.Exec(utxoID, []byte(addresses[i]))
		require.NoError(t, err)
		testutil.InsertAssetHolding(
			t, txn, utxoID, policyID, assetName, amounts[i],
		)
	}
	require.NoError(t, txn.Commit())
}

func TestNodeAdapterAssetAddressesPagesHighCardinalityInMetadata(t *testing.T) {
	t.Parallel()

	adapter, raw, _ := newDBBackedAdapter(t)
	policyID := bytes.Repeat([]byte{0x48}, lcommon.AddressHashSize)
	assetName := []byte("MANY")
	addresses := make([]string, 10_000+1)
	amounts := make([]string, len(addresses))
	for i := range addresses {
		payment := make([]byte, lcommon.AddressHashSize)
		binary.BigEndian.PutUint64(payment[20:], uint64(i+1))
		addr, err := lcommon.NewAddressFromParts(
			lcommon.AddressTypeKeyNone,
			lcommon.AddressNetworkTestnet,
			payment,
			nil,
		)
		require.NoError(t, err)
		addresses[i] = addr.String()
		amounts[i] = "1"
	}
	seedAssetHolderRows(t, raw, policyID, assetName, addresses, amounts)
	slices.Sort(addresses)

	holders, total, err := adapter.AssetAddresses(
		context.Background(),
		hex.EncodeToString(policyID),
		assetName,
		PaginationParams{Count: 2, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, len(addresses), total)
	require.Len(t, holders, 2)
	assert.Equal(t, addresses[0], holders[0].Address)
	assert.Equal(t, addresses[1], holders[1].Address)
}

func TestNodeAdapterAssetAddressesPreservesExactAddressTieOrder(t *testing.T) {
	t.Parallel()

	adapter, raw, _ := newDBBackedAdapter(t)
	payment := bytes.Repeat([]byte{0x39}, lcommon.AddressHashSize)
	pointerA := testPointerAddress(t, payment, 0x01)
	pointerB := testPointerAddress(t, payment, 0x02)
	bootstrapA, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x3a}, lcommon.AddressHashSize),
		lcommon.ByronAddressAttributes{},
	)
	require.NoError(t, err)
	bootstrapB, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x3b}, lcommon.AddressHashSize),
		lcommon.ByronAddressAttributes{},
	)
	require.NoError(t, err)
	addresses := []string{
		pointerA.String(), pointerB.String(), bootstrapA.String(), bootstrapB.String(),
	}
	want := slices.Clone(addresses)
	slices.Sort(want)
	policyID := bytes.Repeat([]byte{0x49}, lcommon.AddressHashSize)
	assetName := []byte("TIES")
	seedAssetHolderRows(
		t,
		raw,
		policyID,
		assetName,
		addresses,
		[]string{"1", "1", "1", "1"},
	)

	holders, total, err := adapter.AssetAddresses(
		context.Background(),
		hex.EncodeToString(policyID),
		assetName,
		PaginationParams{Count: 4, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	for i := range want {
		assert.Equal(t, want[i], holders[i].Address)
	}
}

func TestNodeAdapterAssetAddressesOrdersExactUint64Quantities(t *testing.T) {
	t.Parallel()

	adapter, raw, _ := newDBBackedAdapter(t)
	policyID := bytes.Repeat([]byte{0x4a}, lcommon.AddressHashSize)
	assetName := []byte("LARGE")
	seedAssetHolderRows(
		t,
		raw,
		policyID,
		assetName,
		[]string{"addr_b", "addr_a"},
		[]string{"9223372036854775809", "9223372036854775808"},
	)
	holders, total, err := adapter.AssetAddresses(
		context.Background(),
		hex.EncodeToString(policyID),
		assetName,
		PaginationParams{Count: 2, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, holders, 2)
	assert.Equal(t, "9223372036854775808", holders[0].Quantity)
	assert.Equal(t, "9223372036854775809", holders[1].Quantity)
}

// TestNodeAdapterAddressUTXOsAssetsSurviveRefFetch proves native assets
// still attach to the returned page: AddressUTXOs now resolves its total
// via a reference-only scan (no assets loaded) and fetches full rows for
// just the requested page via UtxosByRefs, a different path than before
// (see dingo/3520) that must not drop asset data along the way.
func TestNodeAdapterAddressUTXOsAssetsSurviveRefFetch(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)

	payment := bytes.Repeat([]byte{0x33}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	policyID := bytes.Repeat([]byte{0x44}, lcommon.AddressHashSize)
	assetName := []byte("TOKEN")

	txHash := fill32(0x50)
	insertAdapterTransaction(t, store, &models.Transaction{
		Hash: txHash,
		Slot: 1,
		Outputs: []models.Utxo{{
			TxId:       txHash,
			OutputIdx:  0,
			Address:    []byte(addr.String()),
			PaymentKey: payment,
			AddedSlot:  1,
			Amount:     types.Uint64(1_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(9),
			}},
		}},
	})
	storePointerOutputCbor(t, db, txHash, 0, addr, 1_000_000)

	items, total, err := adapter.AddressUTXOs(
		context.Background(),
		addr.String(),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, items, 1)
	require.Len(t, items[0].Amount, 2)
	assert.Equal(t, "lovelace", items[0].Amount[0].Unit)
	assert.Equal(
		t,
		hex.EncodeToString(policyID)+hex.EncodeToString(assetName),
		items[0].Amount[1].Unit,
	)
	assert.Equal(t, "9", items[0].Amount[1].Quantity)
}

func TestNodeAdapterAssetAddressesPagesInMetadata(t *testing.T) {
	t.Parallel()
	adapter, raw, _ := newDBBackedAdapter(t)
	policyID := bytes.Repeat([]byte{0xcd}, lcommon.AddressHashSize)
	assetName := []byte("TOKEN")
	addresses := make([]string, 257)
	for i := range addresses {
		payment := make([]byte, lcommon.AddressHashSize)
		binary.BigEndian.PutUint64(payment[20:], uint64(i+1))
		addr := testPointerAddress(t, payment, byte(i%128))
		addresses[i] = addr.String()
	}
	amounts := make([]string, len(addresses))
	for i := range amounts {
		amounts[i] = "7"
	}
	seedAssetHolderRows(t, raw, policyID, assetName, addresses, amounts)
	slices.Sort(addresses)

	holders, total, err := adapter.AssetAddresses(
		context.Background(), hex.EncodeToString(policyID), assetName,
		PaginationParams{Count: 2, Page: 2, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, len(addresses), total)
	require.Len(t, holders, 2)
	assert.Equal(t, addresses[2], holders[0].Address)
	assert.Equal(t, addresses[3], holders[1].Address)
}

// adapterFixture is a NodeAdapter on the composition a node serves its APIs
// from: a LedgerState over a core consensus database and a live UTxO set, and
// an IndexerDB over that database's blob store.
//
// The fixture stands in for the indexer writer. It seeds the rows the adapter
// reads into the IndexerDB, through indexerDB or raw, and records the
// position they cover with setIndexerTip, above which the adapter answers
// nothing. Blocks go into the consensus database,
// adapter.ledgerState.Database(), and the unspent outputs the ledger itself
// resolves into utxoSet.
type adapterFixture struct {
	adapter   *NodeAdapter
	raw       *sql.DB
	indexerDB *database.Database
	utxoSet   *utxoset.Set
}

func newAdapterFixture(
	t *testing.T,
	opts dbtest.IndexerOptions,
	nodeConfig ...*cardano.CardanoNodeConfig,
) *adapterFixture {
	t.Helper()
	var cfg ledger.LedgerStateConfig
	if len(nodeConfig) > 0 {
		cfg.CardanoNodeConfig = nodeConfig[0]
	}
	return newAdapterFixtureWithLedgerConfig(t, opts, cfg)
}

func newAdapterFixtureWithLedgerConfig(
	t *testing.T,
	opts dbtest.IndexerOptions,
	lsConfig ledger.LedgerStateConfig,
) *adapterFixture {
	t.Helper()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(),
	})
	require.NoError(t, err)
	indexerDB, err := dbtest.NewIndexerDatabase(t, consensus, opts)
	require.NoError(t, err)

	cm, err := chain.NewManager(context.Background(), consensus, nil)
	require.NoError(t, err)

	utxoSet := livesettest.OpenLedgerDB(t, consensus)
	lsConfig.Database = consensus
	lsConfig.UtxoSet = utxoSet
	lsConfig.ChainManager = cm
	lsConfig.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	ls, err := ledger.NewLedgerState(lsConfig)
	require.NoError(t, err)

	store, err := indexerdb.NewStore(indexerDB, indexerDB, 0)
	require.NoError(t, err)
	adapter, err := NewNodeAdapter(ls, nil, store)
	require.NoError(t, err)

	raw, err := dbtest.RawSQLiteMetadata(t, indexerDB)
	require.NoError(t, err)
	archive := testutil.NewPayloadArchive()
	// A test that wraps the metadata store with a narrower interface reads no
	// payloads, so it keeps the store's own resolver.
	if resolver, ok := indexerDB.Metadata().(types.PayloadResolverSetter); ok {
		resolver.SetPayloadResolver(archive)
		fixtureArchives.Store(raw, archive)
		t.Cleanup(func() { fixtureArchives.Delete(raw) })
	}

	return &adapterFixture{
		adapter:   adapter,
		raw:       raw,
		indexerDB: indexerDB,
		utxoSet:   utxoSet,
	}
}

// newDBBackedAdapter returns an adapterFixture's adapter, the SQLite handle
// of its IndexerDB and the IndexerDB. A CardanoNodeConfig is optional;
// callers supply one when exercising network-specific behavior.
func newDBBackedAdapter(
	t *testing.T,
	nodeConfig ...*cardano.CardanoNodeConfig,
) (*NodeAdapter, *sql.DB, *database.Database) {
	t.Helper()
	return newDBBackedAdapterWithIndexer(
		t, dbtest.IndexerOptions{}, nodeConfig...,
	)
}

// newDBBackedAdapterWithIndexer is newDBBackedAdapter with the IndexerDB
// opened from opts.
func newDBBackedAdapterWithIndexer(
	t *testing.T,
	opts dbtest.IndexerOptions,
	nodeConfig ...*cardano.CardanoNodeConfig,
) (*NodeAdapter, *sql.DB, *database.Database) {
	t.Helper()
	fx := newAdapterFixture(t, opts, nodeConfig...)
	return fx.adapter, fx.raw, fx.indexerDB
}

// setIndexerTip records tip as the position the IndexerDB's rows cover, as
// the indexer writer does in the transaction that writes them.
func setIndexerTip(t *testing.T, adapter *NodeAdapter, tip ochainsync.Tip) {
	t.Helper()
	store := adapter.indexer
	require.NoError(t, store.Database().Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return store.SetTip(indexerdb.Tip{
				Slot:        tip.Point.Slot,
				BlockNumber: tip.BlockNumber,
				Hash:        tip.Point.Hash,
			}, txn)
		},
	))
}

// setIndexedThrough records block as the IndexerDB tip.
func setIndexedThrough(t *testing.T, adapter *NodeAdapter, block gledger.Block) {
	t.Helper()
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point: ocommon.NewPoint(
			block.SlotNumber(), block.Hash().Bytes(),
		),
		BlockNumber: block.BlockNumber(),
	})
}

// setChainTip puts the ledger and the IndexerDB at tip: an indexer that has
// caught up with the ledger.
func setChainTip(t *testing.T, adapter *NodeAdapter, tip ochainsync.Tip) {
	t.Helper()
	require.NoError(t, adapter.ledgerState.Database().SetTip(tip, nil))
	require.NoError(t, adapter.ledgerState.PrepareEpochCacheForStartup(t.Context()))
	setIndexerTip(t, adapter, tip)
}

// seedEpochs stores Conway epochs [from, to) of 86400 one-second slots in
// the ledger's LedgerDB set, where the ledger's epoch cache loads them from,
// and in the IndexerDB, where the adapter's SQL reads them, and reloads the
// cache.
func seedEpochs(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	from uint64,
	to uint64,
) {
	t.Helper()
	seedEpochsInEra(t, adapter, raw, from, to, 6)
}

// seedEpochsInEra is seedEpochs with every seeded epoch in era eraId.
func seedEpochsInEra(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	from uint64,
	to uint64,
	eraId uint,
) {
	t.Helper()
	set, ok := livesettest.LedgerDBOf(adapter.ledgerState.Database())
	require.True(t, ok, "the fixture's ledger has a LedgerDB set")
	epochs := make([]models.Epoch, 0, to-from)
	for epoch := from; epoch < to; epoch++ {
		epochs = append(epochs, models.Epoch{
			EpochId:       epoch,
			StartSlot:     epoch * 86400,
			LengthInSlots: 86400,
			SlotLength:    1000,
			EraId:         eraId,
		})
		_, err := raw.Exec(
			`INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id) VALUES (?, ?, 86400, 1000, ?)`,
			epoch, epoch*86400, eraId,
		)
		require.NoError(t, err)
	}
	require.NoError(t, set.ApplyLedgerChanges(
		nil, ledger.LedgerChanges{Epochs: epochs},
	))
	require.NoError(
		t,
		adapter.ledgerState.PrepareEpochCacheForStartup(t.Context()),
	)
}

// sqlExecer is satisfied by both *sql.DB and *sql.Tx, so a fixture that
// inserts thousands of rows can run them in one transaction instead of one
// autocommit per statement.
type sqlExecer interface {
	Exec(query string, args ...any) (sql.Result, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func insertAdapterUtxo(
	t *testing.T,
	raw sqlExecer,
	utxo *models.Utxo,
) {
	t.Helper()
	// The producer is the transaction named by the model's ids, or the
	// identity row of its hash for an imported output.
	var producer int64
	switch {
	case utxo.TransactionID != nil:
		producer = int64(*utxo.TransactionID)
	case utxo.CollateralReturnForTxID != nil:
		producer = int64(*utxo.CollateralReturnForTxID)
	default:
		producer = testutil.TransactionID(t, raw, utxo.TxId)
	}
	result, err := raw.Exec(`
INSERT INTO utxo (
    tx_id, collateral_return_for_tx_id, payment_key,
    staking_key, credential_tag, added_slot, amount, output_idx,
    payment_script, created_slot, created_block_index
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?,
    COALESCE((SELECT slot FROM applied_transaction WHERE tx_id = ?), ?),
    COALESCE((SELECT block_index FROM applied_transaction WHERE tx_id = ?), 0))`,
		producer,
		utxo.CollateralReturnForTxID,
		utxo.PaymentKey,
		utxo.StakingKey,
		utxo.CredentialTag,
		utxo.AddedSlot,
		strconv.FormatUint(uint64(utxo.Amount), 10),
		utxo.OutputIdx,
		utxo.PaymentScript,
		producer,
		utxo.AddedSlot,
		producer,
	)
	require.NoError(t, err)
	utxoID, err := result.LastInsertId()
	require.NoError(t, err)
	if utxo.DeletedSlot != 0 {
		_, err = raw.Exec(
			`INSERT INTO utxo_spend (utxo_id, slot) VALUES (?, ?)`,
			utxoID, utxo.DeletedSlot,
		)
		require.NoError(t, err)
	}
	if len(utxo.Address) > 0 {
		// Writers copy the producing transaction onto the row.
		_, err = raw.Exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id)
SELECT id, ?, tx_id FROM utxo WHERE id = ?`,
			utxo.Address,
			utxoID,
		)
		require.NoError(t, err)
	}
	for i := range utxo.Assets {
		asset := &utxo.Assets[i]
		testutil.InsertAssetHolding(
			t, raw, utxoID, asset.PolicyId, asset.Name,
			strconv.FormatUint(uint64(asset.Amount), 10),
		)
	}
}

// fixtureArchives maps each fixture's raw SQL handle to the archive its
// IndexerDB resolves payload offsets from.
var fixtureArchives sync.Map

// payloadColumn returns what a payload column holds for payload: the offset of
// its bytes in the fixture's archive, as the IndexerDB writer records it.
func payloadColumn(t *testing.T, raw any, payload []byte) []byte {
	t.Helper()
	if len(payload) == 0 {
		return nil
	}
	archive, ok := fixtureArchives.Load(raw)
	require.True(t, ok, "no payload archive for this fixture")
	offset, err := archive.(*testutil.PayloadArchive).LocatePayload(payload)
	require.NoError(t, err)
	return offset
}

func insertAdapterTransaction(
	t *testing.T,
	raw sqlExecer,
	tx *models.Transaction,
) {
	t.Helper()
	var id any
	if tx.ID != 0 {
		id = tx.ID
	}
	result, err := testutil.ExecTransactionInsert(raw,
		`
INSERT INTO "transaction" (
    id, hash, block_hash, metadata, slot, type, fee, collateral_fee,
    ttl, block_index, valid
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		id,
		tx.Hash,
		tx.BlockHash,
		payloadColumn(t, raw, tx.Metadata),
		tx.Slot,
		tx.Type,
		strconv.FormatUint(uint64(tx.Fee), 10),
		strconv.FormatUint(uint64(tx.CollateralFee), 10),
		strconv.FormatUint(uint64(tx.TTL), 10),
		tx.BlockIndex,
		tx.Valid,
	)
	require.NoError(t, err)
	if tx.ID == 0 {
		lastID, err := result.LastInsertId()
		require.NoError(t, err)
		tx.ID = uint(lastID)
	}
	for i := range tx.Outputs {
		tx.Outputs[i].TransactionID = &tx.ID
		insertAdapterUtxo(t, raw, &tx.Outputs[i])
	}
	if tx.CollateralReturn != nil {
		tx.CollateralReturn.CollateralReturnForTxID = &tx.ID
		// A collateral return takes the index after the declared outputs, so
		// it never shares (transaction, index) with one of them.
		if tx.CollateralReturn.OutputIdx == 0 {
			tx.CollateralReturn.OutputIdx = uint32(len(tx.Outputs)) //nolint:gosec
		}
		insertAdapterUtxo(t, raw, tx.CollateralReturn)
	}
}

// fill32 returns a 32-byte slice filled with b, used for distinct hash/ID
// values in tests.
func fill32(b byte) []byte {
	return bytes.Repeat([]byte{b}, 32)
}

func testPointerAddress(
	t *testing.T,
	paymentHash []byte,
	pointer byte,
) lcommon.Address {
	t.Helper()
	addrBytes := []byte{
		(lcommon.AddressTypeKeyPointer << 4) |
			lcommon.AddressNetworkTestnet,
	}
	addrBytes = append(addrBytes, paymentHash...)
	addrBytes = append(addrBytes, pointer, 0x00, 0x00)
	addr, err := lcommon.NewAddressFromBytes(addrBytes)
	require.NoError(t, err)
	return addr
}

func storePointerOutputCbor(
	t *testing.T,
	db *database.Database,
	txID []byte,
	outputIdx uint32,
	addr lcommon.Address,
	amount uint64,
) {
	t.Helper()
	raw, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
		OutputAddress: addr,
		OutputAmount:  amount,
	})
	require.NoError(t, err)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), txID, outputIdx, raw)
	}))
}

// pointerOutput is one output whose CBOR storePointerOutputsCbor writes.
type pointerOutput struct {
	txID   []byte
	idx    uint32
	addr   lcommon.Address
	amount uint64
}

// storePointerOutputsCbor writes the CBOR of every output in one blob
// transaction.
func storePointerOutputsCbor(
	t *testing.T,
	db *database.Database,
	outs []pointerOutput,
) {
	t.Helper()
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		for _, out := range outs {
			raw, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
				OutputAddress: out.addr,
				OutputAmount:  out.amount,
			})
			if err != nil {
				return err
			}
			if err := db.Blob().SetUtxo(
				txn.Blob(), out.txID, out.idx, raw,
			); err != nil {
				return err
			}
		}
		return nil
	}))
}

// inSQLTransaction runs seed against one transaction on raw and commits it.
func inSQLTransaction(t *testing.T, raw *sql.DB, seed func(tx *sql.Tx)) {
	t.Helper()
	tx, err := raw.Begin()
	require.NoError(t, err)
	// A failed require inside seed ends the test before Commit; roll back so
	// the connection is not left holding the transaction. After a successful
	// Commit the rollback is a no-op.
	t.Cleanup(func() { _ = tx.Rollback() })
	seed(tx)
	require.NoError(t, tx.Commit())
}

func TestNodeAdapterAddressPointerIncludesSnapshotUtxos(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)
	markAddressIndexIncomplete(t, db)

	paymentHash := bytes.Repeat([]byte{0xab}, lcommon.AddressHashSize)
	wantAddr := testPointerAddress(t, paymentHash, 0x01)
	otherAddr := testPointerAddress(t, paymentHash, 0x02)
	policyID := bytes.Repeat([]byte{0xcd}, lcommon.AddressHashSize)
	assetName := []byte("TOKEN")

	transactionID := uint(1)
	insertAdapterTransaction(t, store, &models.Transaction{
		ID:         transactionID,
		Hash:       fill32(0x10),
		Slot:       10,
		BlockIndex: 2,
	})

	rows := []models.Utxo{
		{
			TransactionID: &transactionID,
			TxId:          fill32(0x10),
			OutputIdx:     0,
			PaymentKey:    paymentHash,
			AddedSlot:     10,
			Amount:        types.Uint64(1_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(2),
			}},
		},
		{
			// Mithril snapshot imports intentionally have no TransactionID.
			TxId:       fill32(0x20),
			OutputIdx:  0,
			PaymentKey: paymentHash,
			AddedSlot:  20,
			Amount:     types.Uint64(2_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(3),
			}},
		},
		{
			// A different pointer payload sharing the payment credential must
			// remain excluded by the full decoded-address comparison.
			TxId:       fill32(0x30),
			OutputIdx:  0,
			PaymentKey: paymentHash,
			AddedSlot:  20,
			Amount:     types.Uint64(4_000_000),
			Assets: []models.Asset{{
				PolicyId: policyID,
				Name:     assetName,
				Amount:   types.Uint64(7),
			}},
		},
	}
	for i := range rows {
		insertAdapterUtxo(t, store, &rows[i])
	}
	storePointerOutputCbor(
		t, db, rows[0].TxId, rows[0].OutputIdx, wantAddr, 1_000_000,
	)
	storePointerOutputCbor(
		t, db, rows[1].TxId, rows[1].OutputIdx, wantAddr, 2_000_000,
	)
	storePointerOutputCbor(
		t, db, rows[2].TxId, rows[2].OutputIdx, otherAddr, 4_000_000,
	)

	info, err := adapter.Address(context.Background(), wantAddr.String())
	require.NoError(t, err)
	require.Len(t, info.Amount, 2)
	assert.Equal(t, "lovelace", info.Amount[0].Unit)
	assert.Equal(t, "3000000", info.Amount[0].Quantity)
	assert.Equal(
		t,
		hex.EncodeToString(policyID)+hex.EncodeToString(assetName),
		info.Amount[1].Unit,
	)
	assert.Equal(t, "5", info.Amount[1].Quantity)
}

func TestNodeAdapterAddressPointerRejectsMissingCandidateCbor(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)
	markAddressIndexIncomplete(t, db)

	paymentHash := bytes.Repeat([]byte{0xab}, lcommon.AddressHashSize)
	addr := testPointerAddress(t, paymentHash, 0x01)
	insertAdapterUtxo(t, store, &models.Utxo{
		TxId:       fill32(0x40),
		OutputIdx:  0,
		PaymentKey: paymentHash,
		AddedSlot:  20,
		Amount:     types.Uint64(2_000_000),
	})

	_, err := adapter.Address(context.Background(), addr.String())
	require.ErrorContains(t, err, "utxo cbor unavailable")
}

func TestNodeAdapterEnterpriseAddressExcludesPointerUtxos(t *testing.T) {
	t.Parallel()

	adapter, store, db := newDBBackedAdapter(t)

	paymentHash := bytes.Repeat([]byte{0xab}, lcommon.AddressHashSize)
	enterprise, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		paymentHash,
		nil,
	)
	require.NoError(t, err)
	pointer := testPointerAddress(t, paymentHash, 0x01)
	addresses := []lcommon.Address{enterprise, pointer}

	for i := range addresses {
		txID := uint(i + 1)
		txHash := fill32(byte(i + 1))
		insertAdapterTransaction(t, store, &models.Transaction{
			ID:         txID,
			Hash:       txHash,
			BlockHash:  fill32(0xf0),
			Slot:       uint64(i + 1),
			BlockIndex: uint32(i),
		})
		insertAdapterUtxo(t, store, &models.Utxo{
			TransactionID: &txID,
			TxId:          txHash,
			OutputIdx:     0,
			PaymentKey:    paymentHash,
			Address:       []byte(addresses[i].String()),
			AddedSlot:     uint64(i + 1),
			Amount:        types.Uint64((i + 1) * 1_000_000),
		})
		raw, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
			OutputAddress: addresses[i],
			OutputAmount:  uint64((i + 1) * 1_000_000),
		})
		require.NoError(t, err)
		require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
			return db.Blob().SetUtxo(txn.Blob(), txHash, 0, raw)
		}))
	}

	info, err := adapter.Address(context.Background(), enterprise.String())
	require.NoError(t, err)
	require.Len(t, info.Amount, 1)
	assert.Equal(t, "1000000", info.Amount[0].Quantity)

	utxos, total, err := adapter.AddressUTXOs(
		context.Background(),
		enterprise.String(),
		PaginationParams{Count: 100, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, utxos, 1)
	assert.Equal(t, 1, total)
	assert.Equal(t, hex.EncodeToString(fill32(0x01)), utxos[0].TxHash)
}

// TestNodeAdapterBlockOutputAndFees exercises the real DB aggregation path,
// including the phase-2 invalid transaction branch where the collateral return
// (not the discarded outputs) counts toward block output.
func TestNodeAdapterBlockOutputAndFees(t *testing.T) {
	t.Parallel()

	adapter, store, _ := newDBBackedAdapter(t)

	blockHash := fill32(0xab)

	// Valid transaction: fee 100, outputs 1000 + 2000 (both count).
	validTx := &models.Transaction{
		Hash:       fill32(0x01),
		BlockHash:  blockHash,
		BlockIndex: 0,
		Valid:      true,
		Fee:        types.Uint64(100),
		Outputs: []models.Utxo{
			{TxId: fill32(0x01), OutputIdx: 0, Amount: types.Uint64(1000)},
			{TxId: fill32(0x01), OutputIdx: 1, Amount: types.Uint64(2000)},
		},
	}
	insertAdapterTransaction(t, store, validTx)

	// Invalid transaction: body fee 50 and collateral 70; its outputs (9999)
	// are discarded and the collateral return (500) is what actually reaches
	// the chain.
	invalidTx := &models.Transaction{
		Hash:          fill32(0x02),
		BlockHash:     blockHash,
		BlockIndex:    1,
		Valid:         false,
		Fee:           types.Uint64(50),
		CollateralFee: types.Uint64(70),
		Outputs: []models.Utxo{
			{TxId: fill32(0x02), OutputIdx: 0, Amount: types.Uint64(9999)},
		},
		CollateralReturn: &models.Utxo{
			TxId:      fill32(0x03),
			OutputIdx: 0,
			Amount:    types.Uint64(500),
		},
	}
	insertAdapterTransaction(t, store, invalidTx)

	output, fees, err := adapter.blockOutputAndFees(context.Background(), blockHash)
	require.NoError(t, err)
	// output = 1000 + 2000 (valid) + 500 (collateral return, NOT 9999) = 3500
	assert.Equal(t, "3500", output)
	// fees = 100 + 70 (the collateral, NOT the body fee 50) = 170
	assert.Equal(t, "170", fees)
}

// TestNodeAdapterBlockOutputAndFeesEmpty verifies a block with no transactions
// aggregates to zero rather than erroring.
func TestNodeAdapterBlockOutputAndFeesEmpty(t *testing.T) {
	t.Parallel()

	adapter, _, _ := newDBBackedAdapter(t)

	output, fees, err := adapter.blockOutputAndFees(context.Background(), fill32(0xcd))
	require.NoError(t, err)
	assert.Equal(t, "0", output)
	assert.Equal(t, "0", fees)
}

// TestNodeAdapterBlockOutputAndFeesNoOverflow guards the big.Int accumulation:
// summing amounts/fees whose total exceeds uint64 must produce the true total
// rather than silently wrapping.
func TestNodeAdapterBlockOutputAndFeesNoOverflow(t *testing.T) {
	t.Parallel()

	adapter, store, _ := newDBBackedAdapter(t)

	blockHash := fill32(0xef)

	maxU64 := uint64(math.MaxUint64)

	// Two transactions, each with the maximum fee and a maximum-value output.
	// The per-field values are valid uint64, but their sums are not.
	for i, b := range []byte{0x21, 0x22} {
		tx := &models.Transaction{
			Hash:       fill32(b),
			BlockHash:  blockHash,
			BlockIndex: uint32(i),
			Valid:      true,
			Fee:        types.Uint64(maxU64),
			Outputs: []models.Utxo{
				{TxId: fill32(b), OutputIdx: 0, Amount: types.Uint64(maxU64)},
			},
		}
		insertAdapterTransaction(t, store, tx)
	}

	// Expected total = 2 * MaxUint64 for both output and fees.
	want := new(big.Int).Mul(
		new(big.Int).SetUint64(maxU64),
		big.NewInt(2),
	).String()

	output, fees, err := adapter.blockOutputAndFees(context.Background(), blockHash)
	require.NoError(t, err)
	assert.Equal(t, want, output)
	assert.Equal(t, want, fees)
}

// TestNodeAdapterNextBlockHash covers the successor lookup against real block
// index entries: a middle block resolves to its successor's hash, the tip block
// resolves to nil (short-circuit), and a block whose successor index is absent
// resolves to nil via ErrBlockNotFound.
func TestNodeAdapterNextBlockHash(t *testing.T) {
	t.Parallel()

	adapter, _, _ := newDBBackedAdapter(t)

	// Three consecutive blocks at Cardano heights 0, 1, 2. Dingo's blob index
	// is 1-based (BlockInitialIndex), so height H lives at index H+1.
	hashes := map[uint64][]byte{
		0: fill32(0x10),
		1: fill32(0x11),
		2: fill32(0x12),
	}
	for height := uint64(0); height <= 2; height++ {
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash:   hashes[height],
			Slot:   height * 10,
			Number: height,
			ID:     height + database.BlockInitialIndex,
			Type:   0,
			Cbor:   []byte{byte(height)},
		}, nil))
	}

	tipPoint := ocommon.NewPoint(20, hashes[2])

	// Middle block (height 0) -> successor at height 1.
	next, err := adapter.nextBlockHash(context.Background(), 1, tipPoint)
	require.NoError(t, err)
	require.NotNil(t, next)
	assert.Equal(t, hex.EncodeToString(hashes[1]), *next)

	// Height 1 -> successor at height 2.
	next, err = adapter.nextBlockHash(context.Background(), 2, tipPoint)
	require.NoError(t, err)
	require.NotNil(t, next)
	assert.Equal(t, hex.EncodeToString(hashes[2]), *next)

	// A tip has no successor even when higher index entries are absent.
	next, err = adapter.nextBlockHash(context.Background(), 3, tipPoint)
	require.NoError(t, err)
	assert.Nil(t, next)

	// A successor after a gap in the ID space is the next indexed block.
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: fill32(0x18), Slot: 80, Number: 8, ID: 8, Cbor: []byte{8},
	}, nil))
	next, err = adapter.nextBlockHash(
		context.Background(),
		6,
		ocommon.NewPoint(80, fill32(0x18)),
	)
	require.NoError(t, err)
	require.NotNil(t, next)
	assert.Equal(t, hex.EncodeToString(fill32(0x18)), *next)
}

func TestResolveBlockRangeUpperBoundInSparseChain(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	for _, block := range []struct{ height, slot uint64 }{{1, 10}, {3, 30}} {
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash: fill32(byte(block.height)), Slot: block.slot,
			Number: block.height, ID: block.height * 10,
			Type: 0, Cbor: []byte{byte(block.height)},
		}, nil))
	}
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(30, fill32(3)),
		BlockNumber: 3,
	})

	bound, ok, err := adapter.resolveBlockRangeBound(
		context.Background(), &BlockRangePosition{Block: 2}, false,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, bound)
	require.Equal(t, uint64(10), bound.Slot)
	require.Equal(t, uint32(math.MaxUint32), bound.TxIndex)

	bound, ok, err = adapter.resolveBlockRangeBound(
		context.Background(), &BlockRangePosition{Block: 0}, false,
	)
	require.NoError(t, err)
	require.False(t, ok)
	require.Nil(t, bound)
}

func TestAddressTransactionsApplyResolvedBoundsToCountAndPage(t *testing.T) {
	t.Parallel()

	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("mainnet"),
	)
	require.NoError(t, err)
	adapter, raw, db := newDBBackedAdapter(t, nodeConfig)
	payment := bytes.Repeat([]byte{0x31}, lcommon.AddressHashSize)
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		payment,
		nil,
	)
	require.NoError(t, err)

	blocks := []struct {
		height uint64
		slot   uint64
		hash   []byte
		txHash []byte
	}{
		{height: 1, slot: 10, hash: fill32(0x41), txHash: fill32(0x51)},
		{height: 3, slot: 30, hash: fill32(0x43), txHash: fill32(0x53)},
	}
	for i, block := range blocks {
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash: block.hash, Slot: block.slot, Number: block.height,
			ID:   block.height + database.BlockInitialIndex,
			Type: 0, Cbor: []byte{byte(block.height)},
		}, nil))
		// The association row below supplies the chain slot used for range
		// filtering; slot zero keeps unrelated time conversion at genesis.
		tx := &models.Transaction{
			Hash: block.txHash, BlockHash: block.hash, Slot: 0,
			BlockIndex: 0, Valid: true,
			Outputs: []models.Utxo{{
				TxId: block.txHash, OutputIdx: 0, PaymentKey: payment,
				AddedSlot: block.slot, Amount: types.Uint64(1_000_000),
			}},
		}
		insertAdapterTransaction(t, raw, tx)
		storePointerOutputCbor(t, db, block.txHash, 0, addr, 1_000_000)
		// An API-mode writer stores the rendered address and the producing
		// transaction with the output.
		_, err := raw.Exec(`
INSERT INTO utxo_address (utxo_id, address, tx_id)
SELECT id, ?, tx_id FROM utxo WHERE tx_id = ? AND output_idx = 0`,
			[]byte(addr.String()), tx.ID)
		require.NoError(t, err)
		_, err = raw.Exec(`
INSERT INTO address_transaction (
    payment_key, payment_script, staking_key, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, FALSE, NULL, 0, ?, ?, 0)`, payment, tx.ID, block.slot)
		require.NoError(t, err)
		if i == len(blocks)-1 {
			setIndexerTip(t, adapter, ochainsync.Tip{
				Point:       ocommon.NewPoint(block.slot, block.hash),
				BlockNumber: block.height,
			})
		}
	}

	rows, total, err := adapter.AddressTransactions(
		context.Background(),
		addr.String(),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
			From: &BlockRangePosition{Block: 1},
			To:   &BlockRangePosition{Block: 2},
		},
	)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	assert.Equal(t, hex.EncodeToString(blocks[0].txHash), rows[0].TxHash)
	assert.Equal(t, uint64(1), rows[0].BlockHeight)

	rows, total, err = adapter.AddressTransactions(
		context.Background(),
		addr.String(),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
			To: &BlockRangePosition{Block: 999},
		},
	)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Len(t, rows, 2)
}

// TestNodeAdapterPoolMetadataOffchainStoreError guards the error path at the
// PoolMetadata boundary: a failing off-chain metadata store query must
// propagate as an error rather than degrade into a successful URL/hash-only
// response that hides the store failure.
func TestNodeAdapterPoolMetadataOffchainStoreError(t *testing.T) {
	t.Parallel()

	adapter, store, _ := newDBBackedAdapter(t)

	poolKeyHash := bytes.Repeat([]byte{0x0a}, 28)
	pool := &models.Pool{
		PoolKeyHash: poolKeyHash,
		Registration: []models.PoolRegistration{
			{
				PoolKeyHash:  poolKeyHash,
				MetadataUrl:  "https://example.com/pool.json",
				MetadataHash: fill32(0x0b),
				AddedSlot:    1,
			},
		},
	}
	result, err := store.Exec(`
INSERT INTO pool (pool_key_hash) VALUES (?)`,
		pool.PoolKeyHash,
	)
	require.NoError(t, err)
	poolIDValue, err := result.LastInsertId()
	require.NoError(t, err)
	_, err = store.Exec(`
INSERT INTO pool_registration (
    pool_id, pool_key_hash, metadata_url, metadata_hash, added_slot
) VALUES (?, ?, ?, ?, ?)`,
		poolIDValue,
		pool.Registration[0].PoolKeyHash,
		pool.Registration[0].MetadataUrl,
		pool.Registration[0].MetadataHash,
		pool.Registration[0].AddedSlot,
	)
	require.NoError(t, err)

	poolID := hex.EncodeToString(poolKeyHash)

	// Sanity check: with an intact store and no cached document, the lookup
	// succeeds as a URL/hash-only partial response.
	info, err := adapter.PoolMetadata(poolID)
	require.NoError(t, err)
	require.NotNil(t, info.URL)
	assert.Equal(t, "https://example.com/pool.json", *info.URL)
	assert.Nil(t, info.Name)

	// Break the store so GetOffchainMetadata fails; the failure must surface
	// instead of producing a successful partial response.
	_, err = store.Exec("DROP TABLE offchain_metadata")
	require.NoError(t, err)
	_, err = adapter.PoolMetadata(poolID)
	require.ErrorContains(t, err, "get offchain metadata")
}

func newRewardHistoryStakeAddress(
	t *testing.T,
	stakingKeyHash []byte,
) string {
	t.Helper()
	address, err := stakeAddressFromCredential(
		lcommon.Credential{
			CredType:   lcommon.CredentialTypeAddrKeyHash,
			Credential: lcommon.CredentialHash(stakingKeyHash),
		},
		lcommon.AddressNetworkTestnet,
	)
	require.NoError(t, err)
	return address
}

func TestAccountRewardHistoryExcludesNonSpendableReward(t *testing.T) {
	t.Parallel()

	adapter, _, db := newDBBackedAdapter(t)
	stakingKey := bytes.Repeat([]byte{0x07}, 28)
	poolKey := bytes.Repeat([]byte{0xff}, 28)
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			CredentialTag: 0,
			StakingKey:    stakingKey,
			Active:        true,
		}),
	)
	require.NoError(
		t,
		db.Metadata().SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			{
				Epoch:         10,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   poolKey,
				RewardType:    "member",
				Amount:        1_000_000,
				Spendable:     true,
			},
			{
				Epoch:         11,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   poolKey,
				RewardType:    "member",
				Amount:        9_999_999,
				Spendable:     false,
			},
		}, nil),
	)

	rows, total, err := adapter.AccountRewardHistory(context.Background(),
		newRewardHistoryStakeAddress(t, stakingKey),
		PaginationParams{Count: 100, Page: 1, Order: "asc"},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, "1000000", rows[0].Amount)
}

// A pool that made blocks but earned nothing keeps a zero leader reward row,
// which the history lists as db-sync does, before the same epoch's member
// reward.
func TestAccountRewardHistoryListsZeroLeaderReward(t *testing.T) {
	t.Parallel()

	adapter, _, db := newDBBackedAdapter(t)
	stakingKey := bytes.Repeat([]byte{0x08}, 28)
	leaderPool := bytes.Repeat([]byte{0xfe}, 28)
	memberPool := bytes.Repeat([]byte{0x01}, 28)
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			CredentialTag: 0,
			StakingKey:    stakingKey,
			Active:        true,
		}),
	)
	require.NoError(
		t,
		db.Metadata().SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			{
				Epoch:         889,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   memberPool,
				RewardType:    "member",
				Amount:        5,
				Spendable:     true,
			},
			{
				Epoch:         889,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   leaderPool,
				RewardType:    "leader",
				Amount:        0,
				Spendable:     true,
			},
		}, nil),
	)

	rows, total, err := adapter.AccountRewardHistory(context.Background(),
		newRewardHistoryStakeAddress(t, stakingKey),
		PaginationParams{Count: 100, Page: 1, Order: "asc"},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Equal(t, []AccountRewardHistoryInfo{
		{
			Epoch:  890,
			Amount: "0",
			PoolID: lcommon.PoolId(lcommon.NewBlake2b224(leaderPool)).String(),
			Type:   "leader",
		},
		{
			Epoch:  890,
			Amount: "5",
			PoolID: lcommon.PoolId(lcommon.NewBlake2b224(memberPool)).String(),
			Type:   "member",
		},
	}, rows)
}

// POOLREAP credits a retired pool's deposit to its reward account without a
// reward calculation row. db-sync records it as a "refund" reward earned in
// the retirement epoch, which Blockfrost lists as pool_deposit_refund; other
// post-snapshot credits, such as governance deposit refunds, it does not list.
// Rows earned in one epoch follow db-sync's rewardtype enum order (leader,
// member, refund) in both directions, as Blockfrost's "r.type ASC" does.
func TestAccountRewardHistoryListsPoolDepositRefund(t *testing.T) {
	t.Parallel()

	adapter, _, db := newDBBackedAdapter(t)
	meta := db.Metadata()
	stakingKey := bytes.Repeat([]byte{0x09}, 28)
	rewardPool := bytes.Repeat([]byte{0xfd}, 28)
	retiredPool := bytes.Repeat([]byte{0xfc}, 28)
	// Below retiredPool and rewardPool, so a pool-ordered tie-break would
	// misplace every row earned in the refund's epoch.
	otherPool := bytes.Repeat([]byte{0xfa}, 28)
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			CredentialTag: 0,
			StakingKey:    stakingKey,
			Active:        true,
		}),
	)
	for epoch := range uint64(6) {
		require.NoError(t, meta.SetEpoch(
			epoch*100, epoch, nil, nil, nil, nil, 6, 1000, 100, nil,
		))
	}
	require.NoError(t, meta.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{
			{
				Epoch: 1, StakingKey: stakingKey, PoolKeyHash: rewardPool,
				RewardType: "member", Amount: 10, Spendable: true,
			},
			{
				Epoch: 2, StakingKey: stakingKey, PoolKeyHash: rewardPool,
				RewardType: "leader", Amount: 20, Spendable: true,
			},
			{
				Epoch: 2, StakingKey: stakingKey, PoolKeyHash: otherPool,
				RewardType: "member", Amount: 21, Spendable: true,
			},
			{
				Epoch: 3, StakingKey: stakingKey, PoolKeyHash: rewardPool,
				RewardType: "leader", Amount: 30, Spendable: true,
			},
		}, nil,
	))
	// The retired pool's deposit, refunded at the first slot of epoch 3.
	require.NoError(t, meta.AddPostSnapshotAccountRewardByCredential(
		0, stakingKey, 500, 300, retiredPool, nil,
	))
	require.NoError(t, meta.AddPostSnapshotAccountRewardByCredential(
		0, stakingKey, 700, 400, bytes.Repeat([]byte{0xfb}, 32), nil,
	))

	address := newRewardHistoryStakeAddress(t, stakingKey)
	history := func(order string, count, page int) []string {
		rows, total, err := adapter.AccountRewardHistory(
			context.Background(), address,
			PaginationParams{Count: count, Page: page, Order: order},
		)
		require.NoError(t, err)
		require.Equal(t, 5, total)
		ret := make([]string, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, fmt.Sprintf(
				"%d %s %s %s", row.Epoch, row.Type, row.Amount, row.PoolID,
			))
		}
		return ret
	}
	poolID := func(hash []byte) string {
		return lcommon.PoolId(lcommon.NewBlake2b224(hash)).String()
	}
	member := "2 member 10 " + poolID(rewardPool)
	sameLeader := "3 leader 20 " + poolID(rewardPool)
	sameMember := "3 member 21 " + poolID(otherPool)
	refund := "3 pool_deposit_refund 500 " + poolID(retiredPool)
	leader := "4 leader 30 " + poolID(rewardPool)
	require.Equal(t, []string{
		member, sameLeader, sameMember, refund, leader,
	}, history("asc", 100, 1))
	require.Equal(t, []string{
		leader, sameLeader, sameMember, refund, member,
	}, history("desc", 100, 1))
	require.Equal(t, []string{sameMember, refund}, history("asc", 2, 2))
}

func TestAccountRewardHistoryExcludesGuardedReward(t *testing.T) {
	t.Parallel()

	adapter, _, db := newDBBackedAdapter(t)
	stakingKey := bytes.Repeat([]byte{0x08}, 28)
	poolKey := bytes.Repeat([]byte{0xfe}, 28)
	require.NoError(
		t,
		db.CreateAccount(context.Background(), nil, &models.Account{
			CredentialTag: 0,
			StakingKey:    stakingKey,
			Active:        true,
		}),
	)
	require.NoError(
		t,
		db.Metadata().SaveRewardAccountOutputs([]*models.RewardAccountOutput{
			{
				Epoch:         10,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   poolKey,
				RewardType:    "member",
				Amount:        1_000_000,
				Spendable:     true,
			},
			{
				Epoch:         11,
				CredentialTag: 0,
				StakingKey:    stakingKey,
				PoolKeyHash:   poolKey,
				RewardType:    "leader",
				Amount:        9_999_999,
				Spendable:     true,
				Guarded:       true,
			},
		}, nil),
	)

	rows, total, err := adapter.AccountRewardHistory(context.Background(),
		newRewardHistoryStakeAddress(t, stakingKey),
		PaginationParams{Count: 100, Page: 1, Order: "asc"},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, "1000000", rows[0].Amount)
}

const testDatumAddr = "addr1qytna5k2fq9ler0fuk45j7zfwv7t2zwhp777nvdjqqfr5tz8ztpwnk8zq5ngetcz5k5mckgkajnygtsra9aej2h3ek5seupmvd"

// decodeBabbageOutput builds a Babbage (map-form) transaction output CBOR with
// the optional datum option and reference script, then decodes it through the
// same path the adapter uses (NewTransactionOutputFromCbor). This mirrors both
// live sync and API-mode historical backfill, where inline datum and reference
// script are recovered from output CBOR rather than persisted metadata columns.
func decodeBabbageOutput(
	t *testing.T,
	datumOption any,
	scriptRef *lcommon.ScriptRef,
) lcommon.TransactionOutput {
	t.Helper()
	addr, err := lcommon.NewAddress(testDatumAddr)
	require.NoError(t, err)
	addrBytes, err := addr.Bytes()
	require.NoError(t, err)

	outputMap := map[int]any{
		0: addrBytes,
		1: uint64(1_000_000),
	}
	if datumOption != nil {
		outputMap[2] = datumOption
	}
	if scriptRef != nil {
		outputMap[3] = scriptRef
	}
	cborBytes, err := cbor.Encode(outputMap)
	require.NoError(t, err)
	decoded, err := gledger.NewTransactionOutputFromCbor(cborBytes)
	require.NoError(t, err)
	return decoded
}

func TestUtxoDatumAndScriptRefInlineAndScript(t *testing.T) {
	t.Parallel()

	// Inline datum option is [1, 24(<datum cbor>)] per CIP-0032.
	datum := lcommon.Datum{Data: data.NewInteger(big.NewInt(42))}
	datumCbor, err := cbor.Encode(&datum)
	require.NoError(t, err)
	datumOption := []any{
		1,
		cbor.Tag{Number: 24, Content: datumCbor},
	}

	script := lcommon.PlutusV2Script([]byte{0x01, 0x02, 0x03, 0x04})
	scriptRef := &lcommon.ScriptRef{
		Type:   lcommon.ScriptRefTypePlutusV2,
		Script: script,
	}

	output := decodeBabbageOutput(t, datumOption, scriptRef)

	inlineDatum, referenceScriptHash := utxoDatumAndScriptRef(output)
	require.NotNil(t, inlineDatum)
	assert.Equal(t, hex.EncodeToString(datumCbor), *inlineDatum)
	require.NotNil(t, referenceScriptHash)
	assert.Equal(
		t,
		hex.EncodeToString(script.Hash().Bytes()),
		*referenceScriptHash,
	)
}

func TestUtxoDatumAndScriptRefDatumHashOnly(t *testing.T) {
	t.Parallel()

	// A datum-hash-only output (option [0, <hash>]) carries no inline datum and
	// no reference script, so both Blockfrost fields must be nil (data_hash is
	// populated elsewhere from the persisted column).
	datumHash := lcommon.NewBlake2b256(make([]byte, 32))
	datumOption := []any{0, datumHash}

	output := decodeBabbageOutput(t, datumOption, nil)

	inlineDatum, referenceScriptHash := utxoDatumAndScriptRef(output)
	assert.Nil(t, inlineDatum)
	assert.Nil(t, referenceScriptHash)
}

func TestUtxoDatumAndScriptRefNone(t *testing.T) {
	t.Parallel()

	output := decodeBabbageOutput(t, nil, nil)
	inlineDatum, referenceScriptHash := utxoDatumAndScriptRef(output)
	assert.Nil(t, inlineDatum)
	assert.Nil(t, referenceScriptHash)
}

func TestBlockfrostAdaptersHonorCancelledContext(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	stakeAddr, _ := seedStakeCredentialUtxos(t, adapter, raw, db, 0)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, err := adapter.PoolsList(ctx, PaginationParams{})
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = adapter.AccountUTXOs(ctx, stakeAddr, PaginationParams{})
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = adapter.AccountRewardHistory(ctx, stakeAddr, PaginationParams{})
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = adapter.AccountWithdrawals(ctx, stakeAddr, PaginationParams{})
	require.ErrorIs(t, err, context.Canceled)
	_, _, err = adapter.AccountTransactions(ctx, stakeAddr, TransactionRangeParams{})
	require.ErrorIs(t, err, context.Canceled)
	paymentAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x78}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	_, _, err = adapter.AddressTransactions(
		ctx, paymentAddr.String(), TransactionRangeParams{},
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNodeAdapterAddressUTXOsFarPastEnd(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, err := lcommon.NewAddressFromParts(lcommon.AddressTypeKeyNone, lcommon.AddressNetworkTestnet, bytes.Repeat([]byte{0x95}, lcommon.AddressHashSize), nil)
	require.NoError(t, err)
	// One output makes the address known, so paging past it is empty rather
	// than not found.
	seedAddressOutput(t, raw, db, addr, fill32(0x96), 1, 1_000_000, nil, nil)
	for _, params := range []PaginationParams{{Page: 11, Count: 100, Order: PaginationOrderAsc}, {Page: 1001, Count: 1, Order: PaginationOrderAsc}} {
		rows, total, err := adapter.AddressUTXOs(t.Context(), addr.String(), params)
		require.NoError(t, err)
		require.Empty(t, rows)
		// An offset past the end leaves the address index's total unknown.
		require.Equal(t, -1, total)
	}
}

// The Blockfrost OpenAPI enum for redeemer purpose is
// spend, mint, cert, reward, vote, propose; it is the tag name, not the
// Conway script-purpose constructor name.
func TestRedeemerPurposeMatchesOpenAPIEnum(t *testing.T) {
	t.Parallel()
	for tag, want := range map[lcommon.RedeemerTag]string{
		lcommon.RedeemerTagSpend:     "spend",
		lcommon.RedeemerTagMint:      "mint",
		lcommon.RedeemerTagCert:      "cert",
		lcommon.RedeemerTagReward:    "reward",
		lcommon.RedeemerTagVoting:    "vote",
		lcommon.RedeemerTagProposing: "propose",
	} {
		require.Equal(t, want, redeemerPurpose(tag), "tag %d", tag)
	}
}
