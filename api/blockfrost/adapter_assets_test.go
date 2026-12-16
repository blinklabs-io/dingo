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
	"encoding/hex"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
)

func seedMintBurn(
	t *testing.T,
	raw *sql.DB,
	txHash []byte,
	policy []byte,
	name string,
	slot uint64,
	quantity string,
) {
	t.Helper()
	_, err := raw.Exec(`
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, ?, ?, 0)`,
		txHash, policy, []byte(name), []byte("fp"), slot, quantity,
	)
	require.NoError(t, err)
	// The asset listing reads minted_asset, which the row writer maintains.
	_, err = raw.Exec(`
INSERT INTO minted_asset (policy_id, name, first_slot, first_tx_index)
VALUES (?, ?, ?, 0)
ON CONFLICT (policy_id, name) DO UPDATE SET
    first_slot = MIN(minted_asset.first_slot, excluded.first_slot)`,
		policy, []byte(name), slot,
	)
	require.NoError(t, err)
}

func assetUnit(policy []byte, name string) string {
	return hex.EncodeToString(policy) + hex.EncodeToString([]byte(name))
}

func TestNodeAdapterAssetListings(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	p1 := bytes.Repeat([]byte{0xb1}, lcommon.AddressHashSize)
	p2 := bytes.Repeat([]byte{0xb2}, lcommon.AddressHashSize)
	addr, _, _ := testKeyAddress(t, 0xb3, 0)
	ctx := context.Background()

	// With nothing minted, the unfiltered listing is an empty page.
	items, total, err := adapter.Assets(
		ctx, PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, items)

	seedMintBurn(t, raw, fill32(0x01), p1, "A", 1, "12")
	seedMintBurn(t, raw, fill32(0x02), p1, "B", 2, "5")
	seedMintBurn(t, raw, fill32(0x03), p2, "C", 3, "9")
	seedMintBurn(t, raw, fill32(0x04), p1, "B", 4, "-5")
	// A is held by two live outputs; B was burned; C is held by a spent
	// output only, so it also has no live quantity.
	seedAddressOutput(t, raw, db, addr, fill32(0x11), 5, 1_000_000,
		[]models.Asset{{PolicyId: p1, Name: []byte("A"), Amount: 5}}, nil)
	seedAddressOutput(t, raw, db, addr, fill32(0x12), 6, 1_000_000,
		[]models.Asset{{PolicyId: p1, Name: []byte("A"), Amount: 7}}, nil)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: fill32(0x99), Slot: 7, Valid: true,
	})
	seedAddressOutput(
		t,
		raw,
		db,
		addr,
		fill32(0x13),
		6,
		1_000_000,
		[]models.Asset{
			{PolicyId: p2, Name: []byte("C"), Amount: 9},
		},
		fill32(0x99),
	)

	items, total, err = adapter.Assets(
		ctx, PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, []AssetListItemInfo{
		{Asset: assetUnit(p1, "A"), Quantity: "12"},
		{Asset: assetUnit(p1, "B"), Quantity: "0"},
		{Asset: assetUnit(p2, "C"), Quantity: "0"},
	}, items)

	items, total, err = adapter.Assets(
		ctx, PaginationParams{Count: 2, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Equal(t, []string{assetUnit(p2, "C"), assetUnit(p1, "B")},
		[]string{items[0].Asset, items[1].Asset})

	items, total, err = adapter.Assets(
		ctx, PaginationParams{Count: 2, Page: 2, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, items, 1)
	require.Equal(t, assetUnit(p2, "C"), items[0].Asset)

	items, total, err = adapter.AssetsByPolicy(
		ctx, hex.EncodeToString(p1),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, items, 2)
	require.Equal(t, "12", items[0].Quantity)

	// A page past the end of a policy that has minted is empty, not missing.
	items, total, err = adapter.AssetsByPolicy(
		ctx, hex.EncodeToString(p1),
		PaginationParams{Count: 10, Page: 2, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Empty(t, items)

	_, _, err = adapter.AssetsByPolicy(
		ctx, hex.EncodeToString(bytes.Repeat([]byte{0xee}, 28)),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)

	// Past the last page and beyond the representable offset are empty pages
	// that still report the total.
	items, total, err = adapter.Assets(
		ctx,
		PaginationParams{
			Count: 100,
			Page:  MaxPaginationPage,
			Order: PaginationOrderAsc,
		},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Empty(t, items)
}

func TestNodeAdapterAssetHistory(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xc1}, lcommon.AddressHashSize)
	addr, _, _ := testKeyAddress(t, 0xc2, 0)
	seedMintBurn(t, raw, fill32(0x01), policy, "T", 1, "9223372036854775807")
	seedMintBurn(t, raw, fill32(0x02), policy, "T", 2, "-9223372036854775807")
	policyHex := hex.EncodeToString(policy)
	ctx := context.Background()

	items, total, err := adapter.AssetHistory(
		ctx, policyHex, []byte("T"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Equal(t, []AssetHistoryItemInfo{
		{
			TxHash: hex.EncodeToString(fill32(0x01)),
			Action: "minted",
			Amount: "9223372036854775807",
		},
		{
			TxHash: hex.EncodeToString(fill32(0x02)),
			Action: "burned",
			Amount: "-9223372036854775807",
		},
	}, items)

	items, _, err = adapter.AssetHistory(
		ctx, policyHex, []byte("T"),
		PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "burned", items[0].Action)

	// An asset that is held but has no recorded mint, as after a snapshot
	// import, has an empty history; an asset nothing knows is not found.
	seedAddressOutput(
		t,
		raw,
		db,
		addr,
		fill32(0x21),
		3,
		1_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: []byte("held"), Amount: 1},
		},
		nil,
	)
	items, total, err = adapter.AssetHistory(
		ctx, policyHex, []byte("held"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, items)
	_, _, err = adapter.AssetHistory(
		ctx, policyHex, []byte("unknown"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

// newSlotTimeDBBackedAdapter uses a one-second slot clock starting at Unix time zero.
func newSlotTimeDBBackedAdapter(
	t *testing.T,
) (*NodeAdapter, *sql.DB, *database.Database) {
	t.Helper()
	return newSlotTimeDBBackedAdapterWithIndexer(t, dbtest.IndexerOptions{})
}

func newSlotTimeDBBackedAdapterWithIndexer(
	t *testing.T,
	opts dbtest.IndexerOptions,
) (*NodeAdapter, *sql.DB, *database.Database) {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	cfg.ShelleyGenesis().SystemStart = time.Unix(0, 0).UTC()
	adapter, raw, db := newDBBackedAdapterWithIndexer(t, opts, cfg)
	seedEpochs(t, adapter, raw, 0, 1)
	return adapter, raw, db
}

// seedAssetTransaction stores a transaction in a block of its own at
// height 'height' and returns its row.
func seedAssetTransaction(
	t *testing.T,
	raw *sql.DB,
	adapter *NodeAdapter,
	txHash []byte,
	height uint64,
	slot uint64,
	blockIndex uint32,
) *models.Transaction {
	t.Helper()
	blockHash := fill32(byte(0xd0 + height))
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: blockHash, Slot: slot, Number: height,
		ID:   height + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{byte(height)},
	}, nil))
	tx := &models.Transaction{
		Hash: txHash, BlockHash: blockHash, Slot: slot,
		BlockIndex: blockIndex, Valid: true,
	}
	insertAdapterTransaction(t, raw, tx)
	return tx
}

func TestNodeAdapterAssetTransactions(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xd1}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	mint, move := fill32(0x01), fill32(0x02)

	seedAssetTransaction(t, raw, adapter, mint, 1, 10, 0)
	seedAssetTransaction(t, raw, adapter, move, 3, 30, 1)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(30, fill32(0xd3)),
		BlockNumber: 3,
	})
	seedMintBurn(t, raw, mint, policy, "T", 10, "5")
	addr, _, _ := testKeyAddress(t, 0xd2, 0)
	// produce creates an output holding the asset in block 2, which move
	// consumes.
	produce := fill32(0x03)
	seedAddressOutput(t, raw, db, addr, produce, 20, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("T"), Amount: 5}}, move)
	blockHash := fill32(0xd2)
	require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
		Hash: blockHash, Slot: 20, Number: 2,
		ID:   2 + database.BlockInitialIndex,
		Type: 0, Cbor: []byte{2},
	}, nil))
	_, err := raw.Exec(`INSERT INTO block_identity (hash) VALUES (?)`, blockHash)
	require.NoError(t, err)
	_, err = raw.Exec(
		`UPDATE applied_transaction
SET block_id = (SELECT id FROM block_identity WHERE hash = ?), block_index = 0
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
		blockHash,
		produce,
	)
	require.NoError(t, err)

	ctx := context.Background()
	params := TransactionRangeParams{
		Pagination: PaginationParams{
			Count: 10,
			Page:  1,
			Order: PaginationOrderAsc,
		},
	}
	rows, total, err := adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("T"),
		params,
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, rows, 3)
	require.Equal(t, hex.EncodeToString(mint), rows[0].TxHash)
	require.Equal(t, uint64(1), rows[0].BlockHeight)
	require.Equal(t, hex.EncodeToString(produce), rows[1].TxHash)
	require.Equal(t, uint64(2), rows[1].BlockHeight)
	require.Equal(t, hex.EncodeToString(move), rows[2].TxHash)
	require.Equal(t, uint32(1), rows[2].TxIndex)
	require.Equal(t, uint64(3), rows[2].BlockHeight)
	require.Equal(t, int64(30), rows[2].BlockTime)

	desc := params
	desc.Pagination = PaginationParams{
		Count: 1,
		Page:  2,
		Order: PaginationOrderDesc,
	}
	rows, total, err = adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("T"),
		desc,
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(produce), rows[0].TxHash)

	params.From = &BlockRangePosition{Block: 3}
	rows, total, err = adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("T"),
		params,
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(move), rows[0].TxHash)

	params.From = &BlockRangePosition{Block: 2}
	params.To = &BlockRangePosition{Block: 2}
	rows, total, err = adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("T"),
		params,
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Equal(t, hex.EncodeToString(produce), rows[0].TxHash)
	params.To = nil

	params.From = &BlockRangePosition{Block: 50}
	rows, total, err = adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("T"),
		params,
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, rows)

	_, _, err = adapter.AssetTransactions(
		ctx,
		policyHex,
		[]byte("unknown"),
		TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 1,
				Page:  1,
				Order: PaginationOrderAsc,
			},
		},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

func TestNodeAdapterAssetUTXOs(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xe1}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	addr, _, _ := testKeyAddress(t, 0xe2, 0)
	held := []models.Asset{{PolicyId: policy, Name: []byte("T"), Amount: 3}}

	// first: an inline-datum output in block 1; second: a plain output in
	// block 3. A spent holding in block 2 is not a current UTxO.
	firstTx := seedAssetTransaction(t, raw, adapter, fill32(0x01), 1, 10, 0)
	spentTx := seedAssetTransaction(t, raw, adapter, fill32(0x02), 2, 20, 0)
	secondTx := seedAssetTransaction(t, raw, adapter, fill32(0x03), 3, 30, 1)
	spender := &models.Transaction{Hash: fill32(0x04), Slot: 40, Valid: true}
	insertAdapterTransaction(t, raw, spender)
	for i, tx := range []*models.Transaction{firstTx, spentTx, secondTx} {
		var spentBy []byte
		if tx == spentTx {
			spentBy = spender.Hash
		}
		insertAdapterUtxo(t, raw, &models.Utxo{
			TransactionID: &tx.ID,
			TxId:          tx.Hash,
			OutputIdx:     0,
			PaymentKey:    addr.PaymentKeyHash().Bytes(),
			AddedSlot:     tx.Slot,
			Amount:        types.Uint64(1_000_000 * uint64(i+1)),
			Assets:        held,
		})
		if spentBy != nil {
			_, err := raw.Exec(
				`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), 41 FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
				spentBy,
				tx.Hash,
			)
			require.NoError(t, err)
		}
	}
	datum := lcommon.Datum{Data: data.NewInteger(big.NewInt(42))}
	datumCbor, err := cbor.Encode(&datum)
	require.NoError(t, err)
	withDatum := decodeBabbageOutputAt(
		t, addr, 1_000_000,
		[]any{1, cbor.Tag{Number: 24, Content: datumCbor}},
	)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), firstTx.Hash, 0, withDatum.Cbor())
	}))
	storePointerOutputCbor(t, db, secondTx.Hash, 0, addr, 3_000_000)
	storePointerOutputCbor(t, db, spentTx.Hash, 0, addr, 2_000_000)

	ctx := context.Background()
	params := TransactionRangeParams{
		Pagination: PaginationParams{
			Count: 10,
			Page:  1,
			Order: PaginationOrderAsc,
		},
	}
	rows, total, err := adapter.AssetUTXOs(ctx, policyHex, []byte("T"), params)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, rows, 2)
	require.Equal(t, hex.EncodeToString(firstTx.Hash), rows[0].TxHash)
	require.Equal(t, addr.String(), rows[0].Address)
	require.Equal(t, hex.EncodeToString(firstTx.BlockHash), rows[0].Block)
	require.Equal(t, uint64(1), rows[0].BlockHeight)
	require.Equal(t, int64(10), rows[0].BlockTime)
	require.NotNil(t, rows[0].InlineDatum)
	require.Equal(t, hex.EncodeToString(datumCbor), *rows[0].InlineDatum)
	require.JSONEq(t, `{"int":42}`, string(rows[0].InlineDatumJSON))
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "1000000"},
		{Unit: policyHex + hex.EncodeToString([]byte("T")), Quantity: "3"},
	}, rows[0].Amount)
	require.Equal(t, hex.EncodeToString(secondTx.Hash), rows[1].TxHash)
	require.Nil(t, rows[1].InlineDatum)
	require.Nil(t, rows[1].InlineDatumJSON)
	require.Equal(t, uint64(3), rows[1].BlockHeight)

	desc := params
	desc.Pagination = PaginationParams{
		Count: 1,
		Page:  1,
		Order: PaginationOrderDesc,
	}
	rows, total, err = adapter.AssetUTXOs(ctx, policyHex, []byte("T"), desc)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(secondTx.Hash), rows[0].TxHash)

	// A block range selects on the producing transaction's position.
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(30, fill32(0xd3)),
		BlockNumber: 3,
	})
	ranged := params
	ranged.From = &BlockRangePosition{Block: 2}
	rows, total, err = adapter.AssetUTXOs(ctx, policyHex, []byte("T"), ranged)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(secondTx.Hash), rows[0].TxHash)
	require.Equal(t, uint64(3), rows[0].BlockHeight)
	require.Len(t, rows[0].Amount, 2, "assets survive the by-reference fetch")

	ranged.From = nil
	ranged.To = &BlockRangePosition{Block: 1}
	rows, total, err = adapter.AssetUTXOs(ctx, policyHex, []byte("T"), ranged)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Equal(t, hex.EncodeToString(firstTx.Hash), rows[0].TxHash)

	ranged.To = nil
	ranged.From = &BlockRangePosition{Block: 99}
	rows, total, err = adapter.AssetUTXOs(ctx, policyHex, []byte("T"), ranged)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, rows)

	_, _, err = adapter.AssetUTXOs(ctx, policyHex, []byte("other"), params)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

func TestNodeAdapterAssetSwapUTXOs(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xe3}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	addr, _, _ := testKeyAddress(t, 0xe4, 0)
	held := []models.Asset{{PolicyId: policy, Name: []byte("B"), Amount: 1}}

	// swapDatum builds a constructor of exactly fields fields in the
	// cardano-swaps layout: the price is the ninth, and a two-way datum
	// carries further fields after it.
	swapDatum := func(fields int, price data.PlutusData) data.PlutusData {
		items := make([]data.PlutusData, 0, fields)
		for i := range fields {
			if i == 8 {
				items = append(items, price)
				continue
			}
			items = append(items, data.NewByteString([]byte{0x01}))
		}
		return data.NewConstr(0, items...)
	}
	ratio := func(num, den int64) data.PlutusData {
		return data.NewConstr(
			0,
			data.NewInteger(big.NewInt(num)),
			data.NewInteger(big.NewInt(den)),
		)
	}
	outputs := []struct {
		name  string
		datum data.PlutusData
	}{
		{"three halves", swapDatum(10, ratio(3, 2))},
		{"plain", nil},
		{"one half", swapDatum(11, ratio(1, 2))},
		{"too few fields", swapDatum(8, nil)},
		{"zero denominator", swapDatum(10, ratio(1, 0))},
		{"integer price", swapDatum(10, data.NewInteger(big.NewInt(1)))},
		{"two quarters", swapDatum(10, ratio(2, 4))},
		{"tenth", swapDatum(10, ratio(1, 10))},
	}
	hashes := make(map[string]string, len(outputs))
	for i, out := range outputs {
		height := uint64(i + 1)
		tx := seedAssetTransaction(
			t, raw, adapter, fill32(byte(0x10+i)), height, height*10, 0,
		)
		insertAdapterUtxo(t, raw, &models.Utxo{
			TransactionID: &tx.ID,
			TxId:          tx.Hash,
			PaymentKey:    addr.PaymentKeyHash().Bytes(),
			AddedSlot:     tx.Slot,
			Amount:        types.Uint64(2_000_000),
			Assets:        held,
		})
		hashes[hex.EncodeToString(tx.Hash)] = out.name
		if out.datum == nil {
			storePointerOutputCbor(t, db, tx.Hash, 0, addr, 2_000_000)
			continue
		}
		datumCbor, err := cbor.Encode(&lcommon.Datum{Data: out.datum})
		require.NoError(t, err)
		output := decodeBabbageOutputAt(
			t, addr, 2_000_000,
			[]any{1, cbor.Tag{Number: 24, Content: datumCbor}},
		)
		require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
			return db.Blob().SetUtxo(txn.Blob(), tx.Hash, 0, output.Cbor())
		}))
	}
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(80, fill32(0xd8)),
		BlockNumber: 8,
	})

	ctx := context.Background()
	names := func(rows []AssetUTXOInfo) []string {
		ret := make([]string, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, hashes[row.TxHash])
		}
		return ret
	}
	page := func(count, page int, order string) TransactionRangeParams {
		return TransactionRangeParams{Pagination: PaginationParams{
			Count: count, Page: page, Order: order,
		}}
	}
	all, _, err := adapter.AssetUTXOs(
		ctx, policyHex, []byte("B"), page(10, 1, PaginationOrderAsc),
	)
	require.NoError(t, err)
	amounts := make(map[string][]AddressAmountInfo, len(all))
	for _, row := range all {
		amounts[row.TxHash] = row.Amount
	}

	// Batches smaller than the candidate set make the scan resume from its
	// cursor; every size must give the single-batch result.
	for _, batch := range []int{1, 3, assetSwapScanBatch} {
		t.Run(fmt.Sprintf("batch %d", batch), func(t *testing.T) {
			read := func(params TransactionRangeParams) ([]string, int) {
				t.Helper()
				rows, total, err := adapter.assetSwapUTXOs(
					ctx, policyHex, []byte("B"), params, batch,
				)
				require.NoError(t, err)
				for _, row := range rows {
					require.Len(t, row.Amount, 2)
					require.Equal(t, amounts[row.TxHash], row.Amount)
				}
				return names(rows), total
			}

			// Equal prices keep producing order whichever way the price runs.
			got, total := read(page(10, 1, PaginationOrderAsc))
			require.Equal(t, 4, total)
			require.Equal(
				t,
				[]string{"tenth", "one half", "two quarters", "three halves"},
				got,
			)
			got, total = read(page(10, 1, PaginationOrderDesc))
			require.Equal(t, 4, total)
			require.Equal(
				t,
				[]string{"three halves", "one half", "two quarters", "tenth"},
				got,
			)
			got, total = read(page(2, 2, PaginationOrderAsc))
			require.Equal(t, 4, total)
			require.Equal(t, []string{"two quarters", "three halves"}, got)

			ranged := page(10, 1, PaginationOrderAsc)
			ranged.From = &BlockRangePosition{Block: 2}
			ranged.To = &BlockRangePosition{Block: 7}
			got, total = read(ranged)
			require.Equal(t, 2, total)
			require.Equal(t, []string{"one half", "two quarters"}, got)

			got, total = read(page(1, 9, PaginationOrderAsc))
			require.Equal(t, 4, total)
			require.Empty(t, got)
		})
	}

	_, _, err = adapter.AssetSwapUTXOs(
		ctx, policyHex, []byte("other"), page(10, 1, PaginationOrderAsc),
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

// decodeBabbageOutputAt builds a Babbage-format output (a CBOR map) paying
// addr, with the given datum option.
func decodeBabbageOutputAt(
	t *testing.T,
	addr lcommon.Address,
	amount uint64,
	datumOption any,
) lcommon.TransactionOutput {
	t.Helper()
	addrBytes, err := addr.Bytes()
	require.NoError(t, err)
	raw, err := cbor.Encode(
		map[int]any{0: addrBytes, 1: amount, 2: datumOption},
	)
	require.NoError(t, err)
	output, err := gledger.NewTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	return output
}

// A collateral return has no transaction_id; the block range compares the
// position of the transaction it belongs to, not block index zero.
func TestNodeAdapterAssetUTXOsRangeUsesCollateralReturnPosition(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xe5}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	addr, _, _ := testKeyAddress(t, 0xe6, 0)
	held := func() []models.Asset {
		return []models.Asset{{PolicyId: policy, Name: []byte("C"), Amount: 1}}
	}

	valid := seedAssetTransaction(t, raw, adapter, fill32(0x11), 5, 50, 1)
	insertAdapterUtxo(t, raw, &models.Utxo{
		TransactionID: &valid.ID,
		TxId:          valid.Hash,
		PaymentKey:    addr.PaymentKeyHash().Bytes(),
		AddedSlot:     valid.Slot,
		Amount:        types.Uint64(1_000_000),
		Assets:        held(),
	})
	storePointerOutputCbor(t, db, valid.Hash, 0, addr, 1_000_000)
	failed := &models.Transaction{
		Hash:       fill32(0x12),
		BlockHash:  valid.BlockHash,
		Slot:       50,
		BlockIndex: 2,
		Valid:      false,
		CollateralReturn: &models.Utxo{
			TxId:       fill32(0x12),
			OutputIdx:  1,
			PaymentKey: addr.PaymentKeyHash().Bytes(),
			AddedSlot:  50,
			Amount:     types.Uint64(2_000_000),
			Assets:     held(),
		},
	}
	insertAdapterTransaction(t, raw, failed)
	storePointerOutputCbor(t, db, failed.Hash, 1, addr, 2_000_000)
	setIndexerTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(50, fill32(0xd5)),
		BlockNumber: 5,
	})

	index := uint32(2)
	params := TransactionRangeParams{
		Pagination: PaginationParams{
			Count: 10,
			Page:  1,
			Order: PaginationOrderAsc,
		},
		From: &BlockRangePosition{Block: 5, Index: &index},
	}
	rows, total, err := adapter.AssetUTXOs(
		context.Background(), policyHex, []byte("C"), params,
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(failed.Hash), rows[0].TxHash)
	require.Equal(t, uint32(1), rows[0].OutputIndex)

	index = 1
	params.From = nil
	params.To = &BlockRangePosition{Block: 5, Index: &index}
	rows, total, err = adapter.AssetUTXOs(
		context.Background(), policyHex, []byte("C"), params,
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(valid.Hash), rows[0].TxHash)
}

// TestNodeAdapterAssetDetailReadsHoldings covers the detail read's reliance
// on the held-asset lookup: a held asset reports its live quantity, a spent
// holding keeps the asset known with no quantity, and an unknown asset is not
// found.
func TestNodeAdapterAssetDetailReadsHoldings(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xc4, 0)
	policy := bytes.Repeat([]byte{0xc5}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)

	seedAddressOutput(t, raw, db, addr, fill32(0x51), 5, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("live"), Amount: 4}},
		nil)
	seedAddressOutput(t, raw, db, addr, fill32(0x52), 5, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte{}, Amount: 9}}, nil)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: fill32(0x98), Slot: 7, Valid: true,
	})
	seedAddressOutput(t, raw, db, addr, fill32(0x53), 5, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("gone"), Amount: 2}},
		fill32(0x98))

	info, err := adapter.Asset(context.Background(), policyHex, []byte("live"))
	require.NoError(t, err)
	require.Equal(t, "4", info.Quantity)

	info, err = adapter.Asset(context.Background(), policyHex, []byte{})
	require.NoError(t, err)
	require.Equal(t, "9", info.Quantity, "the empty name is a real asset")

	info, err = adapter.Asset(context.Background(), policyHex, []byte("gone"))
	require.NoError(t, err)
	require.Equal(t, "0", info.Quantity)

	_, err = adapter.Asset(context.Background(), policyHex, []byte("never"))
	require.ErrorIs(t, err, ErrAssetNotFound)

	// The policy has holdings but no recorded mint, so it exists: its
	// listing is empty rather than a 404 while its assets are served above.
	items, total, err := adapter.AssetsByPolicy(
		context.Background(), policyHex,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, items)
}

// TestNodeAdapterAssetQuantityPast64Bits covers an asset minted six times at
// the int64 mint bound and held in full: its detail, policy listing and holder
// page all report the exact supply, which passes 64 bits.
func TestNodeAdapterAssetQuantityPast64Bits(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xc7, 0)
	policy := bytes.Repeat([]byte{0xc8}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	const name = "LP"
	const maxMint = "9223372036854775807"
	const supply = "55340232221128654842"
	for i := range 6 {
		seedMintBurn(t, raw, fill32(byte(0x60+i)), policy, name,
			uint64(1+i), maxMint)
		seedAddressOutput(t, raw, db, addr, fill32(byte(0x70+i)),
			uint64(1+i), 1_000_000,
			[]models.Asset{{
				PolicyId: policy, Name: []byte(name), Amount: 1<<63 - 1,
			}}, nil)
	}
	ctx := context.Background()

	info, err := adapter.Asset(ctx, policyHex, []byte(name))
	require.NoError(t, err)
	require.Equal(t, supply, info.Quantity)

	items, total, err := adapter.AssetsByPolicy(ctx, policyHex,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc})
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Equal(t, []AssetListItemInfo{
		{Asset: assetUnit(policy, name), Quantity: supply},
	}, items)

	holders, total, err := adapter.AssetAddresses(ctx, policyHex,
		[]byte(name),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc})
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, holders, 1)
	require.Equal(t, supply, holders[0].Quantity)
}

// TestNodeAdapterAssetIdentityWithoutHoldingsIs404 removes every holding of an
// asset while its identity row stays, as pruning the last holding UTxO does,
// and requires the asset to read as absent rather than as an asset with zero
// quantity.
func TestNodeAdapterAssetIdentityWithoutHoldingsIs404(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xc6, 0)
	policy := bytes.Repeat([]byte{0xc7}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	seedAddressOutput(t, raw, db, addr, fill32(0x61), 5, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("pruned"), Amount: 4}},
		nil)
	_, err := adapter.Asset(context.Background(), policyHex, []byte("pruned"))
	require.NoError(t, err)

	_, err = raw.Exec(`DELETE FROM asset_holding`)
	require.NoError(t, err)
	var identities int
	require.NoError(t, raw.QueryRow(
		`SELECT COUNT(*) FROM asset_identity`,
	).Scan(&identities))
	require.Equal(t, 1, identities)

	_, err = adapter.Asset(context.Background(), policyHex, []byte("pruned"))
	require.ErrorIs(t, err, ErrAssetNotFound)
	_, _, err = adapter.AssetHistory(
		context.Background(), policyHex, []byte("pruned"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
	// An identity row alone does not make the policy known either.
	_, _, err = adapter.AssetsByPolicy(
		context.Background(), policyHex,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

// TestNodeAdapterAssetAddressesBurnedAssetIsEmpty requires an asset whose
// supply was fully burned to list no holders rather than read as unknown, the
// same distinction the UTxO and history listings make.
func TestNodeAdapterAssetAddressesBurnedAssetIsEmpty(t *testing.T) {
	t.Parallel()
	adapter, raw, _ := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xc8}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	seedMintBurn(t, raw, fill32(0x71), policy, "burned", 1, "3")
	seedMintBurn(t, raw, fill32(0x72), policy, "burned", 2, "-3")
	params := PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc}

	holders, total, err := adapter.AssetAddresses(
		context.Background(), policyHex, []byte("burned"), params,
	)
	require.NoError(t, err)
	require.Equal(t, 0, total)
	require.NotNil(t, holders)
	require.Empty(t, holders)

	_, _, err = adapter.AssetAddresses(
		context.Background(), policyHex, []byte("never"), params,
	)
	require.ErrorIs(t, err, ErrAssetNotFound)
}

// A rollback committed after the asset UTxO page is read must not blank the
// block hash of its rows: the hash belongs to the snapshot the page came from.
func TestNodeAdapterAssetUTXOsBlockHashSurvivesRollback(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newSlotTimeDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0xe1}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	addr, _, _ := testKeyAddress(t, 0xe2, 0)
	tx := seedAssetTransaction(t, raw, adapter, fill32(0x01), 1, 10, 0)
	insertAdapterUtxo(t, raw, &models.Utxo{
		TransactionID: &tx.ID,
		TxId:          tx.Hash,
		OutputIdx:     0,
		PaymentKey:    addr.PaymentKeyHash().Bytes(),
		AddedSlot:     tx.Slot,
		Amount:        types.Uint64(1_000_000),
		Assets: []models.Asset{
			{PolicyId: policy, Name: []byte("T"), Amount: 3},
		},
	})
	storePointerOutputCbor(t, db, tx.Hash, 0, addr, 1_000_000)

	adapter.afterAssetUTXOPage = func() {
		_, err := raw.Exec(
			`DELETE FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
			tx.Hash,
		)
		require.NoError(t, err)
		_, err = raw.Exec(
			`DELETE FROM "transaction" WHERE hash = ?`, tx.Hash,
		)
		require.NoError(t, err)
	}
	rows, total, err := adapter.AssetUTXOs(
		context.Background(), policyHex, []byte("T"),
		TransactionRangeParams{Pagination: PaginationParams{
			Count: 10, Page: 1, Order: PaginationOrderAsc,
		}},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(
		t, hex.EncodeToString(tx.BlockHash), rows[0].Block,
		"block hash must come from the snapshot the page was read in",
	)
}
