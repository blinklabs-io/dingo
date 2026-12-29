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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/btcsuite/btcd/btcutil/bech32"
	"github.com/stretchr/testify/require"
)

func testKeyAddress(
	t *testing.T,
	paymentByte byte,
	stakeByte byte,
) (lcommon.Address, []byte, []byte) {
	t.Helper()
	payment := bytes.Repeat([]byte{paymentByte}, lcommon.AddressHashSize)
	var staking []byte
	addrType := uint8(lcommon.AddressTypeKeyNone)
	if stakeByte != 0 {
		staking = bytes.Repeat([]byte{stakeByte}, lcommon.AddressHashSize)
		addrType = lcommon.AddressTypeKeyKey
	}
	addr, err := lcommon.NewAddressFromParts(
		addrType,
		lcommon.AddressNetworkTestnet,
		payment,
		staking,
	)
	require.NoError(t, err)
	return addr, payment, staking
}

// seedUtxoAddress stores the rendered address of a transaction's first output
// as an API-mode writer does: once in the address dictionary, named by id from
// the output's utxo_address row, which carries the output's page position as
// the writers store it.
func seedUtxoAddress(t *testing.T, raw *sql.DB, txID uint, address []byte) {
	t.Helper()
	_, err := raw.Exec(
		`INSERT INTO address (address) VALUES (?)
ON CONFLICT (address) DO NOTHING`, address,
	)
	require.NoError(t, err)
	_, err = raw.Exec(
		`INSERT INTO utxo_address
    (utxo_id, address_id, tx_id, output_idx, slot, block_index)
SELECT u.id, a.id, u.tx_id, u.output_idx,
    COALESCE(ap.slot, u.added_slot), COALESCE(ap.block_index, 0)
FROM utxo u
JOIN address a ON a.address = ?
LEFT JOIN applied_transaction ap ON ap.tx_id = u.tx_id
WHERE u.tx_id = ? AND u.output_idx = 0`,
		address, txID,
	)
	require.NoError(t, err)
}

// seedAddressOutput stores one output of a transaction, its output CBOR, and
// optionally marks it spent by another transaction.
func seedAddressOutput(
	t *testing.T,
	raw *sql.DB,
	db *database.Database,
	addr lcommon.Address,
	txHash []byte,
	slot uint64,
	amount uint64,
	assets []models.Asset,
	spentBy []byte,
) *models.Transaction {
	t.Helper()
	credentialTag, _ := models.StakeCredentialTagFromAddress(addr)
	tx := &models.Transaction{
		Hash:  txHash,
		Slot:  slot,
		Valid: true,
		Outputs: []models.Utxo{{
			TxId:          txHash,
			OutputIdx:     0,
			PaymentKey:    addr.PaymentKeyHash().Bytes(),
			PaymentScript: models.PaymentScriptFromAddress(addr),
			StakingKey:    stakingKeyOf(addr),
			CredentialTag: credentialTag,
			AddedSlot:     slot,
			Amount:        types.Uint64(amount),
			Assets:        assets,
		}},
	}
	insertAdapterTransaction(t, raw, tx)
	storePointerOutputCbor(t, db, txHash, 0, addr, amount)
	seedUtxoAddress(t, raw, tx.ID, []byte(addr.String()))
	if spentBy != nil {
		_, err := raw.Exec(
			`INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot) SELECT id, (SELECT id FROM "transaction" WHERE hash = ?), ? FROM utxo WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`,
			spentBy,
			slot+1,
			txHash,
		)
		require.NoError(t, err)
	}
	return tx
}

func stakingKeyOf(addr lcommon.Address) []byte {
	if addr.StakeKeyHash() == lcommon.NewBlake2b224(nil) {
		return nil
	}
	return addr.StakeKeyHash().Bytes()
}

func linkAddressTransaction(
	t *testing.T,
	raw *sql.DB,
	addr lcommon.Address,
	transactionID uint,
	slot uint64,
) {
	t.Helper()
	_, err := raw.Exec(`
INSERT INTO address_transaction (
    payment_key_id, payment_script, staking_key_id, credential_tag,
    transaction_id, slot, tx_index
) VALUES (?, ?, ?, 0, ?, ?, 0)`,
		testutil.CredentialID(t, raw, addr.PaymentKeyHash().Bytes()),
		models.PaymentScriptFromAddress(addr),
		testutil.CredentialID(t, raw, stakingKeyOf(addr)), transactionID, slot,
	)
	require.NoError(t, err)
}

func TestNodeAdapterAddressAssetUTXOs(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0x71, 0)
	policy := bytes.Repeat([]byte{0x72}, lcommon.AddressHashSize)
	other := bytes.Repeat([]byte{0x73}, lcommon.AddressHashSize)

	seedAddressOutput(t, raw, db, addr, fill32(0x01), 1, 2_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("A"), Amount: 5}}, nil)
	seedAddressOutput(t, raw, db, addr, fill32(0x02), 2, 3_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("B"), Amount: 6}}, nil)
	seedAddressOutput(t, raw, db, addr, fill32(0x03), 3, 4_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("A"), Amount: 7}}, nil)
	seedAddressOutput(t, raw, db, addr, fill32(0x04), 4, 5_000_000, nil, nil)
	// A spent holding of the asset is not a current UTxO.
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: fill32(0x99), Slot: 6, Valid: true,
	})
	seedAddressOutput(t, raw, db, addr, fill32(0x05), 5, 6_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("A"), Amount: 9}},
		fill32(0x99))
	// Another address holding the same asset is not this address's UTxO.
	otherAddr, _, _ := testKeyAddress(t, 0x74, 0)
	seedAddressOutput(t, raw, db, otherAddr, fill32(0x06), 6, 1_000_000,
		[]models.Asset{{PolicyId: policy, Name: []byte("A"), Amount: 1}}, nil)
	_ = other

	ctx := context.Background()
	rows, total, err := adapter.AddressAssetUTXOs(
		ctx, addr.String(), hex.EncodeToString(policy), []byte("A"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, rows, 2)
	require.Equal(t, hex.EncodeToString(fill32(0x01)), rows[0].TxHash)
	require.Equal(t, hex.EncodeToString(fill32(0x03)), rows[1].TxHash)
	require.Equal(t, addr.String(), rows[0].Address)
	unit := hex.EncodeToString(policy) + hex.EncodeToString([]byte("A"))
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "2000000"},
		{Unit: unit, Quantity: "5"},
	}, rows[0].Amount)

	rows, total, err = adapter.AddressAssetUTXOs(
		ctx, addr.String(), hex.EncodeToString(policy), []byte("A"),
		PaginationParams{Count: 1, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(fill32(0x03)), rows[0].TxHash)

	// An asset that exists but is not held here lists nothing; one never
	// minted is not found, as Blockfrost reports it.
	rows, total, err = adapter.AddressAssetUTXOs(
		ctx, otherAddr.String(), hex.EncodeToString(policy), []byte("B"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, rows)
	_, _, err = adapter.AddressAssetUTXOs(
		ctx, addr.String(), hex.EncodeToString(policy), []byte("missing"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrAssetNotFound)

	// "lovelace" selects the outputs holding no native asset.
	rows, total, err = adapter.AddressAssetUTXOs(
		ctx, addr.String(), lovelaceUnit, nil,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.Equal(t, hex.EncodeToString(fill32(0x04)), rows[0].TxHash)

	_, _, err = adapter.AddressAssetUTXOs(
		ctx, "not-an-address", hex.EncodeToString(policy), []byte("A"),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
}

func paymentCredBech32(t *testing.T, payment []byte) string {
	t.Helper()
	data, err := bech32.ConvertBits(payment, 8, 5, true)
	require.NoError(t, err)
	cred, err := bech32.Encode("addr_vkh", data)
	require.NoError(t, err)
	return cred
}

// A bare payment credential lists the UTxOs of every address form carrying
// it, each under its own address, as Blockfrost's paymentCred does.
func TestNodeAdapterAddressUTXOsByPaymentCredential(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	enterprise, payment, _ := testKeyAddress(t, 0x41, 0)
	base, _, _ := testKeyAddress(t, 0x41, 0x42)
	unrelated, _, _ := testKeyAddress(t, 0x43, 0)
	seedAddressOutput(
		t, raw, db, enterprise, fill32(0x51), 1, 1_000_000, nil, nil,
	)
	seedAddressOutput(
		t, raw, db, base, fill32(0x52), 2, 2_000_000, nil, nil,
	)
	seedAddressOutput(
		t, raw, db, unrelated, fill32(0x53), 3, 3_000_000, nil, nil,
	)

	rows, total, err := adapter.AddressUTXOs(
		context.Background(),
		paymentCredBech32(t, payment),
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, rows, 2)
	require.Equal(t, enterprise.String(), rows[0].Address)
	require.Equal(t, base.String(), rows[1].Address)
}

// Blockfrost answers 404 for an address no output ever paid, but an empty
// list for one whose outputs are all spent.
func TestNodeAdapterAddressUTXOsUnseenAddress(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	spent, spentPayment, _ := testKeyAddress(t, 0x61, 0)
	unseen, unseenPayment, _ := testKeyAddress(t, 0x62, 0)
	insertAdapterTransaction(t, raw, &models.Transaction{
		Hash: fill32(0x98), Slot: 5, Valid: true,
	})
	seedAddressOutput(t, raw, db, spent, fill32(0x63), 1, 1_000_000, nil,
		fill32(0x98))
	page := PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc}
	ctx := context.Background()

	for _, address := range []string{
		spent.String(), paymentCredBech32(t, spentPayment),
	} {
		rows, _, err := adapter.AddressUTXOs(ctx, address, page)
		require.NoError(t, err, address)
		require.Empty(t, rows, address)
	}
	for _, address := range []string{
		unseen.String(), paymentCredBech32(t, unseenPayment),
	} {
		_, _, err := adapter.AddressUTXOs(ctx, address, page)
		require.ErrorIs(t, err, ErrAddressNotFound, address)
		_, _, err = adapter.AddressAssetUTXOs(
			ctx, address, lovelaceUnit, nil, page,
		)
		require.ErrorIs(t, err, ErrAddressNotFound, address)
	}
}

func TestNodeAdapterAddressTotal(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, payment, _ := testKeyAddress(t, 0x81, 0)
	policy := bytes.Repeat([]byte{0x82}, lcommon.AddressHashSize)
	asset := []models.Asset{{PolicyId: policy, Name: []byte("T"), Amount: 2}}
	assetUnit := hex.EncodeToString(policy) + hex.EncodeToString([]byte("T"))

	// tx1 pays 10 ADA and 2 T and is spent by tx3; tx2 pays 5 ADA and is live.
	tx3 := &models.Transaction{Hash: fill32(0x13), Slot: 9, Valid: true}
	insertAdapterTransaction(t, raw, tx3)
	tx1 := seedAddressOutput(t, raw, db, addr, fill32(0x11), 10, 10_000_000,
		asset, fill32(0x13))
	tx2 := seedAddressOutput(t, raw, db, addr, fill32(0x12), 11, 5_000_000,
		nil, nil)
	linkAddressTransaction(t, raw, addr, tx1.ID, 10)
	linkAddressTransaction(t, raw, addr, tx2.ID, 11)
	linkAddressTransaction(t, raw, addr, tx3.ID, 12)

	// An output at a different address form sharing the payment credential
	// belongs to the credential, not to the exact address.
	sibling, _, _ := testKeyAddress(t, 0x81, 0x83)
	seedAddressOutput(
		t,
		raw,
		db,
		sibling,
		fill32(0x14),
		13,
		7_000_000,
		nil,
		nil,
	)

	got, err := adapter.AddressTotal(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, addr.String(), got.Address)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "15000000"},
		{Unit: assetUnit, Quantity: "2"},
	}, got.ReceivedSum)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "10000000"},
		{Unit: assetUnit, Quantity: "2"},
	}, got.SentSum)
	require.Equal(t, 3, got.TxCount)

	// The bare payment credential form aggregates every address form.
	hrp := "addr_vkh"
	conv, err := bech32.ConvertBits(payment, 8, 5, true)
	require.NoError(t, err)
	cred, err := bech32.Encode(hrp, conv)
	require.NoError(t, err)
	got, err = adapter.AddressTotal(context.Background(), cred)
	require.NoError(t, err)
	require.Equal(t, "22000000", got.ReceivedSum[0].Quantity)
	require.Equal(t, "10000000", got.SentSum[0].Quantity)
}

func TestNodeAdapterAddressTotalUnknownAddress(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0x91, 0)
	_, err := adapter.AddressTotal(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressNotFound)
	_, err = adapter.AddressTotal(context.Background(), "nonsense")
	require.ErrorIs(t, err, ErrInvalidAddress)
}

func TestNodeAdapterAddressExtended(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xa1, 0xa2)
	policy := bytes.Repeat([]byte{0xa3}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	nft := []byte("nft")
	coin := []byte("coin")
	plain := []byte("plain")

	// The NFT's mint transaction carries CIP-25 metadata.
	metadata, err := cbor.Encode(map[uint64]any{
		721: map[string]any{
			policyHex: map[string]any{"nft": map[string]any{"name": "NFT"}},
		},
	})
	require.NoError(t, err)
	mint := &models.Transaction{
		Hash: fill32(0x21), Slot: 5, Valid: true, Metadata: metadata,
	}
	insertAdapterTransaction(t, raw, mint)
	insertCIP25LabelRow(t, raw, mint)
	testutil.InsertAssetMintBurn(t, raw, mint.Hash, policy, nft, 5, 0, "1")

	_, err = db.Metadata().UpsertTokenRegistryEntries(
		t.Context(),
		[]models.TokenRegistryEntry{{
			Subject:  tokenRegistrySubjectFor(policyHex, coin),
			Name:     "coin",
			Decimals: new(8),
		}},
		time.Now(),
		nil,
	)
	require.NoError(t, err)

	seedAddressOutput(
		t,
		raw,
		db,
		addr,
		fill32(0x22),
		6,
		3_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: nft, Amount: 1},
			{PolicyId: policy, Name: coin, Amount: 100},
			{PolicyId: policy, Name: plain, Amount: 4},
		},
		nil,
	)

	got, err := adapter.AddressExtended(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, addr.String(), got.Address)
	require.Equal(t, "shelley", got.Type)
	require.NotNil(t, got.StakeAddress)
	require.False(t, got.Script)
	byUnit := map[string]AddressExtendedAmountInfo{}
	for _, amount := range got.Amount {
		byUnit[amount.Unit] = amount
	}
	require.Len(t, byUnit, 4)
	lovelace := byUnit["lovelace"]
	require.Equal(t, "3000000", lovelace.Quantity)
	require.NotNil(t, lovelace.Decimals)
	require.Equal(t, 6, *lovelace.Decimals)
	require.False(t, lovelace.HasNFTOnchainMetadata)

	nftAmount := byUnit[policyHex+hex.EncodeToString(nft)]
	require.True(t, nftAmount.HasNFTOnchainMetadata)
	require.Nil(t, nftAmount.Decimals)
	coinAmount := byUnit[policyHex+hex.EncodeToString(coin)]
	require.False(t, coinAmount.HasNFTOnchainMetadata)
	require.NotNil(t, coinAmount.Decimals)
	require.Equal(t, 8, *coinAmount.Decimals)
	plainAmount := byUnit[policyHex+hex.EncodeToString(plain)]
	require.False(t, plainAmount.HasNFTOnchainMetadata)
	require.Nil(t, plainAmount.Decimals)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = adapter.AddressExtended(cancelled, addr.String())
	require.ErrorIs(t, err, context.Canceled)
}

// Key and script hashes share one namespace, so a bare credential counts only
// the outputs locked by the kind of credential it names.
func TestNodeAdapterAddressTotalSeparatesKeyAndScriptCredentials(
	t *testing.T,
) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	keyAddr, payment, _ := testKeyAddress(t, 0x85, 0)
	scriptAddr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeScriptNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	keyTx := seedAddressOutput(t, raw, db, keyAddr, fill32(0x31), 10,
		2_000_000, nil, nil)
	scriptTx := seedAddressOutput(t, raw, db, scriptAddr, fill32(0x32), 11,
		9_000_000, nil, nil)
	linkAddressTransaction(t, raw, keyAddr, keyTx.ID, 10)
	linkAddressTransaction(t, raw, scriptAddr, scriptTx.ID, 11)

	conv, err := bech32.ConvertBits(payment, 8, 5, true)
	require.NoError(t, err)
	for _, tc := range []struct {
		hrp  string
		want string
	}{
		{"addr_vkh", "2000000"},
		{"script", "9000000"},
	} {
		cred, err := bech32.Encode(tc.hrp, conv)
		require.NoError(t, err)
		got, err := adapter.AddressTotal(context.Background(), cred)
		require.NoError(t, err, tc.hrp)
		require.Equal(t, tc.want, got.ReceivedSum[0].Quantity, tc.hrp)
		require.Equal(t, 1, got.TxCount, tc.hrp)
	}

	// A hash used only as a key credential has no script history, so its
	// spent-out key transactions do not make the script form resolve.
	spentKeyAddr, spentPayment, _ := testKeyAddress(t, 0x87, 0)
	spender := &models.Transaction{Hash: fill32(0x34), Slot: 13, Valid: true}
	insertAdapterTransaction(t, raw, spender)
	spentTx := seedAddressOutput(t, raw, db, spentKeyAddr, fill32(0x33), 12,
		3_000_000, nil, fill32(0x34))
	linkAddressTransaction(t, raw, spentKeyAddr, spentTx.ID, 12)
	linkAddressTransaction(t, raw, spentKeyAddr, spender.ID, 13)
	conv, err = bech32.ConvertBits(spentPayment, 8, 5, true)
	require.NoError(t, err)
	keyCred, err := bech32.Encode("addr_vkh", conv)
	require.NoError(t, err)
	got, err := adapter.AddressTotal(context.Background(), keyCred)
	require.NoError(t, err)
	require.Equal(t, 2, got.TxCount)
	scriptCred, err := bech32.Encode("script", conv)
	require.NoError(t, err)
	_, err = adapter.AddressTotal(context.Background(), scriptCred)
	require.ErrorIs(t, err, ErrAddressNotFound)
	_, err = adapter.Address(context.Background(), scriptCred)
	require.ErrorIs(t, err, ErrAddressNotFound)
}

// Every UTxO listing matches the exact address, so a foreign-network address
// is rejected rather than listing nothing.
func TestNodeAdapterAddressUTXOsRejectForeignNetwork(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	mainnet, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		bytes.Repeat([]byte{0x86}, lcommon.AddressHashSize),
		nil,
	)
	require.NoError(t, err)
	page := PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc}
	_, _, err = adapter.AddressUTXOs(
		context.Background(), mainnet.String(), page,
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
	_, _, err = adapter.AddressAssetUTXOs(
		context.Background(),
		mainnet.String(),
		hex.EncodeToString(bytes.Repeat([]byte{0x87}, lcommon.AddressHashSize)),
		[]byte("A"),
		page,
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
}

// Transaction history matches the exact address, so a foreign-network address
// is rejected rather than listing nothing.
func TestNodeAdapterAddressTransactionsRejectForeignNetwork(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	payment := bytes.Repeat([]byte{0x86}, lcommon.AddressHashSize)
	params := TransactionRangeParams{
		Pagination: PaginationParams{
			Count: 10, Page: 1, Order: PaginationOrderAsc,
		},
	}
	testnet, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkTestnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	// The testnet address is accepted and, never seen, is not found.
	_, _, err = adapter.AddressTransactions(
		context.Background(), testnet.String(), params,
	)
	require.ErrorIs(t, err, ErrAddressNotFound)

	mainnet, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyNone,
		lcommon.AddressNetworkMainnet,
		payment,
		nil,
	)
	require.NoError(t, err)
	_, _, err = adapter.AddressTransactions(
		context.Background(), mainnet.String(), params,
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
}

// Transaction history parses addresses as the other address routes do: a
// stake address has no payment part and is rejected, as Blockfrost does,
// rather than listing nothing.
func TestNodeAdapterAddressTransactionsRejectStakeAddress(t *testing.T) {
	t.Parallel()
	adapter, _, _ := newDBBackedAdapter(t)
	stake, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey,
		lcommon.AddressNetworkTestnet,
		nil,
		bytes.Repeat([]byte{0x87}, lcommon.AddressHashSize),
	)
	require.NoError(t, err)
	_, _, err = adapter.AddressTransactions(
		context.Background(), stake.String(), TransactionRangeParams{
			Pagination: PaginationParams{
				Count: 10, Page: 1, Order: PaginationOrderAsc,
			},
		},
	)
	require.ErrorIs(t, err, ErrInvalidAddress)
}

func seedSummaryOutputs(
	t *testing.T,
	adapter *NodeAdapter,
	raw *sql.DB,
	db *database.Database,
	addr lcommon.Address,
	count int,
	assets func(i int) []models.Asset,
) {
	t.Helper()
	for i := range count {
		var held []models.Asset
		if assets != nil {
			held = assets(i)
		}
		seedAddressOutput(
			t, raw, db, addr, fill32(byte(0x40+i)), uint64(10+i),
			2_000_000, held, nil,
		)
	}
	require.NotNil(t, adapter)
}

func TestNodeAdapterAddressStopsOnCancelledContext(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xb1, 0xb2)
	seedSummaryOutputs(t, adapter, raw, db, addr, 2, nil)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := adapter.Address(cancelled, addr.String())
	require.ErrorIs(t, err, context.Canceled)

	info, err := adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, "4000000", info.Amount[0].Quantity)
}

// Batching must preserve exact totals and (policy ID, name) order. A full
// address excludes sibling addresses, while addr_vkh includes all addresses
// that share its payment credential.
func TestNodeAdapterAddressBatchedBalanceIsExact(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xb3, 0xb4)
	policy := bytes.Repeat([]byte{0xb5}, lcommon.AddressHashSize)
	big := models.Asset{PolicyId: policy, Name: []byte("b"), Amount: 1 << 63}
	small := models.Asset{PolicyId: policy, Name: []byte("a"), Amount: 3}
	seedSummaryOutputs(
		t, adapter, raw, db, addr, 5,
		func(i int) []models.Asset {
			if i < 2 {
				return []models.Asset{big, small}
			}
			return nil
		},
	)
	sibling, _, _ := testKeyAddress(t, 0xb3, 0xb6)
	seedAddressOutput(
		t, raw, db, sibling, fill32(0x7f), 30, 9_000_000, nil, nil,
	)

	want, err := adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
	adapter.summaryLimits = addressSummaryLimits{batch: 2}
	got, err := adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, want, got)

	policyHex := hex.EncodeToString(policy)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "10000000"},
		{Unit: policyHex + hex.EncodeToString([]byte("a")), Quantity: "6"},
		{
			Unit:     policyHex + hex.EncodeToString([]byte("b")),
			Quantity: "18446744073709551616",
		},
	}, got.Amount)

	cred := testBech32(t, "addr_vkh", addr.PaymentKeyHash().Bytes())
	byCred, err := adapter.Address(t.Context(), cred)
	require.NoError(t, err)
	require.Equal(t, "19000000", byCred.Amount[0].Quantity)
	require.Equal(t, got.Amount[1:], byCred.Amount[1:])
}

func TestNodeAdapterAddressReadBudget(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xb7, 0xb8)
	policy := bytes.Repeat([]byte{0xb9}, lcommon.AddressHashSize)
	seedSummaryOutputs(
		t, adapter, raw, db, addr, 4,
		func(i int) []models.Asset {
			return []models.Asset{{
				PolicyId: policy, Name: []byte{byte(i)}, Amount: 1,
			}}
		},
	)

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxUtxos: 3}
	_, err := adapter.Address(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)
	_, err = adapter.AddressExtended(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxUtxos: 4}
	_, err = adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)

	adapter.summaryLimits = addressSummaryLimits{maxAssets: 3}
	_, err = adapter.Address(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)
	adapter.summaryLimits = addressSummaryLimits{maxAssets: 4}
	_, err = adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
}

func TestNodeAdapterAddressExtendedCapsEnrichment(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xc1, 0xc2)
	policy := bytes.Repeat([]byte{0xc3}, lcommon.AddressHashSize)
	seedAddressOutput(
		t, raw, db, addr, fill32(0x51), 6, 3_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: []byte("a"), Amount: 1},
			{PolicyId: policy, Name: []byte("b"), Amount: 1},
			{PolicyId: policy, Name: []byte("c"), Amount: 1},
		},
		nil,
	)

	adapter.summaryLimits = addressSummaryLimits{maxEnrichedAssets: 2}
	_, err := adapter.AddressExtended(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	// The base summary has no per-asset enrichment to cap.
	_, err = adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)

	adapter.summaryLimits = addressSummaryLimits{maxEnrichedAssets: 3}
	got, err := adapter.AddressExtended(context.Background(), addr.String())
	require.NoError(t, err)
	require.Len(t, got.Amount, 4)
}

// markAddressIndexIncomplete leaves the fixture reading legacy outputs
// whose rendered address has not been backfilled.
func markAddressIndexIncomplete(t *testing.T, db *database.Database) {
	t.Helper()
	require.NoError(t, db.SetSyncState(
		"dingo:utxo-addresses:backfilled", "false", nil,
	))
}

// seedSiblingOutputs stores count live outputs at sibling, each with its
// output CBOR, at slots 1..count.
func seedSiblingOutputs(
	t *testing.T,
	raw *sql.DB,
	db *database.Database,
	sibling lcommon.Address,
	count int,
) {
	t.Helper()
	markAddressIndexIncomplete(t, db)
	siblingCbor, err := cbor.Encode(&shelley.ShelleyTransactionOutput{
		OutputAddress: sibling,
		OutputAmount:  1_000_000,
	})
	require.NoError(t, err)
	tx, err := raw.Begin()
	require.NoError(t, err)
	txIDs := testutil.NewTransactionIDs(t, tx)
	stmt, err := tx.Prepare(`
INSERT INTO utxo (tx_id, payment_key_id, staking_key_id, credential_tag,
    added_slot, amount, output_idx, payment_script)
VALUES (?, ?, ?, 0, ?, '1000000', 0, ?)`)
	require.NoError(t, err)
	ids := make([][]byte, count)
	for i := range count {
		id := make([]byte, 32)
		binary.BigEndian.PutUint64(id, uint64(i)+1)
		id[31] = 0xee
		ids[i] = id
		_, err = stmt.Exec(
			txIDs.ID(id),
			testutil.CredentialID(t, tx, sibling.PaymentKeyHash().Bytes()),
			testutil.CredentialID(t, tx, stakingKeyOf(sibling)),
			uint64(i)+1,
			models.PaymentScriptFromAddress(sibling),
		)
		require.NoError(t, err)
	}
	require.NoError(t, stmt.Close())
	testutil.StampUtxoCreatedPositions(t, tx)
	require.NoError(t, tx.Commit())
	for start := 0; start < count; start += 1000 {
		chunk := ids[start:min(start+1000, count)]
		require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
			for _, id := range chunk {
				if err := db.Blob().SetUtxo(
					txn.Blob(), id, 0, siblingCbor,
				); err != nil {
					return err
				}
			}
			return nil
		}))
	}
}

// An enterprise address shares its coarse credential match with every base
// address of the same payment credential. Sibling outputs ahead of the
// address's own outputs must not exhaust the database's per-call candidate
// cap and fail the summary.
func TestNodeAdapterAddressSkipsManySiblingForms(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xd1, 0)
	sibling, _, _ := testKeyAddress(t, 0xd1, 0xd3)
	seedSiblingOutputs(t, raw, db, sibling, 10_050)
	seedAddressOutput(
		t, raw, db, addr, fill32(0xd7), 20_000, 2_000_000, nil, nil,
	)
	seedAddressOutput(
		t, raw, db, addr, fill32(0xd8), 20_001, 3_000_000, nil, nil,
	)

	info, err := adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "5000000"},
	}, info.Amount)
}

// The read budget counts every output the summary reads and decodes,
// including sibling forms the exact comparison then discards.
func TestNodeAdapterAddressBudgetCountsSiblingCandidates(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xd4, 0)
	sibling, _, _ := testKeyAddress(t, 0xd4, 0xd5)
	seedSiblingOutputs(t, raw, db, sibling, 5)
	seedAddressOutput(
		t, raw, db, addr, fill32(0xd6), 100, 2_000_000, nil, nil,
	)

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxUtxos: 5}
	_, err := adapter.Address(context.Background(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxUtxos: 6}
	info, err := adapter.Address(context.Background(), addr.String())
	require.NoError(t, err)
	require.Equal(t, "2000000", info.Amount[0].Quantity)
}

func TestNodeAdapterAddressUsesCompleteExactIndex(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xd4, 0)
	sibling, _, _ := testKeyAddress(t, 0xd4, 0xd5)
	seedSummaryOutputs(t, adapter, raw, db, sibling, 5, nil)
	indexedWithoutBlob := fill32(0xd6)
	seedAddressOutput(
		t, raw, db, addr, indexedWithoutBlob, 100, 2_000_000, nil, nil,
	)
	seedAddressOutput(
		t, raw, db, addr, fill32(0xd7), 101, 3_000_000, nil, nil,
	)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().DeleteUtxo(txn.Blob(), indexedWithoutBlob, 0)
	}))
	adapter.summaryLimits = addressSummaryLimits{batch: 1, maxUtxos: 2}

	got, err := adapter.Address(t.Context(), addr.String())
	require.NoError(t, err)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "5000000"},
	}, got.Amount)

	adapter.summaryLimits = addressSummaryLimits{batch: 1, maxUtxos: 1}
	_, err = adapter.Address(t.Context(), addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)
}

// A bare payment credential aggregates in SQL, and its distinct asset count
// is held to the same budget as a full address.
func TestNodeAdapterAddressPaymentCredAssetBudget(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, payment, _ := testKeyAddress(t, 0xe1, 0xe2)
	policy := bytes.Repeat([]byte{0xe3}, lcommon.AddressHashSize)
	seedAddressOutput(
		t, raw, db, addr, fill32(0x61), 7, 2_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: []byte("b"), Amount: 2},
			{PolicyId: policy, Name: []byte("a"), Amount: 1},
			{PolicyId: policy, Name: []byte("c"), Amount: 3},
		},
		nil,
	)
	credID, err := bech32EncodeData("addr_vkh", payment)
	require.NoError(t, err)

	adapter.summaryLimits = addressSummaryLimits{maxAssets: 2}
	_, err = adapter.Address(context.Background(), credID)
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	adapter.summaryLimits = addressSummaryLimits{maxAssets: 3}
	info, err := adapter.Address(context.Background(), credID)
	require.NoError(t, err)
	policyHex := hex.EncodeToString(policy)
	require.Equal(t, []AddressAmountInfo{
		{Unit: "lovelace", Quantity: "2000000"},
		{Unit: policyHex + hex.EncodeToString([]byte("a")), Quantity: "1"},
		{Unit: policyHex + hex.EncodeToString([]byte("b")), Quantity: "2"},
		{Unit: policyHex + hex.EncodeToString([]byte("c")), Quantity: "3"},
	}, info.Amount)
}

// A bare payment credential's read is held to the output budget too.
func TestNodeAdapterAddressPaymentCredUtxoBudget(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, payment, _ := testKeyAddress(t, 0xe4, 0)
	seedSummaryOutputs(t, adapter, raw, db, addr, 3, nil)
	credID, err := bech32EncodeData("addr_vkh", payment)
	require.NoError(t, err)

	adapter.summaryLimits = addressSummaryLimits{maxUtxos: 2}
	_, err = adapter.Address(context.Background(), credID)
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)
	_, err = adapter.AddressExtended(context.Background(), credID)
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	adapter.summaryLimits = addressSummaryLimits{maxUtxos: 3}
	info, err := adapter.Address(context.Background(), credID)
	require.NoError(t, err)
	require.Equal(t, "6000000", info.Amount[0].Quantity)
}

func TestNodeAdapterAddressTotalReadBudget(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xd1, 0xd2)
	policy := bytes.Repeat([]byte{0xd3}, lcommon.AddressHashSize)
	insertAdapterTransaction(
		t, raw, &models.Transaction{Hash: fill32(0x7e), Slot: 9, Valid: true},
	)
	// Four outputs, two of them spent, each holding its own asset.
	for i := range 4 {
		var spentBy []byte
		if i < 2 {
			spentBy = fill32(0x7e)
		}
		seedAddressOutput(
			t, raw, db, addr, fill32(byte(0x60+i)), uint64(10+i), 2_000_000,
			[]models.Asset{{
				PolicyId: policy, Name: []byte{byte(i)}, Amount: 1,
			}},
			spentBy,
		)
	}
	ctx := context.Background()

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxTotalOutputs: 3}
	_, err := adapter.AddressTotal(ctx, addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)

	adapter.summaryLimits = addressSummaryLimits{batch: 2, maxTotalOutputs: 4}
	got, err := adapter.AddressTotal(ctx, addr.String())
	require.NoError(t, err)
	require.Equal(t, "8000000", got.ReceivedSum[0].Quantity)
	require.Equal(t, "4000000", got.SentSum[0].Quantity)

	adapter.summaryLimits = addressSummaryLimits{maxAssets: 3}
	_, err = adapter.AddressTotal(ctx, addr.String())
	require.ErrorIs(t, err, ErrAddressSummaryTooLarge)
	adapter.summaryLimits = addressSummaryLimits{maxAssets: 4}
	_, err = adapter.AddressTotal(ctx, addr.String())
	require.NoError(t, err)
}

// The totals sum stored columns, so output CBOR is read only where an exact
// address has to be matched on it: neither with the address index complete nor
// for a bare payment credential.
func TestNodeAdapterAddressTotalReadsCborOnlyToMatch(t *testing.T) {
	t.Parallel()
	for name, indexed := range map[string]bool{
		"complete address index":   true,
		"incomplete address index": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			addr, payment, _ := testKeyAddress(t, 0xd4, 0)
			sibling, _, _ := testKeyAddress(t, 0xd4, 0xd5)
			credential, err := bech32EncodeData("addr_vkh", payment)
			require.NoError(t, err)
			insertAdapterTransaction(t, raw, &models.Transaction{
				Hash: fill32(0x70), Slot: 9, Valid: true,
			})
			seedAddressOutput(
				t, raw, db, addr, fill32(0x71), 10, 2_000_000,
				[]models.Asset{
					{PolicyId: payment, Name: []byte("T"), Amount: 4},
				},
				fill32(0x70),
			)
			seedAddressOutput(
				t, raw, db, addr, fill32(0x72), 11, 3_000_000, nil, nil,
			)
			seedAddressOutput(
				t, raw, db, sibling, fill32(0x73), 12, 7_000_000, nil, nil,
			)
			if indexed {
				for _, hash := range []byte{0x71, 0x72, 0x73} {
					require.NoError(t, db.BlobTxn(true).Do(
						func(txn *database.Txn) error {
							return db.Blob().DeleteUtxo(
								txn.Blob(), fill32(hash), 0,
							)
						},
					))
				}
			} else {
				markAddressIndexIncomplete(t, db)
			}

			for address, received := range map[string]string{
				addr.String(): "5000000",
				credential:    "12000000",
			} {
				got, err := adapter.AddressTotal(t.Context(), address)
				require.NoError(t, err)
				require.Len(t, got.ReceivedSum, 2)
				require.Equal(t, received, got.ReceivedSum[0].Quantity)
				require.Equal(t, "4", got.ReceivedSum[1].Quantity)
				require.Len(t, got.SentSum, 2)
				require.Equal(t, "2000000", got.SentSum[0].Quantity)
				require.Equal(t, "4", got.SentSum[1].Quantity)
			}
		})
	}
}

func TestNodeAdapterAddressTotalStopsOnCancelledContext(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	addr, _, _ := testKeyAddress(t, 0xd4, 0xd5)
	seedSummaryOutputs(t, adapter, raw, db, addr, 2, nil)

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := adapter.AddressTotal(cancelled, addr.String())
	require.ErrorIs(t, err, context.Canceled)
}

// A bare payment credential filtered by an asset or by lovelace lists the
// matching outputs of every address form carrying it, each under its own
// address, and pages them.
func TestNodeAdapterAddressAssetUTXOsByPaymentCredential(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	enterprise, payment, _ := testKeyAddress(t, 0x71, 0)
	base, _, _ := testKeyAddress(t, 0x71, 0x72)
	other, _, _ := testKeyAddress(t, 0x73, 0)
	policy := bytes.Repeat([]byte{0x74}, lcommon.AddressHashSize)
	token := []models.Asset{{PolicyId: policy, Name: []byte("t"), Amount: 5}}
	seedAddressOutput(t, raw, db, enterprise, fill32(0x81), 1, 1_000_000, token, nil)
	seedAddressOutput(t, raw, db, base, fill32(0x82), 2, 2_000_000, token, nil)
	seedAddressOutput(t, raw, db, base, fill32(0x83), 3, 3_000_000, nil, nil)
	seedAddressOutput(t, raw, db, other, fill32(0x84), 4, 4_000_000, token, nil)
	cred := paymentCredBech32(t, payment)
	ctx := context.Background()

	first, total, err := adapter.AddressAssetUTXOs(
		ctx, cred, hex.EncodeToString(policy), []byte("t"),
		PaginationParams{Count: 1, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total, "both forms hold the asset; the other credential does not count")
	require.Len(t, first, 1)
	second, _, err := adapter.AddressAssetUTXOs(
		ctx, cred, hex.EncodeToString(policy), []byte("t"),
		PaginationParams{Count: 1, Page: 2, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.ElementsMatch(t,
		[]string{enterprise.String(), base.String()},
		[]string{first[0].Address, second[0].Address},
	)

	lovelace, total, err := adapter.AddressAssetUTXOs(
		ctx, cred, lovelaceUnit, nil,
		PaginationParams{Count: 10, Page: 1, Order: PaginationOrderAsc},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total, "only the base address's output holds no asset")
	require.Len(t, lovelace, 1)
	require.Equal(t, base.String(), lovelace[0].Address)
	require.Equal(t, "3000000", lovelace[0].Amount[0].Quantity)
}

func TestNodeAdapterAddressWithZeroPaymentHash(t *testing.T) {
	t.Parallel()
	for name, paymentByte := range map[string]byte{
		"other hash (control)": 0x81,
		"zero hash":            0x00,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			adapter, raw, db := newDBBackedAdapter(t)
			addr, _, _ := testKeyAddress(t, paymentByte, 0)
			tx := seedAddressOutput(
				t, raw, db, addr, fill32(0x11), 10, 5_000_000, nil, nil,
			)
			linkAddressTransaction(t, raw, addr, tx.ID, 10)

			got, err := adapter.AddressTotal(t.Context(), addr.String())
			require.NoError(t, err)
			require.Equal(t, "5000000", got.ReceivedSum[0].Quantity)
			require.Equal(t, 1, got.TxCount)
		})
	}
}
