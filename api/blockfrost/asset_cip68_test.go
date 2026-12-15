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
	"encoding/json"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reference datum of Preview asset
// 9fd4b32460b3f63e22e1f0c4eaaf9371e5f202902e213770126b4fcb000de1406f766f3738
// ("OVO 78"), whose metadata Blockfrost reports below.
const ovo78ReferenceDatum = "d8799fab43535452413643444558413643494e54413843434f4e413843574953" +
	"41324343484141394454595045413345696d6167655835697066733a2f2f516d" +
	"5037456d316271597163314c506352727845597a516154574a38436f43775438" +
	"693331665746666775444a51496d656469615479706549696d6167652f676966" +
	"446e616d65464f564f2037384763726561746f7249456c5261756c69746f01ff"

const ovo78Metadata = `{"STR":"4136","DEX":"4136","INT":"4138","CON":"4138",
"WIS":"4132","CHA":"4139","TYPE":"4133",
"image":"ipfs://QmP7Em1bqYqc1LPcRrxEYzQaTWJ8CoCwT8i31fWFfguDJQ",
"mediaType":"image/gif","name":"OVO 78","creator":"49456c5261756c69746f"}`

func TestCIP68ReferenceName(t *testing.T) {
	t.Parallel()
	for label, standard := range map[string]string{
		"000de140": "nft", "0014df10": "ft", "001bc280": "rft",
	} {
		name, _ := hex.DecodeString(label + "6f766f")
		ref, got, ok := cip68ReferenceName(name)
		require.True(t, ok, label)
		assert.Equal(t, standard, got)
		assert.Equal(t, "000643b06f766f", hex.EncodeToString(ref))
	}
	for _, name := range []string{"", "000643b06f766f", "6a616d6573", "000de1"} {
		raw, _ := hex.DecodeString(name)
		_, _, ok := cip68ReferenceName(raw)
		assert.False(t, ok, name)
	}
}

func TestCIP68MetadataMatchesBlockfrost(t *testing.T) {
	t.Parallel()
	datum, err := hex.DecodeString(ovo78ReferenceDatum)
	require.NoError(t, err)
	metadata, version, extra, ok := cip68Metadata(datum, "nft")
	require.True(t, ok)
	assert.Equal(t, "CIP68v1", version)
	assert.Nil(t, extra)
	assertJSONMetadata(t, ovo78Metadata, metadata)
}

func TestCIP68MetadataRules(t *testing.T) {
	t.Parallel()
	encode := func(v any) []byte {
		b, err := cbor.Encode(v)
		require.NoError(t, err)
		return b
	}
	// Constr 0 with an indefinite field list, as wallets encode it.
	constr := func(fields ...[]byte) []byte {
		buf := []byte{0xd8, 0x79, 0x9f}
		for _, f := range fields {
			buf = append(buf, f...)
		}
		return append(buf, 0xff)
	}
	metadata := func(pairs ...[2]any) []byte {
		buf := []byte{0xa0 | byte(len(pairs))}
		for _, p := range pairs {
			buf = append(buf, encode(p[0])...)
			buf = append(buf, encode(p[1])...)
		}
		return buf
	}
	name := [2]any{[]byte("name"), []byte("Token")}
	image := [2]any{[]byte("image"), []byte("ipfs://x")}
	description := [2]any{[]byte("description"), []byte("A token")}

	t.Run("extra field and v3 chunked image", func(t *testing.T) {
		chunks := [2]any{
			[]byte("image"),
			[]any{[]byte("ipfs://"), []byte("abc")},
		}
		got, version, extra, ok := cip68Metadata(
			constr(
				metadata(name, chunks),
				encode(3),
				encode([]byte{0x01}),
			),
			"nft",
		)
		require.True(t, ok)
		assert.Equal(t, "CIP68v3", version)
		require.NotNil(t, extra)
		assert.Equal(t, "4101", *extra)
		assert.Equal(t, "ipfs://abc", got["image"])
	})
	t.Run("ft numbers and unknown keys", func(t *testing.T) {
		got, _, _, ok := cip68Metadata(constr(metadata(
			name, description,
			[2]any{[]byte("decimals"), 6},
			[2]any{[]byte("other"), 7},
		), encode(1)), "ft")
		require.True(t, ok)
		assert.Equal(t, int64(6), got["decimals"])
		assert.Equal(t, "07", got["other"], "unknown keys keep their CBOR hex")
	})
	t.Run("non utf8 bytes render as hex", func(t *testing.T) {
		got, _, _, ok := cip68Metadata(constr(metadata(
			[2]any{[]byte("name"), []byte{0xff, 0xfe}}, image,
		), encode(1)), "nft")
		require.True(t, ok)
		assert.Equal(t, "fffe", got["name"])
	})
	// Preprod 7badd4d4...726f737423303139's reference datum keys the text
	// "deadbeef" and then the bytes 0xdeadbeef, which render alike; the later
	// one wins, as it does when Blockfrost assigns them to one object.
	t.Run("keys rendering alike keep the later value", func(t *testing.T) {
		got, _, _, ok := cip68Metadata(constr(metadata(
			name, image,
			[2]any{[]byte("deadbeef"), []byte("ano")},
			[2]any{[]byte{0xde, 0xad, 0xbe, 0xef}, []byte("ne")},
		), encode(2)), "nft")
		require.True(t, ok)
		assert.Equal(t, "426e65", got["deadbeef"])
	})
	// One key in two encodings, definite and chunked, is one key: the
	// first value is kept, as Blockfrost's lookup by key returns it.
	t.Run("one key in two encodings keeps the first value", func(t *testing.T) {
		chunkedName := []byte{0x5f, 0x44, 'n', 'a', 'm', 'e', 0xff}
		raw := []byte{0xa3}
		raw = append(raw, encode([]byte("image"))...)
		raw = append(raw, encode([]byte("ipfs://x"))...)
		raw = append(raw, encode([]byte("name"))...)
		raw = append(raw, encode([]byte("First"))...)
		raw = append(raw, chunkedName...)
		raw = append(raw, encode([]byte("Second"))...)
		got, _, _, ok := cip68Metadata(constr(raw, encode(1)), "nft")
		require.True(t, ok)
		assert.Equal(t, "First", got["name"])
	})
	t.Run("a repeated file key keeps the first value", func(t *testing.T) {
		file := []byte{0xa3}
		file = append(file, encode([]byte("mediaType"))...)
		file = append(file, encode([]byte("image/png"))...)
		file = append(file, encode([]byte("src"))...)
		file = append(file, encode([]byte("ipfs://first"))...)
		file = append(file, encode([]byte("src"))...)
		file = append(file, encode([]byte("ipfs://second"))...)
		raw := []byte{0xa3}
		raw = append(raw, encode([]byte("name"))...)
		raw = append(raw, encode([]byte("Token"))...)
		raw = append(raw, encode([]byte("image"))...)
		raw = append(raw, encode([]byte("ipfs://x"))...)
		raw = append(raw, encode([]byte("files"))...)
		raw = append(raw, 0x81)
		raw = append(raw, file...)
		got, _, _, ok := cip68Metadata(constr(raw, encode(1)), "nft")
		require.True(t, ok)
		files, isList := got["files"].([]any)
		require.True(t, isList)
		require.Len(t, files, 1)
		entry, isMap := files[0].(map[string]any)
		require.True(t, isMap)
		assert.Equal(t, "ipfs://first", entry["src"])
	})
	for label, tc := range map[string]struct {
		datum    []byte
		standard string
	}{
		"nft without image": {constr(metadata(name), encode(1)), "nft"},
		"ft without description": {
			constr(metadata(name), encode(1)), "ft",
		},
		"version above 3": {
			constr(metadata(name, image), encode(4)), "nft",
		},
		"no version":        {constr(metadata(name, image)), "nft"},
		"not a constructor": {encode([]any{1, 2}), "nft"},
		"decimals not a number": {
			constr(metadata(
				name, image, [2]any{[]byte("decimals"), []byte("6")},
			), encode(1)),
			"rft",
		},
	} {
		_, _, _, ok := cip68Metadata(tc.datum, tc.standard)
		assert.False(t, ok, label)
	}
}

// A CIP-68 token reads its metadata from the newest output holding its
// reference NFT, in place of CIP-25.
func TestNodeAdapterAssetReadsCIP68ReferenceDatum(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0x9f}, 28)
	user, _ := hex.DecodeString("000de1406f766f3738")
	ref, _ := hex.DecodeString("000643b06f766f3738")

	holder, _, _ := testKeyAddress(t, 0x21, 0x22)
	seedAddressOutput(
		t,
		raw,
		db,
		holder,
		bytes.Repeat([]byte{0xb1}, 32),
		10,
		2_000_000,
		[]models.Asset{{PolicyId: policy, Name: user, Amount: types.Uint64(1)}},
		nil,
	)

	refTx := bytes.Repeat([]byte{0xb2}, 32)
	locker, _, _ := testKeyAddress(t, 0x23, 0)
	seedAddressOutput(
		t,
		raw,
		db,
		locker,
		refTx,
		11,
		2_000_000,
		[]models.Asset{{PolicyId: policy, Name: ref, Amount: types.Uint64(1)}},
		nil,
	)
	datum, err := hex.DecodeString(ovo78ReferenceDatum)
	require.NoError(t, err)
	output := encodeInlineDatumOutput(t, locker.Bytes, datum)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), refTx, 0, output)
	}))

	info, err := adapter.Asset(t.Context(), hex.EncodeToString(policy), user)
	require.NoError(t, err)
	require.NotNil(t, info.OnchainMetadataStandard)
	assert.Equal(t, "CIP68v1", *info.OnchainMetadataStandard)
	require.NotNil(t, info.OnchainMetadata)
	assertJSONMetadata(t, ovo78Metadata, *info.OnchainMetadata)
}

// A user token whose reference datum fails CIP-68 validation reports the
// CIP-25 metadata of its mint transaction instead, as Blockfrost does.
func TestNodeAdapterAssetFallsBackToCIP25OnInvalidCIP68(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0x9e}, 28)
	policyHex := hex.EncodeToString(policy)
	user, _ := hex.DecodeString("000de1406f766f3738")
	ref, _ := hex.DecodeString("000643b06f766f3738")
	encode := func(v any) []byte {
		b, err := cbor.Encode(v)
		require.NoError(t, err)
		return b
	}

	// CIP-25 v2 keys the policy and asset by their bytes, which Go maps
	// cannot hold.
	label721 := slices.Concat(
		[]byte{0xa2}, encode(policy),
		[]byte{0xa1}, encode(user), encode(map[string]any{"name": "OVO 78"}),
		encode("version"), encode(2),
	)
	mint := &models.Transaction{
		Hash:     fill32(0xb4),
		Slot:     9,
		Valid:    true,
		Metadata: slices.Concat([]byte{0xa1}, encode(uint64(721)), label721),
	}
	insertAdapterTransaction(t, raw, mint)
	insertCIP25LabelRow(t, raw, mint)
	_, err := raw.Exec(`
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, 9, '1', 0)`, mint.Hash, policy, user, []byte("fp"))
	require.NoError(t, err)

	holder, _, _ := testKeyAddress(t, 0x24, 0x25)
	seedAddressOutput(
		t,
		raw,
		db,
		holder,
		bytes.Repeat([]byte{0xb5}, 32),
		10,
		2_000_000,
		[]models.Asset{{PolicyId: policy, Name: user, Amount: types.Uint64(1)}},
		nil,
	)
	refTx := bytes.Repeat([]byte{0xb6}, 32)
	locker, _, _ := testKeyAddress(t, 0x26, 0)
	seedAddressOutput(
		t,
		raw,
		db,
		locker,
		refTx,
		11,
		2_000_000,
		[]models.Asset{{PolicyId: policy, Name: ref, Amount: types.Uint64(1)}},
		nil,
	)
	// Constr 0 [{"name": "Token"}, 1]: an NFT without the required image.
	datum, err := hex.DecodeString("d8799fa1446e616d6545546f6b656e01ff")
	require.NoError(t, err)
	output := encodeInlineDatumOutput(t, locker.Bytes, datum)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		return db.Blob().SetUtxo(txn.Blob(), refTx, 0, output)
	}))

	info, err := adapter.Asset(t.Context(), policyHex, user)
	require.NoError(t, err)
	require.NotNil(t, info.OnchainMetadataStandard)
	assert.Equal(t, onchainMetadataStandardCIP25v2, *info.OnchainMetadataStandard)
	require.NotNil(t, info.OnchainMetadata)
	assertJSONMetadata(t, `{"name":"OVO 78"}`, *info.OnchainMetadata)
}

func encodeInlineDatumOutput(
	t *testing.T,
	addressBytes func() ([]byte, error),
	datum []byte,
) []byte {
	t.Helper()
	addr, err := addressBytes()
	require.NoError(t, err)
	raw, err := cbor.Encode(map[uint]any{
		0: addr,
		1: uint64(2_000_000),
		2: []any{babbage.DatumOptionTypeData, cbor.WrappedCbor(datum)},
	})
	require.NoError(t, err)
	return raw
}

func assertJSONMetadata(t *testing.T, want string, got any) {
	t.Helper()
	encoded, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, want, string(encoded))
}

// The reference datum of Preview asset
// b038f29b249f42d870f8e5dd698c6020cf6fcbcbe620819771a4926f0014df10426c6f636b66726f73744654,
// an FT whose metadata carries decimals 6.
const blockfrostFTReferenceDatum = "d8799fa4446e616d655818426c6f636b66726f73742074657374696e6720746f" +
	"6b656e4b6465736372697074696f6e5818426c6f636b66726f73742074657374" +
	"696e6720746f6b656e4375726c5668747470733a2f2f626c6f636b66726f7374" +
	"2e696f2f48646563696d616c730601ff"

// An address holding CIP-68 tokens reports them as carrying on-chain
// metadata, with a fungible token's CIP-68 decimals. The FT's reference
// output carries a datum hash and the NFT's an inline datum, as on Preview.
// The read pool has one connection, so a read that took a second connection
// while the listing holds its transaction would never finish.
func TestNodeAdapterAddressExtendedReadsCIP68(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapterWithIndexer(
		t, dbtest.IndexerOptions{MaxConnections: 1},
	)
	ftPolicy := bytes.Repeat([]byte{0xb0}, 28)
	ftUser, _ := hex.DecodeString("0014df10426c6f636b66726f73744654")
	ftRef, _ := hex.DecodeString("000643b0426c6f636b66726f73744654")
	nftPolicy := bytes.Repeat([]byte{0x9f}, 28)
	nftUser, _ := hex.DecodeString("000de1406f766f3738")
	nftRef, _ := hex.DecodeString("000643b06f766f3738")

	holder, _, _ := testKeyAddress(t, 0x31, 0)
	seedAddressOutput(
		t,
		raw,
		db,
		holder,
		bytes.Repeat([]byte{0xc1}, 32),
		10,
		2_000_000,
		[]models.Asset{
			{PolicyId: ftPolicy, Name: ftUser, Amount: types.Uint64(1000)},
			{PolicyId: nftPolicy, Name: nftUser, Amount: types.Uint64(1)},
		},
		nil,
	)
	locker, _, _ := testKeyAddress(t, 0x32, 0)

	ftRefTx := bytes.Repeat([]byte{0xc2}, 32)
	seedAddressOutput(
		t,
		raw,
		db,
		locker,
		ftRefTx,
		11,
		2_000_000,
		[]models.Asset{
			{PolicyId: ftPolicy, Name: ftRef, Amount: types.Uint64(1)},
		},
		nil,
	)
	ftDatum, err := hex.DecodeString(blockfrostFTReferenceDatum)
	require.NoError(t, err)
	ftDatumHash := lcommon.Blake2b256Hash(ftDatum)
	_, err = raw.Exec(
		`INSERT INTO datum (hash, raw_datum, added_slot) VALUES (?, ?, 11)`,
		ftDatumHash.Bytes(), payloadColumn(t, raw, ftDatum),
	)
	require.NoError(t, err)
	ftOutput := encodeDatumHashOutput(t, locker.Bytes, ftDatumHash)

	nftRefTx := bytes.Repeat([]byte{0xc3}, 32)
	seedAddressOutput(
		t,
		raw,
		db,
		locker,
		nftRefTx,
		12,
		2_000_000,
		[]models.Asset{
			{PolicyId: nftPolicy, Name: nftRef, Amount: types.Uint64(1)},
		},
		nil,
	)
	nftDatum, err := hex.DecodeString(ovo78ReferenceDatum)
	require.NoError(t, err)
	nftOutput := encodeInlineDatumOutput(t, locker.Bytes, nftDatum)
	require.NoError(t, db.BlobTxn(true).Do(func(txn *database.Txn) error {
		if err := db.Blob().SetUtxo(txn.Blob(), ftRefTx, 0, ftOutput); err != nil {
			return err
		}
		return db.Blob().SetUtxo(txn.Blob(), nftRefTx, 0, nftOutput)
	}))

	var (
		info AddressExtendedInfo
		err2 error
	)
	requireCompletes(t, "AddressExtended", func() {
		info, err2 = adapter.AddressExtended(t.Context(), holder.String())
	})
	require.NoError(t, err2)
	want := map[string]*int{
		hex.EncodeToString(ftPolicy) + hex.EncodeToString(ftUser):   new(6),
		hex.EncodeToString(nftPolicy) + hex.EncodeToString(nftUser): nil,
	}
	found := 0
	for _, amount := range info.Amount {
		decimals, ok := want[amount.Unit]
		if !ok {
			continue
		}
		found++
		assert.True(t, amount.HasNFTOnchainMetadata, amount.Unit)
		assert.Equal(t, decimals, amount.Decimals, amount.Unit)
	}
	require.Equal(t, len(want), found, "both tokens are in the balance")
}

func encodeDatumHashOutput(
	t *testing.T,
	addressBytes func() ([]byte, error),
	hash lcommon.Blake2b256,
) []byte {
	t.Helper()
	addr, err := addressBytes()
	require.NoError(t, err)
	raw, err := cbor.Encode(map[uint]any{
		0: addr,
		1: uint64(2_000_000),
		2: []any{babbage.DatumOptionTypeHash, hash.Bytes()},
	})
	require.NoError(t, err)
	return raw
}
