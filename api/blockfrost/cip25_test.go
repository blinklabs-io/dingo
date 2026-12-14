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
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cip25Label encodes a label 721 value as a CBOR map of the given encoded
// key/value pairs, and returns the label's CBOR as stored metadata yields it.
func cip25Label(t *testing.T, pairs ...[]byte) []byte {
	t.Helper()
	require.Zero(t, len(pairs)%2)
	label := append([]byte{byte(0xa0 + len(pairs)/2)}, slices.Concat(pairs...)...)
	encodedLabel, err := cbor.Encode(uint64(metadataLabelCIP25))
	require.NoError(t, err)
	cborValue, err := labelcodec.RawValue(
		slices.Concat([]byte{0xa1}, encodedLabel, label),
		metadataLabelCIP25,
	)
	require.NoError(t, err)
	return cborValue
}

func cborOf(t *testing.T, v any) []byte {
	t.Helper()
	b, err := cbor.Encode(v)
	require.NoError(t, err)
	return b
}

func TestParseCIP25Metadata(t *testing.T) {
	t.Parallel()

	const policyID = "00112233445566778899aabbccddeeff00112233445566778899aabb"
	policyBytes, err := hex.DecodeString(policyID)
	require.NoError(t, err)
	assetName := []byte("token") // ascii "token" -> hex 746f6b656e
	const assetNameHex = "746f6b656e"
	named := func(name string) []byte {
		return cborOf(t, map[string]any{"name": name})
	}
	assetMap := func(pairs ...[]byte) []byte {
		return append([]byte{byte(0xa0 + len(pairs)/2)}, slices.Concat(pairs...)...)
	}
	textPolicy := cborOf(t, policyID)
	bytesPolicy := cborOf(t, policyBytes)
	textName := cborOf(t, "token")
	hexTextName := cborOf(t, assetNameHex)
	bytesName := cborOf(t, assetName)
	version := cborOf(t, "version")

	tests := []struct {
		name         string
		pairs        [][]byte
		wantStandard string
		wantOK       bool
		wantName     string
	}{
		{
			name:         "v1 utf8 asset key, no version",
			pairs:        [][]byte{textPolicy, assetMap(textName, named("My Token"))},
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "My Token",
		},
		{
			// CIP-25 v1 keys the asset by its UTF-8 name. Preview's Ballot
			// NFT keys it by the hex of its name, as text, which the
			// standard does not define.
			name: "v1 reads the hex asset name as a text key",
			pairs: [][]byte{textPolicy, assetMap(
				hexTextName,
				cborOf(t, map[string]any{"name": "Ballot", "Powered by": "x"}),
			)},
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "Ballot",
		},
		{
			name: "v1 reads the utf8 key beside a hex key",
			pairs: [][]byte{textPolicy, assetMap(
				hexTextName, named("Hex"),
				textName, named("Utf8"),
			)},
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "Utf8",
		},
		{
			name:   "v1 byte-string policy key has no metadata",
			pairs:  [][]byte{bytesPolicy, assetMap(textName, named("Bytes"))},
			wantOK: false,
		},
		{
			name: "v2 byte-string keys, numeric version",
			pairs: [][]byte{
				bytesPolicy, assetMap(bytesName, named("Hex Token")),
				version, cborOf(t, 2),
			},
			wantStandard: onchainMetadataStandardCIP25v2,
			wantOK:       true,
			wantName:     "Hex Token",
		},
		{
			// CIP-25 gives version 2 as the integer 2; any other value is
			// the default, version 1.
			name: "text version 2 with text keys has no standard",
			pairs: [][]byte{
				textPolicy, assetMap(textName, named("Str Ver")),
				version, cborOf(t, "2"),
			},
			wantStandard: "",
			wantOK:       true,
			wantName:     "Str Ver",
		},
		{
			// Preview's HelloNFT mint writes its version as "2.0" with a
			// text policy key.
			name: "text version 2.0 with text keys has no standard",
			pairs: [][]byte{
				textPolicy, assetMap(textName, named("HelloNFT")),
				version, cborOf(t, "2.0"),
			},
			wantStandard: "",
			wantOK:       true,
			wantName:     "HelloNFT",
		},
		{
			name: "text version 2.0 with byte-string keys is v2",
			pairs: [][]byte{
				bytesPolicy, assetMap(bytesName, named("HelloNFT")),
				version, cborOf(t, "2.0"),
			},
			wantStandard: onchainMetadataStandardCIP25v2,
			wantOK:       true,
			wantName:     "HelloNFT",
		},
		{
			// Preview's Tux 2 mint writes v2 with text keys and the hex
			// name; v2 keys the policy and asset by their bytes.
			name: "v2 text keys with the hex name have no metadata",
			pairs: [][]byte{
				textPolicy, assetMap(hexTextName, named("Tux 2")),
				version, cborOf(t, 2),
			},
			wantOK: false,
		},
		{
			name: "v2 falls back to v1 text keys with no standard",
			pairs: [][]byte{
				textPolicy, assetMap(textName, named("Text")),
				version, cborOf(t, 2),
			},
			wantStandard: "",
			wantOK:       true,
			wantName:     "Text",
		},
		{
			name: "v2 byte-string policy with a text asset key has no metadata",
			pairs: [][]byte{
				bytesPolicy, assetMap(textName, named("Mixed")),
				version, cborOf(t, 2),
			},
			wantOK: false,
		},
		{
			name: "zero version is v1",
			pairs: [][]byte{
				textPolicy, assetMap(textName, named("Zero")),
				version, cborOf(t, 0),
			},
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "Zero",
		},
		{
			name: "unknown version has no metadata",
			pairs: [][]byte{
				textPolicy, assetMap(textName, named("Three")),
				version, cborOf(t, 3),
			},
			wantOK: false,
		},
		{
			name: "policy not present",
			pairs: [][]byte{
				cborOf(t, "deadbeef"), assetMap(textName, named("nope")),
			},
			wantOK: false,
		},
		{
			name: "asset not present under policy",
			pairs: [][]byte{
				textPolicy, assetMap(cborOf(t, "other"), named("nope")),
			},
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			meta, standard, ok := parseCIP25Metadata(
				cip25Label(t, tc.pairs...),
				policyID,
				assetName,
			)
			assert.Equal(t, tc.wantOK, ok)
			if !tc.wantOK {
				return
			}
			assert.Equal(t, tc.wantStandard, standard)
			m, isMap := meta.(map[string]any)
			require.True(t, isMap)
			assert.Equal(t, tc.wantName, m["name"])
		})
	}

	t.Run("empty", func(t *testing.T) {
		t.Parallel()
		_, _, ok := parseCIP25Metadata(nil, policyID, assetName)
		assert.False(t, ok)
	})
}

// insertCIP25LabelRow records that a stored transaction carries label 721, as
// the API-mode writer does for every metadata label.
func insertCIP25LabelRow(t *testing.T, raw *sql.DB, tx *models.Transaction) {
	t.Helper()
	_, err := raw.Exec(
		`INSERT INTO transaction_metadata_label (transaction_id, label, slot, cbor_value, json_value) VALUES (?, '721', ?, NULL, NULL)`,
		tx.ID,
		tx.Slot,
	)
	require.NoError(t, err)
}

// CIP-25 metadata comes from the latest transaction that mints a positive
// amount of the asset and carries label 721, which updates the metadata even
// when its label does not name the asset; an asset no such transaction mints
// has none.
func TestNodeAdapterAssetReadsLatestCIP25Mint(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0x7c}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	nft, late, plain := []byte("nft"), []byte("late"), []byte("plain")

	label721 := func(entries map[string]any) []byte {
		return cborOf(t, map[uint64]any{
			721: map[string]any{policyHex: entries},
		})
	}
	named := func(name string) map[string]any {
		return map[string]any{"name": name, "image": "ipfs://x"}
	}
	mintEvent := func(
		hash byte,
		slot uint64,
		metadata []byte,
		name []byte,
		quantity string,
	) {
		tx := &models.Transaction{
			Hash: fill32(hash), Slot: slot, Valid: true, Metadata: metadata,
		}
		insertAdapterTransaction(t, raw, tx)
		if metadata != nil {
			insertCIP25LabelRow(t, raw, tx)
		}
		_, err := raw.Exec(`
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, ?, ?, 0)`, tx.Hash, policy, name, []byte("fp"), slot, quantity)
		require.NoError(t, err)
	}
	mintEvent(0x31, 5, label721(map[string]any{"nft": named("Old")}), nft, "1")
	mintEvent(0x32, 7, label721(map[string]any{"nft": named("New")}), nft, "1")
	mintEvent(0x33, 8, nil, nft, "1")
	mintEvent(0x34, 9, label721(map[string]any{"nft": named("Burn")}), nft, "-1")
	mintEvent(0x35, 5, label721(map[string]any{"late": named("First")}), late, "1")
	mintEvent(0x36, 7, label721(map[string]any{"other": named("Other")}), late, "1")
	mintEvent(0x37, 5, nil, plain, "1")

	holder, _, _ := testKeyAddress(t, 0x7d, 0x7e)
	seedAddressOutput(
		t,
		raw,
		db,
		holder,
		fill32(0x38),
		10,
		2_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: nft, Amount: 2},
			{PolicyId: policy, Name: late, Amount: 2},
			{PolicyId: policy, Name: plain, Amount: 1},
		},
		nil,
	)

	info, err := adapter.Asset(t.Context(), policyHex, nft)
	require.NoError(t, err)
	assert.Equal(t, hex.EncodeToString(fill32(0x31)), info.InitialMintTxHash)
	require.NotNil(t, info.OnchainMetadata)
	assertJSONMetadata(t, `{"name":"New","image":"ipfs://x"}`, *info.OnchainMetadata)
	require.NotNil(t, info.OnchainMetadataStandard)
	assert.Equal(t, onchainMetadataStandardCIP25v1, *info.OnchainMetadataStandard)

	for _, name := range [][]byte{late, plain} {
		info, err = adapter.Asset(t.Context(), policyHex, name)
		require.NoError(t, err)
		assert.Nil(t, info.OnchainMetadata, string(name))
		assert.Nil(t, info.OnchainMetadataStandard, string(name))
	}

	extended, err := adapter.AddressExtended(t.Context(), holder.String())
	require.NoError(t, err)
	has := map[string]bool{}
	for _, amount := range extended.Amount {
		has[amount.Unit] = amount.HasNFTOnchainMetadata
	}
	assert.True(t, has[policyHex+hex.EncodeToString(nft)])
	assert.False(t, has[policyHex+hex.EncodeToString(late)])
	assert.False(t, has[policyHex+hex.EncodeToString(plain)])
}

// A label whose JSON form is unavailable, here because a sibling asset's
// text and byte-string keys render alike, still carries the metadata of an
// asset it names; only an asset whose own value has no JSON form has none.
func TestNodeAdapterAssetReadsCIP25LabelWithoutJSON(t *testing.T) {
	t.Parallel()
	adapter, raw, db := newDBBackedAdapter(t)
	policy := bytes.Repeat([]byte{0x7b}, lcommon.AddressHashSize)
	policyHex := hex.EncodeToString(policy)
	nft, bad := []byte("nft"), []byte("bad")

	cborMap := func(pairs ...[]byte) []byte {
		return append([]byte{byte(0xa0 + len(pairs)/2)}, slices.Concat(pairs...)...)
	}
	// Text "6b" and the byte string "k" both render as the JSON key "6b".
	colliding := cborMap(
		cborOf(t, "6b"), cborOf(t, 1),
		cborOf(t, []byte("k")), cborOf(t, 2),
	)
	label := cborMap(
		cborOf(t, policyHex), cborMap(
			cborOf(t, "nft"), cborOf(t, map[string]any{"name": "Kept"}),
			cborOf(t, "bad"), colliding,
			cborOf(t, "626f6f"), cborOf(t, 1),
			cborOf(t, []byte("boo")), cborOf(t, 2),
		),
	)
	_, _, err := labelcodec.RawValues(
		slices.Concat([]byte{0xa1}, cborOf(t, uint64(metadataLabelCIP25)), label),
		metadataLabelCIP25,
	)
	require.ErrorIs(t, err, labelcodec.ErrJSONUnavailable)

	tx := &models.Transaction{
		Hash:     fill32(0x41),
		Slot:     5,
		Valid:    true,
		Metadata: slices.Concat([]byte{0xa1}, cborOf(t, uint64(metadataLabelCIP25)), label),
	}
	insertAdapterTransaction(t, raw, tx)
	insertCIP25LabelRow(t, raw, tx)
	for _, name := range [][]byte{nft, bad} {
		_, err := raw.Exec(`
INSERT INTO asset_mint_burn (tx_hash, policy_id, name, fingerprint, slot, quantity, tx_index)
VALUES (?, ?, ?, ?, ?, ?, 0)`, tx.Hash, policy, name, []byte("fp"), tx.Slot, "1")
		require.NoError(t, err)
	}
	holder, _, _ := testKeyAddress(t, 0x7d, 0x7e)
	seedAddressOutput(
		t,
		raw,
		db,
		holder,
		fill32(0x42),
		10,
		2_000_000,
		[]models.Asset{
			{PolicyId: policy, Name: nft, Amount: 1},
			{PolicyId: policy, Name: bad, Amount: 1},
		},
		nil,
	)

	info, err := adapter.Asset(t.Context(), policyHex, nft)
	require.NoError(t, err)
	require.NotNil(t, info.OnchainMetadata)
	assertJSONMetadata(t, `{"name":"Kept"}`, *info.OnchainMetadata)
	require.NotNil(t, info.OnchainMetadataStandard)
	assert.Equal(t, onchainMetadataStandardCIP25v1, *info.OnchainMetadataStandard)

	// As the transaction metadata endpoints do, a value JSON cannot carry
	// is served as null.
	info, err = adapter.Asset(t.Context(), policyHex, bad)
	require.NoError(t, err)
	assert.Nil(t, info.OnchainMetadata)
	assert.Nil(t, info.OnchainMetadataStandard)
}

// TestCIP25VersionMatchesBlockfrost pins cip25Version to Blockfrost's
// getOnchainMetadataVersion: falsy is 1, otherwise JavaScript Number().
func TestCIP25VersionMatchesBlockfrost(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw  string
		want float64
	}{
		{``, 1},
		{`null`, 1},
		{`false`, 1},
		{`true`, 1},
		{`0`, 1},
		{`""`, 1},
		{`2`, 2},
		{`"2.0"`, 2},
		{`" 2 "`, 2},
		{"\"\u00a02\ufeff\"", 2},
		{"\"\u20282\u3000\"", 2},
		// Truthy values that Number() turns into 0 are neither version.
		{`"0"`, 0},
		{`"0.0"`, 0},
		{`" "`, 0},
		{`[]`, 0},
		{`[null]`, 0},
		{`{}`, 0},
		// U+0085 is Go whitespace but not ECMAScript whitespace.
		{"\"\u00852\"", 0},
		{`"0x2"`, 2},
		{`"0X2"`, 2},
		{`"0o2"`, 2},
		{`"0b10"`, 2},
		{`[2]`, 2},
		{`["2"]`, 2},
		{`[[2]]`, 2},
		{`[1,2]`, 0},
		{`[true]`, 0},
		// Go-only numeric syntax that Number() rejects.
		{`"0x2p0"`, 0},
		{`"0x1p1"`, 0},
		{`"1_0"`, 0},
		{`"inf"`, 0},
		{`"NaN"`, 0},
		{`"-0x2"`, 0},
		{`"Infinity"`, math.Inf(1)},
		{`"1e400"`, math.Inf(1)},
		{`".2e1"`, 2},
		{`"2."`, 2},
	}
	for _, tc := range tests {
		t.Run(tc.raw, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, cip25Version(json.RawMessage(tc.raw)))
		})
	}
}
