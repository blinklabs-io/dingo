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

package ledgerstate

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nestedAssetWant struct {
	policy, name string
	amount       uint64
}

// TestDecodeMempackTxOutNestedMultiAsset decodes TxOut values taken from a
// Preview UTxO table whose multi-asset values are one length-prefixed block of
// nested policies, not the flat layout.
func TestDecodeMempackTxOutNestedMultiAsset(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		value    string
		lovelace uint64
		assets   []nestedAssetWant
	}{
		{
			name:     "one-byte quantity and 32-byte name",
			value:    "041d70bbaf8ca900440d2bf53afe3697d041392cb3cac4bc509ada17b8f8da01d8b1604001e3865ada8b457dcf10524e600158d6a1a15a8f3d51c117f4fbbf6b810180016cfb0d04d2c8cd2e094e06e1416d9516de43f2f297d7c2070a19077466772066225820cc54e3d1fa5cccde13ea321d7170d8f1a4c7946d2ee8389a542d1d673e714280",
			lovelace: 1448160,
			assets: []nestedAssetWant{
				{"e3865ada8b457dcf10524e600158d6a1a15a8f3d51c117f4fbbf6b81", "6cfb0d04d2c8cd2e094e06e1416d9516de43f2f297d7c2070a19077466772066", 1},
			},
		},
		{
			name:     "two-byte quantity",
			value:    "00390066d130dee2ba2c9ce687ff413156c808d22e505fe338b1a15d044d01e9f47aebae7dff787bf0ded8e8f5270a9bb887962f711f0617c583fe01d28a1e2701065270479316f1d92e00f7f9f095ebeaac9d009c878dc35ce36d34040119bd1b484f534b5974",
			lovelace: 1344798,
			assets: []nestedAssetWant{
				{"065270479316f1d92e00f7f9f095ebeaac9d009c878dc35ce36d3404", "484f534b5974", 7101},
			},
		},
		{
			name:     "four-byte quantity with inline datum",
			value:    "041d704ab17afc9a19a4f06b6fe229f9501e727d3968bff03acb1a8f86acf501f5cb2a27017c833f1eb9b70c2e700d028e0ee28d421edad2af4222061be525382d01125904852e555344438144d8799fd8799f581c7c833f1eb9b70c2e700d028e0ee28d421edad2af4222061be525382d4455534443ffd8799f4040ffd8799f581c7c833f1eb9b70c2e700d028e0ee28d421edad2af4222061be525382d514144415f555344435f4944454e54495459ff1903e31b0011460f3a1407cd1b002386f26fc10000581cbfd59e8bb9d6448f58f46c34379ad913989ecfd6413d3da40d016d72d8799f581c473cae93b0651c74e06e5506cf55f1821514c6bbfc7e42556e2bae31ff1a2e8504591a002f131bff",
			lovelace: 1926570,
			assets: []nestedAssetWant{
				{"7c833f1eb9b70c2e700d028e0ee28d421edad2af4222061be525382d", "55534443", 780469337},
			},
		},
		{
			name:     "eight-byte quantity",
			value:    "00390052485775f17a83346bea0f7f2856b82e6ae2ecb541eb49507835ed6f9dc7d50fc7d3612cfa0cb7f8f3fa46b865ac15a389c582475634902001c8ef0e3001ffbea8425064c5d7874498f07b7b117e503eb4d2891267a3c00ae6d501277997720101000000446966667573696f6e",
			lovelace: 1193870,
			assets: []nestedAssetWant{
				{"ffbea8425064c5d7874498f07b7b117e503eb4d2891267a3c00ae6d5", "446966667573696f6e", 4319254393},
			},
		},
		{
			name:     "empty asset name",
			value:    "001d609f018f6a2a52d49affbb843d1818eafa89be121cb7e72cd4a3c8706401fa890020016bad76202d4af99a6b9f38c5bb0155fc70a7f566599c583248b4e07b010001",
			lovelace: 2000000,
			assets: []nestedAssetWant{
				{"6bad76202d4af99a6b9f38c5bb0155fc70a7f566599c583248b4e07b", "", 1},
			},
		},
		{
			name:     "two assets under one policy",
			value:    "001d60653fded0695895987db0ffcc7ad485a5fc73f0e38eae46cc9ba167b901fa890038019c8e9da7f81e3ca90485f32ebefc98137c8ac260a072a00c4aaf142d022c057161636f696e626e6c70642c057161636f696e6168706f77",
			lovelace: 2000000,
			assets: []nestedAssetWant{
				{"9c8e9da7f81e3ca90485f32ebefc98137c8ac260a072a00c4aaf142d", "7161636f696e626e6c7064", 5},
				{"9c8e9da7f81e3ca90485f32ebefc98137c8ac260a072a00c4aaf142d", "7161636f696e6168706f77", 5},
			},
		},
		{
			name:     "several policies",
			value:    "003900a9d02467a6f75f5aa52e620c7163e44fd657f66b9638ffc29b8c75b74bb73d0610ae89b518b1bde6d39d475dd3cd368d4ce86d00f57278ca01f0a972813804d35c752af635d9e9cb79aea44537a57a5ecd91e23133cd7f210f007001149e6d544f5349c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f60619b90159454c4c4f570cc45245441c0a5241494e424f571808505552504c45154901475245454e114b01424c5545957b8ebe31bf1d426dce030165668407259bd5692a92a89012d3f80e0114b24455434b537c5562b0845a9097cb8620e982f50d33c97dd454bc4fd7947fc172650114d45748414c45",
			lovelace: 1840370,
			assets: []nestedAssetWant{
				{"d35c752af635d9e9cb79aea44537a57a5ecd91e23133cd7f210f0070", "6d544f5349", 158},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "59454c4c4f57", 441},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "524544", 196},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "5241494e424f57", 10},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "505552504c45", 8},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "475245454e", 329},
				{"c462512684cf5a5ee0b176326c724d5879a37a4977d3bf1e4edc39f6", "424c5545", 331},
				{"957b8ebe31bf1d426dce030165668407259bd5692a92a89012d3f80e", "4455434b53", 178},
				{"7c5562b0845a9097cb8620e982f50d33c97dd454bc4fd7947fc17265", "5748414c45", 212},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			raw, err := hex.DecodeString(tc.value)
			require.NoError(t, err)
			got, err := decodeMempackTxOut(raw)
			require.NoError(t, err)
			assert.Equal(t, tc.lovelace, got.Lovelace)
			require.Len(t, got.Assets, len(tc.assets))
			for i, want := range tc.assets {
				assert.Equal(t, want.policy, hex.EncodeToString(got.Assets[i].PolicyId))
				assert.Equal(t, want.name, hex.EncodeToString(got.Assets[i].Name))
				assert.NotNil(t, got.Assets[i].Name)
				assert.Equal(t, want.amount, got.Assets[i].Amount)
			}
		})
	}
}

func TestDecodeNestedMultiAssetRejectsMalformed(t *testing.T) {
	t.Parallel()
	policy := make([]byte, 28)
	valid := append([]byte{1}, policy...)
	valid = append(valid, 1, 3<<2, 'a', 'b', 'c', 'd') // one asset: 3-byte name, 1-byte quantity 'a'
	tests := map[string][]byte{
		"empty":             {},
		"zero policies":     {0},
		"trailing byte":     append(append([]byte{}, valid...), 0),
		"truncated name":    valid[:len(valid)-1],
		"name over 32":      append(append([]byte{1}, append(policy, 1, 33<<2, 0)...), make([]byte, 33)...),
		"zero assets":       append(append([]byte{1}, policy...), 0),
		"asset count large": append(append([]byte{1}, policy...), 200, 0),
	}
	for name, block := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := decodeNestedMultiAsset(block)
			require.Error(t, err)
		})
	}
	assets, err := decodeNestedMultiAsset(valid)
	require.NoError(t, err)
	require.Len(t, assets, 1)
	assert.Equal(t, uint64('a'), assets[0].Amount)
	assert.Equal(t, []byte("bcd"), assets[0].Name)
}
