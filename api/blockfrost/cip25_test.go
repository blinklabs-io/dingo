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
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseCIP25Metadata(t *testing.T) {
	t.Parallel()

	const policyID = "00112233445566778899aabbccddeeff00112233445566778899aabb"
	assetName := []byte("token") // ascii "token" -> hex 746f6b656e

	tests := []struct {
		name         string
		json         string
		wantStandard string
		wantOK       bool
		wantName     string
	}{
		{
			name:         "v1 utf8 asset key, no version",
			json:         `{"` + policyID + `":{"token":{"name":"My Token","image":"ipfs://x"}}}`,
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "My Token",
		},
		{
			name:         "v2 hex asset key, numeric version",
			json:         `{"` + policyID + `":{"746f6b656e":{"name":"Hex Token"}},"version":2}`,
			wantStandard: onchainMetadataStandardCIP25v2,
			wantOK:       true,
			wantName:     "Hex Token",
		},
		{
			name:         "v2 string version",
			json:         `{"` + policyID + `":{"746f6b656e":{"name":"Str Ver"}},"version":"2"}`,
			wantStandard: onchainMetadataStandardCIP25v2,
			wantOK:       true,
			wantName:     "Str Ver",
		},
		{
			// Preview's HelloNFT mint writes its version as "2.0", which
			// Blockfrost reads with JavaScript Number() as 2.
			name:         "v2 decimal string version",
			json:         `{"` + policyID + `":{"746f6b656e":{"name":"HelloNFT"}},"version":"2.0"}`,
			wantStandard: onchainMetadataStandardCIP25v2,
			wantOK:       true,
			wantName:     "HelloNFT",
		},
		{
			name:         "zero version is v1",
			json:         `{"` + policyID + `":{"token":{"name":"Zero"}},"version":0}`,
			wantStandard: onchainMetadataStandardCIP25v1,
			wantOK:       true,
			wantName:     "Zero",
		},
		{
			// "0" is truthy, so Blockfrost reads Number("0") = 0: neither
			// version, and the asset has no on-chain metadata.
			name:   "string zero version has no metadata",
			json:   `{"` + policyID + `":{"token":{"name":"Zero"}},"version":"0"}`,
			wantOK: false,
		},
		{
			name:   "unknown version has no metadata",
			json:   `{"` + policyID + `":{"746f6b656e":{"name":"Three"}},"version":3}`,
			wantOK: false,
		},
		{
			name:   "non-numeric version has no metadata",
			json:   `{"` + policyID + `":{"token":{"name":"Word"}},"version":"two"}`,
			wantOK: false,
		},
		{
			// v1 metadata must not match the hex form of the asset name: here
			// the entry keyed by another asset's UTF-8 name equals our asset's
			// hex name ("746f6b656e"). A hex lookup would return the wrong
			// asset's metadata.
			name: "v1 does not fall back to hex key",
			json: `{"` + policyID +
				`":{"746f6b656e":{"name":"Collision"}}}`,
			wantOK: false,
		},
		{
			// v2 metadata is keyed by hex; a UTF-8 key must not be matched.
			name: "v2 does not fall back to utf8 key",
			json: `{"` + policyID +
				`":{"token":{"name":"Collision"}},"version":2}`,
			wantOK: false,
		},
		{
			name:   "policy not present",
			json:   `{"deadbeef":{"token":{"name":"nope"}}}`,
			wantOK: false,
		},
		{
			name:   "asset not present under policy",
			json:   `{"` + policyID + `":{"other":{"name":"nope"}}}`,
			wantOK: false,
		},
		{
			name:   "empty",
			json:   "",
			wantOK: false,
		},
		{
			name:   "invalid json",
			json:   "{not json",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			meta, standard, ok := parseCIP25Metadata(
				tc.json,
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
