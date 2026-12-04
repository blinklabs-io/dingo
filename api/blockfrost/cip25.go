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
	"encoding/hex"
	"encoding/json"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const (
	// metadataLabelCIP25 is the transaction metadata label reserved for NFT
	// (and general native token) mint metadata by CIP-25.
	metadataLabelCIP25 = 721

	onchainMetadataStandardCIP25v1 = "CIP25v1"
	onchainMetadataStandardCIP25v2 = "CIP25v2"
)

// parseCIP25Metadata extracts the on-chain metadata object for a single asset
// from the JSON form of a transaction's CIP-25 (label 721) metadata.
//
// The label 721 structure is:
//
//	{ "<policy_id>": { "<asset_name>": { ...metadata... } }, "version": 1|2 }
//
// Dingo's metadata codec renders byte-string map keys as hex, so the policy id
// key is always the hex policy id for both v1 (text hex) and v2 (bytes) forms.
// The asset name key is the UTF-8 name in v1 and the hex name in v2. The key
// format is chosen from the detected standard rather than trying both, so an
// asset whose UTF-8 name happens to collide with another asset's hex name under
// the same policy is not matched to the wrong entry.
//
// It returns the metadata object, the detected standard ("CIP25v1" or
// "CIP25v2"), and whether a matching asset entry was found.
func parseCIP25Metadata(
	label721JSON string,
	policyIDHex string,
	assetName []byte,
) (any, string, bool) {
	if label721JSON == "" {
		return nil, "", false
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(label721JSON), &top); err != nil {
		return nil, "", false
	}

	var standard string
	switch cip25Version(top["version"]) {
	case 1:
		standard = onchainMetadataStandardCIP25v1
	case 2:
		standard = onchainMetadataStandardCIP25v2
	default:
		return nil, "", false
	}

	policyRaw, ok := top[policyIDHex]
	if !ok {
		return nil, "", false
	}
	var byAsset map[string]json.RawMessage
	if err := json.Unmarshal(policyRaw, &byAsset); err != nil {
		return nil, "", false
	}

	// v2 asset-name keys are byte strings (rendered as hex); v1 keys are the
	// UTF-8 asset name.
	key := string(assetName)
	if standard == onchainMetadataStandardCIP25v2 {
		key = hex.EncodeToString(assetName)
	}
	raw, ok := byAsset[key]
	if !ok {
		return nil, "", false
	}
	var metadata any
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return nil, "", false
	}
	return metadata, standard, true
}

// cip25Version reads a CIP-25 "version" value as Blockfrost's
// getOnchainMetadataVersion does: a falsy value (missing, null, false, 0 or
// "") is 1, and anything else is JavaScript Number(version). A truthy value
// that converts to zero, such as "0" or [], stays 0 and so is neither version.
// NaN is reported as 0 for the same reason.
func cip25Version(raw json.RawMessage) float64 {
	var value any
	if len(raw) == 0 || json.Unmarshal(raw, &value) != nil {
		return 1
	}
	switch v := value.(type) {
	case nil:
		return 1
	case bool:
		// Number(true) is 1; false is falsy.
		return 1
	case float64:
		if v == 0 {
			return 1
		}
		return v
	case string:
		if v == "" {
			return 1
		}
		return jsNumberOrZero(jsStringToNumber(v))
	case []any:
		// Number(array) converts the array's string form: [] is "", a
		// single element is that element's string form, and more than one
		// element joins with a comma, which is never numeric.
		s, ok := jsArrayElementString(v)
		if !ok {
			return 0
		}
		return jsNumberOrZero(jsStringToNumber(s))
	default:
		// Objects convert to "[object Object]", which is NaN.
		return 0
	}
}

func jsNumberOrZero(f float64) float64 {
	if math.IsNaN(f) {
		return 0
	}
	return f
}

// jsArrayElementString returns Array.prototype.toString for an array of at
// most one element, and false for an array whose string form contains a comma
// or is "[object Object]", neither of which Number() accepts.
func jsArrayElementString(arr []any) (string, bool) {
	switch len(arr) {
	case 0:
		return "", true
	case 1:
	default:
		return "", false
	}
	switch e := arr[0].(type) {
	case nil:
		return "", true
	case bool:
		return strconv.FormatBool(e), true
	case float64:
		// Every number's JavaScript string form parses back to itself.
		return strconv.FormatFloat(e, 'g', -1, 64), true
	case string:
		return e, true
	case []any:
		return jsArrayElementString(e)
	default:
		return "", false
	}
}

var (
	jsDecimalLiteral = regexp.MustCompile(
		`^[+-]?(?:Infinity|(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?)$`,
	)
	jsNonDecimalLiteral = regexp.MustCompile(
		`^0(?:[xX][0-9a-fA-F]+|[oO][0-7]+|[bB][01]+)$`,
	)
)

// jsStringToNumber implements ECMAScript StringToNumber. Go's
// strconv.ParseFloat is not used on the raw string because it accepts
// syntax JavaScript rejects (hex floats, underscores, "inf", "nan") and
// rejects radix integers JavaScript accepts ("0x2").
func jsStringToNumber(s string) float64 {
	s = strings.TrimFunc(s, isECMAScriptWhitespace)
	if s == "" {
		return 0
	}
	if jsNonDecimalLiteral.MatchString(s) {
		base := map[byte]int{'x': 16, 'o': 8, 'b': 2}[s[1]|0x20]
		n, ok := new(big.Int).SetString(s[2:], base)
		if !ok {
			return math.NaN()
		}
		f, _ := new(big.Float).SetInt(n).Float64()
		return f
	}
	if !jsDecimalLiteral.MatchString(s) {
		return math.NaN()
	}
	switch strings.TrimLeft(s, "+-") {
	case "Infinity":
		if s[0] == '-' {
			return math.Inf(-1)
		}
		return math.Inf(1)
	}
	// ParseFloat returns ±Inf with ErrRange on overflow, matching
	// JavaScript, and the grammar was already checked above.
	f, _ := strconv.ParseFloat(s, 64)
	return f
}

// isECMAScriptWhitespace reports the WhiteSpace and LineTerminator code
// points that StringToNumber trims. It differs from unicode.IsSpace, which
// includes U+0085 and excludes U+FEFF.
func isECMAScriptWhitespace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', '\u00a0', '\ufeff',
		'\u2028', '\u2029':
		return true
	}
	return unicode.Is(unicode.Zs, r)
}
