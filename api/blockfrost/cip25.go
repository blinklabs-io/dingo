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
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/labelcodec"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

const (
	// metadataLabelCIP25 is the transaction metadata label reserved for NFT
	// (and general native token) mint metadata by CIP-25.
	metadataLabelCIP25 = 721

	onchainMetadataStandardCIP25v1 = "CIP25v1"
	onchainMetadataStandardCIP25v2 = "CIP25v2"
)

// parseCIP25Metadata extracts the on-chain metadata object for a single asset
// from a transaction's CIP-25 (label 721) metadata CBOR.
//
// The label 721 structure is:
//
//	{ <policy_id>: { <asset_name>: { ...metadata... } }, "version": 1|2 }
//
// CIP-25 v1 keys the policy id as text and the asset by its UTF-8 name as
// text; v2 keys both by their raw bytes. Keys are matched on the CBOR because
// Dingo's JSON form renders a byte-string key as its hex text, which a text
// key holding that hex renders alike. Only the matched value is rendered as
// JSON: a label with no JSON form, such as one whose other entries have keys
// that collide, still carries the metadata of each asset it names.
//
// It returns the metadata, the standard ("CIP25v1" or "CIP25v2"), and whether
// metadata was found. A matched value JSON cannot carry is not found, as the
// transaction metadata endpoints serve such a value as null.
func parseCIP25Metadata(
	label721CBOR []byte,
	policyIDHex string,
	assetName []byte,
) (any, string, bool) {
	if len(label721CBOR) == 0 {
		return nil, "", false
	}
	decoded, err := lcommon.DecodeMetadatumRaw(label721CBOR)
	if err != nil {
		return nil, "", false
	}
	topMap, ok := decoded.(lcommon.MetaMap)
	if !ok {
		return nil, "", false
	}

	policyIDBytes, err := hex.DecodeString(policyIDHex)
	if err != nil {
		return nil, "", false
	}
	assetNameHex := hex.EncodeToString(assetName)

	// Blockfrost's selection: v1 reads the text policy key and the UTF-8
	// asset name, then the hex asset name as text; v2 reads the byte-string
	// keys, then the v1 text keys with no standard.
	var (
		value    lcommon.TransactionMetadatum
		standard string
	)
	switch cip25LabelVersion(topMap) {
	case 1:
		policy, ok := cip25MapValue(topMap, lcommon.MetaText{Value: policyIDHex})
		if !ok {
			return nil, "", false
		}
		if v, ok := cip25Value(policy, lcommon.MetaText{Value: string(assetName)}); ok {
			value = v
		} else if v, ok := cip25Value(policy, lcommon.MetaText{Value: assetNameHex}); ok &&
			cip25Truthy(v) {
			value = v
		} else {
			return nil, "", false
		}
		standard = onchainMetadataStandardCIP25v1
	case 2:
		if policy, ok := cip25MapValue(topMap, lcommon.MetaBytes{Value: policyIDBytes}); ok {
			if v, ok := cip25Value(policy, lcommon.MetaBytes{Value: assetName}); ok &&
				cip25Truthy(v) {
				value = v
				standard = onchainMetadataStandardCIP25v2
				break
			}
		}
		policy, ok := cip25MapValue(topMap, lcommon.MetaText{Value: policyIDHex})
		if !ok {
			return nil, "", false
		}
		v, ok := cip25Value(policy, lcommon.MetaText{Value: string(assetName)})
		if !ok || !cip25Truthy(v) {
			return nil, "", false
		}
		value = v
	default:
		return nil, "", false
	}
	jsonValue, err := labelcodec.MetadatumJSON(value)
	if err != nil {
		return nil, "", false
	}
	var metadata any
	if err := json.Unmarshal([]byte(jsonValue), &metadata); err != nil {
		return nil, "", false
	}
	return metadata, standard, true
}

// cip25Value returns the value under a text or byte-string key; a key of the
// other type with the same content does not match.
func cip25Value(
	m lcommon.MetaMap,
	key lcommon.TransactionMetadatum,
) (lcommon.TransactionMetadatum, bool) {
	for _, pair := range m.Pairs {
		switch k := pair.Key.(type) {
		case lcommon.MetaText:
			if want, ok := key.(lcommon.MetaText); ok && k.Value == want.Value {
				return pair.Value, true
			}
		case lcommon.MetaBytes:
			if want, ok := key.(lcommon.MetaBytes); ok &&
				bytes.Equal(k.Value, want.Value) {
				return pair.Value, true
			}
		}
	}
	return nil, false
}

func cip25MapValue(
	m lcommon.MetaMap,
	key lcommon.TransactionMetadatum,
) (lcommon.MetaMap, bool) {
	v, ok := cip25Value(m, key)
	if !ok {
		return lcommon.MetaMap{}, false
	}
	inner, ok := v.(lcommon.MetaMap)
	return inner, ok
}

// cip25LabelVersion reads the label's "version" through its JSON form, as
// Blockfrost reads it, for cip25Version.
func cip25LabelVersion(label lcommon.MetaMap) float64 {
	v, ok := cip25Value(label, lcommon.MetaText{Value: "version"})
	if !ok {
		return cip25Version(nil)
	}
	raw, err := labelcodec.MetadatumJSON(v)
	if err != nil {
		return 0
	}
	return cip25Version(json.RawMessage(raw))
}

func cip25Truthy(v lcommon.TransactionMetadatum) bool {
	switch m := v.(type) {
	case lcommon.MetaInt:
		return m.Value != nil && m.Value.Sign() != 0
	case lcommon.MetaText:
		return m.Value != ""
	default:
		return true
	}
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
