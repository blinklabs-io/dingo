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
	"math/big"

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

	var (
		policy   lcommon.MetaMap
		assetKey lcommon.TransactionMetadatum
		standard string
	)
	switch cip25Version(topMap) {
	case 1:
		policy, ok = cip25MapValue(topMap, lcommon.MetaText{Value: policyIDHex})
		assetKey = lcommon.MetaText{Value: string(assetName)}
		standard = onchainMetadataStandardCIP25v1
	case 2:
		policyIDBytes, err := hex.DecodeString(policyIDHex)
		if err != nil {
			return nil, "", false
		}
		policy, ok = cip25MapValue(topMap, lcommon.MetaBytes{Value: policyIDBytes})
		assetKey = lcommon.MetaBytes{Value: assetName}
		standard = onchainMetadataStandardCIP25v2
	}
	if !ok {
		return nil, "", false
	}
	value, ok := cip25Value(policy, assetKey)
	if !ok {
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

// cip25Version returns 2 when the label's "version" is the integer 2, the
// value CIP-25 gives version 2, and 1 otherwise: version 1 is the default
// and the standard defines no other version.
func cip25Version(label lcommon.MetaMap) int {
	v, ok := cip25Value(label, lcommon.MetaText{Value: "version"})
	if !ok {
		return 1
	}
	if n, ok := v.(lcommon.MetaInt); ok && n.Value != nil &&
		n.Value.Cmp(big.NewInt(2)) == 0 {
		return 2
	}
	return 1
}
