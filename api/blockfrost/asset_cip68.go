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
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// CIP-67 asset name labels: the four-byte prefix of a CIP-68 asset name.
var (
	cip68ReferenceLabel = []byte{0x00, 0x06, 0x43, 0xb0} // 100
	cip68Labels         = map[string]string{
		string([]byte{0x00, 0x0d, 0xe1, 0x40}): "nft", // 222
		string([]byte{0x00, 0x14, 0xdf, 0x10}): "ft",  // 333
		string([]byte{0x00, 0x1b, 0xc2, 0x80}): "rft", // 444
	}
)

// cip68ReferenceName returns the name of the reference NFT carrying the
// metadata of a CIP-68 user token, and the token's standard.
func cip68ReferenceName(assetName []byte) ([]byte, string, bool) {
	if len(assetName) < 4 {
		return nil, "", false
	}
	standard, ok := cip68Labels[string(assetName[:4])]
	if !ok {
		return nil, "", false
	}
	ref := append(bytes.Clone(cip68ReferenceLabel), assetName[4:]...)
	return ref, standard, true
}

// cip68Result is the CIP-68 metadata of a user token.
type cip68Result struct {
	standard string
	metadata map[string]any
	version  string
	extra    *string
}

// decimals returns the decimals a fungible (333) or rich-fungible (444)
// token's metadata declares.
func (r cip68Result) decimals() (int, bool) {
	if r.standard != "ft" && r.standard != "rft" {
		return 0, false
	}
	d, ok := r.metadata["decimals"].(int64)
	return int(d), ok
}

// assetCIP68Metadata reads the CIP-68 metadata of a user token from the datum
// of the unspent output holding its label 100 reference NFT, newest first
// when more than one does. ok is false for an asset that is not a CIP-68
// user token or has no valid metadata. The lookup runs in txn: it goes from
// the reference NFT's identity through its holdings to the live ones, all by
// index, so it stays cheap for an extended address listing that runs it once
// per held token.
func (a *NodeAdapter) assetCIP68Metadata(
	ctx context.Context,
	txn *database.Txn,
	policyID []byte,
	assetName []byte,
) (cip68Result, bool, error) {
	refName, standard, ok := cip68ReferenceName(assetName)
	if !ok {
		return cip68Result{}, false, nil
	}
	outputs, err := a.db().UtxosByAssets(ctx, policyID, refName, txn)
	if err != nil {
		return cip68Result{}, false, fmt.Errorf(
			"get outputs of reference NFT %x%x: %w", policyID, refName, err,
		)
	}
	slices.SortStableFunc(outputs, func(x, y models.Utxo) int {
		if c := cmp.Compare(y.AddedSlot, x.AddedSlot); c != 0 {
			return c
		}
		return cmp.Compare(y.ID, x.ID)
	})
	for i := range outputs {
		output, err := outputs[i].Decode()
		if err != nil {
			return cip68Result{}, false, fmt.Errorf(
				"decode output holding reference NFT %x%x: %w",
				policyID, refName, err,
			)
		}
		var datum []byte
		if inline := output.Datum(); inline != nil {
			datum = inline.Cbor()
		} else if hash := output.DatumHash(); hash != nil {
			datum, err = a.witnessedDatum(*hash, txn)
			if err != nil {
				return cip68Result{}, false, err
			}
		}
		if len(datum) == 0 {
			continue
		}
		metadata, version, extra, ok := cip68Metadata(datum, standard)
		if !ok {
			return cip68Result{}, false, nil
		}
		return cip68Result{
			standard: standard,
			metadata: metadata,
			version:  version,
			extra:    extra,
		}, true, nil
	}
	return cip68Result{}, false, nil
}

// witnessedDatum returns the datum a transaction witnessed for hash, or nil.
func (a *NodeAdapter) witnessedDatum(
	hash lcommon.Blake2b256,
	txn *database.Txn,
) ([]byte, error) {
	stored, err := a.db().Metadata().GetDatum(hash, txn.Metadata())
	if err != nil {
		return nil, fmt.Errorf("get datum %x: %w", hash.Bytes(), err)
	}
	if stored == nil {
		return nil, nil
	}
	return stored.RawDatum, nil
}

// populateAssetCIP68Metadata fills the metadata of a CIP-68 user token,
// reporting whether it did.
func (a *NodeAdapter) populateAssetCIP68Metadata(
	ctx context.Context,
	txn *database.Txn,
	info *AssetInfo,
	policyID []byte,
	assetName []byte,
) (bool, error) {
	result, ok, err := a.assetCIP68Metadata(ctx, txn, policyID, assetName)
	if err != nil || !ok {
		return false, err
	}
	var onchain any = result.metadata
	info.OnchainMetadata = &onchain
	info.OnchainMetadataStandard = &result.version
	info.OnchainMetadataExtra = result.extra
	return true, nil
}

// cip68Field is how a metadata property is decoded for a token standard.
// Properties outside the standard keep the hex CBOR of their value.
type cip68Field struct {
	kind  string // "bytes", "number" or "array"
	items map[string]cip68Field
}

var cip68FileFields = map[string]cip68Field{
	"name":      {kind: "bytes"},
	"mediaType": {kind: "bytes"},
	"src":       {kind: "bytes"},
}

var cip68Fields = map[string]map[string]cip68Field{
	"ft": {
		"name":        {kind: "bytes"},
		"description": {kind: "bytes"},
		"ticker":      {kind: "bytes"},
		"url":         {kind: "bytes"},
		"logo":        {kind: "bytes"},
		"decimals":    {kind: "number"},
	},
	"nft": {
		"name":        {kind: "bytes"},
		"image":       {kind: "bytes"},
		"mediaType":   {kind: "bytes"},
		"description": {kind: "bytes"},
		"files":       {kind: "array", items: cip68FileFields},
	},
	"rft": {
		"name":        {kind: "bytes"},
		"image":       {kind: "bytes"},
		"mediaType":   {kind: "bytes"},
		"description": {kind: "bytes"},
		"decimals":    {kind: "number"},
		"files":       {kind: "array", items: cip68FileFields},
	},
}

// cip68Metadata reads the metadata a CIP-68 reference datum carries,
// Constr[metadata, version, extra?], the way Blockfrost renders it
// (blockfrost-utils getMetadataFromOutputDatum, then the openapi
// validateCIP68Metadata). ok is false when the datum is not one, or the
// metadata does not satisfy the standard, in which case Blockfrost falls
// back to CIP-25.
func cip68Metadata(
	datum []byte,
	standard string,
) (metadata map[string]any, version string, extra *string, ok bool) {
	fields, err := plutusConstrFields(datum)
	if err != nil || len(fields) < 2 {
		return nil, "", nil, false
	}
	pairs, err := cborMapPairs(fields[0])
	if err != nil {
		return nil, "", nil, false
	}
	ver, isInt := cborSafeInteger(fields[1])
	if !isInt || ver > 3 {
		return nil, "", nil, false
	}
	scheme := cip68Fields[standard]
	metadata = make(map[string]any, len(pairs))
	// Blockfrost looks a key's value up by the key, which yields the first
	// value of a repeated key, then assigns it to the rendered key, so of two
	// distinct keys rendering alike (text "ab" and bytes 0xab) the later wins.
	seen := make(map[string]struct{}, len(pairs))
	for _, pair := range pairs {
		key, err := cip68Key(pair[0])
		if err != nil {
			return nil, "", nil, false
		}
		identity := cip68KeyIdentity(pair[0])
		if _, dup := seen[identity]; dup {
			continue
		}
		seen[identity] = struct{}{}
		field, known := scheme[key]
		value, converted := any(nil), false
		if known {
			value, converted = convertCIP68Value(pair[1], field)
		}
		if !converted {
			value = hex.EncodeToString(pair[1])
		}
		metadata[key] = value
	}
	if !validCIP68Metadata(metadata, standard) {
		return nil, "", nil, false
	}
	if len(fields) > 2 {
		e := hex.EncodeToString(fields[2])
		extra = &e
	}
	return metadata, "CIP68v" + strconv.FormatInt(ver, 10), extra, true
}

// cip68KeyIdentity names a map key by its CBOR type and decoded value, the
// identity Blockfrost's lookup compares, so two encodings of one key (a
// chunked and a definite byte string, say) are one key.
func cip68KeyIdentity(raw []byte) string {
	if b, err := cborBytes(raw); err == nil {
		return "b:" + string(b)
	}
	if n, ok := cborSafeInteger(raw); ok {
		return "i:" + strconv.FormatInt(n, 10)
	}
	var s string
	if _, err := cbor.Decode(raw, &s); err == nil {
		return "t:" + s
	}
	return "r:" + string(raw)
}

func cip68Key(raw []byte) (string, error) {
	if b, err := cborBytes(raw); err == nil {
		return utf8OrHex(b), nil
	}
	if n, ok := cborSafeInteger(raw); ok {
		return strconv.FormatInt(n, 10), nil
	}
	var s string
	if _, err := cbor.Decode(raw, &s); err == nil {
		return s, nil
	}
	return "", errors.New("unsupported metadata key")
}

func convertCIP68Value(raw []byte, field cip68Field) (any, bool) {
	switch field.kind {
	case "number":
		n, ok := cborSafeInteger(raw)
		return n, ok
	case "bytes":
		if b, err := cborBytes(raw); err == nil {
			return utf8OrHex(b), true
		}
		// CIP-68 v3 splits long strings into a list of chunks.
		items, err := cborArrayItems(raw)
		if err != nil {
			return nil, false
		}
		var joined []byte
		for _, item := range items {
			b, err := cborBytes(item)
			if err != nil {
				return nil, false
			}
			joined = append(joined, b...)
		}
		return utf8OrHex(joined), true
	case "array":
		items, err := cborArrayItems(raw)
		if err != nil {
			return nil, false
		}
		ret := make([]any, 0, len(items))
		for _, item := range items {
			value, ok := convertCIP68Map(item, field.items)
			if !ok {
				return nil, false
			}
			ret = append(ret, value)
		}
		return ret, true
	}
	return nil, false
}

// convertCIP68Map converts a nested map whose every key the scheme names;
// any other key fails the whole value, as it does in blockfrost-utils.
func convertCIP68Map(raw []byte, scheme map[string]cip68Field) (any, bool) {
	pairs, err := cborMapPairs(raw)
	if err != nil {
		return nil, false
	}
	ret := make(map[string]any, len(pairs))
	seen := make(map[string]struct{}, len(pairs))
	for _, pair := range pairs {
		key, err := cip68Key(pair[0])
		if err != nil {
			return nil, false
		}
		identity := cip68KeyIdentity(pair[0])
		if _, dup := seen[identity]; dup {
			continue
		}
		seen[identity] = struct{}{}
		field, known := scheme[key]
		if !known {
			return nil, false
		}
		value, ok := convertCIP68Value(pair[1], field)
		if !ok {
			return nil, false
		}
		ret[key] = value
	}
	return ret, true
}

// validCIP68Metadata applies the Blockfrost OpenAPI schemas
// asset_onchain_metadata_cip68_{nft_222,ft_333,rft_444}.
func validCIP68Metadata(metadata map[string]any, standard string) bool {
	isString := func(key string, required bool) bool {
		v, present := metadata[key]
		if !present {
			return !required
		}
		_, ok := v.(string)
		return ok
	}
	isNumber := func(key string) bool {
		v, present := metadata[key]
		if !present {
			return true
		}
		_, ok := v.(int64)
		return ok
	}
	switch standard {
	case "ft":
		return isString("name", true) && isString("description", true) &&
			isString("logo", false) && isString("ticker", false) &&
			isNumber("decimals")
	case "nft", "rft":
		if !isString("name", true) || !isString("image", true) ||
			!isString("description", false) || !isString("mediaType", false) {
			return false
		}
		if standard == "rft" && !isNumber("decimals") {
			return false
		}
		files, present := metadata["files"]
		if !present {
			return true
		}
		list, ok := files.([]any)
		if !ok {
			return false
		}
		for _, file := range list {
			entry, ok := file.(map[string]any)
			if !ok {
				return false
			}
			for _, key := range []string{"mediaType", "src"} {
				if _, ok := entry[key].(string); !ok {
					return false
				}
			}
			if name, present := entry["name"]; present {
				if _, ok := name.(string); !ok {
					return false
				}
			}
		}
		return true
	}
	return false
}

func utf8OrHex(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	return hex.EncodeToString(b)
}

// maxSafeInteger is the largest integer a JavaScript number holds exactly;
// the CBOR decoder Blockfrost uses yields a number only up to it.
const maxSafeInteger = 1<<53 - 1

func cborSafeInteger(raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	if major := raw[0] & cbor.CborTypeMask; major != 0x00 && major != 0x20 {
		return 0, false
	}
	var n big.Int
	if _, err := cbor.Decode(raw, &n); err != nil {
		return 0, false
	}
	if n.CmpAbs(big.NewInt(maxSafeInteger)) > 0 {
		return 0, false
	}
	return n.Int64(), true
}

func cborBytes(raw []byte) ([]byte, error) {
	if len(raw) == 0 || raw[0]&cbor.CborTypeMask != cbor.CborTypeByteString {
		return nil, errors.New("not a byte string")
	}
	var b []byte
	if _, err := cbor.Decode(raw, &b); err != nil {
		return nil, err
	}
	return b, nil
}

// plutusConstrFields returns the raw fields of a Plutus constructor.
func plutusConstrFields(raw []byte) ([][]byte, error) {
	r := cborItemReader{data: raw}
	major, tag, _, err := r.head()
	if err != nil || major != 0xc0 {
		return nil, errors.New("not a constructor")
	}
	switch {
	case tag >= 121 && tag <= 127, tag >= 1280 && tag <= 1400:
		return cborArrayItems(raw[r.pos:])
	case tag == 102:
		parts, err := cborArrayItems(raw[r.pos:])
		if err != nil || len(parts) != 2 {
			return nil, errors.New("malformed general constructor")
		}
		return cborArrayItems(parts[1])
	}
	return nil, errors.New("not a constructor")
}

func cborArrayItems(raw []byte) ([][]byte, error) {
	r := cborItemReader{data: raw}
	major, count, indefinite, err := r.head()
	if err != nil || major != cbor.CborTypeArray {
		return nil, errors.New("not an array")
	}
	var items [][]byte
	for i := uint64(0); indefinite || i < count; i++ {
		if indefinite && r.atBreak() {
			break
		}
		item, err := r.item()
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, nil
}

func cborMapPairs(raw []byte) ([][2][]byte, error) {
	r := cborItemReader{data: raw}
	major, count, indefinite, err := r.head()
	if err != nil || major != cbor.CborTypeMap {
		return nil, errors.New("not a map")
	}
	var pairs [][2][]byte
	for i := uint64(0); indefinite || i < count; i++ {
		if indefinite && r.atBreak() {
			break
		}
		key, err := r.item()
		if err != nil {
			return nil, err
		}
		value, err := r.item()
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, [2][]byte{key, value})
	}
	return pairs, nil
}

// cborItemReader walks CBOR item boundaries without decoding values, so a
// value's original encoding is what Blockfrost's hex output reproduces.
type cborItemReader struct {
	data []byte
	pos  int
}

func (r *cborItemReader) remaining() uint64 {
	return uint64(len(r.data) - r.pos) //nolint:gosec // pos never passes len
}

func (r *cborItemReader) atBreak() bool {
	return r.pos < len(r.data) && r.data[r.pos] == 0xff
}

// head reads an item header: major type, argument, and whether the length
// is indefinite.
func (r *cborItemReader) head() (byte, uint64, bool, error) {
	if r.pos >= len(r.data) {
		return 0, 0, false, errors.New("unexpected end of CBOR")
	}
	first := r.data[r.pos]
	r.pos++
	major, info := first&0xe0, first&0x1f
	switch {
	case info < 24:
		return major, uint64(info), false, nil
	case info <= 27:
		size := 1 << (info - 24)
		if r.pos+size > len(r.data) {
			return 0, 0, false, errors.New("unexpected end of CBOR")
		}
		var arg uint64
		for _, b := range r.data[r.pos : r.pos+size] {
			arg = arg<<8 | uint64(b)
		}
		r.pos += size
		return major, arg, false, nil
	case info == 31 && major >= 0x40 && major <= 0xa0:
		return major, 0, true, nil
	}
	return 0, 0, false, errors.New("unsupported CBOR header")
}

// item returns the raw bytes of the next whole item.
func (r *cborItemReader) item() ([]byte, error) {
	start := r.pos
	if err := r.skip(0); err != nil {
		return nil, err
	}
	return r.data[start:r.pos], nil
}

// maxCBORDepth bounds nesting, which a datum controls.
const maxCBORDepth = 64

func (r *cborItemReader) skip(depth int) error {
	if depth > maxCBORDepth {
		return errors.New("CBOR nested too deeply")
	}
	major, arg, indefinite, err := r.head()
	if err != nil {
		return err
	}
	switch major {
	case 0x00, 0x20, 0xe0:
		return nil
	case 0x40, 0x60:
		if indefinite {
			for !r.atBreak() {
				if err := r.skip(depth + 1); err != nil {
					return err
				}
			}
			r.pos++
			return nil
		}
		if arg > r.remaining() {
			return errors.New("unexpected end of CBOR")
		}
		r.pos += int(arg) //nolint:gosec // arg is at most the bytes remaining
		return nil
	case 0x80, 0xa0:
		per := uint64(1)
		if major == 0xa0 {
			per = 2
		}
		if indefinite {
			for !r.atBreak() {
				for range per {
					if err := r.skip(depth + 1); err != nil {
						return err
					}
				}
			}
			if r.pos >= len(r.data) {
				return errors.New("unexpected end of CBOR")
			}
			r.pos++
			return nil
		}
		// Every item takes at least one byte.
		if arg > r.remaining() {
			return errors.New("unexpected end of CBOR")
		}
		for range arg * per {
			if err := r.skip(depth + 1); err != nil {
				return err
			}
		}
		return nil
	case 0xc0:
		return r.skip(depth + 1)
	}
	return errors.New("unsupported CBOR major type")
}
