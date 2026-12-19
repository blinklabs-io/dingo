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
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// errInvalidAdditionalUtxo reports an additionalUtxoSet entry that does not
// describe a UTxO in the Ogmios v5 format.
var errInvalidAdditionalUtxo = errors.New("invalid additionalUtxoSet entry")

// ogmiosTxIn is the input half of an Ogmios v5 additionalUtxoSet entry.
type ogmiosTxIn struct {
	TxID  string     `json:"txId"`
	Index *txInIndex `json:"index"`
}

// txInIndex is a transaction output index. Clients that serialize integers
// as strings send "0" where Ogmios sends 0, so both forms decode.
type txInIndex uint32

func (i *txInIndex) UnmarshalJSON(data []byte) error {
	text := string(data)
	if unquoted, err := strconv.Unquote(text); err == nil {
		text = unquoted
	}
	// ParseUint refuses a sign, fraction, exponent or value over uint32.
	value, err := strconv.ParseUint(text, 10, 32)
	if err != nil {
		return fmt.Errorf("index must be a uint32: %q", string(data))
	}
	*i = txInIndex(value)
	return nil
}

// ogmiosValue is an Ogmios v5 output value. Asset keys are a hex policy ID,
// optionally followed by "." and the hex asset name.
type ogmiosValue struct {
	Coins  *json.Number           `json:"coins"`
	Assets map[string]json.Number `json:"assets"`
}

// ogmiosTxOut is the output half of an Ogmios v5 additionalUtxoSet entry.
// Script is either an object mapping one language key to the script --
// "plutus:v1", "plutus:v2" or "plutus:v3" to the hex script, CBOR-wrapped as
// a transaction witness carries it, or "native" to an Ogmios native script
// object -- or the hex CBOR of a [language, script] reference script, the
// form Blaze sends. Address is a string, or an empty object when the client
// could not serialize it; DatumHashSnake is the snake_case spelling of
// DatumHash that Blaze sends.
type ogmiosTxOut struct {
	Address        json.RawMessage `json:"address"`
	Value          ogmiosValue     `json:"value"`
	DatumHash      *string         `json:"datumHash"`
	DatumHashSnake *string         `json:"datum_hash"`
	Datum          *string         `json:"datum"`
	Script         json.RawMessage `json:"script"`
}

var ogmiosScriptRefTypes = map[string]uint{
	"plutus:v1": lcommon.ScriptRefTypePlutusV1,
	"plutus:v2": lcommon.ScriptRefTypePlutusV2,
	"plutus:v3": lcommon.ScriptRefTypePlutusV3,
}

// parseAdditionalUtxoSet decodes the additionalUtxoSet of an evaluation
// request: an array of [txIn, txOut] pairs.
func parseAdditionalUtxoSet(
	entries []json.RawMessage,
) ([]lcommon.Utxo, error) {
	utxos := make([]lcommon.Utxo, 0, len(entries))
	for i, entry := range entries {
		utxo, err := parseAdditionalUtxo(entry)
		if err != nil {
			return nil, fmt.Errorf(
				"%w %d: %w",
				errInvalidAdditionalUtxo,
				i,
				err,
			)
		}
		utxos = append(utxos, utxo)
	}
	return utxos, nil
}

func parseAdditionalUtxo(entry json.RawMessage) (lcommon.Utxo, error) {
	var pair []json.RawMessage
	if err := json.Unmarshal(entry, &pair); err != nil || len(pair) != 2 {
		return lcommon.Utxo{}, errors.New("expected a [txIn, txOut] pair")
	}
	var in ogmiosTxIn
	if err := json.Unmarshal(pair[0], &in); err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txIn: %w", err)
	}
	txID, err := hex.DecodeString(in.TxID)
	if err != nil || len(txID) != lcommon.Blake2b256Size || in.Index == nil {
		return lcommon.Utxo{}, errors.New(
			"txIn needs a 32-byte hex txId and an index",
		)
	}
	var out ogmiosTxOut
	decoder := json.NewDecoder(strings.NewReader(string(pair[1])))
	decoder.UseNumber()
	if err := decoder.Decode(&out); err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txOut: %w", err)
	}
	input, err := shelley.NewShelleyTransactionInput(
		hex.EncodeToString(txID),
		int(*in.Index),
	)
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txIn: %w", err)
	}
	if out.addressUnspecified() {
		// Blaze serializes its address object as {}, so the entry names the
		// input and nothing else. The caller resolves it from the ledger or
		// refuses it; a nil Output must never reach evaluation.
		return lcommon.Utxo{Id: input}, nil
	}
	output, err := out.toTransactionOutput()
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txOut: %w", err)
	}
	return lcommon.Utxo{Id: input, Output: output}, nil
}

// addressUnspecified reports an address the client sent as an empty object or
// null, or omitted.
func (o ogmiosTxOut) addressUnspecified() bool {
	trimmed := strings.TrimSpace(string(o.Address))
	return trimmed == "" || trimmed == "null" || trimmed == "{}"
}

// toTransactionOutput builds the output in the Babbage map form and decodes
// it back, so the result carries the CBOR the script context is built from,
// exactly as an output read from the ledger does.
func (o ogmiosTxOut) toTransactionOutput() (lcommon.TransactionOutput, error) {
	var addressText string
	if err := json.Unmarshal(o.Address, &addressText); err != nil {
		return nil, errors.New("address must be a string")
	}
	addr, err := ogmiosAddress(addressText)
	if err != nil {
		return nil, fmt.Errorf("address: %w", err)
	}
	addrBytes, err := addr.Bytes()
	if err != nil {
		return nil, fmt.Errorf("address: %w", err)
	}
	value, err := o.Value.toOutputValue()
	if err != nil {
		return nil, err
	}
	fields := map[uint]any{0: addrBytes, 1: value}
	datumHash := o.DatumHash
	if datumHash == nil {
		datumHash = o.DatumHashSnake
	}
	if datumHash != nil && o.Datum != nil {
		return nil, errors.New("datumHash and datum are exclusive")
	}
	if datumHash != nil {
		hash, err := hex.DecodeString(*datumHash)
		if err != nil || len(hash) != lcommon.Blake2b256Size {
			return nil, errors.New("datumHash must be 32 bytes of hex")
		}
		fields[2] = []any{babbage.DatumOptionTypeHash, hash}
	}
	if o.Datum != nil {
		datum, err := hex.DecodeString(*o.Datum)
		if err != nil || len(datum) == 0 {
			return nil, errors.New("datum must be hex CBOR")
		}
		fields[2] = []any{
			babbage.DatumOptionTypeData,
			cbor.WrappedCbor(datum),
		}
	}
	if len(o.Script) > 0 && string(o.Script) != "null" {
		scriptRef, err := ogmiosScriptRef(o.Script)
		if err != nil {
			return nil, err
		}
		fields[3] = cbor.WrappedCbor(scriptRef)
	}
	outputCbor, err := cbor.Encode(fields)
	if err != nil {
		return nil, err
	}
	return babbage.NewBabbageTransactionOutputFromCbor(outputCbor)
}

// ogmiosAddress parses an Ogmios output address, which may be bech32,
// base58 (Byron) or base16.
func ogmiosAddress(text string) (lcommon.Address, error) {
	addr, err := lcommon.NewAddress(text)
	if err == nil {
		return addr, nil
	}
	raw, hexErr := hex.DecodeString(text)
	if hexErr != nil || len(raw) == 0 {
		return lcommon.Address{}, err
	}
	return lcommon.NewAddressFromBytes(raw)
}

// ogmiosScriptRef returns the CBOR of a [language, script] reference script
// from either request form.
func ogmiosScriptRef(raw json.RawMessage) ([]byte, error) {
	var scriptHex string
	if err := json.Unmarshal(raw, &scriptHex); err == nil {
		body, err := hex.DecodeString(scriptHex)
		if err != nil || len(body) == 0 {
			return nil, errors.New("script must be hex")
		}
		var pair []cbor.RawMessage
		used, err := cbor.Decode(body, &pair)
		if err != nil || used != len(body) || len(pair) != 2 {
			return nil, errors.New("script must be CBOR [language, script]")
		}
		return body, nil
	}
	var script map[string]json.RawMessage
	if err := json.Unmarshal(raw, &script); err != nil {
		return nil, errors.New("script must be hex or an object")
	}
	return ogmiosScriptRefFromObject(script)
}

func ogmiosScriptRefFromObject(
	script map[string]json.RawMessage,
) ([]byte, error) {
	if len(script) != 1 {
		return nil, errors.New("script must name exactly one language")
	}
	for language, raw := range script {
		if language == "native" {
			native, err := ogmiosNativeScript(raw, 0)
			if err != nil {
				return nil, fmt.Errorf("native script: %w", err)
			}
			return cbor.Encode(
				[]any{lcommon.ScriptRefTypeNativeScript, native},
			)
		}
		refType, ok := ogmiosScriptRefTypes[language]
		if !ok {
			return nil, fmt.Errorf("unsupported script language %q", language)
		}
		var scriptHex string
		if err := json.Unmarshal(raw, &scriptHex); err != nil {
			return nil, errors.New("script must be hex")
		}
		body, err := hex.DecodeString(scriptHex)
		if err != nil || len(body) == 0 {
			return nil, errors.New("script must be hex")
		}
		return cbor.Encode([]any{refType, body})
	}
	return nil, errors.New("script must name exactly one language")
}

// maxNativeScriptDepth bounds the nesting a supplied native script may use,
// so a request cannot drive the recursion arbitrarily deep.
const maxNativeScriptDepth = 64

// ogmiosNativeScript converts an Ogmios v5 native script to its ledger CBOR
// form: a key hash string is a signature, and an object holds exactly one
// of "all", "any", a decimal m-of-n key, "startsAt" or "expiresAt".
func ogmiosNativeScript(raw json.RawMessage, depth int) ([]any, error) {
	if depth > maxNativeScriptDepth {
		return nil, errors.New("nested too deeply")
	}
	var keyHashHex string
	if err := json.Unmarshal(raw, &keyHashHex); err == nil {
		keyHash, err := hex.DecodeString(keyHashHex)
		if err != nil || len(keyHash) != lcommon.Blake2b224Size {
			return nil, errors.New("signature must be a 28-byte hex key hash")
		}
		return []any{0, keyHash}, nil
	}
	var clause map[string]json.RawMessage
	if err := json.Unmarshal(raw, &clause); err != nil || len(clause) != 1 {
		return nil, errors.New("clause must be a key hash or a one-key object")
	}
	for key, value := range clause {
		switch key {
		case "all", "any":
			scripts, err := ogmiosNativeScripts(value, depth)
			if err != nil {
				return nil, err
			}
			if key == "all" {
				return []any{1, scripts}, nil
			}
			return []any{2, scripts}, nil
		case "startsAt", "expiresAt":
			var slot uint64
			if err := json.Unmarshal(value, &slot); err != nil {
				return nil, fmt.Errorf("%s must be a slot", key)
			}
			if key == "startsAt" {
				return []any{4, slot}, nil
			}
			return []any{5, slot}, nil
		default:
			required, err := strconv.ParseUint(key, 10, 32)
			if err != nil {
				return nil, fmt.Errorf("unknown clause %q", key)
			}
			scripts, err := ogmiosNativeScripts(value, depth)
			if err != nil {
				return nil, err
			}
			return []any{3, required, scripts}, nil
		}
	}
	return nil, errors.New("clause must be a key hash or a one-key object")
}

func ogmiosNativeScripts(raw json.RawMessage, depth int) ([]any, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, errors.New("clause must hold a list of scripts")
	}
	scripts := make([]any, 0, len(items))
	for _, item := range items {
		script, err := ogmiosNativeScript(item, depth+1)
		if err != nil {
			return nil, err
		}
		scripts = append(scripts, script)
	}
	return scripts, nil
}

func (v ogmiosValue) toOutputValue() (mary.MaryTransactionOutputValue, error) {
	if v.Coins == nil {
		return mary.MaryTransactionOutputValue{}, errors.New(
			"value.coins is required",
		)
	}
	coins, err := strconv.ParseUint(v.Coins.String(), 10, 64)
	if err != nil {
		return mary.MaryTransactionOutputValue{}, fmt.Errorf(
			"value.coins: %w",
			err,
		)
	}
	result := mary.MaryTransactionOutputValue{Amount: coins}
	if len(v.Assets) == 0 {
		return result, nil
	}
	assets := make(
		map[lcommon.Blake2b224]map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
	)
	for unit, quantity := range v.Assets {
		policyHex, nameHex, _ := strings.Cut(unit, ".")
		policy, err := hex.DecodeString(policyHex)
		if err != nil || len(policy) != lcommon.Blake2b224Size {
			return result, fmt.Errorf("asset %q: bad policy id", unit)
		}
		name, err := hex.DecodeString(nameHex)
		if err != nil {
			return result, fmt.Errorf("asset %q: bad asset name", unit)
		}
		amount, ok := new(big.Int).SetString(quantity.String(), 10)
		if !ok || amount.Sign() < 0 {
			return result, fmt.Errorf("asset %q: bad quantity", unit)
		}
		policyID := lcommon.NewBlake2b224(policy)
		if assets[policyID] == nil {
			assets[policyID] = make(
				map[cbor.ByteString]lcommon.MultiAssetTypeOutput,
			)
		}
		// "P" and "P." name the same asset, and Ogmios sums the
		// quantities of a repeated asset.
		assetName := cbor.NewByteString(name)
		if prior, ok := assets[policyID][assetName]; ok {
			amount = new(big.Int).Add(prior, amount)
		}
		assets[policyID][assetName] = amount
	}
	multiAsset := lcommon.NewMultiAsset(assets)
	result.Assets = &multiAsset
	return result, nil
}
