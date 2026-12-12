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

package ogmios

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// jsonInteger writes an arbitrary-precision integer as a bare JSON number, so
// quantities above 2^53 reach the client exactly.
type jsonInteger struct{ value *big.Int }

func (i jsonInteger) MarshalJSON() ([]byte, error) {
	if i.value == nil {
		return []byte("0"), nil
	}
	return []byte(i.value.String()), nil
}

func lovelace(value *big.Int) map[string]any {
	return map[string]any{
		"ada": map[string]any{"lovelace": jsonInteger{value}},
	}
}

func lovelaceUint(value uint64) map[string]any {
	return lovelace(new(big.Int).SetUint64(value))
}

// encodeValue renders a coin and multi-asset as the Value schema: ADA under
// "ada.lovelace" and each policy's assets keyed by hex asset name.
func encodeValue(
	coin *big.Int,
	assets *lcommon.MultiAsset[lcommon.MultiAssetTypeOutput],
) map[string]any {
	ret := lovelace(coin)
	if assets == nil {
		return ret
	}
	for _, policy := range assets.Policies() {
		tokens := make(map[string]any)
		for _, name := range assets.Assets(policy) {
			tokens[hex.EncodeToString(name)] = jsonInteger{
				assets.Asset(policy, name),
			}
		}
		ret[hex.EncodeToString(policy.Bytes())] = tokens
	}
	return ret
}

func encodeOutputReference(input lcommon.TransactionInput) map[string]any {
	return map[string]any{
		"transaction": map[string]any{"id": input.Id().String()},
		"index":       input.Index(),
	}
}

func encodeOutputReferences(
	inputs []lcommon.TransactionInput,
) []map[string]any {
	ret := make([]map[string]any, 0, len(inputs))
	for _, input := range inputs {
		ret = append(ret, encodeOutputReference(input))
	}
	return ret
}

// encodeTransactionOutput renders an output as the TransactionOutput schema.
func encodeTransactionOutput(
	output lcommon.TransactionOutput,
) (map[string]any, error) {
	ret := map[string]any{
		"address": output.Address().String(),
		"value":   encodeValue(output.Amount(), output.Assets()),
	}
	if datum := output.Datum(); datum != nil {
		raw, err := datum.MarshalCBOR()
		if err != nil {
			return nil, fmt.Errorf("encode output datum: %w", err)
		}
		ret["datum"] = hex.EncodeToString(raw)
	} else if hash := output.DatumHash(); hash != nil {
		ret["datumHash"] = hash.String()
	}
	if script := output.ScriptRef(); script != nil {
		encoded, err := encodeScript(script)
		if err != nil {
			return nil, err
		}
		ret["script"] = encoded
	}
	return ret, nil
}

func encodeTransactionOutputs(
	outputs []lcommon.TransactionOutput,
) ([]map[string]any, error) {
	ret := make([]map[string]any, 0, len(outputs))
	for _, output := range outputs {
		encoded, err := encodeTransactionOutput(output)
		if err != nil {
			return nil, err
		}
		ret = append(ret, encoded)
	}
	return ret, nil
}

// encodeScript renders a script as the Script schema. Ogmios includes the
// CBOR of native scripts in error payloads, so it is always set here.
func encodeScript(script lcommon.Script) (map[string]any, error) {
	switch s := script.(type) {
	case lcommon.NativeScript:
		return encodeNativeScriptWithCbor(&s)
	case *lcommon.NativeScript:
		return encodeNativeScriptWithCbor(s)
	case lcommon.PlutusV1Script:
		return plutusScript("plutus:v1", s.RawScriptBytes()), nil
	case *lcommon.PlutusV1Script:
		return plutusScript("plutus:v1", s.RawScriptBytes()), nil
	case lcommon.PlutusV2Script:
		return plutusScript("plutus:v2", s.RawScriptBytes()), nil
	case *lcommon.PlutusV2Script:
		return plutusScript("plutus:v2", s.RawScriptBytes()), nil
	case lcommon.PlutusV3Script:
		return plutusScript("plutus:v3", s.RawScriptBytes()), nil
	case *lcommon.PlutusV3Script:
		return plutusScript("plutus:v3", s.RawScriptBytes()), nil
	case lcommon.PlutusV4Script:
		return plutusScript("plutus:v4", s.RawScriptBytes()), nil
	case *lcommon.PlutusV4Script:
		return plutusScript("plutus:v4", s.RawScriptBytes()), nil
	}
	return nil, fmt.Errorf("unsupported script type %T", script)
}

func plutusScript(language string, body []byte) map[string]any {
	return map[string]any{
		"language": language,
		"cbor":     hex.EncodeToString(body),
	}
}

func encodeNativeScriptWithCbor(
	script *lcommon.NativeScript,
) (map[string]any, error) {
	clause, err := encodeNativeScript(script, 0)
	if err != nil {
		return nil, err
	}
	raw, err := script.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode native script: %w", err)
	}
	return map[string]any{
		"language": "native",
		"json":     clause,
		"cbor":     hex.EncodeToString(raw),
	}, nil
}

// maxNativeScriptDepth bounds recursion through client-supplied native
// scripts, which otherwise nest without limit.
const maxNativeScriptDepth = 64

// encodeNativeScript renders a native script as Script<Native>. Ogmios names
// a lower time bound "after" and an upper one "before".
func encodeNativeScript(
	script *lcommon.NativeScript,
	depth int,
) (map[string]any, error) {
	if depth > maxNativeScriptDepth {
		return nil, errors.New("native script nested too deeply")
	}
	children := func(scripts []lcommon.NativeScript) ([]any, error) {
		ret := make([]any, 0, len(scripts))
		for i := range scripts {
			child, err := encodeNativeScript(&scripts[i], depth+1)
			if err != nil {
				return nil, err
			}
			ret = append(ret, child)
		}
		return ret, nil
	}
	switch item := script.Item().(type) {
	case *lcommon.NativeScriptPubkey:
		return map[string]any{
			"clause": "signature",
			"from":   hex.EncodeToString(item.Hash),
		}, nil
	case *lcommon.NativeScriptAll:
		from, err := children(item.Scripts)
		if err != nil {
			return nil, err
		}
		return map[string]any{"clause": "all", "from": from}, nil
	case *lcommon.NativeScriptAny:
		from, err := children(item.Scripts)
		if err != nil {
			return nil, err
		}
		return map[string]any{"clause": "any", "from": from}, nil
	case *lcommon.NativeScriptNofK:
		from, err := children(item.Scripts)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"clause":  "some",
			"atLeast": item.N,
			"from":    from,
		}, nil
	case *lcommon.NativeScriptInvalidBefore:
		return map[string]any{"clause": "after", "slot": item.Slot}, nil
	case *lcommon.NativeScriptInvalidHereafter:
		return map[string]any{"clause": "before", "slot": item.Slot}, nil
	case *lcommon.NativeScriptRequireGuard:
		return map[string]any{
			"clause": "guard",
			"from":   item.Credential.Credential.String(),
		}, nil
	}
	return nil, fmt.Errorf(
		"unsupported native script clause %T",
		script.Item(),
	)
}

// jsonUint64 reads a JSON number that must be a non-negative integer of at
// most 64 bits, rejecting fractions and exponents rather than rounding.
func jsonUint64(raw json.RawMessage) (uint64, error) {
	value, err := parseJSONInteger(raw)
	if err != nil {
		return 0, err
	}
	if value.Sign() < 0 || !value.IsUint64() {
		return 0, fmt.Errorf("%s is not an unsigned 64-bit integer", value)
	}
	return value.Uint64(), nil
}

// parseJSONInteger reads a JSON integer at full precision. Unmarshalling into
// json.Number would also accept a string holding a number, which the Ogmios
// schema rejects.
func parseJSONInteger(raw json.RawMessage) (*big.Int, error) {
	token := bytes.TrimSpace(raw)
	if len(token) == 0 || (token[0] != '-' && (token[0] < '0' || token[0] > '9')) {
		return nil, fmt.Errorf("%s is not a JSON integer", token)
	}
	value, ok := new(big.Int).SetString(string(token), 10)
	if !ok {
		return nil, fmt.Errorf("%s is not a JSON integer", token)
	}
	return value, nil
}
