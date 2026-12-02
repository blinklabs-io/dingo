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
	TxID  string  `json:"txId"`
	Index *uint32 `json:"index"`
}

// ogmiosValue is an Ogmios v5 output value. Asset keys are a hex policy ID,
// optionally followed by "." and the hex asset name.
type ogmiosValue struct {
	Coins  *json.Number           `json:"coins"`
	Assets map[string]json.Number `json:"assets"`
}

// ogmiosTxOut is the output half of an Ogmios v5 additionalUtxoSet entry.
// Script maps one language key ("plutus:v1", "plutus:v2", "plutus:v3") to
// the hex script, CBOR-wrapped as a transaction witness carries it.
type ogmiosTxOut struct {
	Address   string            `json:"address"`
	Value     ogmiosValue       `json:"value"`
	DatumHash *string           `json:"datumHash"`
	Datum     *string           `json:"datum"`
	Script    map[string]string `json:"script"`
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
	output, err := out.toTransactionOutput()
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txOut: %w", err)
	}
	input, err := shelley.NewShelleyTransactionInput(
		hex.EncodeToString(txID),
		int(*in.Index),
	)
	if err != nil {
		return lcommon.Utxo{}, fmt.Errorf("txIn: %w", err)
	}
	return lcommon.Utxo{Id: input, Output: output}, nil
}

// toTransactionOutput builds the output in the Babbage map form and decodes
// it back, so the result carries the CBOR the script context is built from,
// exactly as an output read from the ledger does.
func (o ogmiosTxOut) toTransactionOutput() (lcommon.TransactionOutput, error) {
	addr, err := lcommon.NewAddress(o.Address)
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
	if o.DatumHash != nil && o.Datum != nil {
		return nil, errors.New("datumHash and datum are exclusive")
	}
	if o.DatumHash != nil {
		hash, err := hex.DecodeString(*o.DatumHash)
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
	if len(o.Script) > 0 {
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

func ogmiosScriptRef(script map[string]string) ([]byte, error) {
	if len(script) != 1 {
		return nil, errors.New("script must name exactly one language")
	}
	for language, scriptHex := range script {
		refType, ok := ogmiosScriptRefTypes[language]
		if !ok {
			return nil, fmt.Errorf("unsupported script language %q", language)
		}
		body, err := hex.DecodeString(scriptHex)
		if err != nil || len(body) == 0 {
			return nil, errors.New("script must be hex")
		}
		return cbor.Encode([]any{refType, body})
	}
	return nil, errors.New("script must name exactly one language")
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
		assets[policyID][cbor.NewByteString(name)] = amount
	}
	multiAsset := lcommon.NewMultiAsset(assets)
	result.Assets = &multiAsset
	return result, nil
}
