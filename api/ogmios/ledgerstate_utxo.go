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
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
)

// UTxOSelection says which outputs a utxo query asks for.
type UTxOSelection int

const (
	// UTxOWhole asks for every unspent output.
	UTxOWhole UTxOSelection = iota
	// UTxOByOutputReference asks for the outputs a request names.
	UTxOByOutputReference
	// UTxOByAddress asks for the outputs paid to the addresses a request
	// names.
	UTxOByAddress
)

// UTxORequest selects the outputs a utxo query returns. Each list holds a
// reference or address once.
type UTxORequest struct {
	Selection        UTxOSelection
	OutputReferences []OutputReference
	Addresses        []lcommon.Address
}

// OutputReference names a transaction output.
type OutputReference struct {
	Transaction lcommon.Blake2b256
	Index       uint32
}

// UTxO is an unspent output and the reference that names it.
type UTxO struct {
	OutputReference
	Output lcommon.TransactionOutput
}

func (l *ledgerState) utxo(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	request, fault := decodeUTxOParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		utxos, err := state.UTxO(ctx, request)
		if err != nil {
			return nil, err
		}
		return encodeUTxOs(utxos)
	})
}

// encodeUTxOs writes the outputs as Ogmios does, in output reference order.
// Unlike a transaction's outputs, these keep a native script's CBOR.
func encodeUTxOs(utxos []UTxO) ([]map[string]any, error) {
	sorted := slices.Clone(utxos)
	slices.SortFunc(sorted, func(a, b UTxO) int {
		return cmp.Or(
			bytes.Compare(a.Transaction[:], b.Transaction[:]),
			cmp.Compare(a.Index, b.Index),
		)
	})
	ret := make([]map[string]any, 0, len(sorted))
	for _, utxo := range sorted {
		encoded, err := encodeTransactionOutput(utxo.Output)
		if err != nil {
			return nil, err
		}
		encoded["transaction"] = map[string]any{
			"id": utxo.Transaction.String(),
		}
		encoded["index"] = utxo.Index
		ret = append(ret, encoded)
	}
	return ret, nil
}

// decodeUTxOParams reads the selection. Ogmios tries output references, then
// addresses, then the whole set, so a request neither of the first two can
// read is answered with the whole-set parser's failure.
func decodeUTxOParams(raw json.RawMessage) (UTxORequest, *rpcError) {
	if len(raw) == 0 || string(raw) == "null" {
		return UTxORequest{}, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return UTxORequest{}, paramsRejected(
			"Error in $.params: parsing utxo failed, expected Object, " +
				"but encountered " + jsonKind(raw),
		)
	}
	if refs, ok := decodeOutputReferences(params["outputReferences"]); ok {
		return UTxORequest{
			Selection:        UTxOByOutputReference,
			OutputReferences: refs,
		}, nil
	}
	if addrs, ok := decodeAddresses(params["addresses"]); ok {
		return UTxORequest{Selection: UTxOByAddress, Addresses: addrs}, nil
	}
	if len(params) > 0 {
		return UTxORequest{}, paramsRejected("Error in $.params: empty")
	}
	return UTxORequest{}, nil
}

func decodeOutputReferences(raw json.RawMessage) ([]OutputReference, bool) {
	var items []json.RawMessage
	if len(raw) == 0 || jsonKind(raw) != "Array" ||
		json.Unmarshal(raw, &items) != nil {
		return nil, false
	}
	refs := make([]OutputReference, 0, len(items))
	seen := make(map[OutputReference]bool, len(items))
	for _, item := range items {
		ref, ok := decodeOutputReference(item)
		if !ok {
			return nil, false
		}
		if !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	return refs, true
}

func decodeOutputReference(raw json.RawMessage) (OutputReference, bool) {
	var ref OutputReference
	var fields struct {
		Transaction map[string]json.RawMessage `json:"transaction"`
		Index       json.RawMessage            `json:"index"`
	}
	if jsonKind(raw) != "Object" || json.Unmarshal(raw, &fields) != nil {
		return ref, false
	}
	var id string
	if field := fields.Transaction["id"]; jsonKind(field) != "String" ||
		json.Unmarshal(field, &id) != nil {
		return ref, false
	}
	hash, err := hex.DecodeString(id)
	if err != nil || len(hash) != lcommon.Blake2b256Size {
		return ref, false
	}
	index, ok := decodeTxIndex(fields.Index)
	if !ok {
		return ref, false
	}
	ref.Transaction = lcommon.NewBlake2b256(hash)
	ref.Index = index
	return ref, true
}

// decodeTxIndex reads an output index as the ledger's 16-bit TxIx: any JSON
// number with an integral value in range, whatever its notation. It reads the
// notation only, so a huge exponent costs nothing.
func decodeTxIndex(raw json.RawMessage) (uint32, bool) {
	if jsonKind(raw) != "Number" {
		return 0, false
	}
	value, ok := word64Of(string(bytes.TrimSpace(raw)))
	if !ok || value > math.MaxUint16 {
		return 0, false
	}
	return uint32(value), true
}

func decodeAddresses(raw json.RawMessage) ([]lcommon.Address, bool) {
	var items []json.RawMessage
	if len(raw) == 0 || jsonKind(raw) != "Array" ||
		json.Unmarshal(raw, &items) != nil {
		return nil, false
	}
	addrs := make([]lcommon.Address, 0, len(items))
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		var text string
		if jsonKind(item) != "String" || json.Unmarshal(item, &text) != nil {
			return nil, false
		}
		addr, ok := decodeAddress(text)
		if !ok {
			return nil, false
		}
		key, err := addr.Bytes()
		if err != nil {
			return nil, false
		}
		if !seen[string(key)] {
			seen[string(key)] = true
			addrs = append(addrs, addr)
		}
	}
	return addrs, true
}

// decodeAddress reads an address as Ogmios does: bech32 under any prefix,
// then base58, then base16, each decoded with the ledger's lenient rule. A
// reward account is not an address the UTxO can hold, so it is refused. A
// later encoding is decoded only when the earlier ones yield no address.
func decodeAddress(text string) (lcommon.Address, bool) {
	if _, data, err := bech32.DecodeNoLimit(text); err == nil {
		if payload, err := bech32.ConvertBits(data, 5, 8, false); err == nil {
			if addr, ok := utxoAddress(payload); ok {
				return addr, true
			}
		}
	}
	if payload, ok := decodeBase58(text); ok {
		if addr, ok := utxoAddress(payload); ok {
			return addr, true
		}
	}
	if payload, err := hex.DecodeString(text); err == nil {
		return utxoAddress(payload)
	}
	return lcommon.Address{}, false
}

func utxoAddress(payload []byte) (lcommon.Address, bool) {
	addr, err := lcommon.NewAddressFromBytesLenient(payload)
	if err != nil {
		return lcommon.Address{}, false
	}
	switch addr.Type() {
	case lcommon.AddressTypeNoneKey, lcommon.AddressTypeNoneScript:
		return lcommon.Address{}, false
	}
	return addr, true
}
