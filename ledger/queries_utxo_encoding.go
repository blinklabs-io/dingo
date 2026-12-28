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

package ledger

import (
	"errors"
	"fmt"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
)

// Map-form output keys, as the Babbage CDDL numbers them.
const (
	txOutKeyAddress   = 0
	txOutKeyValue     = 1
	txOutKeyDatum     = 2
	txOutKeyScriptRef = 3
)

const cborTagEncodedCbor = 24

// ledgerTransactionOutput is a stored transaction output carrying the bytes
// cardano-ledger serializes it as from its UTxO state. Cbor and MarshalCBOR
// both return those bytes, so a reply encoder that prefers the stored
// encoding writes them too.
type ledgerTransactionOutput struct {
	ledger.TransactionOutput
	encoded []byte
}

func (o *ledgerTransactionOutput) Cbor() []byte {
	return o.encoded
}

func (o *ledgerTransactionOutput) MarshalCBOR() ([]byte, error) {
	return o.encoded, nil
}

// localStateQueryTransactionOutput re-encodes the stored transaction output
// as cardano-ledger serializes it from its UTxO state, whatever form its
// transaction or a snapshot import stored. An output with no inline datum and
// no reference script is the legacy array [address, value] or [address,
// value, datum hash], even when its transaction used the post-Alonzo map
// form; any other output is the map, keys in order. The value is the coin
// alone without tokens, else [coin, multiasset] as MultiAsset.MarshalCBOR
// writes it: policies and asset names in the ledger's Map key order, which
// compares bytes lexicographically (Ord AssetName in Cardano.Ledger.Mary.Value)
// where deterministic CBOR puts a shorter key first, and a map of more than
// 23 entries indefinite-length.
//
// The ledger holds the address, a datum hash and a Plutus script as plain
// bytes and writes each with a minimal byte string head, whatever head the
// transaction used (EncCBOR CompactAddr, Datum and AlonzoScript; the
// reference script is encodeNestedCbor in Cardano.Ledger.Babbage.TxOut). An
// inline datum and a native script are memoized, so their bytes are kept.
// The address bytes are those eras.LedgerAddress derives, not the
// transaction's.
//
// A Byron output is stored in its Byron encoding, where the address is the
// CBOR structure itself. Every post-Byron era carries it as a Shelley output
// whose address is a byte string holding that structure
// (translateTxOutByronToShelley in ByronTranslation.hs), so serving the stored
// bytes would put a Byron address where a client decodes bytes.
func localStateQueryTransactionOutput(
	txOut ledger.TransactionOutput,
) (ledger.TransactionOutput, error) {
	encoded, err := encodeLedgerTransactionOutput(txOut)
	if err != nil {
		return nil, fmt.Errorf("encode UTxO query output: %w", err)
	}
	return &ledgerTransactionOutput{
		TransactionOutput: txOut,
		encoded:           encoded,
	}, nil
}

func encodeLedgerTransactionOutput(
	txOut ledger.TransactionOutput,
) ([]byte, error) {
	value, err := encodeLedgerValue(txOut)
	if err != nil {
		return nil, err
	}
	if byronOut, ok := txOut.(*byron.ByronTransactionOutput); ok {
		address, err := cbor.Encode(&byronOut.OutputAddress)
		if err != nil {
			return nil, err
		}
		return joinCborArray(address, value), nil
	}
	stored := txOut.Cbor()
	if len(stored) == 0 {
		return nil, errors.New("output has no stored encoding")
	}
	if stored[0]&cbor.CborTypeMask == cbor.CborTypeMap {
		var fields map[uint]cbor.RawMessage
		if _, err := cbor.Decode(stored, &fields); err != nil {
			return nil, err
		}
		if txOut.Datum() == nil && fields[txOutKeyScriptRef] == nil {
			return legacyLedgerOutput(fields[txOutKeyAddress], value, txOut)
		}
		if err := ledgerOutputMapFields(fields); err != nil {
			return nil, err
		}
		var ret []byte
		count := 0
		for key := range txOutKeyScriptRef + 1 {
			if key == txOutKeyValue || fields[uint(key)] != nil {
				count++
			}
		}
		ret = appendCborHead(ret, 5, uint64(count)) // #nosec G115 -- at most 4
		for key := range txOutKeyScriptRef + 1 {
			field := []byte(fields[uint(key)])
			if key == txOutKeyValue {
				field = value
			} else if field == nil {
				continue
			}
			ret = appendCborHead(ret, 0, uint64(key)) // #nosec G115 -- 0 to 3
			ret = append(ret, field...)
		}
		return ret, nil
	}
	var fields []cbor.RawMessage
	if _, err := cbor.Decode(stored, &fields); err != nil {
		return nil, err
	}
	if len(fields) < 2 {
		return nil, fmt.Errorf("output array has %d fields", len(fields))
	}
	return legacyLedgerOutput(fields[0], value, txOut)
}

// legacyLedgerOutput writes the pre-Babbage array, with the datum hash as a
// third element when the output has one.
func legacyLedgerOutput(
	address []byte,
	value []byte,
	txOut ledger.TransactionOutput,
) ([]byte, error) {
	if len(address) == 0 {
		return nil, errors.New("output has no address")
	}
	address, err := ledgerAddressField(address)
	if err != nil {
		return nil, fmt.Errorf("output address: %w", err)
	}
	datumHash := txOut.DatumHash()
	if datumHash == nil {
		return joinCborArray(address, value), nil
	}
	hash, err := cbor.Encode(datumHash)
	if err != nil {
		return nil, err
	}
	return joinCborArray(address, value, hash), nil
}

// ledgerOutputMapFields rewrites the address, datum option and reference
// script of a map-form output in place as the ledger writes them.
func ledgerOutputMapFields(fields map[uint]cbor.RawMessage) error {
	address, ok := fields[txOutKeyAddress]
	if !ok {
		return errors.New("output has no address")
	}
	address, err := ledgerAddressField(address)
	if err != nil {
		return fmt.Errorf("output address: %w", err)
	}
	fields[txOutKeyAddress] = address
	if datum, ok := fields[txOutKeyDatum]; ok {
		datum, err := ledgerDatumOption(datum)
		if err != nil {
			return fmt.Errorf("output datum: %w", err)
		}
		fields[txOutKeyDatum] = datum
	}
	if script, ok := fields[txOutKeyScriptRef]; ok {
		script, err := ledgerScriptRef(script)
		if err != nil {
			return fmt.Errorf("output reference script: %w", err)
		}
		fields[txOutKeyScriptRef] = script
	}
	return nil
}

// ledgerDatumOption writes [0, datum hash] or [1, tag 24 data bytes]. The
// data bytes are the inline datum's memoized encoding and are kept.
func ledgerDatumOption(raw []byte) ([]byte, error) {
	kind, body, err := decodeSum(raw)
	if err != nil {
		return nil, err
	}
	switch kind {
	case 0:
		body, err = minimalByteString(body)
	case 1:
		body, err = minimalNestedCbor(body)
	default:
		return nil, fmt.Errorf("unknown datum option %d", kind)
	}
	if err != nil {
		return nil, err
	}
	return joinCborArray(appendCborHead(nil, 0, kind), body), nil
}

// ledgerScriptRef writes tag 24 around the script's encoding [0, native
// script] or [language, script bytes]. The native script is memoized and
// keeps its bytes; Plutus script bytes are re-headed.
func ledgerScriptRef(raw []byte) ([]byte, error) {
	script, err := nestedCborPayload(raw)
	if err != nil {
		return nil, err
	}
	kind, body, err := decodeSum(script)
	if err != nil {
		return nil, err
	}
	switch kind {
	case 0:
	case 1, 2, 3, 4:
		body, err = minimalByteString(body)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unknown script type %d", kind)
	}
	return encodeNestedCbor(
		joinCborArray(appendCborHead(nil, 0, kind), body),
	), nil
}

// decodeSum splits a two-element [kind, body] array.
func decodeSum(raw []byte) (uint64, []byte, error) {
	var fields []cbor.RawMessage
	if _, err := cbor.Decode(raw, &fields); err != nil {
		return 0, nil, err
	}
	if len(fields) != 2 {
		return 0, nil, fmt.Errorf("sum has %d fields", len(fields))
	}
	var kind uint64
	if _, err := cbor.Decode(fields[0], &kind); err != nil {
		return 0, nil, err
	}
	return kind, fields[1], nil
}

// minimalByteString re-encodes a CBOR byte string, definite or chunked,
// with the shortest definite-length head for its payload.
func minimalByteString(raw []byte) ([]byte, error) {
	var payload []byte
	if _, err := cbor.Decode(raw, &payload); err != nil {
		return nil, err
	}
	ret := appendCborHead(nil, 2, uint64(len(payload)))
	return append(ret, payload...), nil
}

// ledgerAddressField re-encodes an output's address byte string with the
// bytes the ledger holds for it, which drop what a pre-Babbage decoder left
// unconsumed and normalize an out-of-range pointer.
func ledgerAddressField(raw []byte) ([]byte, error) {
	var stored []byte
	if _, err := cbor.Decode(raw, &stored); err != nil {
		return nil, err
	}
	address, err := eras.LedgerAddress(stored)
	if err != nil {
		return nil, err
	}
	ret := appendCborHead(nil, 2, uint64(len(address)))
	return append(ret, address...), nil
}

// nestedCborPayload returns the bytes inside tag 24.
func nestedCborPayload(raw []byte) ([]byte, error) {
	var tag cbor.RawTag
	if _, err := cbor.Decode(raw, &tag); err != nil {
		return nil, err
	}
	if tag.Number != cborTagEncodedCbor {
		return nil, fmt.Errorf("tag %d is not encoded CBOR", tag.Number)
	}
	var payload []byte
	if _, err := cbor.Decode(tag.Content, &payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func minimalNestedCbor(raw []byte) ([]byte, error) {
	payload, err := nestedCborPayload(raw)
	if err != nil {
		return nil, err
	}
	return encodeNestedCbor(payload), nil
}

func encodeNestedCbor(payload []byte) []byte {
	ret := appendCborHead(nil, 6, cborTagEncodedCbor)
	ret = appendCborHead(ret, 2, uint64(len(payload)))
	return append(ret, payload...)
}

func encodeLedgerValue(txOut ledger.TransactionOutput) ([]byte, error) {
	amount := txOut.Amount()
	if amount == nil || !amount.IsUint64() {
		return nil, errors.New("output coin is not a uint64")
	}
	value := mary.MaryTransactionOutputValue{
		Amount: amount.Uint64(),
		Assets: txOut.Assets(),
	}
	return value.MarshalCBOR()
}

func joinCborArray(items ...[]byte) []byte {
	ret := appendCborHead(nil, 4, uint64(len(items)))
	for _, item := range items {
		ret = append(ret, item...)
	}
	return ret
}
