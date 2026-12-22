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

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
)

// Map-form output keys, as the Babbage CDDL numbers them.
const (
	txOutKeyAddress   = 0
	txOutKeyValue     = 1
	txOutKeyScriptRef = 3
)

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
// The address, datum and script reference keep their stored bytes: the
// ledger holds them as the bytes the transaction carried.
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
