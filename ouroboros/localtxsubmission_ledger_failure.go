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

package ouroboros

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// ConwayLedgerPredFailure constructors outside UTXOW
// (eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Ledger.hs).
const (
	conwayLedgerTreasuryValueMismatch  = 5
	conwayLedgerTxRefScriptsSizeTooBig = 6
)

// cardano-ledger-binary switches lists, sets and maps to indefinite length
// above this many elements.
const ledgerLengthThreshold = 23

// conwayLedgerRuleFailure encodes a Conway ledger rule failure as the
// ConwayLedgerPredFailure cardano-node reports for it. Each encoding follows
// the EncCBOR instance of the constructor in cardano-ledger
// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/{Ledger,Utxow,Utxo}.hs.
// A failure whose gouroboros error lacks a field the node reports is not
// matched here, so it keeps the mempool-failure text rather than invented
// data; ledger/eras attaches the missing fields where it can derive them.
func conwayLedgerRuleFailure(cause error) (any, bool, error) {
	if e, ok := errors.AsType[*eras.MissingVKeyWitnessesError](cause); ok {
		return conwayUtxowMissingVKeyWitnesses(e.KeyHashes), true, nil
	}
	if e, ok := errors.AsType[*eras.ValueNotConservedError](cause); ok {
		consumed, err := ledgerValue(e.Consumed, "consumed value")
		if err != nil {
			return nil, true, err
		}
		produced, err := ledgerValue(e.Produced, "produced value")
		if err != nil {
			return nil, true, err
		}
		// Mismatch RelEQ (Value era) with ToGroup: consumed, then produced.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoValueNotConservedUTxO,
			consumed,
			produced,
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.OutputTooSmallError](cause); ok {
		// Conway's UTXO rule reports undersized outputs with the Babbage
		// constructor, which pairs each output with its minimum.
		entries := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			out, err := ledgerTxOut(entry.Output)
			if err != nil {
				return nil, true, err
			}
			entries = append(entries, []any{out, entry.MinCoin})
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBabbageOutputTooSmallUTxO,
			ledgerList(entries),
		}), true, nil
	}
	if e, ok := errors.AsType[*eras.OutsideValidityIntervalError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutsideValidityIntervalUTxO,
			[]any{
				strictMaybe(e.InvalidBefore),
				strictMaybe(e.InvalidHereafter),
			},
			e.Slot,
		}), true, nil
	}
	if e, ok := errorValue[shelley.BadInputsUtxoError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBadInputsUTxO,
			ledgerSet(sortedTxIns(e.Inputs)),
		}), true, nil
	}
	if e, ok := errorValue[shelley.MaxTxSizeUtxoError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoMaxTxSizeUTxO,
			e.TxSize,
			e.MaxTxSize,
		}), true, nil
	}
	if e, ok := errorValue[shelley.WrongNetworkError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs)
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetwork,
			e.NetId,
			ledgerSet(addrs),
		}), true, nil
	}
	if e, ok := errorValue[shelley.WrongNetworkWithdrawalError](cause); ok {
		addrs, err := sortedAddressBytes(e.Addrs)
		if err != nil {
			return nil, true, err
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetworkWithdrawal,
			e.NetId,
			ledgerSet(addrs),
		}), true, nil
	}
	if e, ok := errorValue[shelley.OutputBootAddrAttrsTooBigError](cause); ok {
		outs := make([]any, 0, len(e.Outputs))
		for _, output := range e.Outputs {
			out, err := ledgerTxOut(output)
			if err != nil {
				return nil, true, err
			}
			outs = append(outs, out)
		}
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutputBootAddrAttrsTooBig,
			ledgerList(outs),
		}), true, nil
	}
	if e, ok := errorValue[alonzo.InsufficientCollateralError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoInsufficientCollateral,
			e.Provided,
			e.Required,
		}), true, nil
	}
	if e, ok := errorValue[alonzo.ExUnitsTooBigUtxoError](cause); ok {
		// The swapped Mismatch puts the limit before the total.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoExUnitsTooBigUTxO,
			ledgerExUnits(e.MaxTxExUnits),
			ledgerExUnits(e.TotalExUnits),
		}), true, nil
	}
	if e, ok := errorValue[lcommon.WrongTransactionNetworkIdError](cause); ok {
		// The swapped Mismatch puts the ledger's network before the body's.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoWrongNetworkInTxBody,
			e.LedgerNetworkId,
			e.TxNetworkId,
		}), true, nil
	}
	if slot, ok := outsideForecastSlot(cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoOutsideForecast,
			slot,
		}), true, nil
	}
	if e, ok := errorValue[babbage.TooManyCollateralInputsError](cause); ok {
		return conwayTooManyCollateralInputs(e.Max, e.Provided), true, nil
	}
	if e, ok := errorValue[alonzo.TooManyCollateralInputsError](cause); ok {
		return conwayTooManyCollateralInputs(e.Max, e.Provided), true, nil
	}
	if e, ok := errorValue[babbage.IncorrectTotalCollateralFieldError](cause); ok {
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoIncorrectTotalCollateral,
			e.Provided,
			e.TotalCollateral,
		}), true, nil
	}
	if e, ok := errorValue[babbage.NonDisjointRefInputsError](cause); ok {
		// NonEmpty TxIn, a list rather than a set, built from the ordered
		// intersection of inputs and reference inputs.
		return conwayUtxoFailure([]any{
			gledger.ConwayUtxoBabbageNonDisjointRefInputs,
			ledgerList(sortedTxIns(e.Inputs)),
		}), true, nil
	}
	if e, ok := errorValue[lcommon.MalformedScriptWitnessesError](cause); ok {
		return []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowMalformedScriptWitnesses,
				ledgerSet(sortedHashes(e.ScriptHashes)),
			},
		}, true, nil
	}
	if e, ok := errorValue[lcommon.MalformedReferenceScriptsError](cause); ok {
		return []any{
			gledger.ConwayLedgerUtxowFailure,
			[]any{
				gledger.ConwayUtxowMalformedReferenceScripts,
				ledgerSet(sortedHashes(e.ScriptHashes)),
			},
		}, true, nil
	}
	if e, ok := errorValue[lcommon.CurrentTreasuryValueMismatchError](cause); ok {
		supplied, err := ledgerCoin(e.Supplied, "supplied treasury value")
		if err != nil {
			return nil, true, err
		}
		// The swapped Mismatch puts the ledger's treasury before the body's.
		return []any{
			conwayLedgerTreasuryValueMismatch,
			e.Expected,
			supplied,
		}, true, nil
	}
	if e, ok := errorValue[lcommon.RefScriptSizePerTxTooLargeError](cause); ok {
		return []any{
			conwayLedgerTxRefScriptsSizeTooBig,
			e.TxSize,
			e.MaxSize,
		}, true, nil
	}
	return nil, false, nil
}

func conwayUtxowMissingVKeyWitnesses(keyHashes []lcommon.Blake2b224) []any {
	return []any{
		gledger.ConwayLedgerUtxowFailure,
		[]any{
			gledger.ConwayUtxowMissingVKeyWitnesses,
			ledgerSet(sortedHashes(keyHashes)),
		},
	}
}

// mergeMissingVKeyWitnesses folds every missing-witness cause into the first:
// the ledger computes one set of needed witnesses and reports a single
// MissingVKeyWitnessesUTXOW, while Dingo's witness rules each report their
// own failure.
func mergeMissingVKeyWitnesses(causes []error) []error {
	first := -1
	var keyHashes []lcommon.Blake2b224
	merged := make([]error, 0, len(causes))
	for _, cause := range causes {
		missing, ok := errors.AsType[*eras.MissingVKeyWitnessesError](cause)
		if !ok {
			merged = append(merged, cause)
			continue
		}
		for _, keyHash := range missing.KeyHashes {
			if !slices.Contains(keyHashes, keyHash) {
				keyHashes = append(keyHashes, keyHash)
			}
		}
		if first < 0 {
			first = len(merged)
			merged = append(merged, cause)
		}
	}
	if first >= 0 {
		merged[first] = &eras.MissingVKeyWitnessesError{
			KeyHashes: keyHashes,
			Err:       merged[first],
		}
	}
	return merged
}

func outsideForecastSlot(cause error) (uint64, bool) {
	forecast, ok := errors.AsType[*lcommon.OutsideForecastError](cause)
	if !ok || forecast == nil {
		return 0, false
	}
	return forecast.Slot, true
}

func conwayTooManyCollateralInputs(limit, provided uint) []any {
	// The swapped Mismatch puts the limit before the count.
	return conwayUtxoFailure([]any{
		gledger.ConwayUtxoTooManyCollateralInputs,
		limit,
		provided,
	})
}

func ledgerValue(value eras.TxValue, field string) (any, error) {
	coin, err := ledgerCoin(value.Coin, field)
	if err != nil {
		return nil, err
	}
	// MaryValue encodes as a bare coin when it holds no multi-assets.
	if value.Assets == nil || value.Assets.PolicyCount() == 0 {
		return coin, nil
	}
	return []any{coin, value.Assets}, nil
}

func ledgerExUnits(units lcommon.ExUnits) []any {
	return []any{units.Memory, units.Steps}
}

func strictMaybe(value *uint64) []any {
	if value == nil {
		return []any{}
	}
	return []any{*value}
}

// ledgerTxOut returns the output as submitted. The node re-encodes the output
// it decoded, which matches the submitted bytes for canonically encoded
// outputs.
func ledgerTxOut(output lcommon.TransactionOutput) (cbor.RawMessage, error) {
	if output == nil {
		return nil, errors.New("local-tx-submission: nil transaction output")
	}
	if raw := output.Cbor(); len(raw) > 0 {
		return cbor.RawMessage(raw), nil
	}
	raw, err := cbor.Encode(output)
	if err != nil {
		return nil, fmt.Errorf(
			"local-tx-submission: encode transaction output: %w",
			err,
		)
	}
	return cbor.RawMessage(raw), nil
}

// sortedTxIns orders inputs as TxIn's Ord instance does: by transaction ID
// bytes, then by index.
func sortedTxIns(inputs []lcommon.TransactionInput) []any {
	sorted := slices.Clone(inputs)
	slices.SortFunc(sorted, func(a, b lcommon.TransactionInput) int {
		aId, bId := a.Id(), b.Id()
		if c := bytes.Compare(aId[:], bId[:]); c != 0 {
			return c
		}
		return cmp.Compare(a.Index(), b.Index())
	})
	ret := make([]any, 0, len(sorted))
	for _, input := range sorted {
		id := input.Id()
		ret = append(ret, []any{id.Bytes(), input.Index()})
	}
	return ret
}

func sortedHashes(hashes []lcommon.Blake2b224) []any {
	sorted := slices.Clone(hashes)
	slices.SortFunc(sorted, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a[:], b[:])
	})
	ret := make([]any, 0, len(sorted))
	for _, hash := range sorted {
		ret = append(ret, hash.Bytes())
	}
	return ret
}

// sortedAddressBytes orders addresses by their serialized bytes. The node
// orders an address set by Addr's structural Ord instance, so a set mixing
// address kinds can list them in another order; the set's contents are the
// same.
func sortedAddressBytes(addrs []lcommon.Address) ([]any, error) {
	raw := make([][]byte, 0, len(addrs))
	for _, addr := range addrs {
		addrBytes, err := addr.Bytes()
		if err != nil {
			return nil, fmt.Errorf(
				"local-tx-submission: encode address: %w",
				err,
			)
		}
		raw = append(raw, addrBytes)
	}
	slices.SortFunc(raw, bytes.Compare)
	ret := make([]any, 0, len(raw))
	for _, addrBytes := range raw {
		ret = append(ret, addrBytes)
	}
	return ret, nil
}

func ledgerList(items []any) any {
	if len(items) > ledgerLengthThreshold {
		return cbor.IndefLengthList(items)
	}
	return items
}

func ledgerSet(items []any) any {
	set := cbor.NewSetType(items, true)
	return &set
}
