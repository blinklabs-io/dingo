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

package eras

import (
	"bytes"
	"math/big"
	"slices"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// CollateralValueError is a Conway collateral failure carrying the value
// cardano-node reports for collateral that holds tokens. Err is the rule's
// own failure.
type CollateralValueError struct {
	Value TxValue
	Err   error
}

func (e *CollateralValueError) Error() string { return e.Err.Error() }
func (e *CollateralValueError) Unwrap() error { return e.Err }

// collateralNonAdaDetail rebuilds the value validateCollateralContainsNonADA
// (Babbage/Rules/Utxo.hs) reports: the collateral return's value when only it
// holds tokens, otherwise the collateral inputs less the return.
func collateralNonAdaDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	coin := new(big.Int)
	assets := newAssetTotals()
	inputsAdaOnly := true
	for _, input := range tx.Collateral() {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			return err
		}
		if amount := utxo.Output.Amount(); amount != nil {
			coin.Add(coin, amount)
		}
		if held := utxo.Output.Assets(); held != nil && held.PolicyCount() > 0 {
			inputsAdaOnly = false
		}
		assets.add(utxo.Output.Assets())
	}
	if ret := tx.CollateralReturn(); ret != nil {
		returned := newAssetTotals()
		returned.add(ret.Assets())
		amount := ret.Amount()
		if amount == nil {
			amount = new(big.Int)
		}
		if inputsAdaOnly {
			return &CollateralValueError{
				Value: TxValue{
					Coin:   new(big.Int).Set(amount),
					Assets: returned.multiAsset(),
				},
				Err: err,
			}
		}
		coin.Sub(coin, amount)
		for policy, names := range returned {
			for name, quantity := range names {
				assets.addOne(policy, []byte(name), new(big.Int).Neg(quantity))
			}
		}
	}
	balance := newAssetTotals()
	for policy, names := range assets {
		for name, quantity := range names {
			if quantity.Sign() < 0 {
				// A negative balance is no ledger value.
				return err
			}
			balance.addOne(policy, []byte(name), quantity)
		}
	}
	if coin.Sign() < 0 || len(balance) == 0 {
		return err
	}
	return &CollateralValueError{
		Value: TxValue{Coin: coin, Assets: balance.multiAsset()},
		Err:   err,
	}
}

// MissingRedeemerError is a Conway required-redeemer failure carrying the
// purpose the missing redeemer was needed for: Tag is its redeemer tag and
// Item its item as PlutusPurpose AsItem encodes it, a value ready for CBOR
// encoding. Err is the rule's own failure.
type MissingRedeemerError struct {
	Tag  lcommon.RedeemerTag
	Item any
	Err  error
}

func (e *MissingRedeemerError) Error() string { return e.Err.Error() }
func (e *MissingRedeemerError) Unwrap() error { return e.Err }

// rawItem returns an item's encoding as submitted, or nil when it has none.
func rawItem(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	return cbor.RawMessage(raw)
}

func addressItem(addr *lcommon.Address) any {
	if addr == nil {
		return nil
	}
	raw, err := addr.Bytes()
	if err != nil {
		return nil
	}
	return raw
}

func proposalItem(encoded []cbor.RawMessage, idx int) any {
	if idx >= len(encoded) {
		return nil
	}
	return encoded[idx]
}

// SupplementalDatumsError is a Conway witness failure carrying, in ascending
// byte order, the supplemental witness datum hashes the ledger accepts, which
// cardano-node reports beside the rejected ones. Err is the rule's own
// failure.
type SupplementalDatumsError struct {
	Acceptable []lcommon.Blake2b256
	Err        error
}

func (e *SupplementalDatumsError) Error() string { return e.Err.Error() }
func (e *SupplementalDatumsError) Unwrap() error { return e.Err }

// supplementalDatumsDetail rebuilds the accepted supplemental datums of
// babbageUtxowTransition's NotAllowedSupplementalDatums: witness datums
// that no spent script output names, but an output, a reference input or the
// collateral return does (getBabbageSupplementalDataHashes).
func supplementalDatumsDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	witnesses := tx.Witnesses()
	if ls == nil || witnesses == nil {
		return err
	}
	datumHash := func(output lcommon.TransactionOutput) *lcommon.Blake2b256 {
		if output == nil || output.Datum() != nil {
			return nil
		}
		return output.DatumHash()
	}
	resolve := func(input lcommon.TransactionInput) (lcommon.TransactionOutput, bool) {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			return nil, false
		}
		return utxo.Output, true
	}
	spent := map[lcommon.Blake2b256]struct{}{}
	for _, input := range tx.Inputs() {
		output, ok := resolve(input)
		if !ok {
			return err
		}
		if output.Address().Type()&lcommon.AddressTypeScriptBit == 0 {
			continue
		}
		if hash := datumHash(output); hash != nil {
			spent[*hash] = struct{}{}
		}
	}
	allowed := map[lcommon.Blake2b256]struct{}{}
	addAllowed := func(output lcommon.TransactionOutput) {
		if hash := datumHash(output); hash != nil {
			allowed[*hash] = struct{}{}
		}
	}
	for _, output := range tx.Outputs() {
		addAllowed(output)
	}
	for _, input := range tx.ReferenceInputs() {
		output, ok := resolve(input)
		if !ok {
			return err
		}
		addAllowed(output)
	}
	addAllowed(tx.CollateralReturn())
	acceptable := []lcommon.Blake2b256{}
	for _, datum := range witnesses.PlutusData() {
		hash := datum.Hash()
		_, isSpent := spent[hash]
		_, isAllowed := allowed[hash]
		if isAllowed && !isSpent && !slices.Contains(acceptable, hash) {
			acceptable = append(acceptable, hash)
		}
	}
	slices.SortFunc(acceptable, func(a, b lcommon.Blake2b256) int {
		return bytes.Compare(a[:], b[:])
	})
	return &SupplementalDatumsError{Acceptable: acceptable, Err: err}
}
