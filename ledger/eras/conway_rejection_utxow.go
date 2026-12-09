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
	"errors"
	"math/big"
	"slices"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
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
// holds tokens, otherwise the collateral inputs' value, not less the return.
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
	for _, input := range tx.Collateral() {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			return err
		}
		if amount := utxo.Output.Amount(); amount != nil {
			coin.Add(coin, amount)
		}
		assets.add(utxo.Output.Assets())
	}
	if ret := tx.CollateralReturn(); ret != nil && len(assets) == 0 {
		amount := ret.Amount()
		if amount == nil {
			amount = new(big.Int)
		}
		coin = new(big.Int).Set(amount)
		assets = newAssetTotals()
		assets.add(ret.Assets())
	}
	if len(assets) == 0 {
		return err
	}
	return &CollateralValueError{
		Value: TxValue{Coin: coin, Assets: assets.multiAsset()},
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

// missingRedeemerDetail names the purpose item of the upstream
// required-redeemer rule's failure, which carries only its redeemer key. It
// reruns dingo's own required-redeemer check and keeps the item only when
// that check stops at the same script and key.
func missingRedeemerDetail(
	err error,
	e lcommon.MissingRedeemerForScriptError,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	plutusCtx, ctxErr := newConwayPlutusValidationContext(tx, ls)
	if ctxErr != nil {
		return err
	}
	found, ok := errors.AsType[*MissingRedeemerError](
		validateConwayRequiredPlutusRedeemers(
			tx,
			plutusCtx.scriptInputs,
			plutusCtx.inputs,
			plutusCtx.assetMint,
			plutusCtx.redeemers,
		),
	)
	if !ok {
		return err
	}
	rule, ok := errors.AsType[lcommon.MissingRedeemerForScriptError](found.Err)
	if !ok || rule.ScriptHash != e.ScriptHash || rule.Tag != e.Tag ||
		rule.Index != e.Index {
		return err
	}
	return &MissingRedeemerError{Tag: found.Tag, Item: found.Item, Err: err}
}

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
// that no spent output locked by a provided Plutus script names
// (getInputDataHashesTxBody), but an output, a reference input or the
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
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err
	}
	datumHash := func(output lcommon.TransactionOutput) *lcommon.Blake2b256 {
		if output == nil || output.Datum() != nil {
			return nil
		}
		return output.DatumHash()
	}
	spent := map[lcommon.Blake2b256]struct{}{}
	for _, utxo := range scriptInputs.resolvedInputs {
		if utxo.Output == nil {
			return err
		}
		if utxo.Output.Address().Type()&lcommon.AddressTypeScriptBit == 0 {
			continue
		}
		spending := script.ScriptPurposeSpending{Input: utxo}
		if s, ok := scriptInputs.scripts[spending.ScriptHash()]; !ok ||
			!isConwayPlutusScript(s) {
			continue
		}
		if hash := datumHash(utxo.Output); hash != nil {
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
	for _, utxo := range scriptInputs.resolvedReferenceInputs {
		if utxo.Output == nil {
			return err
		}
		addAllowed(utxo.Output)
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
