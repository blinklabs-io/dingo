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
	"strings"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// CollateralValueError is a collateral failure carrying the value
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

// RedeemerPurpose is a Plutus script purpose: Tag and Index are its
// redeemer key, Item its item as PlutusPurpose AsItem encodes it, a value
// ready for CBOR encoding, and ScriptHash the script it runs.
type RedeemerPurpose struct {
	Tag        lcommon.RedeemerTag
	Index      uint32
	Item       any
	ScriptHash lcommon.ScriptHash
}

// MissingRedeemerError is a required-redeemer failure carrying the
// purposes with no redeemer, in the order hasExactSetOfRedeemers
// (Alonzo/Rules/Utxow.hs) lists them. Err is the rule's own failure.
type MissingRedeemerError struct {
	Purposes []RedeemerPurpose
	Err      error
}

func (e *MissingRedeemerError) Error() string { return e.Err.Error() }
func (e *MissingRedeemerError) Unwrap() error { return e.Err }

// NoRedeemerError is the failure the UTXOS rule reports, collecting the
// inputs of the transaction's Plutus scripts, for a script purpose with no
// redeemer. Tag and Item name the purpose as RedeemerPurpose does. Err is a
// rule failure naming the missing redeemer.
type NoRedeemerError struct {
	Tag  lcommon.RedeemerTag
	Item any
	Err  error
}

func (e *NoRedeemerError) Error() string {
	return "collect Plutus script inputs: no redeemer: " + e.Err.Error()
}
func (e *NoRedeemerError) Unwrap() error { return e.Err }

// CollectErrorsError is the failure the UTXOS rule reports when it cannot
// collect the inputs of the transaction's Plutus scripts: Errs holds each
// *NoRedeemerError, then any *NoCostModelError or *TranslationError, in the
// order cardano-node lists them. It unwraps to the rule failure behind the
// first of them, not to the collect errors, so it stays one failure: the
// LocalTxSubmission encoder reports each error an Unwrap() []error yields as
// a separate ledger failure, which would split the single CollectErrors
// list. Read Errs for the others.
type CollectErrorsError struct {
	Errs []error
}

func (e *CollectErrorsError) Error() string {
	msgs := make([]string, 0, len(e.Errs))
	for _, err := range e.Errs {
		msgs = append(msgs, err.Error())
	}
	return strings.Join(msgs, "; ")
}

func (e *CollectErrorsError) Unwrap() error {
	if len(e.Errs) == 0 {
		return nil
	}
	return errors.Unwrap(e.Errs[0])
}

// UnspendableNoDatumHashError is a witness failure carrying every
// spent input locked by a Plutus V1 or V2 script whose output has neither a
// datum nor a datum hash. Err is the rule's own failure.
type UnspendableNoDatumHashError struct {
	Inputs []lcommon.TransactionInput
	Err    error
}

func (e *UnspendableNoDatumHashError) Error() string { return e.Err.Error() }
func (e *UnspendableNoDatumHashError) Unwrap() error { return e.Err }

// missingRedeemerDetail lists every purpose with no redeemer, where the
// upstream required-redeemer rule stops at the first and carries only its
// redeemer key. It reruns dingo's own required-redeemer check over every
// purpose, skipping those with no script, which hasExactSetOfRedeemers
// leaves to the missing-scripts check. It keeps the list only when it holds
// the upstream rule's script and key and names every item.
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
	var purposes []RedeemerPurpose
	reported := false
	for _, failure := range conwayRequiredPlutusRedeemerErrors(
		tx,
		plutusCtx.scriptInputs,
		plutusCtx.inputs,
		plutusCtx.assetMint,
		plutusCtx.redeemers,
	) {
		if _, ok := errors.AsType[lcommon.MissingRedeemerForScriptError](failure); !ok {
			continue
		}
		found, ok := errors.AsType[*MissingRedeemerError](failure)
		if !ok {
			return err
		}
		for _, purpose := range found.Purposes {
			if purpose.ScriptHash == e.ScriptHash && purpose.Tag == e.Tag &&
				purpose.Index == e.Index {
				reported = true
			}
			purposes = append(purposes, purpose)
		}
	}
	if !reported {
		return err
	}
	slices.SortStableFunc(purposes, func(a, b RedeemerPurpose) int {
		switch {
		case collectOrderLess(a.key(), b.key()):
			return -1
		case collectOrderLess(b.key(), a.key()):
			return 1
		}
		return 0
	})
	return &MissingRedeemerError{Purposes: purposes, Err: err}
}

func (p RedeemerPurpose) key() lcommon.RedeemerKey {
	return lcommon.RedeemerKey{Tag: p.Tag, Index: p.Index}
}

// missingRedeemerFailures reports the missing redeemers once, since two
// gouroboros rules find them and the ledger reports them in one
// MissingRedeemers, from hasExactSetOfRedeemers (Alonzo/Rules/Utxow.hs).
// Each rule's failure lists every missing redeemer (missingRedeemerDetail),
// so the first is kept. It adds the UTXOS CollectErrors failure collecting
// the scripts' inputs reports for them, with any NoCostModel or
// BadTranslation failure (collectErrorsFailure).
func missingRedeemerFailures(
	failures []rankedRuleFailure,
) []rankedRuleFailure {
	ret := make([]rankedRuleFailure, 0, len(failures))
	var noRedeemers []collectNoRedeemer
	reported := false
	for _, failure := range failures {
		missing, ok := errors.AsType[*MissingRedeemerError](failure.err)
		if !ok {
			ret = append(ret, failure)
			continue
		}
		if reported {
			continue
		}
		reported = true
		failure.rank = conwayRuleIdRank(
			lcommon.UtxoValidationRuleRequiredRedeemers,
		)
		ret = append(ret, failure)
		for _, purpose := range missing.Purposes {
			noRedeemers = append(noRedeemers, collectNoRedeemer{
				key: purpose.key(),
				err: &NoRedeemerError{
					Tag:  purpose.Tag,
					Item: purpose.Item,
					Err: lcommon.MissingRedeemerForScriptError{
						ScriptHash:  purpose.ScriptHash,
						Tag:         purpose.Tag,
						Index:       purpose.Index,
						RedeemerKey: purpose.key(),
					},
				},
			})
		}
	}
	return collectErrorsFailure(ret, noRedeemers)
}

// collectNoRedeemer is a NoRedeemer collect error with its redeemer key.
type collectNoRedeemer struct {
	key lcommon.RedeemerKey
	err *NoRedeemerError
}

// collectErrorsFailure reports the failures collecting the Plutus scripts'
// inputs finds as the single CollectErrors list
// collectPlutusScriptsWithContext (Alonzo/Plutus/Evaluate.hs) returns. It
// walks the scripts in collect order and prepends each failure: a NoRedeemer
// for a script with no redeemer and, only while nothing has failed, a
// NoCostModel or else a BadTranslation for a script with a redeemer, whose
// cost model it looks up before building its context. So the list holds the
// scripts with no redeemer, last first, then the earliest NoCostModel or
// BadTranslation only when its script comes before all of them. Without a
// missing redeemer that failure stays a failure of its own, which the
// LocalTxSubmission encoder reports as a list of one.
func collectErrorsFailure(
	failures []rankedRuleFailure,
	noRedeemers []collectNoRedeemer,
) []rankedRuleFailure {
	var apply *rankedRuleFailure
	var applied collectAppliedFailure
	donation := false
	ret := make([]rankedRuleFailure, 0, len(failures)+1)
	for _, failure := range failures {
		found, ok := collectAppliedFailureOf(failure.err)
		if !ok {
			ret = append(ret, failure)
			continue
		}
		if _, ok := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](found.err); ok {
			donation = true
		}
		if apply == nil || collectOrderLess(found.first, applied.first) ||
			(found.first == applied.first && found.costModel && !applied.costModel) {
			apply = &failure
			applied = found
		}
	}
	if donation {
		// guardConwayFeaturesForPlutusV1V2 (Conway/TxInfo.hs) rejects the
		// donation before a PlutusV1 context translates any input, so the
		// node never reaches an inline datum gouroboros reports beside it.
		ret = slices.DeleteFunc(ret, func(failure rankedRuleFailure) bool {
			_, ok := errors.AsType[lcommon.InlineDatumsNotSupportedError](failure.err)
			return ok
		})
	}
	if len(noRedeemers) == 0 {
		if apply != nil {
			ret = append(ret, *apply)
		}
		return ret
	}
	slices.SortStableFunc(noRedeemers, func(a, b collectNoRedeemer) int {
		switch {
		case collectOrderLess(a.key, b.key):
			return 1
		case collectOrderLess(b.key, a.key):
			return -1
		}
		return 0
	})
	collect := &CollectErrorsError{Errs: make([]error, 0, len(noRedeemers)+1)}
	for _, e := range noRedeemers {
		collect.Errs = append(collect.Errs, e.err)
	}
	if apply != nil &&
		collectOrderLess(applied.first, noRedeemers[len(noRedeemers)-1].key) {
		collect.Errs = append(collect.Errs, applied.err)
	}
	return append(ret, rankedRuleFailure{rank: collectErrorsRank(), err: collect})
}

// collectAppliedFailure is a NoCostModel or BadTranslation failure, which
// the collect step reports when it applies a script with a redeemer, with
// that script's redeemer. For one script the cost model is looked up first.
type collectAppliedFailure struct {
	err       error
	first     lcommon.RedeemerKey
	costModel bool
}

// collectAppliedFailureOf returns the NoCostModel or BadTranslation failure
// err holds.
func collectAppliedFailureOf(err error) (collectAppliedFailure, bool) {
	if e, ok := errors.AsType[*NoCostModelError](err); ok {
		return collectAppliedFailure{err: e, first: e.first, costModel: true}, true
	}
	if e, ok := errors.AsType[*TranslationError](err); ok {
		return collectAppliedFailure{err: e, first: e.first}, true
	}
	if e, ok := errors.AsType[*BabbageTranslationError](err); ok {
		return collectAppliedFailure{err: e, first: e.first}, true
	}
	return collectAppliedFailure{}, false
}

// collectErrorsRank ranks a CollectErrors failure, or a NoCostModel or
// BadTranslation reported alone, where collectTwoPhaseScriptInputs reports
// it: in UTXOS,
// after every UTXO check, whichever gouroboros rule found it. gouroboros
// finds a donation hidden from a PlutusV1 or PlutusV2 script in its
// value-conservation rule, a UTXO check.
func collectErrorsRank() int {
	return conwayRuleIdRank(lcommon.UtxoValidationRuleInlineDatumsWithPlutusV1)
}

// unspendableNoDatumHashDetail collects the spent inputs that
// missingRequiredDatums (Alonzo/Rules/Utxow.hs) reports as
// UnspendableUTxONoDatumHash: those locked by a provided Plutus V1 or V2
// script whose output has neither a datum nor a datum hash. The rule stops at
// the first such input, or reports a datum hash with no witness datum, which
// is a different failure; it returns err unchanged when no input qualifies.
func unspendableNoDatumHashDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err
	}
	var inputs []lcommon.TransactionInput
	for _, utxo := range scriptInputs.resolvedInputs {
		if utxo.Output == nil {
			return err
		}
		if utxo.Output.Address().Type()&lcommon.AddressTypeScriptBit == 0 ||
			utxo.Output.Datum() != nil || utxo.Output.DatumHash() != nil {
			continue
		}
		spending := script.ScriptPurposeSpending{Input: utxo}
		version, isPlutus := lcommon.PlutusScriptVersion(
			scriptInputs.scripts[spending.ScriptHash()],
		)
		// PlutusScriptVersion counts from 0 for V1.
		if isPlutus && version <= 1 {
			inputs = append(inputs, utxo.Id)
		}
	}
	if len(inputs) == 0 {
		return err
	}
	return &UnspendableNoDatumHashError{Inputs: inputs, Err: err}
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

// SupplementalDatumsError is a witness failure carrying, in ascending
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
