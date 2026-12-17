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
	"cmp"
	"errors"
	"slices"
	"strings"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// MissingRequiredDatumsError is the UTXOW MissingRequiredDatums failure
// (Alonzo/Rules/Utxow.hs, missingRequiredDatums): Missing holds the datum
// hashes of spent outputs locked by a provided Plutus script that the
// witness set lacks, and Received every witness datum hash, each in
// ascending byte order. Err is the rule's own failure.
type MissingRequiredDatumsError struct {
	Missing  []lcommon.Blake2b256
	Received []lcommon.Blake2b256
	Err      error
}

func (e *MissingRequiredDatumsError) Error() string { return e.Err.Error() }
func (e *MissingRequiredDatumsError) Unwrap() error { return e.Err }

// ExtraRedeemersError is the UTXOW ExtraRedeemers failure
// (Alonzo/Rules/Utxow.hs, hasExactSetOfRedeemers): every supplied redeemer
// that points at no purpose a provided Plutus script governs, in redeemer
// order. Err is the rule's own failure.
type ExtraRedeemersError struct {
	Redeemers []lcommon.RedeemerKey
	Err       error
}

func (e *ExtraRedeemersError) Error() string { return e.Err.Error() }
func (e *ExtraRedeemersError) Unwrap() error { return e.Err }

// ScriptsNotPaidError is the Alonzo UTXO ScriptsNotPaidUTxO failure
// (Alonzo/Rules/Utxo.hs, validateScriptsNotPaidUTxO): the collateral
// inputs whose address is not locked by a key, with their outputs. Err is
// the rule's own failure.
type ScriptsNotPaidError struct {
	Utxos []lcommon.Utxo
	Err   error
}

func (e *ScriptsNotPaidError) Error() string { return e.Err.Error() }
func (e *ScriptsNotPaidError) Unwrap() error { return e.Err }

// BabbageTranslationError is the CollectErrors BadTranslation a Babbage
// script context reports (Babbage/TxInfo.hs, BabbageContextError). For
// PlutusV1 it is the transaction's reference inputs when it has any, or
// else the first spent input, then output, whose output carries a
// reference script, an inline datum or a Byron address. For PlutusV2 it is
// the first spent input, reference input, then output with a Byron address.
// Redeemers counts the redeemers of the failing language. Err is the rule's
// own failure.
type BabbageTranslationError struct {
	Redeemers       int
	ReferenceInputs []lcommon.TransactionInput
	// ReferenceScript is set when the source carries a reference script,
	// which is checked before an inline datum.
	ReferenceScript bool
	// Byron is set when the source has a Byron address, which is checked
	// after the reference script and the inline datum.
	Byron  bool
	Input  lcommon.TransactionInput
	Output *uint32
	Err    error
	first  lcommon.RedeemerKey
}

func (e *BabbageTranslationError) Error() string { return e.Err.Error() }
func (e *BabbageTranslationError) Unwrap() error { return e.Err }

// preConwayPlutusFailureDetail attaches the data the Alonzo and Babbage
// witness, collateral and script-collection failures carry, reusing the
// Conway derivations where the rules are shared. It returns false when err
// is none of them.
func preConwayPlutusFailureDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (error, bool) {
	var (
		major      uint
		costModels map[uint][]int64
	)
	switch p := pp.(type) {
	case *alonzo.AlonzoProtocolParameters:
		major, costModels = p.ProtocolMajor, p.CostModels
	case *babbage.BabbageProtocolParameters:
		major, costModels = p.ProtocolMajor, p.CostModels
	default:
		return err, false
	}
	if isScriptIntegrityFailure(err) {
		return scriptIntegrityDetail(err, tx, ls, major, costModels), true
	}
	if _, ok := errors.AsType[lcommon.MissingCostModelError](err); ok {
		return noCostModelDetail(err, tx, ls, major, costModels), true
	}
	if errors.Is(err, ErrNoCostModelForPlutusV2) {
		// The synthetic PlutusV2 cost model stands in for one the ledger
		// does not have yet, so the node reports it missing, unless an
		// earlier script's collection fails first.
		if detail, ok := babbageCollectFailure(err, tx, ls, major); ok {
			return detail, true
		}
		return &NoCostModelError{Language: 1, Err: err}, true
	}
	if isBabbageTranslationFailure(err) {
		return babbageTranslationDetail(err, tx, ls, major), true
	}
	if _, ok := errors.AsType[lcommon.NotAllowedSupplementalDatumsError](err); ok {
		return supplementalDatumsDetail(err, tx, ls), true
	}
	if e, ok := errors.AsType[lcommon.MissingDatumForSpendingScriptError](err); ok {
		if spentDatumHash(ls, e.Input) == nil {
			return unspendableNoDatumHashDetail(err, tx, ls), true
		}
		return missingRequiredDatumsDetail(err, tx, ls), true
	}
	if e, ok := errors.AsType[lcommon.MissingRedeemerForScriptError](err); ok {
		return missingRedeemerDetail(err, e, tx, ls), true
	}
	if isExtraRedeemerFailure(err) {
		return extraRedeemersDetail(err, tx, ls, major), true
	}
	if isScriptsNotPaidFailure(err) {
		return scriptsNotPaidDetail(err, tx, ls), true
	}
	return err, false
}

func spentDatumHash(
	ls lcommon.LedgerState,
	input lcommon.TransactionInput,
) *lcommon.Blake2b256 {
	if ls == nil || input == nil {
		return nil
	}
	utxo, err := ls.UtxoById(input)
	if err != nil || utxo.Output == nil {
		return nil
	}
	return utxo.Output.DatumHash()
}

// missingRequiredDatumsDetail collects the datum hashes missingRequiredDatums
// reports: those of spent outputs locked by a provided Plutus script, less
// the witness datums, beside every witness datum hash.
func missingRequiredDatumsDetail(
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
	received := map[lcommon.Blake2b256]struct{}{}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, datum := range witnesses.PlutusData() {
			received[datum.Hash()] = struct{}{}
		}
	}
	missing := map[lcommon.Blake2b256]struct{}{}
	for _, utxo := range scriptInputs.resolvedInputs {
		if utxo.Output == nil {
			return err
		}
		if utxo.Output.Address().Type()&lcommon.AddressTypeScriptBit == 0 ||
			utxo.Output.Datum() != nil {
			continue
		}
		hash := utxo.Output.DatumHash()
		if hash == nil {
			continue
		}
		spending := script.ScriptPurposeSpending{Input: utxo}
		if _, isPlutus := lcommon.PlutusScriptVersion(
			scriptInputs.scripts[spending.ScriptHash()],
		); !isPlutus {
			continue
		}
		if _, ok := received[*hash]; !ok {
			missing[*hash] = struct{}{}
		}
	}
	if len(missing) == 0 {
		return err
	}
	return &MissingRequiredDatumsError{
		Missing:  sortedDatumHashes(missing),
		Received: sortedDatumHashes(received),
		Err:      err,
	}
}

func sortedDatumHashes(set map[lcommon.Blake2b256]struct{}) []lcommon.Blake2b256 {
	ret := make([]lcommon.Blake2b256, 0, len(set))
	for hash := range set {
		ret = append(ret, hash)
	}
	slices.SortFunc(ret, func(a, b lcommon.Blake2b256) int {
		return bytes.Compare(a[:], b[:])
	})
	return ret
}

func isExtraRedeemerFailure(err error) bool {
	if _, ok := errors.AsType[lcommon.ExtraneousRedeemerError](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.ExtraRedeemerError](err)
	return ok
}

// extraRedeemersDetail lists every redeemer hasExactSetOfRedeemers reports
// as extra: one whose purpose does not exist or is governed by no provided
// Plutus script. gouroboros stops at the first.
func extraRedeemersDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
) error {
	if ls == nil {
		return err
	}
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err
	}
	var extra []lcommon.RedeemerKey
	for _, redeemer := range evaluationRedeemers(
		tx,
		scriptInputs.resolvedInputsMap,
		protocolMajor,
	) {
		key := lcommon.RedeemerKey{
			Tag:   redeemer.redeemer.Tag,
			Index: redeemer.redeemer.Index,
		}
		if redeemer.purpose != nil {
			if _, isPlutus := lcommon.PlutusScriptVersion(redeemerScript(
				scriptInputs.scripts,
				redeemer.purpose.ScriptHash(),
			)); isPlutus {
				continue
			}
		}
		extra = append(extra, key)
	}
	if len(extra) == 0 {
		return err
	}
	return &ExtraRedeemersError{Redeemers: extra, Err: err}
}

func isScriptsNotPaidFailure(err error) bool {
	validationErr, ok := errors.AsType[*lcommon.ValidationError](err)
	return ok && validationErr != nil &&
		validationErr.Message == "collateral input must be key-locked"
}

// scriptsNotPaidDetail collects the collateral inputs feesOK
// (Alonzo/Rules/Utxo.hs) rejects for an address not locked by a key.
func scriptsNotPaidDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error {
	if ls == nil {
		return err
	}
	var utxos []lcommon.Utxo
	for _, input := range tx.Collateral() {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			return err
		}
		payload := utxo.Output.Address().PayloadPayload()
		if _, ok := payload.(lcommon.AddressPayloadKeyHash); ok {
			continue
		}
		utxos = append(utxos, utxo)
	}
	if len(utxos) == 0 {
		return err
	}
	slices.SortFunc(utxos, func(a, b lcommon.Utxo) int {
		return cmp.Or(
			bytes.Compare(a.Id.Id().Bytes(), b.Id.Id().Bytes()),
			cmp.Compare(a.Id.Index(), b.Id.Index()),
		)
	})
	return &ScriptsNotPaidError{Utxos: utxos, Err: err}
}

func isBabbageTranslationFailure(err error) bool {
	if isByronContextFailure(err) {
		return true
	}
	if _, ok := errors.AsType[lcommon.InlineDatumsNotSupportedError](err); ok {
		return true
	}
	if _, ok := errors.AsType[babbage.PlutusV1ReferenceInputsNotSupportedError](err); ok {
		return true
	}
	_, ok := errors.AsType[babbage.PlutusV1ReferenceScriptsNotSupportedError](err)
	return ok
}

// isByronContextFailure reports whether err is a script context that could
// not show a Byron output: txInfoCache.v1 rejects one for PlutusV1, and the
// gouroboros PlutusV2 builder with an unexported error of the same text.
func isByronContextFailure(err error) bool {
	if errors.Is(err, errByronTxOutInV1Context) {
		return true
	}
	if _, ok := errors.AsType[conway.ScriptContextConstructionError](err); !ok {
		return false
	}
	return strings.HasSuffix(err.Error(), errByronTxOutInV1Context.Error())
}

// babbageTranslationDetail finds the BabbageContextError a script context
// reports (Babbage/TxInfo.hs). The PlutusV1 context (babbageTxInfoV1 and
// transTxOutV1) checks reference inputs first, then the spent inputs in
// order and the outputs, each for a reference script, an inline datum, then
// a Byron address. The PlutusV2 context (transTxOutV2) rejects only a Byron
// address, in the spent inputs, the reference inputs, then the outputs.
// It reports the failure babbageCollectFailure finds, or err unchanged when
// there is none.
func babbageTranslationDetail(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
) error {
	if detail, ok := babbageCollectFailure(err, tx, ls, protocolMajor); ok {
		return detail
	}
	return err
}

// babbageCollectFailure finds the failure collectPlutusScriptsWithContext
// (Alonzo/Plutus/Evaluate.hs, apply) reports for the first script, in
// collection order, whose collection fails. Each script's cost model is
// looked up before its context is built, so a PlutusV2 script fails with
// NoCostModel while its cost model is still the synthetic default, and
// otherwise with the BabbageContextError of its language's context. It
// returns false when no script with a redeemer fails.
func babbageCollectFailure(
	err error,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	protocolMajor uint,
) (error, bool) {
	if ls == nil {
		return err, false
	}
	scriptInputs, resolveErr := resolveConwayScriptInputs(tx, ls, false)
	if resolveErr != nil {
		return err, false
	}
	v1 := &BabbageTranslationError{Err: err}
	v2 := &BabbageTranslationError{Err: err, Byron: true}
	for _, redeemer := range evaluationRedeemers(
		tx,
		scriptInputs.resolvedInputsMap,
		protocolMajor,
	) {
		if redeemer.purpose == nil {
			continue
		}
		var detail *BabbageTranslationError
		switch redeemerScript(
			scriptInputs.scripts,
			redeemer.purpose.ScriptHash(),
		).(type) {
		case lcommon.PlutusV1Script:
			detail = v1
		case lcommon.PlutusV2Script:
			detail = v2
		default:
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   redeemer.redeemer.Tag,
			Index: redeemer.redeemer.Index,
		}
		if detail.Redeemers == 0 || collectOrderLess(key, detail.first) {
			detail.first = key
		}
		detail.Redeemers++
	}
	v1Failed := v1.Redeemers > 0 && babbageV1TranslationDetail(tx, ls, v1)
	var v2Failure error
	switch {
	case v2.Redeemers == 0:
	case syntheticV2CostModelInEffect(ls):
		noCostModel := err
		if !errors.Is(err, ErrNoCostModelForPlutusV2) {
			noCostModel = ErrNoCostModelForPlutusV2
		}
		v2Failure = &NoCostModelError{
			Language: 1,
			Err:      noCostModel,
			first:    v2.first,
		}
	case babbageV2TranslationDetail(tx, ls, v2):
		v2Failure = v2
	}
	// Once collectPlutusScriptsWithContext has a failure it skips every
	// later script (Alonzo/Plutus/Evaluate.hs, merge), so only the first
	// failing script, in collection order, is reported.
	switch {
	case v1Failed && v2Failure != nil:
		if collectOrderLess(v2.first, v1.first) {
			return v2Failure, true
		}
		return v1, true
	case v1Failed:
		return v1, true
	case v2Failure != nil:
		return v2Failure, true
	}
	return err, false
}

// babbageV1TranslationDetail sets detail to the first source the PlutusV1
// context rejects, as babbageTranslationDetail describes, and reports
// whether it found one.
func babbageV1TranslationDetail(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	detail *BabbageTranslationError,
) bool {
	if refs := tx.ReferenceInputs(); len(refs) > 0 {
		detail.ReferenceInputs = slices.Clone(refs)
		return true
	}
	failure := func(output lcommon.TransactionOutput) bool {
		switch {
		case output.ScriptRef() != nil:
			detail.ReferenceScript = true
		case output.Datum() != nil:
		case output.Address().Type() == lcommon.AddressTypeByron:
			detail.Byron = true
		default:
			return false
		}
		return true
	}
	return babbageTranslationSource(
		tx, ls, detail, failure, script.SortInputs(tx.Inputs()),
	)
}

// babbageV2TranslationDetail sets detail to the first source with a Byron
// address the PlutusV2 context rejects, as babbageTranslationDetail
// describes, and reports whether it found one.
func babbageV2TranslationDetail(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	detail *BabbageTranslationError,
) bool {
	failure := func(output lcommon.TransactionOutput) bool {
		return output.Address().Type() == lcommon.AddressTypeByron
	}
	return babbageTranslationSource(
		tx, ls, detail, failure,
		slices.Concat(
			script.SortInputs(tx.Inputs()),
			script.SortInputs(tx.ReferenceInputs()),
		),
	)
}

// babbageTranslationSource sets detail's source to the first of inputs, then
// of the transaction's outputs, that failed reports. It returns false when
// none does or an input does not resolve.
func babbageTranslationSource(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	detail *BabbageTranslationError,
	failed func(lcommon.TransactionOutput) bool,
	inputs []lcommon.TransactionInput,
) bool {
	for _, input := range inputs {
		utxo, lookupErr := ls.UtxoById(input)
		if lookupErr != nil || utxo.Output == nil {
			return false
		}
		if failed(utxo.Output) {
			detail.Input = input
			return true
		}
	}
	for idx, output := range tx.Outputs() {
		if output == nil {
			continue
		}
		if failed(output) {
			index := uint32(idx) // #nosec G115 -- outputs fit a TxIx
			detail.Output = &index
			return true
		}
	}
	return false
}

// preConwayCollectFailures reports the failures collecting the Plutus
// scripts' inputs finds as UTXOS does, after the UTXOW and UTXO failures:
// the missing redeemers once, with the NoRedeemer, NoCostModel and
// BadTranslation failures in one CollectErrors list (missingRedeemerFailures
// and collectErrorsFailure).
func preConwayCollectFailures(errs []error) []error {
	failures := make([]rankedRuleFailure, 0, len(errs))
	for i, err := range errs {
		failures = append(failures, rankedRuleFailure{rank: i, err: err})
	}
	failures = missingRedeemerFailures(failures)
	ret := make([]error, 0, len(failures))
	for _, failure := range failures {
		ret = append(ret, failure.err)
	}
	return ret
}
