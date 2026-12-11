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
	"errors"
	"slices"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// conwayLedgerRuleOrder lists the gouroboros Conway rules in the order
// cardano-node reports the failures of the conditions they implement. The
// ledger collects every failure rather than stopping at the first. Each rule
// in small-steps (applyRuleInternal in libs/small-steps/src/Control/State/
// Transition/Extended.hs) prepends its own failures and prepends a sub-rule's
// list element by element, which reverses that list. Conway applies MEMPOOL,
// which runs LEDGER, so the failures LEDGER and UTXO check come out in check
// order, while UTXOW's and GOV's come out in reverse, UTXOW's after the
// whole UTXO subtree. A cardano-ledger built after small-steps stopped
// inverting predicate failures sends every rule's failures in check order;
// this order follows cardano-node 11.2.1.
//
// LEDGER (eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Ledger.hs) runs
// its own checks, then CERTS, then GOV, then UTXOW. UTXOW
// (babbageUtxowTransition in eras/babbage/impl/src/Cardano/Ledger/Babbage/
// Rules/Utxow.hs) checks scripts, datums, redeemers, witnesses, metadata and
// the script integrity hash, then runs UTXO. UTXO (babbageUtxoValidation in
// eras/babbage/impl/src/Cardano/Ledger/Babbage/Rules/Utxo.hs, called by the
// Conway rule) runs its checks before UTXOS, which collects and runs the
// Plutus scripts. gouroboros lists its rules in a different order, with
// BadInputs first and the UTXOW checks among the UTXO ones.
var conwayLedgerRuleOrder = []lcommon.UtxoValidationRuleId{
	// LEDGER
	lcommon.UtxoValidationRuleCurrentTreasuryValue,
	lcommon.UtxoValidationRuleRefScriptSizePerTx,
	lcommon.UtxoValidationRuleWithdrawals,
	// CERTS
	lcommon.UtxoValidationRuleDelegation,
	lcommon.UtxoValidationRuleCertificateDeposits,
	lcommon.UtxoValidationRuleCommitteeCertificates,
	lcommon.UtxoValidationRulePoolCertificates,
	// GOV, in reverse: the vote checks, then the proposal checks, then the
	// unelected committee voters GOV checks before any proposal.
	lcommon.UtxoValidationRuleStakePoolVotingRestrictions,
	lcommon.UtxoValidationRuleCCVotingRestrictions,
	lcommon.UtxoValidationRuleVotingOnExpiredGovAction,
	lcommon.UtxoValidationRuleBootstrapVotingRestrictions,
	lcommon.UtxoValidationRuleUnknownGovActionIds,
	lcommon.UtxoValidationRuleUnknownVoters,
	lcommon.UtxoValidationRuleProposalAncestry,
	lcommon.UtxoValidationRuleEmptyTreasuryWithdrawals,
	// The guardrails script hash and committee update checks.
	lcommon.UtxoValidationRuleGovActionWellFormedness,
	lcommon.UtxoValidationRuleProposalNetworkIds,
	lcommon.UtxoValidationRuleProposalDeposit,
	lcommon.UtxoValidationRuleProposalReturnAccounts,
	lcommon.UtxoValidationRuleProposalReturnAddressShape,
	// actionWellFormed.
	lcommon.UtxoValidationRuleProposalProcedures,
	lcommon.UtxoValidationRuleHardForkCanFollow,
	lcommon.UtxoValidationRuleBootstrapAllowedGovActions,
	lcommon.UtxoValidationRuleUnelectedCommitteeVoters,
	// UTXOW's subtree first. UTXO, in check order:
	lcommon.UtxoValidationRuleDisjointRefInputs,
	lcommon.UtxoValidationRuleOutsideValidityInterval,
	lcommon.UtxoValidationRuleOutsideForecast,
	lcommon.UtxoValidationRuleInputSetEmpty,
	lcommon.UtxoValidationRuleNoDuplicateInputs,
	// feesOK: the fee, then validateTotalCollateral's checks.
	lcommon.UtxoValidationRuleFeeTooSmall,
	lcommon.UtxoValidationRuleCollateralKeyLocked,
	lcommon.UtxoValidationRuleCollateralContainsNonAda,
	lcommon.UtxoValidationRuleInsufficientCollateral,
	lcommon.UtxoValidationRuleCollateralEqBalance,
	lcommon.UtxoValidationRuleNoCollateralInputs,
	lcommon.UtxoValidationRuleBadInputs,
	lcommon.UtxoValidationRuleValueNotConserved,
	lcommon.UtxoValidationRuleOutputTooSmall,
	lcommon.UtxoValidationRuleOutputTooBig,
	lcommon.UtxoValidationRuleOutputBootAddrAttrsTooBig,
	lcommon.UtxoValidationRuleWrongNetwork,
	lcommon.UtxoValidationRuleWrongNetworkWithdrawal,
	lcommon.UtxoValidationRuleTransactionNetworkId,
	lcommon.UtxoValidationRuleMaxTxSize,
	lcommon.UtxoValidationRuleExUnitsTooBig,
	lcommon.UtxoValidationRuleTooManyCollateralInputs,
	// UTXOS: collectTwoPhaseScriptInputs, then script evaluation.
	lcommon.UtxoValidationRuleIsValidFlag,
	lcommon.UtxoValidationRuleCostModelsPresent,
	lcommon.UtxoValidationRuleInlineDatumsWithPlutusV1,
	lcommon.UtxoValidationRuleConwayFeaturesWithPlutusV1V2,
	lcommon.UtxoValidationRulePlutusScripts,
	// UTXOW's own checks, in reverse: the integrity hash, well-formed
	// scripts, metadata, needed then verified witnesses,
	// hasExactSetOfRedeemers (extra, then missing), datums, missing scripts,
	// native scripts.
	lcommon.UtxoValidationRuleScriptDataHash,
	lcommon.UtxoValidationRuleMalformedReferenceScripts,
	lcommon.UtxoValidationRuleMetadata,
	lcommon.UtxoValidationRuleRequiredVKeyWitnesses,
	lcommon.UtxoValidationRuleCollateralVKeyWitnesses,
	lcommon.UtxoValidationRuleSignatures,
	lcommon.UtxoValidationRuleRequiredRedeemers,
	lcommon.UtxoValidationRuleExtraneousRedeemers,
	lcommon.UtxoValidationRuleSupplementalDatums,
	lcommon.UtxoValidationRuleRedeemerAndScriptWitnesses,
	lcommon.UtxoValidationRuleScriptWitnesses,
	lcommon.UtxoValidationRuleNativeScripts,
}

// conwayRuleRanks maps each upstream rule index to its position in
// conwayLedgerRuleOrder. A rule missing from that list ranks after every
// listed one.
var conwayRuleRanks = buildConwayRuleRanks()

func buildConwayRuleRanks() []int {
	descriptors := conway.UtxoValidationRuleDescriptors()
	ranks := make([]int, len(descriptors))
	for index, descriptor := range descriptors {
		rank := slices.Index(conwayLedgerRuleOrder, descriptor.Id)
		if rank < 0 {
			rank = len(conwayLedgerRuleOrder)
		}
		ranks[index] = rank
	}
	return ranks
}

// conwayRuleRank returns the ledger position of the upstream rule with the
// given index.
func conwayRuleRank(index int) int {
	if index < 0 || index >= len(conwayRuleRanks) {
		return len(conwayLedgerRuleOrder)
	}
	return conwayRuleRanks[index]
}

// conwayRuleIdRank returns the ledger position of a rule by its Id.
func conwayRuleIdRank(id lcommon.UtxoValidationRuleId) int {
	if rank := slices.Index(conwayLedgerRuleOrder, id); rank >= 0 {
		return rank
	}
	return len(conwayLedgerRuleOrder)
}

type rankedRuleFailure struct {
	rank int
	err  error
}

// sortRuleFailures orders failures by ledger position, keeping the order
// they were found in within one position.
func sortRuleFailures(failures []rankedRuleFailure) []error {
	slices.SortStableFunc(failures, func(a, b rankedRuleFailure) int {
		return a.rank - b.rank
	})
	ret := make([]error, 0, len(failures))
	for _, failure := range failures {
		ret = append(ret, failure.err)
	}
	return ret
}

// badInputKeys returns the inputs a BadInputsUtxoError among the rule
// failures reports.
func badInputKeys(failures []rankedRuleFailure) map[string]struct{} {
	keys := map[string]struct{}{}
	for _, failure := range failures {
		bad, ok := errors.AsType[shelley.BadInputsUtxoError](failure.err)
		if !ok {
			continue
		}
		for _, input := range bad.Inputs {
			if input != nil {
				keys[input.String()] = struct{}{}
			}
		}
	}
	return keys
}

// withoutReportedBadInputs drops a rule failure that only says an input
// could not be resolved when BadInputsUTxO already names that input. The
// ledger runs every other check against the UTxO restricted to the inputs it
// knows, so an unknown input never yields a second failure; gouroboros rules
// that resolve every input stop at the first unknown one instead. A failure
// joined from several causes keeps every cause but the redundant ones.
func withoutReportedBadInputs(
	err error,
	badInputs map[string]struct{},
) error {
	if err == nil || len(badInputs) == 0 {
		return err
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		kept := make([]error, 0, len(children))
		for _, child := range children {
			if child = withoutReportedBadInputs(child, badInputs); child != nil {
				kept = append(kept, child)
			}
		}
		if len(kept) == len(children) {
			return err
		}
		return errors.Join(kept...)
	}
	input, ok := unresolvedInput(err)
	if !ok {
		return err
	}
	if _, reported := badInputs[input.String()]; reported {
		return nil
	}
	return err
}

// unresolvedInput returns the input of an input-resolution failure reached
// through single-error wrapping only; a joined error can hold other causes.
func unresolvedInput(err error) (lcommon.TransactionInput, bool) {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if _, joined := e.(interface{ Unwrap() []error }); joined {
			return nil, false
		}
	}
	if e, ok := errors.AsType[lcommon.InputResolutionError](err); ok {
		return e.Input, e.Input != nil
	}
	if e, ok := errors.AsType[*lcommon.InputResolutionError](err); ok &&
		e != nil {
		return e.Input, e.Input != nil
	}
	if e, ok := errors.AsType[lcommon.ReferenceInputResolutionError](err); ok {
		return e.Input, e.Input != nil
	}
	if e, ok := errors.AsType[*lcommon.ReferenceInputResolutionError](err); ok &&
		e != nil {
		return e.Input, e.Input != nil
	}
	return nil, false
}

// withoutRedundantScriptDataHashFailures drops the redeemer-witness rule's
// complaint that a script data hash has no redeemers. The ledger has no such
// failure: checkScriptIntegrityHash (Alonzo Rules/Utxow.hs) alone judges that
// hash, as a mismatch when it covers redeemers the transaction does not
// carry, or not at all when a Plutus language in use makes it the expected
// hash. The complaint is kept only while an integrity failure remains that
// could not be judged against the ledger's expected hash.
func withoutRedundantScriptDataHashFailures(
	failures []rankedRuleFailure,
) []rankedRuleFailure {
	unjudged := slices.ContainsFunc(failures, func(f rankedRuleFailure) bool {
		if _, ok := errors.AsType[*ScriptIntegrityHashMismatchError](f.err); ok {
			return false
		}
		return isScriptIntegrityFailure(f.err)
	})
	if unjudged {
		return failures
	}
	return slices.DeleteFunc(failures, func(f rankedRuleFailure) bool {
		_, ok := errors.AsType[lcommon.MissingRedeemersForScriptDataHashError](f.err)
		return ok
	})
}

// conwayFailureRank returns the ledger position of a failure the upstream
// rule with the given index found. Two gouroboros rules each bundle GOV
// proposal checks the ledger runs apart (conwayGovTransition in Conway/
// Rules/Gov.hs): GovActionWellFormedness sits where GOV checks the guardrails
// script hash and committee updates, ProposalProcedures where it runs
// actionWellFormed, and each failure ranks with the check that finds it.
func conwayFailureRank(index int, err error) int {
	if _, ok := errors.AsType[conway.CommitteeMemberAlreadyExpiredError](err); ok {
		return conwayRuleIdRank(lcommon.UtxoValidationRuleGovActionWellFormedness)
	}
	if _, ok := errors.AsType[conway.MalformedGovActionError](err); ok {
		return conwayRuleIdRank(lcommon.UtxoValidationRuleProposalProcedures)
	}
	return conwayRuleRank(index)
}
