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
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/internal/txsize"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// ErrExUnitsOverflow is returned when ExUnits
// summation would overflow int64.
var ErrExUnitsOverflow = errors.New(
	"execution units overflow int64",
)

type semanticRuleValidationError struct {
	err error
}

func (e *semanticRuleValidationError) Error() string { return e.err.Error() }
func (e *semanticRuleValidationError) Unwrap() error { return e.err }

type localRuleValidationError struct {
	err error
}

func (e *localRuleValidationError) Error() string { return e.err.Error() }
func (e *localRuleValidationError) Unwrap() error { return e.err }

type validationErrorWithCause struct {
	message string
	cause   error
}

func (e validationErrorWithCause) Error() string { return e.message }
func (e validationErrorWithCause) Unwrap() error { return e.cause }

// IsSemanticRuleValidationError reports whether an error came from a
// deterministic era validation rule. Callers use the rule boundary rather
// than concrete error types so new ledger verdicts inherit the right
// disposition without classifying errors from injected validators.
func IsSemanticRuleValidationError(err error) bool {
	var semanticErr *semanticRuleValidationError
	return errors.As(err, &semanticErr)
}

func semanticRuleValidationErrorFor(err error) error {
	if err == nil {
		return nil
	}
	var localErr *localRuleValidationError
	if errors.As(err, &localErr) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, hardfork.ErrPastHorizon) {
		return err
	}
	var validationErr *lcommon.ValidationError
	if errors.As(err, &validationErr) &&
		validationErr.Type == lcommon.ValidationErrorTypeConfiguration {
		return err
	}
	return &semanticRuleValidationError{err: err}
}

func localRuleValidationErrorFor(err error) error {
	if err == nil {
		return nil
	}
	return &localRuleValidationError{err: err}
}

type phase2ValidationSkipper interface {
	SkipPhase2Validation() bool
}

type evaluationContextProvider interface {
	EvaluationContext() context.Context
}

func evaluationContext(ls lcommon.LedgerState) context.Context {
	provider, ok := stateCapability[evaluationContextProvider](ls)
	if !ok || provider.EvaluationContext() == nil {
		return context.Background()
	}
	return provider.EvaluationContext()
}

func checkEvaluationCanceled(ls lcommon.LedgerState) error {
	return evaluationContext(ls).Err()
}

// MinPoolMarginProvider is satisfied by the dingo ledger state to expose the
// CIP-23 minimum pool margin to era validation, mirroring phase2ValidationSkipper.
// Exported so implementers (e.g. *ledger.LedgerView) can assert conformance at
// compile time; a signature drift here would otherwise silently disable the
// CIP-23 pool-margin-floor certificate rule at runtime.
type MinPoolMarginProvider interface {
	MinPoolMargin() *big.Rat
}

// CommitteeCredentialState is the optional ledger-state capability used by
// Dingo's Conway and Dijkstra validation compositions to preserve key/script
// credential tags. The legacy hash-only LedgerState committee methods cannot
// distinguish credentials that share a hash.
//
// The method set is identical to gouroboros
// ledger/common.CommitteeCredentialState, so the compile-time assertions
// against this interface (ledger.LedgerView, conformance DingoStateProvider)
// also prove those types satisfy the upstream capability. Keep the two in
// sync: the upstream Conway rules type-assert for it and fail closed when the
// assertion misses, so a signature drift here would silently disable committee
// validation rather than fail to build. Once the gouroboros pin exports it,
// alias this to the upstream type instead of redeclaring it.
type CommitteeCredentialState interface {
	CommitteeStateAvailable() (bool, error)
	CommitteeCredentialMember(
		lcommon.Credential,
	) (*lcommon.CommitteeMember, error)
	CommitteeHotCredentialMember(
		lcommon.Credential,
	) (*lcommon.CommitteeMember, error)
}

// stateCapability returns ls as T, or else the provider beneath ls's
// validation adapters as T. An adapter such as the state that layers pending
// transactions over a ledger view exposes the LedgerState methods but not the
// view's optional capabilities, so asserting on ls alone reads a capability
// the ledger has as absent.
func stateCapability[T any](ls lcommon.LedgerState) (T, bool) {
	if capability, ok := ls.(T); ok {
		return capability, true
	}
	capability, ok := lcommon.UnwrapLedgerState(ls).(T)
	return capability, ok
}

// minPoolMarginFromLedgerState returns the CIP-23 minimum pool margin the ledger
// state enforces, or nil when the state does not provide one (feature disabled).
func minPoolMarginFromLedgerState(ls lcommon.LedgerState) *big.Rat {
	provider, ok := stateCapability[MinPoolMarginProvider](ls)
	if !ok {
		return nil
	}
	return provider.MinPoolMargin()
}

// checkPoolMarginFloor enforces the CIP-23 rule that each pool registration
// certificate's margin (variable fee) is at least minMargin. It is a no-op when
// minMargin is nil (feature disabled). A nil certificate margin is treated as 0.
// Non-pool-registration certificates are ignored.
func checkPoolMarginFloor(
	certs []lcommon.Certificate,
	minMargin *big.Rat,
) error {
	if minMargin == nil {
		return nil
	}
	for _, cert := range certs {
		reg, ok := cert.(*lcommon.PoolRegistrationCertificate)
		if !ok {
			continue
		}
		if reg == nil {
			continue
		}
		margin := reg.Margin.Rat
		if margin == nil {
			margin = new(big.Rat)
		}
		if margin.Cmp(minMargin) < 0 {
			return fmt.Errorf(
				"pool %x margin %s below minimum pool margin %s",
				reg.Operator.Bytes(),
				margin.RatString(),
				minMargin.RatString(),
			)
		}
	}
	return nil
}

type indexedUtxoValidationRule struct {
	index          int
	validationFunc lcommon.UtxoValidationRuleFunc
}

type preverifiedSignaturesProvider interface {
	PreverifiedSignatures() *lcommon.PreverifiedSignatures
}

func reusePreverifiedSignatures(
	validationFunc lcommon.UtxoValidationRuleFunc,
) lcommon.UtxoValidationRuleFunc {
	return func(
		tx lcommon.Transaction,
		slot uint64,
		ls lcommon.LedgerState,
		pp lcommon.ProtocolParameters,
	) error {
		var signatures *lcommon.PreverifiedSignatures
		if provider, ok := stateCapability[preverifiedSignaturesProvider](ls); ok {
			signatures = provider.PreverifiedSignatures()
		}
		// Without a result computed ahead for this validation, reuse the
		// outcome of an earlier validation of the same transaction.
		if signatures == nil {
			if cache := signatureResultCacheFor(ls); cache != nil {
				signatures = cache.Verify(tx)
			}
		}
		if signatures == nil {
			return validationFunc(tx, slot, ls, pp)
		}
		err := lcommon.VerifyTransactionWithSignatures(
			tx,
			slot,
			ls,
			pp,
			[]lcommon.UtxoValidationRuleFunc{validationFunc},
			signatures,
		)
		if err == nil {
			return nil
		}
		return errors.Unwrap(err)
	}
}

const (
	noUtxoValidationRuleIndex = -1

	conwayRefScriptCostStride = 25_600
)

func shouldSkipPhase2Validation(
	ls lcommon.LedgerState,
) bool {
	skipper, ok := stateCapability[phase2ValidationSkipper](ls)
	return ok && skipper.SkipPhase2Validation()
}

func protocolMajorVersion(pp lcommon.ProtocolParameters) uint {
	versioned, ok := pp.(interface{ ProtocolMajorVersion() uint })
	if !ok {
		return 0
	}
	return versioned.ProtocolMajorVersion()
}

// CommitteeMemberAlreadyResignedError indicates a committee cold-key
// resignation certificate for a member already resigned, in ledger state or
// by an earlier certificate of the same transaction.
//
// Reference: ConwayCommitteeHasPreviouslyResigned in GOVCERT,
// eras/conway/impl/src/Cardano/Ledger/Conway/Rules/GovCert.hs.
type CommitteeMemberAlreadyResignedError struct {
	ColdCredential lcommon.Credential
}

func (e CommitteeMemberAlreadyResignedError) Error() string {
	return fmt.Sprintf(
		"committee member already resigned: %x",
		e.ColdCredential.Credential[:],
	)
}

// committeeCredentialKey is a comparable identity for a committee cold
// credential. Credential embeds cbor.DecodeStoreCbor, which is not itself
// comparable, so a full tagged identity must be projected out to use as a map
// key; a hash-only key would conflate a key-hash and script-hash credential
// that happen to share hash bytes.
type committeeCredentialKey struct {
	credType   uint
	credential lcommon.CredentialHash
}

func committeeCredentialKeyFor(
	credential lcommon.Credential,
) committeeCredentialKey {
	return committeeCredentialKey{
		credType:   credential.CredType,
		credential: credential.Credential,
	}
}

// validateCommitteeCertificates preserves the full cold credential identity
// when the ledger state exposes Dingo's tag-aware capability. Other state
// implementations retain the upstream hash-only behavior.
//
// Committee certificates are processed sequentially within the transaction:
// a resignation certificate is tracked in resignedInTx so a later certificate
// for the same credential sees it, rather than every certificate querying
// only the pre-transaction snapshot.
func validateCommitteeCertificates(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	// Committee certificates belong to the CERTS state transition. A
	// phase-2-invalid transaction only applies its collateral effects, so it
	// must not inspect or reject against committee state.
	if !tx.IsValid() {
		return nil
	}
	if _, ok := tx.(*gdijkstra.DijkstraTransaction); ok {
		if err := gdijkstra.UtxoValidateCommitteeCertificates(
			tx, slot, ls, pp,
		); err != nil {
			return err
		}
	}
	state, ok := stateCapability[CommitteeCredentialState](ls)
	if !ok {
		return conway.UtxoValidateCommitteeCertificates(tx, slot, ls, pp)
	}
	// Availability is resolved on the first lookup rather than up front, so a
	// transaction carrying no committee certificate never pays for the query.
	// The second result reports whether the answer is authoritative; a nil
	// member is only non-membership when it is.
	var availabilityKnown, available bool
	committeeMember := func(
		coldCredential lcommon.Credential,
	) (*lcommon.CommitteeMember, bool, error) {
		if !availabilityKnown {
			resolved, err := state.CommitteeStateAvailable()
			if err != nil {
				return nil, false, err
			}
			available, availabilityKnown = resolved, true
		}
		if !available {
			return nil, false, nil
		}
		member, err := state.CommitteeCredentialMember(coldCredential)
		return member, true, err
	}
	resignedInTx := make(map[committeeCredentialKey]bool)
	for _, cert := range tx.Certificates() {
		var (
			credential lcommon.Credential
			operation  string
			authorize  bool
		)
		switch c := cert.(type) {
		case *lcommon.AuthCommitteeHotCertificate:
			credential = c.ColdCredential
			operation = "authorize hot key"
			authorize = true
		case *lcommon.ResignCommitteeColdCertificate:
			credential = c.ColdCredential
			operation = "resign"
		default:
			continue
		}
		key := committeeCredentialKeyFor(credential)
		member, authoritative, err := committeeMember(credential)
		if err != nil {
			// A failed lookup is never authorization: fail closed.
			return conway.CommitteeMemberLookupError{
				Credential: credential.Credential,
				Err:        err,
			}
		}
		if member == nil {
			if !authoritative {
				// Dingo holds no committee state for this snapshot, so
				// non-membership cannot be established beyond what this
				// transaction's own certificates have already done. An
				// earlier certificate's resignation must still be honored,
				// or a resign-then-resign or resign-then-authorize sequence
				// within one transaction would pass uninspected whenever
				// committee state happens to be unavailable. See
				// LedgerView.CommitteeStateAvailable.
				if resignedInTx[key] {
					if authorize {
						return conway.ResignedCommitteeMemberHotKeyError{
							ColdKey:        credential.Credential,
							ColdCredential: credential,
						}
					}
					return CommitteeMemberAlreadyResignedError{
						ColdCredential: credential,
					}
				}
				if !authorize {
					resignedInTx[key] = true
				}
				continue
			}
			return conway.NotCommitteeMemberError{
				Credential:     credential.Credential,
				ColdCredential: credential,
				Operation:      operation,
			}
		}
		resigned := member.Resigned || resignedInTx[key]
		if resigned {
			if authorize {
				return conway.ResignedCommitteeMemberHotKeyError{
					ColdKey:        credential.Credential,
					ColdCredential: credential,
				}
			}
			return CommitteeMemberAlreadyResignedError{
				ColdCredential: credential,
			}
		}
		if !authorize {
			resignedInTx[key] = true
		}
	}
	return nil
}

// validateUnknownVoters rejects a vote cast by a voter that does not exist
// (Conway GOV, VotersDoNotExist). cardano-ledger resolves every voter against
// the certificate state after the transaction's own certificates (Conway
// LEDGER passes certStateAfterCERTS to GOV), so a DRep, stake pool or
// committee hot credential registered or authorized earlier in the same
// transaction is known, and a DRep deregistered or a hot credential replaced
// or resigned there is not. Dijkstra sub-transactions are resolved in order
// before the top-level transaction, each seeing the certificates of the
// levels before it. Credentials keep their key/script tags throughout, and a
// committee hot credential is known while any cold credential authorizes it:
// the mapping from hot to cold credential is not unique
// (authorizedHotCommitteeCredentials).
func validateUnknownVoters(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	// Votes belong to the GOV state transition, which a phase-2-invalid
	// transaction does not apply. This must precede the upstream Dijkstra
	// call, which resolves protocol parameters and ledger-state levels before
	// it reaches any validity check.
	if !tx.IsValid() {
		return nil
	}
	if _, isDijkstra := tx.(*gdijkstra.DijkstraTransaction); isDijkstra {
		if err := gdijkstra.UtxoValidateUnknownVoters(tx, slot, ls, pp); err != nil {
			return err
		}
	}
	state, ok := stateCapability[CommitteeCredentialState](ls)
	if !ok {
		if _, isDijkstra := tx.(*gdijkstra.DijkstraTransaction); isDijkstra {
			return nil
		}
		return conway.UtxoValidateUnknownVoters(tx, slot, ls, pp)
	}
	overlay := newVoterOverlay(ls, state)
	for _, level := range governanceLevels(tx) {
		overlay.applyCertificates(level.certificates)
		if err := overlay.validateVoters(level.votes); err != nil {
			return err
		}
	}
	return nil
}

// ParameterChangeProtocolVersionError indicates that a ParameterChange
// governance action set protocol-version key 14, which the reference
// excludes from PParamsUpdate entirely.
type ParameterChangeProtocolVersionError struct {
	ProposalIndex int
}

func (e ParameterChangeProtocolVersionError) Error() string {
	return fmt.Sprintf(
		"proposal %d: ParameterChange must not set protocol-version (key 14); only HardForkInitiation can change protocol version",
		e.ProposalIndex,
	)
}

// parameterChangeSetsProtocolVersionKey reports whether a ParameterChange's
// raw CBOR param-update map contains key 14 (protocolVersion) at all,
// independent of what it decoded to. A present-but-null value decodes a
// pointer field to the same nil the field takes when the key is absent
// entirely, so the decoded pointer alone cannot distinguish "not requested"
// from "requested null" -- the same distinction
// conwayCurrentTreasuryValuePresent draws for transaction-body key 21. The
// reference rejects a ParameterChange carrying key 14 whatever value it
// holds, so presence, not a specific decoded value, is what must be
// rejected.
func parameterChangeSetsProtocolVersionKey(paramUpdateCbor []byte) bool {
	if len(paramUpdateCbor) == 0 {
		// No raw CBOR to inspect (e.g. an update built in Go without going
		// through decode). The caller's decoded-pointer check already
		// covers this case.
		return false
	}
	var fields map[uint]cbor.RawMessage
	if _, err := cbor.Decode(paramUpdateCbor, &fields); err != nil {
		// The type already decoded successfully from this CBOR, so a
		// failure here means the raw bytes and typed value disagree. Fail
		// closed rather than silently admit the proposal.
		return true
	}
	_, ok := fields[14]
	return ok
}

// validateParameterChangeExcludesProtocolVersion rejects a Conway or
// Dijkstra ParameterChange governance action that carries protocol-version
// key 14. The reference excludes protocol version from PParamsUpdate: a
// protocol change must go through HardForkInitiation instead, which carries
// separate SPO/DRep threshold semantics and, at PV9, bootstrap restrictions
// that a same-purpose ParameterChange would otherwise bypass. Rejecting here,
// before ProcessProposals, keeps a malformed proposal from ever being persisted
// or reaching enactment.
func validateParameterChangeExcludesProtocolVersion(
	tx lcommon.Transaction,
	_ uint64,
	_ lcommon.LedgerState,
	_ lcommon.ProtocolParameters,
) error {
	return validateProposalsExcludeProtocolVersion(tx.ProposalProcedures())
}

// validateProposalsExcludeProtocolVersion checks one transaction level's
// proposals, so a Dijkstra sub-transaction is held to the rule
// validateParameterChangeExcludesProtocolVersion describes.
func validateProposalsExcludeProtocolVersion(
	proposals []lcommon.ProposalProcedure,
) error {
	for i, proposal := range proposals {
		var setsProtocolVersion bool
		switch action := proposal.GovAction().(type) {
		case *conway.ConwayParameterChangeGovAction:
			setsProtocolVersion = action != nil &&
				(action.ParamUpdate.ProtocolVersion != nil ||
					parameterChangeSetsProtocolVersionKey(
						action.ParamUpdate.Cbor(),
					))
		case *gdijkstra.DijkstraParameterChangeGovAction:
			setsProtocolVersion = action != nil &&
				(action.ParamUpdate.ProtocolVersion != nil ||
					parameterChangeSetsProtocolVersionKey(
						action.ParamUpdate.Cbor(),
					))
		}
		if setsProtocolVersion {
			return ParameterChangeProtocolVersionError{ProposalIndex: i}
		}
	}
	return nil
}

// isConwayBootstrapPhase reports whether pp is Conway protocol parameters
// with major version PV9: the initial Conway "bootstrap phase", before the
// Plomin hard fork lifts its restrictions at PV10. Mirrors gouroboros's
// unexported conway.isInConwayBootstrapPhase, which this package cannot call
// directly.
func isConwayBootstrapPhase(pp lcommon.ProtocolParameters) bool {
	conwayPp, ok := pp.(*conway.ConwayProtocolParameters)
	if !ok {
		return false
	}
	major := conwayPp.ProtocolVersion.Major
	return major >= lcommon.ProtocolVersionConway &&
		major < lcommon.ProtocolVersionPlomin
}

// validateDelegationConwayBootstrapAware wraps the upstream Conway
// delegation-certificate rule (conway.UtxoValidateDelegation) to relax the
// vote-delegation DRep-registration check during the Conway bootstrap phase
// (PV9), matching cardano-ledger's checkDRepRegistered in
// Cardano.Ledger.Conway.Rules.Deleg:
//
//	checkDRepRegistered = \case
//	  DRepAlwaysAbstain -> pure ()
//	  DRepAlwaysNoConfidence -> pure ()
//	  DRepCredential targetDRep -> do
//	    unless (hardforkConwayBootstrapPhase (pp ^. ppProtocolVersionL)) $
//	      targetDRep `Map.member` dReps ?! injectFailure
//	        (DelegateeDRepNotRegisteredDELEG targetDRep)
//
// Only the DRep-registered branch is bootstrap-relaxed upstream: stake
// credential registration, pool registration, and every other delegation
// check in conway.UtxoValidateDelegation stay fully enforced, since this
// wrapper defers to the upstream function unchanged and only swallows the
// one error it can produce for a target DRep that has not registered yet.
//
// Without this, a genuinely valid PV9 vote-delegation certificate (or the
// combined stake-vote-delegation/registration certificate variants, which
// share the same DRep-registration check and error type) targeting a DRep
// that only registers later is rejected forever, wedging block application.
// Live incident: dingo rejected a Preview block at slot 55847379 (epoch
// 646, ~2024-08-01) delegating to DRep credential
// 0e4bdd698b4cc2f2e518b4b1fa5190d0bc566ac42f93c26986ecaa79, which Koios
// shows registering only around 2025-02-20 (block_time 1740052671) — seven
// months after the delegation. cardano-ledger's PV10 (Plomin) HARDFORK rule
// (updateDRepDelegations, ported in dingo as
// LedgerState.ClearDanglingDRepDelegations) exists specifically to clean up
// this kind of dangling pre-PV10 delegation, which only makes sense if the
// delegation was accepted onto the chain in the first place.
func validateDelegationConwayBootstrapAware(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	err := conway.UtxoValidateDelegation(tx, slot, ls, pp)
	if err == nil {
		return nil
	}
	var drepErr conway.DelegateVoteToUnregisteredDRepError
	if errors.As(err, &drepErr) && isConwayBootstrapPhase(pp) {
		return nil
	}
	return err
}

// validatePlutusOutcome requires the locally evaluated phase-2 result to
// match the transaction's declared validity flag. A failed script is the
// expected outcome for an invalid transaction; every other validation error
// remains a hard failure because it does not establish that script execution
// itself failed.
func validatePlutusOutcome(tx lcommon.Transaction, phase2Err error) error {
	if tx.IsValid() {
		return phase2Err
	}
	if phase2Err == nil {
		return validationErrorWithCause{
			message: "transaction declared invalid but Plutus scripts succeeded",
			cause:   lcommon.UnexpectedPlutusScriptSuccessError{},
		}
	}
	if _, ok := errors.AsType[conway.PlutusScriptFailedError](phase2Err); ok {
		return nil
	}
	return phase2Err
}

// txHasRedeemers reports whether the transaction carries at least one redeemer.
//
// Redeemers are what drive Plutus phase-2 evaluation: every Plutus script a
// transaction runs needs one, so a transaction without any runs no Plutus
// script. Native scripts are phase-1 and never reach evaluation.
//
// Callers use this to avoid building a Plutus script context (TxInfo) for a
// transaction that has no script to evaluate. That is not merely wasted work:
// the context embeds the transaction's validity interval translated to
// wall-clock time, so building it converts the transaction's TTL through the
// bounded HFC forecast horizon and fails with hardfork.ErrPastHorizon whenever
// the TTL lies past that horizon — rejecting canonical, script-free
// transactions. cardano-ledger only translates the validity interval while
// assembling the context for the Plutus scripts a transaction actually needs
// (Alonzo collectPlutusScriptsWithContext), and ValidateTxConway already
// follows that shape here via txInfoCache.
func txHasRedeemers(tx lcommon.Transaction) bool {
	witnesses := tx.Witnesses()
	if witnesses == nil {
		return false
	}
	redeemers := witnesses.Redeemers()
	if redeemers == nil {
		return false
	}
	for range redeemers.Iter() {
		return true
	}
	return false
}

func buildIndexedUtxoValidationRulesWithSkips(
	descriptors []lcommon.UtxoValidationRuleDescriptor,
	rules []lcommon.UtxoValidationRuleFunc,
	skipRuleIds []lcommon.UtxoValidationRuleId,
) []indexedUtxoValidationRule {
	skipIndexes := make(map[int]struct{}, len(skipRuleIds))
	for _, skipRuleId := range skipRuleIds {
		resolvedIndex := resolveUtxoValidationSkipIndex(
			descriptors,
			rules,
			skipRuleId,
		)
		skipIndexes[resolvedIndex] = struct{}{}
	}
	ret := make([]indexedUtxoValidationRule, 0, len(rules))
	for idx, validationFunc := range rules {
		if _, ok := skipIndexes[idx]; ok {
			continue
		}
		if descriptors[idx].Id == lcommon.UtxoValidationRuleSignatures {
			validationFunc = reusePreverifiedSignatures(validationFunc)
		}
		ret = append(ret, indexedUtxoValidationRule{
			index:          idx,
			validationFunc: validationFunc,
		})
	}
	return ret
}

// buildSizeFeeValidationRules builds an era's rule list with the upstream
// max-size and minimum-fee rules replaced by local ones. The upstream rules
// size a transaction with common.TxSize, which discounts the IsValid byte only
// for a definite-length four-element envelope, so an indefinite-length or
// wide-header envelope is sized by its wire length. The replacements sit at
// the upstream rules' positions so error ordering is unchanged.
func buildSizeFeeValidationRules(
	descriptors []lcommon.UtxoValidationRuleDescriptor,
	rules []lcommon.UtxoValidationRuleFunc,
	skipRuleIds []lcommon.UtxoValidationRuleId,
	maxSize lcommon.UtxoValidationRuleFunc,
	minFee lcommon.UtxoValidationRuleFunc,
) []indexedUtxoValidationRule {
	skips := append(
		slices.Clone(skipRuleIds),
		lcommon.UtxoValidationRuleMaxTxSize,
		lcommon.UtxoValidationRuleFeeTooSmall,
	)
	ret := buildIndexedUtxoValidationRulesWithSkips(descriptors, rules, skips)
	ret = append(ret,
		indexedUtxoValidationRule{
			index: resolveUtxoValidationSkipIndex(
				descriptors, rules, lcommon.UtxoValidationRuleMaxTxSize,
			),
			validationFunc: maxSize,
		},
		indexedUtxoValidationRule{
			index: resolveUtxoValidationSkipIndex(
				descriptors, rules, lcommon.UtxoValidationRuleFeeTooSmall,
			),
			validationFunc: minFee,
		},
	)
	slices.SortFunc(ret, func(a, b indexedUtxoValidationRule) int {
		return a.index - b.index
	})
	return ret
}

// resolveUtxoValidationSkipIndex returns the position of the upstream rule
// carrying the stable semantic identifier skipRuleId.
//
// Resolution is by rule Id and must never fall back to validation function
// identity or runtime function name. gouroboros builds several era rule lists
// with common.ComposeUtxoValidationRules, which replaces every phase-2-gated
// entry with an anonymous wrapper closure, and it moves shared rules between
// era packages across releases. Both erase function identity while leaving the
// Id intact, so a function-keyed resolver panics at package initialization on
// an ordinary upstream refactor.
//
// It panics when the Id is empty, absent, or duplicated, and when the upstream
// descriptor list and rule list have diverged in length, so an upstream change
// fails loudly instead of silently leaving an upstream rule in place or
// removing the wrong one.
func resolveUtxoValidationSkipIndex(
	descriptors []lcommon.UtxoValidationRuleDescriptor,
	rules []lcommon.UtxoValidationRuleFunc,
	skipRuleId lcommon.UtxoValidationRuleId,
) int {
	if skipRuleId == "" {
		panic("UTxO validation skip rule Id is empty")
	}
	if len(descriptors) != len(rules) {
		panic(fmt.Sprintf(
			"UTxO validation rule %q: upstream descriptor count %d does not match rule count %d",
			skipRuleId,
			len(descriptors),
			len(rules),
		))
	}
	found := noUtxoValidationRuleIndex
	for index, descriptor := range descriptors {
		if descriptor.Id != skipRuleId {
			continue
		}
		if found != noUtxoValidationRuleIndex {
			panic(fmt.Sprintf(
				"UTxO validation rule %q resolves to multiple upstream rule indexes %d and %d",
				skipRuleId,
				found,
				index,
			))
		}
		found = index
	}
	if found == noUtxoValidationRuleIndex {
		panic(fmt.Sprintf(
			"UTxO validation rule %q is absent from the upstream validation rule descriptors",
			skipRuleId,
		))
	}
	if rules[found] == nil {
		panic(fmt.Sprintf(
			"UTxO validation rule %q resolves to a nil upstream rule at index %d",
			skipRuleId,
			found,
		))
	}
	return found
}

// remainingExUnits returns the part of limit not yet consumed, floored at zero
// in each dimension. Evaluating each redeemer against it keeps the
// transaction's total work within the limit instead of granting every
// redeemer the whole limit.
func remainingExUnits(limit, used lcommon.ExUnits) lcommon.ExUnits {
	return lcommon.ExUnits{
		Memory: max(limit.Memory-used.Memory, 0),
		Steps:  max(limit.Steps-used.Steps, 0),
	}
}

// SafeAddExUnits adds two ExUnits values with
// overflow detection. Returns an error if either
// the Memory or Steps sum would exceed
// math.MaxInt64.
func SafeAddExUnits(
	a, b lcommon.ExUnits,
) (lcommon.ExUnits, error) {
	if a.Memory < 0 || b.Memory < 0 {
		return lcommon.ExUnits{}, fmt.Errorf(
			"%w: negative memory %d, %d",
			ErrExUnitsOverflow,
			a.Memory,
			b.Memory,
		)
	}
	if a.Steps < 0 || b.Steps < 0 {
		return lcommon.ExUnits{}, fmt.Errorf(
			"%w: negative steps %d, %d",
			ErrExUnitsOverflow,
			a.Steps,
			b.Steps,
		)
	}
	if a.Memory > 0 && b.Memory > math.MaxInt64-a.Memory {
		return lcommon.ExUnits{}, fmt.Errorf(
			"%w: memory %d + %d",
			ErrExUnitsOverflow,
			a.Memory,
			b.Memory,
		)
	}
	if a.Steps > 0 && b.Steps > math.MaxInt64-a.Steps {
		return lcommon.ExUnits{}, fmt.Errorf(
			"%w: steps %d + %d",
			ErrExUnitsOverflow,
			a.Steps,
			b.Steps,
		)
	}
	return lcommon.ExUnits{
		Memory: a.Memory + b.Memory,
		Steps:  a.Steps + b.Steps,
	}, nil
}

// TxSizeForFee computes the transaction size used in the Cardano fee formula.
// Shelley through Conway use the canonical three-element array
// [body, witnesses, auxiliary_data] that toCBORForSizeComputation encodes:
// the retained components keep their exact bytes while non-canonical outer
// framing and an optional IsValid component do not contribute. A
// preAlonzoRebuiltWireSize transaction assembled from block components is
// sized from the same parts. Dijkstra retains its own three-component
// envelope behavior.
func TxSizeForFee(tx lcommon.Transaction) uint64 {
	if size, ok := preAlonzoRebuiltWireSize(tx); ok {
		return size
	}
	if tx.Type() < 0 {
		return uint64(len(tx.Cbor()))
	}
	return txsize.FromCBOR(
		uint(tx.Type()), // #nosec G115 -- transaction era IDs are non-negative
		tx.Cbor(),
	)
}

// preAlonzoRebuiltWireSize returns the wire size of a Shelley or Allegra
// transaction that was rebuilt from separately decoded components rather than
// decoded from a complete transaction encoding.
//
// ShelleyBlock.Transactions and AllegraBlock.Transactions construct each
// transaction from the block's parallel body, witness-set, and auxiliary-data
// arrays, so the resulting value carries no stored transaction CBOR. The
// current upstream body and witness encoders preserve their component wire
// bytes; this helper explicitly reconstructs the fee-relevant transaction
// size from those bytes and the three-element transaction envelope.
//
// The size is rebuilt from the preserved component bytes: a 1-byte
// definite-length 3-element array header, the body and witness-set bytes as
// they appeared on the wire, and either the auxiliary data bytes or a 1-byte
// CBOR null. A non-empty body or witness-set Cbor() is only ever set by that
// component's UnmarshalCBOR, so these bytes are the ones that were decoded.
//
// Transactions that do carry stored transaction CBOR are left to the caller's
// len(tx.Cbor()), so no size that a node observed on the wire is recomputed
// here. MaryTransactionBody likewise implements MarshalCBOR and returns its
// preserved bytes, so Mary does not need this helper.
func preAlonzoRebuiltWireSize(tx lcommon.Transaction) (uint64, bool) {
	var storedCbor, bodyCbor, witnessCbor []byte
	var auxData lcommon.AuxiliaryData
	var metadata lcommon.TransactionMetadatum
	switch tmpTx := tx.(type) {
	case *shelley.ShelleyTransaction:
		storedCbor = tmpTx.DecodeStoreCbor.Cbor()
		bodyCbor = tmpTx.Body.Cbor()
		witnessCbor = tmpTx.WitnessSet.Cbor()
		auxData = tmpTx.AuxiliaryData()
		metadata = tmpTx.Metadata()
	case *allegra.AllegraTransaction:
		storedCbor = tmpTx.DecodeStoreCbor.Cbor()
		bodyCbor = tmpTx.Body.Cbor()
		witnessCbor = tmpTx.WitnessSet.Cbor()
		auxData = tmpTx.AuxiliaryData()
		metadata = tmpTx.Metadata()
	default:
		return 0, false
	}
	if len(storedCbor) > 0 {
		// Decoded from a complete transaction encoding, so those are the
		// bytes the node received.
		return 0, false
	}
	if len(bodyCbor) == 0 || len(witnessCbor) == 0 {
		return 0, false
	}
	// The third wire element is the auxiliary data, or CBOR null when the
	// transaction has none. Bail out rather than guess when auxiliary data is
	// present but its original bytes are not, so the caller falls back to
	// len(tx.Cbor()).
	auxSize := 1 // CBOR null auxiliary data
	switch {
	case auxData != nil && len(auxData.Cbor()) > 0:
		auxSize = len(auxData.Cbor())
	case auxData != nil || metadata != nil:
		return 0, false
	}
	// 1 byte for the definite-length 3-element array header.
	return uint64(1 + len(bodyCbor) + len(witnessCbor) + auxSize), true
}

// validatePreAlonzoTx runs a pre-Alonzo era's UTxO validation rules and then
// applies Dingo's size and fee checks in place of the upstream fee and
// max-size rules that buildIndexedUtxoValidationRulesWithSkips removed.
//
// Both replacements derive their size from TxSizeForFee. Keeping both checks
// on TxSizeForFee makes the local validation path explicit and consistent with
// the fee calculation, matching cardano-ledger, where validateMaxTxSizeUTxO
// and the minimum-fee calculation both read sizeTxF.
func validatePreAlonzoTx(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
	rules []indexedUtxoValidationRule,
	maxTxSize uint,
	minFeeA uint,
	minFeeB uint,
) error {
	errs := make([]error, 0, len(rules)+3)
	for _, rule := range rules {
		errs = append(errs, preConwayRuleFailureDetail(
			rule.validationFunc(tx, slot, ls, pp), tx, slot, ls, pp,
		))
	}
	errs = withSkippedMissingWitnesses(errs, tx, slot, ls, pp)
	errs = append(errs, ValidateTxSize(tx, maxTxSize))
	errs = append(errs, ValidateTxFee(tx, minFeeA, minFeeB, nil, nil))
	return errors.Join(errs...)
}

// ValidateTxSize checks that the transaction size does
// not exceed the protocol parameter maximum.
func ValidateTxSize(
	tx lcommon.Transaction,
	maxTxSize uint,
) error {
	size := TxSizeForFee(tx)
	if size > uint64(maxTxSize) {
		return validationErrorWithCause{
			message: fmt.Sprintf(
				"transaction size %d exceeds maximum %d",
				size,
				maxTxSize,
			),
			cause: shelley.MaxTxSizeUtxoError{
				TxSize:    uint(size), // #nosec G115 -- size is compared against a uint above
				MaxTxSize: maxTxSize,
			},
		}
	}
	return nil
}

// maxTxSizeRule adapts ValidateTxSize to a UTxO validation rule so an era can
// replace the upstream max-size rule, which measures the wire length of the
// transaction rather than TxSizeForFee. maxTxSize extracts the limit from the
// era's protocol parameters.
func maxTxSizeRule(
	maxTxSize func(lcommon.ProtocolParameters) (uint, bool),
) lcommon.UtxoValidationRuleFunc {
	return func(
		tx lcommon.Transaction,
		_ uint64,
		_ lcommon.LedgerState,
		pp lcommon.ProtocolParameters,
	) error {
		limit, ok := maxTxSize(pp)
		if !ok {
			return ErrIncompatibleProtocolParams
		}
		return ValidateTxSize(tx, limit)
	}
}

// feeParams are the protocol parameters the Alonzo-family minimum-fee rule
// reads.
type feeParams struct {
	minFeeA uint
	minFeeB uint
	costs   lcommon.ExUnitPrice
}

// minFeeRule adapts ValidateTxFee to a UTxO validation rule so an era can
// replace the upstream fee rule, which sizes the transaction by its wire
// length rather than TxSizeForFee.
func minFeeRule(
	params func(lcommon.ProtocolParameters) (feeParams, bool),
) lcommon.UtxoValidationRuleFunc {
	return func(
		tx lcommon.Transaction,
		_ uint64,
		_ lcommon.LedgerState,
		pp lcommon.ProtocolParameters,
	) error {
		fp, ok := params(pp)
		if !ok {
			return ErrIncompatibleProtocolParams
		}
		var pricesMem, pricesSteps *big.Rat
		if fp.costs.MemPrice != nil {
			pricesMem = fp.costs.MemPrice.ToBigRat()
		}
		if fp.costs.StepPrice != nil {
			pricesSteps = fp.costs.StepPrice.ToBigRat()
		}
		return ValidateTxFee(tx, fp.minFeeA, fp.minFeeB, pricesMem, pricesSteps)
	}
}

func normalizeScriptDataHashCbor(
	tx lcommon.Transaction,
) (lcommon.Transaction, error) {
	if tx.ScriptDataHash() == nil {
		return tx, nil
	}
	switch tmpTx := tx.(type) {
	case *alonzo.AlonzoTransaction:
		if !alonzoScriptDataHashCborMissing(tmpTx) {
			return tx, nil
		}
		txCbor := tmpTx.Cbor()
		if len(txCbor) == 0 {
			return tx, nil
		}
		return alonzo.NewAlonzoTransactionFromCbor(txCbor)
	case *babbage.BabbageTransaction:
		if !babbageScriptDataHashCborMissing(tmpTx) {
			return tx, nil
		}
		txCbor := tmpTx.Cbor()
		if len(txCbor) == 0 {
			return tx, nil
		}
		return babbage.NewBabbageTransactionFromCbor(txCbor)
	case *conway.ConwayTransaction:
		if !conwayScriptDataHashCborMissing(tmpTx) {
			return tx, nil
		}
		txCbor := tmpTx.Cbor()
		if len(txCbor) == 0 {
			return tx, nil
		}
		return conway.NewConwayTransactionFromCbor(txCbor)
	default:
		return tx, nil
	}
}

func alonzoScriptDataHashCborMissing(tx *alonzo.AlonzoTransaction) bool {
	return (len(tx.WitnessSet.WsRedeemers.Redeemers) > 0 &&
		len(tx.WitnessSet.WsRedeemers.Cbor()) == 0) ||
		(len(tx.WitnessSet.WsPlutusData.Items) > 0 &&
			len(tx.WitnessSet.WsPlutusData.Cbor()) == 0)
}

func babbageScriptDataHashCborMissing(tx *babbage.BabbageTransaction) bool {
	return (len(tx.WitnessSet.WsRedeemers.Redeemers) > 0 &&
		len(tx.WitnessSet.WsRedeemers.Cbor()) == 0) ||
		(len(tx.WitnessSet.WsPlutusData.Items) > 0 &&
			len(tx.WitnessSet.WsPlutusData.Cbor()) == 0)
}

func conwayScriptDataHashCborMissing(tx *conway.ConwayTransaction) bool {
	return (tx.WitnessSet.WsRedeemers.Len() > 0 &&
		len(tx.WitnessSet.WsRedeemers.Cbor()) == 0) ||
		(len(tx.WitnessSet.WsPlutusData.Items()) > 0 &&
			len(tx.WitnessSet.WsPlutusData.Cbor()) == 0)
}

// CalculateMinFee computes the minimum fee for a
// transaction using the Cardano fee formula:
//
//	fee = (minFeeA * txSize) + minFeeB + scriptFee
//
// where (per Alonzo spec txscriptfee):
//
//	scriptFee = ceil(pricesMem * mem + pricesSteps * steps)
//
// Note: a single ceiling is applied over the sum of
// both components, NOT ceil of each added together.
// The fee is computed exactly and saturates at the
// largest uint64 value.
func CalculateMinFee(
	txSize uint64,
	exUnits lcommon.ExUnits,
	minFeeA uint,
	minFeeB uint,
	pricesMem *big.Rat,
	pricesSteps *big.Rat,
) uint64 {
	return saturateUint64(calculateMinFeeBig(
		txSize,
		big.NewInt(exUnits.Memory),
		big.NewInt(exUnits.Steps),
		minFeeA,
		minFeeB,
		pricesMem,
		pricesSteps,
	))
}

// calculateMinFeeBig is CalculateMinFee over arbitrary-precision execution
// unit totals, returning the exact fee: the reference ledger sums both as
// naturals, so a minimum past the uint64 range must not saturate to a value
// that the largest encodable fee would satisfy.
func calculateMinFeeBig(
	txSize uint64,
	mem, steps *big.Int,
	minFeeA uint,
	minFeeB uint,
	pricesMem *big.Rat,
	pricesSteps *big.Rat,
) *big.Int {
	// fee = minFeeA * txSize + minFeeB
	fee := new(big.Int).Mul(
		new(big.Int).SetUint64(uint64(minFeeA)),
		new(big.Int).SetUint64(txSize),
	)
	fee.Add(fee, new(big.Int).SetUint64(uint64(minFeeB)))
	if pricesMem != nil && pricesSteps != nil {
		// Exact rational sum, then a single ceiling.
		memCost := new(big.Rat).Mul(
			pricesMem,
			new(big.Rat).SetInt(mem),
		)
		stepCost := new(big.Rat).Mul(
			pricesSteps,
			new(big.Rat).SetInt(steps),
		)
		fee.Add(fee, ceilRat(new(big.Rat).Add(memCost, stepCost)))
	}
	return fee
}

func saturatedAddUint64(a, b uint64) uint64 {
	if b > math.MaxUint64-a {
		return math.MaxUint64
	}
	return a + b
}

// saturateUint64 clamps val to the uint64 range: negative to zero and overflow
// to the largest value.
func saturateUint64(val *big.Int) uint64 {
	if val.Sign() < 0 {
		return 0
	}
	if !val.IsUint64() {
		return math.MaxUint64
	}
	return val.Uint64()
}

// ceilRat returns the ceiling of val, with nil and negative values as zero.
func ceilRat(val *big.Rat) *big.Int {
	if val == nil {
		return new(big.Int)
	}
	q, r := new(big.Int).DivMod(val.Num(), val.Denom(), new(big.Int))
	if r.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	if q.Sign() < 0 {
		return new(big.Int)
	}
	return q
}

// floorRat returns the floor of val, with nil and negative values as zero.
func floorRat(val *big.Rat) *big.Int {
	if val == nil {
		return new(big.Int)
	}
	q := new(big.Int).Div(val.Num(), val.Denom())
	if q.Sign() < 0 {
		return new(big.Int)
	}
	return q
}

func calculateTieredRefScriptFee(
	refScriptSize uint64,
	costPerByte *big.Rat,
	stride uint64,
	multiplier *big.Rat,
) uint64 {
	return saturateUint64(calculateTieredRefScriptFeeBig(
		refScriptSize,
		costPerByte,
		stride,
		multiplier,
	))
}

func calculateTieredRefScriptFeeBig(
	refScriptSize uint64,
	costPerByte *big.Rat,
	stride uint64,
	multiplier *big.Rat,
) *big.Int {
	if refScriptSize == 0 || costPerByte == nil || stride == 0 {
		return new(big.Int)
	}
	if multiplier == nil {
		multiplier = big.NewRat(1, 1)
	}
	remaining := refScriptSize
	currentCostPerByte := new(big.Rat).Set(costPerByte)
	total := new(big.Rat)
	for remaining > 0 {
		chunkSize := min(remaining, stride)
		chunkFee := new(big.Rat).Mul(
			currentCostPerByte,
			new(big.Rat).SetInt(
				new(big.Int).SetUint64(chunkSize),
			),
		)
		total.Add(total, chunkFee)
		remaining -= chunkSize
		currentCostPerByte.Mul(currentCostPerByte, multiplier)
	}
	return floorRat(total)
}

func CalculateConwayRefScriptFee(
	refScriptSize uint64,
	costPerByte *big.Rat,
) uint64 {
	return calculateTieredRefScriptFee(
		refScriptSize,
		costPerByte,
		conwayRefScriptCostStride,
		big.NewRat(6, 5),
	)
}

// calculateConwayMinFeeBig is the exact Conway minimum fee: the base and
// execution fee plus the tiered reference-script fee.
func calculateConwayMinFeeBig(
	txSize uint64,
	mem, steps *big.Int,
	minFeeA uint,
	minFeeB uint,
	pricesMem *big.Rat,
	pricesSteps *big.Rat,
	refScriptSize uint64,
	refScriptCostPerByte *big.Rat,
) *big.Int {
	fee := calculateMinFeeBig(
		txSize,
		mem,
		steps,
		minFeeA,
		minFeeB,
		pricesMem,
		pricesSteps,
	)
	return fee.Add(fee, calculateTieredRefScriptFeeBig(
		refScriptSize,
		refScriptCostPerByte,
		conwayRefScriptCostStride,
		big.NewRat(6, 5),
	))
}

func ReferencedScriptSize(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) (uint64, error) {
	utxos, err := referencedScriptUtxos(tx, ls)
	if err != nil {
		return 0, err
	}
	return ReferenceScriptSizeFromUtxos(utxos)
}

func ReferenceScriptSizeFromUtxos(
	utxos []lcommon.Utxo,
) (uint64, error) {
	var total uint64
	seen := make(map[string]struct{}, len(utxos))
	for _, utxo := range utxos {
		if utxo.Output == nil {
			continue
		}
		scriptRef := utxo.Output.ScriptRef()
		if scriptRef == nil {
			continue
		}
		if utxo.Id != nil {
			key := utxo.Id.String()
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
		}
		size := uint64(len(scriptRef.RawScriptBytes()))
		if size > math.MaxUint64-total {
			return 0, errors.New("reference script size overflow")
		}
		total += size
	}
	return total, nil
}

func referencedScriptUtxos(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) ([]lcommon.Utxo, error) {
	inputs := tx.Inputs()
	refInputs := tx.ReferenceInputs()
	if len(inputs) == 0 && len(refInputs) == 0 {
		return nil, nil
	}
	if ls == nil {
		return nil, errors.New(
			"ledger state unavailable for reference script fee calculation",
		)
	}
	utxos := make([]lcommon.Utxo, 0, len(inputs)+len(refInputs))
	for _, input := range inputs {
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return nil, lcommon.InputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		utxos = append(utxos, utxo)
	}
	for _, input := range refInputs {
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return nil, lcommon.ReferenceInputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		utxos = append(utxos, utxo)
	}
	return utxos, nil
}

// DeclaredExUnits returns the total execution units declared across all
// redeemers in a transaction, including Dijkstra subtransaction witness sets.
// These are the budgets the transaction builder committed to (not the
// evaluated actuals). Returns an error for negative values or if the summation
// would overflow int64.
func DeclaredExUnits(
	tx lcommon.Transaction,
) (lcommon.ExUnits, error) {
	if dijkstraTx, ok := tx.(*gdijkstra.DijkstraTransaction); ok {
		if total, valid := declaredDijkstraExUnits(dijkstraTx); valid {
			return total, nil
		}
	}
	mem, steps, err := declaredExUnitsBig(tx)
	if err != nil {
		return lcommon.ExUnits{}, err
	}
	if !mem.IsInt64() || !steps.IsInt64() {
		return lcommon.ExUnits{}, fmt.Errorf(
			"summing redeemer execution units: %w: memory %s, steps %s",
			ErrExUnitsOverflow,
			mem,
			steps,
		)
	}
	return lcommon.ExUnits{Memory: mem.Int64(), Steps: steps.Int64()}, nil
}

// declaredDijkstraExUnits reads concrete witness maps without boxing witness
// sets or redeemer iterators. Invalid values use the general path for its
// detailed error.
func declaredDijkstraExUnits(
	tx *gdijkstra.DijkstraTransaction,
) (lcommon.ExUnits, bool) {
	var total lcommon.ExUnits
	add := func(redeemers map[lcommon.RedeemerKey]lcommon.RedeemerValue) bool {
		for _, redeemer := range redeemers {
			units := redeemer.ExUnits
			if units.Memory < 0 || units.Steps < 0 ||
				units.Memory > math.MaxInt64-total.Memory ||
				units.Steps > math.MaxInt64-total.Steps {
				return false
			}
			total.Memory += units.Memory
			total.Steps += units.Steps
		}
		return true
	}
	if !add(tx.WitnessSet.WsRedeemers.Redeemers) {
		return lcommon.ExUnits{}, false
	}
	subTxs := tx.Body.TxSubTransactions.Items()
	for i := range subTxs {
		if !add(subTxs[i].WitnessSet.WsRedeemers.Redeemers) {
			return lcommon.ExUnits{}, false
		}
	}
	return total, true
}

// declaredExUnitsBig sums the declared redeemer execution units without an
// upper bound, matching the reference ledger's natural-number sum.
func declaredExUnitsBig(tx lcommon.Transaction) (*big.Int, *big.Int, error) {
	mem := new(big.Int)
	steps := new(big.Int)
	addWitnessSet := func(wits lcommon.TransactionWitnessSet) error {
		if wits == nil {
			return nil
		}
		redeemers := wits.Redeemers()
		if redeemers == nil {
			return nil
		}
		for _, val := range redeemers.Iter() {
			if val.ExUnits.Memory < 0 || val.ExUnits.Steps < 0 {
				return fmt.Errorf(
					"%w: negative execution units %d, %d",
					ErrExUnitsOverflow,
					val.ExUnits.Memory,
					val.ExUnits.Steps,
				)
			}
			mem.Add(mem, big.NewInt(val.ExUnits.Memory))
			steps.Add(steps, big.NewInt(val.ExUnits.Steps))
		}
		return nil
	}
	if err := addWitnessSet(tx.Witnesses()); err != nil {
		return nil, nil, fmt.Errorf(
			"summing redeemer execution units: %w",
			err,
		)
	}
	for _, wits := range lcommon.SubTransactionWitnessSetsFromTransaction(tx) {
		if err := addWitnessSet(wits); err != nil {
			return nil, nil, fmt.Errorf(
				"summing redeemer execution units: %w",
				err,
			)
		}
	}
	return mem, steps, nil
}

// ValidateTxFee checks that the fee declared in the
// transaction body is at least the calculated minimum
// fee, including both the base fee component and the
// script execution fee component.
//
// The minimum fee formula (Alonzo+ eras), computed by
// CalculateMinFee:
//
//	minFee = (minFeeA * txSize) + minFeeB
//	       + ceil(pricesMem * totalMem
//	            + pricesSteps * totalSteps)
//
// Note: a single ceiling is applied over the combined
// script cost sum, not per-component.
//
// Returns nil if the declared fee is sufficient.
func ValidateTxFee(
	tx lcommon.Transaction,
	minFeeA uint,
	minFeeB uint,
	pricesMem *big.Rat,
	pricesSteps *big.Rat,
) error {
	txSize := TxSizeForFee(tx)
	declaredMem, declaredSteps, err := declaredExUnitsBig(tx)
	if err != nil {
		return fmt.Errorf(
			"calculating declared execution units: %w",
			err,
		)
	}
	minFee := calculateMinFeeBig(
		txSize,
		declaredMem,
		declaredSteps,
		minFeeA,
		minFeeB,
		pricesMem,
		pricesSteps,
	)
	txFee := tx.Fee()
	if txFee == nil {
		txFee = new(big.Int)
	}
	if txFee.Cmp(minFee) >= 0 {
		return nil
	}
	return validationErrorWithCause{
		message: fmt.Sprintf(
			"transaction fee %d is less than the calculated "+
				"minimum fee %d",
			txFee,
			minFee,
		),
		cause: shelley.FeeTooSmallUtxoError{
			Provided: txFee,
			Min:      minFee,
		},
	}
}
