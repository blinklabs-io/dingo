// Copyright 2025 Blink Labs Software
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
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
)

var ConwayEraDesc = EraDesc{
	Id:                      conway.EraIdConway,
	Name:                    conway.EraNameConway,
	MinMajorVersion:         conway.MinProtocolVersionConway,
	MaxMajorVersion:         conway.MaxProtocolVersionConway,
	DecodePParamsFunc:       DecodePParamsConway,
	DecodePParamsUpdateFunc: DecodePParamsUpdateConway,
	PParamsUpdateFunc:       PParamsUpdateConway,
	ParamUpdateHasPlutusV2CostModelFunc: func(u any) bool {
		upd, ok := u.(conway.ConwayProtocolParameterUpdate)
		if !ok {
			return false
		}
		return paramUpdateHasPlutusV2CostModel(upd.CostModels)
	},
	HardForkFunc:      HardForkConway,
	EpochLengthFunc:   EpochLengthShelley,
	CalculateEtaVFunc: CalculateEtaVConway,
	CertDepositFunc:   CertDepositConway,
	ValidateTxFunc:    ValidateTxConway,
	EvaluateTxFunc:    EvaluateTxConway,
}

func DecodePParamsConway(data []byte) (lcommon.ProtocolParameters, error) {
	var ret conway.ConwayProtocolParameters
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return &ret, nil
}

func DecodePParamsUpdateConway(data []byte) (any, error) {
	var ret conway.ConwayProtocolParameterUpdate
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func PParamsUpdateConway(
	currentPParams lcommon.ProtocolParameters,
	pparamsUpdate any,
) (lcommon.ProtocolParameters, error) {
	conwayPParams, ok := currentPParams.(*conway.ConwayProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"current PParams (%T) is not expected type",
			currentPParams,
		)
	}
	conwayPParamsUpdate, ok := pparamsUpdate.(conway.ConwayProtocolParameterUpdate)
	if !ok {
		return nil, fmt.Errorf(
			"PParams update (%T) is not expected type",
			pparamsUpdate,
		)
	}
	// ParameterChange must never change protocol version; only
	// HardForkInitiation may. Transaction validation already rejects a
	// ParameterChange carrying key 14 before it can be persisted, so this only
	// guards an already-stored malformed proposal that reaches enactment some
	// other way (e.g. replay of pre-fix data).
	conwayPParamsUpdate.ProtocolVersion = nil
	if err := conwayPParams.ApplyUpdate(&conwayPParamsUpdate); err != nil {
		return nil, err
	}
	return conwayPParams, nil
}

func HardForkConway(
	nodeConfig *cardano.CardanoNodeConfig,
	prevPParams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	babbagePParams, ok := prevPParams.(*babbage.BabbageProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"previous PParams (%T) are not expected type",
			prevPParams,
		)
	}
	ret := conway.UpgradePParams(*babbagePParams)
	ret.CostModels = cloneCostModels(ret.CostModels)
	conwayGenesis := nodeConfig.ConwayGenesis()
	if err := ret.UpdateFromGenesis(conwayGenesis); err != nil {
		return nil, err
	}
	models, err := applyAlonzoExtraConfigCostModels(nodeConfig, ret.CostModels)
	if err != nil {
		return nil, err
	}
	ret.CostModels = models
	// The protocol version is carried over unchanged, as
	// Conway/PParams.hs upgradeConwayPParams does. Raising it here would put
	// a ledger translated before the pending major is enacted into the
	// bootstrap phase (Conway/Era.hs hardforkConwayBootstrapPhase, major 9)
	// that the reference ledger does not enter.
	return &ret, nil
}

func CalculateEtaVConway(
	nodeConfig *cardano.CardanoNodeConfig,
	prevBlockNonce []byte,
	block ledger.Block,
) ([]byte, error) {
	if len(prevBlockNonce) == 0 {
		tmpNonce, err := hex.DecodeString(nodeConfig.ShelleyGenesisHash)
		if err != nil {
			return nil, err
		}
		prevBlockNonce = tmpNonce
	}
	var vrfOutput []byte
	switch h := block.Header().(type) {
	case *conway.ConwayBlockHeader:
		vrfOutput = h.Body.VrfResult.Output
	case *dijkstra.DijkstraBlockHeader:
		vrfOutput = h.Body.VrfResult.Output
	default:
		return nil, errors.New("unexpected block type")
	}
	// Praos (Babbage+) uses domain separation + double hash,
	// unlike TPraos which uses the raw VRF output directly.
	vrfNonce := praosNonceContribution(block.SlotNumber(), vrfOutput)
	tmpNonce, err := CombineNonceBytes(
		prevBlockNonce,
		vrfNonce,
	)
	if err != nil {
		return nil, err
	}
	return tmpNonce, nil
}

func CertDepositConway(
	cert lcommon.Certificate,
	pp lcommon.ProtocolParameters,
) (uint64, error) {
	tmpPparams, ok := pp.(*conway.ConwayProtocolParameters)
	if !ok || tmpPparams == nil {
		return 0, ErrIncompatibleProtocolParams
	}
	switch cert.(type) {
	case *lcommon.PoolRegistrationCertificate:
		return uint64(tmpPparams.PoolDeposit), nil
	case *lcommon.RegistrationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	case *lcommon.RegistrationDrepCertificate:
		return uint64(tmpPparams.DRepDeposit), nil
	case *lcommon.StakeRegistrationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	case *lcommon.StakeRegistrationDelegationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	case *lcommon.StakeVoteRegistrationDelegationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	case *lcommon.VoteRegistrationDelegationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	default:
		return 0, nil
	}
}

func ValidateTxConway(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	tmpPparams, ok := pp.(*conway.ConwayProtocolParameters)
	if !ok || tmpPparams == nil {
		return ErrIncompatibleProtocolParams
	}
	normalizedTx, err := normalizeScriptDataHashCbor(tx)
	if err != nil {
		return semanticRuleValidationErrorFor(
			fmt.Errorf("normalize script data hash CBOR: %w", err),
		)
	}
	tx = normalizedTx
	// The rules below share one transaction-scoped state: UTxO lookups and
	// the transaction's script view are computed once instead of once per
	// rule. Dingo's capability lookups unwrap it (stateCapability). A nil
	// state comes back as nil, so the caller's state is kept in that case.
	if scoped := lcommon.NewTransactionScopedLedgerState(ls); scoped != nil {
		ls = scoped
	}
	// Validate TX through ledger validation rules (Phase-1).
	// These must run even for isValid=false transactions, which still
	// require valid structure, fees, and UTxO references for collateral.
	var failures []rankedRuleFailure
	for _, validationRule := range conwayValidationRules(ls) {
		err = validationRule.validationFunc(tx, slot, ls, pp)
		if err == nil {
			continue
		}
		detail := conwayRuleFailureDetail(err, tx, slot, ls, tmpPparams)
		if detail == nil {
			continue
		}
		rank := conwayFailureRank(validationRule.index, detail)
		if _, ok := collectAppliedFailureOf(detail); ok {
			rank = collectErrorsRank()
		}
		failures = append(failures, conwayRuleFailures(
			rank, validationRule, err, detail, tx, slot, ls, pp,
		)...)
	}
	found := make([]error, 0, len(failures))
	for _, failure := range failures {
		found = append(found, failure.err)
	}
	if missing := skippedMissingWitnesses(found, tx, ls); missing != nil {
		failures = append(failures, rankedRuleFailure{
			rank: conwayRuleIdRank(
				lcommon.UtxoValidationRuleRequiredVKeyWitnesses,
			),
			err: conwayRuleFailureDetail(missing, tx, slot, ls, tmpPparams),
		})
	}
	failures = missingRedeemerFailures(failures)
	if failure, ok := otherNetworkWithdrawalsFailure(failures, tx, ls, tmpPparams); ok {
		failures = append(failures, failure)
	}
	failures = withoutRedundantScriptDataHashFailures(failures)
	if err := validateParameterChangeExcludesProtocolVersion(tx, slot, ls, pp); err != nil {
		failures = append(failures, rankedRuleFailure{
			rank: conwayRuleIdRank(
				lcommon.UtxoValidationRuleProposalProcedures,
			),
			err: fmt.Errorf("conway parameter-change validation: %w", err),
		})
	}
	if err := ValidateTxFeeConway(tx, ls, tmpPparams); err != nil &&
		(!isInputResolutionError(err) || len(failures) == 0) {
		failures = append(failures, rankedRuleFailure{
			rank: conwayRuleIdRank(lcommon.UtxoValidationRuleFeeTooSmall),
			err:  fmt.Errorf("conway fee validation: %w", err),
		})
	}
	badInputs := badInputKeys(failures)
	errs := make([]error, 0, len(failures))
	for _, err := range sortRuleFailures(failures) {
		if err = withoutReportedBadInputs(err, badInputs); err != nil {
			errs = append(errs, semanticRuleValidationErrorFor(err))
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	plutusCtx, err := newConwayPlutusValidationContext(tx, ls)
	if err != nil {
		return fmt.Errorf("conway plutus redeemer validation: %w", err)
	}
	// Required redeemers are a Conway UTXOW/phase-1 condition, so this stays
	// before phase-2 skips.
	if err := validateConwayRequiredPlutusRedeemers(
		tx,
		plutusCtx.scriptInputs,
		plutusCtx.inputs,
		plutusCtx.assetMint,
		plutusCtx.redeemers,
	); err != nil {
		return semanticRuleValidationErrorFor(fmt.Errorf(
			"conway plutus redeemer validation: %w", err,
		))
	}
	if shouldSkipPhase2Validation(ls) {
		return nil
	}
	// A transaction declared invalid must fail phase-2; only the success of
	// a valid one is cached.
	resultCache := phase2ResultCacheFor(ls)
	var (
		resultKey   phase2ResultKey
		resultKeyOK bool
	)
	if resultCache != nil && tx.IsValid() && txHasRedeemers(tx) {
		resultKey, resultKeyOK = conwayPhase2ResultKey(
			tx,
			ls,
			tmpPparams,
			plutusCtx.scriptInputs.resolvedAllInputs,
			syntheticV2CostModelInEffect(ls),
		)
		if resultKeyOK && resultCache.contains(resultKey) {
			return nil
		}
	}
	phase2Err := validateTxPlutusConwayWithContext(
		tx,
		ls,
		tmpPparams,
		plutusCtx,
	)
	if phase2Err == nil && resultKeyOK {
		resultCache.add(resultKey)
	}
	if phase2Err != nil {
		phase2Err = fmt.Errorf("conway plutus validation: %w", phase2Err)
	}
	return semanticRuleValidationErrorFor(validatePlutusOutcome(tx, phase2Err))
}

var (
	conwayUtxoValidationRules       = buildConwayValidationRules()
	conwayPhase1UtxoValidationRules = conwayUtxoValidationRules
)

func conwayValidationRules(
	ls lcommon.LedgerState,
) []indexedUtxoValidationRule {
	if shouldSkipPhase2Validation(ls) {
		return conwayPhase1UtxoValidationRules
	}
	return conwayUtxoValidationRules
}

func buildConwayValidationRules() []indexedUtxoValidationRule {
	// Skips are resolved by upstream rule Id, never by validation function.
	// conway.UtxoValidationRules is composed with
	// common.ComposeUtxoValidationRules, so every phase-2-gated entry —
	// committee-certificates and unknown-voters among them — is an anonymous
	// wrapper closure with no trace of the original function.
	skipRuleIds := []lcommon.UtxoValidationRuleId{
		lcommon.UtxoValidationRuleConwayFeaturesWithPlutusV1V2,
		lcommon.UtxoValidationRuleFeeTooSmall,
		lcommon.UtxoValidationRulePlutusScripts,
		lcommon.UtxoValidationRuleCommitteeCertificates,
		lcommon.UtxoValidationRuleUnknownVoters,
		lcommon.UtxoValidationRuleDelegation,
		lcommon.UtxoValidationRuleMaxTxSize,
	}
	descriptors := conway.UtxoValidationRuleDescriptors()
	indexes := make([]int, len(skipRuleIds))
	for i := range skipRuleIds {
		indexes[i] = resolveUtxoValidationSkipIndex(
			descriptors, conway.UtxoValidationRules, skipRuleIds[i],
		)
	}
	ret := buildIndexedUtxoValidationRulesWithSkips(
		descriptors,
		conway.UtxoValidationRules,
		skipRuleIds,
	)
	ret = append(ret, indexedUtxoValidationRule{
		index:          indexes[0],
		validationFunc: validateConwayFeaturesWithNeededPlutusV1V2,
	})
	ret = append(ret,
		indexedUtxoValidationRule{
			index:          indexes[3],
			validationFunc: validateCommitteeCertificates,
		},
		indexedUtxoValidationRule{
			index:          indexes[4],
			validationFunc: validateUnknownVoters,
		},
		indexedUtxoValidationRule{
			index:          indexes[5],
			validationFunc: validateDelegationConwayBootstrapAware,
		},
		// The upstream rule sizes the transaction by wire length, not
		// TxSizeForFee, which ValidateTxFeeConway already uses.
		indexedUtxoValidationRule{
			index: indexes[6],
			validationFunc: maxTxSizeRule(
				func(pp lcommon.ProtocolParameters) (uint, bool) {
					p, ok := pp.(*conway.ConwayProtocolParameters)
					if !ok || p == nil {
						return 0, false
					}
					return p.MaxTxSize, true
				},
			),
		},
	)
	slices.SortFunc(ret, func(a, b indexedUtxoValidationRule) int {
		return a.index - b.index
	})
	return ret
}

// validateConwayFeaturesWithNeededPlutusV1V2 rejects Conway-only transaction
// features when a PlutusV1 or PlutusV2 script is required. The upstream rule
// checks scripts that are merely available instead, so an unrelated reference
// script can reject an otherwise valid transaction.
func validateConwayFeaturesWithNeededPlutusV1V2(
	tx lcommon.Transaction,
	_ uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	view, err := script.NewTxScriptView(tx, ls)
	if err != nil {
		if isInputResolutionError(err) {
			// UtxoValidateBadInputsUtxo owns input-resolution failures.
			return nil
		}
		return err
	}

	plutusVersion := neededPlutusV1V2Version(view)
	if plutusVersion == "" {
		return nil
	}
	return conwayFeaturesWithPlutusV1V2Error(tx, plutusVersion)
}

// conwayFeaturesWithPlutusV1V2Error returns the error for a Conway-only
// transaction feature that a plutusVersion script context cannot carry, or
// nil when there is none.
func conwayFeaturesWithPlutusV1V2Error(
	tx lcommon.Transaction,
	plutusVersion string,
) error {
	if conwayCurrentTreasuryValuePresent(tx) {
		return conway.CurrentTreasuryValueWithPlutusV1V2Error{
			PlutusVersion: plutusVersion,
		}
	}
	if len(tx.ProposalProcedures()) > 0 {
		return conway.ProposalProceduresWithPlutusV1V2Error{
			PlutusVersion: plutusVersion,
		}
	}
	if voting := tx.VotingProcedures(); len(voting) > 0 {
		return conway.VotingProceduresWithPlutusV1V2Error{
			PlutusVersion: plutusVersion,
		}
	}

	for _, cert := range tx.Certificates() {
		certType := ""
		switch cert.(type) {
		case *lcommon.AuthCommitteeHotCertificate:
			certType = "AuthCommitteeHot"
		case *lcommon.ResignCommitteeColdCertificate:
			certType = "ResignCommitteeCold"
		case *lcommon.RegistrationDrepCertificate:
			certType = "DRepRegistration"
		case *lcommon.DeregistrationDrepCertificate:
			certType = "DRepDeregistration"
		case *lcommon.UpdateDrepCertificate:
			certType = "DRepUpdate"
		case *lcommon.StakeVoteDelegationCertificate:
			certType = "StakeVoteDelegation"
		case *lcommon.StakeRegistrationDelegationCertificate:
			certType = "StakeRegistrationDelegation"
		case *lcommon.VoteDelegationCertificate:
			certType = "VoteDelegation"
		case *lcommon.VoteRegistrationDelegationCertificate:
			certType = "VoteRegistrationDelegation"
		case *lcommon.StakeVoteRegistrationDelegationCertificate:
			certType = "StakeVoteRegistrationDelegation"
		}
		if certType != "" {
			return conway.ConwayCertificateWithPlutusV1V2Error{
				PlutusVersion:   plutusVersion,
				CertificateType: certType,
			}
		}
	}

	return nil
}

// plutusV1V2TranslationError returns why the PlutusV1 or PlutusV2 script
// context of plutusScript cannot represent tx, or nil when it can or the
// script is another language. These are the rules ValidateTxConway applies to
// the whole transaction once any such script is needed; cardano-node's
// evaluator applies them per redeemer, as a translation error of each
// redeemer whose script is that language.
func plutusV1V2TranslationError(
	tx lcommon.Transaction,
	scriptInputs conwayScriptInputs,
	plutusScript lcommon.Script,
) error {
	var plutusVersion string
	switch plutusScript.(type) {
	case lcommon.PlutusV1Script:
		plutusVersion = "PlutusV1"
	case lcommon.PlutusV2Script:
		plutusVersion = "PlutusV2"
	default:
		return nil
	}
	if err := conwayFeaturesWithPlutusV1V2Error(tx, plutusVersion); err != nil {
		return err
	}
	if donation := tx.Donation(); donation != nil && donation.Sign() > 0 {
		var amount uint64
		if donation.IsUint64() {
			amount = donation.Uint64()
		}
		return conway.TreasuryDonationWithPlutusV1V2Error{
			Donation:      amount,
			PlutusVersion: plutusVersion,
		}
	}
	return plutusV1TranslationError(
		tx,
		scriptInputs.resolvedInputs,
		scriptInputs.resolvedReferenceInputs,
		plutusScript,
	)
}

// plutusV1TranslationError returns why a PlutusV1 script context cannot
// represent tx (an inline datum anywhere, and in Babbage also a reference
// input or reference script), or nil when it can or plutusScript is not
// PlutusV1.
func plutusV1TranslationError(
	tx lcommon.Transaction,
	resolvedInputs []lcommon.Utxo,
	resolvedReferenceInputs []lcommon.Utxo,
	plutusScript lcommon.Script,
) error {
	if _, ok := plutusScript.(lcommon.PlutusV1Script); !ok {
		return nil
	}
	// A view needing only this script scopes the upstream rule to this
	// redeemer's language rather than to every script the transaction needs.
	return babbage.ValidateInlineDatumsWithPlutusV1(tx, script.TxScriptView{
		ResolvedInputs:          resolvedInputs,
		ResolvedReferenceInputs: resolvedReferenceInputs,
		Needed: map[lcommon.ScriptHash]lcommon.Script{
			plutusScript.Hash(): plutusScript,
		},
	})
}

// conwayCurrentTreasuryValuePresent reports whether transaction-body key 21
// is present, preserving the distinction between an absent value and an
// explicitly encoded zero. A declared zero is a real assertion about the
// treasury and must reach validation; collapsing it into "absent" would let a
// transaction assert a zero treasury for free.
//
// Maintained gouroboros exposes the distinction through a nil value and the
// CurrentTreasuryValuePresent capability. The pinned release stores key 21 in
// an int64 with omitempty and returns a non-nil zero for both cases, so
// decoded or constructed Conway transactions fall back to inspecting the
// transaction-body map. The fallback treats an undecodable body as present:
// this rule only rejects, so failing closed cannot admit a transaction.
func conwayCurrentTreasuryValuePresent(tx lcommon.Transaction) bool {
	if tx == nil {
		return false
	}
	treasury := tx.CurrentTreasuryValue()
	if treasury == nil {
		return false
	}
	if treasury.Sign() != 0 {
		return true
	}
	conwayTx, ok := tx.(*conway.ConwayTransaction)
	if !ok || conwayTx == nil {
		// CurrentTreasuryValue's nil/non-nil contract is authoritative for
		// implementations that do not need the pinned-release compatibility
		// path.
		return true
	}
	if presence, ok := any(&conwayTx.Body).(interface {
		CurrentTreasuryValuePresent() bool
	}); ok {
		return presence.CurrentTreasuryValuePresent()
	}
	bodyCbor := conwayTx.Body.Cbor()
	if len(bodyCbor) == 0 {
		var err error
		bodyCbor, err = cbor.Encode(&conwayTx.Body)
		if err != nil {
			return true
		}
	}
	var fields map[uint]cbor.RawMessage
	if _, err := cbor.Decode(bodyCbor, &fields); err != nil {
		return true
	}
	_, ok = fields[21]
	return ok
}

func neededPlutusV1V2Version(view script.TxScriptView) string {
	needsV2 := false
	for _, needed := range view.Needed {
		switch needed.(type) {
		case lcommon.PlutusV1Script:
			// Match the upstream rule's V1-before-V2 error precedence.
			return "PlutusV1"
		case lcommon.PlutusV2Script:
			needsV2 = true
		}
	}
	if needsV2 {
		return "PlutusV2"
	}
	return ""
}

func isInputResolutionError(err error) bool {
	return errors.Is(err, lcommon.ErrInputResolution) ||
		errors.Is(err, lcommon.ErrReferenceInputResolution)
}

type conwayPlutusValidationContext struct {
	scriptInputs  conwayScriptInputs
	inputs        []lcommon.TransactionInput
	assetMint     lcommon.MultiAsset[lcommon.MultiAssetTypeMint]
	redeemers     lcommon.TransactionWitnessRedeemers
	witnessDatums map[lcommon.Blake2b256]*lcommon.Datum
}

func newConwayPlutusValidationContext(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) (conwayPlutusValidationContext, error) {
	var ret conwayPlutusValidationContext
	scriptInputs, err := resolveConwayScriptInputs(tx, ls, true)
	if err != nil {
		return ret, err
	}
	ret.scriptInputs = scriptInputs
	witnesses := tx.Witnesses()
	ret.witnessDatums = make(map[lcommon.Blake2b256]*lcommon.Datum)
	if witnesses != nil {
		ret.redeemers = witnesses.Redeemers()
		plutusData := witnesses.PlutusData()
		ret.witnessDatums = make(
			map[lcommon.Blake2b256]*lcommon.Datum,
			len(plutusData),
		)
		for i := range plutusData {
			datum := plutusData[i]
			ret.witnessDatums[datum.Hash()] = &datum
		}
	}
	ret.inputs = script.SortInputs(tx.Inputs())
	assetMint := tx.AssetMint()
	if assetMint != nil {
		ret.assetMint = *assetMint
	}
	return ret, nil
}

func validateTxPlutusConwayWithContext(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp *conway.ConwayProtocolParameters,
	plutusCtx conwayPlutusValidationContext,
) error {
	if plutusCtx.redeemers == nil {
		return nil
	}
	hasRedeemers := false
	for range plutusCtx.redeemers.Iter() {
		hasRedeemers = true
		break
	}
	if !hasRedeemers {
		return nil
	}
	txInfos := newTxInfoCache(
		ls,
		tx,
		plutusCtx.scriptInputs.resolvedAllInputs,
		protocolMajorVersion(pp),
	)
	synthetic := syntheticV2CostModelInEffect(ls)
	// The first script failure is held back rather than returned: the
	// reference ledger translates every script context before running any
	// script, so a context error from a later redeemer takes precedence over
	// an earlier execution failure. Scripts after the first failure are not
	// run; only the checks conwayScriptTxInfo makes before execution are.
	var firstFailure error
	for redeemerKey, redeemerValue := range plutusCtx.redeemers.Iter() {
		purpose, ok := buildConwayScriptPurpose(
			redeemerKey,
			plutusCtx.scriptInputs.resolvedInputsMap,
			plutusCtx.inputs,
			plutusCtx.assetMint,
			tx.Certificates(),
			tx.Withdrawals(),
			tx.VotingProcedures(),
			tx.ProposalProcedures(),
			plutusCtx.witnessDatums,
			protocolMajorVersion(pp),
		)
		if !ok {
			return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
		}
		if purpose == nil {
			return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
		}
		switch p := purpose.(type) {
		case script.ScriptPurposeSpending:
			if p.Input.Output != nil {
				addr := p.Input.Output.Address()
				if (addr.Type() & lcommon.AddressTypeScriptBit) == 0 {
					return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
				}
			}
		case script.ScriptPurposeCertifying:
			if p.ScriptHash() == (lcommon.ScriptHash{}) {
				return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
			}
		case script.ScriptPurposeRewarding:
			if p.StakeCredential.CredType != lcommon.CredentialTypeScriptHash {
				return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
			}
		case script.ScriptPurposeProposing:
			if p.ScriptHash() == (lcommon.ScriptHash{}) {
				return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
			}
		case script.ScriptPurposeVoting:
			// ScriptPurposeVoting.ScriptHash() returns the voter hash even for
			// key-hash voters, so an empty-hash check (as used for the other
			// purposes above) cannot distinguish them. A redeemer pointing at a
			// key-hash voter requires no script and is therefore extraneous.
			if !conwayVoterRequiresScriptRedeemer(&p.Voter) {
				return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
			}
		}
		scriptHash := purpose.ScriptHash()
		plutusScript, ok := plutusCtx.scriptInputs.scripts[scriptHash]
		if !ok {
			return lcommon.MissingScriptWitnessesError{
				ScriptHash: scriptHash,
			}
		}
		if !isConwayPlutusScript(plutusScript) {
			return conway.ExtraRedeemerError{RedeemerKey: redeemerKey}
		}
		var datum data.PlutusData
		var spendInput lcommon.TransactionInput
		if spendPurpose, ok := purpose.(script.ScriptPurposeSpending); ok {
			datum = spendPurpose.Datum
			spendInput = spendPurpose.Input.Id
		}
		switch plutusScript.(type) {
		case lcommon.PlutusV1Script, lcommon.PlutusV2Script:
			if _, isSpend := purpose.(script.ScriptPurposeSpending); isSpend && datum == nil {
				return conway.MissingDatumForSpendingScriptError{
					ScriptHash: scriptHash,
					Input:      spendInput,
				}
			}
		}
		if firstFailure != nil {
			if _, err := conwayScriptTxInfo(
				plutusScript,
				txInfos,
				synthetic,
			); err != nil {
				return err
			}
			continue
		}
		redeemer := script.Redeemer{
			Tag:   redeemerKey.Tag,
			Index: redeemerKey.Index,
			// Normalize: cardano-ledger rebuilds every script-visible value,
			// so a script observes the encoding the Plutus encoder writes,
			// not the definite/indefinite-length choice this transaction was
			// built with. serialiseData exposes the difference.
			Data:    data.Normalize(redeemerValue.Data.Data),
			ExUnits: redeemerValue.ExUnits,
		}
		_, execErr, err := evaluateConwayPlutusScript(
			plutusScript,
			purpose,
			redeemer,
			datum,
			redeemerValue.ExUnits,
			pp,
			txInfos,
			true,
			synthetic,
		)
		if err != nil {
			return err
		}
		if execErr != nil {
			firstFailure = conway.PlutusScriptFailedError{
				ScriptHash: scriptHash,
				Tag:        redeemerKey.Tag,
				Index:      redeemerKey.Index,
				Err:        execErr,
			}
		}
	}
	return firstFailure
}

func validateConwayRequiredPlutusRedeemers(
	tx lcommon.Transaction,
	scriptInputs conwayScriptInputs,
	inputs []lcommon.TransactionInput,
	assetMint lcommon.MultiAsset[lcommon.MultiAssetTypeMint],
	redeemers lcommon.TransactionWitnessRedeemers,
) error {
	errs := conwayRequiredPlutusRedeemerErrors(
		tx, scriptInputs, inputs, assetMint, redeemers,
	)
	if len(errs) == 0 {
		return nil
	}
	return errs[0]
}

// conwayRequiredPlutusRedeemerErrors checks every script purpose of the
// transaction for its script and, when that is a Plutus script, its
// redeemer. It returns one failure per purpose that fails, in the order
// validateConwayRequiredPlutusRedeemers reports the first of them.
func conwayRequiredPlutusRedeemerErrors(
	tx lcommon.Transaction,
	scriptInputs conwayScriptInputs,
	inputs []lcommon.TransactionInput,
	assetMint lcommon.MultiAsset[lcommon.MultiAssetTypeMint],
	redeemers lcommon.TransactionWitnessRedeemers,
) []error {
	var errs []error
	present := make(map[lcommon.RedeemerKey]struct{})
	if redeemers != nil {
		for redeemerKey := range redeemers.Iter() {
			present[redeemerKey] = struct{}{}
		}
	}
	// item is the purpose's item as PlutusPurpose AsItem encodes it.
	checkRequired := func(
		key lcommon.RedeemerKey,
		purpose script.ScriptPurpose,
		item any,
	) error {
		if purpose == nil {
			return nil
		}
		scriptHash := purpose.ScriptHash()
		if scriptHash == (lcommon.ScriptHash{}) {
			return nil
		}
		availableScript, ok := scriptInputs.scripts[scriptHash]
		if !ok {
			return lcommon.MissingScriptWitnessesError{
				ScriptHash: scriptHash,
			}
		}
		if !isConwayPlutusScript(availableScript) {
			return nil
		}
		if _, ok := present[key]; ok {
			return nil
		}
		missing := conway.MissingRedeemerForScriptError{
			ScriptHash: scriptHash,
			Tag:        key.Tag,
			Index:      key.Index,
		}
		if item == nil {
			return missing
		}
		return &MissingRedeemerError{
			Purposes: []RedeemerPurpose{{
				Tag:        key.Tag,
				Index:      key.Index,
				Item:       item,
				ScriptHash: scriptHash,
			}},
			Err: missing,
		}
	}
	for idx, input := range inputs {
		utxo, ok := scriptInputs.resolvedInputsMap[input.String()]
		if !ok || utxo.Output == nil {
			continue
		}
		addr := utxo.Output.Address()
		if (addr.Type() & lcommon.AddressTypeScriptBit) == 0 {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagSpend,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeSpending{Input: utxo},
			[]any{input.Id().Bytes(), input.Index()},
		); err != nil {
			errs = append(errs, err)
		}
	}
	policies := assetMint.Policies()
	slices.SortFunc(policies, func(a, b lcommon.Blake2b224) int {
		return bytes.Compare(a.Bytes(), b.Bytes())
	})
	for idx, policy := range policies {
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagMint,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeMinting{PolicyId: policy},
			policy.Bytes(),
		); err != nil {
			errs = append(errs, err)
		}
	}
	for idx, cert := range tx.Certificates() {
		if !conwayCertificateRequiresScriptRedeemer(cert) {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagCert,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeCertifying{
				Index:       uint32(idx),
				Certificate: cert,
			},
			rawItem(cert.Cbor()),
		); err != nil {
			errs = append(errs, err)
		}
	}
	withdrawalAddrs := sortedConwayWithdrawalAddresses(tx.Withdrawals())
	for idx, addr := range withdrawalAddrs {
		stakeCredential, ok := addr.StakeCredential()
		if !ok || stakeCredential.CredType != lcommon.CredentialTypeScriptHash {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagReward,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeRewarding{
				StakeCredential: stakeCredential,
			},
			addressItem(addr),
		); err != nil {
			errs = append(errs, err)
		}
	}
	voters := sortedConwayVoters(tx.VotingProcedures())
	for idx, voter := range voters {
		if !conwayVoterRequiresScriptRedeemer(voter) {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagVoting,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeVoting{Voter: *voter},
			[]any{voter.Type, bytes.Clone(voter.Hash[:])},
		); err != nil {
			errs = append(errs, err)
		}
	}
	encodedProposals := txBodyProposalProcedures(tx)
	for idx, proposal := range tx.ProposalProcedures() {
		if proposal == nil || proposal.GovAction() == nil {
			continue
		}
		key := lcommon.RedeemerKey{
			Tag:   lcommon.RedeemerTagProposing,
			Index: uint32(idx),
		}
		if err := checkRequired(
			key,
			script.ScriptPurposeProposing{
				Index:             uint32(idx),
				ProposalProcedure: proposal,
			},
			proposalItem(encodedProposals, idx),
		); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func conwayCertificateRequiresScriptRedeemer(
	cert lcommon.Certificate,
) bool {
	var cred *lcommon.Credential
	switch c := cert.(type) {
	case *lcommon.StakeDeregistrationCertificate:
		cred = &c.StakeCredential
	case *lcommon.StakeDelegationCertificate:
		cred = c.StakeCredential
	case *lcommon.RegistrationCertificate:
		cred = &c.StakeCredential
	case *lcommon.DeregistrationCertificate:
		cred = &c.StakeCredential
	case *lcommon.VoteDelegationCertificate:
		cred = &c.StakeCredential
	case *lcommon.StakeVoteDelegationCertificate:
		cred = &c.StakeCredential
	case *lcommon.StakeRegistrationDelegationCertificate:
		cred = &c.StakeCredential
	case *lcommon.VoteRegistrationDelegationCertificate:
		cred = &c.StakeCredential
	case *lcommon.StakeVoteRegistrationDelegationCertificate:
		cred = &c.StakeCredential
	case *lcommon.AuthCommitteeHotCertificate:
		cred = &c.ColdCredential
	case *lcommon.ResignCommitteeColdCertificate:
		cred = &c.ColdCredential
	case *lcommon.RegistrationDrepCertificate:
		cred = &c.DrepCredential
	case *lcommon.DeregistrationDrepCertificate:
		cred = &c.DrepCredential
	case *lcommon.UpdateDrepCertificate:
		cred = &c.DrepCredential
	default:
		return false
	}
	return cred != nil && cred.CredType == lcommon.CredentialTypeScriptHash
}

func isConwayPlutusScript(script lcommon.Script) bool {
	switch script.(type) {
	case lcommon.PlutusV1Script,
		lcommon.PlutusV2Script,
		lcommon.PlutusV3Script:
		return true
	default:
		return false
	}
}

func sortedConwayWithdrawalAddresses(
	withdrawals map[*lcommon.Address]*big.Int,
) []*lcommon.Address {
	ret := make([]*lcommon.Address, 0, len(withdrawals))
	for addr := range withdrawals {
		ret = append(ret, addr)
	}
	// cardano-ledger keys withdrawals by RewardAccount, whose derived Ord
	// compares Network then Credential, and whose Credential constructors are
	// declared ScriptHashObj before KeyHashObj
	// (libs/cardano-ledger-core/src/Cardano/Ledger/Credential.hs). Reward
	// address bytes carry the credential type in the header nibble, so raw
	// byte order puts key-hash (0xe0/0xe1) before script-hash (0xf0/0xf1) and
	// inverts the ledger's order whenever a transaction withdraws from both
	// credential types. The Rewarding redeemer index is this position, so the
	// comparator has to match script.BuildScriptPurpose, which maps an index
	// back to a credential using the same order.
	slices.SortFunc(ret, func(a, b *lcommon.Address) int {
		if a == nil {
			return -1
		}
		if b == nil {
			return 1
		}
		aCred, aErr := a.RewardAccountCredential()
		bCred, bErr := b.RewardAccountCredential()
		if aErr != nil || bErr != nil {
			return strings.Compare(a.String(), b.String())
		}
		if c := cmp.Compare(a.NetworkId(), b.NetworkId()); c != 0 {
			return c
		}
		if c := cmp.Compare(aCred.CredType, bCred.CredType); c != 0 {
			// Credential's numeric order is key before script, while
			// cardano-ledger's Ord instance places ScriptHashObj first.
			return -c
		}
		return bytes.Compare(aCred.Credential[:], bCred.Credential[:])
	})
	return ret
}

func sortedConwayVoters(
	votingProcedures lcommon.VotingProcedures,
) []*lcommon.Voter {
	ret := make([]*lcommon.Voter, 0, len(votingProcedures))
	for voter := range votingProcedures {
		ret = append(ret, voter)
	}
	slices.SortFunc(ret, func(a, b *lcommon.Voter) int {
		tagA := conwayVoterRedeemerOrder(a)
		tagB := conwayVoterRedeemerOrder(b)
		if tagA == tagB {
			return bytes.Compare(a.Hash[:], b.Hash[:])
		}
		return tagA - tagB
	})
	return ret
}

func conwayVoterRedeemerOrder(voter *lcommon.Voter) int {
	switch voter.Type {
	case lcommon.VoterTypeConstitutionalCommitteeHotScriptHash:
		return 0
	case lcommon.VoterTypeConstitutionalCommitteeHotKeyHash:
		return 1
	case lcommon.VoterTypeDRepScriptHash:
		return 2
	case lcommon.VoterTypeDRepKeyHash:
		return 3
	case lcommon.VoterTypeStakingPoolKeyHash:
		return 4
	default:
		return -1
	}
}

func conwayVoterRequiresScriptRedeemer(voter *lcommon.Voter) bool {
	return voter.Type == lcommon.VoterTypeConstitutionalCommitteeHotScriptHash ||
		voter.Type == lcommon.VoterTypeDRepScriptHash
}

type conwayScriptInputs struct {
	resolvedInputs          []lcommon.Utxo
	resolvedReferenceInputs []lcommon.Utxo
	resolvedAllInputs       []lcommon.Utxo
	resolvedInputsMap       map[string]lcommon.Utxo
	scripts                 map[lcommon.ScriptHash]lcommon.Script
}

func resolveConwayScriptInputs(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	includeNativeScripts bool,
) (conwayScriptInputs, error) {
	ret := conwayScriptInputs{
		resolvedInputs: make([]lcommon.Utxo, 0, len(tx.Inputs())),
		resolvedReferenceInputs: make(
			[]lcommon.Utxo,
			0,
			len(tx.ReferenceInputs()),
		),
		resolvedInputsMap: make(
			map[string]lcommon.Utxo,
			len(tx.Inputs())+len(tx.ReferenceInputs()),
		),
	}
	for _, input := range tx.Inputs() {
		if err := checkEvaluationCanceled(ls); err != nil {
			return ret, err
		}
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return ret, lcommon.InputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		ret.resolvedInputs = append(ret.resolvedInputs, utxo)
		ret.resolvedInputsMap[input.String()] = utxo
	}
	for _, input := range tx.ReferenceInputs() {
		if err := checkEvaluationCanceled(ls); err != nil {
			return ret, err
		}
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return ret, lcommon.ReferenceInputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		ret.resolvedReferenceInputs = append(ret.resolvedReferenceInputs, utxo)
		ret.resolvedInputsMap[input.String()] = utxo
	}
	ret.resolvedAllInputs = make(
		[]lcommon.Utxo,
		0,
		len(ret.resolvedInputs)+len(ret.resolvedReferenceInputs),
	)
	ret.resolvedAllInputs = append(ret.resolvedAllInputs, ret.resolvedInputs...)
	ret.resolvedAllInputs = append(
		ret.resolvedAllInputs,
		ret.resolvedReferenceInputs...,
	)
	ret.scripts = collectConwayAvailableScripts(
		tx.Witnesses(),
		ret.resolvedAllInputs,
		includeNativeScripts,
	)
	return ret, nil
}

func collectConwayAvailableScripts(
	witnesses lcommon.TransactionWitnessSet,
	resolvedInputs []lcommon.Utxo,
	includeNativeScripts bool,
) map[lcommon.ScriptHash]lcommon.Script {
	ret := make(map[lcommon.ScriptHash]lcommon.Script)
	if witnesses != nil {
		for _, tmpScript := range witnesses.PlutusV1Scripts() {
			ret[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.PlutusV2Scripts() {
			ret[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.PlutusV3Scripts() {
			ret[tmpScript.Hash()] = tmpScript
		}
		if includeNativeScripts {
			for _, tmpScript := range witnesses.NativeScripts() {
				ret[tmpScript.Hash()] = tmpScript
			}
		}
	}
	for _, utxo := range resolvedInputs {
		if utxo.Output == nil {
			continue
		}
		scriptRef := utxo.Output.ScriptRef()
		if scriptRef == nil {
			continue
		}
		ret[scriptRef.Hash()] = scriptRef
	}
	return ret
}

type txInfoCache struct {
	ls             lcommon.LedgerState
	tx             lcommon.Transaction
	resolvedInputs []lcommon.Utxo
	protocolMajor  uint
	txInfoV1       script.TxInfoV1
	txInfoV2       script.TxInfoV2
	txInfoV3       script.TxInfoV3
	txInfoV1Built  bool
	txInfoV2Built  bool
	txInfoV3Built  bool
	// contextV1, contextV2 and contextV3 wrap the TxInfo of each version
	// so that its PlutusData conversion, which the script context of every
	// redeemer embeds unchanged, runs once per transaction.
	contextV1 *script.CachedTxInfo
	contextV2 *script.CachedTxInfo
	contextV3 *script.CachedTxInfo
}

// newTxInfoCache builds the per-tx PlutusV1/V2/V3 TxInfo cache, shared by
// ValidateTxConway/EvaluateTxConway and ValidateTxBabbage/EvaluateTxBabbage
// (Babbage never reaches v3, but the type is otherwise era-neutral). Building
// a TxInfo re-derives the whole transaction's Plutus-Data-encoded inputs,
// outputs, certificates, mint, and withdrawals, and translates the validity
// interval through SlotToTime, so it must happen at most once per (tx,
// language version) regardless of how many redeemers share that version.
func newTxInfoCache(
	ls lcommon.LedgerState,
	tx lcommon.Transaction,
	resolvedInputs []lcommon.Utxo,
	protocolMajor uint,
) *txInfoCache {
	return &txInfoCache{
		ls:             ls,
		tx:             tx,
		resolvedInputs: resolvedInputs,
		protocolMajor:  protocolMajor,
	}
}

func (c *txInfoCache) v1() (script.TxInfoV1, error) {
	if !c.txInfoV1Built {
		// Unlike Alonzo, which drops a Byron TxOut from a V1 context (and
		// does not use this cache), Babbage and Conway reject it. The shared
		// V1 builder always drops it, so reject before building.
		if err := rejectByronTxOutsForV1(c.tx, c.resolvedInputs); err != nil {
			return script.TxInfoV1{}, conway.ScriptContextConstructionError{
				Err: err,
			}
		}
		txInfo, err := script.NewTxInfoV1FromTransaction(
			c.ls,
			c.tx,
			c.resolvedInputs,
			script.StrictValidityUpperBoundForTransaction(c.tx),
			c.protocolMajor,
		)
		if err != nil {
			return script.TxInfoV1{}, conway.ScriptContextConstructionError{
				Err: err,
			}
		}
		c.txInfoV1 = txInfo
		c.txInfoV1Built = true
	}
	return c.txInfoV1, nil
}

var errByronTxOutInV1Context = errors.New(
	"cannot represent a Byron TxOut in Plutus context",
)

// rejectByronTxOutsForV1 returns an error when a resolved input or an output
// of tx carries a Byron address. resolvedInputs holds the spent and reference
// inputs: the Conway V1 translation omits reference inputs from the context
// but still translates each one, so a Byron reference input is rejected too.
func rejectByronTxOutsForV1(
	tx lcommon.Transaction,
	resolvedInputs []lcommon.Utxo,
) error {
	for _, utxo := range resolvedInputs {
		if utxo.Output != nil &&
			utxo.Output.Address().Type() == lcommon.AddressTypeByron {
			return errByronTxOutInV1Context
		}
	}
	for _, output := range tx.Outputs() {
		if output != nil &&
			output.Address().Type() == lcommon.AddressTypeByron {
			return errByronTxOutInV1Context
		}
	}
	return nil
}

func (c *txInfoCache) v2() (script.TxInfoV2, error) {
	if !c.txInfoV2Built {
		txInfo, err := script.NewTxInfoV2FromTransaction(
			c.ls,
			c.tx,
			c.resolvedInputs,
			script.StrictValidityUpperBoundForTransaction(c.tx),
			c.protocolMajor,
		)
		if err != nil {
			return script.TxInfoV2{}, conway.ScriptContextConstructionError{
				Err: err,
			}
		}
		c.txInfoV2 = txInfo
		c.txInfoV2Built = true
	}
	return c.txInfoV2, nil
}

func (c *txInfoCache) v3() (script.TxInfoV3, error) {
	if !c.txInfoV3Built {
		txInfo, err := script.NewTxInfoV3FromTransaction(
			c.ls,
			c.tx,
			c.resolvedInputs,
			c.protocolMajor,
		)
		if err != nil {
			return script.TxInfoV3{}, conway.ScriptContextConstructionError{
				Err: err,
			}
		}
		c.txInfoV3 = txInfo
		c.txInfoV3Built = true
	}
	return c.txInfoV3, nil
}

// v1Context returns the PlutusV1 TxInfo for building script contexts,
// converted to PlutusData at most once per transaction.
func (c *txInfoCache) v1Context() (*script.CachedTxInfo, error) {
	if c.contextV1 == nil {
		txInfo, err := c.v1()
		if err != nil {
			return nil, err
		}
		c.contextV1 = script.NewCachedTxInfo(txInfo)
	}
	return c.contextV1, nil
}

// v2Context is v1Context for PlutusV2.
func (c *txInfoCache) v2Context() (*script.CachedTxInfo, error) {
	if c.contextV2 == nil {
		txInfo, err := c.v2()
		if err != nil {
			return nil, err
		}
		c.contextV2 = script.NewCachedTxInfo(txInfo)
	}
	return c.contextV2, nil
}

// v3Context is v1Context for PlutusV3.
func (c *txInfoCache) v3Context() (*script.CachedTxInfo, error) {
	if c.contextV3 == nil {
		txInfo, err := c.v3()
		if err != nil {
			return nil, err
		}
		c.contextV3 = script.NewCachedTxInfo(txInfo)
	}
	return c.contextV3, nil
}

// conwayScriptTxInfo returns the TxInfo a script of this language runs with,
// after the checks collectPlutusScriptsWithContext (Alonzo/Plutus/Evaluate.hs)
// makes for every script before any script runs: the cost model lookup, here
// only the synthetic PlutusV2 model since a missing one fails an earlier
// rule, then the context translation. It returns nil for a non-Plutus script.
func conwayScriptTxInfo(
	plutusScript lcommon.Script,
	txInfos *txInfoCache,
	syntheticV2CostModel bool,
) (*script.CachedTxInfo, error) {
	switch s := plutusScript.(type) {
	case lcommon.PlutusV3Script:
		if err := script.ValidatePlutusV3ReferenceInputs(
			txInfos.tx,
			txInfos.protocolMajor,
		); err != nil {
			return nil, conway.ScriptContextConstructionError{Err: err}
		}
		return txInfos.v3Context()
	case lcommon.PlutusV2Script:
		// Real cardano-ledger rejects this transaction outright at the
		// UTXOW level, before any script runs, when PlutusV2 has no real
		// cost model yet -- see ErrNoCostModelForPlutusV2.
		if syntheticV2CostModel {
			return nil, fmt.Errorf(
				"script %s: %w",
				s.Hash(),
				ErrNoCostModelForPlutusV2,
			)
		}
		return txInfos.v2Context()
	case lcommon.PlutusV1Script:
		return txInfos.v1Context()
	default:
		return nil, nil
	}
}

func evaluateConwayPlutusScript(
	plutusScript lcommon.Script,
	purpose script.ScriptPurpose,
	redeemer script.Redeemer,
	datum data.PlutusData,
	budget lcommon.ExUnits,
	pp *conway.ConwayProtocolParameters,
	txInfos *txInfoCache,
	restrictive bool,
	syntheticV2CostModel bool,
) (lcommon.ExUnits, error, error) {
	// The caller-supplied budget is the machine limit in both modes, so a
	// script is stopped when it exhausts it rather than being run to the
	// protocol transaction limit and compared afterwards. Restrictive
	// validation passes the redeemer's declared budget; EvaluateTxConway
	// passes the transaction-wide budget left after earlier redeemers.
	//
	// On a script execution failure the returned units are those the script
	// consumed before failing, so the caller can charge them to that shared
	// budget.
	// Restrictive validation runs under the background context, so only an
	// evaluation records its scripts' traces into a ScriptTraces.
	machineCtx := context.Background()
	if !restrictive {
		machineCtx = evaluationContext(txInfos.ls)
	}
	txInfo, err := conwayScriptTxInfo(
		plutusScript,
		txInfos,
		syntheticV2CostModel,
	)
	if err != nil {
		return lcommon.ExUnits{}, nil, err
	}
	switch s := plutusScript.(type) {
	case lcommon.PlutusV3Script:
		ctx := script.NewScriptContextV3(txInfo, redeemer, purpose)
		contextData, err := ctx.ToPlutusData()
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(fmt.Errorf("build script context: %w", err))
		}
		costModel, err := requiredCostModel(pp.CostModels, 2, "PlutusV3")
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(err)
		}
		evalContext, err := plutusEvalContext(
			txInfos.ls,
			lang.LanguageVersionV3,
			cek.ProtoVersion{
				Major: protocolMajorVersion(pp),
				Minor: pp.ProtocolVersion.Minor,
			},
			costModel,
			false,
		)
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(
				fmt.Errorf("build evaluation context: %w", err),
			)
		}
		usedBudget, logs, err := s.EvaluateContextWithLogs(
			machineCtx,
			contextData,
			budget,
			evalContext,
		)
		RecordScriptTraces(
			machineCtx,
			lcommon.RedeemerKey{Tag: redeemer.Tag, Index: redeemer.Index},
			logs,
		)
		if err != nil {
			return usedBudget, newPlutusExecutionFailure(
				err,
				protocolMajorVersion(pp),
				plutusLanguageV3,
				[]byte(s),
				data.Normalize(contextData),
				budget,
				costModel,
			), nil
		}
		return usedBudget, nil, nil
	case lcommon.PlutusV2Script:
		ctx := script.NewScriptContextV1V2(txInfo, purpose)
		contextData, err := ctx.ToPlutusData()
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(fmt.Errorf("build script context: %w", err))
		}
		costModel, err := requiredCostModel(pp.CostModels, 1, "PlutusV2")
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(err)
		}
		evalContext, err := plutusEvalContext(
			txInfos.ls,
			lang.LanguageVersionV2,
			cek.ProtoVersion{
				Major: protocolMajorVersion(pp),
				Minor: pp.ProtocolVersion.Minor,
			},
			costModel,
			syntheticV2CostModel,
		)
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(
				fmt.Errorf("build evaluation context: %w", err),
			)
		}
		usedBudget, logs, err := s.EvaluateContextWithLogs(
			machineCtx,
			datum,
			redeemer.Data,
			contextData,
			budget,
			evalContext,
		)
		RecordScriptTraces(
			machineCtx,
			lcommon.RedeemerKey{Tag: redeemer.Tag, Index: redeemer.Index},
			logs,
		)
		if err != nil {
			return usedBudget, newPlutusExecutionFailure(
				err,
				protocolMajorVersion(pp),
				plutusLanguageV2,
				[]byte(s),
				legacyPlutusArguments(datum, redeemer.Data, contextData),
				budget,
				costModel,
			), nil
		}
		return usedBudget, nil, nil
	case lcommon.PlutusV1Script:
		ctx := script.NewScriptContextV1V2(txInfo, purpose)
		contextData, err := ctx.ToPlutusData()
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(fmt.Errorf("build script context: %w", err))
		}
		costModel, err := requiredCostModel(pp.CostModels, 0, "PlutusV1")
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(err)
		}
		evalContext, err := plutusEvalContext(
			txInfos.ls,
			lang.LanguageVersionV1,
			cek.ProtoVersion{
				Major: protocolMajorVersion(pp),
				Minor: pp.ProtocolVersion.Minor,
			},
			costModel,
			false,
		)
		if err != nil {
			return lcommon.ExUnits{}, nil, localRuleValidationErrorFor(
				fmt.Errorf("build evaluation context: %w", err),
			)
		}
		usedBudget, logs, err := s.EvaluateContextWithLogs(
			machineCtx,
			datum,
			redeemer.Data,
			contextData,
			budget,
			evalContext,
		)
		RecordScriptTraces(
			machineCtx,
			lcommon.RedeemerKey{Tag: redeemer.Tag, Index: redeemer.Index},
			logs,
		)
		if err != nil {
			return usedBudget, newPlutusExecutionFailure(
				err,
				protocolMajorVersion(pp),
				plutusLanguageV1,
				[]byte(s),
				legacyPlutusArguments(datum, redeemer.Data, contextData),
				budget,
				costModel,
			), nil
		}
		return usedBudget, nil, nil
	default:
		return lcommon.ExUnits{}, nil, fmt.Errorf(
			"unimplemented script type: %T",
			plutusScript,
		)
	}
}

// Ledger Plutus language tags, as in cardano-ledger Plutus/Language.hs.
const (
	plutusLanguageV1 uint = 0
	plutusLanguageV2 uint = 1
	plutusLanguageV3 uint = 2
)

type plutusExecutionFailure struct {
	err               error
	reconstruction    []byte
	reconstructionErr error
}

func (e plutusExecutionFailure) Error() string {
	return e.err.Error()
}

func (e plutusExecutionFailure) Unwrap() error {
	return e.err
}

func (e plutusExecutionFailure) PlutusFailureReconstruction() ([]byte, error) {
	return e.reconstruction, e.reconstructionErr
}

func newPlutusExecutionFailure(
	err error,
	protocolMajor uint,
	language uint,
	plutusScript []byte,
	args any,
	budget lcommon.ExUnits,
	costModel []int64,
) plutusExecutionFailure {
	reconstruction, reconstructionErr := plutusFailureReconstruction(
		protocolMajor,
		language,
		plutusScript,
		args,
		budget,
		costModel,
	)
	return plutusExecutionFailure{
		err:               err,
		reconstruction:    reconstruction,
		reconstructionErr: reconstructionErr,
	}
}

func legacyPlutusArguments(
	datum data.PlutusData,
	redeemer data.PlutusData,
	ctx data.PlutusData,
) []data.PlutusData {
	args := make([]data.PlutusData, 0, 3)
	if datum != nil {
		args = append(args, data.Normalize(datum))
	}
	return append(
		args,
		data.Normalize(redeemer),
		data.Normalize(ctx),
	)
}

// plutusFailureReconstruction encodes the PlutusFailure debug context as
// cardano-ledger's Plutus/Evaluate.hs does: the script in the ledger's Plutus
// script encoding, [language, bytes], and the ex units the script ran under,
// which for submission are the redeemer's declared budget. Its decoder needs
// the language, and a replay runs with these ex units.
func plutusFailureReconstruction(
	protocolMajor uint,
	language uint,
	plutusScript []byte,
	args any,
	budget lcommon.ExUnits,
	costModel []int64,
) ([]byte, error) {
	wire, err := cbor.Encode([]any{
		protocolMajor,
		[]any{language, plutusScript},
		args,
		[]any{budget.Memory, budget.Steps},
		costModel,
	})
	if err != nil {
		return nil, err
	}
	encoded := make([]byte, base64.StdEncoding.EncodedLen(len(wire)))
	base64.StdEncoding.Encode(encoded, wire)
	return encoded, nil
}

func buildConwayScriptPurpose(
	redeemerKey lcommon.RedeemerKey,
	resolvedInputs map[string]lcommon.Utxo,
	inputs []lcommon.TransactionInput,
	mint lcommon.MultiAsset[lcommon.MultiAssetTypeMint],
	certificates []lcommon.Certificate,
	withdrawals map[*lcommon.Address]*big.Int,
	votes lcommon.VotingProcedures,
	proposalProcedures []lcommon.ProposalProcedure,
	witnessDatums map[lcommon.Blake2b256]*lcommon.Datum,
	protocolMajor uint,
) (purpose script.ScriptPurpose, ok bool) {
	defer func() {
		if recover() != nil {
			purpose = nil
			ok = false
		}
	}()
	purpose, _ = script.BuildScriptPurpose(
		redeemerKey,
		resolvedInputs,
		inputs,
		mint,
		certificates,
		withdrawals,
		votes,
		proposalProcedures,
		witnessDatums,
		protocolMajor,
	)
	return purpose, purpose != nil
}

func ValidateTxFeeConway(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp *conway.ConwayProtocolParameters,
) error {
	txSize := TxSizeForFee(tx)
	declaredMem, declaredSteps, err := declaredExUnitsBig(tx)
	if err != nil {
		return fmt.Errorf(
			"calculating declared execution units: %w",
			err,
		)
	}
	refScriptSize, err := ReferencedScriptSize(tx, ls)
	if err != nil {
		return fmt.Errorf(
			"calculating reference script size: %w",
			err,
		)
	}
	var pricesMem, pricesSteps *big.Rat
	if pp.ExecutionCosts.MemPrice != nil {
		pricesMem = pp.ExecutionCosts.MemPrice.ToBigRat()
	}
	if pp.ExecutionCosts.StepPrice != nil {
		pricesSteps = pp.ExecutionCosts.StepPrice.ToBigRat()
	}
	var refScriptCostPerByte *big.Rat
	if pp.MinFeeRefScriptCostPerByte != nil {
		refScriptCostPerByte = pp.MinFeeRefScriptCostPerByte.ToBigRat()
	}
	minFee := calculateConwayMinFeeBig(
		txSize,
		declaredMem,
		declaredSteps,
		pp.MinFeeA,
		pp.MinFeeB,
		pricesMem,
		pricesSteps,
		refScriptSize,
		refScriptCostPerByte,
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
			"transaction fee %d is less than the calculated minimum fee %d",
			txFee,
			minFee,
		),
		cause: shelley.FeeTooSmallUtxoError{
			Provided: txFee,
			Min:      minFee,
		},
	}
}

func EvaluateTxConway(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	tmpPparams, ok := pp.(*conway.ConwayProtocolParameters)
	if !ok || tmpPparams == nil {
		return 0, lcommon.ExUnits{}, nil, ErrIncompatibleProtocolParams
	}
	return evaluateTxConway(
		tx,
		ls,
		tmpPparams,
		conwayRefScriptCostStride,
		big.NewRat(6, 5),
	)
}

// evaluateTxConway prices reference scripts at the given stride and
// multiplier, which Conway fixes and Dijkstra takes from protocol parameters.
func evaluateTxConway(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	tmpPparams *conway.ConwayProtocolParameters,
	refScriptCostStride uint64,
	refScriptCostMultiplier *big.Rat,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	if err := checkEvaluationCanceled(ls); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	scriptInputs, err := resolveConwayScriptInputs(tx, ls, true)
	if err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	// Evaluate scripts
	var retTotalExUnits lcommon.ExUnits
	retRedeemerExUnits := make(map[lcommon.RedeemerKey]lcommon.ExUnits)
	// Like cardano-node, a failed redeemer does not stop the others, so the
	// caller learns every failure and every redeemer that did evaluate.
	var failures redeemerFailures
	txInfos := newTxInfoCache(
		ls,
		tx,
		scriptInputs.resolvedAllInputs,
		protocolMajorVersion(tmpPparams),
	)
	synthetic := syntheticV2CostModelInEffect(ls)
	for _, evalRedeemer := range evaluationRedeemers(
		tx,
		scriptInputs.resolvedInputsMap,
		protocolMajorVersion(tmpPparams),
	) {
		if err := checkEvaluationCanceled(ls); err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		purpose := evalRedeemer.purpose
		redeemer := evalRedeemer.redeemer
		if purpose == nil {
			failures.addUnmatched(redeemer)
			continue
		}
		if err := keyLockedSpendError(purpose); err != nil {
			failures.add(redeemer.Tag, redeemer.Index, err)
			continue
		}
		// Lookup script from redeemer purpose
		tmpScript := redeemerScript(scriptInputs.scripts, purpose.ScriptHash())
		if tmpScript == nil {
			failures.add(
				redeemer.Tag,
				redeemer.Index,
				ErrRedeemerScriptMissing,
			)
			continue
		}
		if err := plutusV1V2TranslationError(
			tx,
			scriptInputs,
			tmpScript,
		); err != nil {
			failures.add(
				redeemer.Tag,
				redeemer.Index,
				conway.ScriptContextConstructionError{Err: err},
			)
			continue
		}
		var datum data.PlutusData
		if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
			datum = tmp.Datum
		}
		usedBudget, execErr, err := evaluateConwayPlutusScript(
			tmpScript,
			purpose,
			redeemer,
			datum,
			remainingExUnits(tmpPparams.MaxTxExUnits, retTotalExUnits),
			tmpPparams,
			txInfos,
			false,
			synthetic,
		)
		if cancelErr := checkEvaluationCanceled(ls); cancelErr != nil {
			return 0, lcommon.ExUnits{}, nil, cancelErr
		}
		if failures.addContextError(redeemer, err) {
			continue
		}
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		if execErr != nil {
			retTotalExUnits, err = failures.addExecuted(
				retTotalExUnits,
				usedBudget,
				redeemer.Tag,
				redeemer.Index,
				execErr,
			)
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf(
					"aggregate execution units: %w",
					err,
				)
			}
			continue
		}
		retTotalExUnits, err = SafeAddExUnits(retTotalExUnits, usedBudget)
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, fmt.Errorf(
				"aggregate execution units: %w",
				err,
			)
		}
		retRedeemerExUnits[lcommon.RedeemerKey{
			Tag:   redeemer.Tag,
			Index: redeemer.Index,
		}] = usedBudget
	}
	refScriptSize, err := ReferenceScriptSizeFromUtxos(
		scriptInputs.resolvedAllInputs,
	)
	if err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	refScriptFee := calculateTieredRefScriptFee(
		refScriptSize,
		refScriptCostPerByteRat(tmpPparams),
		refScriptCostStride,
		refScriptCostMultiplier,
	)
	txSize := evaluatedTxSizeForFee(tx, retRedeemerExUnits)
	minFee := func(exUnits lcommon.ExUnits) uint64 {
		return saturatedAddUint64(
			evaluationMinFee(txSize, tmpPparams, exUnits),
			refScriptFee,
		)
	}
	if err := failures.result(tx, retRedeemerExUnits, minFee); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	return minFee(retTotalExUnits), retTotalExUnits, retRedeemerExUnits, nil
}

// evaluationMinFee is the size and execution part of the minimum fee for a
// transaction of txSize bytes with exUnits as its execution units.
func evaluationMinFee(
	txSize uint64,
	pp *conway.ConwayProtocolParameters,
	exUnits lcommon.ExUnits,
) uint64 {
	var pricesMem, pricesSteps *big.Rat
	if pp.ExecutionCosts.MemPrice != nil {
		pricesMem = pp.ExecutionCosts.MemPrice.ToBigRat()
	}
	if pp.ExecutionCosts.StepPrice != nil {
		pricesSteps = pp.ExecutionCosts.StepPrice.ToBigRat()
	}
	return CalculateMinFee(
		txSize,
		exUnits,
		pp.MinFeeA,
		pp.MinFeeB,
		pricesMem,
		pricesSteps,
	)
}

func refScriptCostPerByteRat(pp *conway.ConwayProtocolParameters) *big.Rat {
	if pp.MinFeeRefScriptCostPerByte == nil {
		return nil
	}
	return pp.MinFeeRefScriptCostPerByte.ToBigRat()
}
