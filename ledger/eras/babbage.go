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
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
)

var BabbageEraDesc = EraDesc{
	Id:                      babbage.EraIdBabbage,
	Name:                    babbage.EraNameBabbage,
	MinMajorVersion:         babbage.MinProtocolVersionBabbage,
	MaxMajorVersion:         babbage.MaxProtocolVersionBabbage,
	DecodePParamsFunc:       DecodePParamsBabbage,
	DecodePParamsUpdateFunc: DecodePParamsUpdateBabbage,
	PParamsUpdateFunc:       PParamsUpdateBabbage,
	ParamUpdateHasPlutusV2CostModelFunc: func(u any) bool {
		upd, ok := u.(babbage.BabbageProtocolParameterUpdate)
		if !ok {
			return false
		}
		return paramUpdateHasPlutusV2CostModel(upd.CostModels)
	},
	HardForkFunc:      HardForkBabbage,
	EpochLengthFunc:   EpochLengthShelley,
	CalculateEtaVFunc: CalculateEtaVBabbage,
	CertDepositFunc:   CertDepositBabbage,
	ValidateTxFunc:    ValidateTxBabbage,
	EvaluateTxFunc:    EvaluateTxBabbage,
}

func DecodePParamsBabbage(data []byte) (lcommon.ProtocolParameters, error) {
	var ret babbage.BabbageProtocolParameters
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return &ret, nil
}

func DecodePParamsUpdateBabbage(data []byte) (any, error) {
	var ret babbage.BabbageProtocolParameterUpdate
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func PParamsUpdateBabbage(
	currentPParams lcommon.ProtocolParameters,
	pparamsUpdate any,
) (lcommon.ProtocolParameters, error) {
	babbagePParams, ok := currentPParams.(*babbage.BabbageProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"current PParams (%T) is not expected type",
			currentPParams,
		)
	}
	babbagePParamsUpdate, ok := pparamsUpdate.(babbage.BabbageProtocolParameterUpdate)
	if !ok {
		return nil, fmt.Errorf(
			"PParams update (%T) is not expected type",
			pparamsUpdate,
		)
	}
	babbagePParams.Update(&babbagePParamsUpdate)
	return babbagePParams, nil
}

// DefaultPlutusV2CostModel contains the default PlutusV2 cost model values.
// These values are extracted from the Preview testnet protocol parameter update
// at slot 260306 (epoch 3). They include placeholder values (20000000000) for
// BLS12-381 and secp256k1 builtins that were not yet measured at the time.
// This is used as fallback when PlutusV2 cost models are not yet available from
// on-chain protocol parameter updates (e.g., during Babbage hard fork before
// the first pparam update is applied).
var DefaultPlutusV2CostModel = []int64{
	205665, 812, 1, 1, 1000, 571, 0, 1, 1000, 24177,
	4, 1, 1000, 32, 117366, 10475, 4, 23000, 100, 23000,
	100, 23000, 100, 23000, 100, 23000, 100, 23000, 100, 100,
	100, 23000, 100, 19537, 32, 175354, 32, 46417, 4, 221973,
	511, 0, 1, 89141, 32, 497525, 14068, 4, 2, 196500,
	453240, 220, 0, 1, 1, 1000, 28662, 4, 2, 245000,
	216773, 62, 1, 1060367, 12586, 1, 208512, 421, 1, 187000,
	1000, 52998, 1, 80436, 32, 43249, 32, 1000, 32, 80556,
	1, 57667, 4, 1000, 10, 197145, 156, 1, 197145, 156,
	1, 204924, 473, 1, 208896, 511, 1, 52467, 32, 64832,
	32, 65493, 32, 22558, 32, 16563, 32, 76511, 32, 196500,
	453240, 220, 0, 1, 1, 69522, 11687, 0, 1, 60091,
	32, 196500, 453240, 220, 0, 1, 1, 196500, 453240, 220,
	0, 1, 1, 1159724, 392670, 0, 2, 806990, 30482, 4,
	1927926, 82523, 4, 265318, 0, 4, 0, 85931, 32, 205665,
	812, 1, 1, 41182, 32, 212342, 32, 31220, 32, 32696,
	32, 43357, 32, 32247, 32, 38314, 32, 20000000000, 20000000000, 9462713,
	1021, 10, 20000000000, 0, 20000000000,
}

func HardForkBabbage(
	nodeConfig *cardano.CardanoNodeConfig,
	prevPParams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	alonzoPParams, ok := prevPParams.(*alonzo.AlonzoProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"previous PParams (%T) are not expected type",
			prevPParams,
		)
	}
	ret := babbage.UpgradePParams(*alonzoPParams)
	ret.CostModels = cloneCostModels(ret.CostModels)
	// Add PlutusV2 cost model if not already present
	// This is needed because the Babbage hard fork happens before the on-chain
	// protocol parameter update that contains PlutusV2 cost models arrives.
	if ret.CostModels == nil {
		ret.CostModels = make(map[uint][]int64)
	}
	if _, hasV2 := ret.CostModels[1]; !hasV2 {
		ret.CostModels[1] = DefaultPlutusV2CostModel
	}
	// The protocol version is carried over unchanged, as the reference
	// ledger's upgradePParams does: a ledger translated before the pending major is
	// enacted keeps the old major.
	return &ret, nil
}

func CalculateEtaVBabbage(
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
	h, ok := block.Header().(*babbage.BabbageBlockHeader)
	if !ok {
		return nil, errors.New("unexpected block type")
	}
	// Praos (Babbage+) uses domain separation + double hash,
	// unlike TPraos which uses the raw VRF output directly.
	vrfNonce := praosNonceContribution(
		h.Body.Slot, h.Body.VrfResult.Output,
	)
	tmpNonce, err := CombineNonceBytes(
		prevBlockNonce,
		vrfNonce,
	)
	if err != nil {
		return nil, err
	}
	return tmpNonce, nil
}

func CertDepositBabbage(
	cert lcommon.Certificate,
	pp lcommon.ProtocolParameters,
) (uint64, error) {
	tmpPparams, ok := pp.(*babbage.BabbageProtocolParameters)
	if !ok {
		return 0, ErrIncompatibleProtocolParams
	}
	switch cert.(type) {
	case *lcommon.PoolRegistrationCertificate:
		return uint64(tmpPparams.PoolDeposit), nil
	case *lcommon.StakeRegistrationCertificate:
		return uint64(tmpPparams.KeyDeposit), nil
	default:
		return 0, nil
	}
}

func ValidateTxBabbage(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	tmpPparams, ok := pp.(*babbage.BabbageProtocolParameters)
	if !ok || tmpPparams == nil {
		return ErrIncompatibleProtocolParams
	}
	normalizedTx, err := normalizeScriptDataHashCbor(tx)
	if err != nil {
		return fmt.Errorf("normalize script data hash CBOR: %w", err)
	}
	tx = normalizedTx
	errs := []error{}
	for _, validationRule := range babbageUtxoValidationRules {
		err = preConwayRuleFailureDetail(
			validationRule.validationFunc(tx, slot, ls, pp),
			tx, slot, ls, pp,
		)
		if err != nil {
			errs = append(
				errs,
				err,
			)
		}
	}
	errs = withSkippedMissingWitnesses(errs, tx, slot, ls, pp)
	if len(errs) > 0 {
		return errors.Join(preConwayCollectFailures(errs)...)
	}
	// Core Babbage transaction validity checks are covered by
	// babbageUtxoValidationRules, whose size and fee rules use TxSizeForFee.
	// Keep additional local validation scoped to script execution
	// compatibility.
	if shouldSkipPhase2Validation(ls) {
		return nil
	}
	// Collection looks up every script's cost model before it builds the
	// script's context or evaluates any script (Alonzo/Plutus/Evaluate.hs,
	// collectPlutusScriptsWithContext), so a PlutusV2 script under the
	// synthetic cost model reports NoCostModel even when its context, or
	// an earlier script's evaluation, would fail.
	if syntheticV2CostModelInEffect(ls) {
		failure, ok := babbageCollectFailure(
			ErrNoCostModelForPlutusV2,
			tx,
			ls,
			tmpPparams.ProtocolMajor,
		)
		noCostModel, isNoCostModel := errors.AsType[*NoCostModelError](failure)
		if ok && isNoCostModel {
			return noCostModel
		}
	}
	// Resolve inputs
	resolvedInputs := []lcommon.Utxo{}
	for _, tmpInput := range tx.Inputs() {
		tmpUtxo, err := ls.UtxoById(tmpInput)
		if err != nil {
			return err
		}
		resolvedInputs = append(
			resolvedInputs,
			tmpUtxo,
		)
	}
	// Resolve reference inputs
	resolvedRefInputs := []lcommon.Utxo{}
	for _, tmpRefInput := range tx.ReferenceInputs() {
		tmpUtxo, err := ls.UtxoById(tmpRefInput)
		if err != nil {
			return err
		}
		resolvedRefInputs = append(
			resolvedRefInputs,
			tmpUtxo,
		)
	}
	// Build TX script map
	scripts := make(map[lcommon.ScriptHash]lcommon.Script)
	// Add script refs from all resolved UTxOs (both inputs and reference inputs)
	for _, utxo := range slices.Concat(resolvedInputs, resolvedRefInputs) {
		tmpScript := utxo.Output.ScriptRef()
		if tmpScript == nil {
			continue
		}
		scripts[tmpScript.Hash()] = tmpScript
	}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, tmpScript := range witnesses.PlutusV1Scripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.PlutusV2Scripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.NativeScripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
	}
	// Evaluate scripts
	var txInfoV2 script.TxInfoV2
	txInfos := newTxInfoCache(
		ls,
		tx,
		slices.Concat(resolvedInputs, resolvedRefInputs),
		tmpPparams.ProtocolMajor,
	)
	// Every PlutusV2 redeemer's script context embeds the same TxInfo;
	// convert it to PlutusData once. A transaction without redeemers needs
	// neither.
	var txInfoV2Context *script.CachedTxInfo
	if txHasRedeemers(tx) {
		txInfoV2, err = txInfos.v2()
		if err != nil {
			// A Byron output fails this context before any PlutusV1 one.
			return preConwayRuleFailureDetail(err, tx, slot, ls, pp)
		}
		txInfoV2Context = script.NewCachedTxInfo(txInfoV2)
	}
	for _, redeemerPair := range txInfoV2.Redeemers {
		purpose := redeemerPair.Key
		if purpose == nil {
			return errors.New("script purpose is nil")
		}
		redeemer := redeemerPair.Value
		// Lookup script from redeemer purpose
		tmpScript := scripts[purpose.ScriptHash()]
		if tmpScript == nil {
			return fmt.Errorf(
				"could not find script with hash %s",
				purpose.ScriptHash().String(),
			)
		}
		switch s := tmpScript.(type) {
		case lcommon.PlutusV1Script:
			// Built at most once per transaction via txInfos, regardless of
			// how many PlutusV1 redeemers share it (issue: redundant
			// per-redeemer TxInfo rebuild).
			txInfoV1, err := txInfos.v1Context()
			if err != nil {
				return preConwayRuleFailureDetail(err, tx, slot, ls, pp)
			}
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV1, purpose)
			contextData, err := sc.ToPlutusData()
			if err != nil {
				return fmt.Errorf("build script context: %w", err)
			}
			costModel, err := requiredCostModel(tmpPparams.CostModels, 0, "PlutusV1")
			if err != nil {
				return err
			}
			evalContext, err := plutusEvalContext(
				ls,
				lang.LanguageVersionV1,
				cek.ProtoVersion{
					Major: tmpPparams.ProtocolMajor,
					Minor: tmpPparams.ProtocolMinor,
				},
				costModel,
				false,
			)
			if err != nil {
				return fmt.Errorf("build evaluation context: %w", err)
			}
			_, err = s.Evaluate(
				datum,
				redeemer.Data,
				contextData,
				redeemer.ExUnits,
				evalContext,
			)
			if err != nil {
				return validatePlutusOutcome(
					tx,
					conway.PlutusScriptFailedError{
						ScriptHash: tmpScript.Hash(),
						Tag:        redeemer.Tag,
						Index:      redeemer.Index,
						Err: newPlutusExecutionFailure(
							err,
							tmpPparams.ProtocolMajor,
							plutusLanguageV1,
							[]byte(s),
							legacyPlutusArguments(
								datum, redeemer.Data, contextData,
							),
							redeemer.ExUnits,
							costModel,
						),
					},
				)
			}
		case lcommon.PlutusV2Script:
			// Real cardano-ledger rejects this transaction outright at the
			// UTXOW level, before any script runs, when PlutusV2 has no real
			// cost model yet -- see ErrNoCostModelForPlutusV2.
			syntheticV2 := syntheticV2CostModelInEffect(ls)
			if syntheticV2 {
				return preConwayRuleFailureDetail(
					fmt.Errorf(
						"script %s: %w",
						tmpScript.Hash(),
						ErrNoCostModelForPlutusV2,
					),
					tx, slot, ls, pp,
				)
			}
			// txInfoV2 is already built above (the .Redeemers this loop
			// ranges over came from it); its cached context is reused here.
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV2Context, purpose)
			contextData, err := sc.ToPlutusData()
			if err != nil {
				return fmt.Errorf("build script context: %w", err)
			}
			costModel, err := requiredCostModel(tmpPparams.CostModels, 1, "PlutusV2")
			if err != nil {
				return err
			}
			evalContext, err := plutusEvalContext(
				ls,
				lang.LanguageVersionV2,
				cek.ProtoVersion{
					Major: tmpPparams.ProtocolMajor,
					Minor: tmpPparams.ProtocolMinor,
				},
				costModel,
				syntheticV2,
			)
			if err != nil {
				return fmt.Errorf("build evaluation context: %w", err)
			}
			_, err = s.Evaluate(
				datum,
				redeemer.Data,
				contextData,
				redeemer.ExUnits,
				evalContext,
			)
			if err != nil {
				return validatePlutusOutcome(
					tx,
					conway.PlutusScriptFailedError{
						ScriptHash: tmpScript.Hash(),
						Tag:        redeemer.Tag,
						Index:      redeemer.Index,
						Err: newPlutusExecutionFailure(
							err,
							tmpPparams.ProtocolMajor,
							plutusLanguageV2,
							[]byte(s),
							legacyPlutusArguments(
								datum, redeemer.Data, contextData,
							),
							redeemer.ExUnits,
							costModel,
						),
					},
				)
			}
		default:
			return fmt.Errorf("unimplemented script type: %T", tmpScript)
		}
	}
	return validatePlutusOutcome(tx, nil)
}

var babbageUtxoValidationRules = buildBabbageValidationRules()

func buildBabbageValidationRules() []indexedUtxoValidationRule {
	return buildSizeFeeValidationRules(
		babbage.UtxoValidationRuleDescriptors(),
		babbage.UtxoValidationRules,
		[]lcommon.UtxoValidationRuleId{lcommon.UtxoValidationRulePlutusScripts},
		maxTxSizeRule(func(pp lcommon.ProtocolParameters) (uint, bool) {
			p, ok := pp.(*babbage.BabbageProtocolParameters)
			if !ok || p == nil {
				return 0, false
			}
			return p.MaxTxSize, true
		}),
		minFeeRule(func(pp lcommon.ProtocolParameters) (feeParams, bool) {
			p, ok := pp.(*babbage.BabbageProtocolParameters)
			if !ok || p == nil {
				return feeParams{}, false
			}
			return feeParams{p.MinFeeA, p.MinFeeB, p.ExecutionCosts}, true
		}),
	)
}

func EvaluateTxBabbage(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	if err := checkEvaluationCanceled(ls); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	tmpPparams, ok := pp.(*babbage.BabbageProtocolParameters)
	if !ok {
		return 0, lcommon.ExUnits{}, nil, ErrIncompatibleProtocolParams
	}
	// Resolve inputs
	resolvedInputs := []lcommon.Utxo{}
	for _, tmpInput := range tx.Inputs() {
		if err := checkEvaluationCanceled(ls); err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		tmpUtxo, err := ls.UtxoById(tmpInput)
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		resolvedInputs = append(
			resolvedInputs,
			tmpUtxo,
		)
	}
	// Resolve reference inputs
	resolvedRefInputs := []lcommon.Utxo{}
	for _, tmpRefInput := range tx.ReferenceInputs() {
		if err := checkEvaluationCanceled(ls); err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		tmpUtxo, err := ls.UtxoById(tmpRefInput)
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		resolvedRefInputs = append(
			resolvedRefInputs,
			tmpUtxo,
		)
	}
	// Build TX script map
	scripts := make(map[lcommon.ScriptHash]lcommon.Script)
	// Add script refs from all resolved UTxOs (both inputs and reference inputs)
	for _, utxo := range slices.Concat(resolvedInputs, resolvedRefInputs) {
		tmpScript := utxo.Output.ScriptRef()
		if tmpScript == nil {
			continue
		}
		scripts[tmpScript.Hash()] = tmpScript
	}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, tmpScript := range witnesses.PlutusV1Scripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.PlutusV2Scripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.NativeScripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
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
		slices.Concat(resolvedInputs, resolvedRefInputs),
		tmpPparams.ProtocolMajor,
	)
	resolvedInputsMap := make(
		map[string]lcommon.Utxo,
		len(resolvedInputs)+len(resolvedRefInputs),
	)
	// resolvedInputs and resolvedRefInputs follow the transaction's order.
	for i, input := range tx.Inputs() {
		resolvedInputsMap[input.String()] = resolvedInputs[i]
	}
	for i, input := range tx.ReferenceInputs() {
		resolvedInputsMap[input.String()] = resolvedRefInputs[i]
	}
	for _, evalRedeemer := range evaluationRedeemers(
		tx,
		resolvedInputsMap,
		tmpPparams.ProtocolMajor,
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
		tmpScript := redeemerScript(scripts, purpose.ScriptHash())
		if tmpScript == nil {
			failures.add(
				redeemer.Tag,
				redeemer.Index,
				ErrRedeemerScriptMissing,
			)
			continue
		}
		switch s := tmpScript.(type) {
		case lcommon.PlutusV1Script:
			if err := plutusV1TranslationError(
				tx,
				resolvedInputs,
				resolvedRefInputs,
				s,
			); err != nil {
				failures.add(
					redeemer.Tag,
					redeemer.Index,
					lcommon.ScriptContextConstructionError{Err: err},
				)
				continue
			}
			// Built at most once per transaction via txInfos, regardless of
			// how many PlutusV1 redeemers share it.
			txInfoV1, err := txInfos.v1Context()
			if failures.addContextError(redeemer, err) {
				continue
			}
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, err
			}
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV1, purpose)
			contextData, err := sc.ToPlutusData()
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("build script context: %w", err)
			}
			costModel, err := requiredCostModel(tmpPparams.CostModels, 0, "PlutusV1")
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, err
			}
			evalContext, err := plutusEvalContext(
				ls,
				lang.LanguageVersionV1,
				cek.ProtoVersion{
					Major: tmpPparams.ProtocolMajor,
					Minor: tmpPparams.ProtocolMinor,
				},
				costModel,
				false,
			)
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("build evaluation context: %w", err)
			}
			usedBudget, logs, err := s.EvaluateContextWithLogs(
				evaluationContext(ls),
				datum,
				redeemer.Data,
				contextData,
				remainingExUnits(tmpPparams.MaxTxExUnits, retTotalExUnits),
				evalContext,
			)
			RecordScriptTraces(
				evaluationContext(ls),
				lcommon.RedeemerKey{Tag: redeemer.Tag, Index: redeemer.Index},
				logs,
			)
			if cancelErr := checkEvaluationCanceled(ls); cancelErr != nil {
				return 0, lcommon.ExUnits{}, nil, cancelErr
			}
			if err != nil {
				retTotalExUnits, err = failures.addExecuted(
					retTotalExUnits,
					usedBudget,
					redeemer.Tag,
					redeemer.Index,
					err,
				)
				if err != nil {
					return 0, lcommon.ExUnits{}, nil, fmt.Errorf("aggregate execution units: %w", err)
				}
				continue
			}
			retTotalExUnits, err = SafeAddExUnits(retTotalExUnits, usedBudget)
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("aggregate execution units: %w", err)
			}
			retRedeemerExUnits[lcommon.RedeemerKey{
				Tag:   redeemer.Tag,
				Index: redeemer.Index,
			}] = usedBudget
		case lcommon.PlutusV2Script:
			// Mirrors ValidateTxBabbage's identical check: a transaction
			// that would be rejected outright at validation time must not
			// be quoted a fee/ex-units estimate implying it's valid.
			syntheticV2 := syntheticV2CostModelInEffect(ls)
			if syntheticV2 {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf(
					"script %s: %w",
					tmpScript.Hash(),
					ErrNoCostModelForPlutusV2,
				)
			}
			txInfoV2Context, err := txInfos.v2Context()
			if failures.addContextError(redeemer, err) {
				continue
			}
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, err
			}
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV2Context, purpose)
			contextData, err := sc.ToPlutusData()
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("build script context: %w", err)
			}
			costModel, err := requiredCostModel(tmpPparams.CostModels, 1, "PlutusV2")
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, err
			}
			evalContext, err := plutusEvalContext(
				ls,
				lang.LanguageVersionV2,
				cek.ProtoVersion{
					Major: tmpPparams.ProtocolMajor,
					Minor: tmpPparams.ProtocolMinor,
				},
				costModel,
				syntheticV2,
			)
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("build evaluation context: %w", err)
			}
			usedBudget, logs, err := s.EvaluateContextWithLogs(
				evaluationContext(ls),
				datum,
				redeemer.Data,
				contextData,
				remainingExUnits(tmpPparams.MaxTxExUnits, retTotalExUnits),
				evalContext,
			)
			RecordScriptTraces(
				evaluationContext(ls),
				lcommon.RedeemerKey{Tag: redeemer.Tag, Index: redeemer.Index},
				logs,
			)
			if cancelErr := checkEvaluationCanceled(ls); cancelErr != nil {
				return 0, lcommon.ExUnits{}, nil, cancelErr
			}
			if err != nil {
				retTotalExUnits, err = failures.addExecuted(
					retTotalExUnits,
					usedBudget,
					redeemer.Tag,
					redeemer.Index,
					err,
				)
				if err != nil {
					return 0, lcommon.ExUnits{}, nil, fmt.Errorf("aggregate execution units: %w", err)
				}
				continue
			}
			retTotalExUnits, err = SafeAddExUnits(retTotalExUnits, usedBudget)
			if err != nil {
				return 0, lcommon.ExUnits{}, nil, fmt.Errorf("aggregate execution units: %w", err)
			}
			retRedeemerExUnits[lcommon.RedeemerKey{
				Tag:   redeemer.Tag,
				Index: redeemer.Index,
			}] = usedBudget
		default:
			return 0, lcommon.ExUnits{}, nil, fmt.Errorf("unimplemented script type: %T", tmpScript)
		}
	}
	txSize := evaluatedTxSizeForFee(tx, retRedeemerExUnits)
	var pricesMem, pricesSteps *big.Rat
	if tmpPparams.ExecutionCosts.MemPrice != nil {
		pricesMem = tmpPparams.ExecutionCosts.MemPrice.ToBigRat()
	}
	if tmpPparams.ExecutionCosts.StepPrice != nil {
		pricesSteps = tmpPparams.ExecutionCosts.StepPrice.ToBigRat()
	}
	minFee := func(exUnits lcommon.ExUnits) uint64 {
		return CalculateMinFee(
			txSize,
			exUnits,
			tmpPparams.MinFeeA,
			tmpPparams.MinFeeB,
			pricesMem,
			pricesSteps,
		)
	}
	if err := failures.result(tx, retRedeemerExUnits, minFee); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	return minFee(retTotalExUnits), retTotalExUnits, retRedeemerExUnits, nil
}
