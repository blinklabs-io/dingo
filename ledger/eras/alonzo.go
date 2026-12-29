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
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
)

var AlonzoEraDesc = EraDesc{
	Id:                      alonzo.EraIdAlonzo,
	Name:                    alonzo.EraNameAlonzo,
	MinMajorVersion:         alonzo.MinProtocolVersionAlonzo,
	MaxMajorVersion:         alonzo.MaxProtocolVersionAlonzo,
	DecodePParamsFunc:       DecodePParamsAlonzo,
	DecodePParamsUpdateFunc: DecodePParamsUpdateAlonzo,
	PParamsUpdateFunc:       PParamsUpdateAlonzo,
	ParamUpdateHasPlutusV2CostModelFunc: func(u any) bool {
		upd, ok := u.(alonzo.AlonzoProtocolParameterUpdate)
		if !ok {
			return false
		}
		return paramUpdateHasPlutusV2CostModel(upd.CostModels)
	},
	HardForkFunc:      HardForkAlonzo,
	EpochLengthFunc:   EpochLengthShelley,
	CalculateEtaVFunc: CalculateEtaVAlonzo,
	CertDepositFunc:   CertDepositAlonzo,
	ValidateTxFunc:    ValidateTxAlonzo,
	EvaluateTxFunc:    EvaluateTxAlonzo,
}

func DecodePParamsAlonzo(data []byte) (lcommon.ProtocolParameters, error) {
	var ret alonzo.AlonzoProtocolParameters
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return &ret, nil
}

func DecodePParamsUpdateAlonzo(data []byte) (any, error) {
	var ret alonzo.AlonzoProtocolParameterUpdate
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func PParamsUpdateAlonzo(
	currentPParams lcommon.ProtocolParameters,
	pparamsUpdate any,
) (lcommon.ProtocolParameters, error) {
	alonzoPParams, ok := currentPParams.(*alonzo.AlonzoProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"current PParams (%T) is not expected type",
			currentPParams,
		)
	}
	alonzoPParamsUpdate, ok := pparamsUpdate.(alonzo.AlonzoProtocolParameterUpdate)
	if !ok {
		return nil, fmt.Errorf(
			"PParams update (%T) is not expected type",
			pparamsUpdate,
		)
	}
	alonzoPParams.Update(&alonzoPParamsUpdate)
	return alonzoPParams, nil
}

func HardForkAlonzo(
	nodeConfig *cardano.CardanoNodeConfig,
	prevPParams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	maryPParams, ok := prevPParams.(*mary.MaryProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"previous PParams (%T) are not expected type",
			prevPParams,
		)
	}
	ret := alonzo.UpgradePParams(*maryPParams)
	alonzoGenesis := nodeConfig.AlonzoGenesis()
	if err := ret.UpdateFromGenesis(alonzoGenesis); err != nil {
		return nil, err
	}
	// The protocol version is carried over unchanged, as the reference
	// ledger's upgradePParams does: a ledger translated before the pending major is
	// enacted keeps the old major.
	return &ret, nil
}

func CalculateEtaVAlonzo(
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
	h, ok := block.Header().(*alonzo.AlonzoBlockHeader)
	if !ok {
		return nil, errors.New("unexpected block type")
	}
	// See CalculateEtaVShelley for the rationale: TPraos folds bnonce ∈
	// Seed into the rolling nonce, where bnonce is BLAKE2b-256 of the
	// raw VRF certificate output. Folding the raw certificate bytes
	// directly produces nonces that disagree with peers.
	contribution := lcommon.Blake2b256Hash(h.Body.NonceVrf.Output).Bytes()
	tmpNonce, err := CombineNonceBytes(
		prevBlockNonce,
		contribution,
	)
	if err != nil {
		return nil, err
	}
	return tmpNonce, nil
}

func CertDepositAlonzo(
	cert lcommon.Certificate,
	pp lcommon.ProtocolParameters,
) (uint64, error) {
	tmpPparams, ok := pp.(*alonzo.AlonzoProtocolParameters)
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

func ValidateTxAlonzo(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	tmpPparams, ok := pp.(*alonzo.AlonzoProtocolParameters)
	if !ok || tmpPparams == nil {
		return ErrIncompatibleProtocolParams
	}
	normalizedTx, err := normalizeScriptDataHashCbor(tx)
	if err != nil {
		return fmt.Errorf("normalize script data hash CBOR: %w", err)
	}
	tx = normalizedTx
	errs := []error{}
	for _, validationRule := range alonzoUtxoValidationRules {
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
	// The max-size and minimum-fee rules, the latter including declared
	// execution units, run from alonzoUtxoValidationRules on TxSizeForFee.
	if shouldSkipPhase2Validation(ls) {
		return nil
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
	for _, refInput := range resolvedRefInputs {
		tmpScript := refInput.Output.ScriptRef()
		if tmpScript == nil {
			continue
		}
		scripts[tmpScript.Hash()] = tmpScript
	}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, tmpScript := range witnesses.PlutusV1Scripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
		for _, tmpScript := range witnesses.NativeScripts() {
			scripts[tmpScript.Hash()] = tmpScript
		}
	}
	// Evaluate scripts
	var txInfoV1 script.TxInfoV1
	// Every redeemer's script context embeds the same TxInfo; convert it to
	// PlutusData once. A transaction without redeemers needs neither.
	var txInfoV1Context *script.CachedTxInfo
	if txHasRedeemers(tx) {
		txInfoV1, err = script.NewTxInfoV1FromTransaction(
			ls,
			tx,
			slices.Concat(resolvedInputs, resolvedRefInputs),
			script.StrictValidityUpperBoundForTransaction(tx),
			uint(tmpPparams.ProtocolMajor),
		)
		if err != nil {
			return err
		}
		txInfoV1Context = script.NewCachedTxInfo(txInfoV1)
	}
	for _, redeemerPair := range txInfoV1.Redeemers {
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
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV1Context, purpose)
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
		default:
			return fmt.Errorf("unimplemented script type: %T", tmpScript)
		}
	}
	return validatePlutusOutcome(tx, nil)
}

var alonzoUtxoValidationRules = buildAlonzoValidationRules()

func buildAlonzoValidationRules() []indexedUtxoValidationRule {
	return buildSizeFeeValidationRules(
		alonzo.UtxoValidationRuleDescriptors(),
		alonzo.UtxoValidationRules,
		[]lcommon.UtxoValidationRuleId{lcommon.UtxoValidationRulePlutusScripts},
		maxTxSizeRule(func(pp lcommon.ProtocolParameters) (uint, bool) {
			p, ok := pp.(*alonzo.AlonzoProtocolParameters)
			if !ok || p == nil {
				return 0, false
			}
			return p.MaxTxSize, true
		}),
		minFeeRule(func(pp lcommon.ProtocolParameters) (feeParams, bool) {
			p, ok := pp.(*alonzo.AlonzoProtocolParameters)
			if !ok || p == nil {
				return feeParams{}, false
			}
			return feeParams{p.MinFeeA, p.MinFeeB, p.ExecutionCosts}, true
		}),
	)
}

func EvaluateTxAlonzo(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	if err := checkEvaluationCanceled(ls); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	tmpPparams, ok := pp.(*alonzo.AlonzoProtocolParameters)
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
	for _, refInput := range resolvedRefInputs {
		tmpScript := refInput.Output.ScriptRef()
		if tmpScript == nil {
			continue
		}
		scripts[tmpScript.Hash()] = tmpScript
	}
	if witnesses := tx.Witnesses(); witnesses != nil {
		for _, tmpScript := range witnesses.PlutusV1Scripts() {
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
	var err error
	var txInfoV1 script.TxInfoV1
	// Every redeemer's script context embeds the same TxInfo; convert it to
	// PlutusData once. A transaction without redeemers needs neither.
	var txInfoV1Context *script.CachedTxInfo
	if txHasRedeemers(tx) {
		txInfoV1, err = script.NewTxInfoV1FromTransaction(
			ls,
			tx,
			slices.Concat(resolvedInputs, resolvedRefInputs),
			script.StrictValidityUpperBoundForTransaction(tx),
			uint(tmpPparams.ProtocolMajor),
		)
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		txInfoV1Context = script.NewCachedTxInfo(txInfoV1)
	}
	for _, redeemerPair := range txInfoV1.Redeemers {
		if err := checkEvaluationCanceled(ls); err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
		purpose := redeemerPair.Key
		if purpose == nil {
			return 0, lcommon.ExUnits{}, nil, errors.New(
				"script purpose is nil",
			)
		}
		redeemer := redeemerPair.Value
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
			// Get spent UTxO datum
			var datum data.PlutusData
			if tmp, ok := purpose.(script.ScriptPurposeSpending); ok {
				datum = tmp.Datum
			}
			sc := script.NewScriptContextV1V2(txInfoV1Context, purpose)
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
