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
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/internal/blsstate"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/lang"
)

var DijkstraEraDesc = EraDesc{
	Id:                      gdijkstra.EraIdDijkstra,
	Name:                    gdijkstra.EraNameDijkstra,
	MinMajorVersion:         gdijkstra.MinProtocolVersionDijkstra,
	MaxMajorVersion:         gdijkstra.MaxProtocolVersionDijkstra,
	DecodePParamsFunc:       DecodePParamsDijkstra,
	DecodePParamsUpdateFunc: DecodePParamsUpdateDijkstra,
	PParamsUpdateFunc:       PParamsUpdateDijkstra,
	ParamUpdateHasPlutusV2CostModelFunc: func(u any) bool {
		upd, ok := u.(gdijkstra.DijkstraProtocolParameterUpdate)
		if !ok {
			return false
		}
		return paramUpdateHasPlutusV2CostModel(upd.CostModels)
	},
	HardForkFunc:      HardForkDijkstra,
	EpochLengthFunc:   EpochLengthShelley,
	CalculateEtaVFunc: CalculateEtaVDijkstra,
	CertDepositFunc:   CertDepositDijkstra,
	ValidateTxFunc:    ValidateTxDijkstra,
	EvaluateTxFunc:    EvaluateTxDijkstra,
}

func DecodePParamsDijkstra(data []byte) (lcommon.ProtocolParameters, error) {
	var ret gdijkstra.DijkstraProtocolParameters
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return &ret, nil
}

func DecodePParamsUpdateDijkstra(data []byte) (any, error) {
	var ret gdijkstra.DijkstraProtocolParameterUpdate
	if _, err := cbor.Decode(data, &ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func PParamsUpdateDijkstra(
	currentPParams lcommon.ProtocolParameters,
	pparamsUpdate any,
) (lcommon.ProtocolParameters, error) {
	dijkstraPParams, ok := currentPParams.(*gdijkstra.DijkstraProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"current PParams (%T) is not expected type",
			currentPParams,
		)
	}
	dijkstraPParamsUpdate, ok := pparamsUpdate.(gdijkstra.DijkstraProtocolParameterUpdate)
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
	dijkstraPParamsUpdate.ProtocolVersion = nil
	if err := dijkstraPParams.ApplyUpdate(&dijkstraPParamsUpdate); err != nil {
		return nil, err
	}
	return dijkstraPParams, nil
}

func HardForkDijkstra(
	nodeConfig *cardano.CardanoNodeConfig,
	prevPParams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	conwayPParams, ok := prevPParams.(*conway.ConwayProtocolParameters)
	if !ok {
		return nil, fmt.Errorf(
			"previous PParams (%T) are not expected type",
			prevPParams,
		)
	}
	ret := gdijkstra.DijkstraProtocolParameters{
		ConwayProtocolParameters: *conwayPParams,
	}
	ret.CostModels = cloneCostModels(ret.CostModels)
	var dijkstraGenesis *gdijkstra.DijkstraGenesis
	if nodeConfig != nil {
		dijkstraGenesis = nodeConfig.DijkstraGenesis()
		if !isEmptyDijkstraGenesis(dijkstraGenesis) {
			if err := ret.UpdateFromGenesis(dijkstraGenesis); err != nil {
				return nil, err
			}
			keepConwayGovernanceParams(
				&ret,
				conwayPParams,
				&dijkstraGenesis.ConwayGenesis,
			)
			models, err := applyAlonzoExtraConfigCostModels(
				nodeConfig,
				ret.CostModels,
			)
			if err != nil {
				return nil, err
			}
			ret.CostModels = models
		}
	}
	applyDijkstraRefScriptDefaults(&ret)
	if err := validateDijkstraProtocolParameterDomains(&ret, dijkstraGenesis); err != nil {
		return nil, fmt.Errorf("validate Dijkstra genesis parameters: %w", err)
	}
	return &ret, nil
}

func validateDijkstraProtocolParameterDomains(
	p *gdijkstra.DijkstraProtocolParameters,
	genesis *gdijkstra.DijkstraGenesis,
) error {
	if p == nil {
		return errors.New("dijkstra protocol parameters are nil")
	}
	// ApplyUpdate owns the domain rules for Dijkstra ledger parameters. Apply
	// every Dijkstra field and each inherited field supplied by genesis to a
	// copy so genesis follows the same rules as a governance update without
	// changing the parameters a second time.
	check := *p
	update := gdijkstra.DijkstraProtocolParameterUpdate{
		MaxRefScriptSizePerBlock:         &p.MaxRefScriptSizePerBlock,
		MaxRefScriptSizePerTx:            &p.MaxRefScriptSizePerTx,
		RefScriptCostStride:              &p.RefScriptCostStride,
		RefScriptCostMultiplier:          p.RefScriptCostMultiplier,
		MaxPledgeLeverage:                p.MaxPledgeLeverage,
		MaxPledgeLeverageSet:             p.MaxPledgeLeverage != nil,
		MinPoolMargin:                    p.MinPoolMargin,
		LeiosAnnouncementPeriodLength:    &p.LeiosAnnouncementPeriodLength,
		LeiosVotePeriodLength:            &p.LeiosVotePeriodLength,
		LeiosDiffusionPeriodLength:       &p.LeiosDiffusionPeriodLength,
		LeiosCommitteeSize:               &p.LeiosCommitteeSize,
		LeiosQuorumStakeThreshold:        p.LeiosQuorumStakeThreshold,
		MaxEndorserBlockReferencesSize:   &p.MaxEndorserBlockReferencesSize,
		MaxEndorserBlockTxsSize:          &p.MaxEndorserBlockTxsSize,
		MaxEndorserBlockExUnits:          &p.MaxEndorserBlockExUnits,
		MaxRefScriptSizePerEndorserBlock: &p.MaxRefScriptSizePerEndorserBlock,
		PerasMinCandidateBlockAge:        &p.PerasMinCandidateBlockAge,
		PerasHealingFactor:               p.PerasHealingFactor,
		PerasCertBoost:                   &p.PerasCertBoost,
		PerasTargetCommitteeSize:         &p.PerasTargetCommitteeSize,
		PerasBootstrapRound:              p.PerasBootstrapRound,
		PerasBootstrapRoundSet:           p.PerasBootstrapRound != nil,
		PerasQuorumThresholdSafetyMargin: p.PerasQuorumThresholdSafetyMargin,
		RefInputsCostPerMultiAssetByte:   &p.RefInputsCostPerMultiAssetByte,
		RefInputsCostPerDatumByte:        &p.RefInputsCostPerDatumByte,
	}
	if genesis == nil {
		return check.ApplyUpdate(&update)
	}
	conwayGenesis := &genesis.ConwayGenesis
	if conwayGenesis.MinCommitteeSize != 0 {
		update.MinCommitteeSize = &p.MinCommitteeSize
	}
	if conwayGenesis.CommitteeTermLimit != 0 {
		update.CommitteeTermLimit = &p.CommitteeTermLimit
	}
	if conwayGenesis.GovActionValidityPeriod != 0 {
		update.GovActionValidityPeriod = &p.GovActionValidityPeriod
	}
	if conwayGenesis.GovActionDeposit != 0 {
		update.GovActionDeposit = &p.GovActionDeposit
	}
	if conwayGenesis.DRepDeposit != 0 {
		update.DRepDeposit = &p.DRepDeposit
	}
	if conwayGenesis.DRepInactivityPeriod != 0 {
		update.DRepInactivityPeriod = &p.DRepInactivityPeriod
	}
	if conwayGenesis.MinFeeRefScriptCostPerByte != nil {
		update.MinFeeRefScriptCostPerByte = p.MinFeeRefScriptCostPerByte
	}
	if len(conwayGenesis.PlutusV3CostModel) > 0 ||
		len(genesis.PlutusV4CostModel) > 0 {
		update.CostModels = p.CostModels
	}
	if dijkstraGenesisPoolThresholdsSet(&conwayGenesis.PoolVotingThresholds) {
		update.PoolVotingThresholds = &p.PoolVotingThresholds
	}
	if dijkstraGenesisDRepThresholdsSet(&conwayGenesis.DRepVotingThresholds) {
		update.DRepVotingThresholds = &p.DRepVotingThresholds
	}
	return check.ApplyUpdate(&update)
}

func dijkstraGenesisPoolThresholdsSet(
	t *conway.ConwayGenesisPoolVotingThresholds,
) bool {
	return t.MotionNoConfidence != nil ||
		t.CommitteeNormal != nil ||
		t.CommitteeNoConfidence != nil ||
		t.HardForkInitiation != nil ||
		t.PpSecurityGroup != nil
}

func dijkstraGenesisDRepThresholdsSet(
	t *conway.ConwayGenesisDRepVotingThresholds,
) bool {
	return t.MotionNoConfidence != nil ||
		t.CommitteeNormal != nil ||
		t.CommitteeNoConfidence != nil ||
		t.UpdateToConstitution != nil ||
		t.HardForkInitiation != nil ||
		t.PpNetworkGroup != nil ||
		t.PpEconomicGroup != nil ||
		t.PpTechnicalGroup != nil ||
		t.PpGovGroup != nil ||
		t.TreasuryWithdrawal != nil
}

// keepConwayGovernanceParams restores the Conway governance parameters that
// conway.UpdateFromGenesis copies unconditionally. A Dijkstra genesis that
// sets only Dijkstra fields leaves them zero, which would otherwise wipe the
// deposits, lifetimes and committee bounds carried over from Conway.
func keepConwayGovernanceParams(
	p *gdijkstra.DijkstraProtocolParameters,
	prev *conway.ConwayProtocolParameters,
	genesis *conway.ConwayGenesis,
) {
	if genesis.MinCommitteeSize == 0 {
		p.MinCommitteeSize = prev.MinCommitteeSize
	}
	if genesis.CommitteeTermLimit == 0 {
		p.CommitteeTermLimit = prev.CommitteeTermLimit
	}
	if genesis.GovActionValidityPeriod == 0 {
		p.GovActionValidityPeriod = prev.GovActionValidityPeriod
	}
	if genesis.GovActionDeposit == 0 {
		p.GovActionDeposit = prev.GovActionDeposit
	}
	if genesis.DRepDeposit == 0 {
		p.DRepDeposit = prev.DRepDeposit
	}
	if genesis.DRepInactivityPeriod == 0 {
		p.DRepInactivityPeriod = prev.DRepInactivityPeriod
	}
}

// applyDijkstraRefScriptDefaults fills reference-script parameters the genesis
// left unset with the fixed Conway values. A zero stride makes the tiered
// reference-script fee calculation fail, and zero size limits reject every
// transaction that consumes a reference script.
func applyDijkstraRefScriptDefaults(p *gdijkstra.DijkstraProtocolParameters) {
	gdijkstra.ApplyConwayRefScriptFeeDefaults(p)
	if p.MaxRefScriptSizePerTx == 0 {
		p.MaxRefScriptSizePerTx = uint32(conway.MaxRefScriptSizePerTx)
	}
	if p.MaxRefScriptSizePerBlock == 0 {
		p.MaxRefScriptSizePerBlock = uint32(conway.MaxRefScriptSizePerBlock)
	}
}

func isEmptyDijkstraGenesis(genesis *gdijkstra.DijkstraGenesis) bool {
	if genesis == nil {
		return true
	}
	if genesis.MaxRefScriptSizePerBlock != 0 ||
		genesis.MaxRefScriptSizePerTx != 0 ||
		genesis.RefScriptCostStride != 0 ||
		genesis.RefScriptCostMultiplier != nil ||
		genesis.CommitteeStakeCoverage != nil ||
		genesis.QuorumStakeThreshold != nil ||
		genesis.MaxPledgeLeverage != nil ||
		genesis.MinPoolMargin != nil ||
		len(genesis.PlutusV4CostModel) > 0 ||
		genesis.LeiosAnnouncementPeriodLength != 0 ||
		genesis.LeiosVotePeriodLength != 0 ||
		genesis.LeiosDiffusionPeriodLength != 0 ||
		genesis.LeiosCommitteeSize != 0 ||
		genesis.LeiosQuorumStakeThreshold != nil ||
		genesis.MaxEndorserBlockReferencesSize != 0 ||
		genesis.MaxEndorserBlockTxsSize != 0 ||
		genesis.MaxEndorserBlockExUnits != (lcommon.ExUnits{}) ||
		genesis.MaxRefScriptSizePerEndorserBlock != 0 ||
		genesis.PerasMinCandidateBlockAge != 0 ||
		genesis.PerasHealingFactor != nil ||
		genesis.PerasCertBoost != 0 ||
		genesis.PerasTargetCommitteeSize != 0 ||
		genesis.PerasBootstrapRound != nil ||
		genesis.PerasQuorumThresholdSafetyMargin != nil ||
		genesis.RefInputsCostPerMultiAssetByte != 0 ||
		genesis.RefInputsCostPerDatumByte != 0 {
		return false
	}
	return isEmptyConwayGenesis(&genesis.ConwayGenesis)
}

func isEmptyConwayGenesis(genesis *conway.ConwayGenesis) bool {
	if genesis == nil {
		return true
	}
	return genesis.PoolVotingThresholds.CommitteeNormal == nil &&
		genesis.PoolVotingThresholds.CommitteeNoConfidence == nil &&
		genesis.PoolVotingThresholds.HardForkInitiation == nil &&
		genesis.PoolVotingThresholds.MotionNoConfidence == nil &&
		genesis.PoolVotingThresholds.PpSecurityGroup == nil &&
		genesis.DRepVotingThresholds.MotionNoConfidence == nil &&
		genesis.DRepVotingThresholds.CommitteeNormal == nil &&
		genesis.DRepVotingThresholds.CommitteeNoConfidence == nil &&
		genesis.DRepVotingThresholds.UpdateToConstitution == nil &&
		genesis.DRepVotingThresholds.HardForkInitiation == nil &&
		genesis.DRepVotingThresholds.PpNetworkGroup == nil &&
		genesis.DRepVotingThresholds.PpEconomicGroup == nil &&
		genesis.DRepVotingThresholds.PpTechnicalGroup == nil &&
		genesis.DRepVotingThresholds.PpGovGroup == nil &&
		genesis.DRepVotingThresholds.TreasuryWithdrawal == nil &&
		genesis.MinCommitteeSize == 0 &&
		genesis.CommitteeTermLimit == 0 &&
		genesis.GovActionValidityPeriod == 0 &&
		genesis.GovActionDeposit == 0 &&
		genesis.DRepDeposit == 0 &&
		genesis.DRepInactivityPeriod == 0 &&
		genesis.MinFeeRefScriptCostPerByte == nil &&
		len(genesis.PlutusV3CostModel) == 0 &&
		genesis.Constitution.Anchor.DataHash == "" &&
		genesis.Constitution.Anchor.Url == "" &&
		genesis.Constitution.Script == "" &&
		len(genesis.Committee.Members) == 0 &&
		genesis.Committee.Threshold == nil &&
		len(genesis.Delegs) == 0 &&
		len(genesis.InitialDReps) == 0
}

func CalculateEtaVDijkstra(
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
	h, ok := block.Header().(*gdijkstra.DijkstraBlockHeader)
	if !ok {
		return nil, errors.New("unexpected block type")
	}
	vrfNonce := praosVRFNonceValue(h.Body.VrfResult.Output)
	tmpNonce, err := CombineNonceBytes(
		prevBlockNonce,
		vrfNonce,
	)
	if err != nil {
		return nil, err
	}
	return tmpNonce, nil
}

func CertDepositDijkstra(
	cert lcommon.Certificate,
	pp lcommon.ProtocolParameters,
) (uint64, error) {
	tmpPparams, ok := pp.(*gdijkstra.DijkstraProtocolParameters)
	// The nil check is part of the guard, not redundant with it: a typed-nil
	// *DijkstraProtocolParameters satisfies the assertion, so testing only ok
	// lets every case below dereference nil. CertDepositConway has always
	// spelled it this way; this one had not.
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

func ValidateTxDijkstra(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	tmpPparams, ok := pp.(*gdijkstra.DijkstraProtocolParameters)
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
	// The rules below share one transaction-scoped state, as in
	// ValidateTxConway. Its memo is keyed by transaction object, so the
	// phase-2 copy and each sub-transaction get their own entries.
	// Capability lookups, including blsstate.ProviderFor, unwrap it.
	ls = lcommon.NewTransactionScopedLedgerState(ls)
	if ls == nil {
		return ErrNilLedgerState
	}
	errs := []error{}
	// Phase-1 rules apply to every transaction regardless of its declared
	// phase-2 result. A declared-invalid transaction still has to prove its
	// collateral, redeemers, and other UTXO invariants.
	for _, validationRule := range dijkstraPhase1ValidationRules() {
		err = validationRule.validationFunc(tx, slot, ls, pp)
		if err != nil {
			errs = append(
				errs,
				semanticRuleValidationErrorFor(fmt.Errorf(
					"dijkstra utxo validation rule %d: %w",
					validationRule.index,
					dijkstraRuleFailureDetail(err, tx),
				)),
			)
		}
	}
	// Sub-transaction effects enter ledger state like the enclosing body's, so
	// the local checks below cover every level.
	levelBodies, err := dijkstraLevelBodies(tx)
	if err != nil {
		return semanticRuleValidationErrorFor(err)
	}
	// Pool registration is an ENTITIES transition, so its operator-configured
	// margin floor applies only when the transaction's body effects are valid.
	if tx.IsValid() {
		for _, body := range levelBodies {
			if err := checkPoolMarginFloor(
				body.Certificates(),
				minPoolMarginFromLedgerState(ls),
			); err != nil {
				errs = append(errs, semanticRuleValidationErrorFor(err))
			}
		}
		if err := validateDijkstraPoolBlsKeyUniqueness(
			levelBodies,
			ls,
		); err != nil {
			errs = append(errs, semanticRuleValidationErrorFor(err))
		}
	}
	for _, body := range levelBodies {
		if err := validateProposalsExcludeProtocolVersion(
			body.ProposalProcedures(),
		); err != nil {
			errs = append(
				errs,
				semanticRuleValidationErrorFor(fmt.Errorf(
					"dijkstra parameter-change validation: %w", err,
				)),
			)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	// Applied before the skip-phase-2 shortcut below, and before delegating
	// to gdijkstra.UtxoValidatePlutusScripts, so a transaction using a
	// synthetic-cost-model PlutusV2 script cannot slip through either path
	// -- see dijkstraSyntheticV2CostModelGuard.
	if syntheticV2CostModelInEffect(ls) {
		if err := dijkstraSyntheticV2CostModelGuard(
			tx,
			slot,
			ls,
			tmpPparams,
		); err != nil {
			return semanticRuleValidationErrorFor(err)
		}
	}
	if shouldSkipPhase2Validation(ls) {
		return nil
	}

	// gdijkstra.UtxoValidatePlutusScripts deliberately skips transactions whose
	// IsValid flag is false. Re-evaluate with a copied concrete transaction set
	// valid so phase-2 is independent of the block producer's declaration. The
	// concrete *DijkstraTransaction is essential: the upstream evaluator uses it
	// for Dijkstra guarding redeemers and sub-transaction witness scripts.
	phase2Tx, err := dijkstraTransactionForPhase2(tx)
	if err != nil {
		return semanticRuleValidationErrorFor(err)
	}
	if err := validateDijkstraEvalContexts(phase2Tx, ls, tmpPparams); err != nil {
		return localRuleValidationErrorFor(err)
	}
	if err := validateDijkstraPlutusV4ReferenceInputOverlap(phase2Tx, ls); err != nil {
		return semanticRuleValidationErrorFor(err)
	}
	// A transaction declared invalid must fail phase-2; only the success of
	// a valid one is cached.
	resultCache := phase2ResultCacheFor(ls)
	var (
		resultKey   phase2ResultKey
		resultKeyOK bool
	)
	if resultCache != nil && tx.IsValid() &&
		dijkstraTransactionHasRedeemers(tx) {
		resultKey, resultKeyOK = dijkstraPhase2ResultKey(
			tx,
			ls,
			&tmpPparams.ConwayProtocolParameters,
		)
		if resultKeyOK && resultCache.contains(resultKey) {
			return nil
		}
	}
	phase2Err := gdijkstra.UtxoValidatePlutusScripts(
		phase2Tx,
		slot,
		ls,
		tmpPparams,
	)
	if phase2Err == nil && resultKeyOK {
		resultCache.add(resultKey)
	}
	return semanticRuleValidationErrorFor(validatePlutusOutcome(tx, phase2Err))
}

func transactionWitnessSetHasRedeemers(witness lcommon.TransactionWitnessSet) bool {
	if witness != nil && witness.Redeemers() != nil {
		for range witness.Redeemers().Iter() {
			return true
		}
	}
	return false
}

func dijkstraTransactionHasRedeemers(tx lcommon.Transaction) bool {
	return transactionWitnessSetHasRedeemers(tx.Witnesses()) ||
		slices.ContainsFunc(
			lcommon.SubTransactionWitnessSetsFromTransaction(tx),
			transactionWitnessSetHasRedeemers,
		)
}

// dijkstraLevelBodies returns the body of every ledger-effect level of tx:
// each sub-transaction before the enclosing transaction.
func dijkstraLevelBodies(
	tx lcommon.Transaction,
) ([]lcommon.TransactionBody, error) {
	leveled, ok := tx.(lcommon.LeveledTransaction)
	if !ok {
		return []lcommon.TransactionBody{tx}, nil
	}
	levels, err := leveled.LedgerEffectLevels()
	if err != nil {
		return nil, fmt.Errorf("resolve Dijkstra transaction levels: %w", err)
	}
	bodies := make([]lcommon.TransactionBody, 0, len(levels))
	for _, level := range levels {
		bodies = append(bodies, level.Body)
	}
	return bodies, nil
}

// validateDijkstraPoolBlsKeyUniqueness needs levelBodies in ledger application
// order, as dijkstraLevelBodies returns them: each registration enters the
// overlay before the next level's registrations are checked against it.
func validateDijkstraPoolBlsKeyUniqueness(
	levelBodies []lcommon.TransactionBody,
	ls lcommon.LedgerState,
) error {
	var overlay *blsstate.Overlay
	for _, body := range levelBodies {
		for _, certificate := range body.Certificates() {
			registration, ok := certificate.(*lcommon.PoolRegistrationCertificate)
			if !ok || registration.LeiosKey == nil {
				continue
			}
			if overlay == nil {
				provider, ok := blsstate.ProviderFor(ls)
				if !ok {
					return blsstate.ErrProviderUnavailable
				}
				overlay = blsstate.NewOverlay(ls, provider)
			}
			inUse, owner, err := overlay.IsBlsKeyInUse(
				registration.LeiosKey.PublicKey,
			)
			if err != nil {
				return fmt.Errorf("resolve BLS key owner: %w", err)
			}
			if inUse && owner != registration.Operator {
				return BlsKeyAlreadyRegisteredError{
					PoolId:       registration.Operator,
					ExistingPool: owner,
				}
			}
			if err := overlay.ApplyRegistration(registration); err != nil {
				return fmt.Errorf("apply BLS key registration: %w", err)
			}
		}
	}
	return nil
}

// BlsKeyAlreadyRegisteredError reports a BLS voting public key claimed by a
// different stake pool through its active or future parameters.
type BlsKeyAlreadyRegisteredError struct {
	PoolId       lcommon.PoolKeyHash
	ExistingPool lcommon.PoolKeyHash
}

func (e BlsKeyAlreadyRegisteredError) Error() string {
	return fmt.Sprintf(
		"BLS key is already registered by pool %s; pool %s cannot register it",
		e.ExistingPool.String(),
		e.PoolId.String(),
	)
}

// dijkstraUsedPlutusVersions returns the cost-model keys (0 for V1 .. 3 for
// V4) of the Plutus languages whose scripts the transaction needs. Scripts
// that are only reachable, such as an unrelated reference script on a spent
// or reference input, do not count.
//
// gouroboros does not export its needed-script derivation across the
// transaction and sub-transaction levels, which pool available scripts, so
// the set is read from UtxoValidateCostModelsPresent: it reports each needed
// language that has no cost model, and each reported language is given a
// placeholder model until the rule passes. A failure other than a missing
// cost model ends the probe; the evaluator reports it.
func dijkstraUsedPlutusVersions(
	tx *gdijkstra.DijkstraTransaction,
	ls lcommon.LedgerState,
	pp *gdijkstra.DijkstraProtocolParameters,
) map[uint]struct{} {
	used := make(map[uint]struct{}, 4)
	probe := *pp
	probe.CostModels = make(map[uint][]int64, 4)
	for range 4 {
		err := gdijkstra.UtxoValidateCostModelsPresent(tx, 0, ls, &probe)
		var missing lcommon.MissingCostModelError
		if !errors.As(err, &missing) {
			break
		}
		used[missing.Version] = struct{}{}
		probe.CostModels[missing.Version] = []int64{0}
	}
	return used
}

func validateDijkstraEvalContexts(
	tx *gdijkstra.DijkstraTransaction,
	ls lcommon.LedgerState,
	pp *gdijkstra.DijkstraProtocolParameters,
) error {
	hasRedeemers := func(redeemers lcommon.TransactionWitnessRedeemers) bool {
		if redeemers == nil {
			return false
		}
		for range redeemers.Iter() {
			return true
		}
		return false
	}
	witnesses := tx.Witnesses()
	needsContext := witnesses != nil && hasRedeemers(witnesses.Redeemers())
	if !needsContext {
		for _, subTx := range tx.Body.TxSubTransactions.Items() {
			if hasRedeemers(subTx.WitnessSet.Redeemers()) {
				needsContext = true
				break
			}
		}
	}
	if !needsContext {
		return nil
	}
	used := dijkstraUsedPlutusVersions(tx, ls, pp)
	versions := []struct {
		key      uint
		language lang.LanguageVersion
	}{
		{key: 0, language: lang.LanguageVersionV1},
		{key: 1, language: lang.LanguageVersionV2},
		{key: 2, language: lang.LanguageVersionV3},
		{key: 3, language: lang.LanguageVersionV4},
	}
	for _, version := range versions {
		if _, isUsed := used[version.key]; !isUsed {
			continue
		}
		model, ok := pp.CostModels[version.key]
		if !ok || len(model) == 0 {
			continue
		}
		if _, err := lcommon.PooledEvalContext(
			version.language,
			pp.ProtocolVersion.Major,
			model,
		); err != nil {
			return fmt.Errorf(
				"build Plutus V%d evaluation context: %w",
				version.key+1,
				err,
			)
		}
	}
	return nil
}

// dijkstraSyntheticV2CostModelGuard rejects a transaction that uses --
// directly witnesses, or resolves via a reference script or a Dijkstra
// sub-transaction -- a PlutusV2 script while HardForkBabbage's fabricated
// default is still the only PlutusV2 cost model in force; see
// ErrNoCostModelForPlutusV2. ValidateTxDijkstra delegates phase-2 validation
// entirely to gdijkstra.UtxoValidatePlutusScripts, and skips it outright
// when phase-2 validation is disabled -- neither path knows about Dingo's
// synthetic marker. Rather than reimplementing gdijkstra's reference-script
// and sub-transaction script resolution locally, this reuses its own
// exported UtxoValidateCostModelsPresent (the same NoCostModel rule
// Babbage/Conway's local phase-2 evaluation encodes by hand) against a
// pruned copy of pp with the PlutusV2 entry (map key 1) removed.
func dijkstraSyntheticV2CostModelGuard(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp *gdijkstra.DijkstraProtocolParameters,
) error {
	prunedCostModels := make(map[uint][]int64, len(pp.CostModels))
	for version, model := range pp.CostModels {
		if version == 1 {
			continue
		}
		prunedCostModels[version] = model
	}
	prunedPParams := *pp
	prunedPParams.CostModels = prunedCostModels
	err := gdijkstra.UtxoValidateCostModelsPresent(tx, slot, ls, &prunedPParams)
	if err == nil {
		return nil
	}
	var missing lcommon.MissingCostModelError
	if errors.As(err, &missing) && missing.Version == 1 {
		return localRuleValidationErrorFor(fmt.Errorf(
			"dijkstra plutus validation: %w",
			ErrNoCostModelForPlutusV2,
		))
	}
	return err
}

var dijkstraPhase1UtxoValidationRules = buildDijkstraValidationRules()

func buildDijkstraValidationRules() []indexedUtxoValidationRule {
	// Skips are resolved by upstream rule Id, never by validation function.
	// Dijkstra reimplements several rules that Conway owned in earlier
	// releases, so the package a rule's function lives in is not stable
	// either.
	skipRuleIds := []lcommon.UtxoValidationRuleId{
		lcommon.UtxoValidationRulePlutusScripts,
		lcommon.UtxoValidationRuleCommitteeCertificates,
		lcommon.UtxoValidationRuleUnknownVoters,
		lcommon.UtxoValidationRuleMaxTxSize,
		lcommon.UtxoValidationRuleFeeTooSmall,
		lcommon.UtxoValidationRulePoolCertificates,
	}
	descriptors := gdijkstra.UtxoValidationRuleDescriptors()
	indexes := make([]int, len(skipRuleIds))
	for i := range skipRuleIds {
		indexes[i] = resolveUtxoValidationSkipIndex(
			descriptors, gdijkstra.UtxoValidationRules, skipRuleIds[i],
		)
	}
	ret := buildIndexedUtxoValidationRulesWithSkips(
		descriptors,
		gdijkstra.UtxoValidationRules,
		skipRuleIds,
	)
	ret = append(ret,
		indexedUtxoValidationRule{
			index:          indexes[1],
			validationFunc: validateCommitteeCertificates,
		},
		indexedUtxoValidationRule{
			index:          indexes[2],
			validationFunc: validateUnknownVoters,
		},
		// The upstream size and fee rules measure the wire length of the
		// transaction, not TxSizeForFee.
		indexedUtxoValidationRule{
			index: indexes[3],
			validationFunc: maxTxSizeRule(
				func(pp lcommon.ProtocolParameters) (uint, bool) {
					p, ok := pp.(*gdijkstra.DijkstraProtocolParameters)
					if !ok || p == nil {
						return 0, false
					}
					return p.MaxTxSize, true
				},
			),
		},
		indexedUtxoValidationRule{
			index:          indexes[4],
			validationFunc: validateDijkstraMinFee,
		},
		indexedUtxoValidationRule{
			index:          indexes[5],
			validationFunc: validateDijkstraPoolCertificates,
		},
	)
	slices.SortFunc(ret, func(a, b indexedUtxoValidationRule) int {
		return a.index - b.index
	})
	return ret
}

// validateDijkstraPoolCertificates applies the upstream pool certificate rule
// without its minimum pool cost predicate. Dijkstra removed that predicate from
// POOL (StakePoolCostTooLowPOOL), so a registration may declare any cost and
// margin; the enacted minima only raise the values the reward split uses.
// Upstream still reads minPoolCost, so the rule runs against a copy of the
// parameters with it cleared.
func validateDijkstraPoolCertificates(
	tx lcommon.Transaction,
	slot uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	switch p := pp.(type) {
	case *gdijkstra.DijkstraProtocolParameters:
		if p != nil {
			withoutMinCost := *p
			withoutMinCost.MinPoolCost = 0
			pp = &withoutMinCost
		}
	case *conway.ConwayProtocolParameters:
		if p != nil {
			withoutMinCost := *p
			withoutMinCost.MinPoolCost = 0
			pp = &withoutMinCost
		}
	}
	return gdijkstra.UtxoValidatePoolCertificates(tx, slot, ls, pp)
}

// validateDijkstraMinFee applies the upstream Dijkstra minimum fee, which
// includes execution units and tiered reference-script cost, with the size
// component re-priced from TxSizeForFee. Upstream prices common.TxSizeForFee,
// so the difference between the two sizes is the only term that changes.
func validateDijkstraMinFee(
	tx lcommon.Transaction,
	_ uint64,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) error {
	tmpPparams, ok := pp.(*gdijkstra.DijkstraProtocolParameters)
	if !ok || tmpPparams == nil {
		return ErrIncompatibleProtocolParams
	}
	upstreamMinFee, err := gdijkstra.MinFeeTxWithUtxo(tx, pp, ls)
	if err != nil {
		return err
	}
	upstreamSize, err := lcommon.TxSizeForFee(tx)
	if err != nil {
		return err
	}
	sizeDelta := new(big.Int).Sub(
		new(big.Int).SetUint64(TxSizeForFee(tx)),
		big.NewInt(int64(upstreamSize)),
	)
	minFee := new(big.Int).SetUint64(upstreamMinFee)
	minFee.Add(
		minFee,
		sizeDelta.Mul(sizeDelta, new(big.Int).SetUint64(uint64(tmpPparams.MinFeeA))),
	)
	if minFee.Sign() < 0 {
		minFee.SetInt64(0)
	}
	fee := tx.Fee()
	if fee == nil {
		fee = new(big.Int)
	}
	if fee.Cmp(minFee) >= 0 {
		return nil
	}
	return shelley.FeeTooSmallUtxoError{Provided: fee, Min: minFee}
}

func dijkstraPhase1ValidationRules() []indexedUtxoValidationRule {
	return dijkstraPhase1UtxoValidationRules
}

func dijkstraTransactionForPhase2(
	tx lcommon.Transaction,
) (*gdijkstra.DijkstraTransaction, error) {
	dijkstraTx, ok := tx.(*gdijkstra.DijkstraTransaction)
	if !ok || dijkstraTx == nil {
		return nil, fmt.Errorf(
			"dijkstra phase-2 validation requires *dijkstra.DijkstraTransaction, got %T",
			tx,
		)
	}
	phase2Tx := *dijkstraTx
	phase2Tx.TxIsValid = true
	return &phase2Tx, nil
}

type dijkstraPlutusScriptLevel struct {
	body       lcommon.TransactionBody
	witnesses  lcommon.TransactionWitnessSet
	resolved   []lcommon.Utxo
	overlap    lcommon.TransactionInput
	hasOverlap bool
}

// validateDijkstraPlutusV4ReferenceInputOverlap supplies the Plutus V4
// context-construction check that gOuroboros does not make: translating a
// transaction level into a V4 TxInfo fails when the level spends and
// references the same input. A level is translated when it has a redeemer for
// an available V4 script. A top-level V4 guard script also receives the TxInfo
// of every sub-transaction, so it translates them all, including those that
// run no script. No other purpose does, and a sub-transaction's scripts never
// see its siblings.
func validateDijkstraPlutusV4ReferenceInputOverlap(
	tx *gdijkstra.DijkstraTransaction,
	ls lcommon.LedgerState,
) error {
	subTransactions := tx.Body.TxSubTransactions.Items()
	levels := make([]dijkstraPlutusScriptLevel, 0, len(subTransactions)+1)
	for index := range subTransactions {
		levels = append(levels, dijkstraPlutusScriptLevel{
			body:      &subTransactions[index].Body,
			witnesses: subTransactions[index].WitnessSet,
		})
	}
	levels = append(levels, dijkstraPlutusScriptLevel{
		body:      &tx.Body,
		witnesses: tx.WitnessSet,
	})
	hasOverlap := false
	for levelIndex := range levels {
		level := &levels[levelIndex]
		level.overlap, level.hasOverlap = dijkstraReferenceInputOverlap(
			level.body,
		)
		hasOverlap = hasOverlap || level.hasOverlap
	}
	if !hasOverlap {
		return nil
	}
	if !dijkstraLevelsHaveRedeemers(levels) {
		return nil
	}
	if ls == nil {
		return errors.New(
			"ledger state is required for Dijkstra script validation",
		)
	}

	available := make(map[lcommon.ScriptHash]lcommon.Script)
	for levelIndex := range levels {
		level := &levels[levelIndex]
		inputs, referenceInputs, err := resolveDijkstraScriptLevelInputs(
			level.body,
			ls,
		)
		if err != nil {
			return err
		}
		level.resolved = script.ConcatResolvedInputs(inputs, referenceInputs)
		maps.Copy(available, script.PlutusWitnessScripts(level.witnesses))
		for _, utxo := range level.resolved {
			if utxo.Output == nil {
				continue
			}
			candidate := utxo.Output.ScriptRef()
			if candidate == nil {
				continue
			}
			if _, ok := lcommon.PlutusScriptVersion(candidate); ok {
				available[candidate.Hash()] = candidate
			}
		}
	}

	// The top level is last; the levels before it are the sub-transactions.
	top := len(levels) - 1
	overlappingSub := slices.IndexFunc(
		levels[:top],
		func(level dijkstraPlutusScriptLevel) bool { return level.hasOverlap },
	)
	for levelIndex, level := range levels {
		if level.witnesses == nil || level.witnesses.Redeemers() == nil {
			continue
		}
		translatesSubs := levelIndex == top && overlappingSub >= 0
		if !level.hasOverlap && !translatesSubs {
			continue
		}
		redeemers := make(map[lcommon.RedeemerKey]struct{})
		for key := range level.witnesses.Redeemers().Iter() {
			redeemers[key] = struct{}{}
		}
		for _, needed := range script.ScriptPurposes(level.body, level.resolved) {
			if _, ok := redeemers[needed.Key]; !ok {
				continue
			}
			candidate, ok := available[needed.Purpose.ScriptHash()]
			if !ok {
				continue
			}
			version, ok := lcommon.PlutusScriptVersion(candidate)
			if !ok || version != 3 {
				continue
			}
			if level.hasOverlap {
				return conway.ScriptContextConstructionError{
					Err: fmt.Errorf(
						"plutus V4 reference input %s is also a regular input",
						level.overlap.String(),
					),
				}
			}
			if _, ok := needed.Purpose.(script.ScriptPurposeGuarding); !ok {
				continue
			}
			return conway.ScriptContextConstructionError{
				Err: fmt.Errorf(
					"sub-transaction %d: plutus V4 reference input %s is also a regular input",
					overlappingSub,
					levels[overlappingSub].overlap.String(),
				),
			}
		}
	}
	return nil
}

func dijkstraLevelsHaveRedeemers(levels []dijkstraPlutusScriptLevel) bool {
	return slices.ContainsFunc(levels, func(level dijkstraPlutusScriptLevel) bool {
		return transactionWitnessSetHasRedeemers(level.witnesses)
	})
}

func resolveDijkstraScriptLevelInputs(
	body lcommon.TransactionBody,
	ls lcommon.LedgerState,
) (inputs, referenceInputs []lcommon.Utxo, err error) {
	inputs = make([]lcommon.Utxo, 0, len(body.Inputs()))
	for _, input := range body.Inputs() {
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return nil, nil, lcommon.InputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		inputs = append(inputs, utxo)
	}
	referenceInputs = make(
		[]lcommon.Utxo,
		0,
		len(body.ReferenceInputs()),
	)
	for _, input := range body.ReferenceInputs() {
		utxo, err := ls.UtxoById(input)
		if err != nil {
			return nil, nil, lcommon.ReferenceInputResolutionError{
				Input: input,
				Err:   err,
			}
		}
		referenceInputs = append(referenceInputs, utxo)
	}
	return inputs, referenceInputs, nil
}

func dijkstraReferenceInputOverlap(
	body lcommon.TransactionBody,
) (lcommon.TransactionInput, bool) {
	inputs := make(map[string]struct{}, len(body.Inputs()))
	for _, input := range body.Inputs() {
		inputs[input.String()] = struct{}{}
	}
	for _, input := range body.ReferenceInputs() {
		if _, ok := inputs[input.String()]; ok {
			return input, true
		}
	}
	return nil, false
}

// EvaluateTxDijkstra runs every Plutus redeemer of a Dijkstra transaction,
// at the top level and in each sub-transaction, with the per-transaction
// execution limit as each script's budget. The returned total and fee cover
// every level. The per-redeemer map is keyed by tag and index, which name a
// redeemer only within its own level, so it carries the top-level redeemers.
func EvaluateTxDijkstra(
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
	pp lcommon.ProtocolParameters,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	tmpPparams, ok := pp.(*gdijkstra.DijkstraProtocolParameters)
	if !ok || tmpPparams == nil {
		return 0, lcommon.ExUnits{}, nil, ErrIncompatibleProtocolParams
	}
	dijkstraTx, ok := tx.(*gdijkstra.DijkstraTransaction)
	if !ok || dijkstraTx == nil {
		stride, multiplier := dijkstraRefScriptTiers(tmpPparams)
		return evaluateTxConway(
			tx,
			ls,
			&tmpPparams.ConwayProtocolParameters,
			stride,
			multiplier,
		)
	}
	if syntheticV2CostModelInEffect(ls) {
		if err := dijkstraSyntheticV2CostModelGuard(
			tx, 0, ls, tmpPparams,
		); err != nil {
			return 0, lcommon.ExUnits{}, nil, err
		}
	}
	if err := gdijkstra.UtxoValidateCostModelsPresent(
		tx, 0, ls, tmpPparams,
	); err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	results, err := gdijkstra.EvaluatePlutusScripts(
		dijkstraTx,
		ls,
		tmpPparams,
		tmpPparams.MaxTxExUnits,
	)
	if err != nil {
		recordDijkstraFailureTraces(evaluationContext(ls), results, err)
		return 0, lcommon.ExUnits{}, nil, err
	}
	var total lcommon.ExUnits
	redeemers := make(map[lcommon.RedeemerKey]lcommon.ExUnits)
	for _, result := range results {
		total, err = SafeAddExUnits(total, result.ExUnits)
		if err != nil {
			return 0, lcommon.ExUnits{}, nil, fmt.Errorf(
				"aggregate execution units: %w",
				err,
			)
		}
		if result.SubTransactionIndex == nil {
			redeemers[result.Key] = result.ExUnits
			RecordScriptTraces(evaluationContext(ls), result.Key, result.Logs)
		}
	}
	fee, err := dijkstraEvaluationFee(
		tx,
		evaluatedDijkstraTxSizeForFee(dijkstraTx, results),
		ls,
		tmpPparams,
		total,
	)
	if err != nil {
		return 0, lcommon.ExUnits{}, nil, err
	}
	return fee, total, redeemers, nil
}

// recordDijkstraFailureTraces records the trace messages of a failed Dijkstra
// evaluation: those of the top-level scripts that succeeded before the
// failure, and the failing script's when it belongs to the top-level
// transaction. A sub-transaction's redeemer keys can equal the top-level
// transaction's, so its traces would be misattributed and are left out.
func recordDijkstraFailureTraces(
	ctx context.Context,
	results []gdijkstra.PlutusRedeemerEvaluation,
	err error,
) {
	for _, result := range results {
		if result.SubTransactionIndex == nil {
			RecordScriptTraces(ctx, result.Key, result.Logs)
		}
	}
	level, ok := errors.AsType[gdijkstra.PlutusScriptLevelFailedError](err)
	if !ok || level.SubTransactionIndex != nil {
		return
	}
	if failure, ok := errors.AsType[lcommon.PlutusScriptFailedError](level.Err); ok {
		RecordScriptTraces(
			ctx,
			lcommon.RedeemerKey{Tag: failure.Tag, Index: failure.Index},
			failure.Logs,
		)
	}
}

// dijkstraEvaluationFee is the Dijkstra minimum fee for tx, sized as txSize,
// with exUnits as its execution units. As in the Dijkstra minimum-fee rule,
// the reference scripts of the top-level transaction and of every
// sub-transaction are charged, at the protocol's tiered stride and multiplier.
func dijkstraEvaluationFee(
	tx lcommon.Transaction,
	txSize uint64,
	ls lcommon.LedgerState,
	pp *gdijkstra.DijkstraProtocolParameters,
	exUnits lcommon.ExUnits,
) (uint64, error) {
	refScriptSize, err := lcommon.ConsumedReferenceScriptSize(tx, ls)
	if err != nil {
		return 0, err
	}
	for _, subTxBody := range lcommon.SubTransactionBodiesFromTransaction(tx) {
		subTxSize, err := lcommon.ConsumedReferenceScriptSize(subTxBody, ls)
		if err != nil {
			return 0, err
		}
		refScriptSize = saturatedAddUint64(refScriptSize, subTxSize)
	}
	stride, multiplier := dijkstraRefScriptTiers(pp)
	return saturatedAddUint64(
		evaluationMinFee(txSize, &pp.ConwayProtocolParameters, exUnits),
		calculateTieredRefScriptFee(
			refScriptSize,
			refScriptCostPerByteRat(&pp.ConwayProtocolParameters),
			stride,
			multiplier,
		),
	), nil
}

// dijkstraRefScriptTiers returns the reference-script stride and multiplier
// from the protocol parameters, falling back to the fixed Conway values for
// any the parameters leave unset.
func dijkstraRefScriptTiers(
	pp *gdijkstra.DijkstraProtocolParameters,
) (uint64, *big.Rat) {
	stride := uint64(pp.RefScriptCostStride)
	if stride == 0 {
		stride = conwayRefScriptCostStride
	}
	multiplier := big.NewRat(6, 5)
	if pp.RefScriptCostMultiplier != nil {
		multiplier = pp.RefScriptCostMultiplier.ToBigRat()
	}
	return stride, multiplier
}
