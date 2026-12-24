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

package governance

import (
	"bytes"
	"cmp"
	"math/big"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
)

// bootstrapProtocolVersion is the Conway protocol major version during which
// the bootstrap governance rules apply. Bootstrap changes the DRep threshold
// and committee minimum-size behavior, but keeps the per-body SPO and CC
// requirements for each eligible action. Bootstrap waives the committee
// minimum-size requirement, but an absent committee still cannot approve a
// committee-gated action.
const bootstrapProtocolVersion = 9

// RatifyDecision holds the outcome of evaluating a proposal's tally
// against the thresholds defined in protocol parameters.
type RatifyDecision struct {
	Ratified      bool
	DRepApproved  bool
	SPOApproved   bool
	CCApproved    bool
	FailureReason string
	// DRepThreshold, SPOThreshold and CCThreshold are the ratios each
	// group's yes ratio was held to. A nil threshold means the group does
	// not gate the action: it has no threshold for the action type, or, for
	// DReps, bootstrap waives it. CCThreshold is the committee quorum
	// whenever the action needs committee approval, including when the
	// committee fails for being absent, in no confidence or undersized.
	DRepThreshold *big.Rat
	SPOThreshold  *big.Rat
	CCThreshold   *big.Rat
}

// RatifyInputs is the decoded-action-aware shape callers pass to
// ShouldRatify. GovAction carries the proposal body for action-specific
// predicates, while ParameterChange selects precise Conway or Dijkstra
// parameter-group thresholds.
type RatifyInputs struct {
	Tally                 *ProposalTally
	PParams               *conway.ConwayProtocolParameters
	ParameterChange       lcommon.ParameterChangeGovAction
	GovAction             lcommon.GovAction
	CurrentEpoch          uint64
	ActiveDRepCount       int // reserved for future min-DRep-count gate
	ActiveCCCount         int
	CommitteeAbsent       bool
	CCQuorum              *big.Rat
	MajorVersion          uint
	CommitteeNoConfidence bool
}

// ShouldRatify evaluates whether the proposal should be ratified given
// its current tally, the protocol parameters, and the active state of
// DReps and CC. Follows CIP-1694 bootstrap and post-bootstrap logic.
//
// MajorVersion is the current protocol major version. During PV9 bootstrap,
// DRep thresholds are effectively zero for eligible non-Info actions, while
// action-specific SPO and constitutional-committee requirements remain.
func ShouldRatify(in RatifyInputs) RatifyDecision {
	decision := RatifyDecision{}
	if in.Tally == nil || in.PParams == nil {
		decision.FailureReason = "missing tally or pparams"
		return decision
	}
	actionType := lcommon.GovActionType(in.Tally.ActionType)

	// Info actions are non-binding and cannot be enacted.
	if actionType == lcommon.GovActionTypeInfo {
		decision.FailureReason = "info actions cannot be ratified"
		return decision
	}

	// An action-level rule that refuses the action is applied after the
	// voter groups are, so a refused action still reports each group's
	// threshold and approval.
	var refusal string
	inBootstrap := in.MajorVersion == bootstrapProtocolVersion
	if inBootstrap {
		// Conway validation admits only InfoAction, ParameterChange, and
		// HardForkInitiation proposals during bootstrap. Keep this guard in
		// the ratification path as well so imported or otherwise malformed
		// state cannot ratify a disabled action.
		switch actionType {
		case lcommon.GovActionTypeParameterChange,
			lcommon.GovActionTypeHardForkInitiation:
			// Eligible bootstrap actions continue through the per-body
			// DRep, SPO, and CC checks below.
		case lcommon.GovActionTypeTreasuryWithdrawal,
			lcommon.GovActionTypeNoConfidence,
			lcommon.GovActionTypeUpdateCommittee,
			lcommon.GovActionTypeNewConstitution,
			lcommon.GovActionTypeInfo:
			refusal = "action is not eligible during bootstrap"
		default:
			refusal = "action is not eligible during bootstrap"
		}
	}

	if actionType == lcommon.GovActionTypeUpdateCommittee {
		updateCommittee, ok := in.GovAction.(*lcommon.UpdateCommitteeGovAction)
		switch {
		case !ok || updateCommittee == nil:
			refusal = cmp.Or(refusal, "missing update committee action")
		case !committeeTermsWithinLimit(
			updateCommittee,
			in.CurrentEpoch,
			in.PParams.CommitteeTermLimit,
		):
			refusal = cmp.Or(refusal, "committee member term exceeds limit")
		}
	}

	// DRep approval: actions with no DRep gate or a zero threshold pass
	// automatically. Otherwise requires
	// yesStake/(totalStake-abstainStake) >= threshold per CIP-1694.
	// CIP-1694 chooses UpdateCommittee thresholds from the presence of an
	// elected committee in enact state. A missing committee without an
	// enacted NoConfidence action is still absent; conversely, a committee
	// remains present when its members have all expired.
	committeePresent := !in.CommitteeAbsent
	drepThreshold := getDRepThreshold(
		actionType, in.PParams, in.ParameterChange, committeePresent,
	)
	if !inBootstrap && drepThreshold != nil {
		decision.DRepThreshold = drepThreshold
	}
	if inBootstrap || drepThreshold == nil || drepThreshold.Sign() == 0 {
		decision.DRepApproved = true
	} else {
		ratio := in.Tally.DRepYesRatio()
		decision.DRepApproved = ratio.Cmp(drepThreshold) >= 0
	}

	// SPO approval: some actions do not require SPO votes; for those,
	// threshold is nil and approval is automatic. Others require
	// yesStake/(totalStake-abstainStake) >= threshold of the pool snapshot.
	spoThreshold := getSPOThreshold(
		actionType, in.PParams, in.ParameterChange, committeePresent,
	)
	decision.SPOThreshold = spoThreshold
	if spoThreshold == nil || spoThreshold.Sign() == 0 {
		decision.SPOApproved = true
	} else {
		ratio := in.Tally.SPOYesRatio()
		decision.SPOApproved = ratio.Cmp(spoThreshold) >= 0
	}

	// CC approval: skipped entirely for NoConfidence and UpdateCommittee.
	// For other actions, require the CC to be seated (!noConfidence),
	// satisfy the minimum committee size, and meet quorum.
	if needsCCApproval(actionType) {
		decision.CCThreshold = in.CCQuorum
	}
	switch {
	case !needsCCApproval(actionType):
		decision.CCApproved = true
	case in.CommitteeNoConfidence:
		decision.CCApproved = false
		decision.FailureReason = "cc in no-confidence state"
	case in.CommitteeAbsent:
		decision.CCApproved = false
		decision.FailureReason = "committee absent"
	case !inBootstrap && in.ActiveCCCount < int(in.PParams.MinCommitteeSize): //nolint:gosec
		decision.CCApproved = false
		decision.FailureReason = "cc below minimum committee size"
	case in.CCQuorum == nil:
		decision.CCApproved = false
		decision.FailureReason = "cc quorum missing"
	case in.CCQuorum.Sign() == 0:
		decision.CCApproved = true
	default:
		ratio := in.Tally.CCYesRatio()
		decision.CCApproved = ratio.Cmp(in.CCQuorum) >= 0
	}

	decision.Ratified = decision.DRepApproved && decision.SPOApproved &&
		decision.CCApproved
	if refusal != "" {
		decision.Ratified = false
		decision.FailureReason = refusal
		return decision
	}
	if !decision.Ratified && decision.FailureReason == "" {
		decision.FailureReason = "threshold not met"
	}
	return decision
}

// committeeTermsWithinLimit implements Conway RATIFY's
// validCommitteeTerm predicate. Subtraction after the greater-than check is
// equivalent to expiry <= currentEpoch + termLimit without overflowing the
// epoch sum. An empty member map satisfies the universal predicate.
func committeeTermsWithinLimit(
	action *lcommon.UpdateCommitteeGovAction,
	currentEpoch uint64,
	termLimit uint64,
) bool {
	for _, expiry := range action.CredEpochs {
		expiryEpoch := uint64(expiry)
		if expiryEpoch > currentEpoch &&
			expiryEpoch-currentEpoch > termLimit {
			return false
		}
	}
	return true
}

// getDRepThreshold returns the DRep yes-ratio threshold for the action
// type, or nil if DReps do not vote on this action. For ParameterChange
// the threshold depends on which parameter groups the decoded action touches;
// a nil action selects the most restrictive group.
// committeePresent selects CommitteeNormal when enact state contains an
// elected committee, and CommitteeNoConfidence when it does not.
func getDRepThreshold(
	actionType lcommon.GovActionType,
	pparams *conway.ConwayProtocolParameters,
	parameterChange lcommon.ParameterChangeGovAction,
	committeePresent bool,
) *big.Rat {
	t := &pparams.DRepVotingThresholds
	switch actionType {
	case lcommon.GovActionTypeNoConfidence:
		// CIP-1694 Motion of No Confidence uses MotionNoConfidence.
		return rateToRat(t.MotionNoConfidence)
	case lcommon.GovActionTypeUpdateCommittee:
		// Per CIP-1694, threshold selection depends on whether enact
		// state contains an elected committee, not on the previous
		// committee-purpose action's type.
		if !committeePresent {
			return rateToRat(t.CommitteeNoConfidence)
		}
		return rateToRat(t.CommitteeNormal)
	case lcommon.GovActionTypeNewConstitution:
		return rateToRat(t.UpdateToConstitution)
	case lcommon.GovActionTypeHardForkInitiation:
		return rateToRat(t.HardForkInitiation)
	case lcommon.GovActionTypeTreasuryWithdrawal:
		return rateToRat(t.TreasuryWithdrawal)
	case lcommon.GovActionTypeParameterChange:
		return mostRestrictiveDRepParamThreshold(t, parameterChange)
	case lcommon.GovActionTypeInfo:
		return nil
	default:
		// Fail-closed: unknown/future action types require an
		// unachievable 1/1 yes ratio so they cannot silently ratify
		// without an explicit case being added here.
		return big.NewRat(1, 1)
	}
}

// getSPOThreshold returns the SPO yes-ratio threshold for the action
// type. SPOs vote on a limited subset of actions; nil means SPOs do
// not vote and approval is automatic. For ParameterChange, the SPO
// threshold only applies when the decoded action touches the security
// parameter group; callers without the decoded action receive nil.
// committeePresent selects CommitteeNormal when enact state contains an
// elected committee, and CommitteeNoConfidence when it does not.
func getSPOThreshold(
	actionType lcommon.GovActionType,
	pparams *conway.ConwayProtocolParameters,
	parameterChange lcommon.ParameterChangeGovAction,
	committeePresent bool,
) *big.Rat {
	t := &pparams.PoolVotingThresholds
	switch actionType {
	case lcommon.GovActionTypeNoConfidence:
		// CIP-1694 Motion of No Confidence uses MotionNoConfidence
		// for SPOs as well.
		return rateToRat(t.MotionNoConfidence)
	case lcommon.GovActionTypeUpdateCommittee:
		// Per CIP-1694, threshold selection depends on whether enact
		// state contains an elected committee, not on the previous
		// committee-purpose action's type.
		if !committeePresent {
			return rateToRat(t.CommitteeNoConfidence)
		}
		return rateToRat(t.CommitteeNormal)
	case lcommon.GovActionTypeHardForkInitiation:
		return rateToRat(t.HardForkInitiation)
	case lcommon.GovActionTypeParameterChange:
		if parameterChange == nil ||
			len(parameterChange.SecurityGroupFields()) == 0 {
			return nil
		}
		return rateToRat(t.PpSecurityGroup)
	case lcommon.GovActionTypeNewConstitution,
		lcommon.GovActionTypeTreasuryWithdrawal,
		lcommon.GovActionTypeInfo:
		return nil
	default:
		// Fail-closed: unknown/future action types require an
		// unachievable 1/1 yes ratio so they cannot silently ratify
		// without an explicit case being added here.
		return big.NewRat(1, 1)
	}
}

// needsCCApproval returns true if the action type requires
// constitutional committee approval.
func needsCCApproval(actionType lcommon.GovActionType) bool {
	switch actionType {
	case lcommon.GovActionTypeNewConstitution,
		lcommon.GovActionTypeHardForkInitiation,
		lcommon.GovActionTypeParameterChange,
		lcommon.GovActionTypeTreasuryWithdrawal:
		return true
	case lcommon.GovActionTypeNoConfidence,
		lcommon.GovActionTypeUpdateCommittee,
		lcommon.GovActionTypeInfo:
		return false
	default:
		// Fail-closed: require CC approval for unknown/future action
		// types so they cannot silently bypass the committee gate.
		return true
	}
}

// mostRestrictiveDRepParamThreshold selects the maximum DRep threshold
// across all parameter groups touched by the update. If the update is
// nil the caller can't tell which groups are touched, so we return the
// maximum across all four groups — the most conservative choice, which
// matches the documented intent ("most restrictive").
func mostRestrictiveDRepParamThreshold(
	t *conway.DRepVotingThresholds,
	parameterChange lcommon.ParameterChangeGovAction,
) *big.Rat {
	var best *big.Rat
	consider := func(r cbor.Rat) {
		candidate := rateToRat(r)
		if best == nil || candidate.Cmp(best) > 0 {
			best = candidate
		}
	}
	groups := parameterChangeDRepGroups(parameterChange)
	if groups == allDRepParameterGroups {
		consider(t.PpNetworkGroup)
		consider(t.PpEconomicGroup)
		consider(t.PpTechnicalGroup)
		consider(t.PpGovGroup)
		return best
	}
	if groups&drepParameterGroupNetwork != 0 {
		consider(t.PpNetworkGroup)
	}
	if groups&drepParameterGroupEconomic != 0 {
		consider(t.PpEconomicGroup)
	}
	if groups&drepParameterGroupTechnical != 0 {
		consider(t.PpTechnicalGroup)
	}
	if groups&drepParameterGroupGovernance != 0 {
		consider(t.PpGovGroup)
	}
	if best == nil {
		// Parameter change touches no known group; require gov
		// threshold as a safe default.
		return rateToRat(t.PpGovGroup)
	}
	return best
}

type drepParameterGroups uint8

const (
	drepParameterGroupNetwork drepParameterGroups = 1 << iota
	drepParameterGroupEconomic
	drepParameterGroupTechnical
	drepParameterGroupGovernance
	allDRepParameterGroups = drepParameterGroupNetwork |
		drepParameterGroupEconomic |
		drepParameterGroupTechnical |
		drepParameterGroupGovernance
)

// parameterChangeDRepGroups classifies the fields touched by a concrete
// Conway or Dijkstra parameter-change action. Dijkstra keys 34-37, 40-54 are
// NetworkGroup parameters, keys 39 and 55-56 are EconomicGroup, and key 38 is
// TechnicalGroup. SecurityGroupFields supplies the independent SPO threshold
// classification.
func parameterChangeDRepGroups(
	action lcommon.ParameterChangeGovAction,
) drepParameterGroups {
	if action == nil {
		return allDRepParameterGroups
	}
	var update *conway.ConwayProtocolParameterUpdate
	groups := drepParameterGroups(0)
	switch a := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		if a == nil {
			return allDRepParameterGroups
		}
		update = &a.ParamUpdate
	case *gdijkstra.DijkstraParameterChangeGovAction:
		if a == nil {
			return allDRepParameterGroups
		}
		update = ConwayFieldsFromDijkstraUpdate(&a.ParamUpdate)
		if a.ParamUpdate.MaxRefScriptSizePerBlock != nil ||
			a.ParamUpdate.MaxRefScriptSizePerTx != nil ||
			a.ParamUpdate.RefScriptCostStride != nil ||
			a.ParamUpdate.RefScriptCostMultiplier != nil ||
			a.ParamUpdate.LeiosAnnouncementPeriodLength != nil ||
			a.ParamUpdate.LeiosVotePeriodLength != nil ||
			a.ParamUpdate.LeiosDiffusionPeriodLength != nil ||
			a.ParamUpdate.LeiosCommitteeSize != nil ||
			a.ParamUpdate.LeiosQuorumStakeThreshold != nil ||
			a.ParamUpdate.MaxEndorserBlockReferencesSize != nil ||
			a.ParamUpdate.MaxEndorserBlockTxsSize != nil ||
			a.ParamUpdate.MaxEndorserBlockExUnits != nil ||
			a.ParamUpdate.MaxRefScriptSizePerEndorserBlock != nil ||
			a.ParamUpdate.PerasMinCandidateBlockAge != nil ||
			a.ParamUpdate.PerasHealingFactor != nil ||
			a.ParamUpdate.PerasCertBoost != nil ||
			a.ParamUpdate.PerasTargetCommitteeSize != nil ||
			a.ParamUpdate.PerasBootstrapRoundSet ||
			a.ParamUpdate.PerasBootstrapRound != nil ||
			a.ParamUpdate.PerasQuorumThresholdSafetyMargin != nil {
			groups |= drepParameterGroupNetwork
		}
		if a.ParamUpdate.MaxPledgeLeverageSet ||
			a.ParamUpdate.MaxPledgeLeverage != nil {
			groups |= drepParameterGroupTechnical
		}
		if a.ParamUpdate.MinPoolMargin != nil ||
			a.ParamUpdate.RefInputsCostPerMultiAssetByte != nil ||
			a.ParamUpdate.RefInputsCostPerDatumByte != nil {
			groups |= drepParameterGroupEconomic
		}
	default:
		return allDRepParameterGroups
	}
	if touchesNetworkGroup(update) {
		groups |= drepParameterGroupNetwork
	}
	if touchesEconomicGroup(update) {
		groups |= drepParameterGroupEconomic
	}
	if touchesTechnicalGroup(update) {
		groups |= drepParameterGroupTechnical
	}
	if touchesGovGroup(update) {
		groups |= drepParameterGroupGovernance
	}
	return groups
}

// ConwayFieldsFromDijkstraUpdate returns the parameters of a Dijkstra update
// that Conway also defines. Dijkstra keeps their keys and types, so the
// result is a Conway update; the parameters only Dijkstra defines are dropped.
func ConwayFieldsFromDijkstraUpdate(
	update *gdijkstra.DijkstraProtocolParameterUpdate,
) *conway.ConwayProtocolParameterUpdate {
	return &conway.ConwayProtocolParameterUpdate{
		MinFeeA:                    update.MinFeeA,
		MinFeeB:                    update.MinFeeB,
		MaxBlockBodySize:           update.MaxBlockBodySize,
		MaxTxSize:                  update.MaxTxSize,
		MaxBlockHeaderSize:         update.MaxBlockHeaderSize,
		KeyDeposit:                 update.KeyDeposit,
		PoolDeposit:                update.PoolDeposit,
		MaxEpoch:                   update.MaxEpoch,
		NOpt:                       update.NOpt,
		A0:                         update.A0,
		Rho:                        update.Rho,
		Tau:                        update.Tau,
		ProtocolVersion:            update.ProtocolVersion,
		MinPoolCost:                update.MinPoolCost,
		AdaPerUtxoByte:             update.AdaPerUtxoByte,
		CostModels:                 update.CostModels,
		ExecutionCosts:             update.ExecutionCosts,
		MaxTxExUnits:               update.MaxTxExUnits,
		MaxBlockExUnits:            update.MaxBlockExUnits,
		MaxValueSize:               update.MaxValueSize,
		CollateralPercentage:       update.CollateralPercentage,
		MaxCollateralInputs:        update.MaxCollateralInputs,
		PoolVotingThresholds:       update.PoolVotingThresholds,
		DRepVotingThresholds:       update.DRepVotingThresholds,
		MinCommitteeSize:           update.MinCommitteeSize,
		CommitteeTermLimit:         update.CommitteeTermLimit,
		GovActionValidityPeriod:    update.GovActionValidityPeriod,
		GovActionDeposit:           update.GovActionDeposit,
		DRepDeposit:                update.DRepDeposit,
		DRepInactivityPeriod:       update.DRepInactivityPeriod,
		MinFeeRefScriptCostPerByte: update.MinFeeRefScriptCostPerByte,
	}
}

// touchesNetworkGroup covers max block body/tx/header size, max value
// size, ex-unit limits, and max collateral inputs. Collateral percentage
// belongs to the technical group and is handled in touchesTechnicalGroup.
func touchesNetworkGroup(u *conway.ConwayProtocolParameterUpdate) bool {
	return u.MaxBlockBodySize != nil ||
		u.MaxTxSize != nil ||
		u.MaxBlockHeaderSize != nil ||
		u.MaxValueSize != nil ||
		u.MaxTxExUnits != nil ||
		u.MaxBlockExUnits != nil ||
		u.MaxCollateralInputs != nil
}

// touchesEconomicGroup covers fees, deposits, minting, rewards,
// min pool cost, monetary policy.
func touchesEconomicGroup(u *conway.ConwayProtocolParameterUpdate) bool {
	return u.MinFeeA != nil ||
		u.MinFeeB != nil ||
		u.KeyDeposit != nil ||
		u.PoolDeposit != nil ||
		u.Rho != nil ||
		u.Tau != nil ||
		u.MinPoolCost != nil ||
		u.AdaPerUtxoByte != nil ||
		u.ExecutionCosts != nil ||
		u.MinFeeRefScriptCostPerByte != nil
}

// touchesTechnicalGroup covers technical parameters: nopt, a0, max epoch,
// collateral percentage, cost models, protocol version minor.
func touchesTechnicalGroup(u *conway.ConwayProtocolParameterUpdate) bool {
	return u.NOpt != nil ||
		u.A0 != nil ||
		u.MaxEpoch != nil ||
		u.CollateralPercentage != nil ||
		u.CostModels != nil
}

// touchesGovGroup covers governance-era parameters: voting thresholds,
// deposits, lifetimes, committee sizes.
func touchesGovGroup(u *conway.ConwayProtocolParameterUpdate) bool {
	return u.PoolVotingThresholds != nil ||
		u.DRepVotingThresholds != nil ||
		u.MinCommitteeSize != nil ||
		u.CommitteeTermLimit != nil ||
		u.GovActionValidityPeriod != nil ||
		u.GovActionDeposit != nil ||
		u.DRepDeposit != nil ||
		u.DRepInactivityPeriod != nil
}

// rateToRat converts the zero-value of cbor.Rat (Rat == nil) into a
// zero *big.Rat. A non-nil Rat is returned directly.
func rateToRat(r cbor.Rat) *big.Rat {
	if r.Rat == nil {
		return new(big.Rat)
	}
	return r.Rat
}

// validateParentChain verifies that the proposal's parent action ID
// matches the current root for its action type. Actions with no parent
// chain (Info, TreasuryWithdrawal) always pass. Returns true if the
// proposal is eligible for ratification based on its parent chain.
func validateParentChain(
	proposal *models.GovernanceProposal,
	currentRoot *models.GovernanceProposal,
) bool {
	actionType := lcommon.GovActionType(proposal.ActionType)
	switch actionType {
	case lcommon.GovActionTypeInfo,
		lcommon.GovActionTypeTreasuryWithdrawal:
		return true
	case lcommon.GovActionTypeParameterChange,
		lcommon.GovActionTypeHardForkInitiation,
		lcommon.GovActionTypeNoConfidence,
		lcommon.GovActionTypeUpdateCommittee,
		lcommon.GovActionTypeNewConstitution:
		// These action types chain through the purpose root; fall
		// through to the root-matching logic below.
	default:
		return false
	}

	// No current root: the proposal must also have no parent.
	if currentRoot == nil {
		return proposal.ParentTxHash == nil &&
			proposal.ParentActionIdx == nil
	}
	// Current root exists: proposal must reference it exactly.
	if proposal.ParentTxHash == nil || proposal.ParentActionIdx == nil {
		return false
	}
	if !bytes.Equal(proposal.ParentTxHash, currentRoot.TxHash) {
		return false
	}
	return *proposal.ParentActionIdx == currentRoot.ActionIndex
}
