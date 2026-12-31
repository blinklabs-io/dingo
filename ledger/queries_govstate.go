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

package ledger

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// enactStateTreasury is the treasury the ratify state's enact state carries.
// The reference node reports zero there, not the live treasury, because the
// field is the starting balance of a ratification pass, which only treasury
// withdrawals enacted in that pass change.
const enactStateTreasury uint64 = 0

// queryShelleyGovState answers GetGovState with the governance state of the
// era at the query point. Before Conway that is the Shelley governance state
// (queryClassicGovState). From Conway on it is the Conway governance state:
// the proposals with their votes, the committee,
// constitution, roots and protocol parameters, the parameters the next
// boundary adopts, and the DRep pulser the boundary that opened the epoch
// started, completed. The pulser's snapshot holds the proposals and votes as
// the epoch began, the DRep distribution and DRep registrations of the
// boundary and the pool distribution with the pending proposal deposits; its
// ratify state is the outcome Dingo decides at that boundary.
func (ls *LedgerState) queryShelleyGovState(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	at, err := ls.stateQueryPoint(txn, at)
	if err != nil {
		return nil, err
	}
	// Before Conway the governance state is the Shelley one, which holds no
	// committee, constitution or DRep state.
	era, err := ls.queryLedgerEra(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	if isClassicGovStateEra(era.Id) {
		return ls.queryClassicGovState(ctx, at, txn, era.Id)
	}
	epoch, snapshot, err := ls.epochBoundarySnapshot(txn, at, "GetGovState")
	if err != nil {
		return nil, err
	}
	roots, err := ls.govStateRoots(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	committee, err := ls.govStateCommittee(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	committeeRaw, err := olocalstatequery.EncodeCommittee(committee)
	if err != nil {
		return nil, fmt.Errorf("encode committee: %w", err)
	}
	constitution, err := ls.govStateConstitution(txn, at)
	if err != nil {
		return nil, err
	}
	currentPParams, prevPParams, err := ls.govStatePParams(
		ctx, at, txn, epoch,
	)
	if err != nil {
		return nil, err
	}
	proposals, err := ls.govActionStatesAt(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	var outcome *ratifyOutcome
	if len(snapshot.ImportedRatifyState) == 0 ||
		len(snapshot.FuturePParams) == 0 {
		outcome, err = ls.epochRatifyOutcome(ctx, at, txn, epoch, snapshot)
		if err != nil {
			return nil, err
		}
	}
	future, err := ls.govStateFuturePParams(ctx, txn, at, epoch, snapshot, outcome)
	if err != nil {
		return nil, err
	}
	pulsing, err := ls.govStatePulsingState(
		ctx, txn, at, epoch, snapshot, outcome,
	)
	if err != nil {
		return nil, err
	}
	return []any{olocalstatequery.GovStateResult{
		ProposalRoots:    roots,
		Proposals:        proposals,
		Committee:        committeeRaw,
		Constitution:     constitution,
		CurrentPParams:   currentPParams,
		PrevPParams:      prevPParams,
		FuturePParams:    future,
		DRepPulsingState: pulsing,
	}}, nil
}

// govActionStatesAt returns the Conway proposals set at the query point,
// each with its votes there.
func (ls *LedgerState) govActionStatesAt(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) ([]olocalstatequery.GovActionState, error) {
	proposals, err := ls.proposalSetAt(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	out := make([]olocalstatequery.GovActionState, 0, len(proposals))
	for _, proposal := range proposals {
		if proposal == nil {
			continue
		}
		id, err := lcommon.NewGovActionId(proposal.TxHash, proposal.ActionIndex)
		if err != nil {
			return nil, err
		}
		var votes []*models.GovernanceVote
		if at.pinned() {
			votes, err = ls.ledgerDB().GetGovernanceVotesAtSlot(
				ctx, proposal.ID, at.Slot, txn,
			)
			err = historicalAsOf(err, "the governance votes", at.Slot)
		} else {
			votes, err = ls.ledgerDB().GetGovernanceVotes(ctx, proposal.ID, txn)
		}
		if err != nil {
			return nil, err
		}
		state, err := governanceProposalState(proposal, id, votes)
		if err != nil {
			return nil, err
		}
		out = append(out, state)
	}
	return out, nil
}

// proposalSetAt returns the Conway proposals set at the query point.
func (ls *LedgerState) proposalSetAt(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) ([]*models.GovernanceProposal, error) {
	if at.pinned() {
		proposals, err := ls.ledgerDB().GetGovernanceProposalSetAtSlot(
			ctx, at.Slot, txn,
		)
		if err != nil {
			return nil, historicalAsOf(
				fmt.Errorf("get governance proposal set: %w", err),
				"the governance proposals", at.Slot,
			)
		}
		return proposals, nil
	}
	proposals, err := ls.ledgerDB().GetGovernanceProposalSet(ctx, txn)
	if err != nil {
		return nil, fmt.Errorf("get governance proposal set: %w", err)
	}
	return proposals, nil
}

// govStateFuturePParams encodes the ledger's FuturePParams. The boundary sets
// it to a potential update, the parameters of the enact state the epoch's
// ratification outcome leaves when they changed. Once the query point passes
// the slot two stability windows before the next epoch, the tick makes the
// prediction definite: a potential update of nothing becomes no update and
// one of parameters a definite update.
func (ls *LedgerState) govStateFuturePParams(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
	outcome *ratifyOutcome,
) (cbor.RawMessage, error) {
	var predicted cbor.RawMessage
	if len(snapshot.FuturePParams) > 0 {
		reply, err := importedFuturePParams(snapshot.FuturePParams)
		if err != nil {
			return nil, err
		}
		if maybe, ok := reply.([]any)[0].([]any); ok && len(maybe) == 1 {
			predicted, _ = maybe[0].(cbor.RawMessage)
		} else if raw, ok := reply.([]any)[0].(cbor.RawMessage); ok {
			var items []cbor.RawMessage
			if _, err := cbor.Decode(raw, &items); err != nil {
				return nil, fmt.Errorf("decode imported future parameters: %w", err)
			}
			if len(items) == 1 {
				predicted = items[0]
			}
		}
	} else if outcome != nil {
		pparams, ok, err := outcome.futurePParams()
		if err != nil {
			return nil, err
		}
		if ok {
			predicted = pparams
		}
	}
	return ls.govStateFuturePParamsReply(ctx, txn, at, epoch, predicted)
}

// govStateFuturePParamsReply encodes the reference's FuturePParams for the
// parameters the next boundary is predicted to adopt, nil when none: [0] when
// there is no update, [1, pp] when an update is definite, [2, [] | [pp]] when
// it is only potential. An update is definite from two stability windows
// before the next epoch, the slot of no return, but never at the epoch's first
// block: the reference's tick solidifies the prediction before the epoch
// boundary resets it to potential, so only a later block's tick makes it
// definite.
func (ls *LedgerState) govStateFuturePParamsReply(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
	epoch models.Epoch,
	predicted cbor.RawMessage,
) (cbor.RawMessage, error) {
	var cfg *cardano.CardanoNodeConfig
	if cfg = ls.config.CardanoNodeConfig; cfg == nil {
		return nil, queryNotAnswered("GetGovState", missingStabilityWindow)
	}
	window, err := ShelleyStabilityWindow(cfg.ShelleyGenesis())
	if err != nil {
		return nil, queryNotAnswered("GetGovState", missingStabilityWindow)
	}
	slot := at.Slot
	if !at.pinned() {
		tip, err := ls.ledgerDB().GetTip(txn)
		if err != nil {
			return nil, fmt.Errorf("get chain tip: %w", err)
		}
		slot = tip.Point.Slot
	}
	nextEpochStart := epoch.StartSlot + uint64(epoch.LengthInSlots)
	definite := slot+2*window >= nextEpochStart
	if definite && slot >= epoch.StartSlot {
		prev, err := ls.blockBeforeSlotInView(ctx, txn, slot)
		switch {
		case errors.Is(err, models.ErrBlockNotFound):
		case err != nil:
			return nil, fmt.Errorf("get block before query point: %w", err)
		case prev.Slot < epoch.StartSlot:
			definite = false
		}
	}
	if definite {
		if predicted == nil {
			return cbor.Encode([]any{uint64(0)})
		}
		return cbor.Encode([]any{uint64(1), predicted})
	}
	maybe := []any{}
	if predicted != nil {
		maybe = []any{predicted}
	}
	return cbor.Encode([]any{uint64(2), maybe})
}

// blockBeforeSlotInView returns the last block before slot as txn sees it.
// A held query view's answer must not move with a later rollback, so the
// lookup reads txn rather than the live primary chain whenever there is one.
func (ls *LedgerState) blockBeforeSlotInView(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
) (models.Block, error) {
	if dbadapter.Unwrap(txn) != nil {
		return lookupBlockBeforeSlot(ctx, ls.db, txn, slot)
	}
	return ls.canonicalBlockBeforeSlot(ctx, nil, slot)
}

// govStateBoundarySlot returns the last slot before the epoch began, the point
// at which the reference node's pulser captures its inputs.
func govStateBoundarySlot(epoch models.Epoch) uint64 {
	if epoch.StartSlot == 0 {
		return 0
	}
	return epoch.StartSlot - 1
}

// govStateRoots returns the latest action of each purpose enacted by the
// query point.
func (ls *LedgerState) govStateRoots(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) (olocalstatequery.PrevGovActionIds, error) {
	var roots olocalstatequery.PrevGovActionIds
	lastEnacted := func(types []uint8) (*models.GovernanceProposal, error) {
		return ls.ledgerDB().GetLastEnactedGovernanceProposal(ctx, types, txn)
	}
	if at.pinned() {
		all, err := ls.proposalsAt(txn, at)
		if err != nil {
			return roots, err
		}
		lastEnacted = func(types []uint8) (*models.GovernanceProposal, error) {
			return lastEnactedProposal(all, types), nil
		}
	}
	purposes := []struct {
		actionType uint8
		root       **lcommon.GovActionId
	}{
		{uint8(lcommon.GovActionTypeParameterChange), &roots.ParameterChange},
		{uint8(lcommon.GovActionTypeHardForkInitiation), &roots.HardFork},
		{uint8(lcommon.GovActionTypeUpdateCommittee), &roots.Committee},
		{uint8(lcommon.GovActionTypeNewConstitution), &roots.Constitution},
	}
	for _, purpose := range purposes {
		proposal, err := lastEnacted(
			governancePurposeActionTypes(purpose.actionType),
		)
		if err != nil {
			return roots, fmt.Errorf("get enacted governance root: %w", err)
		}
		if proposal == nil {
			continue
		}
		id, err := lcommon.NewGovActionId(
			proposal.TxHash,
			proposal.ActionIndex,
		)
		if err != nil {
			return roots, fmt.Errorf("enacted governance root id: %w", err)
		}
		*purpose.root = &id
	}
	return roots, nil
}

// govStateCommittee returns the committee seated at the query point, or nil
// when none is seated or the committee has been dissolved by a NoConfidence
// action, which leaves no active members. The quorum is the enacted one, else
// the Conway genesis threshold the genesis committee was seated with.
func (ls *LedgerState) govStateCommittee(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) (*olocalstatequery.Committee, error) {
	var members []*models.CommitteeMember
	// The pinned point's enacted quorum, if any; the live one is read
	// through the LedgerDB.
	var enacted *big.Rat
	db := ls.ledgerDB()
	if at.pinned() {
		st, err := ls.committeeStateAt(txn, at)
		if err != nil {
			return nil, err
		}
		members = pointersTo(st.SeatedMembers())
		enacted = st.LatestQuorum()
		db = nil
	} else {
		var err error
		members, err = db.GetCommitteeMembers(ctx, txn)
		if err != nil {
			return nil, fmt.Errorf("get committee members: %w", err)
		}
	}
	if len(members) == 0 {
		return nil, nil
	}
	var genesis *conway.ConwayGenesis
	if cfg := ls.config.CardanoNodeConfig; cfg != nil {
		genesis = cfg.ConwayGenesis()
	}
	quorum := enacted
	if quorum != nil {
		quorum = new(big.Rat).Set(quorum)
	} else {
		var err error
		quorum, err = governance.EffectiveCommitteeQuorum(
			ctx, db, txn, genesis,
		)
		if err != nil {
			return nil, fmt.Errorf("get committee quorum: %w", err)
		}
	}
	committee := &olocalstatequery.Committee{
		Members: make(
			map[olocalstatequery.StakeCredential]uint64,
			len(members),
		),
		Threshold: cbor.Rat{Rat: quorum},
	}
	for _, member := range members {
		hash, err := lcommon.NewBlake2b224Checked(member.ColdCredHash)
		if err != nil {
			return nil, fmt.Errorf("committee member credential: %w", err)
		}
		committee.Members[olocalstatequery.StakeCredential{
			Tag:   uint64(member.ColdCredentialTag),
			Bytes: hash,
		}] = member.ExpiresEpoch
	}
	return committee, nil
}

// govStateConstitution returns the constitution in force at the query point.
func (ls *LedgerState) govStateConstitution(
	txn ledgerdb.Txn,
	at QueryPoint,
) (olocalstatequery.ConstitutionResult, error) {
	var constitution *models.Constitution
	if at.pinned() {
		st, err := ls.committeeStateAt(txn, at)
		if err != nil {
			return olocalstatequery.ConstitutionResult{}, err
		}
		constitution = st.CurrentConstitution()
	} else {
		var err error
		constitution, err = ls.ledgerDB().GetConstitution(txn)
		if err != nil {
			return olocalstatequery.ConstitutionResult{},
				fmt.Errorf("get constitution: %w", err)
		}
	}
	if constitution == nil {
		return olocalstatequery.ConstitutionResult{},
			errors.New("get constitution: none is recorded")
	}
	dataHash, err := lcommon.NewBlake2b256Checked(constitution.AnchorHash)
	if err != nil {
		return olocalstatequery.ConstitutionResult{},
			fmt.Errorf("constitution anchor: %w", err)
	}
	return olocalstatequery.ConstitutionResult{
		Anchor: lcommon.GovAnchor{
			Url:      constitution.AnchorURL,
			DataHash: dataHash,
		},
		ScriptHash: constitution.PolicyHash,
	}, nil
}

// govStateEpoch returns the epoch the query answers for: the epoch at the tip
// of the read transaction, which for a view acquired before a boundary is the
// epoch it froze rather than the live one.
func (ls *LedgerState) govStateEpoch(
	txn ledgerdb.Txn,
	at QueryPoint,
) (models.Epoch, error) {
	row, err := ls.snapshotEpoch(txn, at)
	if err != nil {
		return models.Epoch{}, err
	}
	if row != nil {
		return *row, nil
	}
	return ls.loadConsensusSnapshot().currentEpoch, nil
}

// govStatePParams returns the protocol parameters in effect and those of the
// epoch before the one the query answers for. When the earlier epoch has no
// stored row the parameters did not change, so the current ones stand in for
// them. An earlier epoch in another era is converted to the current era's
// representation, as the era transition does.
func (ls *LedgerState) govStatePParams(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	epoch models.Epoch,
) (cbor.RawMessage, cbor.RawMessage, error) {
	reply, err := ls.queryShelleyCurrentProtocolParams(ctx, at, txn)
	if err != nil {
		return nil, nil, err
	}
	current, err := encodeWrappedReply(reply)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"encode current protocol parameters: %w",
			err,
		)
	}
	if epoch.EpochId == 0 {
		return current, current, nil
	}
	prevEpoch := epoch.EpochId - 1
	prevReply, err := ls.historicalProtocolParameters(
		ctx,
		ls.loadConsensusSnapshot(), prevEpoch, at, txn,
	)
	if err != nil {
		if errors.Is(err, errPParamsRowMissing) ||
			errors.Is(err, ErrHistoricalStateUnavailable) {
			return current, current, nil
		}
		return nil, nil, err
	}
	wrapped, ok := prevReply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, nil, fmt.Errorf(
			"previous protocol parameters reply has shape %T", prevReply,
		)
	}
	prevParams, ok := wrapped[0].(lcommon.ProtocolParameters)
	if !ok {
		return nil, nil, fmt.Errorf(
			"previous protocol parameters hold %T", wrapped[0],
		)
	}
	prevRow, err := ls.ledgerDB().GetEpoch(prevEpoch, txn)
	if err != nil {
		return nil, nil, fmt.Errorf("get epoch %d: %w", prevEpoch, err)
	}
	if prevRow != nil && prevRow.EraId != epoch.EraId {
		era := eras.GetEraById(epoch.EraId)
		if era != nil && era.HardForkFunc != nil {
			prevParams, err = era.HardForkFunc(
				ls.config.CardanoNodeConfig, prevParams,
			)
			if err != nil {
				return nil, nil, fmt.Errorf(
					"convert previous protocol parameters: %w", err,
				)
			}
		}
	}
	prev, err := cbor.Encode(prevParams)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"encode previous protocol parameters: %w",
			err,
		)
	}
	return current, prev, nil
}

// encodeWrappedReply encodes the single value inside a one-element reply
// slice.
func encodeWrappedReply(reply any) (cbor.RawMessage, error) {
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("reply has shape %T", reply)
	}
	return cbor.Encode(wrapped[0])
}

// govStatePulsingState encodes the DRep pulsing state as the ledger's
// completed pulser: the epoch-start snapshot followed by the ratify state.
func (ls *LedgerState) govStatePulsingState(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
	outcome *ratifyOutcome,
) (cbor.RawMessage, error) {
	proposals, err := ls.boundaryProposals(ctx, epoch.StartSlot, txn)
	if err != nil {
		return nil, err
	}
	votes, err := ls.boundaryVotes(
		ctx, proposals, epoch.StartSlot, txn,
		func() (*models.GovernanceBoundarySnapshot, error) {
			return snapshot, nil
		},
	)
	if err != nil {
		return nil, err
	}
	states := make([][]byte, 0, len(proposals))
	for _, proposal := range proposals {
		id, err := lcommon.NewGovActionId(proposal.TxHash, proposal.ActionIndex)
		if err != nil {
			return nil, err
		}
		state, err := governanceProposalState(
			proposal, id, votes[govKey(proposal.TxHash, proposal.ActionIndex)],
		)
		if err != nil {
			return nil, err
		}
		enc, err := state.MarshalCBOR()
		if err != nil {
			return nil, fmt.Errorf("encode proposal: %w", err)
		}
		states = append(states, enc)
	}
	drepDistr, err := govStateDRepDistribution(snapshot)
	if err != nil {
		return nil, err
	}
	drepState, err := ls.boundaryDRepState(
		ctx, txn, at, epoch, snapshot, len(proposals) > 0,
	)
	if err != nil {
		return nil, err
	}
	pools, err := ls.pulserPoolDistribution(
		ctx, "GetGovState", epoch, snapshot, txn,
	)
	if err != nil {
		return nil, err
	}
	keys := slices.Collect(maps.Keys(pools))
	poolDistr, err := encodePoolCoinMap(pools, keys)
	if err != nil {
		return nil, err
	}
	pulserSnapshot := append([]byte{0x84}, encodeLedgerList(states)...)
	pulserSnapshot = append(pulserSnapshot, drepDistr...)
	pulserSnapshot = append(pulserSnapshot, drepState...)
	pulserSnapshot = append(pulserSnapshot, poolDistr...)
	var ratifyState cbor.RawMessage
	if len(snapshot.ImportedRatifyState) > 0 {
		ratifyState = cbor.RawMessage(snapshot.ImportedRatifyState)
	} else {
		if outcome == nil {
			return nil, errors.New("no ratification outcome for the epoch")
		}
		if ratifyState, err = outcome.ratifyState(); err != nil {
			return nil, err
		}
	}
	pulsing := append([]byte{0x82}, pulserSnapshot...)
	return append(pulsing, ratifyState...), nil
}

// boundaryDRepState encodes the DRep registrations the pulser captured at the
// boundary, the ledger's vsDReps. Their expiry is the stored one, read before
// the boundary's dormancy extension, less the dormancy streak at that point:
// the stored expiries count the streak, while the ledger adds it to its
// registrations only when a proposal ends it. The boundary records the
// streak; for one that did not, a proposal pending at the boundary had ended
// any streak, and otherwise the streak is the count now less the boundary's
// extension unless a proposal submitted since reset it, the count and the
// proposals being read at the query point. An imported boundary carries the
// pulser's registrations, which answer as they are.
func (ls *LedgerState) boundaryDRepState(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
	pending bool,
) (cbor.RawMessage, error) {
	if len(snapshot.ImportedDRepState) > 0 {
		return cbor.RawMessage(snapshot.ImportedDRepState), nil
	}
	if len(snapshot.DRepState) > 0 {
		return cbor.RawMessage(snapshot.DRepState), nil
	}
	reply, err := ls.queryShelleyDRepStateAt(
		ctx, nil, govStateBoundarySlot(epoch), txn,
	)
	if err != nil {
		return nil, err
	}
	states, err := drepStateFromReply(reply)
	if err != nil {
		return nil, err
	}
	var dormant uint64
	switch {
	case snapshot.DormantDRepEpochs != nil:
		dormant = *snapshot.DormantDRepEpochs
	case pending || epoch.StartSlot == 0:
	default:
		live, err := ls.proposalSetAt(ctx, txn, at)
		if err != nil {
			return nil, err
		}
		if len(live) > 0 {
			return nil, queryNotAnswered("GetGovState", missingDormantEpochs)
		}
		count, err := ls.dormantDRepEpochsAt(ctx, txn, at)
		if err != nil {
			return nil, err
		}
		if count > 0 {
			dormant = count - 1
		}
	}
	enc, ok, err := encodePulserDRepState(states, dormant)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, queryNotAnswered("GetGovState", missingDormantEpochs)
	}
	return enc, nil
}

// encodePulserDRepState encodes the DRep registrations states, read before a
// boundary's dormancy extension, as the pulser holds them: each expiry less
// the dormancy streak at that point. ok is false when an expiry is below the
// streak, which the stored expiries cannot hold if they count it.
func encodePulserDRepState(
	states olocalstatequery.DRepStateResult,
	dormant uint64,
) (cbor.RawMessage, bool, error) {
	adjusted := make(olocalstatequery.DRepStateResult, len(states))
	for cred, state := range states {
		if state.Expiry != 0 {
			if state.Expiry < dormant {
				return nil, false, nil
			}
			state.Expiry -= dormant
		}
		adjusted[cred] = state
	}
	enc, err := encodeDRepStateMap(adjusted)
	if err != nil {
		return nil, false, err
	}
	return enc, true, nil
}

// encodeEnactState encodes the enact state a completed ratification pass
// leaves: the given committee, constitution, protocol parameters, encoded
// withdrawals and roots, with a zero treasury.
func encodeEnactState(
	committeeRaw cbor.RawMessage,
	constitution olocalstatequery.ConstitutionResult,
	currentPParams cbor.RawMessage,
	prevPParams cbor.RawMessage,
	withdrawals cbor.RawMessage,
	roots olocalstatequery.PrevGovActionIds,
) (cbor.RawMessage, error) {
	rootsRaw, err := roots.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode governance roots: %w", err)
	}
	constitutionRaw, err := encodeConstitution(constitution)
	if err != nil {
		return nil, err
	}
	enactState, err := cbor.Encode([]any{
		committeeRaw,
		constitutionRaw,
		currentPParams,
		prevPParams,
		enactStateTreasury,
		withdrawals,
		cbor.RawMessage(rootsRaw),
	})
	if err != nil {
		return nil, fmt.Errorf("encode enact state: %w", err)
	}
	return enactState, nil
}

// encodeConstitution encodes a constitution as the ledger does: the anchor and
// the guardrails script as a null or a hash.
func encodeConstitution(
	constitution olocalstatequery.ConstitutionResult,
) (cbor.RawMessage, error) {
	var guardrails any
	if constitution.ScriptHash != nil {
		guardrails = constitution.ScriptHash
	}
	enc, err := cbor.Encode([]any{constitution.Anchor, guardrails})
	if err != nil {
		return nil, fmt.Errorf("encode constitution: %w", err)
	}
	return enc, nil
}

// drepStateFromReply unwraps the DRep state map from a GetDRepState reply.
func drepStateFromReply(reply any) (olocalstatequery.DRepStateResult, error) {
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("DRep state reply has shape %T", reply)
	}
	state, ok := wrapped[0].(olocalstatequery.DRepStateResult)
	if !ok {
		return nil, fmt.Errorf("DRep state reply holds %T", wrapped[0])
	}
	return state, nil
}

// govStateDRepDistribution encodes the DRep distribution the boundary that
// opened the epoch froze for the pulser as a bare map: the snapshot carries
// the map itself, without the single-element wrapper a query reply adds.
// Live voting power moves with every stake transfer, reward and registration
// in the epoch, while the reference pulser keeps the distribution of its
// boundary, so only the boundary snapshot is served, the one the rest of the
// pulser state is read from.
func govStateDRepDistribution(
	snapshot *models.GovernanceBoundarySnapshot,
) (cbor.RawMessage, error) {
	distr := make(
		olocalstatequery.DRepStakeDistrResult,
		0,
		len(snapshot.DRepDistribution),
	)
	for _, entry := range snapshot.DRepDistribution {
		distr = append(distr, olocalstatequery.DRepStakeDistrEntry{
			Drep: lcommon.Drep{
				Type:       int(entry.DRepType),
				Credential: entry.Credential,
			},
			Stake: entry.Stake,
		})
	}
	enc, err := distr.MarshalCBOR()
	if err != nil {
		return nil, fmt.Errorf("encode DRep distribution: %w", err)
	}
	// MarshalCBOR writes the query reply form; drop its one-element array
	// header to leave the map.
	if len(enc) == 0 || enc[0] != 0x81 {
		return nil, errors.New("DRep distribution has no result wrapper")
	}
	return enc[1:], nil
}

// govStatePoolDistribution returns each pool's stake as the pulsing snapshot
// records it: the pool distribution of the mark snapshot the boundary that
// opened epoch captured, not the older one that elects its leaders, which
// leaves out the registered pools nobody delegates to. That boundary may
// leave the capture to a background job; until the job writes it the query
// is refused.
func (ls *LedgerState) govStatePoolDistribution(
	epoch models.Epoch,
	txn ledgerdb.Txn,
) (map[ledger.Blake2b224]uint64, error) {
	rows, err := ls.boundaryMarkRows(epoch, txn)
	if err != nil {
		return nil, err
	}
	pools := make(map[ledger.Blake2b224]uint64, len(rows))
	for _, row := range rows {
		if !governance.InPoolDistribution(row) ||
			len(row.PoolKeyHash) != len(ledger.Blake2b224{}) {
			continue
		}
		pools[ledger.Blake2b224(row.PoolKeyHash)] = uint64(row.TotalStake)
	}
	return pools, nil
}

// boundaryMarkRows returns the mark pool stake snapshot rows the boundary
// that opened epoch captured, refusing the query while a background job
// still writes them.
func (ls *LedgerState) boundaryMarkRows(
	epoch models.Epoch,
	txn ledgerdb.Txn,
) ([]*models.PoolStakeSnapshot, error) {
	pending, err := loadPendingRatification(ls.ledgerDB(), txn)
	if err != nil {
		return nil, err
	}
	if pending != nil && pending.Snapshot && pending.Epoch == epoch.EpochId {
		return nil, queryNotAnswered(
			"GetGovState", missingBoundaryPoolSnapshot,
		)
	}
	rows, err := ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
		epoch.EpochId, models.PoolStakeSnapshotTypeMark, txn,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get mark pool stake snapshot of epoch %d: %w", epoch.EpochId, err,
		)
	}
	return rows, nil
}
