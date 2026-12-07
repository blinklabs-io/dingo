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
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// ratifyOutcome is the RatifyState the DRep pulser of an epoch completes
// with: the enact state its ratification pass leaves, the actions it
// enacted, in ratification order, the actions it found expired and whether
// a delaying action ended the pass.
type ratifyOutcome struct {
	committee      *olocalstatequery.Committee
	constitution   olocalstatequery.ConstitutionResult
	curPParams     lcommon.ProtocolParameters
	pparamsChanged bool
	prevPParams    cbor.RawMessage
	roots          olocalstatequery.PrevGovActionIds
	withdrawals    map[olocalstatequery.StakeCredential]uint64
	enacted        []olocalstatequery.GovActionState
	expired        []models.GovernanceActionRef
	delayed        bool
}

// epochRatifyOutcome completes the pulser of epoch from the boundary
// snapshot: the pass starts from the enact state the epoch began with, whose
// committee, constitution, roots and protocol parameters change only at a
// boundary and so are read at the tip, and applies each ratified action's
// body in ratification order, as ENACT does. Each enacted action is reported
// with the votes it had when the epoch began, the snapshot the pulser
// ratified it from.
func (ls *LedgerState) epochRatifyOutcome(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
) (*ratifyOutcome, error) {
	out := &ratifyOutcome{
		withdrawals: map[olocalstatequery.StakeCredential]uint64{},
		expired:     snapshot.Expired,
		delayed:     snapshot.Delayed,
	}
	var err error
	if out.roots, err = ls.govStateRoots(ctx, txn); err != nil {
		return nil, err
	}
	if out.committee, err = ls.govStateCommittee(ctx, txn); err != nil {
		return nil, err
	}
	if out.constitution, err = ls.govStateConstitution(txn); err != nil {
		return nil, err
	}
	reply, err := ls.queryShelleyCurrentProtocolParams(ctx, at, txn)
	if err != nil {
		return nil, err
	}
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("protocol parameters reply has shape %T", reply)
	}
	if out.curPParams, ok = wrapped[0].(lcommon.ProtocolParameters); !ok {
		return nil, fmt.Errorf("protocol parameters reply holds %T", wrapped[0])
	}
	if _, out.prevPParams, err = ls.govStatePParams(
		ctx, at, txn, epoch,
	); err != nil {
		return nil, err
	}
	if len(snapshot.Ratified) == 0 {
		return out, nil
	}
	era := eras.GetEraById(epoch.EraId)
	if era == nil || era.PParamsUpdateFunc == nil {
		return nil, fmt.Errorf("era %d applies no parameter updates", epoch.EraId)
	}
	proposals, err := ls.boundaryProposals(ctx, epoch.StartSlot, txn)
	if err != nil {
		return nil, err
	}
	byKey := make(map[string]*models.GovernanceProposal, len(proposals))
	for _, proposal := range proposals {
		byKey[govKey(proposal.TxHash, proposal.ActionIndex)] = proposal
	}
	ratified := make([]*models.GovernanceProposal, 0, len(snapshot.Ratified))
	for _, ref := range snapshot.Ratified {
		proposal, ok := byKey[govKey(ref.TxHash, ref.ActionIndex)]
		if !ok {
			return nil, fmt.Errorf(
				"ratified action %x#%d is not among the epoch's proposals",
				ref.TxHash, ref.ActionIndex,
			)
		}
		ratified = append(ratified, proposal)
	}
	votes, err := ls.boundaryVotes(ctx, ratified, epoch.StartSlot, txn)
	if err != nil {
		return nil, err
	}
	for _, proposal := range ratified {
		id, err := lcommon.NewGovActionId(proposal.TxHash, proposal.ActionIndex)
		if err != nil {
			return nil, err
		}
		if err := out.enact(era, proposal, id); err != nil {
			return nil, fmt.Errorf(
				"enact ratified action %x#%d: %w",
				proposal.TxHash, proposal.ActionIndex, err,
			)
		}
		state, err := governanceProposalState(
			proposal, id, votes[govKey(proposal.TxHash, proposal.ActionIndex)],
		)
		if err != nil {
			return nil, err
		}
		out.enacted = append(out.enacted, state)
	}
	return out, nil
}

// enact applies one ratified action to the enact state as ENACT does.
func (o *ratifyOutcome) enact(
	era *eras.EraDesc,
	proposal *models.GovernanceProposal,
	id lcommon.GovActionId,
) error {
	action, err := governance.DecodeGovActionForPParams(
		proposal.GovActionCbor, proposal.ActionType, o.curPParams,
	)
	if err != nil {
		return err
	}
	switch a := action.(type) {
	case *conway.ConwayParameterChangeGovAction:
		return o.updatePParams(era, a.ParamUpdate, id)
	case *gdijkstra.DijkstraParameterChangeGovAction:
		return o.updatePParams(era, a.ParamUpdate, id)
	case *lcommon.HardForkInitiationGovAction:
		pparams, err := eras.CloneGovernanceProtocolParameters(o.curPParams)
		if err != nil {
			return err
		}
		version := lcommon.ProtocolParametersProtocolVersion{
			Major: a.ProtocolVersion.Major,
			Minor: a.ProtocolVersion.Minor,
		}
		switch p := pparams.(type) {
		case *conway.ConwayProtocolParameters:
			p.ProtocolVersion = version
		case *gdijkstra.DijkstraProtocolParameters:
			p.ProtocolVersion = version
		default:
			return fmt.Errorf("hard fork of %T", pparams)
		}
		o.curPParams, o.pparamsChanged = pparams, true
		o.roots.HardFork = &id
	case *lcommon.TreasuryWithdrawalGovAction:
		for addr, amount := range a.Withdrawals {
			cred, ok := addr.StakeCredential()
			if !ok {
				return errors.New("withdrawal to an address without a stake credential")
			}
			key := olocalstatequery.StakeCredential{
				Tag:   uint64(cred.CredType),
				Bytes: cred.Credential,
			}
			sum, err := addQueryCoin(o.withdrawals[key], amount)
			if err != nil {
				return err
			}
			o.withdrawals[key] = sum
		}
	case *lcommon.NoConfidenceGovAction:
		o.committee = nil
		o.roots.Committee = &id
	case *lcommon.UpdateCommitteeGovAction:
		next := &olocalstatequery.Committee{
			Members:   map[olocalstatequery.StakeCredential]uint64{},
			Threshold: a.Quorum,
		}
		if o.committee != nil {
			maps.Copy(next.Members, o.committee.Members)
			for _, cred := range a.Credentials {
				delete(next.Members, olocalstatequery.StakeCredential{
					Tag:   uint64(cred.CredType),
					Bytes: cred.Credential,
				})
			}
		}
		for cred, expires := range a.CredEpochs {
			if cred == nil {
				continue
			}
			next.Members[olocalstatequery.StakeCredential{
				Tag:   uint64(cred.CredType),
				Bytes: cred.Credential,
			}] = expires
		}
		o.committee = next
		o.roots.Committee = &id
	case *lcommon.NewConstitutionGovAction:
		o.constitution = olocalstatequery.ConstitutionResult{
			Anchor:     a.Constitution.Anchor,
			ScriptHash: slices.Clone(a.Constitution.ScriptHash),
		}
		o.roots.Constitution = &id
	case *lcommon.InfoGovAction:
	default:
		return fmt.Errorf("unexpected governance action %T", action)
	}
	return nil
}

func (o *ratifyOutcome) updatePParams(
	era *eras.EraDesc,
	update any,
	id lcommon.GovActionId,
) error {
	pparams, err := eras.CloneGovernanceProtocolParameters(o.curPParams)
	if err != nil {
		return err
	}
	if pparams, err = era.PParamsUpdateFunc(pparams, update); err != nil {
		return err
	}
	o.curPParams, o.pparamsChanged = pparams, true
	o.roots.ParameterChange = &id
	return nil
}

func addQueryCoin(a, b uint64) (uint64, error) {
	if a > ^uint64(0)-b {
		return 0, errors.New("withdrawals overflow")
	}
	return a + b, nil
}

// enactState encodes the outcome's enact state, with the treasury a
// completed ratification pass leaves.
func (o *ratifyOutcome) enactState() (cbor.RawMessage, error) {
	committeeRaw, err := olocalstatequery.EncodeCommittee(o.committee)
	if err != nil {
		return nil, fmt.Errorf("encode committee: %w", err)
	}
	current, err := cbor.Encode(o.curPParams)
	if err != nil {
		return nil, fmt.Errorf("encode protocol parameters: %w", err)
	}
	withdrawals, err := encodeCredentialCoinMap(o.withdrawals)
	if err != nil {
		return nil, err
	}
	return encodeEnactState(
		committeeRaw, o.constitution, current, o.prevPParams, withdrawals,
		o.roots,
	)
}

// ratifyState encodes the outcome as the ledger's RatifyState.
func (o *ratifyOutcome) ratifyState() (cbor.RawMessage, error) {
	enactState, err := o.enactState()
	if err != nil {
		return nil, err
	}
	enacted := make([][]byte, 0, len(o.enacted))
	for _, state := range o.enacted {
		enc, err := state.MarshalCBOR()
		if err != nil {
			return nil, fmt.Errorf("encode enacted action: %w", err)
		}
		enacted = append(enacted, enc)
	}
	expired, err := encodeGovActionIdSet(o.expired)
	if err != nil {
		return nil, err
	}
	delayed, err := cbor.Encode(o.delayed)
	if err != nil {
		return nil, err
	}
	out := append([]byte{0x84}, enactState...)
	out = append(out, encodeLedgerList(enacted)...)
	out = append(out, expired...)
	return append(out, delayed...), nil
}

// futurePParams is the pulser's prediction of the next epoch's protocol
// parameters: the enact state's when an enacted action changed them.
func (o *ratifyOutcome) futurePParams() (cbor.RawMessage, bool, error) {
	if !o.pparamsChanged {
		return nil, false, nil
	}
	enc, err := cbor.Encode(o.curPParams)
	if err != nil {
		return nil, false, fmt.Errorf("encode protocol parameters: %w", err)
	}
	return enc, true, nil
}

// encodeCredentialCoinMap encodes Map (Credential Staking) Coin as the
// ledger does: in Credential's Ord order with the ledger's header rule.
func encodeCredentialCoinMap(
	m map[olocalstatequery.StakeCredential]uint64,
) (cbor.RawMessage, error) {
	keys := slices.Collect(maps.Keys(m))
	slices.SortFunc(keys, compareLedgerCredential)
	pairs := make([][2][]byte, 0, len(keys))
	for _, key := range keys {
		k, err := cbor.Encode(key)
		if err != nil {
			return nil, err
		}
		v, err := cbor.Encode(m[key])
		if err != nil {
			return nil, err
		}
		pairs = append(pairs, [2][]byte{k, v})
	}
	return encodeLedgerMap(pairs), nil
}

// encodeLedgerList joins encoded items into a list with the ledger's header
// rule.
func encodeLedgerList(items [][]byte) []byte {
	var out []byte
	indefinite := len(items) > ledgerLengthThreshold
	if indefinite {
		out = append(out, 0x9f)
	} else {
		out = append(out, 0x80|byte(len(items)&0x1f))
	}
	for _, item := range items {
		out = append(out, item...)
	}
	if indefinite {
		out = append(out, 0xff)
	}
	return out
}
