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
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// missingBoundaryVote is what GetProposals reports for a vote changed within
// the epoch whose boundary snapshot did not record its value, once the state
// journal no longer reaches the epoch's start.
const missingBoundaryVote = "the value a vote changed within the epoch had " +
	"when the epoch began, which the state journal no longer reaches"

// queryShelleyGetProposals answers GetProposals, optionally filtered by
// action ID, with the proposals the reference considers for ratification:
// those the DRep pulser copied at the boundary that opened the epoch of the
// query point, with their votes as they stood then. A proposal submitted or a
// vote cast within the epoch appears only after the next boundary, and the
// list keeps an action RATIFY classified expired until the boundary that
// drops it.
//
// A proposal's lifecycle slots and each vote's cast, change and removal slots
// place them before or after the boundary. A vote changed within the epoch
// carries only its latest value, so its boundary value is the one the
// boundary snapshot recorded, or else is read as of the last slot before the
// epoch; when neither holds it the query fails with ErrQueryNotAnswered
// rather than report the later value.
func (ls *LedgerState) queryShelleyGetProposals(
	ctx context.Context,
	actionIds []lcommon.GovActionId,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	epoch, err := ls.proposalsEpoch(txn, at)
	if err != nil {
		return nil, err
	}
	proposals, err := ls.boundaryProposals(ctx, epoch.StartSlot, txn)
	if err != nil {
		return nil, err
	}
	filter := make(map[lcommon.GovActionId]struct{}, len(actionIds))
	for _, id := range actionIds {
		filter[id] = struct{}{}
	}
	selected := make([]*models.GovernanceProposal, 0, len(proposals))
	ids := make([]lcommon.GovActionId, 0, len(proposals))
	for _, proposal := range proposals {
		id, err := lcommon.NewGovActionId(
			proposal.TxHash,
			proposal.ActionIndex,
		)
		if err != nil {
			return nil, err
		}
		if len(filter) > 0 {
			if _, ok := filter[id]; !ok {
				continue
			}
		}
		selected = append(selected, proposal)
		ids = append(ids, id)
	}
	votes, err := ls.boundaryVotes(
		ctx, selected, epoch.StartSlot, txn,
		func() (*models.GovernanceBoundarySnapshot, error) {
			return ls.recordedBoundarySnapshot(epoch, at)
		},
	)
	if err != nil {
		return nil, err
	}
	ret := make(olocalstatequery.ProposalsResult, 0, len(selected))
	for i, proposal := range selected {
		state, err := governanceProposalState(
			proposal,
			ids[i],
			votes[govKey(proposal.TxHash, proposal.ActionIndex)],
		)
		if err != nil {
			return nil, err
		}
		ret = append(ret, state)
	}
	return []any{ret}, nil
}

// ledgerProposalsReply re-encodes queryShelleyGetProposals' reply with the
// ledger's list header rule: ProposalsResult encodes as a Go slice, with a
// definite-length header at any size, where the ledger writes more than 23
// proposals indefinite-length.
func ledgerProposalsReply(reply any, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	wrapped, ok := reply.([]any)
	if !ok || len(wrapped) != 1 {
		return nil, fmt.Errorf("GetProposals answered %T", reply)
	}
	proposals, ok := wrapped[0].(olocalstatequery.ProposalsResult)
	if !ok {
		return nil, fmt.Errorf("GetProposals answered %T", wrapped[0])
	}
	items := make([][]byte, 0, len(proposals))
	for _, proposal := range proposals {
		enc, err := proposal.MarshalCBOR()
		if err != nil {
			return nil, fmt.Errorf("encode governance action state: %w", err)
		}
		items = append(items, enc)
	}
	return []any{cbor.RawMessage(encodeLedgerList(items))}, nil
}

// proposalsEpoch returns the epoch holding the query point: the epoch of the
// pinned slot, or the epoch at the tip of the read transaction.
func (ls *LedgerState) proposalsEpoch(
	txn ledgerdb.Txn,
	at QueryPoint,
) (models.Epoch, error) {
	if !at.pinned() {
		return ls.govStateEpoch(txn, at)
	}
	row, err := ls.ledgerDB().GetEpochBySlot(at.Slot, txn)
	if err != nil {
		return models.Epoch{}, err
	}
	if row == nil {
		return models.Epoch{}, errEpochNotResolved(at)
	}
	return *row, nil
}

// boundaryProposals returns the proposals as the boundary at slot start left
// them. The boundary's enactments and drops are recorded at start, while a
// proposal submitted in a block at start belongs to the epoch.
func (ls *LedgerState) boundaryProposals(
	ctx context.Context,
	start uint64,
	txn ledgerdb.Txn,
) ([]*models.GovernanceProposal, error) {
	if start == 0 {
		return nil, nil
	}
	all, err := ls.ledgerDB().GetGovernanceProposalSetAtSlot(ctx, start, txn)
	if err != nil {
		return nil, err
	}
	out := make([]*models.GovernanceProposal, 0, len(all))
	for _, proposal := range all {
		if proposal != nil && proposal.AddedSlot < start {
			out = append(out, proposal)
		}
	}
	return out, nil
}

// recordedBoundarySnapshot returns the boundary snapshot of epoch as the
// query point at sees it, or nil when none is stored for it.
func (ls *LedgerState) recordedBoundarySnapshot(
	epoch models.Epoch,
	at QueryPoint,
) (*models.GovernanceBoundarySnapshot, error) {
	var asOf *uint64
	if at.pinned() {
		asOf = &at.Slot
	}
	return ls.boundarySnapshot(epoch, asOf)
}

// boundaryVotes returns the votes on each proposal, keyed by govKey, as they
// stood when the epoch beginning at slot start began. A vote changed within
// the epoch holds only its latest value, so the proposal's votes are those
// the epoch's boundary snapshot recorded, which boundary returns and is read
// only for such a vote, or else are read as of the slot before start.
func (ls *LedgerState) boundaryVotes(
	ctx context.Context,
	proposals []*models.GovernanceProposal,
	start uint64,
	txn ledgerdb.Txn,
	boundary func() (*models.GovernanceBoundarySnapshot, error),
) (map[string][]*models.GovernanceVote, error) {
	out := make(map[string][]*models.GovernanceVote, len(proposals))
	if len(proposals) == 0 {
		return out, nil
	}
	changed := make(map[string]*models.GovernanceProposal)
	for _, proposal := range proposals {
		if proposal == nil {
			continue
		}
		key := govKey(proposal.TxHash, proposal.ActionIndex)
		rows, err := ls.governanceVoteRows(
			txn, proposal.TxHash, proposal.ActionIndex,
		)
		if err != nil {
			return nil, err
		}
		for _, vote := range rows {
			last := vote.AddedSlot
			if vote.VoteUpdatedSlot != nil {
				last = *vote.VoteUpdatedSlot
			}
			switch {
			case vote.AddedSlot >= start:
				// First cast within the epoch.
			case last >= start:
				changed[key] = proposal
			case deletedBeforeEpoch(vote, start):
			default:
				out[key] = append(out[key], vote)
			}
		}
	}
	var recorded map[string][]*models.GovernanceVote
	if len(changed) > 0 {
		snapshot, err := boundary()
		if err != nil {
			return nil, err
		}
		if snapshot != nil {
			recorded = recordedProposalVotes(snapshot.ProposalVotes)
		}
	}
	for key, proposal := range changed {
		if votes, ok := recorded[key]; ok {
			out[key] = votes
			continue
		}
		votes, err := ls.ledgerDB().GetGovernanceVotesAtSlot(
			ctx, proposal.ID, start-1, txn,
		)
		if err != nil {
			if errors.Is(err, ErrLedgerStateAsOfUnavailable) {
				return nil, queryNotAnswered(
					"GetProposals", missingBoundaryVote,
				)
			}
			return nil, err
		}
		out[key] = votes
	}
	return out, nil
}

// deletedBeforeEpoch reports whether vote was removed before the epoch
// beginning at slot start held it. The pool reap soft-deletes a retired
// pool's vote at start itself, before the epoch's view is taken, so an SPO
// vote deleted at start is gone; any other vote deleted at start, as a ledger
// state import or a DRep deregistration in the block at start leaves one, was
// still held when the epoch began.
func deletedBeforeEpoch(vote *models.GovernanceVote, start uint64) bool {
	if vote.DeletedSlot == nil {
		return false
	}
	if vote.VoterType == models.VoterTypeSPO {
		return *vote.DeletedSlot <= start
	}
	return *vote.DeletedSlot < start
}

// recordedProposalVotes keys the votes a boundary snapshot recorded by
// govKey.
func recordedProposalVotes(
	recorded []models.GovernanceBoundaryProposalVotes,
) map[string][]*models.GovernanceVote {
	out := make(map[string][]*models.GovernanceVote, len(recorded))
	for _, proposal := range recorded {
		votes := make([]*models.GovernanceVote, 0, len(proposal.Votes))
		for _, vote := range proposal.Votes {
			votes = append(votes, &models.GovernanceVote{
				VoterType:          vote.VoterType,
				VoterCredentialTag: vote.VoterCredentialTag,
				VoterCredential:    vote.VoterCredential,
				Vote:               vote.Vote,
			})
		}
		out[govKey(proposal.TxHash, proposal.ActionIndex)] = votes
	}
	return out
}

// boundaryProposalVotes reads the live votes on every live proposal, for a
// boundary snapshot to record before the boundary changes any of them. It
// returns nil when no proposal is live.
func (ls *LedgerState) boundaryProposalVotes(
	ctx context.Context,
	txn ledgerdb.Txn,
) ([]models.GovernanceBoundaryProposalVotes, error) {
	proposals, err := ls.ledgerDB().GetGovernanceProposalSet(ctx, txn)
	if err != nil {
		return nil, err
	}
	if len(proposals) == 0 {
		return nil, nil
	}
	byProposal, err := ls.governanceVoteRowsByProposal(txn, proposals)
	if err != nil {
		return nil, err
	}
	out := make([]models.GovernanceBoundaryProposalVotes, 0, len(proposals))
	for _, proposal := range proposals {
		if proposal == nil {
			continue
		}
		rows := byProposal[govKey(proposal.TxHash, proposal.ActionIndex)]
		// Not nil, so a proposal without votes reads back the same.
		votes := make([]models.GovernanceBoundaryVote, 0, len(rows))
		for _, vote := range rows {
			if vote.DeletedSlot != nil {
				continue
			}
			votes = append(votes, models.GovernanceBoundaryVote{
				VoterType:          vote.VoterType,
				VoterCredentialTag: vote.VoterCredentialTag,
				VoterCredential:    vote.VoterCredential,
				Vote:               vote.Vote,
			})
		}
		// The set lists votes in no fixed order, and a replayed boundary
		// must record the same row as the live one.
		slices.SortFunc(votes, func(a, b models.GovernanceBoundaryVote) int {
			return cmp.Or(
				cmp.Compare(a.VoterType, b.VoterType),
				cmp.Compare(a.VoterCredentialTag, b.VoterCredentialTag),
				bytes.Compare(a.VoterCredential, b.VoterCredential),
			)
		})
		out = append(out, models.GovernanceBoundaryProposalVotes{
			TxHash:      proposal.TxHash,
			ActionIndex: proposal.ActionIndex,
			Votes:       votes,
		})
	}
	return out, nil
}

// governanceProposalState builds a proposal's GovActionState from its row and
// votes.
func governanceProposalState(
	proposal *models.GovernanceProposal,
	id lcommon.GovActionId,
	votes []*models.GovernanceVote,
) (olocalstatequery.GovActionState, error) {
	rewardAccount, err := lcommon.NewAddressFromBytes(proposal.ReturnAddress)
	if err != nil {
		return olocalstatequery.GovActionState{}, fmt.Errorf(
			"decode governance proposal return address: %w",
			err,
		)
	}
	dataHash, err := lcommon.NewBlake2b256Checked(proposal.AnchorHash)
	if err != nil {
		return olocalstatequery.GovActionState{}, fmt.Errorf(
			"governance proposal anchor: %w",
			err,
		)
	}
	anchor := lcommon.GovAnchor{
		Url:      proposal.AnchorURL,
		DataHash: dataHash,
	}
	procedure, err := cbor.Encode([]any{
		proposal.Deposit,
		rewardAccount,
		cbor.RawMessage(proposal.GovActionCbor),
		anchor,
	})
	if err != nil {
		return olocalstatequery.GovActionState{}, fmt.Errorf(
			"encode governance proposal procedure: %w",
			err,
		)
	}
	state := olocalstatequery.GovActionState{
		Id: id,
		CommitteeVotes: make(
			map[olocalstatequery.StakeCredential]lcommon.Vote,
		),
		DRepVotes: make(
			map[olocalstatequery.StakeCredential]lcommon.Vote,
		),
		SPOVotes:          make(map[ledger.Blake2b224]lcommon.Vote),
		ProposalProcedure: cbor.RawMessage(procedure),
		ProposedIn:        proposal.ProposedEpoch,
		ExpiresAfter:      proposal.ExpiresEpoch,
	}
	for _, vote := range votes {
		if vote == nil {
			continue
		}
		choice := lcommon.Vote(vote.Vote)
		switch vote.VoterType {
		case models.VoterTypeCC:
			cred, err := stakeCredentialFromVote(vote)
			if err != nil {
				return olocalstatequery.GovActionState{}, err
			}
			state.CommitteeVotes[cred] = choice
		case models.VoterTypeDRep:
			cred, err := stakeCredentialFromVote(vote)
			if err != nil {
				return olocalstatequery.GovActionState{}, err
			}
			state.DRepVotes[cred] = choice
		case models.VoterTypeSPO:
			spoId, err := lcommon.NewBlake2b224Checked(vote.VoterCredential)
			if err != nil {
				return olocalstatequery.GovActionState{}, fmt.Errorf(
					"governance vote: %w",
					err,
				)
			}
			state.SPOVotes[spoId] = choice
		default:
			return olocalstatequery.GovActionState{}, fmt.Errorf(
				"unsupported governance voter type: %d",
				vote.VoterType,
			)
		}
	}
	return state, nil
}

func stakeCredentialFromVote(
	vote *models.GovernanceVote,
) (olocalstatequery.StakeCredential, error) {
	credential, err := lcommon.NewBlake2b224Checked(vote.VoterCredential)
	if err != nil {
		return olocalstatequery.StakeCredential{}, fmt.Errorf(
			"governance vote: %w",
			err,
		)
	}
	return olocalstatequery.StakeCredential{
		Tag:   uint64(vote.VoterCredentialTag),
		Bytes: credential,
	}, nil
}
