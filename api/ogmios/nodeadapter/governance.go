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

package nodeadapter

import (
	"context"
	"fmt"
	"math/big"

	"github.com/blinklabs-io/dingo/api/ogmios"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// governanceEra is the state's era for a governance query, which only Conway
// and later answer.
func (s *ogmiosLedgerState) governanceEra(ctx context.Context) (uint, error) {
	era, err := s.shelleyEra(ctx)
	if err != nil {
		return 0, err
	}
	if era < eras.ConwayEraDesc.Id {
		return 0, ogmios.ErrLedgerUnavailableInEra
	}
	return era, nil
}

// governanceQuery asks a governance query and decodes its reply into out.
func (s *ogmiosLedgerState) governanceQuery(
	ctx context.Context,
	query any,
	out any,
) (uint, error) {
	era, err := s.governanceEra(ctx)
	if err != nil {
		return 0, err
	}
	reply, err := s.shelleyQueryInEra(ctx, era, query)
	if err != nil {
		return 0, err
	}
	if err := reencode(reply, out); err != nil {
		return 0, fmt.Errorf("decode %T reply: %w", query, err)
	}
	return era, nil
}

func (s *ogmiosLedgerState) Constitution(
	ctx context.Context,
) (ogmios.Constitution, error) {
	var result olocalstatequery.ConstitutionResult
	if _, err := s.governanceQuery(
		ctx,
		&olocalstatequery.ShelleyConstitutionQuery{},
		&result,
	); err != nil {
		return ogmios.Constitution{}, err
	}
	return ogmios.Constitution{
		Anchor:     result.Anchor,
		Guardrails: result.ScriptHash,
	}, nil
}

func (s *ogmiosLedgerState) ConstitutionalCommittee(
	ctx context.Context,
) (ogmios.ConstitutionalCommittee, error) {
	// No cold credential, hot credential or status asks for every member.
	var result olocalstatequery.CommitteeMembersStateResult
	if _, err := s.governanceQuery(
		ctx,
		&olocalstatequery.ShelleyCommitteeMembersStateQuery{
			Type:         olocalstatequery.QueryTypeShelleyCommitteeMembersState,
			ColdCreds:    cbor.NewSetType([]lcommon.Credential{}, false),
			HotCreds:     cbor.NewSetType([]lcommon.Credential{}, false),
			MemberStatus: cbor.NewSetType([]int{}, false),
		},
		&result,
	); err != nil {
		return ogmios.ConstitutionalCommittee{}, err
	}
	committee := ogmios.ConstitutionalCommittee{
		Members: make([]ogmios.CommitteeMember, 0, len(result.Members)),
	}
	if result.Threshold != nil {
		committee.Quorum = new(big.Rat).Set(result.Threshold.ToBigRat())
	}
	for cold, state := range result.Members {
		member, err := ogmiosCommitteeMember(cold, state)
		if err != nil {
			return ogmios.ConstitutionalCommittee{}, err
		}
		committee.Members = append(committee.Members, member)
	}
	return committee, nil
}

func ogmiosCommitteeMember(
	cold olocalstatequery.StakeCredential,
	state olocalstatequery.CommitteeMemberState,
) (ogmios.CommitteeMember, error) {
	id, err := ogmiosStakeCredential(cold)
	if err != nil {
		return ogmios.CommitteeMember{}, err
	}
	member := ogmios.CommitteeMember{ID: id, Mandate: state.Expiry}
	switch state.HotCredStatus.Status {
	case olocalstatequery.HotCredNotAuthorized:
		member.Delegate.Status = ogmios.CommitteeDelegateNone
	case olocalstatequery.HotCredAuthorized:
		if state.HotCredStatus.Credential == nil {
			return member, fmt.Errorf(
				"committee member %x is authorized with no hot credential",
				cold.Bytes,
			)
		}
		member.Delegate.Status = ogmios.CommitteeDelegateAuthorized
		member.Delegate.Hot = &lcommon.Credential{
			CredType:   state.HotCredStatus.Credential.CredType,
			Credential: state.HotCredStatus.Credential.Credential,
		}
	case olocalstatequery.HotCredResigned:
		member.Delegate.Status = ogmios.CommitteeDelegateResigned
		member.Delegate.Metadata = state.HotCredStatus.Anchor
	default:
		return member, fmt.Errorf(
			"unknown hot credential status %d", state.HotCredStatus.Status,
		)
	}
	switch state.Status {
	case olocalstatequery.MemberStatusActive:
		member.Status = ogmios.CommitteeMemberActive
	case olocalstatequery.MemberStatusExpired:
		member.Status = ogmios.CommitteeMemberExpired
	case olocalstatequery.MemberStatusUnrecognized:
		member.Status = ogmios.CommitteeMemberUnrecognized
	default:
		return member, fmt.Errorf("unknown member status %d", state.Status)
	}
	switch state.NextEpochChange.Change {
	case olocalstatequery.NextEpochNoChange:
	case olocalstatequery.NextEpochToBeEnacted:
		member.Next = &ogmios.CommitteeNextChange{
			Change: ogmios.CommitteeToBeEnacted,
		}
	case olocalstatequery.NextEpochToBeRemoved:
		member.Next = &ogmios.CommitteeNextChange{
			Change: ogmios.CommitteeToBeRemoved,
		}
	case olocalstatequery.NextEpochToBeExpired:
		member.Next = &ogmios.CommitteeNextChange{
			Change: ogmios.CommitteeExpiring,
		}
	case olocalstatequery.NextEpochTermAdjusted:
		if state.NextEpochChange.AdjustedEpoch == nil {
			return member, fmt.Errorf(
				"committee member %x term adjusted with no epoch", cold.Bytes,
			)
		}
		member.Next = &ogmios.CommitteeNextChange{
			Change:  ogmios.CommitteeAdjustingMandate,
			Mandate: *state.NextEpochChange.AdjustedEpoch,
		}
	default:
		return member, fmt.Errorf(
			"unknown next epoch change %d", state.NextEpochChange.Change,
		)
	}
	return member, nil
}

func ogmiosStakeCredential(
	cred olocalstatequery.StakeCredential,
) (lcommon.Credential, error) {
	switch cred.Tag {
	case lcommon.CredentialTypeAddrKeyHash, lcommon.CredentialTypeScriptHash:
		return lcommon.Credential{
			CredType:   uint(cred.Tag),
			Credential: lcommon.CredentialHash(cred.Bytes),
		}, nil
	}
	return lcommon.Credential{}, fmt.Errorf("unknown credential tag %d", cred.Tag)
}

func (s *ogmiosLedgerState) GovernanceProposals(
	ctx context.Context,
) ([]ogmios.GovernanceProposal, error) {
	var result olocalstatequery.GovStateResult
	era, err := s.governanceQuery(
		ctx,
		&olocalstatequery.ShelleyGovStateQuery{},
		&result,
	)
	if err != nil {
		return nil, err
	}
	proposals := make([]ogmios.GovernanceProposal, 0, len(result.Proposals))
	for _, state := range result.Proposals {
		proposal, err := ogmiosGovernanceProposal(era, state)
		if err != nil {
			return nil, err
		}
		proposals = append(proposals, proposal)
	}
	return proposals, nil
}

func ogmiosGovernanceProposal(
	era uint,
	state olocalstatequery.GovActionState,
) (ogmios.GovernanceProposal, error) {
	var procedure lcommon.ProposalProcedure
	if era >= eras.DijkstraEraDesc.Id {
		var p dijkstra.DijkstraProposalProcedure
		if _, err := cbor.Decode(state.ProposalProcedure, &p); err != nil {
			return ogmios.GovernanceProposal{}, fmt.Errorf(
				"decode proposal %x#%d: %w",
				state.Id.TransactionId, state.Id.GovActionIdx, err,
			)
		}
		procedure = p
	} else {
		var p conway.ConwayProposalProcedure
		if _, err := cbor.Decode(state.ProposalProcedure, &p); err != nil {
			return ogmios.GovernanceProposal{}, fmt.Errorf(
				"decode proposal %x#%d: %w",
				state.Id.TransactionId, state.Id.GovActionIdx, err,
			)
		}
		procedure = p
	}
	proposal := ogmios.GovernanceProposal{
		ID:        state.Id,
		Procedure: procedure,
		Since:     state.ProposedIn,
		Until:     state.ExpiresAfter,
	}
	for _, group := range []struct {
		votes      map[olocalstatequery.StakeCredential]lcommon.Vote
		key, scrpt uint8
	}{
		{
			state.CommitteeVotes,
			lcommon.VoterTypeConstitutionalCommitteeHotKeyHash,
			lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
		},
		{
			state.DRepVotes,
			lcommon.VoterTypeDRepKeyHash,
			lcommon.VoterTypeDRepScriptHash,
		},
	} {
		for cred, vote := range group.votes {
			voter := lcommon.Voter{Type: group.key, Hash: cred.Bytes}
			switch cred.Tag {
			case lcommon.CredentialTypeAddrKeyHash:
			case lcommon.CredentialTypeScriptHash:
				voter.Type = group.scrpt
			default:
				return proposal, fmt.Errorf(
					"unknown voter credential tag %d", cred.Tag,
				)
			}
			proposal.Votes = append(proposal.Votes, ogmios.GovernanceVote{
				Voter: voter, Vote: uint8(vote),
			})
		}
	}
	for pool, vote := range state.SPOVotes {
		proposal.Votes = append(proposal.Votes, ogmios.GovernanceVote{
			Voter: lcommon.Voter{
				Type: lcommon.VoterTypeStakingPoolKeyHash,
				Hash: pool,
			},
			Vote: uint8(vote),
		})
	}
	return proposal, nil
}

func (s *ogmiosLedgerState) DelegateRepresentatives(
	ctx context.Context,
	credentials []lcommon.Credential,
) (ogmios.DelegateRepresentatives, error) {
	era, err := s.governanceEra(ctx)
	if err != nil {
		return ogmios.DelegateRepresentatives{}, err
	}
	// Naming credentials asks for them and the two predefined DReps; naming
	// none asks the ledger for every DRep, as Ogmios does.
	var dreps []lcommon.Drep
	if len(credentials) > 0 {
		for _, cred := range credentials {
			drep := lcommon.Drep{
				Type:       lcommon.DrepTypeAddrKeyHash,
				Credential: cred.Credential[:],
			}
			if cred.CredType == lcommon.CredentialTypeScriptHash {
				drep.Type = lcommon.DrepTypeScriptHash
			}
			dreps = append(dreps, drep)
		}
		dreps = append(dreps,
			lcommon.Drep{Type: lcommon.DrepTypeAbstain},
			lcommon.Drep{Type: lcommon.DrepTypeNoConfidence},
		)
	}
	var delegations olocalstatequery.DRepDelegationsResult
	if err := s.drepKeyedQuery(ctx, era, &olocalstatequery.ShelleyDRepDelegationsQuery{
		Type:  olocalstatequery.QueryTypeShelleyDRepDelegations,
		DReps: cbor.NewSetType(dreps, false),
	}, &delegations); err != nil {
		return ogmios.DelegateRepresentatives{}, err
	}
	reply, err := s.shelleyQueryInEra(ctx, era, &olocalstatequery.ShelleyDRepStateQuery{
		Type:        olocalstatequery.QueryTypeShelleyDRepState,
		Credentials: cbor.NewSetType(credentials, false),
	})
	if err != nil {
		return ogmios.DelegateRepresentatives{}, err
	}
	var states olocalstatequery.DRepStateResult
	if err := reencode(reply, &states); err != nil {
		return ogmios.DelegateRepresentatives{}, fmt.Errorf(
			"decode DRep state reply: %w", err,
		)
	}
	var stake olocalstatequery.DRepStakeDistrResult
	if err := s.drepKeyedQuery(ctx, era, &olocalstatequery.ShelleyDRepStakeDistrQuery{
		Type:  olocalstatequery.QueryTypeShelleyDRepStakeDistr,
		DReps: cbor.NewSetType(dreps, false),
	}, &stake); err != nil {
		return ogmios.DelegateRepresentatives{}, err
	}
	result := ogmios.DelegateRepresentatives{
		Delegations:   make([]ogmios.DRepDelegators, 0, len(delegations)),
		Registrations: make([]ogmios.DRepRegistration, 0, len(states)),
		Stake:         make([]ogmios.DRepStake, 0, len(stake)),
	}
	for _, entry := range delegations {
		result.Delegations = append(result.Delegations, ogmios.DRepDelegators{
			DRep: entry.Drep, Delegators: entry.Delegators,
		})
	}
	for cred, state := range states {
		id, err := ogmiosStakeCredential(cred)
		if err != nil {
			return ogmios.DelegateRepresentatives{}, err
		}
		registration := ogmios.DRepRegistration{
			ID:       id,
			Mandate:  state.Expiry,
			Deposit:  state.Deposit,
			Metadata: state.Anchor,
		}
		for _, delegator := range state.Delegators {
			cred, err := ogmiosStakeCredential(delegator)
			if err != nil {
				return ogmios.DelegateRepresentatives{}, err
			}
			registration.Delegators = append(registration.Delegators, cred)
		}
		result.Registrations = append(result.Registrations, registration)
	}
	for _, entry := range stake {
		result.Stake = append(result.Stake, ogmios.DRepStake{
			DRep: entry.Drep, Stake: entry.Stake,
		})
	}
	return result, nil
}

// drepKeyedQuery asks a query whose gouroboros result type decodes the
// ledger's whole reply, the one-element array included, rather than the
// answer inside it.
func (s *ogmiosLedgerState) drepKeyedQuery(
	ctx context.Context,
	era uint,
	query any,
	out any,
) error {
	reply, err := s.query(ctx, &olocalstatequery.BlockQuery{
		Query: &olocalstatequery.ShelleyQuery{Era: era, Query: query},
	})
	if err != nil {
		return err
	}
	if err := reencode(reply, out); err != nil {
		return fmt.Errorf("decode %T reply: %w", query, err)
	}
	return nil
}
