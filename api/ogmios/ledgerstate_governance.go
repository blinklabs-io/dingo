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

package ogmios

import (
	"bytes"
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/btcsuite/btcd/btcutil/bech32"
)

// Constitution is the constitution in force.
type Constitution struct {
	Anchor lcommon.GovAnchor
	// Guardrails is the hash of the guardrails script, nil when there is
	// none.
	Guardrails []byte
}

// ConstitutionalCommittee is the committee's members and quorum.
type ConstitutionalCommittee struct {
	Members []CommitteeMember
	// Quorum is nil when there is no committee.
	Quorum *big.Rat
}

// CommitteeMember is one member's cold credential and standing.
type CommitteeMember struct {
	ID       lcommon.Credential
	Delegate CommitteeDelegate
	Status   CommitteeMemberStatus
	// Mandate is the epoch the member's term ends in, nil when unknown.
	Mandate *uint64
	// Next is the change the next epoch brings, nil when none.
	Next *CommitteeNextChange
}

// CommitteeMemberStatus says whether a member's votes count.
type CommitteeMemberStatus string

const (
	CommitteeMemberActive       CommitteeMemberStatus = "active"
	CommitteeMemberExpired      CommitteeMemberStatus = "expired"
	CommitteeMemberUnrecognized CommitteeMemberStatus = "unrecognized"
)

// CommitteeDelegate is the hot credential a member votes with.
type CommitteeDelegate struct {
	Status CommitteeDelegateStatus
	// Hot is set when Status is CommitteeDelegateAuthorized.
	Hot *lcommon.Credential
	// Metadata is the resignation's anchor, when it gave one.
	Metadata *lcommon.GovAnchor
}

// CommitteeDelegateStatus is whether a member has a hot credential.
type CommitteeDelegateStatus string

const (
	CommitteeDelegateNone       CommitteeDelegateStatus = "none"
	CommitteeDelegateAuthorized CommitteeDelegateStatus = "authorized"
	CommitteeDelegateResigned   CommitteeDelegateStatus = "resigned"
)

// CommitteeNextChange is what the next epoch does to a member.
type CommitteeNextChange struct {
	Change CommitteeChange
	// Mandate is the new term's last epoch, for CommitteeAdjustingMandate.
	Mandate uint64
}

// CommitteeChange names a change to a member.
type CommitteeChange string

const (
	CommitteeToBeEnacted      CommitteeChange = "toBeEnacted"
	CommitteeToBeRemoved      CommitteeChange = "toBeRemoved"
	CommitteeExpiring         CommitteeChange = "expiring"
	CommitteeAdjustingMandate CommitteeChange = "adjustingMandate"
)

// GovernanceProposal is one proposal and the votes cast on it.
type GovernanceProposal struct {
	ID        lcommon.GovActionId
	Procedure lcommon.ProposalProcedure
	// Since is the epoch it was proposed in, Until the last it can be
	// ratified in.
	Since uint64
	Until uint64
	Votes []GovernanceVote
}

// GovernanceVote is one voter's choice, an lcommon.GovVote value.
type GovernanceVote struct {
	Voter lcommon.Voter
	Vote  uint8
}

// DelegateRepresentatives are the three sources Ogmios merges into its DRep
// summaries, each as the ledger answered for the requested DReps.
type DelegateRepresentatives struct {
	// Delegations are the stake credentials delegated to each DRep.
	Delegations []DRepDelegators
	// Registrations are the registered DReps' states.
	Registrations []DRepRegistration
	// Stake is the DRep stake distribution.
	Stake []DRepStake
}

// DRepDelegators are the stake credentials delegated to a DRep.
type DRepDelegators struct {
	DRep       lcommon.Drep
	Delegators []lcommon.Credential
}

// DRepRegistration is a registered DRep's state.
type DRepRegistration struct {
	ID lcommon.Credential
	// Mandate is the epoch the DRep expires in.
	Mandate    uint64
	Deposit    uint64
	Metadata   *lcommon.GovAnchor
	Delegators []lcommon.Credential
}

// DRepStake is the stake delegated to a DRep.
type DRepStake struct {
	DRep  lcommon.Drep
	Stake uint64
}

// errLedgerDumpUnavailable answers queryLedgerState/dump. Ogmios saves the
// ledger's whole NewEpochState in the node's own encoding, and Dingo does not
// keep its state in that form.
var errLedgerDumpUnavailable = errors.New(
	"the ledger state dump is unavailable: Dingo keeps no NewEpochState " +
		"in the node's encoding",
)

func (l *ledgerState) constitution(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "constitution"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		constitution, err := state.Constitution(ctx)
		if err != nil {
			return nil, err
		}
		rails, err := guardrails(constitution.Guardrails)
		if err != nil {
			return nil, err
		}
		return map[string]any{
			"metadata":   encodeAnchor(constitution.Anchor),
			"guardrails": rails,
		}, nil
	})
}

func (l *ledgerState) constitutionalCommittee(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	if fault := noQueryParams(raw, "constitutionalCommittee"); fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		committee, err := state.ConstitutionalCommittee(ctx)
		if err != nil {
			return nil, err
		}
		return encodeConstitutionalCommittee(committee)
	})
}

func encodeConstitutionalCommittee(
	committee ConstitutionalCommittee,
) (any, error) {
	members := slices.Clone(committee.Members)
	slices.SortFunc(members, func(a, b CommitteeMember) int {
		return compareCredentials(a.ID, b.ID)
	})
	encoded := make([]any, 0, len(members))
	for i, member := range members {
		if i > 0 && compareCredentials(members[i-1].ID, member.ID) == 0 {
			return nil, errors.New("duplicate committee member")
		}
		entry, err := encodeCommitteeMemberState(member)
		if err != nil {
			return nil, err
		}
		encoded = append(encoded, entry)
	}
	var quorum any
	if committee.Quorum != nil {
		quorum = NewRatio(committee.Quorum)
	}
	return map[string]any{"members": encoded, "quorum": quorum}, nil
}

func encodeCommitteeMemberState(member CommitteeMember) (any, error) {
	delegate := map[string]any{"status": string(member.Delegate.Status)}
	switch member.Delegate.Status {
	case CommitteeDelegateNone:
	case CommitteeDelegateAuthorized:
		if member.Delegate.Hot == nil {
			return nil, errors.New("authorized committee member has no hot key")
		}
		maps.Copy(delegate, encodeCredentialField("id", *member.Delegate.Hot))
	case CommitteeDelegateResigned:
		if member.Delegate.Metadata != nil {
			delegate["metadata"] = encodeAnchor(*member.Delegate.Metadata)
		}
	default:
		return nil, fmt.Errorf(
			"unknown committee delegate status %q", member.Delegate.Status,
		)
	}
	switch member.Status {
	case CommitteeMemberActive, CommitteeMemberExpired,
		CommitteeMemberUnrecognized:
	default:
		return nil, fmt.Errorf("unknown committee member status %q", member.Status)
	}
	entry := encodeCommitteeMember(member.ID)
	entry["delegate"] = delegate
	entry["status"] = string(member.Status)
	if member.Mandate != nil {
		entry["mandate"] = map[string]any{"epoch": *member.Mandate}
	}
	if next := member.Next; next != nil {
		change := map[string]any{"change": string(next.Change)}
		switch next.Change {
		case CommitteeToBeEnacted, CommitteeToBeRemoved, CommitteeExpiring:
		case CommitteeAdjustingMandate:
			change["mandate"] = map[string]any{"epoch": next.Mandate}
		default:
			return nil, fmt.Errorf("unknown committee change %q", next.Change)
		}
		entry["next"] = change
	}
	return entry, nil
}

func (l *ledgerState) governanceProposals(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	ids, filter, fault := decodeGovernanceProposalsParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		proposals, err := state.GovernanceProposals(ctx)
		if err != nil {
			return nil, err
		}
		return encodeGovernanceProposals(proposals, ids, filter)
	})
}

// encodeGovernanceProposals lists the proposals as Ogmios does: all of them
// in the order the ledger keeps them, or, for a filter, those it names in
// proposal ID order.
func encodeGovernanceProposals(
	proposals []GovernanceProposal,
	ids []lcommon.GovActionId,
	filter bool,
) (any, error) {
	if filter {
		var kept []GovernanceProposal
		for _, proposal := range proposals {
			if slices.ContainsFunc(ids, func(id lcommon.GovActionId) bool {
				return compareGovActionIDs(id, proposal.ID) == 0
			}) {
				kept = append(kept, proposal)
			}
		}
		slices.SortStableFunc(kept, func(a, b GovernanceProposal) int {
			return compareGovActionIDs(a.ID, b.ID)
		})
		proposals = kept
	}
	encoded := make([]any, 0, len(proposals))
	for _, proposal := range proposals {
		entry, err := encodeProposalProcedure(proposal.Procedure)
		if err != nil {
			return nil, err
		}
		votes, err := encodeGovernanceVotes(proposal.Votes)
		if err != nil {
			return nil, err
		}
		entry["proposal"] = encodeGovActionID(proposal.ID)
		entry["since"] = map[string]any{"epoch": proposal.Since}
		entry["until"] = map[string]any{"epoch": proposal.Until}
		entry["votes"] = votes
		encoded = append(encoded, entry)
	}
	return encoded, nil
}

func encodeGovernanceVotes(votes []GovernanceVote) ([]any, error) {
	sorted := slices.Clone(votes)
	slices.SortFunc(sorted, func(a, b GovernanceVote) int {
		return compareVoters(a.Voter, b.Voter)
	})
	encoded := make([]any, 0, len(sorted))
	for i, vote := range sorted {
		if i > 0 && compareVoters(sorted[i-1].Voter, vote.Voter) == 0 {
			return nil, errors.New("duplicate voter")
		}
		issuer, ok := encodeVoter(vote.Voter)
		if !ok {
			return nil, fmt.Errorf("unknown voter type %d", vote.Voter.Type)
		}
		var choice string
		switch vote.Vote {
		case lcommon.GovVoteNo:
			choice = "no"
		case lcommon.GovVoteYes:
			choice = "yes"
		case lcommon.GovVoteAbstain:
			choice = "abstain"
		default:
			return nil, fmt.Errorf("unknown vote %d", vote.Vote)
		}
		encoded = append(encoded, map[string]any{
			"issuer": issuer,
			"vote":   choice,
		})
	}
	return encoded, nil
}

// decodeGovernanceProposalsParams reads the optional proposal filter. Ogmios
// tries the filter and then the empty object, so any object it cannot read
// fails as the empty one does.
func decodeGovernanceProposalsParams(
	raw json.RawMessage,
) ([]lcommon.GovActionId, bool, *rpcError) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, false, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return nil, false, paramsRejected(
			"Error in $.params: parsing governanceProposals failed, " +
				"expected Object, but encountered " + jsonKind(raw),
		)
	}
	empty := paramsRejected("Error in $.params: empty")
	value, ok := params["proposals"]
	if !ok {
		if len(params) > 0 {
			return nil, false, empty
		}
		return nil, false, nil
	}
	var items []json.RawMessage
	if json.Unmarshal(value, &items) != nil || items == nil {
		return nil, false, empty
	}
	ids := make([]lcommon.GovActionId, 0, len(items))
	for _, item := range items {
		id, ok := decodeGovActionID(item)
		if !ok {
			return nil, false, empty
		}
		ids = append(ids, id)
	}
	return ids, true, nil
}

// decodeGovActionID reads {"transaction":{"id":hex},"index":n}. Field names
// are matched exactly and the index must be a JSON number, as Ogmios reads
// them; encoding/json would also take other casings and a quoted number.
func decodeGovActionID(raw json.RawMessage) (lcommon.GovActionId, bool) {
	var fields, transaction map[string]json.RawMessage
	if jsonKind(raw) != "Object" || json.Unmarshal(raw, &fields) != nil ||
		jsonKind(fields["transaction"]) != "Object" ||
		json.Unmarshal(fields["transaction"], &transaction) != nil ||
		jsonKind(fields["index"]) != "Number" {
		return lcommon.GovActionId{}, false
	}
	var txID string
	if jsonKind(transaction["id"]) != "String" ||
		json.Unmarshal(transaction["id"], &txID) != nil {
		return lcommon.GovActionId{}, false
	}
	hash, err := hex.DecodeString(txID)
	if err != nil || len(hash) != lcommon.Blake2b256Size {
		return lcommon.GovActionId{}, false
	}
	index, ok := word64Of(string(fields["index"]))
	if !ok || index > 0xffff {
		return lcommon.GovActionId{}, false
	}
	var id lcommon.GovActionId
	copy(id.TransactionId[:], hash)
	id.GovActionIdx = uint32(index)
	return id, true
}

func (l *ledgerState) delegateRepresentatives(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	credentials, fault := decodeDelegateRepresentativesParams(raw)
	if fault != nil {
		return nil, fault
	}
	return l.query(ctx, func(state LedgerState) (any, error) {
		dreps, err := state.DelegateRepresentatives(ctx, credentials)
		if err != nil {
			return nil, err
		}
		return encodeDelegateRepresentatives(dreps)
	})
}

// drepCredentialHelp is the message Ogmios gives for a DRep credential it
// cannot read, less the full stop the reply adds.
const drepCredentialHelp = "Unable to decode credential. It must be either " +
	"a base16-encoded key hash, script hash or a bech32-encoded key hash or " +
	"script hash with one of the following respective prefixes: drep_vkh, " +
	"drep_script"

// decodeDelegateRepresentativesParams reads the optional key and script
// credentials. Each list is a set, read in Aeson's value order, so the
// failure reported is that of the first bad member in that order.
func decodeDelegateRepresentativesParams(
	raw json.RawMessage,
) ([]lcommon.Credential, *rpcError) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	var params map[string]json.RawMessage
	if json.Unmarshal(raw, &params) != nil || params == nil {
		return nil, paramsRejected(
			"Error in $.params: parsing delegateRepresentatives failed, " +
				"expected Object, but encountered " + jsonKind(raw),
		)
	}
	var credentials []lcommon.Credential
	for _, field := range []struct {
		name   string
		script bool
	}{{"keys", false}, {"scripts", true}} {
		value, ok := params[field.name]
		if !ok || string(value) == "null" {
			continue
		}
		var items []json.RawMessage
		if json.Unmarshal(value, &items) != nil || items == nil {
			return nil, paramsRejected(
				"Error in $.params." + field.name + ": parsing [] failed, " +
					"expected Array, but encountered " + jsonKind(value),
			)
		}
		items = slices.Clone(items)
		slices.SortStableFunc(items, compareJSON)
		for _, item := range items {
			var text string
			if jsonKind(item) != "String" ||
				json.Unmarshal(item, &text) != nil {
				return nil, paramsRejected(
					"Error in $.params: parsing DRepCredential failed, " +
						"expected String, but encountered " + jsonKind(item),
				)
			}
			credential, ok := decodeDRepCredential(text, field.script)
			if !ok {
				return nil, paramsRejected(
					"Error in $.params: " + drepCredentialHelp,
				)
			}
			credentials = append(credentials, credential)
		}
	}
	slices.SortFunc(credentials, compareCredentials)
	return slices.CompactFunc(credentials, func(a, b lcommon.Credential) bool {
		return compareCredentials(a, b) == 0
	}), nil
}

// decodeDRepCredential reads a base16 hash, a key hash when it came from the
// keys list and a script hash otherwise, or a bech32 hash whose prefix says
// which it is.
func decodeDRepCredential(text string, script bool) (lcommon.Credential, bool) {
	credType := uint(lcommon.CredentialTypeAddrKeyHash)
	hash, err := hex.DecodeString(text)
	if err != nil {
		hrp, data, err := bech32.DecodeNoLimit(text)
		if err != nil {
			return lcommon.Credential{}, false
		}
		if hash, err = bech32.ConvertBits(data, 5, 8, false); err != nil {
			return lcommon.Credential{}, false
		}
		switch hrp {
		case "drep_vkh":
		case "drep_script":
			credType = lcommon.CredentialTypeScriptHash
		default:
			return lcommon.Credential{}, false
		}
	} else if script {
		credType = lcommon.CredentialTypeScriptHash
	}
	if len(hash) != lcommon.Blake2b224Size {
		return lcommon.Credential{}, false
	}
	return lcommon.Credential{
		CredType:   credType,
		Credential: lcommon.NewBlake2b224(hash),
	}, true
}

// drepSummary is one DRep as Ogmios lists it.
type drepSummary struct {
	drep         lcommon.Drep
	stake        uint64
	delegators   []lcommon.Credential
	registration *DRepRegistration
}

// encodeDelegateRepresentatives merges the three sources as Ogmios does. A
// registered DRep is listed with its stake, zero when the distribution leaves
// it out, and with its delegations or, when there are none, those its state
// records. Of the DReps with stake and no registration only the two
// predefined ones are listed, and both always are: with no stake they are
// listed with zero and no delegators, whatever the delegations say.
func encodeDelegateRepresentatives(
	dreps DelegateRepresentatives,
) ([]any, error) {
	delegations := map[string][]lcommon.Credential{}
	for _, entry := range dreps.Delegations {
		delegations[drepKey(entry.DRep)] = entry.Delegators
	}
	stake := map[string]uint64{}
	for _, entry := range dreps.Stake {
		stake[drepKey(entry.DRep)] = entry.Stake
	}
	summaries := map[string]drepSummary{}
	for i := range dreps.Registrations {
		registration := &dreps.Registrations[i]
		drep := lcommon.Drep{
			Type:       lcommon.DrepTypeAddrKeyHash,
			Credential: registration.ID.Credential[:],
		}
		if registration.ID.CredType == lcommon.CredentialTypeScriptHash {
			drep.Type = lcommon.DrepTypeScriptHash
		}
		key := drepKey(drep)
		delegators, ok := delegations[key]
		if !ok {
			delegators = registration.Delegators
		}
		summaries[key] = drepSummary{
			drep:         drep,
			stake:        stake[key],
			delegators:   delegators,
			registration: registration,
		}
	}
	for _, drepType := range []int{
		lcommon.DrepTypeAbstain, lcommon.DrepTypeNoConfidence,
	} {
		drep := lcommon.Drep{Type: drepType}
		key := drepKey(drep)
		summary := drepSummary{drep: drep}
		if amount, ok := stake[key]; ok {
			summary.stake = amount
			summary.delegators = delegations[key]
		}
		summaries[key] = summary
	}
	ordered := make([]drepSummary, 0, len(summaries))
	for _, summary := range summaries {
		ordered = append(ordered, summary)
	}
	slices.SortFunc(ordered, func(a, b drepSummary) int {
		return compareDReps(a.drep, b.drep)
	})
	encoded := make([]any, 0, len(ordered))
	for _, summary := range ordered {
		entry, err := encodeDRep(summary.drep)
		if err != nil {
			return nil, err
		}
		entry["stake"] = lovelaceUint(summary.stake)
		delegators := slices.Clone(summary.delegators)
		slices.SortFunc(delegators, compareCredentials)
		delegators = slices.CompactFunc(
			delegators,
			func(a, b lcommon.Credential) bool {
				return compareCredentials(a, b) == 0
			},
		)
		list := make([]any, 0, len(delegators))
		for _, delegator := range delegators {
			list = append(list, encodeCredentialField("credential", delegator))
		}
		entry["delegators"] = list
		if r := summary.registration; r != nil {
			entry["mandate"] = map[string]any{"epoch": r.Mandate}
			entry["deposit"] = lovelaceUint(r.Deposit)
			if r.Metadata != nil {
				entry["metadata"] = encodeAnchor(*r.Metadata)
			}
		}
		encoded = append(encoded, entry)
	}
	return encoded, nil
}

func drepKey(drep lcommon.Drep) string {
	return strconv.Itoa(drep.Type) + "/" + string(drep.Credential)
}

// compareDReps follows the ledger's derived Ord DRep, which takes the
// constructor order: key hashes, script hashes, AlwaysAbstain, then
// AlwaysNoConfidence. Unlike Credential's, it puts keys before scripts.
func compareDReps(a, b lcommon.Drep) int {
	rank := func(d lcommon.Drep) int {
		switch d.Type {
		case lcommon.DrepTypeAddrKeyHash:
			return 0
		case lcommon.DrepTypeScriptHash:
			return 1
		case lcommon.DrepTypeAbstain:
			return 2
		}
		return 3
	}
	return cmp.Or(
		cmp.Compare(rank(a), rank(b)),
		bytes.Compare(a.Credential, b.Credential),
	)
}

// dump reads the destination Ogmios would save the state to, then refuses:
// Dingo has no NewEpochState to save.
func (l *ledgerState) dump(
	_ context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	params := map[string]json.RawMessage{}
	if len(raw) > 0 && string(raw) != "null" {
		if json.Unmarshal(raw, &params) != nil || params == nil {
			return nil, paramsRejected(
				"Error in $.params: parsing dump failed, expected Object, " +
					"but encountered " + jsonKind(raw),
			)
		}
	}
	to, ok := params["to"]
	if !ok {
		return nil, paramsRejected(`Error in $.params: key "to" not found`)
	}
	if jsonKind(to) != "String" {
		return nil, paramsRejected(
			"Error in $.params.to: expected String, but encountered " +
				jsonKind(to),
		)
	}
	return nil, internalError(errLedgerDumpUnavailable)
}
