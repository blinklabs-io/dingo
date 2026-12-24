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
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

// committeeCredState is a cold credential's entry in the ledger's committee
// state: its authorized hot credential, or its resignation.
type committeeCredState struct {
	hot      *lcommon.Credential
	resigned bool
	anchor   *lcommon.GovAnchor
}

// queryShelleyCommitteeMembersState answers GetCommitteeMembersState as
// queryCommitteeMembersState does: every cold credential of the committee,
// of the committee state or of the committee the epoch's ratification
// outcome seats, restricted by the cold credential, hot credential and status
// filters, with its hot credential status, member status, term and the
// change the next boundary makes to it.
func (ls *LedgerState) queryShelleyCommitteeMembersState(
	ctx context.Context,
	q *olocalstatequery.ShelleyCommitteeMembersStateQuery,
	at QueryPoint,
	txn ledgerdb.Txn,
) (any, error) {
	txn, release := ls.readTxn(ctx, txn)
	defer release()
	at, err := ls.stateQueryPoint(txn, at)
	if err != nil {
		return nil, err
	}
	epoch, snapshot, err := ls.epochBoundarySnapshot(
		txn, at, "GetCommitteeMembersState",
	)
	if err != nil {
		return nil, err
	}
	committee, err := ls.govStateCommittee(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	current := map[olocalstatequery.StakeCredential]uint64{}
	if committee != nil {
		current = committee.Members
	}
	next, err := ls.nextEpochCommittee(ctx, at, txn, epoch, snapshot)
	if err != nil {
		return nil, err
	}
	credState, err := ls.committeeCredStates(ctx, txn, at, epoch)
	if err != nil {
		return nil, err
	}

	coldFilter := credentialSet(q.ColdCreds.Items())
	hotFilter := credentialSet(q.HotCreds.Items())
	statusFilter := make(map[olocalstatequery.MemberStatus]struct{})
	for _, status := range q.MemberStatus.Items() {
		statusFilter[olocalstatequery.MemberStatus(status)] = struct{}{}
	}
	_, unrecognized := statusFilter[olocalstatequery.MemberStatusUnrecognized]

	relevant := map[olocalstatequery.StakeCredential]struct{}{}
	add := func(cred olocalstatequery.StakeCredential) {
		if len(coldFilter) > 0 {
			if _, ok := coldFilter[cred]; !ok {
				return
			}
		}
		relevant[cred] = struct{}{}
	}
	for cred := range current {
		add(cred)
	}
	if len(statusFilter) == 0 || unrecognized {
		for cred := range credState {
			add(cred)
		}
		for cred := range next {
			add(cred)
		}
	}
	if len(hotFilter) > 0 {
		for cred := range relevant {
			state, ok := credState[cred]
			if !ok || state.hot == nil {
				delete(relevant, cred)
				continue
			}
			hot := olocalstatequery.StakeCredential{
				Tag:   uint64(state.hot.CredType),
				Bytes: state.hot.Credential,
			}
			if _, ok := hotFilter[hot]; !ok {
				delete(relevant, cred)
			}
		}
	}

	result := olocalstatequery.CommitteeMembersStateResult{
		Members: make(
			map[olocalstatequery.StakeCredential]olocalstatequery.CommitteeMemberState,
			len(relevant),
		),
		Epoch: epoch.EpochId,
	}
	if committee != nil {
		threshold := committee.Threshold
		result.Threshold = &threshold
	}
	for cred := range relevant {
		var member olocalstatequery.CommitteeMemberState
		expiry, isMember := current[cred]
		switch {
		case !isMember:
			member.Status = olocalstatequery.MemberStatusUnrecognized
		case epoch.EpochId > expiry:
			member.Status = olocalstatequery.MemberStatusExpired
		default:
			member.Status = olocalstatequery.MemberStatusActive
		}
		if len(statusFilter) > 0 {
			if _, ok := statusFilter[member.Status]; !ok {
				continue
			}
		}
		if isMember {
			member.Expiry = &expiry
		}
		switch state, ok := credState[cred]; {
		case !ok:
			member.HotCredStatus.Status = olocalstatequery.HotCredNotAuthorized
		case state.resigned:
			member.HotCredStatus.Status = olocalstatequery.HotCredResigned
			member.HotCredStatus.Anchor = state.anchor
		default:
			member.HotCredStatus.Status = olocalstatequery.HotCredAuthorized
			member.HotCredStatus.Credential = state.hot
		}
		member.NextEpochChange = nextEpochChange(
			epoch.EpochId, current, next, cred,
		)
		result.Members[cred] = member
	}
	return []any{result}, nil
}

// nextEpochChange is the change the next boundary makes to a cold
// credential, as queryCommitteeMembersState derives it.
func nextEpochChange(
	epoch uint64,
	current, next map[olocalstatequery.StakeCredential]uint64,
	cred olocalstatequery.StakeCredential,
) olocalstatequery.NextEpochChangeValue {
	curTerm, inCurrent := current[cred]
	nextTerm, inNext := next[cred]
	expiringCurrent := inCurrent && curTerm == epoch
	expiringNext := inNext && nextTerm == epoch
	switch {
	case !inCurrent && inNext:
		return olocalstatequery.NextEpochChangeValue{
			Change: olocalstatequery.NextEpochToBeEnacted,
		}
	case !inNext:
		return olocalstatequery.NextEpochChangeValue{
			Change: olocalstatequery.NextEpochToBeRemoved,
		}
	case curTerm != nextTerm && !expiringNext:
		return olocalstatequery.NextEpochChangeValue{
			Change:        olocalstatequery.NextEpochTermAdjusted,
			AdjustedEpoch: &nextTerm,
		}
	case expiringCurrent || expiringNext:
		return olocalstatequery.NextEpochChangeValue{
			Change: olocalstatequery.NextEpochToBeExpired,
		}
	default:
		return olocalstatequery.NextEpochChangeValue{
			Change: olocalstatequery.NextEpochNoChange,
		}
	}
}

// nextEpochCommittee returns the members of the committee the epoch's
// ratification outcome seats: the imported pulser's within the epoch a
// snapshot import began in, otherwise the committee the ratified actions
// leave.
func (ls *LedgerState) nextEpochCommittee(
	ctx context.Context,
	at QueryPoint,
	txn ledgerdb.Txn,
	epoch models.Epoch,
	snapshot *models.GovernanceBoundarySnapshot,
) (map[olocalstatequery.StakeCredential]uint64, error) {
	var committee *olocalstatequery.Committee
	if len(snapshot.ImportedRatifyState) > 0 {
		var state olocalstatequery.RatifyStateResult
		if _, err := cbor.Decode(snapshot.ImportedRatifyState, &state); err != nil {
			return nil, fmt.Errorf("decode imported ratify state: %w", err)
		}
		var maybe []olocalstatequery.Committee
		if _, err := cbor.Decode(state.EnactState.Committee, &maybe); err != nil {
			return nil, fmt.Errorf("decode imported enact committee: %w", err)
		}
		if len(maybe) == 1 {
			committee = &maybe[0]
		}
	} else {
		outcome, err := ls.epochRatifyOutcome(ctx, at, txn, epoch, snapshot)
		if err != nil {
			return nil, err
		}
		committee = outcome.committee
	}
	if committee == nil {
		return map[olocalstatequery.StakeCredential]uint64{}, nil
	}
	return committee.Members, nil
}

// committeeCredStates returns the ledger's committee state: for each cold
// credential, its resignation or its latest hot key authorization. The ledger
// keeps an entry across a boundary only for a member of the committee that
// boundary seats, so a member's certificates stand from the start of its term
// and any other credential's only from the start of the epoch. A resignation
// stands over any authorization, since a resigned credential cannot authorize
// another hot key.
func (ls *LedgerState) committeeCredStates(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
	epoch models.Epoch,
) (map[olocalstatequery.StakeCredential]committeeCredState, error) {
	members, auths, resignations, err := ls.committeeCertRows(ctx, txn, at)
	if err != nil {
		return nil, err
	}
	floors := make(map[olocalstatequery.StakeCredential]uint64, len(members))
	for _, member := range members {
		cred, err := committeeStakeCredential(
			member.ColdCredentialTag, member.ColdCredHash,
		)
		if err != nil {
			return nil, err
		}
		floor := member.AddedSlot
		if member.TermStartSlotSet {
			floor = member.TermStartSlot
		}
		floors[cred] = floor
	}
	floor := func(cred olocalstatequery.StakeCredential) uint64 {
		if f, ok := floors[cred]; ok {
			return f
		}
		return epoch.StartSlot
	}
	out := map[olocalstatequery.StakeCredential]committeeCredState{}
	for _, auth := range auths {
		if auth == nil {
			continue
		}
		cold, err := committeeStakeCredential(
			auth.ColdCredentialTag, auth.ColdCredential,
		)
		if err != nil {
			return nil, err
		}
		if auth.AddedSlot < floor(cold) {
			continue
		}
		hot, err := lcommon.NewBlake2b224Checked(auth.HotCredential)
		if err != nil {
			return nil, fmt.Errorf("committee hot credential: %w", err)
		}
		out[cold] = committeeCredState{hot: &lcommon.Credential{
			CredType:   uint(auth.HotCredentialTag),
			Credential: hot,
		}}
	}
	for _, resignation := range resignations {
		if resignation == nil {
			continue
		}
		cold, err := committeeStakeCredential(
			resignation.ColdCredentialTag, resignation.ColdCredential,
		)
		if err != nil {
			return nil, err
		}
		if resignation.AddedSlot < floor(cold) {
			continue
		}
		state := committeeCredState{resigned: true}
		if len(resignation.AnchorHash) > 0 {
			hash, err := lcommon.NewBlake2b256Checked(resignation.AnchorHash)
			if err != nil {
				return nil, fmt.Errorf("committee resignation anchor: %w", err)
			}
			state.anchor = &lcommon.GovAnchor{
				Url: resignation.AnchorURL, DataHash: hash,
			}
		}
		out[cold] = state
	}
	return out, nil
}

// committeeCertRows returns the seated committee members and each cold
// credential's latest hot key authorization and resignation at the query
// point.
func (ls *LedgerState) committeeCertRows(
	ctx context.Context,
	txn ledgerdb.Txn,
	at QueryPoint,
) (
	[]*models.CommitteeMember,
	[]*models.AuthCommitteeHot,
	[]*models.ResignCommitteeCold,
	error,
) {
	if at.pinned() {
		st, err := ls.committeeStateAt(txn, at)
		if err != nil {
			return nil, nil, nil, err
		}
		return pointersTo(st.SeatedMembers()),
			pointersTo(st.AuthsSince(0)),
			pointersTo(slices.Clone(st.Resigns)),
			nil
	}
	members, err := ls.ledgerDB().GetCommitteeMembers(ctx, txn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("get committee members: %w", err)
	}
	auths, err := ls.ledgerDB().GetCommitteeHotAuthorizationsSince(ctx, 0, txn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf(
			"get committee hot authorizations: %w", err,
		)
	}
	resignations, err := ls.ledgerDB().LatestCommitteeResignations(ctx, txn)
	if err != nil {
		return nil, nil, nil, fmt.Errorf(
			"get committee resignations: %w", err,
		)
	}
	return members, auths, resignations, nil
}

func committeeStakeCredential(
	tag uint8,
	hash []byte,
) (olocalstatequery.StakeCredential, error) {
	checked, err := lcommon.NewBlake2b224Checked(hash)
	if err != nil {
		return olocalstatequery.StakeCredential{}, fmt.Errorf(
			"committee credential: %w", err,
		)
	}
	return olocalstatequery.StakeCredential{
		Tag: uint64(tag), Bytes: checked,
	}, nil
}

func credentialSet(
	creds []lcommon.Credential,
) map[olocalstatequery.StakeCredential]struct{} {
	out := make(map[olocalstatequery.StakeCredential]struct{}, len(creds))
	for _, cred := range creds {
		out[olocalstatequery.StakeCredential{
			Tag:   uint64(cred.CredType),
			Bytes: cred.Credential,
		}] = struct{}{}
	}
	return out
}
