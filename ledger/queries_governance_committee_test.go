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
	"encoding/hex"
	"math/big"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

func committeeMembersStateQuery(
	cold, hot []lcommon.Credential,
	statuses []int,
) *olocalstatequery.ShelleyCommitteeMembersStateQuery {
	if cold == nil {
		cold = []lcommon.Credential{}
	}
	if hot == nil {
		hot = []lcommon.Credential{}
	}
	if statuses == nil {
		statuses = []int{}
	}
	return &olocalstatequery.ShelleyCommitteeMembersStateQuery{
		ColdCreds:    cbor.NewSetType(cold, true),
		HotCreds:     cbor.NewSetType(hot, true),
		MemberStatus: cbor.NewSetType(statuses, true),
	}
}

// TestQueryShelleyCommitteeMembersState follows queryCommitteeMembersState:
// the committee's members and every cold credential of the committee state,
// with each one's hot credential status, member status against the current
// epoch, term and next-boundary change. A member's authorization stands from
// the start of its term; one for a credential outside the committee only
// within the epoch, since each boundary keeps only the committee's entries.
func TestQueryShelleyCommitteeMembersState(t *testing.T) {
	t.Parallel()

	epoch := models.Epoch{
		EpochId: 1, StartSlot: 100, EraId: eras.ConwayEraDesc.Id,
	}
	ls, db := newGovStateLedger(t, epoch)
	active, resigned, expired := stakeCred28(0xa1), stakeCred28(0xb1),
		stakeCred28(0xc1)
	visitor, stale := stakeCred28(0xd1), stakeCred28(0xe1)
	member := func(cold []byte, expires uint64) *models.CommitteeMember {
		return &models.CommitteeMember{
			ColdCredHash: cold, ExpiresEpoch: expires, AddedSlot: 10,
			TermStartSlot: 10, TermStartSlotSet: true,
		}
	}
	require.NoError(t, seedDB(t, db).SetCommitteeMembers(t.Context(),
		[]*models.CommitteeMember{
			member(active, 5), member(resigned, 1), member(expired, 0),
		}, nil,
	))
	require.NoError(t, seedDB(t, db).SetCommitteeQuorum(
		t.Context(), big.NewRat(2, 3), 10, nil,
	))
	auth := func(tag uint8, cold []byte, hot byte, slot uint64) CommitteeChange {
		return CommitteeChange{Slot: slot, Auth: &models.AuthCommitteeHot{
			ColdCredentialTag: tag,
			ColdCredential:    cold,
			HotCredential:     stakeCred28(hot),
			CertificateID:     uint(slot),
			AddedSlot:         slot,
		}}
	}
	fxSeed(t, db, LedgerChanges{Committee: []CommitteeChange{
		auth(0, active, 0x11, 20),
		auth(0, resigned, 0x12, 25),
		{Slot: 30, Resign: &models.ResignCommitteeCold{
			ColdCredential: resigned,
			AnchorURL:      "https://example.com/resign.txt",
			AnchorHash:     repeatedBytes(32, 0x13),
			CertificateID:  30,
			AddedSlot:      30,
		}},
		auth(0, expired, 0x14, 5),
		auth(1, visitor, 0x15, 150),
		auth(0, stale, 0x16, 50),
	}})
	recordGovStateBoundary(t, ls)

	query := func(
		q *olocalstatequery.ShelleyCommitteeMembersStateQuery,
	) (string, olocalstatequery.CommitteeMembersStateResult) {
		wire := queryWire(t, ls, q)
		raw, err := hex.DecodeString(wire)
		require.NoError(t, err)
		var reply struct {
			cbor.StructAsArray
			State olocalstatequery.CommitteeMembersStateResult
		}
		_, err = cbor.Decode(raw, &reply)
		require.NoError(t, err)
		// Decoding keeps each hot credential's bytes, which a constructed
		// credential does not carry.
		for _, member := range reply.State.Members {
			if member.HotCredStatus.Credential != nil {
				member.HotCredStatus.Credential.SetCbor(nil)
			}
		}
		return wire, reply.State
	}
	cred := func(tag uint64, hash []byte) olocalstatequery.StakeCredential {
		return olocalstatequery.StakeCredential{
			Tag: tag, Bytes: lcommon.NewBlake2b224(hash),
		}
	}
	hot := func(marker byte) *lcommon.Credential {
		return &lcommon.Credential{
			CredType: 0, Credential: lcommon.NewBlake2b224(stakeCred28(marker)),
		}
	}
	term := func(e uint64) *uint64 { return &e }
	anchor := &lcommon.GovAnchor{Url: "https://example.com/resign.txt"}
	copy(anchor.DataHash[:], repeatedBytes(32, 0x13))

	wire, state := query(committeeMembersStateQuery(nil, nil, nil))
	// Credential's Ord puts the script-hash visitor first.
	require.True(t, strings.HasPrefix(
		wire, "8183a4"+"8201581c"+strings.Repeat("d1", 28),
	), wire)
	require.Equal(t, uint64(1), state.Epoch)
	require.NotNil(t, state.Threshold)
	require.Equal(t, big.NewRat(2, 3), state.Threshold.Rat)
	require.Equal(t,
		map[olocalstatequery.StakeCredential]olocalstatequery.CommitteeMemberState{
			cred(0, active): {
				HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
					Status: olocalstatequery.HotCredAuthorized, Credential: hot(0x11),
				},
				Status: olocalstatequery.MemberStatusActive,
				Expiry: term(5),
				NextEpochChange: olocalstatequery.NextEpochChangeValue{
					Change: olocalstatequery.NextEpochNoChange,
				},
			},
			cred(0, resigned): {
				HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
					Status: olocalstatequery.HotCredResigned, Anchor: anchor,
				},
				Status: olocalstatequery.MemberStatusActive,
				Expiry: term(1),
				NextEpochChange: olocalstatequery.NextEpochChangeValue{
					Change: olocalstatequery.NextEpochToBeExpired,
				},
			},
			cred(0, expired): {
				HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
					Status: olocalstatequery.HotCredNotAuthorized,
				},
				Status: olocalstatequery.MemberStatusExpired,
				Expiry: term(0),
				NextEpochChange: olocalstatequery.NextEpochChangeValue{
					Change: olocalstatequery.NextEpochNoChange,
				},
			},
			cred(1, visitor): {
				HotCredStatus: olocalstatequery.HotCredAuthStatusValue{
					Status: olocalstatequery.HotCredAuthorized, Credential: hot(0x15),
				},
				Status: olocalstatequery.MemberStatusUnrecognized,
				NextEpochChange: olocalstatequery.NextEpochChangeValue{
					Change: olocalstatequery.NextEpochToBeRemoved,
				},
			},
		},
		state.Members,
	)

	// Only Unrecognized: the credential outside the committee.
	_, state = query(committeeMembersStateQuery(nil, nil, []int{
		int(olocalstatequery.MemberStatusUnrecognized),
	}))
	require.Len(t, state.Members, 1)
	require.Contains(t, state.Members, cred(1, visitor))
	// Only Active: the members, not the committee state's other entries.
	_, state = query(committeeMembersStateQuery(nil, nil, []int{
		int(olocalstatequery.MemberStatusActive),
	}))
	require.Len(t, state.Members, 2)
	// By hot credential.
	_, state = query(committeeMembersStateQuery(nil, []lcommon.Credential{
		*hot(0x11),
	}, nil))
	require.Len(t, state.Members, 1)
	require.Contains(t, state.Members, cred(0, active))
	// By cold credential.
	_, state = query(committeeMembersStateQuery([]lcommon.Credential{{
		CredType: 0, Credential: lcommon.NewBlake2b224(expired),
	}}, nil, nil))
	require.Len(t, state.Members, 1)
	require.Contains(t, state.Members, cred(0, expired))
}

func TestNextEpochChange(t *testing.T) {
	t.Parallel()

	a := olocalstatequery.StakeCredential{Bytes: lcommon.NewBlake2b224(stakeCred28(1))}
	term := func(e uint64) *uint64 { return &e }
	for _, tc := range []struct {
		name          string
		current, next map[olocalstatequery.StakeCredential]uint64
		want          olocalstatequery.NextEpochChangeValue
	}{
		{"enacted", nil, map[olocalstatequery.StakeCredential]uint64{a: 9},
			olocalstatequery.NextEpochChangeValue{Change: olocalstatequery.NextEpochToBeEnacted}},
		{"removed", map[olocalstatequery.StakeCredential]uint64{a: 9}, nil,
			olocalstatequery.NextEpochChangeValue{Change: olocalstatequery.NextEpochToBeRemoved}},
		{"adjusted", map[olocalstatequery.StakeCredential]uint64{a: 9},
			map[olocalstatequery.StakeCredential]uint64{a: 12},
			olocalstatequery.NextEpochChangeValue{
				Change: olocalstatequery.NextEpochTermAdjusted, AdjustedEpoch: term(12),
			}},
		{"adjusted to expire", map[olocalstatequery.StakeCredential]uint64{a: 9},
			map[olocalstatequery.StakeCredential]uint64{a: 5},
			olocalstatequery.NextEpochChangeValue{Change: olocalstatequery.NextEpochToBeExpired}},
		{"expiring", map[olocalstatequery.StakeCredential]uint64{a: 5},
			map[olocalstatequery.StakeCredential]uint64{a: 5},
			olocalstatequery.NextEpochChangeValue{Change: olocalstatequery.NextEpochToBeExpired}},
		{"unchanged", map[olocalstatequery.StakeCredential]uint64{a: 9},
			map[olocalstatequery.StakeCredential]uint64{a: 9},
			olocalstatequery.NextEpochChangeValue{Change: olocalstatequery.NextEpochNoChange}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, nextEpochChange(5, tc.current, tc.next, a))
		})
	}
}
