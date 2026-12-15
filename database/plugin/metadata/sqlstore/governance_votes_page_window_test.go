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

package sqlstore

import (
	"bytes"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// TestGetGovernanceVotesPage_CommitteePages pages every committee cast, and
// those a cold credential authorized, at every page size and offset in both
// orders, with several casts sharing a slot so that a page boundary splits
// a slot. Each page must be the matching slice of the full ledger order.
func TestGetGovernanceVotesPage_CommitteePages(t *testing.T) {
	t.Parallel()
	testVotesPageCommitteePages(t, newMigratedTestStore(t))
}

func testVotesPageCommitteePages(t *testing.T, store *Store) {
	t.Helper()

	proposal := func(fill byte, slot uint64) *models.GovernanceProposal {
		p := &models.GovernanceProposal{
			TxHash:        bytes.Repeat([]byte{fill}, 32),
			ActionType:    6,
			ExpiresEpoch:  1000,
			AnchorHash:    bytes.Repeat([]byte{0x01}, 32),
			ReturnAddress: append([]byte{0xe0}, bytes.Repeat([]byte{0x02}, 28)...),
			GovActionCbor: []byte{0x81, 0x06},
			AddedSlot:     slot,
		}
		require.NoError(t, store.SetGovernanceProposal(p, nil))
		return p
	}
	first, second, dropped := proposal(0x11, 10), proposal(0x22, 11), proposal(0x33, 12)
	_, err := store.writeDB.Exec(
		store.dialect.Rebind(
			"UPDATE governance_proposal SET deleted_slot = ? WHERE id = ?",
		),
		50, dropped.ID,
	)
	require.NoError(t, err)

	type cast struct {
		slot uint64
		tag  uint8
		cred []byte
	}
	vote := func(p *models.GovernanceProposal, voterType, tag uint8, cred []byte, slot uint64) {
		require.NoError(t, store.SetGovernanceVote(&models.GovernanceVote{
			ProposalID:         p.ID,
			VoterType:          voterType,
			VoterCredentialTag: tag,
			VoterCredential:    cred,
			Vote:               models.VoteYes,
			AddedSlot:          slot,
		}, nil))
	}
	const coldTag = uint8(0)
	cold := bytes.Repeat([]byte{0xc0}, 28)
	authorize := func(tag uint8, hot []byte, certificateID uint64) {
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`
INSERT INTO auth_committee_hot (
    cold_credential_tag, cold_credential, hot_credential_tag,
    host_credential, certificate_id, added_slot
) VALUES (?, ?, ?, ?, ?, ?)`),
			coldTag, cold, tag, hot, certificateID, 1,
		)
		require.NoError(t, err)
	}

	var all, authorized []cast
	// Written newest slot first, so recording order follows neither order.
	for i := 13; i >= 0; i-- {
		c := cast{
			slot: 100 + uint64(i/3)*10,
			tag:  uint8(i % 2),
			cred: bytes.Repeat([]byte{byte(0x40 + i)}, 28),
		}
		p := first
		if i%3 == 1 {
			p = second
		}
		vote(p, models.VoterTypeCC, c.tag, c.cred, c.slot)
		all = append(all, c)
		if i%3 == 0 {
			// Authorized twice, which must not list its casts twice.
			authorize(c.tag, c.cred, uint64(2*i))
			authorize(c.tag, c.cred, uint64(2*i+1))
			authorized = append(authorized, c)
		}
	}
	// Excluded: other voter kinds, a dropped proposal, and a credential
	// authorized by the cold one under the other tag.
	vote(first, models.VoterTypeDRep, 0, bytes.Repeat([]byte{0x01}, 28), 105)
	vote(first, models.VoterTypeSPO, 0, bytes.Repeat([]byte{0x02}, 28), 125)
	vote(dropped, models.VoterTypeCC, 0, bytes.Repeat([]byte{0x03}, 28), 115)
	// The committee total subtracts the excluded casts, not votes, and a
	// tombstone is not a cast: recast the DRep vote and then delete it with
	// a deregistration, and recast the vote on the dropped proposal.
	recast := func(p *models.GovernanceProposal, voterType uint8, cred []byte, added, slot uint64) {
		require.NoError(t, store.SetGovernanceVote(&models.GovernanceVote{
			ProposalID:      p.ID,
			VoterType:       voterType,
			VoterCredential: cred,
			Vote:            models.VoteNo,
			AddedSlot:       added,
			VoteUpdatedSlot: &slot,
		}, nil))
	}
	recast(first, models.VoterTypeDRep, bytes.Repeat([]byte{0x01}, 28), 105, 135)
	_, err = store.DeleteGovernanceVotesForDrep(
		0, bytes.Repeat([]byte{0x01}, 28), 1, 140, nil,
	)
	require.NoError(t, err)
	recast(dropped, models.VoterTypeCC, bytes.Repeat([]byte{0x03}, 28), 115, 118)
	// Cast 2 votes under a key credential; a script one of its hash is
	// authorized.
	authorize(1, bytes.Repeat([]byte{0x42}, 28), 99)

	ledgerOrder := func(a, b cast) int {
		if a.slot != b.slot {
			if a.slot < b.slot {
				return -1
			}
			return 1
		}
		if a.tag != b.tag {
			// A script credential before a key.
			return int(b.tag) - int(a.tag)
		}
		return bytes.Compare(a.cred, b.cred)
	}
	slices.SortFunc(all, ledgerOrder)
	slices.SortFunc(authorized, ledgerOrder)

	committee := uint8(models.VoterTypeCC)
	for _, tc := range []struct {
		name   string
		filter models.GovernanceVoteFilter
		want   []cast
	}{
		{"committee", models.GovernanceVoteFilter{VoterType: &committee}, all},
		{"authorized", models.GovernanceVoteFilter{
			VoterType: &committee,
			AuthorizedBy: &models.CommitteeCredential{
				CredentialTag: coldTag, Credential: cold,
			},
		}, authorized},
	} {
		for _, order := range []string{"asc", "desc"} {
			want := slices.Clone(tc.want)
			if order == "desc" {
				slices.Reverse(want)
			}
			for limit := 1; limit <= 5; limit++ {
				for offset := 0; offset <= len(want); offset++ {
					rows, total, err := store.GetGovernanceVotesPage(
						tc.filter, limit, offset, order, nil,
					)
					require.NoError(t, err)
					require.Equal(t, len(want), total, tc.name)
					page := want[min(offset, len(want)):min(offset+limit, len(want))]
					require.Len(t, rows, len(page),
						"%s %s limit %d offset %d", tc.name, order, limit, offset)
					for i, row := range rows {
						require.Equal(t, page[i].slot, row.CastSlot,
							"%s %s limit %d offset %d row %d", tc.name, order, limit, offset, i)
						require.Equal(t, page[i].cred, row.Vote.VoterCredential,
							"%s %s limit %d offset %d row %d", tc.name, order, limit, offset, i)
					}
				}
			}
		}
	}

	// With no filter at all, the total holds every kind's live casts: the
	// committee's, both DRep casts but not the tombstone, and the SPO cast,
	// and none on the dropped proposal.
	rows, total, err := store.GetGovernanceVotesPage(
		models.GovernanceVoteFilter{}, 100, 0, "asc", nil,
	)
	require.NoError(t, err)
	require.Equal(t, len(all)+3, total)
	require.Len(t, rows, total)
	for _, row := range rows {
		require.NotEqual(t, dropped.ID, row.Vote.ProposalID)
	}
}
