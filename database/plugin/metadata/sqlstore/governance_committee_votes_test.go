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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

func TestHasUnattributedCommitteeVotes(t *testing.T) {
	t.Parallel()
	testHasUnattributedCommitteeVotes(t, newMigratedTestStore(t))
}

// testHasUnattributedCommitteeVotes adds votes and authorizations one at a
// time and checks the answer after each: a committee vote is attributed only
// by an authorization of the same credential under the same tag.
func testHasUnattributedCommitteeVotes(t *testing.T, store *Store) {
	t.Helper()
	unattributed := func() bool {
		t.Helper()
		found, err := store.HasUnattributedCommitteeVotes(nil)
		require.NoError(t, err)
		return found
	}
	proposal := func(fill byte) *models.GovernanceProposal {
		p := &models.GovernanceProposal{
			TxHash:        bytes.Repeat([]byte{fill}, 32),
			ActionType:    6,
			ExpiresEpoch:  1000,
			AnchorHash:    bytes.Repeat([]byte{0x01}, 32),
			ReturnAddress: append([]byte{0xe0}, bytes.Repeat([]byte{0x02}, 28)...),
			GovActionCbor: []byte{0x81, 0x06},
			AddedSlot:     10,
		}
		require.NoError(t, store.SetGovernanceProposal(p, nil))
		return p
	}
	vote := func(p *models.GovernanceProposal, voterType, tag uint8, cred []byte) {
		t.Helper()
		require.NoError(t, store.SetGovernanceVote(&models.GovernanceVote{
			ProposalID:         p.ID,
			VoterType:          voterType,
			VoterCredentialTag: tag,
			VoterCredential:    cred,
			Vote:               models.VoteYes,
			AddedSlot:          100,
		}, nil))
	}
	certificate := 0
	authorize := func(tag uint8, hot []byte) {
		t.Helper()
		certificate++
		_, err := store.writeDB.Exec(
			store.dialect.Rebind(`
INSERT INTO auth_committee_hot (
    cold_credential_tag, cold_credential, hot_credential_tag,
    host_credential, certificate_id, added_slot
) VALUES (?, ?, ?, ?, ?, ?)`),
			0, bytes.Repeat([]byte{0xc0}, 28), tag, hot, certificate, 1,
		)
		require.NoError(t, err)
	}
	first, second := proposal(0x11), proposal(0x22)
	hot := bytes.Repeat([]byte{0x41}, 28)
	script := bytes.Repeat([]byte{0x42}, 28)

	require.False(t, unattributed(), "no votes")
	authorize(0, bytes.Repeat([]byte{0x40}, 28))
	require.False(t, unattributed(), "an authorization without votes")
	vote(first, models.VoterTypeDRep, 0, hot)
	vote(first, models.VoterTypeSPO, 0, script)
	require.False(t, unattributed(), "only DRep and pool votes")

	vote(first, models.VoterTypeCC, 0, hot)
	vote(second, models.VoterTypeCC, 0, hot)
	require.True(t, unattributed(), "a committee voter never authorized")
	authorize(1, hot)
	require.True(t, unattributed(), "the voter's hash authorized as a script")
	authorize(0, nil)
	require.True(t, unattributed(), "an authorization without a hot credential")
	authorize(0, hot)
	require.False(t, unattributed(), "the voter authorized")
	authorize(0, hot)
	require.False(t, unattributed(), "the voter authorized twice")

	vote(second, models.VoterTypeCC, 1, script)
	require.True(t, unattributed(), "a script voter never authorized")
	authorize(1, script)
	require.False(t, unattributed(), "the script voter authorized")

	dropped := proposal(0x33)
	_, err := store.writeDB.Exec(
		store.dialect.Rebind(
			"UPDATE governance_proposal SET deleted_slot = ? WHERE id = ?",
		),
		50, dropped.ID,
	)
	require.NoError(t, err)
	vote(dropped, models.VoterTypeCC, 0, bytes.Repeat([]byte{0x43}, 28))
	require.True(t, unattributed(), "a voter on a deleted proposal")
}
