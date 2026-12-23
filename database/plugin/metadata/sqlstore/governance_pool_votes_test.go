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

// DeleteGovernanceVotesForPools soft-deletes only the retiring pools' votes on
// proposals still open at the epoch, and a rollback below the deletion slot
// restores them.
func TestDeleteGovernanceVotesForPoolsRollback(t *testing.T) {
	t.Parallel()

	store := newMigratedSQLiteStore(t)
	retiring := bytes.Repeat([]byte{0x41}, 28)
	staying := bytes.Repeat([]byte{0x42}, 28)
	enactedEpoch := uint64(4)
	enactedSlot := uint64(30)
	proposals := []*models.GovernanceProposal{
		{TxHash: bytes.Repeat([]byte{0x51}, 32), ExpiresEpoch: 10, AddedSlot: 5},
		{TxHash: bytes.Repeat([]byte{0x52}, 32), ExpiresEpoch: 10, EnactedEpoch: &enactedEpoch, EnactedSlot: &enactedSlot, AddedSlot: 6},
		{TxHash: bytes.Repeat([]byte{0x53}, 32), ExpiresEpoch: 3, AddedSlot: 7},
		// Expires in the ended epoch itself: still open, so its vote goes.
		{TxHash: bytes.Repeat([]byte{0x54}, 32), ExpiresEpoch: 5, AddedSlot: 8},
		// Expired one epoch before: closed, so its vote stays.
		{TxHash: bytes.Repeat([]byte{0x55}, 32), ExpiresEpoch: 4, AddedSlot: 9},
	}
	for _, p := range proposals {
		require.NoError(t, store.SetGovernanceProposal(p, nil))
	}
	cast := func(proposalID uint, voterType uint8, credential []byte) {
		slot := uint64(20)
		require.NoError(t, store.SetGovernanceVote(&models.GovernanceVote{
			ProposalID:      proposalID,
			VoterType:       voterType,
			VoterCredential: credential,
			Vote:            models.VoteYes,
			AddedSlot:       slot,
		}, nil))
	}
	for _, p := range proposals {
		cast(p.ID, models.VoterTypeSPO, retiring)
	}
	cast(proposals[0].ID, models.VoterTypeSPO, staying)
	cast(proposals[0].ID, models.VoterTypeDRep, retiring)

	deleted, err := store.DeleteGovernanceVotesForPools(
		[][]byte{retiring}, 5, 100, nil,
	)
	require.NoError(t, err)
	require.Equal(t, 2, deleted, "only the open proposals' retiring-pool votes")

	open, err := store.GetGovernanceVotes(proposals[0].ID, nil)
	require.NoError(t, err)
	require.Len(t, open, 2)
	for _, v := range open {
		if v.VoterType == models.VoterTypeSPO {
			require.Equal(t, staying, v.VoterCredential)
		}
	}
	atBoundary, err := store.GetGovernanceVotes(proposals[3].ID, nil)
	require.NoError(t, err)
	require.Empty(t, atBoundary,
		"a proposal expiring in the ended epoch is still open")
	for _, i := range []int{1, 2, 4} {
		votes, err := store.GetGovernanceVotes(proposals[i].ID, nil)
		require.NoError(t, err)
		require.Len(t, votes, 1, "closed proposals keep their votes")
	}

	require.NoError(t, store.DeleteGovernanceVotesAfterSlot(99, nil))
	restored, err := store.GetGovernanceVotes(proposals[0].ID, nil)
	require.NoError(t, err)
	require.Len(t, restored, 3, "rollback below the boundary restores the vote")
	restoredBoundary, err := store.GetGovernanceVotes(proposals[3].ID, nil)
	require.NoError(t, err)
	require.Len(t, restoredBoundary, 1, "rollback restores the boundary vote")
}
