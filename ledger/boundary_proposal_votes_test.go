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
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// votesFixtureReader serves committed vote rows by proposal and honours a
// rollback ceiling the way the set does: a row added after it is gone.
type votesFixtureReader struct {
	GovernanceReader
	rows map[string][]models.GovernanceVote
}

func (r votesFixtureReader) VotesAt(
	txHash []byte,
	actionIndex uint32,
	at *uint64,
) ([]models.GovernanceVote, error) {
	var out []models.GovernanceVote
	for _, v := range r.rows[govKey(txHash, actionIndex)] {
		if at != nil && v.AddedSlot > *at {
			continue
		}
		out = append(out, v)
	}
	return out, nil
}

func fixtureVote(voter byte, slot uint64, vote uint8) models.GovernanceVote {
	return models.GovernanceVote{
		VoterType:       models.VoterTypeDRep,
		VoterCredential: []byte{voter},
		Vote:            vote,
		AddedSlot:       slot,
	}
}

func stagedVote(
	tx byte,
	idx uint32,
	slot uint64,
	v models.GovernanceVote,
) VoteChange {
	return VoteChange{
		Slot: slot, TxHash: []byte{tx}, ActionIndex: idx, Vote: v,
	}
}

// The boundary reads every live proposal's votes with one fold of the staged
// batches. The result must be, proposal by proposal, what the per-proposal
// read returns, with staged votes laid on the committed rows and a staged
// rollback dropping what it undoes.
func TestVotesViewByProposalMatchesThePerProposalRead(t *testing.T) {
	t.Parallel()
	proposals := []*models.GovernanceProposal{
		{TxHash: []byte{1}, ActionIndex: 0},
		{TxHash: []byte{1}, ActionIndex: 1},
		{TxHash: []byte{2}, ActionIndex: 0},
		{TxHash: []byte{3}, ActionIndex: 0}, // no votes anywhere
		nil,
	}
	reader := votesFixtureReader{rows: map[string][]models.GovernanceVote{
		govKey([]byte{1}, 0): {fixtureVote(10, 40, 1), fixtureVote(11, 160, 1)},
		govKey([]byte{1}, 1): {fixtureVote(10, 45, 0)},
		govKey([]byte{2}, 0): {fixtureVote(12, 50, 2)},
	}}
	ls := overlayLedger(
		&utxoSetBatch{votes: []VoteChange{
			// A new voter, and a change of an existing voter's vote.
			stagedVote(1, 0, 60, fixtureVote(13, 60, 1)),
			stagedVote(1, 0, 70, fixtureVote(10, 40, 0)),
			stagedVote(1, 1, 70, fixtureVote(14, 70, 2)),
			stagedVote(2, 0, 80, fixtureVote(15, 80, 1)),
			// Cast after the rollback target: undone with it.
			stagedVote(2, 0, 150, fixtureVote(16, 150, 1)),
		}},
		rollbackBatch(100),
		&utxoSetBatch{votes: []VoteChange{
			stagedVote(1, 0, 110, fixtureVote(10, 40, 2)),
			stagedVote(3, 0, 120, fixtureVote(17, 120, 1)),
		}},
	)

	got, err := ls.votesViewByProposal(reader, nil, proposals)
	require.NoError(t, err)
	require.Len(t, got, 4)
	for _, p := range proposals {
		if p == nil {
			continue
		}
		want, err := ls.votesView(reader, nil, p.TxHash, p.ActionIndex)
		require.NoError(t, err)
		key := govKey(p.TxHash, p.ActionIndex)
		order := func(a, b models.GovernanceVote) int {
			return slices.Compare(a.VoterCredential, b.VoterCredential)
		}
		slices.SortFunc(want, order)
		slices.SortFunc(got[key], order)
		require.Equal(
			t, want, got[key],
			fmt.Sprintf("votes on %x#%d", p.TxHash, p.ActionIndex),
		)
	}
	// The oracle must bite: the rows it compares are not all empty, the
	// rolled-back vote is gone and the later change to voter 10 stands.
	creds := func(rows []models.GovernanceVote) (out []byte) {
		for _, v := range rows {
			out = append(out, v.VoterCredential[0])
		}
		slices.Sort(out)
		return out
	}
	require.Equal(t, []byte{10, 13}, creds(got[govKey([]byte{1}, 0)]))
	require.Equal(t, []byte{12, 15}, creds(got[govKey([]byte{2}, 0)]))
	require.Equal(t, []byte{17}, creds(got[govKey([]byte{3}, 0)]))
	for _, v := range got[govKey([]byte{1}, 0)] {
		if v.VoterCredential[0] == 10 {
			require.Equal(t, uint8(2), v.Vote)
		}
	}
}
