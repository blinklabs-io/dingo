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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

func seedDRepVote(
	t *testing.T,
	db *database.Database,
	proposal *models.GovernanceProposal,
	voter []byte,
	vote uint8,
	added, updated uint64,
) {
	t.Helper()
	require.NoError(t, seedDB(t, db).SetGovernanceVote(
		t.Context(),
		&models.GovernanceVote{
			ProposalID:      proposal.ID,
			VoterType:       models.VoterTypeDRep,
			VoterCredential: voter,
			Vote:            vote,
			AddedSlot:       added,
			VoteUpdatedSlot: &updated,
		},
		nil,
	))
}

func drepVoteMap(
	voter []byte,
	vote uint8,
) map[olocalstatequery.StakeCredential]lcommon.Vote {
	return map[olocalstatequery.StakeCredential]lcommon.Vote{
		{Tag: 0, Bytes: lcommon.NewBlake2b224(voter)}: lcommon.Vote(vote),
	}
}

// TestQueryShelleyGetProposalsAnswersAsTheEpochBegan pins GetProposals to the
// proposals the reference considers for ratification: the DRep pulser's
// copy, taken at the boundary that opened the epoch. A proposal submitted and
// a vote cast within the epoch appear only after the next boundary, and a
// vote changed within the epoch keeps the value it had at the boundary.
func TestQueryShelleyGetProposalsAnswersAsTheEpochBegan(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, seedDB(t, db).SetEpoch(
		200, 2, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	ls.currentEpoch = models.Epoch{EpochId: 2, StartSlot: 200}
	ls.publishSnapshotsLocked()

	before := seedProposalAt(t, db, 0x41, 100)
	seedProposalAt(t, db, 0x51, 250)
	kept := repeatedBytes(28, 0x61)
	changed := repeatedBytes(28, 0x62)
	late := repeatedBytes(28, 0x63)
	seedDRepVote(t, db, before, kept, models.VoteYes, 150, 150)
	seedDRepVote(t, db, before, changed, models.VoteYes, 160, 160)
	seedDRepVote(t, db, before, changed, models.VoteNo, 160, 270)
	seedDRepVote(t, db, before, late, models.VoteAbstain, 260, 260)

	want := map[byte]map[olocalstatequery.StakeCredential]lcommon.Vote{
		0x41: {
			{Tag: 0, Bytes: lcommon.NewBlake2b224(kept)}: lcommon.Vote(
				models.VoteYes,
			),
			{Tag: 0, Bytes: lcommon.NewBlake2b224(changed)}: lcommon.Vote(
				models.VoteYes,
			),
		},
	}
	require.Equal(t, want, proposalsAt(t, ls, QueryPoint{}))
	hash := repeatedBytes(32, 0x5a)
	seedBlockAtSlot(t, ls, 280, hash)
	require.Equal(
		t, want, proposalsAt(t, ls, QueryPoint{Slot: 280, Hash: hash}),
	)
}
