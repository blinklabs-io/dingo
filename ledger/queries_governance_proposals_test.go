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
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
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

// seedDeletedVote stores a vote cast at slot 150 and soft-deleted at deleted.
func seedDeletedVote(
	t *testing.T,
	db *database.Database,
	proposal *models.GovernanceProposal,
	voterType uint8,
	voter []byte,
	deleted uint64,
) {
	t.Helper()
	slot := uint64(150)
	require.NoError(t, seedDB(t, db).SetGovernanceVote(
		t.Context(),
		&models.GovernanceVote{
			ProposalID:      proposal.ID,
			VoterType:       voterType,
			VoterCredential: voter,
			Vote:            models.VoteYes,
			AddedSlot:       slot,
			VoteUpdatedSlot: &slot,
			DeletedSlot:     &deleted,
		},
		nil,
	))
}

func startEpochTwo(
	t *testing.T,
	db *database.Database,
	ls *LedgerState,
) {
	t.Helper()
	require.NoError(t, seedDB(t, db).SetEpoch(
		200, 2, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	ls.currentEpoch = models.Epoch{EpochId: 2, StartSlot: 200}
	ls.publishSnapshotsLocked()
}

func proposalStateAt(
	t *testing.T,
	ls *LedgerState,
) olocalstatequery.GovActionState {
	t.Helper()
	seedBlockAtSlot(t, ls, 280, repeatedBytes(32, 0x5a))
	result, err := ls.queryShelleyGetProposals(
		t.Context(), nil, QueryPoint{}, nil,
	)
	require.NoError(t, err)
	proposals, ok := result.([]any)[0].(olocalstatequery.ProposalsResult)
	require.True(t, ok)
	require.Len(t, proposals, 1)
	return proposals[0]
}

// TestQueryShelleyGetProposalsDropsAnSPOVoteDeletedAtTheEpochStart pins that
// an SPO vote soft-deleted at the epoch's first slot, as the Dijkstra pool
// reap deletes a retiring pool's vote, is not in the epoch's answer, while
// one deleted in the slot before the next boundary still is.
func TestQueryShelleyGetProposalsDropsAnSPOVoteDeletedAtTheEpochStart(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	startEpochTwo(t, db, ls)
	before := seedProposalAt(t, db, 0x41, 100)
	atStart := repeatedBytes(28, 0x62)
	inEpoch := repeatedBytes(28, 0x63)
	seedDeletedVote(t, db, before, models.VoterTypeSPO, atStart, 200)
	seedDeletedVote(t, db, before, models.VoterTypeSPO, inEpoch, 250)

	got := proposalStateAt(t, ls).SPOVotes
	require.Equal(t, map[lcommon.Blake2b224]lcommon.Vote{
		lcommon.NewBlake2b224(inEpoch): lcommon.Vote(models.VoteYes),
	}, got)
}

// TestQueryShelleyGetProposalsKeepsADRepVoteDeletedAtTheEpochStart pins that
// a DRep vote stamped with the epoch's first slot, as a ledger-state import
// or a deregistration in the block at that slot leaves one, was held when the
// epoch began and stays in its answer, while one deleted before it does not.
func TestQueryShelleyGetProposalsKeepsADRepVoteDeletedAtTheEpochStart(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	startEpochTwo(t, db, ls)
	before := seedProposalAt(t, db, 0x41, 100)
	atStart := repeatedBytes(28, 0x62)
	earlier := repeatedBytes(28, 0x63)
	seedDeletedVote(t, db, before, models.VoterTypeDRep, atStart, 200)
	seedDeletedVote(t, db, before, models.VoterTypeDRep, earlier, 199)

	got := proposalStateAt(t, ls).DRepVotes
	require.Equal(t, drepVoteMap(atStart, models.VoteYes), got)
}

// TestQueryShelleyGetProposalsRefusesAVoteWithoutItsBoundaryValue pins that a
// vote cast before the epoch and changed within it, whose value at the
// epoch's start the state journal does not hold, fails the query rather than
// dropping the vote.
func TestQueryShelleyGetProposalsRefusesAVoteWithoutItsBoundaryValue(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, seedDB(t, db).SetEpoch(
		200, 2, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	ls.currentEpoch = models.Epoch{EpochId: 2, StartSlot: 200}
	ls.publishSnapshotsLocked()
	before := seedProposalAt(t, db, 0x41, 100)
	seedBlockAtSlot(t, ls, 180, repeatedBytes(32, 0x5b))
	// Written once, at its change, as a snapshot import writes a vote changed
	// within the epoch: the journal holds no value of it before then.
	seedDRepVote(
		t, db, before, repeatedBytes(28, 0x62), models.VoteNo, 160, 270,
	)
	seedBlockAtSlot(t, ls, 280, repeatedBytes(32, 0x5a))

	_, err := ls.queryShelleyGetProposals(t.Context(), nil, QueryPoint{}, nil)
	require.ErrorIs(t, err, ErrQueryNotAnswered)
}

// TestQueryShelleyGetProposalsReadsOnlyTheSelectedProposalsVotes pins that
// GetProposals filtered to one action reads that action's votes alone, not
// every vote row of every proposal.
func TestQueryShelleyGetProposalsReadsOnlyTheSelectedProposalsVotes(
	t *testing.T,
) {
	t.Parallel()

	db := newTestDB(t)
	ls := newPoolDistr2Ledger(t, db)
	require.NoError(t, seedDB(t, db).SetEpoch(
		200, 2, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
	))
	ls.currentEpoch = models.Epoch{EpochId: 2, StartSlot: 200}
	ls.publishSnapshotsLocked()
	wanted := seedProposalAt(t, db, 0x41, 100)
	other := seedProposalAt(t, db, 0x51, 110)
	voter := repeatedBytes(28, 0x61)
	seedDRepVote(t, db, wanted, voter, models.VoteYes, 150, 150)
	seedDRepVote(t, db, other, voter, models.VoteNo, 150, 150)
	ls.ldb = &blindStore{
		LedgerDB: stagingLedgerDB{LedgerDB: dbadapter.New(db), ls: ls},
		denied:   map[string]bool{"GetAllGovernanceVotes": true},
	}

	id, err := lcommon.NewGovActionId(wanted.TxHash, wanted.ActionIndex)
	require.NoError(t, err)
	result, err := ls.queryShelleyGetProposals(
		t.Context(), []lcommon.GovActionId{id}, QueryPoint{}, nil,
	)
	require.NoError(t, err)
	proposals, ok := result.([]any)[0].(olocalstatequery.ProposalsResult)
	require.True(t, ok)
	require.Len(t, proposals, 1)
	require.Equal(t, id, proposals[0].Id)
	require.Equal(t, drepVoteMap(voter, models.VoteYes), proposals[0].DRepVotes)
}

// GetProposals writes its proposal list with the ledger's length rule: a
// definite header up to 23 proposals and an indefinite one above, as
// cardano-node does.
func TestQueryShelleyGetProposalsListUsesLedgerLengthHeader(t *testing.T) {
	t.Parallel()
	for _, n := range []int{ledgerLengthThreshold, ledgerLengthThreshold + 1} {
		db := newTestDB(t)
		ls := newPoolDistr2Ledger(t, db)
		require.NoError(t, seedDB(t, db).SetEpoch(
			200, 2, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 100, nil,
		))
		ls.currentEpoch = models.Epoch{EpochId: 2, StartSlot: 200}
		ls.publishSnapshotsLocked()
		var first *models.GovernanceProposal
		for i := range n {
			proposal := seedProposalAt(t, db, byte(0x10+i), 100)
			if first == nil {
				first = proposal
			}
		}

		got, err := ls.Query(t.Context(), shelleyLeafQuery(
			&olocalstatequery.ShelleyGetProposalsQuery{
				ActionIds: cbor.NewSetType([]lcommon.GovActionId{}, true),
			},
		), QueryPoint{})
		require.NoError(t, err)
		wire := encodeReply(t, got)
		require.Equal(t, byte(0x81), wire[0])
		if n > ledgerLengthThreshold {
			require.Equalf(t, byte(0x9f), wire[1],
				"%d proposals need an indefinite header", n)
			require.Equal(t, byte(0xff), wire[len(wire)-1])
		} else {
			require.Equalf(t, byte(0x80|n), wire[1],
				"%d proposals keep a definite header", n)
		}
		// ProposalsResult decodes the reply's one-element wrapper itself.
		var decoded olocalstatequery.ProposalsResult
		_, err = cbor.Decode(wire, &decoded)
		require.NoError(t, err)
		require.Len(t, decoded, n)

		// A filter naming one proposal answers a one-element list, as the
		// gouroboros result encodes it.
		id, err := lcommon.NewGovActionId(first.TxHash, first.ActionIndex)
		require.NoError(t, err)
		filter := []lcommon.GovActionId{id}
		got, err = ls.Query(t.Context(), shelleyLeafQuery(
			&olocalstatequery.ShelleyGetProposalsQuery{
				ActionIds: cbor.NewSetType(filter, true),
			},
		), QueryPoint{})
		require.NoError(t, err)
		direct, err := ls.queryShelleyGetProposals(
			t.Context(), filter, QueryPoint{}, nil,
		)
		require.NoError(t, err)
		require.Equal(t, encodeReply(t, direct), encodeReply(t, got))
	}
}
