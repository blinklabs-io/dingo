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
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// seedJournalBoundaryDRep gives f a constitution and one DRep with one
// delegator, and returns the DRep's and the delegator's credentials.
func seedJournalBoundaryDRep(
	t *testing.T,
	f *treasuryRolloverFixture,
) ([]byte, []byte) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, seedDB(t, f.db).SetConstitution(&models.Constitution{
		AnchorURL:  "https://example.com/constitution.txt",
		AnchorHash: repeatedBytes(32, 0x62),
		AddedSlot:  1,
	}, nil))
	drep := stakeCred28(0xc1)
	require.NoError(t, seedCreateDrep(t, f.db, ctx, nil, &models.Drep{
		Credential:  drep,
		Active:      true,
		ExpiryEpoch: 30,
		AddedSlot:   510,
	}))
	delegator := stakeCred28(0xd1)
	fxImportAccount(t, f.db, &models.Account{
		StakingKey: delegator,
		Drep:       drep,
		DrepType:   models.DrepTypeAddrKeyHash,
		Active:     true,
		AddedSlot:  520,
	})
	return drep, delegator
}

// rollOverJournalBoundary journals the last block of f's epoch and the
// boundary after it, so the set's journal reaches the slot before the
// boundary until it is pruned, and returns the rollover's result.
func rollOverJournalBoundary(
	t *testing.T,
	f *treasuryRolloverFixture,
) *EpochRolloverResult {
	t.Helper()
	ctx := context.Background()
	last := ocommon.NewPoint(
		f.currentEpoch.StartSlot+uint64(f.currentEpoch.LengthInSlots)-1,
		bytes.Repeat([]byte{0x93}, lcommon.Blake2b256Size),
	)
	commitTestLedgerChanges(
		t, f.ls, ochainsync.Tip{Point: last}, LedgerChanges{},
	)
	seedEmptyRewardBasisForRollover(t, f.db, f.currentEpoch, f.currentPParams)
	var result *EpochRolloverResult
	require.NoError(t, f.db.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			var err error
			result, err = f.ls.processEpochRollover(
				ctx, txn, f.currentEpoch, eras.ConwayEraDesc, f.currentPParams,
			)
			if err != nil {
				return err
			}
			boundary := ocommon.NewPoint(
				result.NewCurrentEpoch.StartSlot,
				bytes.Repeat([]byte{0x94}, lcommon.Blake2b256Size),
			)
			f.ls.stageUtxoSet(txn, &boundary)
			return nil
		},
	))
	f.ls.currentEpoch = result.NewCurrentEpoch
	f.ls.publishSnapshotsLocked()
	return result
}

// A boundary Dingo computed itself keeps answering GetGovState once the UTxO
// set's journal is pruned past it, as it is k blocks into every epoch: the
// pulser's DRep registrations are those the boundary captured, not a read of
// the set as of the slot before it.
func TestQueryShelleyGovStateAnswersAfterTheJournalPassesTheBoundary(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	f := newTreasuryRolloverFixture(t, 100)
	drep, delegator := seedJournalBoundaryDRep(t, f)
	result := rollOverJournalBoundary(t, f)

	later := ocommon.NewPoint(
		result.NewCurrentEpoch.StartSlot+50,
		bytes.Repeat([]byte{0x95}, lcommon.Blake2b256Size),
	)
	commitTestLedgerChanges(
		t, f.ls, ochainsync.Tip{Point: later}, LedgerChanges{},
	)
	inWindow, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	// While the journal reaches the slot before the boundary, the recorded
	// registrations are those a read as of that slot gives.
	snapshot, err := f.ls.GovernanceBoundarySnapshotAtSlot(later.Slot)
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.DRepState)
	asOf := *snapshot
	asOf.DRepState = nil
	readAsOf, err := f.ls.boundaryDRepState(
		ctx, nil, QueryPoint{}, result.NewCurrentEpoch, &asOf, false,
	)
	require.NoError(t, err)
	require.Equal(t, []byte(readAsOf), snapshot.DRepState)

	// k blocks into the epoch the journal no longer reaches the boundary.
	fxPruneJournal(t, f.ls, result.NewCurrentEpoch.StartSlot+10)
	reply, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, inWindow, reply)
	state := decodeGovStateReply(t, reply)
	pulsing, err := state.DecodeDRepPulsingState()
	require.NoError(t, err)
	require.Len(t, pulsing.Snapshot.DRepState, 1)
	for cred, entry := range pulsing.Snapshot.DRepState {
		require.Equal(t, drep, cred.Bytes.Bytes())
		require.Equal(t, uint64(30), entry.Expiry)
		require.Len(t, entry.Delegators, 1)
		require.Equal(t, delegator, entry.Delegators[0].Bytes.Bytes())
	}
}

// rollOverAChangedVote gives f's epoch a proposal with a DRep's No vote,
// rolls over the boundary after it and changes the vote to Yes within the
// new epoch, then journals a later block, and returns the fixture, the
// rollover's result and the DRep's credential.
func rollOverAChangedVote(
	t *testing.T,
) (*treasuryRolloverFixture, *EpochRolloverResult, []byte) {
	t.Helper()
	ctx := context.Background()
	f := newTreasuryRolloverFixture(t, 100)
	drep, _ := seedJournalBoundaryDRep(t, f)
	destination, destinationReturn, _ := f.rewardAddress(t, 0x91)
	proposal := f.addProposal(
		t, 0x92, f.currentEpoch.StartSlot+20,
		map[*lcommon.Address]uint64{destination: 1},
		destinationReturn, 1, false,
	)
	cast := f.currentEpoch.StartSlot + 30
	addDRepVote(t, f, proposal, drep, models.VoteNo, cast)
	result := rollOverJournalBoundary(t, f)

	recast := ocommon.NewPoint(
		result.NewCurrentEpoch.StartSlot+40,
		bytes.Repeat([]byte{0x96}, lcommon.Blake2b256Size),
	)
	fxBlock(t, f.ls, recast,
		func(ldb ledgerdb.LedgerDB, txn ledgerdb.Txn) error {
			return ldb.SetGovernanceVote(ctx, &models.GovernanceVote{
				ProposalID:      proposal.ID,
				VoterType:       models.VoterTypeDRep,
				VoterCredential: drep,
				Vote:            models.VoteYes,
				AddedSlot:       cast,
				VoteUpdatedSlot: &recast.Slot,
			}, txn)
		},
	)
	later := ocommon.NewPoint(
		result.NewCurrentEpoch.StartSlot+50,
		bytes.Repeat([]byte{0x95}, lcommon.Blake2b256Size),
	)
	commitTestLedgerChanges(
		t, f.ls, ochainsync.Tip{Point: later}, LedgerChanges{},
	)
	return f, result, drep
}

// A vote cast before a boundary Dingo computed and changed within the epoch
// keeps its boundary value in GetGovState and GetProposals once the journal
// is pruned past the boundary: the boundary recorded the votes on every
// pending proposal, so their value as the epoch began needs no read of the
// set as of the slot before it.
func TestQueryShelleyGovStateAnswersAVoteChangedInTheEpochAfterTheJournalPassesTheBoundary(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	f, result, drep := rollOverAChangedVote(t)
	wantVotes := drepVoteMap(drep, models.VoteNo)
	govState, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	proposals, err := f.ls.queryShelleyGetProposals(ctx, nil, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, wantVotes, proposalsAt(t, f.ls, QueryPoint{})[0x92])

	// k blocks into the epoch the journal no longer reaches the boundary.
	fxPruneJournal(t, f.ls, result.NewCurrentEpoch.StartSlot+45)
	afterGovState, err := f.ls.queryShelleyGovState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, govState, afterGovState)
	afterProposals, err := f.ls.queryShelleyGetProposals(
		ctx, nil, QueryPoint{}, nil,
	)
	require.NoError(t, err)
	require.Equal(t, proposals, afterProposals)
	got, ok := afterProposals.([]any)[0].(olocalstatequery.ProposalsResult)
	require.True(t, ok)
	require.Len(t, got, 1)
	require.Equal(t, wantVotes, got[0].DRepVotes)
}

// GetRatifyState carries an enacted action's votes as the epoch began, so a
// vote changed within the epoch keeps its boundary value there too once the
// journal is pruned past a boundary Dingo computed.
func TestQueryShelleyRatifyStateAnswersAVoteChangedInTheEpochAfterTheJournalPassesTheBoundary(
	t *testing.T,
) {
	t.Parallel()

	ctx := context.Background()
	f, result, drep := rollOverAChangedVote(t)
	// The fixture's lone DRep cannot ratify a withdrawal, so the boundary's
	// outcome is set to one that did, keeping the votes it recorded.
	snapshot, err := f.ls.GovernanceBoundarySnapshotAtSlot(
		result.NewCurrentEpoch.StartSlot,
	)
	require.NoError(t, err)
	require.NotEmpty(t, snapshot.ProposalVotes)
	ratified := *snapshot
	ratified.Ratified = []models.GovernanceActionRef{{
		TxHash:      snapshot.ProposalVotes[0].TxHash,
		ActionIndex: snapshot.ProposalVotes[0].ActionIndex,
	}}
	require.NoError(t, f.ls.saveGovernanceBoundarySnapshot(&ratified, nil))

	inWindow, err := f.ls.queryShelleyRatifyState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)

	// k blocks into the epoch the journal no longer reaches the boundary.
	fxPruneJournal(t, f.ls, result.NewCurrentEpoch.StartSlot+45)
	reply, err := f.ls.queryShelleyRatifyState(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, inWindow, reply)
	wrapped, ok := reply.([]any)
	require.True(t, ok)
	raw, ok := wrapped[0].(cbor.RawMessage)
	require.True(t, ok)
	var state olocalstatequery.RatifyStateResult
	_, err = cbor.Decode(raw, &state)
	require.NoError(t, err)
	require.Len(t, state.Enacted, 1)
	require.Equal(t,
		drepVoteMap(drep, models.VoteNo), state.Enacted[0].DRepVotes,
	)
}
