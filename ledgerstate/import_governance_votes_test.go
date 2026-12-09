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

package ledgerstate

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

// votedGovActionStateForTest is a GovActionState with the given vote maps, an
// InfoAction proposed in epoch 1275.
func votedGovActionStateForTest(
	txHash []byte,
	ccVotes, drepVotes, spoVotes any,
) []any {
	return []any{
		[]any{txHash, uint64(0)},
		ccVotes,
		drepVotes,
		spoVotes,
		[]any{
			uint64(100_000_000),
			bytes.Repeat([]byte{0xa1}, 29),
			[]any{uint8(6)},
			[]any{
				"https://example.com/proposal",
				bytes.Repeat([]byte{0xb2}, 32),
			},
		},
		uint64(1275),
		uint64(1280),
	}
}

func voterCredForTest(t *testing.T, tag uint64, hash []byte) cbor.RawMessage {
	t.Helper()
	enc, err := cbor.Encode([]any{tag, hash})
	require.NoError(t, err)
	return enc
}

// voteMapForTest writes a vote map through raw entries, since its keys are
// arrays.
func voteMapForTest(t *testing.T, entries ...[2]any) cbor.RawMessage {
	t.Helper()
	buf := []byte{byte(0xa0 + len(entries))}
	for _, entry := range entries {
		for _, item := range entry {
			enc, err := cbor.Encode(item)
			require.NoError(t, err)
			buf = append(buf, enc...)
		}
	}
	return buf
}

// TestImportGovStateImportsProposalVotes imports a proposal whose
// GovActionState carries a vote of each voter kind. The votes are part of the
// imported governance state: a vote the epoch-start snapshot of the DRep
// pulser holds with the same value took effect before the epoch began, and
// one it does not hold, or holds with another value, was cast within the
// epoch.
func TestImportGovStateImportsProposalVotes(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, dbtest.CloseDatabase(db))
	})

	txHash := bytes.Repeat([]byte{0x93}, 32)
	ccHot := bytes.Repeat([]byte{0xc1}, 28)
	drepKept := bytes.Repeat([]byte{0xd1}, 28)
	drepChanged := bytes.Repeat([]byte{0xd2}, 28)
	drepNew := bytes.Repeat([]byte{0xd3}, 28)
	drepRemoved := bytes.Repeat([]byte{0xd4}, 28)
	pool := bytes.Repeat([]byte{0xe1}, 28)
	cred := func(tag uint64, hash []byte) cbor.RawMessage {
		return voterCredForTest(t, tag, hash)
	}
	rawMap := func(entries ...[2]any) cbor.RawMessage {
		return voteMapForTest(t, entries...)
	}
	current := votedGovActionStateForTest(
		txHash,
		rawMap([2]any{cred(1, ccHot), uint8(1)}),
		rawMap(
			[2]any{cred(0, drepKept), uint8(2)},
			[2]any{cred(0, drepChanged), uint8(1)},
			[2]any{cred(1, drepNew), uint8(0)},
		),
		rawMap([2]any{pool, uint8(0)}),
	)
	boundary := votedGovActionStateForTest(
		txHash,
		rawMap(),
		rawMap(
			[2]any{cred(0, drepKept), uint8(2)},
			[2]any{cred(0, drepChanged), uint8(0)},
			[2]any{cred(0, drepRemoved), uint8(1)},
		),
		rawMap(),
	)
	pulsing := drepPulsingStateWithEnactCommittee(t, []any{})
	pulsing.([]any)[0].([]any)[0] = []any{boundary}
	govState := []any{
		[]any{[]any{}, []any{current}},
		[]any{},
		constitutionForTest(),
		map[uint64]uint64{},
		map[uint64]uint64{},
		map[uint64]uint64{},
		pulsing,
	}
	govStateData, err := cbor.Encode(govState)
	require.NoError(t, err)
	cfg := ImportConfig{
		Database: db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		State: &RawLedgerState{
			GovStateData:  govStateData,
			Epoch:         1277,
			EraIndex:      EraConway,
			EraBoundEpoch: 1200,
			EraBoundSlot:  10_000,
		},
		EpochLength: func(uint) (uint, uint, error) {
			return 1, 100, nil
		},
	}
	cfg = importTargetForTest(t, cfg)
	require.NoError(t, importGovState(
		context.Background(),
		cfg,
		func(ImportProgress) {},
	))

	ldb := ledgerDBFor(t, db)
	proposal, err := ldb.GetGovernanceProposal(t.Context(), txHash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, proposal)
	votes, err := ldb.GetGovernanceVotes(t.Context(), proposal.ID, nil)
	require.NoError(t, err)
	all, err := ldb.GetAllGovernanceVotes(t.Context(), nil)
	require.NoError(t, err)
	var removed []models.GovernanceVote
	for _, ref := range all {
		if ref.Vote.DeletedSlot != nil {
			removed = append(removed, ref.Vote)
		}
	}

	type voteKey struct {
		voterType uint8
		tag       uint8
		cred      string
	}
	type voteWant struct {
		vote    uint8
		added   uint64
		updated uint64
	}
	// Epoch 1275, when the proposal was submitted, begins at slot 17,500
	// and the imported epoch 1277 at slot 17,700.
	const proposedSlot, epochStart = 17_500, 17_700
	got := make(map[voteKey]voteWant, len(votes))
	for _, vote := range votes {
		require.NotNil(t, vote.VoteUpdatedSlot)
		got[voteKey{
			vote.VoterType, vote.VoterCredentialTag,
			string(vote.VoterCredential),
		}] = voteWant{vote.Vote, vote.AddedSlot, *vote.VoteUpdatedSlot}
	}
	require.Equal(t, map[voteKey]voteWant{
		{models.VoterTypeCC, 1, string(ccHot)}: {
			models.VoteYes, epochStart, epochStart,
		},
		{models.VoterTypeDRep, 0, string(drepKept)}: {
			models.VoteAbstain, proposedSlot, proposedSlot,
		},
		{models.VoterTypeDRep, 0, string(drepChanged)}: {
			models.VoteYes, proposedSlot, epochStart,
		},
		{models.VoterTypeDRep, 1, string(drepNew)}: {
			models.VoteNo, epochStart, epochStart,
		},
		{models.VoterTypeSPO, 0, string(pool)}: {
			models.VoteNo, epochStart, epochStart,
		},
	}, got)
	// The vote the epoch-start snapshot holds and the proposal no longer
	// does was removed within the epoch.
	require.Len(t, removed, 1)
	require.Equal(t, drepRemoved, removed[0].VoterCredential)
	require.Equal(t, uint64(proposedSlot), removed[0].AddedSlot)
	require.Equal(t, uint64(epochStart), *removed[0].DeletedSlot)
}

// TestImportGovStateCatchUpRemovesVotesTheSnapshotNoLongerHolds imports a
// proposal and its DRep votes, then catches up to newer snapshots in which
// neither the proposal nor the epoch-start snapshot of the DRep pulser holds
// one of them, as a DRep's deregistration leaves its votes. A removed vote
// the stored state dates before the epoch began was gone by the epoch-start
// snapshot, so it is removed in the slot before the epoch's first; one
// dated within the epoch was removed by the snapshot's tip.
func TestImportGovStateCatchUpRemovesVotesTheSnapshotNoLongerHolds(
	t *testing.T,
) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, dbtest.CloseDatabase(db))
	})

	txHash := bytes.Repeat([]byte{0x94}, 32)
	drepKept := bytes.Repeat([]byte{0xd1}, 28)
	drepWithinEpoch := bytes.Repeat([]byte{0xd2}, 28)
	drepBeforeEpoch := bytes.Repeat([]byte{0xd3}, 28)
	vote := func(hash []byte) [2]any {
		return [2]any{voterCredForTest(t, 0, hash), uint8(1)}
	}
	importAt := func(
		cfg ImportConfig, epoch, tip uint64, drepVotes ...[2]any,
	) ImportConfig {
		t.Helper()
		current := votedGovActionStateForTest(
			txHash, voteMapForTest(t), voteMapForTest(t, drepVotes...),
			voteMapForTest(t),
		)
		boundary := votedGovActionStateForTest(
			txHash, voteMapForTest(t), voteMapForTest(t), voteMapForTest(t),
		)
		pulsing := drepPulsingStateWithEnactCommittee(t, []any{})
		pulsing.([]any)[0].([]any)[0] = []any{boundary}
		govStateData, err := cbor.Encode([]any{
			[]any{[]any{}, []any{current}},
			[]any{},
			constitutionForTest(),
			map[uint64]uint64{},
			map[uint64]uint64{},
			map[uint64]uint64{},
			pulsing,
		})
		require.NoError(t, err)
		cfg.State = &RawLedgerState{
			GovStateData:  govStateData,
			Epoch:         epoch,
			EraIndex:      EraConway,
			EraBoundEpoch: 1200,
			EraBoundSlot:  10_000,
			Tip:           &SnapshotTip{Slot: tip},
		}
		cfg = importTargetForTest(t, cfg)
		require.NoError(t, importGovState(
			context.Background(), cfg, func(ImportProgress) {},
		))
		return cfg
	}
	cfg := ImportConfig{
		Database: db,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		EpochLength: func(uint) (uint, uint, error) {
			return 1, 100, nil
		},
	}
	// Epoch 1277 begins at slot 17,700 and epoch 1279 at slot 17,900.
	cfg = importAt(cfg, 1277, 17_720,
		vote(drepKept), vote(drepWithinEpoch), vote(drepBeforeEpoch))
	cfg = importAt(cfg, 1277, 17_760, vote(drepKept), vote(drepBeforeEpoch))
	importAt(cfg, 1279, 17_950, vote(drepKept))

	ldb := cfg.LedgerDB
	proposal, err := ldb.GetGovernanceProposal(t.Context(), txHash, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, proposal)
	live, err := ldb.GetGovernanceVotes(t.Context(), proposal.ID, nil)
	require.NoError(t, err)
	require.Len(t, live, 1)
	require.Equal(t, drepKept, live[0].VoterCredential)

	all, err := ldb.GetAllGovernanceVotes(t.Context(), nil)
	require.NoError(t, err)
	deleted := make(map[string]uint64)
	for _, ref := range all {
		if ref.Vote.DeletedSlot != nil {
			deleted[string(ref.Vote.VoterCredential)] = *ref.Vote.DeletedSlot
		}
	}
	require.Equal(t, map[string]uint64{
		string(drepWithinEpoch): 17_760,
		string(drepBeforeEpoch): 17_899,
	}, deleted)

	// Each removal is journaled at its own slot, so the vote stays in
	// effect at the slots before it.
	at := func(slot uint64) []string {
		votes, err := ldb.GetGovernanceVotesAtSlot(
			t.Context(), proposal.ID, slot, nil,
		)
		require.NoError(t, err)
		out := make([]string, 0, len(votes))
		for _, v := range votes {
			out = append(out, string(v.VoterCredential))
		}
		return out
	}
	require.ElementsMatch(t,
		[]string{string(drepKept), string(drepBeforeEpoch)}, at(17_800))
	require.ElementsMatch(t, []string{string(drepKept)}, at(17_899))
}

// TestImportGovStateRecordsThePulserSPODistribution records the imported
// pulser snapshot's pool distribution, which already holds the pending
// proposal deposits, as the boundary snapshot's SPO distribution, and its
// DRep registrations as they are.
func TestImportGovStateRecordsThePulserSPODistribution(t *testing.T) {
	t.Parallel()

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	committee := committeeWithMember(t, bytes.Repeat([]byte{0x42}, 28), 700)
	pulsing := drepPulsingStateWithEnactCommittee(t, committee)
	pool := bytes.Repeat([]byte{0x77}, 28)
	poolDistr := []byte{0xa1, 0x58, 0x1c}
	poolDistr = append(poolDistr, pool...)
	poolDistr = append(poolDistr, 0x18, 0x2a)
	pulsing.([]any)[0].([]any)[3] = cbor.RawMessage(poolDistr)
	drepState := append([]byte{0xa1, 0x82, 0x00, 0x58, 0x1c},
		bytes.Repeat([]byte{0x78}, 28)...)
	drepState = append(drepState, 0x84, 0x0a, 0x80, 0x00, 0xd9, 0x01, 0x02, 0x80)
	pulsing.([]any)[0].([]any)[2] = cbor.RawMessage(drepState)
	cfg := govImportConfigForTest(
		t, db, conwayGovStateWithPulsing(t, committee, pulsing),
	)
	loader := &boundaryLoader{}
	cfg.UtxoSet = loader
	require.NoError(t, importGovState(
		context.Background(), cfg, func(ImportProgress) {},
	))
	snapshot, ok, err := loader.GovernanceBoundarySnapshotAt(
		cfg.State.Epoch, nil,
	)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, &[]models.PoolStakeEntry{{PoolKeyHash: pool, Stake: 42}},
		snapshot.SPODistribution)
	require.True(t, snapshot.SPODistributionDelegated)
	require.Equal(t, drepState, snapshot.ImportedDRepState)
}

// TestImportCommitteeResignationKeepsItsAnchor imports a committee state
// entry resigned with an anchor, which the committee members state reports.
func TestImportCommitteeResignationKeepsItsAnchor(t *testing.T) {
	t.Parallel()

	cold := bytes.Repeat([]byte{0xc3}, 28)
	hash := bytes.Repeat([]byte{0x5a}, 32)
	entry := func(payload any) []byte {
		key, err := cbor.Encode([]any{uint64(1), cold})
		require.NoError(t, err)
		value, err := cbor.Encode([]any{uint64(1), payload})
		require.NoError(t, err)
		return append(append([]byte{0xa1}, key...), value...)
	}
	anchors := committeeResignationAnchors([][]byte{
		entry([]any{[]any{"https://example.com/resign.txt", hash}}),
	})
	resigned := Credential{Type: CredentialTypeScript, Hash: cold}
	require.Equal(t, map[string]ParsedAnchor{
		committeeCredentialKey(resigned): {
			URL: "https://example.com/resign.txt", Hash: hash,
		},
	}, anchors)
	require.Empty(t, committeeResignationAnchors([][]byte{entry([]any{})}))

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: ""})
	require.NoError(t, err)
	cfg := importTargetForTest(t, ImportConfig{Database: db})
	require.NoError(t, persistImportedCommitteeCertificates(
		cfg.LedgerDB,
		&ParsedCertState{
			CommitteeResignations:       []Credential{resigned},
			CommitteeResignationAnchors: anchors,
		},
		100, nil,
	))
	rows, err := cfg.LedgerDB.LatestCommitteeResignations(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "https://example.com/resign.txt", rows[0].AnchorURL)
	require.Equal(t, hash, rows[0].AnchorHash)
}
