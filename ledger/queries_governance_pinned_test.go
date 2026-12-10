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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
	"github.com/stretchr/testify/require"
)

// pinnedGovernance is a Conway chain whose tip, at slot 280, is in epoch 2
// (slots 200 to 299), with a block at slot 150 in epoch 1 (slots 100 to 199).
// The boundary at slot 200 replaces the constitution and the quorum, seats a
// second committee member and enacts a proposal submitted in epoch 1; within
// epoch 2 the first member authorizes a new hot key and a proposal is
// submitted.
type pinnedGovernance struct {
	ls       *LedgerState
	point    QueryPoint
	first    []byte
	second   []byte
	enacted  []byte
	proposed []byte
}

func newPinnedGovernance(t *testing.T) pinnedGovernance {
	t.Helper()
	conway := eras.ConwayEraDesc.Id
	ls, db := newGovStateLedger(t, models.Epoch{
		EpochId: 2, StartSlot: 200, EraId: conway, LengthInSlots: 100,
	})
	ctx := t.Context()
	pparams, err := cbor.Encode(ls.currentPParams)
	require.NoError(t, err)
	for _, e := range []uint64{1, 2} {
		require.NoError(t, seedDB(t, db).SetEpoch(
			e*100, e, nil, nil, nil, nil, conway, 1, 100, nil,
		))
		require.NoError(t, seedDB(t, db).SetPParams(
			pparams, e*100, e, conway, nil,
		))
	}
	g := pinnedGovernance{
		ls:       ls,
		first:    stakeCred28(0xa1),
		second:   stakeCred28(0xa2),
		enacted:  repeatedBytes(32, 0x65),
		proposed: repeatedBytes(32, 0x41),
	}
	seat := func(cold []byte, slot uint64) {
		require.NoError(t, seedDB(t, db).SetCommitteeMembers(ctx,
			[]*models.CommitteeMember{{
				ColdCredHash: cold, ExpiresEpoch: 9, AddedSlot: slot,
				TermStartSlot: slot, TermStartSlotSet: true,
			}}, nil,
		))
	}
	auth := func(hot byte, slot uint64) {
		fxSeed(t, db, LedgerChanges{Committee: []CommitteeChange{{
			Slot: slot,
			Auth: &models.AuthCommitteeHot{
				ColdCredential: g.first,
				HotCredential:  stakeCred28(hot),
				CertificateID:  uint(slot),
				AddedSlot:      slot,
			},
		}}})
	}
	seat(g.first, 10)
	require.NoError(t, seedDB(t, db).SetCommitteeQuorum(
		ctx, big.NewRat(2, 3), 10, nil,
	))
	auth(0x11, 20)
	govAction, err := cbor.Encode([]any{uint64(lcommon.GovActionTypeInfo)})
	require.NoError(t, err)
	enacted := &models.GovernanceProposal{
		TxHash:        g.enacted,
		ActionType:    uint8(lcommon.GovActionTypeParameterChange),
		ProposedEpoch: 1,
		ExpiresEpoch:  9,
		AnchorURL:     "https://example.com/enacted.json",
		AnchorHash:    repeatedBytes(32, 0x66),
		ReturnAddress: append([]byte{0xe0}, repeatedBytes(28, 0x64)...),
		GovActionCbor: govAction,
		AddedSlot:     120,
	}
	require.NoError(t, seedDB(t, db).SetGovernanceProposal(ctx, enacted, nil))
	hash := repeatedBytes(32, 0x5a)
	seedBlockAtSlot(t, ls, 150, hash)
	g.point = QueryPoint{Slot: 150, Hash: hash}

	require.NoError(t, seedDB(t, db).SetConstitution(&models.Constitution{
		AnchorURL:  "https://example.com/amended.txt",
		AnchorHash: repeatedBytes(32, 0x72),
		AddedSlot:  200,
	}, nil))
	seat(g.second, 200)
	require.NoError(t, seedDB(t, db).SetCommitteeQuorum(
		ctx, big.NewRat(3, 4), 200, nil,
	))
	enactedEpoch, enactedSlot := uint64(2), uint64(200)
	enacted.EnactedEpoch, enacted.EnactedSlot = &enactedEpoch, &enactedSlot
	require.NoError(t, seedDB(t, db).SetGovernanceProposal(ctx, enacted, nil))
	auth(0x12, 250)
	seedProposalAt(t, db, 0x41, 250)

	// A proposal submitted within each epoch leaves the dormancy streak of
	// its boundary to the record.
	dormant := uint64(0)
	for _, e := range []uint64{1, 2} {
		require.NoError(t, ls.saveGovernanceBoundarySnapshot(
			&models.GovernanceBoundarySnapshot{
				Epoch:             e,
				BoundarySlot:      e * 100,
				DormantDRepEpochs: &dormant,
			},
			nil,
		))
	}
	tip := ocommon.NewPoint(280, repeatedBytes(32, 0x5b))
	seedBlockAtSlot(t, ls, tip.Slot, tip.Hash)
	require.NoError(t, db.SetTip(ochainsync.Tip{Point: tip}, nil))
	return g
}

// TestQueryShelleyConstitutionAnswersAcquiredPointBehindTheTip pins
// GetConstitution, GetRatifyState and GetFuturePParams at an acquired point
// in the epoch before the tip's to the constitution in force there, not the
// one the boundary since enacted.
func TestQueryShelleyConstitutionAnswersAcquiredPointBehindTheTip(
	t *testing.T,
) {
	t.Parallel()
	g := newPinnedGovernance(t)
	ctx := t.Context()
	constitutionURL := func(at QueryPoint) string {
		t.Helper()
		reply, err := g.ls.queryShelleyConstitution(ctx, at, nil)
		require.NoError(t, err)
		enc, err := cbor.Encode(reply)
		require.NoError(t, err)
		var decoded []olocalstatequery.ConstitutionResult
		_, err = cbor.Decode(enc, &decoded)
		require.NoError(t, err)
		require.Len(t, decoded, 1)
		return decoded[0].Anchor.Url
	}
	require.Equal(t,
		"https://example.com/constitution.txt", constitutionURL(g.point),
	)
	require.Equal(t,
		"https://example.com/amended.txt", constitutionURL(QueryPoint{}),
	)

	reply, err := g.ls.queryShelleyRatifyState(ctx, g.point, nil)
	require.NoError(t, err)
	raw, ok := reply.([]any)[0].(cbor.RawMessage)
	require.True(t, ok, "ratify state reply holds %T", reply.([]any)[0])
	var ratify olocalstatequery.RatifyStateResult
	_, err = cbor.Decode(raw, &ratify)
	require.NoError(t, err)
	require.Equal(t,
		"https://example.com/constitution.txt",
		ratify.EnactState.Constitution.Anchor.Url,
	)

	// Only the tip's boundary recorded a parameter update for the next
	// epoch, so the acquired point has none.
	update, err := cbor.Encode([]any{uint64(1), uint64(7)})
	require.NoError(t, err)
	dormant := uint64(0)
	require.NoError(t, g.ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{
			Epoch:             2,
			BoundarySlot:      200,
			DormantDRepEpochs: &dormant,
			FuturePParams:     update,
		},
		nil,
	))
	future, err := g.ls.queryShelleyFuturePParams(ctx, g.point, nil)
	require.NoError(t, err)
	require.Equal(t, []any{[]any{}}, future)
	future, err = g.ls.queryShelleyFuturePParams(ctx, QueryPoint{}, nil)
	require.NoError(t, err)
	require.Equal(t, []any{[]any{cbor.RawMessage{0x07}}}, future)
}

// TestQueryShelleyGovStateAnswersAcquiredPointBehindTheTip pins GetGovState
// at an acquired point in the epoch before the tip's to the governance state
// there: the constitution, committee, quorum and roots the later boundary
// replaced, and the proposals live at the point, the one that boundary
// enacted included and the one submitted since excluded.
func TestQueryShelleyGovStateAnswersAcquiredPointBehindTheTip(t *testing.T) {
	t.Parallel()
	g := newPinnedGovernance(t)
	state := func(at QueryPoint) olocalstatequery.GovStateResult {
		t.Helper()
		reply, err := g.ls.queryShelleyGovState(t.Context(), at, nil)
		require.NoError(t, err)
		return decodeGovStateReply(t, reply)
	}
	members := func(s olocalstatequery.GovStateResult) [][]byte {
		t.Helper()
		committee, err := s.DecodeCommittee()
		require.NoError(t, err)
		require.NotNil(t, committee)
		var out [][]byte
		for cred := range committee.Members {
			out = append(out, cred.Bytes[:])
		}
		return out
	}
	quorum := func(s olocalstatequery.GovStateResult) *big.Rat {
		t.Helper()
		committee, err := s.DecodeCommittee()
		require.NoError(t, err)
		return committee.Threshold.Rat
	}
	proposals := func(s olocalstatequery.GovStateResult) [][]byte {
		var out [][]byte
		for _, p := range s.Proposals {
			out = append(out, p.Id.TransactionId[:])
		}
		return out
	}

	pinned := state(g.point)
	require.Equal(t,
		"https://example.com/constitution.txt", pinned.Constitution.Anchor.Url,
	)
	require.Nil(t, pinned.ProposalRoots.ParameterChange)
	require.ElementsMatch(t, [][]byte{g.first}, members(pinned))
	require.Zero(t, quorum(pinned).Cmp(big.NewRat(2, 3)))
	require.Equal(t, [][]byte{g.enacted}, proposals(pinned))

	live := state(QueryPoint{})
	require.Equal(t,
		"https://example.com/amended.txt", live.Constitution.Anchor.Url,
	)
	require.NotNil(t, live.ProposalRoots.ParameterChange)
	require.Equal(t,
		g.enacted, live.ProposalRoots.ParameterChange.TransactionId[:],
	)
	require.ElementsMatch(t, [][]byte{g.first, g.second}, members(live))
	require.Zero(t, quorum(live).Cmp(big.NewRat(3, 4)))
	require.Equal(t, [][]byte{g.proposed}, proposals(live))
}

// TestQueryShelleyCommitteeMembersStateAnswersAcquiredPointBehindTheTip pins
// GetCommitteeMembersState at an acquired point in the epoch before the tip's
// to the committee, quorum and hot keys there.
func TestQueryShelleyCommitteeMembersStateAnswersAcquiredPointBehindTheTip(
	t *testing.T,
) {
	t.Parallel()
	g := newPinnedGovernance(t)
	state := func(at QueryPoint) olocalstatequery.CommitteeMembersStateResult {
		t.Helper()
		reply, err := g.ls.queryShelleyCommitteeMembersState(
			t.Context(), committeeMembersStateQuery(nil, nil, nil), at, nil,
		)
		require.NoError(t, err)
		result, ok := reply.([]any)[0].(olocalstatequery.CommitteeMembersStateResult)
		require.True(t, ok)
		return result
	}
	first := olocalstatequery.StakeCredential{
		Bytes: lcommon.NewBlake2b224(g.first),
	}
	second := olocalstatequery.StakeCredential{
		Bytes: lcommon.NewBlake2b224(g.second),
	}
	hot := func(s olocalstatequery.CommitteeMembersStateResult) []byte {
		t.Helper()
		member, ok := s.Members[first]
		require.True(t, ok)
		require.NotNil(t, member.HotCredStatus.Credential)
		return member.HotCredStatus.Credential.Credential[:]
	}

	pinned := state(g.point)
	require.Equal(t, uint64(1), pinned.Epoch)
	require.Zero(t, pinned.Threshold.Rat.Cmp(big.NewRat(2, 3)))
	require.Equal(t, stakeCred28(0x11), hot(pinned))
	require.Equal(t,
		olocalstatequery.MemberStatusActive, pinned.Members[first].Status,
	)
	require.NotContains(t, pinned.Members, second)

	live := state(QueryPoint{})
	require.Equal(t, uint64(2), live.Epoch)
	require.Zero(t, live.Threshold.Rat.Cmp(big.NewRat(3, 4)))
	require.Equal(t, stakeCred28(0x12), hot(live))
	require.Contains(t, live.Members, second)
}

// TestQueryShelleyDRepDelegationsAnswersAcquiredPointBehindTheTip pins
// GetDRepDelegations for the AlwaysAbstain option at an acquired point behind
// the tip to the delegations there, not to a redelegation made since.
func TestQueryShelleyDRepDelegationsAnswersAcquiredPointBehindTheTip(
	t *testing.T,
) {
	t.Parallel()
	g := newPinnedGovernance(t)
	delegator := stakeCred28(0xd2)
	fxImportAccount(t, g.ls.db, &models.Account{
		StakingKey: delegator,
		DrepType:   models.DrepTypeAlwaysAbstain,
		Active:     true,
		AddedSlot:  140,
	})
	fxSeed(t, g.ls.db, LedgerChanges{Accounts: []AccountChange{{
		Slot: 250,
		Account: models.Account{
			StakingKey: delegator,
			DrepType:   models.DrepTypeAlwaysNoConfidence,
			Active:     true,
			AddedSlot:  140,
		},
	}}})
	abstain := []lcommon.Drep{{Type: int(models.DrepTypeAlwaysAbstain)}}
	delegators := func(at QueryPoint) [][]byte {
		t.Helper()
		entries, err := g.ls.accountDRepDelegators(t.Context(), abstain, at, nil)
		require.NoError(t, err)
		var out [][]byte
		for _, entry := range entries {
			for _, cred := range entry.delegators {
				out = append(out, cred.Bytes[:])
			}
		}
		return out
	}
	require.Equal(t, [][]byte{delegator}, delegators(g.point))
	require.Empty(t, delegators(QueryPoint{}))
}

// TestQueryLedgerPeerSnapshotAnswersAcquiredPointBehindTheTip pins
// GetLedgerPeerSnapshot at an acquired point behind the tip to that point:
// its slot and block hash, and the pools registered there, not one
// registered since.
func TestQueryLedgerPeerSnapshotAnswersAcquiredPointBehindTheTip(
	t *testing.T,
) {
	t.Parallel()
	g := newPinnedGovernance(t)
	g.ls.config.CardanoNodeConfig = newTestEraHistoryCfg(t)
	register := func(marker byte, slot uint64) {
		pool := poolKeyHash28(marker)
		reg := &models.PoolRegistration{
			PoolKeyHash: pool,
			VrfKeyHash:  repeatedBytes(32, marker),
			AddedSlot:   slot,
			Pledge:      dbtypes.Uint64(1),
			Cost:        dbtypes.Uint64(1),
			Relays: []models.PoolRegistrationRelay{
				ipv4Relay("192.0.2.1", 3001),
			},
		}
		require.NoError(t, fxImportPool(t, g.ls.db, t.Context(), nil,
			&models.Pool{PoolKeyHash: pool, VrfKeyHash: reg.VrfKeyHash},
			reg,
		))
		for epoch := range uint64(3) {
			require.NoError(t, fxSeedSnapshot(t, g.ls.db, &models.PoolStakeSnapshot{
				Epoch:          epoch,
				SnapshotType:   snapshotTypeMark,
				PoolKeyHash:    pool,
				TotalStake:     dbtypes.Uint64(1_000_000),
				DelegatorCount: 1,
				CapturedSlot:   epoch * 100,
			}))
		}
	}
	register(0x11, 10)
	register(0x22, 250)
	snapshot := func(at QueryPoint) olocalstatequery.LedgerPeerSnapshotResult {
		t.Helper()
		reply, err := g.ls.queryLedgerPeerSnapshot(t.Context(),
			&olocalstatequery.ShelleyGetLedgerPeerSnapshotQuery{
				WithPeerKind: true,
				PeerKind:     olocalstatequery.LedgerPeerKindAll,
			},
			at, nil,
		)
		require.NoError(t, err)
		result, ok := reply.(olocalstatequery.LedgerPeerSnapshotResult)
		require.True(t, ok)
		return result
	}
	pinned := snapshot(g.point)
	require.Equal(t, g.point.Slot, pinned.Slot.Slot)
	require.Equal(t, g.point.Hash, pinned.BlockHash)
	require.Len(t, pinned.Pools, 1)

	live := snapshot(QueryPoint{})
	require.Equal(t, uint64(280), live.Slot.Slot)
	require.Len(t, live.Pools, 2)
}

// TestQueryShelleyGovStateReadsDormancyAtAcquiredPoint pins GetGovState's
// pulser DRep registrations, for a boundary that did not record its dormancy
// streak, to the dormancy counter and the proposals at an acquired point
// behind the tip: a proposal submitted and a counter reset after the point do
// not apply to it.
func TestQueryShelleyGovStateReadsDormancyAtAcquiredPoint(t *testing.T) {
	t.Parallel()
	g := newPinnedGovernance(t)
	db := g.ls.db
	drep := stakeCred28(0xc1)
	require.NoError(t, seedCreateDrep(t, db, t.Context(), nil, &models.Drep{
		Credential:  drep,
		ExpiryEpoch: 5,
		Active:      true,
		AddedSlot:   10,
	}))
	require.NoError(t, g.ls.saveGovernanceBoundarySnapshot(
		&models.GovernanceBoundarySnapshot{Epoch: 1, BoundarySlot: 100},
		nil,
	))
	fxSeed(t, db, LedgerChanges{Dormancy: []DormancyChange{
		{Slot: 100, Epochs: 3},
	}})
	hash := repeatedBytes(32, 0x5d)
	seedBlockAtSlot(t, g.ls, 110, hash)
	fxSeed(t, db, LedgerChanges{Dormancy: []DormancyChange{
		{Slot: 250, Epochs: 0},
	}})

	// A proposal live where the counter is read leaves the streak unknown
	// and refuses the query, so answering at all shows the proposal
	// submitted since is not counted.
	reply, err := g.ls.queryShelleyGovState(
		t.Context(), QueryPoint{Slot: 110, Hash: hash}, nil,
	)
	require.NoError(t, err)
	govState := decodeGovStateReply(t, reply)
	pulsing, err := govState.DecodeDRepPulsingState()
	require.NoError(t, err)
	state, ok := pulsing.Snapshot.DRepState[olocalstatequery.StakeCredential{
		Bytes: lcommon.NewBlake2b224(drep),
	}]
	require.True(t, ok)
	// The boundary's extension of the streak of three is not yet in it.
	require.Equal(t, uint64(3), state.Expiry)
}

// TestQueryLedgerPeerSnapshotRefusesPinnedPointWithoutEpochRecord pins that
// GetLedgerPeerSnapshot refuses an acquired point no epoch record covers as
// unavailable historical state rather than reporting no ledger peers there.
func TestQueryLedgerPeerSnapshotRefusesPinnedPointWithoutEpochRecord(
	t *testing.T,
) {
	t.Parallel()
	g := newPinnedGovernance(t)
	hash := repeatedBytes(32, 0x5e)
	seedBlockAtSlot(t, g.ls, 50, hash)
	_, err := g.ls.queryLedgerPeerSnapshot(t.Context(),
		&olocalstatequery.ShelleyGetLedgerPeerSnapshotQuery{
			WithPeerKind: true,
			PeerKind:     olocalstatequery.LedgerPeerKindAll,
		},
		QueryPoint{Slot: 50, Hash: hash}, nil,
	)
	require.ErrorIs(t, err, ErrHistoricalStateUnavailable)
}

// TestVerifyPointQueryableRefusesPointBelowStateJournal pins that Acquire
// refuses a point the UTxO journal reaches but the state journal does not,
// since the governance queries read through the state journal and could not
// answer there.
func TestVerifyPointQueryableRefusesPointBelowStateJournal(t *testing.T) {
	t.Parallel()
	g := newPinnedGovernance(t)
	require.NoError(t, seedDB(t, g.ls.db).SetNetworkState(0, 0, 0, nil))
	require.NoError(t, g.ls.VerifyPointQueryable(t.Context(), nil, g.point))

	g.ls.config.UtxoSet = StateFloorForTest(g.ls.config.UtxoSet, 200)
	_, err := g.ls.queryShelleyGovState(t.Context(), g.point, nil)
	require.ErrorIs(t, err, ErrHistoricalStateUnavailable)
	require.ErrorIs(t,
		g.ls.VerifyPointQueryable(t.Context(), nil, g.point),
		ErrHistoricalStateUnavailable,
	)
}
