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

package governance

import (
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ShouldRatify reports the threshold each group was held to, and none for a
// group that does not gate the action.
func TestShouldRatifyReportsAppliedThresholds(t *testing.T) {
	t.Parallel()
	quorum := big.NewRat(2, 3)
	ratString := func(r *big.Rat) string {
		if r == nil {
			return "none"
		}
		return r.RatString()
	}
	for _, tc := range []struct {
		name             string
		action           lcommon.GovActionType
		major            uint
		drep, spo, cc    string
		committeeNoConf  bool
		wantRatified     bool
		yesDRep, yesSPO  uint64
		yesCC, totalCC   int
		wantFailedReason string
	}{
		{
			name: "treasury withdrawal", action: lcommon.GovActionTypeTreasuryWithdrawal,
			major: 10, drep: "67/100", spo: "none", cc: "2/3",
			yesDRep: 70, yesCC: 4, totalCC: 5, wantRatified: true,
		},
		{
			name: "hard fork", action: lcommon.GovActionTypeHardForkInitiation,
			major: 10, drep: "3/5", spo: "51/100", cc: "2/3",
			yesDRep: 60, yesSPO: 40, yesCC: 4, totalCC: 5,
			wantFailedReason: "threshold not met",
		},
		{
			name: "bootstrap waives the drep threshold", action: lcommon.GovActionTypeHardForkInitiation,
			major: 9, drep: "none", spo: "51/100", cc: "2/3",
			yesSPO: 60, yesCC: 4, totalCC: 5, wantRatified: true,
		},
		{
			name: "no confidence needs no committee", action: lcommon.GovActionTypeNoConfidence,
			major: 10, drep: "67/100", spo: "51/100", cc: "none",
			yesDRep: 70, yesSPO: 60, wantRatified: true,
		},
		{
			name: "committee in no confidence keeps its quorum", action: lcommon.GovActionTypeTreasuryWithdrawal,
			major: 10, drep: "67/100", spo: "none", cc: "2/3", committeeNoConf: true,
			yesDRep: 70, yesCC: 5, totalCC: 5,
			wantFailedReason: "cc in no-confidence state",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tally := &ProposalTally{
				ActionType:     uint8(tc.action),
				DRepYesStake:   tc.yesDRep,
				DRepTotalStake: 100,
				SPOYesStake:    tc.yesSPO,
				SPOTotalStake:  100,
				CCYesCount:     tc.yesCC,
				CCTotalCount:   tc.totalCC,
			}
			d := ShouldRatify(ratifyInputs(
				tally, conwayPParamsFixture(tc.major), 10, tc.totalCC,
				quorum, tc.major, tc.committeeNoConf,
			))
			assert.Equal(t, tc.drep, ratString(d.DRepThreshold), "drep")
			assert.Equal(t, tc.spo, ratString(d.SPOThreshold), "spo")
			assert.Equal(t, tc.cc, ratString(d.CCThreshold), "cc")
			assert.Equal(t, tc.wantRatified, d.Ratified)
			if !tc.wantRatified {
				assert.Equal(t, tc.wantFailedReason, d.FailureReason)
			}
		})
	}
}

// An action RATIFY refuses on its own terms still reports the threshold each
// group was held to, so the recorded row is never an evaluated one without
// thresholds.
func TestShouldRatifyReportsThresholdsOfRefusedActions(t *testing.T) {
	t.Parallel()
	pparams := conwayPParamsFixture(10)
	pparams.CommitteeTermLimit = 5
	update := func(expiry uint64) *lcommon.UpdateCommitteeGovAction {
		return &lcommon.UpdateCommitteeGovAction{
			Type: uint(lcommon.GovActionTypeUpdateCommittee),
			CredEpochs: map[*lcommon.Credential]uint64{{
				CredType:   lcommon.CredentialTypeAddrKeyHash,
				Credential: lcommon.NewBlake2b224(testBytes(28, 0x42)),
			}: expiry},
		}
	}
	tally := &ProposalTally{
		ActionType:     uint8(lcommon.GovActionTypeUpdateCommittee),
		DRepYesStake:   100,
		DRepTotalStake: 100,
		SPOYesStake:    100,
		SPOTotalStake:  100,
	}
	in := ratifyInputs(tally, pparams, 10, 5, big.NewRat(2, 3), 10, false)
	in.CurrentEpoch = 10

	within := in
	within.GovAction = update(15)
	ok := ShouldRatify(within)
	assert.True(t, ok.Ratified)

	tooLong := in
	tooLong.GovAction = update(16)
	refused := ShouldRatify(tooLong)
	assert.False(t, refused.Ratified)
	assert.Equal(t, "committee member term exceeds limit", refused.FailureReason)
	assert.Equal(t, ok.DRepThreshold, refused.DRepThreshold)
	assert.Equal(t, ok.SPOThreshold, refused.SPOThreshold)
	assert.NotNil(t, refused.DRepThreshold)
	assert.NotNil(t, refused.SPOThreshold)
	assert.True(t, refused.DRepApproved)
	assert.True(t, refused.SPOApproved)
}

// The boundary decision keeps the tally and verdict of every proposal RATIFY
// evaluated, in RATIFY's order. Asked to, it also tallies a proposal RATIFY
// skipped, with the reason, without changing what RATIFY accepts.
func TestRatificationDecisionKeepsTallies(t *testing.T) {
	t.Parallel()

	db, store := newTallyTestDB(t)
	require.NoError(t, store.SetNetworkState(10, 20, 1, nil))
	parent := chainTestProposal(
		lcommon.GovActionTypeParameterChange, testBytes(32, 0x72), nil,
		400, 0, testBytes(29, 0), chainTestParameterChange(t, 61),
	)
	child := chainTestProposal(
		lcommon.GovActionTypeParameterChange, testBytes(32, 0x71), parent,
		400, 0, testBytes(29, 0), chainTestParameterChange(t, 62),
	)
	sibling := chainTestProposal(
		lcommon.GovActionTypeParameterChange, testBytes(32, 0x70), parent,
		500, 0, testBytes(29, 0), chainTestParameterChange(t, 63),
	)
	stored := chainTestStore(t, db, child, parent, sibling)
	seedHardForkCommitteeAndSPOVotes(t, db, store, stored...)

	decide := func(tallyUnevaluated bool) *RatificationDecision {
		txn := db.MetadataTxn(t.Context(), true)
		defer txn.Release()
		ldb := dbadapter.New(db)
		spoState, err := LoadSPOVotingState(ldb, txn, stabilityTestEpoch)
		require.NoError(t, err)
		out, err := ProcessEpoch(t.Context(), &EpochInput{
			CurrentBoundarySPOState: spoState,
			DB:                      ldb,
			Txn:                     txn,
			PrevEpoch:               stabilityTestEpoch - 1,
			NewEpoch:                stabilityTestEpoch,
			BoundarySlot:            stabilityTestEpoch * 100,
			PParams:                 chainTestPParams(),
			UpdateFn:                eras.PParamsUpdateConway,
			DeferRatification:       true,
			TallyUnevaluated:        tallyUnevaluated,
		})
		require.NoError(t, err)
		require.NotNil(t, out.Ratification)
		decision, err := out.Ratification.Decide(t.Context(), txn)
		require.NoError(t, err)
		return decision
	}

	// The sibling no longer extends the root once the child is accepted, so
	// RATIFY evaluates only the parent and the child.
	evaluated := decide(false)
	require.Len(t, evaluated.Tallies, 2)
	for i, want := range [][]byte{parent.TxHash, child.TxHash} {
		got := evaluated.Tallies[i]
		assert.Equal(t, want, got.TxHash, "entry %d", i)
		assert.NotZero(t, got.ProposalID, "entry %d", i)
		assert.True(t, got.Evaluated, "entry %d", i)
		assert.True(t, got.Decision.Ratified, "entry %d", i)
		assert.True(t, got.Accepted, "entry %d", i)
		assert.Empty(t, got.Reason, "entry %d", i)
		assert.NotNil(t, got.Decision.CCThreshold, "entry %d", i)
		assert.NotZero(t, got.Tally.CCTotalCount, "entry %d", i)
	}

	all := decide(true)
	require.Len(t, all.Tallies, 3)
	assert.Equal(t, evaluated.Tallies, all.Tallies[:2])
	skipped := all.Tallies[2]
	assert.Equal(t, sibling.TxHash, skipped.TxHash)
	assert.False(t, skipped.Evaluated)
	assert.False(t, skipped.Accepted)
	assert.Equal(t, RatifySkipParentNotRoot, skipped.Reason)
	assert.Equal(t, RatifyDecision{}, skipped.Decision)
	// The skipped proposal's votes are tallied as the others' are.
	assert.Equal(t, evaluated.Tallies[0].Tally.SPOYesStake, skipped.Tally.SPOYesStake)
	assert.Equal(t, evaluated.Tallies[0].Tally.SPOTotalStake, skipped.Tally.SPOTotalStake)
	assert.NotZero(t, skipped.Tally.SPOTotalStake)
	assert.Equal(t, evaluated.Tallies[0].Tally.CCYesCount, skipped.Tally.CCYesCount)
	assert.NotZero(t, skipped.Tally.CCTotalCount)
	assert.Equal(t, evaluated.Ratified, all.Ratified)
}
