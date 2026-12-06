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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

func pendingOutput(
	n int,
	epoch uint64,
	amount uint64,
	spendable bool,
	slot uint64,
) *models.RewardAccountOutput {
	return &models.RewardAccountOutput{
		StakingKey: powerKey(n), PoolKeyHash: []byte("pool-key-hash-28-bytes-padding0"),
		RewardType: "member", Epoch: epoch, Amount: types.Uint64(amount),
		Spendable: spendable, CapturedSlot: slot, BoundarySlot: slot,
	}
}

// TestDRepPendingCreditMatchesTheDelegatorJoin drives output writes, a round
// credit, DRep delegation and registration changes between the output write
// and the read, folds, an eligibility change, deletions and a rollback, and
// requires the maintained per-round totals to equal the delegator join after
// every step.
func TestDRepPendingCreditMatchesTheDelegatorJoin(t *testing.T) {
	t.Parallel()
	testDRepPendingCreditScenario(t, newMigratedSQLiteStore(t))
}

func testDRepPendingCreditScenario(t *testing.T, store *Store) {
	t.Helper()
	ctx := context.Background()
	drepA := []byte("drep-a-credential-28-bytes-aaaa")
	drepB := []byte("drep-b-credential-28-bytes-bbbb")

	check := func(step string) {
		t.Helper()
		drift, err := store.drepPendingDrift(ctx)
		require.NoError(t, err, step)
		require.Empty(t, drift, step)
		for _, tc := range []struct {
			col    string
			values []any
		}{
			// The predefined types are the ones read by type; the join also
			// counts an undelegated account under type 0, which no read asks for.
			{"drep_type", []any{uint64(2), uint64(3)}},
			{"drep", []any{drepA, drepB}},
		} {
			// An expiry gate every account passes selects the delegator join.
			wantCred, wantType, err := store.pendingDRepCreditJoin(
				ctx, store.writeDB, 1, tc.col, tc.values,
			)
			require.NoError(t, err, step)
			gotCred, gotType, err := store.pendingDRepCreditsFor(
				ctx, store.writeDB, 0, tc.col, tc.values,
			)
			require.NoError(t, err, step)
			// A DRep whose credits sum to zero is absent from one read and
			// zero in the other.
			dropZero := func(m map[string]uint64) {
				for k, v := range m {
					if v == 0 {
						delete(m, k)
					}
				}
			}
			dropZeroType := func(m map[uint64]uint64) {
				for k, v := range m {
					if v == 0 {
						delete(m, k)
					}
				}
			}
			dropZero(wantCred)
			dropZero(gotCred)
			dropZeroType(wantType)
			dropZeroType(gotType)
			require.Equal(t, wantCred, gotCred, step+" by credential")
			require.Equal(t, wantType, gotType, step+" by type")
		}
	}
	delegate := func(n int, active bool, drep []byte, drepType uint64, slot uint64) {
		t.Helper()
		require.NoError(t, store.withWriteTransaction(nil,
			func(db queryer, ctx context.Context) error {
				return store.updateCertificateAccount(ctx, db, 0, powerKey(n), slot,
					certificateAccountState{active: active, drep: drep, drepType: drepType})
			}))
	}

	for i, acct := range []models.Account{
		{StakingKey: powerKey(1), Drep: drepA, DrepType: 0, Active: true},
		{StakingKey: powerKey(2), Drep: drepA, DrepType: 0, Active: true},
		{StakingKey: powerKey(3), Drep: drepB, DrepType: 1, Active: true},
		{StakingKey: powerKey(4), DrepType: models.DrepTypeAlwaysAbstain, Active: true},
		{StakingKey: powerKey(5), DrepType: models.DrepTypeAlwaysNoConfidence, Active: true},
		{StakingKey: powerKey(6), Active: true},
		{StakingKey: powerKey(7), Drep: drepB, DrepType: 1, Active: false},
	} {
		acct.AddedSlot = uint64(10 + i)
		require.NoError(t, store.CreateAccount(nil, &acct))
	}
	check("accounts")

	var outputs []*models.RewardAccountOutput
	for n := 1; n <= 7; n++ {
		outputs = append(outputs,
			pendingOutput(n, 5, uint64(100*n), true, 500),
			pendingOutput(n, 6, uint64(7*n), true, 600),
		)
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	check("outputs written")
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 5, BoundarySlot: 500}, nil,
	))
	check("round credited")
	byCred, _, err := store.pendingDRepCreditsFor(
		ctx, store.writeDB, 0, "drep", []any{drepA},
	)
	require.NoError(t, err)
	require.Equal(t, uint64(100+200), byCred[models.NewStakeCredentialRef(0, drepA).MapKey()])

	delegate(1, true, drepB, 0, 31)
	check("re-delegated after the outputs were written")
	delegate(2, true, nil, models.DrepTypeAlwaysAbstain, 32)
	check("re-delegated to a predefined drep")
	delegate(3, false, drepB, 1, 33)
	check("deregistered")
	delegate(3, true, drepA, 1, 34)
	check("registered again")

	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 6, BoundarySlot: 600}, nil,
	))
	check("second round credited")

	require.NoError(t, store.FoldPendingRewardAccountOutputs(0, powerKey(1), nil))
	check("one credential folded")
	claimed, err := store.ClaimUnfoldedRewardCredits(5, 2, nil)
	require.NoError(t, err)
	require.NotEmpty(t, claimed)
	check("claimed a chunk")

	flip := pendingOutput(4, 6, 28, false, 600)
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{flip}, nil))
	check("eligibility changed")
	guarded := pendingOutput(5, 6, 35, true, 600)
	guarded.Guarded = true
	require.NoError(t, store.SaveRewardAccountOutputs([]*models.RewardAccountOutput{guarded}, nil))
	check("guarded")

	require.NoError(t, store.DeleteRewardStateAfterSlot(550, nil))
	check("rollback past a round's outputs")
	require.NoError(t, store.SaveRewardAccountOutputs(outputs[1:3], nil))
	check("outputs written again")
	require.NoError(t, store.DeleteRewardOutputsForEpoch(6, nil))
	check("epoch deleted")
}
