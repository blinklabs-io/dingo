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
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// The power the set maintains for a DRep equals the sum over its delegators
// that the CIP-0163 gated read takes, before and after delegation changes and
// a rollback. The test binary audits every set write against a recompute.
func TestMaintainedDRepPowerEqualsTheSumThroughChangesAndRollback(t *testing.T) {
	t.Parallel()
	ls, db := newExpiryRollbackTestLedgerWithEpochs(
		t, false, 0, expiryRollbackSmallEpochCount,
	)
	reader, ok := ls.config.UtxoSet.(DRepPowerReader)
	require.True(t, ok, "the set maintains DRep power")
	drepA, drepB := bytes.Repeat([]byte{0xa1}, 28), bytes.Repeat([]byte{0xb2}, 28)
	delegator := func(key byte, drep []byte, reward uint64, active bool) models.Account {
		return models.Account{
			StakingKey: bytes.Repeat([]byte{key}, 28), Active: active,
			CreatedSlot: 100, Drep: drep, DrepType: models.DrepTypeAddrKeyHash,
			Reward: types.Uint64(reward),
		}
	}
	check := func(wantA, wantB uint64) {
		t.Helper()
		ldb := ls.ledgerDB()
		for drep, want := range map[string]uint64{
			string(drepA): wantA, string(drepB): wantB,
		} {
			// Gate off is the maintained read; gate on sums the delegators.
			off, err := ldb.GetDRepVotingPower(
				context.Background(), 0, []byte(drep), 0, nil,
			)
			require.NoError(t, err)
			on, err := ldb.GetDRepVotingPower(
				context.Background(), 0, []byte(drep), 1, nil,
			)
			require.NoError(t, err)
			require.Equal(t, want, off)
			require.Equal(t, on, off)
			power, _, kept, err := reader.DRepPower(0, []byte(drep))
			require.NoError(t, err)
			require.True(t, kept, "the set serves the read from its totals")
			require.Equal(t, want, power)
		}
	}
	expiryRollbackAccount(t, ls, db, 150, delegator(1, drepA, 5, true))
	expiryRollbackAccount(t, ls, db, 151, delegator(2, drepA, 7, true))
	expiryRollbackEmptyBlock(t, ls, db, 199)
	check(12, 0)
	expiryRollbackAccount(t, ls, db, 250, delegator(2, drepB, 70, true))
	expiryRollbackAccount(t, ls, db, 251, delegator(1, drepA, 6, false))
	check(0, 70)
	runRollbackRecompute(t, ls, db, 199)
	check(12, 0)

	// A delegator whose reward account expired before the gate's epoch is in
	// the maintained totals and out of the gated sum.
	expired := delegator(3, drepA, 100, true)
	expired.ExpirationEpoch = 3
	expiryRollbackAccount(t, ls, db, 260, expired)
	power := func(gate uint64) uint64 {
		t.Helper()
		got, err := ls.ledgerDB().GetDRepVotingPower(
			context.Background(), 0, drepA, gate, nil,
		)
		require.NoError(t, err)
		return got
	}
	require.Equal(t, uint64(112), power(0), "the maintained read counts it")
	require.Equal(t, uint64(112), power(3), "it is not expired at its last epoch")
	require.Equal(t, uint64(12), power(5), "the gated sum leaves it out")
	runRollbackRecompute(t, ls, db, 199)
	check(12, 0)
}

// A read in a transaction that has staged changes to power inputs equals the
// sum over the delegators as that transaction sees them, and is still
// answered from the set's totals corrected by the staged change.
func TestMaintainedDRepPowerAppliesStagedChanges(t *testing.T) {
	t.Parallel()
	ls, db := newExpiryRollbackTestLedgerWithEpochs(
		t, false, 0, expiryRollbackSmallEpochCount,
	)
	drepA, drepB := bytes.Repeat([]byte{0xa1}, 28), bytes.Repeat([]byte{0xb2}, 28)
	account := func(key byte, drep []byte, reward uint64, slot uint64) models.Account {
		return models.Account{
			StakingKey: bytes.Repeat([]byte{key}, 28), Active: true, CreatedSlot: 100,
			Drep: drep, DrepType: models.DrepTypeAddrKeyHash,
			Reward: types.Uint64(reward), AddedSlot: slot,
		}
	}
	expiryRollbackAccount(t, ls, db, 150, account(1, drepA, 5, 150))
	expiryRollbackAccount(t, ls, db, 151, account(2, drepA, 7, 151))
	txn := db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		// Staged: a reward change, a redelegation, a new delegator and a
		// deregistration, none committed.
		inactive := account(2, drepA, 7, 160)
		inactive.Active = false
		ls.stageLedgerChanges(txn, LedgerChanges{Accounts: []AccountChange{
			{Slot: 160, Account: account(1, drepB, 9, 160)},
			{Slot: 160, Account: inactive},
			{Slot: 160, Account: account(3, drepA, 11, 160)},
		}})
		refs := []models.StakeCredentialRef{
			models.NewStakeCredentialRef(0, drepA),
			models.NewStakeCredentialRef(0, drepB),
		}
		set := ls.config.UtxoSet
		ls.config.UtxoSet = DRepSumForbiddenForTest(set)
		off, err := ls.ledgerDB().GetDRepVotingPowerBatch(
			context.Background(), refs, 0, txn,
		)
		ls.config.UtxoSet = set
		require.NoError(t, err, "the staged change forced the sum")
		on, err := ls.ledgerDB().GetDRepVotingPowerBatch(
			context.Background(), refs, 1, txn,
		)
		require.NoError(t, err)
		require.Equal(t, on, off)
		require.Equal(t, uint64(11), off[refs[0].MapKey()])
		require.Equal(t, uint64(9), off[refs[1].MapKey()])
		return nil
	}))
}

// Across Conway boundaries that ratify and tally DRep power, every gate-off
// power read is answered from the set's totals. Ordinary boundaries defer
// RATIFY, while a hard fork tallies it inside the boundary transaction.
func TestBoundaryDRepPowerReadsUseTheMaintainedTotals(t *testing.T) {
	t.Parallel()

	for _, deferSnapshot := range []bool{false, true} {
		name := "snapshot at boundary"
		if deferSnapshot {
			name = "snapshot deferred"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := newGovDiffScenario(t)
			// A power read summed from the delegators fails the boundary.
			s.ls.config.UtxoSet = DRepSumForbiddenForTest(s.ls.config.UtxoSet)
			if deferSnapshot {
				wireDeferredBoundarySnapshot(s.ls, s.snapshotMgr)
			}
			dumps := s.run(t, 4, func(ls *LedgerState) {
				require.NoError(t, ls.WaitEpochBoundaryJob(t.Context()))
			})
			require.NotZero(t, dumps[len(dumps)-1].DRepPower)
		})
	}
	t.Run("ratification at hard fork", func(t *testing.T) {
		t.Parallel()
		s := newGovDiffScenarioWithOptions(t, govDiffScenarioOptions{noProposals: true})
		seedPlominHardForkWithPayout(t, s)
		s.ls.config.UtxoSet = DRepSumForbiddenForTest(s.ls.config.UtxoSet)
		settle := func(ls *LedgerState) {
			require.NoError(t, ls.WaitEpochBoundaryJob(t.Context()))
		}
		s.run(t, 1, settle)
		require.Nil(t, s.proposalByMarker(t, plominPayoutMarker).RatifiedEpoch)
		jobsBeforeFork := s.ls.ratificationSeq.Load()
		require.Positive(t, jobsBeforeFork)
		dumps := s.run(t, 1, settle)
		require.True(t, s.enacted(t, plominHardForkMarker))
		payout := s.proposalByMarker(t, plominPayoutMarker)
		require.NotNil(t, payout.RatifiedEpoch)
		require.Equal(t, s.epoch.EpochId, *payout.RatifiedEpoch)
		require.Equal(t, jobsBeforeFork, s.ls.ratificationSeq.Load(),
			"the hard fork tally must run in the boundary transaction")
		require.NotZero(t, dumps[0].DRepPower)
	})
}
