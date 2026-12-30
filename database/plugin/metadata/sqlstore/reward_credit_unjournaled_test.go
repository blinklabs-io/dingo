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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// journalMode selects how a fixture's claimed credits are written: the journal
// path every credit took before (legacy), or credits that name their round, so
// that a round at or above the watermark writes no journal row.
type journalMode int

const (
	journalLegacy journalMode = iota
	journalFree
)

// ensureWatermark sets the journal watermark of a store as its first fold
// would, which is 0 while the store holds no round.
func ensureWatermark(t *testing.T, store *Store) uint64 {
	t.Helper()
	var epoch uint64
	require.NoError(t, store.withWriteTransaction(nil,
		func(db queryer, ctx context.Context) error {
			var err error
			epoch, err = store.ensureRewardCreditJournalWatermark(ctx, db)
			return err
		}))
	return epoch
}

// foldEpochRound folds the unfolded credits of one round, a chunk and a
// transaction at a time, with credits written as mode says.
func foldEpochRound(
	t *testing.T,
	store *Store,
	epoch uint64,
	mode journalMode,
) {
	t.Helper()
	for {
		txn := store.Transaction(context.Background())
		claimed, err := store.ClaimUnfoldedRewardCredits(epoch, 7, txn)
		require.NoError(t, err)
		if len(claimed) > 0 {
			credits := foldCredits(claimed)
			if mode == journalFree {
				for i := range credits {
					epoch := claimed[i].Epoch
					credits[i].FoldedRoundEpoch = &epoch
				}
			}
			require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
		}
		require.NoError(t, txn.Commit())
		if len(claimed) < 7 {
			return
		}
	}
}

// addFoldRound credits a second round to every credential of w at boundary,
// after the round seedFoldFixture credited, without writing their accounts.
func addFoldRound(
	t *testing.T,
	store *Store,
	w *stakeWorkload,
	epoch, boundary uint64,
) {
	t.Helper()
	var outputs []*models.RewardAccountOutput
	for i, c := range w.creds {
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:   c.stake.Bytes(),
			PoolKeyHash:  c.pool,
			RewardType:   "member",
			Epoch:        epoch,
			Amount:       types.Uint64(700 + 13*i),
			Spendable:    true,
			CapturedSlot: boundary,
			BoundarySlot: boundary,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: epoch, BoundarySlot: boundary},
		nil,
	))
}

func journalCredits(t *testing.T, store *Store) int {
	t.Helper()
	var n int
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT COUNT(*) FROM account_reward_delta WHERE withdrawal = FALSE`,
	).Scan(&n))
	return n
}

func roundBoundary(t *testing.T, store *Store, epoch uint64) uint64 {
	t.Helper()
	var slot uint64
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT boundary_slot FROM reward_credit_round WHERE snapshot_epoch = ?`,
		epoch,
	).Scan(&slot))
	return slot
}

// withdrawFrom applies a withdrawal of the credential's whole balance, a
// quarter of it, at slot, as a transaction does after the fold that read it.
func withdrawFrom(
	t *testing.T,
	store *Store,
	w *stakeWorkload,
	index int,
	slot uint64,
) {
	t.Helper()
	key := w.creds[index].stake.Bytes()
	var reward string
	require.NoError(t, store.writeDB.QueryRow(
		`SELECT reward FROM account WHERE credential_tag = 0 AND staking_key = ?`,
		key,
	).Scan(&reward))
	var balance uint64
	_, err := fmt.Sscan(reward, &balance)
	require.NoError(t, err)
	require.Positive(t, balance)
	hash := []byte(fmt.Sprintf("withdrawal-%d-%d", index, slot))
	require.NoError(t, store.ApplyAccountRewardWithdrawal(
		0, key, balance/4+1, slot, hash, nil,
	))
}

// withdrawals applies the fixture's withdrawals around a round's boundary:
// one credential withdraws after it, one at the boundary slot itself and one
// right after it.
func withdrawals(
	t *testing.T,
	store *Store,
	w *stakeWorkload,
	boundary uint64,
) {
	t.Helper()
	withdrawFrom(t, store, w, 1, boundary+10)
	withdrawFrom(t, store, w, 2, boundary)
	withdrawFrom(t, store, w, 4, boundary+1)
}

type rewardsByCredential map[string]uint64

// accountsAt reads every fixture credential's reward at slot.
func accountsAt(
	t *testing.T,
	store *Store,
	w *stakeWorkload,
	slot uint64,
) rewardsByCredential {
	t.Helper()
	refs := make([]models.StakeCredentialRef, 0, len(w.creds))
	for _, c := range w.creds {
		refs = append(refs, models.NewStakeCredentialRef(0, c.stake.Bytes()))
	}
	accounts, err := store.GetAccountsByCredentialAtSlot(refs, slot, nil)
	require.NoError(t, err)
	ret := make(rewardsByCredential, len(accounts))
	for key, account := range accounts {
		ret[key] = uint64(account.Reward)
	}
	return ret
}

// rollbackTo is the rollback the truncate path performs: the account rewards
// first, because they read the outputs and rounds the reward state rollback
// unfolds and deletes.
func rollbackTo(t *testing.T, store *Store, slot uint64) {
	t.Helper()
	txn := store.Transaction(context.Background())
	require.NoError(t, store.DeleteAccountRewardsAfterSlot(slot, txn))
	require.NoError(t, store.DeleteRewardStateAfterSlot(slot, txn))
	require.NoError(t, txn.Commit())
}

// restState is the state a rollback must restore to what the journal gave:
// every table the fold writes except the journal itself.
func restState(t *testing.T, store *Store) map[string][]string {
	t.Helper()
	state := foldState(t, store)
	delete(state, "account_reward_delta")
	return state
}

// TestFoldAtWatermarkWritesNoJournalRow folds a credited round at an epoch at
// or above the watermark and requires no journal credit row, with every
// other table equal to the one the journaled fold writes.
func TestFoldAtWatermarkWritesNoJournalRow(t *testing.T) {
	t.Parallel()
	legacy := newMigratedSQLiteStore(t)
	free := newMigratedSQLiteStore(t)
	require.Zero(t, ensureWatermark(t, free))
	seedFoldFixture(t, legacy, 40)
	seedFoldFixture(t, free, 40)
	foldEpochRound(t, legacy, foldEpoch, journalLegacy)
	foldEpochRound(t, free, foldEpoch, journalFree)

	require.Positive(t, journalCredits(t, legacy))
	require.Zero(t, journalCredits(t, free),
		"a fold at or above the watermark wrote journal credit rows")
	require.Equal(t, restState(t, legacy), restState(t, free))
	requirePoolLiveStakeMatchesRows(t, free)
}

// TestFoldBelowWatermarkStillJournals folds a round older than the watermark
// and requires the journal rows the journaled fold writes.
func TestFoldBelowWatermarkStillJournals(t *testing.T) {
	t.Parallel()
	legacy := newMigratedSQLiteStore(t)
	older := newMigratedSQLiteStore(t)
	seedFoldFixture(t, legacy, 40)
	seedFoldFixture(t, older, 40)
	foldEpochRound(t, legacy, foldEpoch, journalLegacy)
	// The first fold names its round and finds foldEpoch's round already
	// stored, so the watermark is set above it.
	foldEpochRound(t, older, foldEpoch, journalFree)

	require.Equal(t, foldState(t, legacy), foldState(t, older))
	got, err := older.GetSyncState(models.RewardCreditJournalWatermarkKey, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(foldEpoch+1), got)
}

// TestRewardCreditJournalWatermarkIsSetOnce requires an empty store to get 0,
// a store with rounds the epoch above its newest, and either to keep it when
// rounds are added or the fold runs again.
func TestRewardCreditJournalWatermarkIsSetOnce(t *testing.T) {
	t.Parallel()
	empty := newMigratedSQLiteStore(t)
	_, ok, err := empty.rewardCreditJournalWatermark(
		context.Background(), empty.writeDB,
	)
	require.NoError(t, err)
	require.False(t, ok, "the watermark exists before any fold sets it")
	require.Zero(t, ensureWatermark(t, empty))
	for _, epoch := range []uint64{4, 9} {
		require.NoError(t, empty.AddAppliedRewardCreditRound(
			models.RewardCreditRound{SnapshotEpoch: epoch, BoundarySlot: epoch * 100},
			nil,
		))
	}
	require.Zero(t, ensureWatermark(t, empty))
	got, err := empty.GetSyncState(models.RewardCreditJournalWatermarkKey, nil)
	require.NoError(t, err)
	require.Equal(t, "0", got)

	rounds := newMigratedSQLiteStore(t)
	for _, epoch := range []uint64{4, 9} {
		require.NoError(t, rounds.AddAppliedRewardCreditRound(
			models.RewardCreditRound{SnapshotEpoch: epoch, BoundarySlot: epoch * 100},
			nil,
		))
	}
	require.Equal(t, uint64(10), ensureWatermark(t, rounds))
	require.NoError(t, rounds.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: 12, BoundarySlot: 1200}, nil,
	))
	require.Equal(t, uint64(10), ensureWatermark(t, rounds))
	got, err = rounds.GetSyncState(models.RewardCreditJournalWatermarkKey, nil)
	require.NoError(t, err)
	require.Equal(t, "10", got)
}

// TestRollbackOfJournalFreeFoldMatchesJournaledFold rolls two stores holding
// the same state back to the same slots, one folded through the journal and
// one not, and requires the same account balances and live stake. The slots
// fall before the boundary, at it, between the withdrawals, and after them,
// and withdrawals sit at, after and before the boundary slot.
func TestRollbackOfJournalFreeFoldMatchesJournaledFold(t *testing.T) {
	t.Parallel()
	for _, offset := range []int64{-1, 0, 1, 5, 10, 11} {
		t.Run(fmt.Sprintf("boundary%+d", offset), func(t *testing.T) {
			t.Parallel()
			stores := map[journalMode]*Store{}
			var w *stakeWorkload
			var boundary uint64
			for _, mode := range []journalMode{journalLegacy, journalFree} {
				store := newMigratedSQLiteStore(t)
				if mode == journalFree {
					require.Zero(t, ensureWatermark(t, store))
				}
				w = seedFoldFixture(t, store, 40)
				boundary = roundBoundary(t, store, foldEpoch)
				foldEpochRound(t, store, foldEpoch, mode)
				withdrawals(t, store, w, boundary)
				stores[mode] = store
			}
			require.Zero(t, journalCredits(t, stores[journalFree]))
			require.Positive(t, journalCredits(t, stores[journalLegacy]))

			slot := uint64(int64(boundary) + offset)
			for _, store := range stores {
				rollbackTo(t, store, slot)
			}
			want := restState(t, stores[journalLegacy])
			require.Equal(t, want, restState(t, stores[journalFree]))
			requirePoolLiveStakeMatchesRows(t, stores[journalFree])
			if offset < 0 {
				// The rollback reverts the credits: nothing is left to
				// compare if every balance was already zero.
				var credited int
				require.NoError(t, stores[journalFree].writeDB.QueryRow(
					`SELECT COUNT(*) FROM account WHERE reward IS NOT NULL AND reward <> '0'`,
				).Scan(&credited))
				require.Zero(t, credited)
			}
		})
	}
}

// TestHistoricalAccountRewardOfJournalFreeFoldMatchesJournaledFold reads every
// credential's reward at slots around the boundary and the withdrawals from
// two stores, one folded through the journal and one not.
func TestHistoricalAccountRewardOfJournalFreeFoldMatchesJournaledFold(
	t *testing.T,
) {
	t.Parallel()
	stores := map[journalMode]*Store{}
	var w *stakeWorkload
	var boundary uint64
	for _, mode := range []journalMode{journalLegacy, journalFree} {
		store := newMigratedSQLiteStore(t)
		if mode == journalFree {
			require.Zero(t, ensureWatermark(t, store))
		}
		w = seedFoldFixture(t, store, 40)
		boundary = roundBoundary(t, store, foldEpoch)
		foldEpochRound(t, store, foldEpoch, mode)
		withdrawals(t, store, w, boundary)
		stores[mode] = store
	}
	require.Zero(t, journalCredits(t, stores[journalFree]))

	for _, offset := range []int64{-1, 0, 1, 2, 10, 11, 100} {
		slot := uint64(int64(boundary) + offset)
		want := accountsAt(t, stores[journalLegacy], w, slot)
		require.Len(t, want, len(w.creds))
		require.Equal(t, want, accountsAt(t, stores[journalFree], w, slot),
			"rewards at boundary%+d differ", offset)
	}
	// The credits do show: no credential has a reward before the boundary and
	// one that never withdrew holds its credits from it.
	before := accountsAt(t, stores[journalFree], w, boundary-1)
	after := accountsAt(t, stores[journalFree], w, boundary)
	key := models.NewStakeCredentialRef(0, w.creds[3].stake.Bytes()).MapKey()
	require.Zero(t, before[key])
	require.Positive(t, after[key])
}

// TestBoundaryRewardsOfJournalFreeFoldMatchJournaledFold reconstructs every
// credential's reward at epoch boundaries around a round's boundary and its
// withdrawals, as the reward stake inputs read them, from two stores, one
// folded through the journal and one not. The snapshot slot is below every
// boundary, so a credit that is judged by it and not by the boundary differs.
func TestBoundaryRewardsOfJournalFreeFoldMatchJournaledFold(t *testing.T) {
	t.Parallel()
	stores := map[journalMode]*Store{}
	var w *stakeWorkload
	var boundary uint64
	for _, mode := range []journalMode{journalLegacy, journalFree} {
		store := newMigratedSQLiteStore(t)
		if mode == journalFree {
			require.Zero(t, ensureWatermark(t, store))
		}
		w = seedFoldFixture(t, store, 40)
		boundary = roundBoundary(t, store, foldEpoch)
		foldEpochRound(t, store, foldEpoch, mode)
		withdrawals(t, store, w, boundary)
		stores[mode] = store
	}
	require.Zero(t, journalCredits(t, stores[journalFree]))
	selected := make(map[historicalRewardKey]struct{}, len(w.creds))
	for _, c := range w.creds {
		selected[historicalRewardKey{tag: 0, key: string(c.stake.Bytes())}] = struct{}{}
	}
	at := func(store *Store, edge uint64) map[historicalRewardKey]uint64 {
		t.Helper()
		ret, err := store.historicalRewardsAtBoundary(
			context.Background(), store.writeDB, boundary-2, edge, selected,
		)
		require.NoError(t, err)
		return ret
	}
	for _, offset := range []int64{-1, 0, 1, 2, 10, 11, 100} {
		edge := uint64(int64(boundary) + offset)
		require.Equal(t, at(stores[journalLegacy], edge),
			at(stores[journalFree], edge),
			"rewards at boundary%+d differ", offset)
	}
	key := historicalRewardKey{tag: 0, key: string(w.creds[3].stake.Bytes())}
	require.Zero(t, at(stores[journalFree], boundary-1)[key])
	require.Positive(t, at(stores[journalFree], boundary)[key])
}

// TestMixedJournalAndJournalFreeRoundsReadAndRollBackExactly folds a round
// older than the watermark through the journal and a later one without it,
// then reads and rolls back across both, against a store that journaled both.
func TestMixedJournalAndJournalFreeRoundsReadAndRollBackExactly(t *testing.T) {
	t.Parallel()
	const secondEpoch = foldEpoch + 2
	build := func(t *testing.T, mode journalMode) (*Store, *stakeWorkload, uint64, uint64) {
		t.Helper()
		store := newMigratedSQLiteStore(t)
		w := seedFoldFixture(t, store, 40)
		first := roundBoundary(t, store, foldEpoch)
		second := first + 500
		// The first fold sets the watermark above the first round.
		foldEpochRound(t, store, foldEpoch, mode)
		withdrawals(t, store, w, first)
		// A credential withdraws before the second boundary, and two at and
		// after it, after the fold of the round credited there.
		withdrawFrom(t, store, w, 5, second-5)
		addFoldRound(t, store, w, secondEpoch, second)
		foldEpochRound(t, store, secondEpoch, mode)
		withdrawFrom(t, store, w, 6, second)
		withdrawFrom(t, store, w, 7, second+5)
		return store, w, first, second
	}
	legacy, w, first, second := build(t, journalLegacy)
	free, _, _, _ := build(t, journalFree)

	var journaled, freeAtSecond int
	require.NoError(t, free.writeDB.QueryRow(
		`SELECT COUNT(*) FROM account_reward_delta WHERE withdrawal = FALSE AND added_slot = ?`,
		first,
	).Scan(&journaled))
	require.NoError(t, free.writeDB.QueryRow(
		`SELECT COUNT(*) FROM account_reward_delta WHERE withdrawal = FALSE AND added_slot = ?`,
		second,
	).Scan(&freeAtSecond))
	require.Positive(t, journaled, "the round below the watermark lost its journal rows")
	require.Zero(t, freeAtSecond, "the round at the watermark wrote journal rows")
	got, err := free.GetSyncState(models.RewardCreditJournalWatermarkKey, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(foldEpoch+1), got)

	for _, slot := range []uint64{
		first - 1, first, first + 10, second - 6, second - 5, second - 1,
		second, second + 1, second + 5, second + 6,
	} {
		require.Equal(t,
			accountsAt(t, legacy, w, slot), accountsAt(t, free, w, slot),
			"rewards at slot %d differ", slot)
	}

	// A rollback to between the rounds keeps the first round's credits and
	// reverts the second's once; one below both reverts both.
	for _, slot := range []uint64{second - 100, first - 1} {
		t.Run(fmt.Sprintf("rollback%d", slot), func(t *testing.T) {
			legacy, _, _, _ := build(t, journalLegacy)
			free, _, _, _ := build(t, journalFree)
			rollbackTo(t, legacy, slot)
			rollbackTo(t, free, slot)
			require.Equal(t, restState(t, legacy), restState(t, free))
			requirePoolLiveStakeMatchesRows(t, free)
		})
	}
}

// TestEpochBoundaryStakeOfJournalFreeFoldMatchesJournaledFold reads the pool
// stake GetEpochBoundaryStakeByPools reports for a snapshot slot below a
// round's boundary and an epoch boundary around it, from two stores, one
// folded through the journal and one not. At the round's boundary slot the
// credits are visible to the snapshot, so a journal-free credit judged by the
// snapshot slot and not by the boundary shows as a difference.
func TestEpochBoundaryStakeOfJournalFreeFoldMatchesJournaledFold(t *testing.T) {
	t.Parallel()
	stores := map[journalMode]*Store{}
	var w *stakeWorkload
	var boundary uint64
	for _, mode := range []journalMode{journalLegacy, journalFree} {
		store := newMigratedSQLiteStore(t)
		if mode == journalFree {
			require.Zero(t, ensureWatermark(t, store))
		}
		w = seedFoldFixture(t, store, 40)
		boundary = roundBoundary(t, store, foldEpoch)
		foldEpochRound(t, store, foldEpoch, mode)
		withdrawals(t, store, w, boundary)
		stores[mode] = store
	}
	require.Zero(t, journalCredits(t, stores[journalFree]))
	stakeAt := func(store *Store, edge uint64) (map[string]uint64, map[string]uint64) {
		t.Helper()
		stakes, delegators, err := store.GetEpochBoundaryStakeByPools(
			w.pools, boundary-2, edge, nil, 0, 0, nil,
		)
		require.NoError(t, err)
		return stakes, delegators
	}
	for _, offset := range []int64{-1, 0, 1, 2, 10, 11, 100} {
		edge := uint64(int64(boundary) + offset)
		wantStakes, wantDelegators := stakeAt(stores[journalLegacy], edge)
		gotStakes, gotDelegators := stakeAt(stores[journalFree], edge)
		require.Equal(t, wantDelegators, gotDelegators,
			"delegators at boundary%+d differ", offset)
		require.Equal(t, wantStakes, gotStakes,
			"stake at boundary%+d differs", offset)
	}
	// The credits do show: every pool's stake grows at the round's boundary.
	before, _ := stakeAt(stores[journalFree], boundary-1)
	after, _ := stakeAt(stores[journalFree], boundary)
	for _, pool := range w.pools {
		require.Greater(t, after[string(pool)], before[string(pool)])
	}
}

// TestJournalFreeCreditRepeatedAcrossChunksCountsOnce passes one journal-free
// credit more times than a credit batch holds, so its copies span two
// batches, and requires the balance of a call that passes it once.
func TestJournalFreeCreditRepeatedAcrossChunksCountsOnce(t *testing.T) {
	t.Parallel()
	build := func(t *testing.T, copies int) *Store {
		t.Helper()
		store := newMigratedSQLiteStore(t)
		require.Zero(t, ensureWatermark(t, store))
		seedFoldFixture(t, store, 5)
		txn := store.Transaction(context.Background())
		claimed, err := store.ClaimUnfoldedRewardCredits(foldEpoch, 100, txn)
		require.NoError(t, err)
		require.NotEmpty(t, claimed)
		credits := foldCredits(claimed)
		for i := range credits {
			epoch := claimed[i].Epoch
			credits[i].FoldedRoundEpoch = &epoch
		}
		for range copies - 1 {
			credits = append(credits, credits[0])
		}
		require.NoError(t, store.AddAccountRewardsByCredential(credits, txn))
		require.NoError(t, txn.Commit())
		return store
	}
	once := build(t, 1)
	repeated := build(t, maxRewardCreditBatchSize+1)
	require.Zero(t, journalCredits(t, repeated))
	require.Equal(t, restState(t, once), restState(t, repeated))
	requirePoolLiveStakeMatchesRows(t, repeated)
}
