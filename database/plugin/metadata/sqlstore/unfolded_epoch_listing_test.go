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
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// The claim fixture leaves account 1 an unfolded credit in each of epochs 5
// to 7, so these tests read its pending credits by epoch.

func countEpochProbes(recorder *statementRecorder, mark int) int {
	n := 0
	for _, execution := range recorder.executions()[mark:] {
		if strings.Contains(execution.query, "SELECT MIN(epoch)") {
			n++
		}
	}
	return n
}

// pendingOfAccount1 reads account 1's unfolded credits by epoch through the
// power read, in txn.
func pendingOfAccount1(
	t *testing.T,
	store *Store,
	txn types.Txn,
) map[int64]int64 {
	t.Helper()
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	ref := models.NewStakeCredentialRef(0, powerKey(1))
	powers, _, err := store.drepPower().readAccountPowers(
		ctx, db, []models.StakeCredentialRef{ref},
	)
	require.NoError(t, err)
	return powers[ref.MapKey()].pending
}

func seededPending(epochs ...uint64) map[int64]int64 {
	ret := make(map[int64]int64, len(epochs))
	for _, epoch := range epochs {
		ret[int64(epoch)] = int64(claimDRepAmounts.amount(1, epoch))
	}
	return ret
}

func claimedEpochs(outputs []*models.RewardAccountOutput) []uint64 {
	ret := make([]uint64, 0, len(outputs))
	for _, output := range outputs {
		ret = append(ret, output.Epoch)
	}
	return ret
}

func claimAccount1(
	t *testing.T,
	store *Store,
	txn types.Txn,
) []uint64 {
	t.Helper()
	claimed, err := store.ClaimPendingRewardCreditsForCredential(
		0, powerKey(1), txn,
	)
	require.NoError(t, err)
	return claimedEpochs(claimed)
}

func creditRound(
	t *testing.T,
	store *Store,
	txn types.Txn,
	epoch, slot uint64,
) {
	t.Helper()
	require.NoError(t, store.AddAppliedRewardCreditRound(
		models.RewardCreditRound{SnapshotEpoch: epoch, BoundarySlot: slot}, txn,
	))
}

// foldAllRounds folds every seeded credit through the claim by round, which
// lists no epochs, so a later read is the first to list them.
func foldAllRounds(t *testing.T, store *Store, txn types.Txn) {
	t.Helper()
	creditRound(t, store, txn, 7, 900)
	for epoch := uint64(5); epoch <= 7; epoch++ {
		claimed, err := store.ClaimUnfoldedRewardCredits(epoch, 100, txn)
		require.NoError(t, err)
		require.Len(t, claimed, 4)
	}
}

func saveEpoch8(t *testing.T, store *Store, txn types.Txn) {
	t.Helper()
	require.NoError(t, store.SaveRewardAccountOutputs(
		[]*models.RewardAccountOutput{pendingOutput(
			1, 8, claimDRepAmounts.amount(1, 8), true, 800,
		)}, txn,
	))
}

func beginSeededTxn(t *testing.T) (*Store, *statementRecorder, types.Txn) {
	t.Helper()
	store, recorder := newRecordingSQLiteStore(t)
	seedClaimDRep(t, store)
	txn := store.Transaction(context.Background())
	t.Cleanup(func() { _ = txn.Rollback() })
	return store, recorder, txn
}

func TestUnfoldedEpochsListedOncePerTransaction(t *testing.T) {
	t.Parallel()
	store, recorder, txn := beginSeededTxn(t)
	mark := len(recorder.executions())
	for range 10 {
		require.Equal(
			t,
			seededPending(5, 6, 7),
			pendingOfAccount1(t, store, txn),
		)
	}
	require.Equal(t, []uint64{5, 6}, claimAccount1(t, store, txn))
	require.Empty(t, claimAccount1(t, store, txn))
	// One listing of three epochs: a seek per epoch and one to find the end.
	require.Equal(t, 4, countEpochProbes(recorder, mark))
}

func TestUnfoldedEpochsSeeOutputsSavedAfterListing(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	require.Equal(t, seededPending(5, 6, 7), pendingOfAccount1(t, store, txn))
	saveEpoch8(t, store, txn)
	require.Equal(
		t,
		seededPending(5, 6, 7, 8),
		pendingOfAccount1(t, store, txn),
	)
	creditRound(t, store, txn, 8, 900)
	require.Equal(t, []uint64{5, 6, 8}, claimAccount1(t, store, txn))
}

func TestUnfoldedEpochsAfterFoldingEverything(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	creditRound(t, store, txn, 7, 700)
	require.Equal(t, seededPending(5, 6, 7), pendingOfAccount1(t, store, txn))
	require.Equal(t, []uint64{5, 6, 7}, claimAccount1(t, store, txn))
	require.Empty(t, pendingOfAccount1(t, store, txn))
	require.Empty(t, claimAccount1(t, store, txn))
}

// A claim that found no unfolded epoch still claims an output saved later.
func TestUnfoldedEpochsClaimSeesOutputsSavedAfterEmptyListing(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	foldAllRounds(t, store, txn)
	require.Empty(t, claimAccount1(t, store, txn))
	saveEpoch8(t, store, txn)
	creditRound(t, store, txn, 8, 900)
	require.Equal(t, []uint64{8}, claimAccount1(t, store, txn))
}

// A rollback of credited rounds unfolds their outputs, which adds epochs.
func TestUnfoldedEpochsSeeOutputsUnfoldedAfterListing(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	foldAllRounds(t, store, txn)
	require.Empty(t, pendingOfAccount1(t, store, txn))
	require.NoError(t, store.DeleteRewardStateAfterSlot(800, txn))
	require.Equal(t, seededPending(7), pendingOfAccount1(t, store, txn))
}

func TestUnfoldedEpochsSeeSavepointRollback(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	savepointer, ok := txn.(*sqlTxn)
	require.True(t, ok)
	require.NoError(t, savepointer.SavePoint("fold"))
	foldAllRounds(t, store, txn)
	// Listed after the fold, so the listing holds no epoch.
	require.Empty(t, pendingOfAccount1(t, store, txn))
	require.NoError(t, savepointer.RollbackTo("fold"))
	require.Equal(t, seededPending(5, 6, 7), pendingOfAccount1(t, store, txn))
}

func TestUnfoldedEpochsSeeDRepPowerBatchRollback(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	db, ctx, err := store.dbFromTxn(txn)
	require.NoError(t, err)
	failed := errors.New("batch failed")
	err = store.withDRepPowerBatch(ctx, db, func(context.Context) error {
		foldAllRounds(t, store, txn)
		require.Empty(t, pendingOfAccount1(t, store, txn))
		return failed
	})
	require.ErrorIs(t, err, failed)
	require.Equal(t, seededPending(5, 6, 7), pendingOfAccount1(t, store, txn))
}

func TestUnfoldedEpochsDroppedWithTransaction(t *testing.T) {
	t.Parallel()
	store, _, txn := beginSeededTxn(t)
	saveEpoch8(t, store, txn)
	require.Equal(
		t,
		seededPending(5, 6, 7, 8),
		pendingOfAccount1(t, store, txn),
	)
	require.NoError(t, txn.Rollback())
	require.Empty(t, store.unfoldedEpochs.txns)

	next := store.Transaction(context.Background())
	t.Cleanup(func() { _ = next.Rollback() })
	require.Equal(t, seededPending(5, 6, 7), pendingOfAccount1(t, store, next))
	require.NoError(t, next.Commit())
	require.Empty(t, store.unfoldedEpochs.txns)

	// An implicit write transaction drops its entry too.
	require.Equal(t, []uint64{5, 6}, claimAccount1(t, store, nil))
	require.Empty(t, store.unfoldedEpochs.txns)
}

func TestUnfoldedEpochsOpenedOnlyForSQLite(t *testing.T) {
	t.Parallel()
	tx := &sql.Tx{}
	for _, tc := range []struct {
		name    string
		dialect Dialect
		opened  bool
	}{
		{"sqlite", SQLiteDialect(), true},
		{"postgres", PostgresDialect(), false},
		{"mysql", MySQLDialect(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store := &Store{dialect: tc.dialect}
			store.keepUnfoldedEpochs(tx)
			if tc.opened {
				require.Contains(t, store.unfoldedEpochs.txns, tx)
			} else {
				require.Empty(t, store.unfoldedEpochs.txns)
			}
		})
	}
}

// An implicit write transaction keeps its listing, so the fold probes the
// epochs once for each of its reads of them, not once for each statement.
func TestUnfoldedEpochsKeptInImplicitWrite(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	seedClaimDRep(t, store)
	mark := len(recorder.executions())
	require.NoError(t, store.FoldPendingRewardAccountOutputs(
		0, powerKey(1), nil,
	))
	require.Equal(t, 4, countEpochProbes(recorder, mark))
}
