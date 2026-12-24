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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/stretchr/testify/require"
)

const (
	survivalSnapshotEpoch = uint64(1)
	survivalNewEpoch      = uint64(4)
	survivalCapturedSlot  = uint64(200)
	survivalBoundarySlot  = uint64(1_200)
)

func commitRewardPrecomputePrefix(t *testing.T, ls *LedgerState) {
	t.Helper()
	round, ok, err := ls.engine().ResolveStakeRewardPrecomputeRound(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	)
	require.NoError(t, err)
	require.True(t, ok)
	done, err := ls.stakeRewardPrecomputeChunkStep(round)
	require.NoError(t, err)
	require.False(t, done)
	cursor, err := epochengine.LoadRewardPrecomputeCursor(
		ls.ledgerDB(), nil, survivalSnapshotEpoch,
	)
	require.NoError(t, err)
	require.NotNil(t, cursor)
	require.False(t, cursor.Done)
	require.Equal(t, rewardTestPoolLimit, cursor.CompletedPools)
}

func requirePrecomputeReusable(t *testing.T, ls *LedgerState) {
	t.Helper()
	txn := ls.db.Transaction(context.Background(), false)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		_, ok, err := ls.engine().PrecomputedStakeRewardApplication(
			context.Background(),
			txn, survivalNewEpoch, survivalBoundarySlot,
		)
		require.NoError(t, err)
		require.True(t, ok, "the boundary must find the precompute")
		return nil
	}))
}

// TestRewardPrecomputeSurvivesRollbackAboveCapturedSlot pins that a finished
// precompute outlives every rollback that stays above its captured slot: the
// rollback's reward-state sweep keeps its rows, and a re-run under the new
// rollback generation accepts them instead of recomputing the round.
func TestRewardPrecomputeSurvivesRollbackAboveCapturedSlot(t *testing.T) {
	t.Parallel()
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, rewardTestPoolLimit+1, 2, 7)
	target := fxPoint(survivalCapturedSlot + 300)
	fxTip(t, ls, target)
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	want := snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3)
	require.Len(t, want.poolOutputs, rewardTestPoolLimit+1)
	fxTip(t, ls, fxPoint(survivalCapturedSlot+400))

	// A rollback into the epoch the round is applied at, below its
	// application boundary.
	fxRollback(t, ls, target)
	ls.rewardInputGeneration.Add(2)
	require.Equal(t, want, snapshotRewardPrecomputeOutputs(
		t, db, survivalSnapshotEpoch, 3,
	), "the rollback must keep the precomputed outputs")

	ls.ldb = &rewardPrecomputeDB{
		LedgerDB: ls.ledgerDB(),
		beforePoolOutputs: func([]*models.RewardPoolOutput) {
			t.Error("a re-run must reuse the committed outputs")
		},
	}
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	require.Equal(t, want, snapshotRewardPrecomputeOutputs(
		t, db, survivalSnapshotEpoch, 3,
	))
	requirePrecomputeReusable(t, ls)
}

// TestRewardPrecomputeRestartsWhenCommittedOutputsAreGone is the negative
// case of resumption: when a stored cursor's claimed outputs are missing,
// a re-run recomputes the entire round and matches an uninterrupted run.
func TestRewardPrecomputeRestartsWhenCommittedOutputsAreGone(t *testing.T) {
	t.Parallel()
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, rewardTestPoolLimit+1, 2, 7)
	commitRewardPrecomputePrefix(t, ls)
	partial := snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3)
	require.Len(t, partial.poolOutputs, rewardTestPoolLimit)
	deleteRewardOutputsKeepingCursor(t, ls, survivalSnapshotEpoch)

	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	fresh, freshDB := seedMultiPoolRewardPrecomputeFixture(t, rewardTestPoolLimit+1, 2, 7)
	require.NoError(t, fresh.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	require.Equal(
		t,
		snapshotRewardPrecomputeOutputs(t, freshDB, survivalSnapshotEpoch, 3),
		snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3),
	)
	requirePrecomputeReusable(t, ls)
}

// TestRewardPrecomputeResumesAcrossRollbackGeneration pins resumption: a run
// interrupted by a rollback that leaves its inputs untouched continues from
// its cursor under the new generation, keeping the committed chunks' rows.
func TestRewardPrecomputeResumesAcrossRollbackGeneration(t *testing.T) {
	t.Parallel()
	ls, db := seedMultiPoolRewardPrecomputeFixture(t, rewardTestPoolLimit+1, 2, 7)
	commitRewardPrecomputePrefix(t, ls)
	firstChunk := snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3)
	require.Len(t, firstChunk.poolOutputs, rewardTestPoolLimit)
	ls.rewardInputGeneration.Add(2)

	var written []string
	ls.ldb = &rewardPrecomputeDB{
		LedgerDB: ls.ledgerDB(),
		beforePoolOutputs: func(outputs []*models.RewardPoolOutput) {
			for _, output := range outputs {
				written = append(written, string(output.PoolKeyHash))
			}
		},
	}
	require.NoError(t, ls.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	lastPool := chunkedFixtureCredential(0x40, rewardTestPoolLimit+1)
	require.Equal(t, []string{string(lastPool)}, written,
		"a ready cursor keeps the committed chunk across generations")
	resumed := snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3)
	require.Len(t, resumed.poolOutputs, rewardTestPoolLimit+1)
	for key, output := range firstChunk.poolOutputs {
		require.Equal(t, output, resumed.poolOutputs[key])
	}
	for key, output := range firstChunk.accountOutputs {
		require.Equal(t, output, resumed.accountOutputs[key])
	}
	requirePrecomputeReusable(t, ls)

	// The resumed result equals an uninterrupted run's.
	fresh, freshDB := seedMultiPoolRewardPrecomputeFixture(t, rewardTestPoolLimit+1, 2, 7)
	require.NoError(t, fresh.runChunkedStakeRewardPrecompute(
		survivalNewEpoch, survivalCapturedSlot, survivalBoundarySlot,
	))
	require.Equal(
		t,
		snapshotRewardPrecomputeOutputs(t, freshDB, survivalSnapshotEpoch, 3),
		snapshotRewardPrecomputeOutputs(t, db, survivalSnapshotEpoch, 3),
	)
}
