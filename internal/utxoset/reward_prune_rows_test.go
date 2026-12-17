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

package utxoset_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// rewardRowCounts is the number of stake rows and derived account rows seeded
// for each epoch: none, one, a few, and a window epoch of several.
var rewardRowCounts = map[uint64]int{
	1: 0, 2: 1, 3: 3, 4: 2_000, 5: 7, 6: 2_000, 7: 2,
}

func seedRewardEpochs(
	t *testing.T,
	set *utxoset.Set,
	counts map[uint64]int,
) {
	t.Helper()
	slot := uint64(10)
	for epoch := uint64(1); epoch <= 7; epoch++ {
		n := counts[epoch]
		changes := ledger.LedgerChanges{
			RewardInputs: []ledger.RewardInputChange{{
				Kind: ledger.RewardInputStakes, Epoch: epoch,
				Stakes: stakeRows(epoch, n, slot),
			}},
			RewardDerived: []ledger.RewardDerivedChange{
				{
					Kind: ledger.RewardDerivedPools, Epoch: epoch,
					Pools: []*models.RewardPoolOutput{derivedPool(epoch, slot)},
				},
				{
					Kind: ledger.RewardDerivedAccounts, Epoch: epoch,
					Accounts: derivedAccounts(epoch, n, slot),
				},
				{
					Kind: ledger.RewardDerivedCursor, Epoch: epoch,
					Slot: slot, Cursor: []byte(`{"done":true}`),
				},
			},
		}
		tip := ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
		require.NoError(t, set.ApplyLedgerChanges(&tip, changes))
		slot += 10
	}
}

func applyRewardPrune(t *testing.T, set *utxoset.Set, below, slot uint64) {
	t.Helper()
	tip := ocommon.NewPoint(slot, bytes.Repeat([]byte{byte(slot)}, 32))
	require.NoError(t, set.ApplyLedgerChanges(&tip, ledger.LedgerChanges{
		RewardInputs: []ledger.RewardInputChange{{
			Kind: ledger.RewardInputPrune, PruneBelow: below,
		}},
	}))
	require.NoError(t, set.ApplyLedgerChanges(&tip, ledger.LedgerChanges{
		RewardDerived: []ledger.RewardDerivedChange{{
			Kind: ledger.RewardDerivedPrune, PruneBelow: below,
		}},
	}))
}

// requireRewardRows requires the set to hold the seeded rows of every epoch
// from from up and none of the epochs below it.
func requireRewardRows(
	t *testing.T,
	set *utxoset.Set,
	counts map[uint64]int,
	from uint64,
) {
	t.Helper()
	for epoch := uint64(1); epoch <= 7; epoch++ {
		kept := 0
		if epoch >= from {
			kept = counts[epoch]
		}
		stakes, err := set.RewardStakeRows(epoch, nil, nil, nil)
		require.NoError(t, err)
		require.Len(t, stakes, kept, "stake rows of epoch %d", epoch)
		accounts, err := set.RewardAccountOutputRows(epoch, nil)
		require.NoError(t, err)
		require.Len(t, accounts, kept, "derived rows of epoch %d", epoch)
		pools, err := set.RewardPoolOutputRows(epoch, nil)
		require.NoError(t, err)
		require.Equal(
			t, epoch >= from, len(pools) == 1, "pool rows of epoch %d", epoch,
		)
		_, ok, err := set.RewardCursorRow(epoch, nil)
		require.NoError(t, err)
		require.Equal(t, epoch >= from, ok, "cursor of epoch %d", epoch)
	}
}

func requireSameStore(t *testing.T, want, got *utxoset.Set) {
	t.Helper()
	wantKeys, err := want.StoreKeysForTest()
	require.NoError(t, err)
	gotKeys, err := got.StoreKeysForTest()
	require.NoError(t, err)
	require.Equal(t, wantKeys, gotKeys, "the store holds the same rows")
}

// Deleting the reward rows below the window ahead of the commit prune has
// already removed them all, from the stake input, derived and cursor families,
// leaving the window; the commit prune then leaves the store holding the rows
// the single commit prune alone leaves. Running it again, or over a higher
// epoch, finishes the work.
func TestPruneRewardRowsBeforeMatchesTheCommitPrune(t *testing.T) {
	t.Parallel()
	pruneMatchesCommitPrune(t, rewardRowCounts)
}

// The same, with an epoch holding more rows than one store transaction takes
// to delete, so the wipe crosses a transaction boundary.
func TestPruneRewardRowsBeforeMatchesTheCommitPruneAcrossTransactions(
	t *testing.T,
) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"single-goroutine write and wipe of 150k rows across store "+
			"transactions; the transaction-boundary case runs in the "+
			"un-instrumented jobs",
	)
	pruneMatchesCommitPrune(t, map[uint64]int{
		1: 1, 2: 150_000, 3: 3, 4: 150_000, 5: 7, 6: 3, 7: 2,
	})
}

func pruneMatchesCommitPrune(t *testing.T, counts map[uint64]int) {
	t.Helper()
	open := func() *utxoset.Set {
		set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
		require.NoError(t, err)
		t.Cleanup(func() { _ = set.Close() })
		seedRewardEpochs(t, set, counts)
		return set
	}
	const below, slot = 5, 100
	ctx := context.Background()
	whole := open()
	applyRewardPrune(t, whole, below, slot)

	pieces := open()
	// A lower epoch first, as a run that stopped early leaves it.
	require.NoError(t, pieces.PruneRewardRowsBefore(ctx, 3))
	requireRewardRows(t, pieces, counts, 3)
	require.NoError(t, pieces.PruneRewardRowsBefore(ctx, below))
	// Nothing is left for the commit prune, which applies under the lock,
	// to delete, and the window is whole.
	requireRewardRows(t, pieces, counts, below)
	require.NoError(t, pieces.PruneRewardRowsBefore(ctx, below))
	applyRewardPrune(t, pieces, below, slot)

	requireRewardRows(t, pieces, counts, below)
	requireSameStore(t, whole, pieces)
}

// The window is never touched: pruning below the oldest epoch deletes nothing.
func TestPruneRewardRowsBeforeLeavesTheWindow(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	counts := rewardRowCounts
	seedRewardEpochs(t, set, counts)
	before, err := set.StoreKeysForTest()
	require.NoError(t, err)
	for _, below := range []uint64{0, 1} {
		require.NoError(t, set.PruneRewardRowsBefore(context.Background(), below))
	}
	after, err := set.StoreKeysForTest()
	require.NoError(t, err)
	require.Equal(t, before, after)
}

// A prune whose context is done deletes nothing and reports why.
func TestPruneRewardRowsBeforeStopsOnCancel(t *testing.T) {
	t.Parallel()
	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	seedRewardEpochs(t, set, rewardRowCounts)
	before, err := set.StoreKeysForTest()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, set.PruneRewardRowsBefore(ctx, 5), context.Canceled)
	after, err := set.StoreKeysForTest()
	require.NoError(t, err)
	require.Equal(t, before, after)
}
