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
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// compactionRollbackFixture is a credited reward round with a rollback target
// above its boundary and a reader of every credential's balance.
type compactionRollbackFixture struct {
	f        *epochBoundaryBenchFixture
	credits  map[string]uint64
	boundary uint64
	// before is the tip the tests roll back to.
	before ocommon.Point
	// keys are the credentials a later block writes.
	keys     []string
	balances func() map[string]uint64
}

func newCompactionRollbackFixture(t *testing.T) *compactionRollbackFixture {
	t.Helper()
	f, _ := journaledRewardRound(t)
	credits := rewardedCredentials(t, f)
	boundary := epochBoundaryBenchStart(epochBoundaryBenchEndedEpoch + 1)
	before := fxPoint(boundary + 1)
	fxTip(t, f.ls, before)
	return &compactionRollbackFixture{
		f:        f,
		credits:  credits,
		boundary: boundary,
		before:   before,
		keys:     slices.Sorted(maps.Keys(credits))[:5],
		balances: func() map[string]uint64 {
			stored := accountRewards(t, f, credits)
			for key := range credits {
				pending, err := f.ls.PendingRewardCredit(nil, 0, []byte(key))
				require.NoError(t, err)
				stored[key] += pending
			}
			return stored
		},
	}
}

// touchAccounts commits the block at slot, which rewrites the accounts of
// c.keys at that slot and leaves their balances alone.
func (c *compactionRollbackFixture) touchAccounts(t *testing.T, slot uint64) {
	t.Helper()
	fxBlock(t, c.f.ls, fxPoint(slot), func(
		_ ledgerdb.LedgerDB, txn ledgerdb.Txn,
	) error {
		r := c.f.ls.accountReader(txn)
		for _, key := range c.keys {
			account, err := c.f.ls.accountView(r, txn, 0, []byte(key))
			if err != nil {
				return err
			}
			changed := *account
			changed.AddedSlot = slot
			c.f.ls.stageLedgerChanges(txn, LedgerChanges{
				Accounts: []AccountChange{{Slot: slot, Account: changed}},
			})
		}
		return nil
	})
}

// compact ages the credited round and folds it.
func (c *compactionRollbackFixture) compact(t *testing.T) {
	t.Helper()
	ageCreditedRound(t, c.f)
	require.NoError(t, c.f.ls.compactRewardCreditRounds(context.Background()))
	require.Zero(t, unfoldedCreditCount(t, c.f))
}

// compactBelowTip credits the newer rounds at the block before the tests'
// account writes, which leaves the set's tip as the fold slot, and folds the
// round.
func (c *compactionRollbackFixture) compactBelowTip(t *testing.T) {
	t.Helper()
	for i := range uint64(rewardCreditRoundsKeptUnfolded) {
		require.NoError(t, seedDB(t, c.f.db).AddAppliedRewardCreditRound(
			models.RewardCreditRound{
				SnapshotEpoch: 9 + i,
				BoundarySlot:  c.before.Slot,
			}, nil,
		))
	}
	require.NoError(t, c.f.ls.compactRewardCreditRounds(context.Background()))
	require.Zero(t, unfoldedCreditCount(t, c.f))
}

// TestRewardCreditCompactionRollbackAboveBoundaryKeepsBalances pins a
// rollback that stays above the crediting boundary of a compacted round: a
// block after that boundary writes some accounts at its own slot, as a later
// boundary's POOLREAP does when it clears the delegations to a retired pool,
// the round then becomes due and compaction folds its credits, and a rollback
// to the block before the account write must leave every credential's balance
// as it was.
func TestRewardCreditCompactionRollbackAboveBoundaryKeepsBalances(t *testing.T) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	c.touchAccounts(t, c.boundary+2)
	require.Equal(t, want, c.balances(), "control: the account write moves no balance")

	c.compact(t)
	require.Equal(t, want, c.balances(), "control: compaction moves no balance")

	fxRollback(t, c.f.ls, c.before)
	got := c.balances()
	for _, key := range c.keys {
		require.Equalf(t, want[key], got[key],
			"credential %x lost its folded credit of %d to a rollback above "+
				"the round's boundary", key, c.credits[key])
	}
	require.Equal(t, want, got,
		"a rollback above the boundary must keep every balance")
}

// TestRewardCreditCompactionRollbackBelowTipAboveNewestBoundary folds while
// the set's tip is above the boundary of the newest credited round, as it is
// once a block follows that boundary: a block writes some accounts at the
// tip, and a rollback to the block before, still above every round's
// boundary, must undo the fold together with that write.
func TestRewardCreditCompactionRollbackBelowTipAboveNewestBoundary(
	t *testing.T,
) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	// The newer rounds were credited at or below the rollback target.
	for i := range uint64(rewardCreditRoundsKeptUnfolded) {
		require.NoError(t, seedDB(t, c.f.db).AddAppliedRewardCreditRound(
			models.RewardCreditRound{
				SnapshotEpoch: 9 + i,
				BoundarySlot:  c.before.Slot,
			}, nil,
		))
	}
	c.touchAccounts(t, c.boundary+2)
	require.NoError(t, c.f.ls.compactRewardCreditRounds(context.Background()))
	require.Zero(t, unfoldedCreditCount(t, c.f))
	require.Equal(t, want, c.balances(), "control: compaction moves no balance")

	fxRollback(t, c.f.ls, c.before)
	require.Equal(t, want, c.balances(),
		"a rollback below the tip and above every boundary must keep every balance")
}

// TestRewardCreditCompactionRollbackToAccountWriteSlot rolls back to exactly
// the slot of the account write that follows the boundary: the write stays,
// and so does the fold, which is journaled no lower than that slot.
func TestRewardCreditCompactionRollbackToAccountWriteSlot(t *testing.T) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	writeSlot := c.boundary + 2
	c.touchAccounts(t, writeSlot)
	c.compactBelowTip(t)

	fxRollback(t, c.f.ls, fxPoint(writeSlot))
	require.Equal(t, want, c.balances())
	require.Zero(t, unfoldedCreditCount(t, c.f),
		"a rollback to the fold slot keeps the fold")
}

// TestRewardCreditCompactionAtTipSlotAccountWrite folds while the newest
// journal entry of the accounts is at the tip slot, as when the block that
// wrote them is the last one applied.
func TestRewardCreditCompactionAtTipSlotAccountWrite(t *testing.T) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	tipSlot := c.boundary + 2
	c.touchAccounts(t, tipSlot)
	c.compactBelowTip(t)
	require.Equal(t, want, c.balances())

	// The tip block itself stays applied, and the fold with it.
	fxRollback(t, c.f.ls, fxPoint(tipSlot))
	require.Equal(t, want, c.balances())
	require.Zero(t, unfoldedCreditCount(t, c.f),
		"a rollback to the fold slot keeps the fold")

	// Below it the write and the fold are undone together.
	fxRollback(t, c.f.ls, c.before)
	require.Equal(t, want, c.balances())
	require.Positive(t, unfoldedCreditCount(t, c.f),
		"a rollback below the fold slot undoes the fold")
}

// TestRewardCreditCompactionReplayAfterRollbackDoesNotDoubleCredit folds the
// round again after a rollback undid the fold, and credits each output once.
func TestRewardCreditCompactionReplayAfterRollbackDoesNotDoubleCredit(
	t *testing.T,
) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	c.touchAccounts(t, c.boundary+2)
	c.compact(t)
	fxRollback(t, c.f.ls, c.before)
	require.Equal(t, want, c.balances())
	require.Positive(t, unfoldedCreditCount(t, c.f),
		"the rollback leaves the round's credits to fold again")

	// The rollback also undid the rounds that made this one due.
	c.touchAccounts(t, c.boundary+2)
	c.compact(t)
	require.Equal(t, want, c.balances())
	fxRollback(t, c.f.ls, c.before)
	require.Equal(t, want, c.balances())
}

// TestRewardCreditCompactionRollbackToTipAboveBoundaryWrite folds after an
// epoch boundary wrote accounts at its own slot, which no block has advanced
// the tip to, and rolls back to that tip: the boundary's writes are undone, and
// the fold must be undone with them.
func TestRewardCreditCompactionRollbackToTipAboveBoundaryWrite(t *testing.T) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	want := c.balances()
	nextBoundary := c.boundary + epochBoundaryBenchEpochLength
	// The boundary writes the accounts with no tip, as POOLREAP does.
	txn := c.f.ls.db.Transaction(context.Background(), true)
	require.NoError(t, txn.Do(func(txn *database.Txn) error {
		dbTxn := dbadapter.Txn(txn)
		r := c.f.ls.accountReader(dbTxn)
		for _, key := range c.keys {
			account, err := c.f.ls.accountView(r, dbTxn, 0, []byte(key))
			if err != nil {
				return err
			}
			changed := *account
			changed.AddedSlot = nextBoundary
			c.f.ls.stageLedgerChanges(dbTxn, LedgerChanges{
				Accounts: []AccountChange{{
					Slot: nextBoundary, Account: changed,
				}},
			})
		}
		return nil
	}))
	// The newer rounds are the boundaries after the credited one, the last
	// at the slot of that write.
	seed := seedDB(t, c.f.db)
	for i := range uint64(rewardCreditRoundsKeptUnfolded) {
		require.NoError(t, seed.AddAppliedRewardCreditRound(
			models.RewardCreditRound{
				SnapshotEpoch: 9 + i,
				BoundarySlot:  nextBoundary,
			}, nil,
		))
	}
	require.NoError(t, c.f.ls.compactRewardCreditRounds(context.Background()))
	require.Zero(t, unfoldedCreditCount(t, c.f))
	require.Equal(t, want, c.balances())

	fxRollback(t, c.f.ls, c.before)
	require.Equal(t, want, c.balances(),
		"a rollback to the tip below the boundary's writes must keep every balance")
}

// TestRewardCreditFoldSlotCountsCommittedBatchNotYetApplied reads the fold slot
// between a block's commit and its apply to the set: the set's tip is still
// the block before, and the fold must not be journaled below the block.
func TestRewardCreditFoldSlotCountsCommittedBatchNotYetApplied(t *testing.T) {
	t.Parallel()
	c := newCompactionRollbackFixture(t)
	blockSlot := c.boundary + 2
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseApply := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseApply()
	done := make(chan error, 1)
	txn := c.f.ls.db.Transaction(context.Background(), true)
	// Registered first, so it holds back the apply the stage registers.
	txn.AfterCommit(func() {
		close(started)
		<-release
	})
	go func() {
		done <- txn.Do(func(txn *database.Txn) error {
			point := fxPoint(blockSlot)
			c.f.ls.stageUtxoSet(dbadapter.Txn(txn), &point)
			return nil
		})
	}()
	<-started

	tip, _, err := c.f.ls.config.UtxoSet.(UtxoSetTipReader).Tip()
	require.NoError(t, err)
	require.Equal(t, c.before.Slot, tip.Slot,
		"control: the set has not applied the committed block")
	slot, err := c.f.ls.rewardCreditFoldSlot(nil, c.boundary)
	require.NoError(t, err)
	require.Equal(t, blockSlot, slot,
		"the fold is journaled at the committed block's slot")

	releaseApply()
	require.NoError(t, <-done)
	slot, err = c.f.ls.rewardCreditFoldSlot(nil, c.boundary)
	require.NoError(t, err)
	require.Equal(t, blockSlot, slot)
}

// tipFailingSet is a set whose tip cannot be read.
type tipFailingSet struct {
	UtxoSetWriter
	err error
}

func (s tipFailingSet) Tip() (ocommon.Point, bool, error) {
	return ocommon.Point{}, false, s.err
}

// TestRewardCreditFoldSlotFailsWhenTipUnreadable reads the fold slot from a
// set whose tip read fails: the slot cannot be bounded below the set's writes,
// so the read fails rather than fall back to the newest round's boundary.
func TestRewardCreditFoldSlotFailsWhenTipUnreadable(t *testing.T) {
	t.Parallel()
	tipErr := errors.New("tip unreadable")
	ls := &LedgerState{config: LedgerStateConfig{
		UtxoSet: tipFailingSet{err: tipErr},
	}}
	_, err := ls.rewardCreditFoldSlot(nil, 5)
	require.ErrorIs(t, err, tipErr)
}
