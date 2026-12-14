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
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
)

// rewardCreditRoundsKeptUnfolded is how many of the newest credited rounds
// compaction leaves unfolded. Folding never changes a balance, so no reader
// needs a round unfolded; the newest two are left alone because a rollback
// that stays within the stability window can reach the boundary that applied
// them, and undoing folded credits there means reverting their journal rows as
// well as their flags.
const rewardCreditRoundsKeptUnfolded = 2

// rewardCreditCompactionChunk bounds the credits each compaction transaction
// writes, and with it how long the job holds block apply off.
const rewardCreditCompactionChunk = 1_000

const (
	rewardCreditCompactionRetryInitial = time.Second
	rewardCreditCompactionRetryMax     = time.Minute
)

// queueRewardCreditCompaction folds credited rounds older than the newest
// rewardCreditRoundsKeptUnfolded into account rows in the background, which
// keeps the derived-balance sums to the last few rounds. A request while the
// job runs makes it look again once it finishes.
func (ls *LedgerState) queueRewardCreditCompaction(ctx context.Context) {
	ls.rewardPrecomputeMu.Lock()
	defer ls.rewardPrecomputeMu.Unlock()
	if ls.closed.Load() {
		return
	}
	if ls.rewardCreditCompacting {
		ls.rewardCreditCompactAgain = true
		return
	}
	ls.rewardCreditCompacting = true
	// The job outlives the request that queued it and stops on ls.closed.
	jobCtx := context.WithoutCancel(ctx)
	ls.rewardCreditCompactionWG.Go(func() {
		retryDelay := rewardCreditCompactionRetryInitial
		for {
			err := ls.compactRewardCreditRounds(jobCtx)
			if err != nil {
				ls.config.Logger.Warn(
					"failed to compact credited reward rounds",
					"component", "ledger",
					"error", err,
				)
				timer := time.NewTimer(retryDelay)
				select {
				case <-timer.C:
				case <-ls.closeCh():
					timer.Stop()
					ls.rewardPrecomputeMu.Lock()
					ls.rewardCreditCompactAgain = false
					ls.rewardCreditCompacting = false
					ls.rewardPrecomputeMu.Unlock()
					return
				}
				if retryDelay < rewardCreditCompactionRetryMax {
					retryDelay *= 2
					if retryDelay > rewardCreditCompactionRetryMax {
						retryDelay = rewardCreditCompactionRetryMax
					}
				}
				if ls.closed.Load() {
					ls.rewardPrecomputeMu.Lock()
					ls.rewardCreditCompactAgain = false
					ls.rewardCreditCompacting = false
					ls.rewardPrecomputeMu.Unlock()
					return
				}
				// The retry covers requests coalesced while the failed pass ran.
				ls.rewardPrecomputeMu.Lock()
				ls.rewardCreditCompactAgain = false
				ls.rewardPrecomputeMu.Unlock()
				continue
			}
			retryDelay = rewardCreditCompactionRetryInitial
			ls.rewardPrecomputeMu.Lock()
			again := ls.rewardCreditCompactAgain && !ls.closed.Load()
			ls.rewardCreditCompactAgain = false
			if !again {
				ls.rewardCreditCompacting = false
			}
			ls.rewardPrecomputeMu.Unlock()
			if !again {
				return
			}
		}
	})
}

// compactRewardCreditRounds folds, one bounded transaction at a time, every
// credited round older than the newest rewardCreditRoundsKeptUnfolded. The
// folded flag is the progress record: each transaction claims and writes the
// next unfolded credits, so a stopped job resumes where it left off.
func (ls *LedgerState) compactRewardCreditRounds(ctx context.Context) error {
	for {
		if ls.closed.Load() {
			return nil
		}
		done, err := ls.compactRewardCreditChunk(
			ctx,
			rewardCreditCompactionChunk,
		)
		if err != nil || done {
			return err
		}
	}
}

// compactRewardCreditChunk folds up to limit credits of the oldest round that
// is due and reports whether no round is due.
func (ls *LedgerState) compactRewardCreditChunk(
	ctx context.Context,
	limit int,
) (bool, error) {
	// A fold stages whole account rows from this transaction's view, as a
	// block's transaction does, and the set applies both after commit with no
	// conflict check: whichever commits last would undo the other's change to
	// an account both wrote. Block apply holds transactionEventMutex across
	// its transaction, so holding it here keeps the two apart.
	unlock, ok := ls.lockRewardCreditFold()
	if !ok {
		return true, nil
	}
	defer unlock()
	if ls.rewardInputRollbackActive.Load() != 0 {
		return true, nil
	}
	// The job runs until the ledger is closed, and a set closed under a
	// ledger that was not would be read after its store closed.
	release, open := ls.holdUtxoSetOpen()
	if !open {
		return true, nil
	}
	defer release()
	// This job runs at start and after each credited round, so it opens a
	// write transaction only when a round is due.
	due, err := ls.rewardCreditRoundDue(ctx)
	if err != nil || !due {
		return true, err
	}
	done := true
	txn := ls.ledgerDB().Begin(ctx, true)
	err = ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		ldb := ls.ledgerDB()
		rounds, err := ldb.GetPendingRewardCreditRounds(txn)
		if err != nil {
			return err
		}
		if len(rounds) <= rewardCreditRoundsKeptUnfolded {
			return nil
		}
		foldSlot, err := ls.rewardCreditFoldSlot(
			txn, rounds[len(rounds)-1].BoundarySlot,
		)
		if err != nil {
			return fmt.Errorf("reward credit fold slot: %w", err)
		}
		for _, round := range rounds[:len(rounds)-rewardCreditRoundsKeptUnfolded] {
			outputs, err := ls.claimUnfoldedRewardCreditsAt( //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
				txn, round.SnapshotEpoch, limit, foldSlot,
			)
			if err != nil {
				return err
			}
			if len(outputs) == 0 {
				continue
			}
			done = false
			if err := ls.writeClaimedRewardCreditsAt(
				ctx, txn, outputs, foldSlot,
			); err != nil {
				return fmt.Errorf(
					"compact reward round %d: %w", round.SnapshotEpoch, err,
				)
			}
			return nil
		}
		return nil
	})
	return done, err
}

// rewardCreditFoldSlot is the slot a compaction fold is journaled at: the
// highest slot the set holds or is about to hold rows at, as txn sees it. The
// fold runs after those writes, so a rollback to or above that slot keeps it,
// and a rollback below undoes it together with every account write journaled
// above the target, whose pre-images lack the credit. Journaled lower, the
// fold would stay below such a target while the account is restored without
// the credit. That slot is the highest of
//   - the set's tip;
//   - the tip of a batch that has committed but not reached the set, which a
//     block commit leaves between its commit and its apply; and
//   - newestBoundary, the boundary slot of the newest credited round: an epoch
//     boundary writes accounts (POOLREAP) at its own slot, which no block has
//     advanced the tip to yet.
//
// A tip that cannot be read fails the read: without it the slot could fall
// below the set's writes.
func (ls *LedgerState) rewardCreditFoldSlot(
	txn ledgerdb.Txn,
	newestBoundary uint64,
) (uint64, error) {
	slot := newestBoundary
	ls.utxoSetApplyMu.RLock()
	defer ls.utxoSetApplyMu.RUnlock()
	var own *utxoSetBatch
	ls.utxoSetMu.Lock()
	own = ls.utxoSetBatches[txn]
	ls.utxoSetMu.Unlock()
	for _, b := range ls.utxoSetBatchesSeenBy(ls.pinOf(txn), own) {
		if b.tip != nil {
			slot = max(slot, b.tip.Slot)
		}
	}
	if tr, ok := ls.readSet(txn).(UtxoSetTipReader); ok {
		tip, has, err := tr.Tip()
		if err != nil {
			return 0, fmt.Errorf("read the set tip: %w", err)
		}
		if has {
			slot = max(slot, tip.Slot)
		}
	}
	return slot, nil
}

// claimUnfoldedRewardCreditsAt claims up to limit unfolded credits of one
// round, journaling the removal of their outputs at slot.
func (ls *LedgerState) claimUnfoldedRewardCreditsAt(
	txn ledgerdb.Txn,
	snapshotEpoch uint64,
	limit int,
	slot uint64,
) ([]*models.RewardAccountOutput, error) {
	if s, ok := ls.ledgerDB().(stagingLedgerDB); ok {
		return s.claimUnfoldedFromSetAt(txn, snapshotEpoch, limit, slot)
	}
	return ls.ledgerDB().ClaimUnfoldedRewardCredits(snapshotEpoch, limit, txn)
}

// utxoSetHolder is a set whose Close waits for the readers holding it open.
type utxoSetHolder interface {
	HoldOpen() (release func(), ok bool)
}

// holdUtxoSetOpen keeps the LedgerDB set open until release is called. open
// is false when the set has begun to close, and the caller must not read it.
// A set that offers no hold is closed only after the ledger.
func (ls *LedgerState) holdUtxoSetOpen() (release func(), open bool) {
	holder, ok := ls.config.UtxoSet.(utxoSetHolder)
	if !ok {
		return func() {}, true
	}
	return holder.HoldOpen()
}

func (ls *LedgerState) rewardCreditRoundDue(ctx context.Context) (bool, error) {
	txn := ls.ledgerDB().Begin(ctx, false)
	defer txn.Release()
	rounds, err := ls.ledgerDB().GetPendingRewardCreditRounds(
		txn,
	)
	if err != nil {
		return false, err
	}
	if len(rounds) <= rewardCreditRoundsKeptUnfolded {
		return false, nil
	}
	return ls.ledgerDB().HasUnfoldedRewardCreditsThroughEpoch(
		rounds[len(rounds)-rewardCreditRoundsKeptUnfolded-1].SnapshotEpoch,
		txn,
	)
}

// lockRewardCreditFold takes transactionEventMutex and
// rewardPrecomputeWriteMu for one fold transaction and returns their release.
// It waits for either only while holding neither. A reward or ratification
// writer holds rewardPrecomputeWriteMu across its transaction, and a block
// must not queue behind a fold that is waiting for that writer. Whichever
// lock the wait did not take is taken with TryLock, so the only order
// anything waits in stays the one a rollback uses: transactionEventMutex,
// then rewardPrecomputeWriteMu.
//
// ok is false when the ledger began to close while a block's transaction
// was still open; the caller must not fold.
func (ls *LedgerState) lockRewardCreditFold() (release func(), ok bool) {
	release = func() {
		ls.rewardPrecomputeWriteMu.Unlock()
		ls.transactionEventMutex.Unlock()
	}
	for {
		if !ls.lockTransactionEventsUntilClosed() {
			return nil, false
		}
		if ls.rewardPrecomputeWriteMu.TryLock() {
			return release, true
		}
		ls.transactionEventMutex.Unlock()
		ls.rewardPrecomputeWriteMu.Lock()
		if ls.transactionEventMutex.TryLock() {
			return release, true
		}
		ls.rewardPrecomputeWriteMu.Unlock()
	}
}

// lockTransactionEventsUntilClosed takes transactionEventMutex, or reports
// false when the ledger begins to close first. Close waits for the compaction
// job after its bounded wait for block apply, so the job must not wait on a
// block transaction that outlived that bound.
func (ls *LedgerState) lockTransactionEventsUntilClosed() bool {
	if ls.transactionEventMutex.TryLock() {
		return true
	}
	locked := make(chan struct{})
	abandoned := make(chan struct{})
	go func() {
		ls.transactionEventMutex.Lock()
		select {
		case locked <- struct{}{}:
		case <-abandoned:
			ls.transactionEventMutex.Unlock()
		}
	}()
	select {
	case <-locked:
		return true
	case <-ls.closeCh():
		close(abandoned)
		return false
	}
}
