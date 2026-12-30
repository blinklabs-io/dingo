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

package indexer

import (
	"context"
	"fmt"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// rewardPrecompute is the state of the reward round the deriver computes
// ahead of the boundary that applies it.
type rewardPrecompute struct {
	// epoch is the epoch whose blocks are being indexed; the round is the
	// one applied at its closing boundary.
	epoch uint64
	valid bool
	// round is nil when the round is not taken from the per-pool precompute,
	// and the boundary computes it itself.
	round *epochengine.StakeRewardPrecomputeRound
	done  bool
}

// PrecomputeRewards computes one chunk of the reward round the closing
// boundary of the current epoch applies, once the indexed chain is past the
// start window of the epoch's reward update. Every input of the round is
// fixed by then -- the Go snapshot, the pool parameters, the performance
// epoch's blocks and the pots -- so the boundary only completes what the
// chunks left, recomputes the eligibility of the credentials whose
// registration changed, and registers the round. A chunk and the cursor are
// rows of the transaction that computes them, so a failed transaction
// removes them with it.
func (d *Deriver) PrecomputeRewards(
	ctx context.Context,
	txn *database.Txn,
) error {
	if d.cfg.NodeConfig == nil {
		return nil
	}
	if err := d.load(txn); err != nil {
		return err
	}
	cur := d.cur
	if cur == nil || cur.LengthInSlots == 0 {
		return nil
	}
	if d.precompute.valid && d.precompute.epoch == cur.EpochId &&
		d.precompute.done {
		return nil
	}
	d.txn, d.ctx = txn, ctx
	defer func() { d.txn, d.ctx = nil, nil }()
	// The start window is the first slot a reward update can exist at, so a
	// round the boundary will not apply is never computed.
	apply, err := d.engine.ShouldApplyStakeRewardUpdate(txn, *cur)
	if err != nil || !apply {
		return err
	}
	newEpoch := cur.EpochId + 1
	boundary := cur.StartSlot + uint64(cur.LengthInSlots)
	if !d.precompute.valid || d.precompute.epoch != cur.EpochId {
		round, ok, err := d.engine.ResolveInEpochRewardRound(
			ctx, txn, newEpoch, boundary,
		)
		if err != nil {
			return fmt.Errorf("resolve reward round %d: %w", newEpoch, err)
		}
		d.precompute = rewardPrecompute{
			epoch: cur.EpochId, valid: true, round: round, done: !ok,
		}
	}
	if d.precompute.done {
		return nil
	}
	done, err := d.engine.StakeRewardPrecomputeChunksInTxn(
		ctx, txn, d.precompute.round, 1,
	)
	if err != nil {
		return fmt.Errorf("precompute rewards for epoch %d: %w", newEpoch, err)
	}
	d.precompute.done = done
	return nil
}

// precomputePending reports whether the reward round of the current epoch
// is resolved and has chunks left to compute.
func (d *Deriver) precomputePending() bool {
	return d.cur != nil && d.precompute.valid &&
		d.precompute.epoch == d.cur.EpochId && !d.precompute.done
}

// rewardCreditFoldChunk bounds the credits one claim of a compaction pass
// reads and writes at once.
const rewardCreditFoldChunk = 5_000

// rewardCreditRoundsKeptUnfolded is how many of the newest credited rounds
// compaction leaves unfolded. A rollback within the stability window can
// reach the boundary of a recent round, and undoing a folded credit reverts
// its balance and its flag.
const rewardCreditRoundsKeptUnfolded = 2

// compactRewardCredits folds every credit of the credited rounds older than
// the newest rewardCreditRoundsKeptUnfolded, a chunk at a time. It runs once
// per writer batch, and a batch can span most of an epoch, so a pass that
// left part of a round to later batches folded fewer credits than an epoch
// credits and the unfolded set, which every pending-credit read visits, grew
// for the rest of a catch-up. Folding never changes a balance: every reader
// adds the credits of a round that is not folded.
func (d *Deriver) compactRewardCredits(
	ctx context.Context,
	txn ledgerdb.Txn,
) error {
	rounds, err := d.ldb.GetPendingRewardCreditRounds(txn)
	if err != nil {
		return fmt.Errorf("read credited reward rounds: %w", err)
	}
	if len(rounds) == 0 {
		return nil
	}
	// A round credited straight to the accounts records no round, so the
	// loop below never reaches its outputs.
	direct, err := d.adapter.FoldUncreditedRewardOutputsBefore(
		rounds[len(rounds)-1].SnapshotEpoch, txn,
	)
	if err != nil {
		return fmt.Errorf("fold directly credited reward rounds: %w", err)
	}
	if direct > 0 {
		d.cfg.Logger.Info(
			"folded reward outputs of rounds credited directly to accounts",
			"component", "indexer",
			"epochs", direct,
		)
	}
	if len(rounds) <= rewardCreditRoundsKeptUnfolded {
		return nil
	}
	old := rounds[:len(rounds)-rewardCreditRoundsKeptUnfolded]
	due, err := d.ldb.HasUnfoldedRewardCreditsThroughEpoch(
		old[len(old)-1].SnapshotEpoch, txn,
	)
	if err != nil || !due {
		return err
	}
	for _, round := range old {
		for {
			outputs, err := d.ldb.ClaimUnfoldedRewardCredits(
				round.SnapshotEpoch, rewardCreditFoldChunk, txn,
			)
			if err != nil {
				return fmt.Errorf("claim reward credits: %w", err)
			}
			if len(outputs) == 0 {
				break
			}
			if err := d.writeClaimedCredits(ctx, txn, outputs); err != nil {
				return err
			}
			if len(outputs) < rewardCreditFoldChunk {
				break
			}
		}
	}
	return nil
}

// FoldWithdrawalCredits writes a valid transaction body's unfolded reward
// credits before its withdrawals read the stored balances.
func (d *Deriver) FoldWithdrawalCredits(
	ctx context.Context,
	txn *database.Txn,
	tx lcommon.Transaction,
) error {
	if !tx.IsValid() {
		return nil
	}
	withdrawals := tx.Withdrawals()
	if len(withdrawals) == 0 {
		return nil
	}
	pending, err := d.hasPendingRewardCredits(txn)
	if err != nil {
		return err
	}
	if !pending {
		return nil
	}
	seen := map[string]struct{}{}
	for address := range withdrawals {
		if address == nil {
			continue
		}
		tag, ok := models.StakeCredentialTagFromAddress(*address)
		if !ok {
			continue
		}
		ref := models.NewStakeCredentialRef(
			tag, address.StakeKeyHash().Bytes(),
		)
		if _, dup := seen[ref.MapKey()]; dup {
			continue
		}
		seen[ref.MapKey()] = struct{}{}
		outputs, err := d.ldb.ClaimPendingRewardCreditsForCredential(
			ref.Tag, ref.Key, txn,
		)
		if err != nil {
			return fmt.Errorf("claim reward credits before withdrawal: %w", err)
		}
		if len(outputs) == 0 {
			continue
		}
		if err := d.writeClaimedCredits(ctx, txn, outputs); err != nil {
			return err
		}
	}
	return nil
}

// hasPendingRewardCredits reports whether credited rounds wait unfolded. A
// true answer is remembered until txn finishes: later claims in txn only
// find fewer pending outputs, so it stays safe, and an empty claim writes
// nothing. A false answer is never remembered.
func (d *Deriver) hasPendingRewardCredits(txn *database.Txn) (bool, error) {
	if txn != nil {
		d.pendingMu.Lock()
		cached := d.pendingTxn == txn
		d.pendingMu.Unlock()
		if cached {
			return true, nil
		}
	}
	pending, err := d.ldb.HasPendingRewardCreditRounds(txn)
	if err != nil {
		return false, fmt.Errorf("check pending reward credits: %w", err)
	}
	if pending && txn != nil {
		d.pendingMu.Lock()
		d.pendingTxn = txn
		d.pendingMu.Unlock()
		// Registered outside the lock: on a finished txn it runs at once.
		txn.OnFinish(func() {
			d.pendingMu.Lock()
			if d.pendingTxn == txn {
				d.pendingTxn = nil
			}
			d.pendingMu.Unlock()
		})
	}
	return pending, nil
}

// writeClaimedCredits writes claimed credits to their accounts, each at its
// round's boundary slot under its source hash. Each credit names its round's
// epoch, so the store journals it only for a round older than its journal
// watermark; a newer round's folded output is its record.
func (d *Deriver) writeClaimedCredits(
	ctx context.Context,
	txn ledgerdb.Txn,
	outputs []*models.RewardAccountOutput,
) error {
	var credits []models.AccountRewardCredit
	for _, output := range outputs {
		roundCredits, err := epochengine.RewardCreditsForOutputs(
			models.RewardCreditRound{
				SnapshotEpoch: output.Epoch,
				BoundarySlot:  output.BoundarySlot,
			},
			[]*models.RewardAccountOutput{output},
		)
		if err != nil {
			return err
		}
		for i := range roundCredits {
			epoch := output.Epoch
			roundCredits[i].FoldedRoundEpoch = &epoch
		}
		credits = append(credits, roundCredits...)
	}
	if err := d.ldb.AddAccountRewardsByCredential(ctx, credits, txn); err != nil {
		return fmt.Errorf("credit reward outputs: %w", err)
	}
	return nil
}
