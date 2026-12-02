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
// registration changed, and registers the round. The chunks and the cursor
// are rows of the same transaction as the blocks, so a failed batch or a
// rollback removes them with the batch.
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

// rewardCreditFoldChunk bounds the credits one compaction step writes.
const rewardCreditFoldChunk = 5_000

// rewardCreditRoundsKeptUnfolded is how many of the newest credited rounds
// compaction leaves unfolded. A rollback within the stability window can
// reach the boundary of a recent round, and undoing a folded credit reverts
// its journal row as well as its flag.
const rewardCreditRoundsKeptUnfolded = 2

// compactRewardCredits folds one chunk of the oldest credited round that is
// older than the newest rewardCreditRoundsKeptUnfolded, leaving the rest to
// later batches. Folding never changes a balance: every reader adds the
// credits of a round that is not folded.
func (d *Deriver) compactRewardCredits(
	ctx context.Context,
	txn ledgerdb.Txn,
) error {
	rounds, err := d.ldb.GetPendingRewardCreditRounds(txn)
	if err != nil {
		return fmt.Errorf("read credited reward rounds: %w", err)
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
		outputs, err := d.ldb.ClaimUnfoldedRewardCredits(
			round.SnapshotEpoch, rewardCreditFoldChunk, txn,
		)
		if err != nil {
			return fmt.Errorf("claim reward credits: %w", err)
		}
		if len(outputs) == 0 {
			continue
		}
		return d.writeClaimedCredits(ctx, txn, outputs)
	}
	return nil
}

// PendingRewardCredits reports whether a credited round has credits that are
// not folded. Until the next boundary credits a round, only folds clear it, so
// a batch that finds none has no withdrawal to fold credits for.
func (d *Deriver) PendingRewardCredits(txn *database.Txn) (bool, error) {
	pending, err := d.ldb.HasPendingRewardCreditRounds(txn)
	if err != nil {
		return false, fmt.Errorf("check pending reward credits: %w", err)
	}
	return pending, nil
}

// WithdrawalCredentials returns the stake credentials txs withdraw from, in
// transaction order.
func WithdrawalCredentials(
	txs []lcommon.Transaction,
) []models.StakeCredentialRef {
	var refs []models.StakeCredentialRef
	for _, tx := range txs {
		for address := range tx.Withdrawals() {
			if address == nil {
				continue
			}
			tag, ok := models.StakeCredentialTagFromAddress(*address)
			if !ok {
				continue
			}
			refs = append(refs, models.NewStakeCredentialRef(
				tag, address.StakeKeyHash().Bytes(),
			))
		}
	}
	return refs
}

// FoldWithdrawals writes the unfolded reward credits of creds, the credentials
// a run of blocks withdraws from, to their accounts, before the run is
// indexed. The block indexer checks a withdrawal against the stored balance,
// and credits of a round that is not folded are not on the account.
func (d *Deriver) FoldWithdrawals(
	ctx context.Context,
	txn *database.Txn,
	creds []models.StakeCredentialRef,
) error {
	seen := map[string]struct{}{}
	for _, ref := range creds {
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

// writeClaimedCredits writes claimed credits to their accounts with the
// journal rows a boundary credit writes: each at its round's boundary slot,
// under its source hash.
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
		credits = append(credits, roundCredits...)
	}
	if err := d.ldb.AddAccountRewardsByCredential(ctx, credits, txn); err != nil {
		return fmt.Errorf("credit reward outputs: %w", err)
	}
	return nil
}
