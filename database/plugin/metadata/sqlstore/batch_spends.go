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
	"fmt"
	"maps"
	"slices"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// batchSpends queues the spends of a historical replay batch, so a batch
// writes its utxo_spend rows with a few multi-row statements instead of a
// lookup and an insert per transaction. DATABASE.md describes the contract;
// its invariants are:
//
//   - A spend of an output the batch created is resolved in memory. Any
//     other spend is resolved against the stored rows when the queue is
//     written, by one lookup per 400 producing transactions.
//   - A spend's stake delta joins the accumulator's queued deltas when its
//     row is written, never before, so a reader that nets the queued deltas
//     against the utxo table counts every spend exactly once.
//   - Nothing reads utxo_spend or reward_live_stake while spends are
//     queued: the read barrier (barrierQueryer) writes them first.
type batchSpends struct {
	// outputs holds the outputs the batch inserted, by reference.
	outputs map[overlayKey]batchOutput
	// spenders holds the spender row id of every spend the batch queued
	// or wrote, by reference.
	spenders map[overlayKey]int64
	pending  []pendingSpend
	writing  bool
	err      error
}

// batchOutput is an output the batch inserted, with what its spend removes
// from the live stake.
type batchOutput struct {
	id         int64
	tag        uint8
	stakingKey []byte
	amount     uint64
}

// pendingSpend is a queued spend. output is nil when the spent output was
// not created by the batch and is resolved when the queue is written.
type pendingSpend struct {
	ref     models.UtxoId
	output  *batchOutput
	spender int64
	slot    uint64
}

func newBatchSpends() *batchSpends {
	return &batchSpends{
		outputs:  make(map[overlayKey]batchOutput),
		spenders: make(map[overlayKey]int64),
	}
}

func (b *batchSpends) dirty() bool {
	return b != nil && len(b.pending) > 0
}

// stageSpends returns the spends of one transaction's unique inputs, checked
// against the spends the batch already holds. An input this same transaction
// already spent is skipped, as the per-row spend skips it; one another
// transaction spent is a types.ErrUtxoConflict unless tolerateConflict is set.
// Nothing changes until commit.
func (b *batchSpends) stageSpends(
	refs []models.UtxoId,
	slot uint64,
	spender int64,
	tolerateConflict bool,
) ([]pendingSpend, error) {
	staged := make([]pendingSpend, 0, len(refs))
	for _, ref := range refs {
		key := newOverlayKey(ref.Hash, ref.Idx)
		if prior, ok := b.spenders[key]; ok {
			if prior == spender || tolerateConflict {
				continue
			}
			return nil, fmt.Errorf(
				"%w: %x:%d (already spent by tx_id=%d, this_tx_id=%d)",
				types.ErrUtxoConflict, ref.Hash, ref.Idx, prior, spender,
			)
		}
		spend := pendingSpend{ref: ref, spender: spender, slot: slot}
		if out, ok := b.outputs[key]; ok {
			spend.output = &out
		}
		staged = append(staged, spend)
	}
	return staged, nil
}

// commit records a transaction's produced outputs and staged spends once
// the transaction's write succeeded.
func (b *batchSpends) commit(
	produced []models.Utxo,
	inserted []bool,
	staged []pendingSpend,
) {
	for i := range produced {
		if !inserted[i] {
			// An output stored before the batch may carry a spend the
			// batch cannot see; the stored row stays authoritative.
			continue
		}
		model := &produced[i]
		b.outputs[newOverlayKey(model.TxId, model.OutputIdx)] = batchOutput{
			id:         int64(model.ID), //nolint:gosec // row ids are positive
			tag:        model.CredentialTag,
			stakingKey: model.StakingKey,
			amount:     uint64(model.Amount),
		}
	}
	for _, spend := range staged {
		b.spenders[newOverlayKey(spend.ref.Hash, spend.ref.Idx)] = spend.spender
	}
	b.pending = append(b.pending, staged...)
}

// writeBatchSpends writes the queued spends of accumulator in queue order
// and queues their stake deltas.
func (s *Store) writeBatchSpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.spends
	if b == nil || b.writing {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	if len(b.pending) == 0 {
		return nil
	}
	b.writing = true
	defer func() { b.writing = false }()
	if err := s.writeQueuedSpends(ctx, db, accumulator); err != nil {
		b.err = err
		return err
	}
	b.pending = nil
	return nil
}

func (s *Store) writeQueuedSpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.spends
	var unresolved []models.UtxoId
	for _, spend := range b.pending {
		if spend.output == nil {
			unresolved = append(unresolved, spend.ref)
		}
	}
	targets, err := s.lookupUtxoSpendTargets(ctx, db, unresolved)
	if err != nil {
		return err
	}
	rows := make([]utxoSpendRow, 0, len(b.pending))
	type spendDelta struct {
		delta stakeCredentialDelta
		slot  uint64
	}
	deltas := make([]spendDelta, 0, len(b.pending))
	for _, spend := range b.pending {
		var (
			id     int64
			tag    int64
			key    []byte
			amount sql.NullString
		)
		if out := spend.output; out != nil {
			id, tag, key = out.id, int64(out.tag), out.stakingKey
			amount = sql.NullString{
				String: decimalUint64(types.Uint64(out.amount)), Valid: true,
			}
		} else {
			target, ok := targets[utxoIdentityKey(spend.ref.Hash, spend.ref.Idx)]
			if !ok {
				// A reference with no stored output spends nothing.
				continue
			}
			if target.spent {
				if target.spenderTxID.Valid &&
					target.spenderTxID.Int64 == spend.spender {
					continue
				}
				return fmt.Errorf(
					"%w: %x:%d (already spent by tx_id=%v at slot=%d, this_tx_id=%d)",
					types.ErrUtxoConflict,
					spend.ref.Hash,
					spend.ref.Idx,
					target.spenderTxID.Int64,
					target.slot,
					spend.spender,
				)
			}
			id, tag, key, amount = target.id, target.credentialTag,
				target.stakingKey, target.amount
		}
		slot, err := checkedInt64(spend.slot)
		if err != nil {
			return err
		}
		rows = append(rows, utxoSpendRow{
			utxoID:      id,
			spenderTxID: sql.NullInt64{Int64: spend.spender, Valid: true},
			slot:        slot,
		})
		delta, ok, err := consumedUtxoStakeDelta(tag, key, amount)
		if err != nil {
			return err
		}
		if ok {
			deltas = append(deltas, spendDelta{delta: delta, slot: spend.slot})
		}
	}
	if err := s.insertUtxoSpends(ctx, db, rows); err != nil {
		return err
	}
	for _, d := range deltas {
		if err := accumulator.addStakeDeltas(
			[]stakeCredentialDelta{d.delta}, d.slot,
		); err != nil {
			return err
		}
	}
	return nil
}

// clone copies the queue for a transaction or savepoint checkpoint, which a
// rollback restores. Queued entries are never changed in place.
func (b *batchSpends) clone() *batchSpends {
	if b == nil {
		return nil
	}
	return &batchSpends{
		outputs:  maps.Clone(b.outputs),
		spenders: maps.Clone(b.spenders),
		pending:  slices.Clone(b.pending),
		err:      b.err,
	}
}
