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

// replayQueue queues the spends and the address_transaction rows of a
// historical replay batch, so a batch writes them with a few multi-row
// statements instead of lookups and inserts per transaction. DATABASE.md
// describes the contract; its invariants are:
//
//   - An output the batch created is resolved in memory. Any other output a
//     spend or an input names is resolved against the stored rows when the
//     queue is written, by one lookup per 400 producing transactions.
//   - A spend's stake delta joins the accumulator's queued deltas when its
//     row is written, never before, so a reader that nets the queued deltas
//     against the utxo table counts every spend exactly once.
//   - Nothing reads utxo_spend or reward_live_stake while spends are
//     queued: the read barrier (barrierQueryer) writes them first.
//   - Nothing reads applied_transaction while application rows are queued,
//     except an insert or update of utxo, which writes an output of the
//     transaction being applied: it binds that transaction's position as
//     the fallback for the queued row. A stored output names a stored
//     identity row, and the outputs of every transaction whose identity row
//     was stored are restamped when its application row is written.
type replayQueue struct {
	// outputs holds the outputs the batch inserted, by reference.
	outputs map[overlayKey]batchOutput
	// spenders holds the spender row id of every spend the batch queued
	// or wrote, by reference.
	spenders map[overlayKey]int64
	pending  []pendingSpend
	// addresses holds each transaction's address rows, in application order,
	// until FlushBatch; addressAt indexes it by transaction row id, so a
	// transaction applied again replaces its rows.
	addresses []*pendingAddresses
	addressAt map[int64]int
	// stagedAddresses are the address rows of the transaction being written,
	// which commit queues.
	stagedAddresses *pendingAddresses
	// applied holds the queued application rows, in application order, and
	// appliedAt indexes them by transaction row id. appliedIDs holds every
	// transaction the batch applied, written or not.
	applied    [][]any
	appliedAt  map[int64]int
	appliedIDs map[int64]struct{}
	// restamp holds the transactions whose stored outputs take their
	// creation position from the application row once it is written.
	restamp map[int64]struct{}
	writing bool
	err     error
}

// batchOutput is an output the batch inserted, with what its spend removes
// from the live stake.
type batchOutput struct {
	id            int64
	tag           uint8
	stakingKey    []byte
	amount        uint64
	paymentKey    []byte
	paymentScript bool
}

// pendingAddresses are a transaction's address_transaction rows: the
// addresses known when it was written and the inputs whose address is read
// when the queue is written.
type pendingAddresses struct {
	transactionID int64
	slot          uint64
	index         uint32
	known         addressSet
	unresolved    []models.UtxoId
}

// pendingSpend is a queued spend. output is nil when the spent output was
// not created by the batch and is resolved when the queue is written.
type pendingSpend struct {
	ref     models.UtxoId
	output  *batchOutput
	spender int64
	slot    uint64
}

func newReplayQueue() *replayQueue {
	return &replayQueue{
		outputs:    make(map[overlayKey]batchOutput),
		spenders:   make(map[overlayKey]int64),
		addressAt:  make(map[int64]int),
		appliedAt:  make(map[int64]int),
		appliedIDs: make(map[int64]struct{}),
		restamp:    make(map[int64]struct{}),
	}
}

// Columns of a queued application row.
const (
	appliedBlockIDCol       = 1
	appliedSlotCol          = 3
	appliedCollateralFeeCol = 6
	appliedBlockIndexCol    = 8
	appliedCborOffsetCol    = 10
)

// appliedTransactionShape writes the queued application rows. A transaction
// already applied keeps its content and takes the new position, collateral
// fee and, when the row carries one, entry, as the per-row update does.
var appliedTransactionShape = rowShape{
	name:  "UpsertAppliedTransactionBatch",
	table: "applied_transaction",
	columns: []string{
		"tx_id", "block_id", "metadata", "slot", "type", "fee",
		"collateral_fee", "ttl", "block_index", "valid", "cbor_offset",
	},
	suffix: `ON CONFLICT (tx_id) DO UPDATE SET
    block_id = excluded.block_id,
    block_index = excluded.block_index,
    slot = excluded.slot,
    collateral_fee = excluded.collateral_fee,
    cbor_offset = COALESCE(excluded.cbor_offset, applied_transaction.cbor_offset)`,
}

// restampUtxoCreatedPositionsHead restamps the creation position of the
// outputs of a list of transactions from their application rows.
const restampUtxoCreatedPositionsHead = `-- name: RestampUtxoCreatedPositions :exec
UPDATE utxo
SET created_slot = (
        SELECT a.slot FROM applied_transaction AS a WHERE a.tx_id = utxo.tx_id
    ),
    created_block_index = (
        SELECT a.block_index FROM applied_transaction AS a
        WHERE a.tx_id = utxo.tx_id
    )
WHERE tx_id IN (`

func (b *replayQueue) appliedInBatch(id int64) bool {
	if b == nil {
		return false
	}
	_, ok := b.appliedIDs[id]
	return ok
}

func (b *replayQueue) appliedDirty() bool {
	return b != nil && (len(b.applied) > 0 || len(b.restamp) > 0)
}

// queueApplied queues the application row of the transaction identity names
// and reports whether the row is new. A transaction the batch applied
// before keeps the content its first application wrote and takes this
// one's position, as does one whose row was stored.
func (b *replayQueue) queueApplied(identity batchIdentity, row []any) bool {
	id := identity.id
	_, again := b.appliedIDs[id]
	b.appliedIDs[id] = struct{}{}
	if again || identity.stored {
		// insertTransactionRows restamps the outputs of every transaction
		// whose identity row it did not insert.
		b.restamp[id] = struct{}{}
	}
	if at, ok := b.appliedAt[id]; ok {
		merged := slices.Clone(b.applied[at])
		for _, col := range []int{
			appliedBlockIDCol, appliedSlotCol, appliedCollateralFeeCol,
			appliedBlockIndexCol,
		} {
			merged[col] = row[col]
		}
		if offset, _ := row[appliedCborOffsetCol].([]byte); offset != nil {
			merged[appliedCborOffsetCol] = row[appliedCborOffsetCol]
		}
		b.applied[at] = merged
		return false
	}
	b.appliedAt[id] = len(b.applied)
	b.applied = append(b.applied, row)
	return !again && !identity.applied
}

// writeQueuedApplied writes accumulator's queued application rows and then
// restamps the outputs that take their position from them.
func (s *Store) writeQueuedApplied(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	b := accumulator.replay
	if !b.appliedDirty() {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	// Taken off the queue first: the statements below name
	// applied_transaction, which would otherwise call back here.
	rows := b.applied
	restamp := slices.Sorted(maps.Keys(b.restamp))
	b.applied = nil
	clear(b.appliedAt)
	clear(b.restamp)
	err := func() error {
		var batch rowBatch
		for _, row := range rows {
			batch.add(appliedTransactionShape, row...)
		}
		if err := batch.flush(
			ctx, db, s, s.dialect.ParameterLimit(),
		); err != nil {
			return err
		}
		limit := sqliteInListSizes[len(sqliteInListSizes)-1]
		for start := 0; start < len(restamp); start += limit {
			chunk := restamp[start:min(start+limit, len(restamp))]
			size := sizeFor(sqliteInListSizes[:], len(chunk))
			args := make([]any, 0, size)
			for _, id := range chunk {
				args = append(args, id)
			}
			for len(args) < size {
				args = append(args, nil)
			}
			if err := s.execBatch(
				ctx, db,
				restampUtxoCreatedPositionsHead+bindPlaceholders(size)+")",
				args...,
			); err != nil {
				return fmt.Errorf(
					"restamp UTxO creation position: %w", err,
				)
			}
		}
		return nil
	}()
	if err != nil {
		b.err = err
	}
	return err
}

func (b *replayQueue) dirty() bool {
	return b != nil && len(b.pending) > 0
}

// stageSpends returns the spends of one transaction's unique inputs, checked
// against the spends the batch already holds. An input this same transaction
// already spent is skipped, as the per-row spend skips it; one another
// transaction spent is a types.ErrUtxoConflict unless tolerateConflict is set.
// Nothing changes until commit.
func (b *replayQueue) stageSpends(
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
func (b *replayQueue) commit(
	produced []models.Utxo,
	inserted []bool,
	staged []pendingSpend,
) {
	for i := range produced {
		if i >= len(inserted) || !inserted[i] {
			// An output stored before the batch may carry a spend the
			// batch cannot see; the stored row stays authoritative.
			continue
		}
		model := &produced[i]
		b.outputs[newOverlayKey(model.TxId, model.OutputIdx)] = batchOutput{
			id:            int64(model.ID), //nolint:gosec // row ids are positive
			tag:           model.CredentialTag,
			stakingKey:    model.StakingKey,
			amount:        uint64(model.Amount),
			paymentKey:    model.PaymentKey,
			paymentScript: model.PaymentScript,
		}
	}
	if staged := b.stagedAddresses; staged != nil {
		b.stagedAddresses = nil
		if at, ok := b.addressAt[staged.transactionID]; ok {
			b.addresses[at] = staged
		} else {
			b.addressAt[staged.transactionID] = len(b.addresses)
			b.addresses = append(b.addresses, staged)
		}
	}
	for _, spend := range staged {
		b.spenders[newOverlayKey(spend.ref.Hash, spend.ref.Idx)] = spend.spender
	}
	b.pending = append(b.pending, staged...)
}

// writeReplaySpends writes the queued spends of accumulator in queue order
// and queues their stake deltas. The read barrier calls it.
func (s *Store) writeReplaySpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	return s.writeReplay(ctx, db, accumulator, false)
}

// flushReplayQueue writes everything accumulator's queue holds: the spends,
// and the address rows, which it queues on the accumulator's rows.
func (s *Store) flushReplayQueue(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
) error {
	return s.writeReplay(ctx, db, accumulator, true)
}

func (s *Store) writeReplay(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
	final bool,
) error {
	b := accumulator.replay
	if b == nil || b.writing {
		return nil
	}
	if b.err != nil {
		return b.err
	}
	if len(b.pending) == 0 && (!final || len(b.addresses) == 0) {
		return nil
	}
	b.writing = true
	defer func() { b.writing = false }()
	var refs []models.UtxoId
	for _, spend := range b.pending {
		if spend.output == nil {
			refs = append(refs, spend.ref)
		}
	}
	if final {
		for _, pending := range b.addresses {
			refs = append(refs, pending.unresolved...)
		}
	}
	err := func() error {
		stored, err := s.lookupUtxoSpendTargets(ctx, db, refs)
		if err != nil {
			return err
		}
		if err := s.writeQueuedSpends(ctx, db, accumulator, stored); err != nil {
			return err
		}
		if final {
			queueReplayAddresses(&accumulator.rows, b.addresses, stored)
		}
		return nil
	}()
	if err != nil {
		b.err = err
		return err
	}
	b.pending = nil
	if final {
		b.addresses = nil
		clear(b.addressAt)
	}
	return nil
}

// queueReplayAddresses queues the address rows of every pending transaction,
// with the addresses of its stored inputs.
func queueReplayAddresses(
	rows *rowBatch,
	pending []*pendingAddresses,
	stored map[string]utxoSpendTarget,
) {
	for _, p := range pending {
		known := maps.Clone(p.known)
		for _, ref := range p.unresolved {
			target, ok := stored[utxoIdentityKey(ref.Hash, ref.Idx)]
			if !ok {
				continue
			}
			known.add(
				target.paymentKey, target.paymentScript.Bool,
				uint8(target.credentialTag), target.stakingKey, //nolint:gosec // credential tags are 0 or 1
			)
		}
		known.queue(rows, p.transactionID, p.slot, p.index)
	}
}

func (s *Store) writeQueuedSpends(
	ctx context.Context,
	db queryer,
	accumulator *transactionBatchAccumulator,
	targets map[string]utxoSpendTarget,
) error {
	b := accumulator.replay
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
func (b *replayQueue) clone() *replayQueue {
	if b == nil {
		return nil
	}
	return &replayQueue{
		outputs:    maps.Clone(b.outputs),
		spenders:   maps.Clone(b.spenders),
		pending:    slices.Clone(b.pending),
		addresses:  slices.Clone(b.addresses),
		addressAt:  maps.Clone(b.addressAt),
		applied:    slices.Clone(b.applied),
		appliedAt:  maps.Clone(b.appliedAt),
		appliedIDs: maps.Clone(b.appliedIDs),
		restamp:    maps.Clone(b.restamp),
		err:        b.err,
	}
}
