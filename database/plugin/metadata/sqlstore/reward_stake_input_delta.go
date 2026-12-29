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

//nolint:gosec // SQL INTEGER mappings preserve the existing unsigned domain API.
package sqlstore

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// An epoch's stake inputs are stored either as full rows of reward_stake_input
// or as a delta set: a row of reward_stake_input_epoch marks the epoch, and
// the credentials' values are spans of reward_stake_input_span. A span holds
// one credential's values for the epochs first_epoch through last_epoch, and
// the set of an epoch is the spans covering it. Every epoch is held one way
// only, so a reader asks for the marker first.
//
// A span with last_epoch of rewardStakeInputOpenEpoch is still current, and
// closing it means last_epoch becomes the epoch before the capture that found
// the credential changed or gone. Opening the set of an epoch therefore costs
// the changed credentials alone, and removing the epochs from some epoch up
// is a delete of the spans starting there plus a reopen of the spans that
// capture closed.
const rewardStakeInputOpenEpoch = math.MaxInt64

const rewardStakeInputSpanColumns = "pool_key_hash, staking_key, " +
	"credential_tag, first_epoch, last_epoch, stake, owner, registered"

// rewardStakeInputSetMark is the reward_stake_input_epoch row of a delta set.
type rewardStakeInputSetMark struct {
	capturedSlot int64
	boundarySlot int64
	rowCount     int64
}

// SaveRewardStakeInputSet stores the complete stake input set of epoch,
// replacing any set already held for it. Only the credentials whose values
// differ from the preceding epoch's set are written. A set that cannot be
// held as a change from the preceding epoch, because it carries mixed slots or
// a repeated credential or because a later epoch is already stored as a delta,
// is written as full rows exactly as SaveRewardStakeInputs would.
func (s *Store) SaveRewardStakeInputSet(
	epoch uint64,
	inputs []*models.RewardStakeInput,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	if sqlEpoch == rewardStakeInputOpenEpoch {
		return errors.New("save reward stake input set: epoch out of range")
	}
	for index, input := range inputs {
		if input == nil {
			return errors.New("save reward stake input set: input is nil")
		}
		if input.Epoch != epoch {
			return fmt.Errorf(
				"save reward stake input set: input %d is for epoch %d, not %d",
				index, input.Epoch, epoch,
			)
		}
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.saveRewardStakeInputSet(ctx, db, sqlEpoch, inputs)
		},
	)
	if err != nil {
		return fmt.Errorf("save reward stake input set: %w", err)
	}
	return nil
}

func (s *Store) saveRewardStakeInputSet(
	ctx context.Context,
	db queryer,
	epoch int64,
	inputs []*models.RewardStakeInput,
) error {
	if err := invalidateRewardStakeCapture(ctx, db); err != nil {
		return err
	}
	if err := s.deleteRewardStakeInputEpoch(ctx, db, epoch); err != nil {
		return err
	}
	later, err := s.rewardStakeInputDeltaAfter(ctx, db, epoch)
	if err != nil {
		return err
	}
	var seen map[string]struct{}
	if !later {
		seen = rewardStakeInputsDeltaKeys(inputs)
	}
	if later || seen == nil {
		if len(inputs) > 0 {
			s.logger.Warn(
				"reward stake input set written as full rows",
				"component", "database",
				"epoch", epoch,
				"later_delta_epoch", later,
				"credentials", len(inputs),
			)
		}
		if len(inputs) == 0 {
			return nil
		}
		return s.saveRewardStakeInputRows(ctx, db, inputs)
	}
	// The set is replaced, so nothing of this epoch or later may survive in
	// the spans: a capture that ran before at this epoch is undone first.
	if err := s.undoRewardStakeInputDeltaFrom(ctx, db, epoch); err != nil {
		return err
	}
	open, err := s.openRewardStakeInputSpans(ctx, db)
	if err != nil {
		return err
	}
	var closeIDs []int64
	var write []*models.RewardStakeInput
	for _, input := range inputs {
		key := rewardStakeInputCredentialKey(
			int64(input.CredentialTag), input.StakingKey,
		)
		if span, ok := open[key]; ok {
			if span.equals(input) {
				continue
			}
			closeIDs = append(closeIDs, span.id)
		}
		write = append(write, input)
	}
	for key, span := range open {
		if _, ok := seen[key]; !ok {
			closeIDs = append(closeIDs, span.id)
		}
	}
	if err := s.closeRewardStakeInputSpans(
		ctx, db, closeIDs, epoch-1,
	); err != nil {
		return err
	}
	if err := s.insertRewardStakeInputSpans(ctx, db, epoch, write); err != nil {
		return err
	}
	var capturedSlot, boundarySlot int64
	if len(inputs) > 0 {
		if capturedSlot, err = checkedInt64(inputs[0].CapturedSlot); err != nil {
			return err
		}
		if boundarySlot, err = checkedInt64(inputs[0].BoundarySlot); err != nil {
			return err
		}
	}
	if _, err := db.ExecContext(
		ctx,
		`INSERT INTO reward_stake_input_epoch
(epoch, captured_slot, boundary_slot, row_count) VALUES (?, ?, ?, ?)`,
		epoch, capturedSlot, boundarySlot, int64(len(inputs)),
	); err != nil {
		return fmt.Errorf("insert reward stake input epoch: %w", err)
	}
	return nil
}

// rewardStakeInputsDeltaKeys returns the unique credentials in a non-empty set
// sharing one slot pair that the epoch marker can record. Duplicate credentials
// or slot pairs that cannot be stored make it return nil.
func rewardStakeInputsDeltaKeys(
	inputs []*models.RewardStakeInput,
) map[string]struct{} {
	if len(inputs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(inputs))
	for _, input := range inputs {
		if input.CapturedSlot != inputs[0].CapturedSlot ||
			input.BoundarySlot != inputs[0].BoundarySlot ||
			input.CapturedSlot > math.MaxInt64 ||
			input.BoundarySlot > math.MaxInt64 {
			return nil
		}
		key := rewardStakeInputCredentialKey(
			int64(input.CredentialTag), input.StakingKey,
		)
		if _, dup := seen[key]; dup {
			return nil
		}
		seen[key] = struct{}{}
	}
	return seen
}

func rewardStakeInputCredentialKey(tag int64, stakingKey []byte) string {
	return string(rune(tag)) + string(stakingKey)
}

type rewardStakeInputSpan struct {
	id          int64
	poolKeyHash []byte
	stake       string
	owner       bool
	registered  bool
}

func (span rewardStakeInputSpan) equals(input *models.RewardStakeInput) bool {
	return span.stake == decimalUint64(input.Stake) &&
		span.owner == input.Owner &&
		span.registered == input.Registered &&
		string(span.poolKeyHash) == string(input.PoolKeyHash)
}

// openRewardStakeInputSpans returns the spans still current, by credential.
func (s *Store) openRewardStakeInputSpans(
	ctx context.Context,
	db queryer,
) (map[string]rewardStakeInputSpan, error) {
	rows, err := db.QueryContext(
		ctx,
		`SELECT id, pool_key_hash, credential_tag, staking_key, stake, owner,
registered FROM reward_stake_input_span WHERE last_epoch = ?`,
		int64(rewardStakeInputOpenEpoch),
	)
	if err != nil {
		return nil, fmt.Errorf("read open reward stake input spans: %w", err)
	}
	defer rows.Close()
	ret := map[string]rewardStakeInputSpan{}
	for rows.Next() {
		var span rewardStakeInputSpan
		var tag int64
		var stakingKey []byte
		if err := rows.Scan(
			&span.id, &span.poolKeyHash, &tag, &stakingKey, &span.stake,
			&span.owner, &span.registered,
		); err != nil {
			return nil, fmt.Errorf("scan reward stake input span: %w", err)
		}
		ret[rewardStakeInputCredentialKey(tag, stakingKey)] = span
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate reward stake input spans: %w", err)
	}
	return ret, nil
}

func (s *Store) closeRewardStakeInputSpans(
	ctx context.Context,
	db queryer,
	ids []int64,
	lastEpoch int64,
) error {
	// SQLite journals every page a statement inside a transaction changes, so
	// that statement alone can be undone on error. A failed close can leave
	// earlier chunks applied, so the caller must roll back its transaction on
	// error, and that undo is never used. Keeping it costs most of the close's
	// CPU on a large set. OR FAIL skips the statement journal.
	update := "UPDATE "
	if s.dialect.Name() == "sqlite" {
		update = "UPDATE OR FAIL "
	}
	chunkSize := max(1, s.dialect.ParameterLimit()-1)
	for start := 0; start < len(ids); start += chunkSize {
		chunk := ids[start:min(start+chunkSize, len(ids))]
		args := make([]any, 0, len(chunk)+1)
		args = append(args, lastEpoch)
		for _, id := range chunk {
			args = append(args, id)
		}
		if _, err := db.ExecContext(
			ctx,
			update+`reward_stake_input_span SET last_epoch = ? WHERE id IN (`+
				strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")+`)`,
			args...,
		); err != nil {
			return fmt.Errorf("close reward stake input spans: %w", err)
		}
	}
	return nil
}

func (s *Store) insertRewardStakeInputSpans(
	ctx context.Context,
	db queryer,
	epoch int64,
	inputs []*models.RewardStakeInput,
) error {
	// idx_reward_stake_input_span_cred_first leads with the credential and
	// holds every earlier epoch's spans; inserting in its key order walks its
	// leaf pages once instead of seeking one random page per row.
	inputs = slices.Clone(inputs)
	slices.SortStableFunc(inputs, func(a, b *models.RewardStakeInput) int {
		return cmp.Or(
			cmp.Compare(a.CredentialTag, b.CredentialTag),
			bytes.Compare(a.StakingKey, b.StakingKey),
		)
	})
	chunkSize := min(1000, max(1, s.dialect.ParameterLimit()/8))
	for start := 0; start < len(inputs); start += chunkSize {
		chunk := inputs[start:min(start+chunkSize, len(inputs))]
		values := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*8)
		for index, input := range chunk {
			values[index] = "(?, ?, ?, ?, ?, ?, ?, ?)"
			args = append(
				args,
				input.PoolKeyHash,
				input.StakingKey,
				int64(input.CredentialTag),
				epoch,
				int64(rewardStakeInputOpenEpoch),
				decimalUint64(input.Stake),
				input.Owner,
				input.Registered,
			)
		}
		if _, err := db.ExecContext(
			ctx,
			`INSERT INTO reward_stake_input_span (`+
				rewardStakeInputSpanColumns+`) VALUES `+
				strings.Join(values, ", "),
			args...,
		); err != nil {
			return fmt.Errorf("insert reward stake input spans: %w", err)
		}
	}
	return nil
}

func (s *Store) rewardStakeInputSetMark(
	ctx context.Context,
	db queryer,
	epoch int64,
) (rewardStakeInputSetMark, bool, error) {
	var mark rewardStakeInputSetMark
	err := db.QueryRowContext(
		ctx,
		`SELECT captured_slot, boundary_slot, row_count
FROM reward_stake_input_epoch WHERE epoch = ?`,
		epoch,
	).Scan(&mark.capturedSlot, &mark.boundarySlot, &mark.rowCount)
	if errors.Is(err, sql.ErrNoRows) {
		return mark, false, nil
	}
	if err != nil {
		return mark, false, fmt.Errorf(
			"read reward stake input epoch: %w", err,
		)
	}
	return mark, true, nil
}

// rewardStakeInputDeltaAfter reports whether a delta set is held for an epoch
// after epoch.
func (s *Store) rewardStakeInputDeltaAfter(
	ctx context.Context,
	db queryer,
	epoch int64,
) (bool, error) {
	var found int64
	err := db.QueryRowContext(
		ctx,
		`SELECT 1 FROM reward_stake_input_epoch WHERE epoch > ? LIMIT 1`,
		epoch,
	).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read reward stake input epochs: %w", err)
	}
	return true, nil
}

// maxSpanRangeLastEpochs bounds the last_epoch values a pool-range read
// names, the open sentinel included. A read of an epoch further behind the
// newest closure scans the last_epoch range instead.
const maxSpanRangeLastEpochs = 64

// spanLastEpochsFrom returns every last_epoch value a span covering epoch can
// hold: each closure epoch from epoch to the newest closed span, and the open
// sentinel. Naming them lets idx_reward_stake_input_span_last_pool_first seek
// a pool range under each value; a range on last_epoch would leave the pool
// key unseekable and walk every span still current at the epoch. It returns
// nil when there are more than maxSpanRangeLastEpochs values. The caller reads
// the spans in the same snapshot: a capture committing in between closes open
// spans at an epoch the list does not name.
func (s *Store) spanLastEpochsFrom(
	ctx context.Context,
	db queryer,
	epoch int64,
) ([]any, error) {
	var newest sql.NullInt64
	if err := db.QueryRowContext(
		ctx,
		`SELECT MAX(last_epoch) FROM reward_stake_input_span WHERE last_epoch < ?`,
		int64(rewardStakeInputOpenEpoch),
	).Scan(&newest); err != nil {
		return nil, fmt.Errorf("read newest closed stake input span: %w", err)
	}
	ret := []any{int64(rewardStakeInputOpenEpoch)}
	if !newest.Valid || newest.Int64 < epoch {
		return ret, nil
	}
	// The sentinel takes one of the values.
	if newest.Int64-epoch >= maxSpanRangeLastEpochs-1 {
		return nil, nil
	}
	for last := epoch; last <= newest.Int64; last++ {
		ret = append(ret, last)
	}
	return ret, nil
}

// readRewardStakeInputDeltaSet returns the credentials of a delta epoch whose
// pool key hash lies in [lo, hi], or all of them when lo and hi are nil, in
// the order the full rows are read.
func (s *Store) readRewardStakeInputDeltaSet(
	ctx context.Context,
	db queryer,
	epoch int64,
	mark rewardStakeInputSetMark,
	lo, hi []byte,
) ([]*models.RewardStakeInput, error) {
	query := `SELECT id, pool_key_hash, staking_key, credential_tag, stake,
owner, registered FROM reward_stake_input_span
WHERE first_epoch <= ? AND `
	args := []any{epoch}
	if lo != nil || hi != nil {
		lasts, err := s.spanLastEpochsFrom(ctx, db, epoch)
		if err != nil {
			return nil, err
		}
		if lasts != nil {
			query += "last_epoch IN (" + bindPlaceholders(len(lasts)) + ")"
			args = append(args, lasts...)
		} else {
			query += "last_epoch >= ?"
			args = append(args, epoch)
		}
		query += " AND pool_key_hash >= ? AND pool_key_hash <= ?"
		args = append(args, lo, hi)
	} else {
		query += "last_epoch >= ?"
		args = append(args, epoch)
	}
	query += " ORDER BY pool_key_hash ASC, credential_tag ASC, staking_key ASC"
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read reward stake input delta set: %w", err)
	}
	defer rows.Close()
	capacity := mark.rowCount
	if lo != nil || hi != nil {
		// The epoch mark counts all pools; a range often contains only one pool.
		capacity = min(capacity, 1024)
	}
	ret := make([]*models.RewardStakeInput, 0, capacity)
	var slab []models.RewardStakeInput
	nextSlabSize := 1
	for rows.Next() {
		var id, tag int64
		var stake string
		if len(slab) == 0 {
			// Growing slabs keep short range reads small and returned pointers stable.
			slab = make([]models.RewardStakeInput, nextSlabSize)
			nextSlabSize = min(nextSlabSize*2, 256)
		}
		input := &slab[0]
		slab = slab[1:]
		input.Epoch = uint64(epoch)
		input.CapturedSlot = uint64(mark.capturedSlot)
		input.BoundarySlot = uint64(mark.boundarySlot)
		if err := rows.Scan(
			&id, &input.PoolKeyHash, &input.StakingKey, &tag, &stake,
			&input.Owner, &input.Registered,
		); err != nil {
			return nil, fmt.Errorf("scan reward stake input span: %w", err)
		}
		value, err := parseUint64("reward stake", stake)
		if err != nil {
			return nil, err
		}
		input.ID = uint(id)
		input.CredentialTag = uint8(tag)
		input.Stake = types.Uint64(value)
		ret = append(ret, input)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate reward stake input spans: %w", err)
	}
	return ret, nil
}

// undoRewardStakeInputDeltaFrom removes every delta set from epoch up: the
// spans that start there, the marks, and the closing of the spans those
// captures ended.
func (s *Store) undoRewardStakeInputDeltaFrom(
	ctx context.Context,
	db queryer,
	epoch int64,
) error {
	if _, err := db.ExecContext(
		ctx,
		`DELETE FROM reward_stake_input_span WHERE first_epoch >= ?`, epoch,
	); err != nil {
		return fmt.Errorf("delete reward stake input spans: %w", err)
	}
	if epoch > 0 {
		if _, err := db.ExecContext(
			ctx,
			`UPDATE reward_stake_input_span SET last_epoch = ?
WHERE last_epoch >= ? AND last_epoch < ?`,
			int64(rewardStakeInputOpenEpoch), epoch-1,
			int64(rewardStakeInputOpenEpoch),
		); err != nil {
			return fmt.Errorf("reopen reward stake input spans: %w", err)
		}
	}
	if _, err := db.ExecContext(
		ctx,
		`DELETE FROM reward_stake_input_epoch WHERE epoch >= ?`, epoch,
	); err != nil {
		return fmt.Errorf("delete reward stake input epochs: %w", err)
	}
	return nil
}

// deleteRewardStakeInputEpoch removes the stake inputs of one epoch, whether
// held as full rows or as a delta set. The newest delta epoch is undone
// outright; an earlier one only loses its mark, because the spans that
// started in it still serve the later epochs.
func (s *Store) deleteRewardStakeInputEpoch(
	ctx context.Context,
	db queryer,
	epoch int64,
) error {
	if _, err := db.ExecContext(
		ctx, `DELETE FROM reward_stake_input WHERE epoch = ?`, epoch,
	); err != nil {
		return fmt.Errorf("delete reward stake inputs: %w", err)
	}
	return s.deleteRewardStakeInputDeltaEpoch(ctx, db, epoch)
}

func (s *Store) deleteRewardStakeInputDeltaEpoch(
	ctx context.Context,
	db queryer,
	epoch int64,
) error {
	_, ok, err := s.rewardStakeInputSetMark(ctx, db, epoch)
	if err != nil || !ok {
		return err
	}
	later, err := s.rewardStakeInputDeltaAfter(ctx, db, epoch)
	if err != nil {
		return err
	}
	if !later {
		return s.undoRewardStakeInputDeltaFrom(ctx, db, epoch)
	}
	if _, err := db.ExecContext(
		ctx, `DELETE FROM reward_stake_input_epoch WHERE epoch = ?`, epoch,
	); err != nil {
		return fmt.Errorf("delete reward stake input epoch: %w", err)
	}
	return nil
}

// rollbackRewardStakeInputDelta removes the delta sets captured after slot.
func (s *Store) rollbackRewardStakeInputDelta(
	ctx context.Context,
	db queryer,
	slot int64,
) error {
	var first sql.NullInt64
	if err := db.QueryRowContext(
		ctx,
		`SELECT MIN(epoch) FROM reward_stake_input_epoch
WHERE captured_slot > ? OR boundary_slot > ?`,
		slot, slot,
	).Scan(&first); err != nil {
		return fmt.Errorf("read reward stake input epochs: %w", err)
	}
	if !first.Valid {
		return nil
	}
	return s.undoRewardStakeInputDeltaFrom(ctx, db, first.Int64)
}

// pruneRewardStakeInputDelta removes the delta sets below epoch and the spans
// that ended before it. A span still current at epoch stays, whatever epoch it
// started in.
func (s *Store) pruneRewardStakeInputDelta(
	ctx context.Context,
	db queryer,
	epoch int64,
) error {
	if _, err := db.ExecContext(
		ctx, `DELETE FROM reward_stake_input_epoch WHERE epoch < ?`, epoch,
	); err != nil {
		return fmt.Errorf("prune reward stake input epochs: %w", err)
	}
	if _, err := db.ExecContext(
		ctx, `DELETE FROM reward_stake_input_span WHERE last_epoch < ?`, epoch,
	); err != nil {
		return fmt.Errorf("prune reward stake input spans: %w", err)
	}
	return nil
}

// materializeRewardStakeInputEpochs turns each delta epoch named by inputs
// into full rows, so a write of full rows lands on the set it amends.
func (s *Store) materializeRewardStakeInputEpochs(
	ctx context.Context,
	db queryer,
	epochs []int64,
) error {
	slices.Sort(epochs)
	for _, epoch := range slices.Compact(epochs) {
		mark, ok, err := s.rewardStakeInputSetMark(ctx, db, epoch)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if _, err := db.ExecContext(
			ctx,
			`INSERT INTO reward_stake_input (pool_key_hash, staking_key, epoch,
credential_tag, stake, owner, registered, captured_slot, boundary_slot)
SELECT pool_key_hash, staking_key, ?, credential_tag, stake, owner,
registered, ?, ? FROM reward_stake_input_span
WHERE first_epoch <= ? AND last_epoch >= ?
ORDER BY pool_key_hash ASC, credential_tag ASC, staking_key ASC`,
			epoch, mark.capturedSlot, mark.boundarySlot, epoch, epoch,
		); err != nil {
			return fmt.Errorf("materialize reward stake inputs: %w", err)
		}
		if _, err := db.ExecContext(
			ctx,
			`DELETE FROM reward_stake_input_epoch WHERE epoch = ?`, epoch,
		); err != nil {
			return fmt.Errorf("delete reward stake input epoch: %w", err)
		}
	}
	return nil
}
