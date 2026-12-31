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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

func (s *Store) GetPendingRewardCreditRounds(
	txn types.Txn,
) ([]models.RewardCreditRound, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	return s.pendingRewardCreditRounds(ctx, db)
}

func (s *Store) HasPendingRewardCreditRounds(txn types.Txn) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	return pendingRewardCreditOutputsExist(ctx, db)
}

func (s *Store) HasUnfoldedRewardCreditsThroughEpoch(
	snapshotEpoch uint64,
	txn types.Txn,
) (bool, error) {
	epoch, err := checkedInt64(snapshotEpoch)
	if err != nil {
		return false, fmt.Errorf("reward credit epoch: %w", err)
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	var exists bool
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(`
SELECT EXISTS (
    SELECT 1 FROM reward_credit_round rcr
    WHERE rcr.snapshot_epoch <= ?
      AND EXISTS (
          SELECT 1 FROM reward_account_output rao
          WHERE rao.spendable = TRUE AND rao.guarded = FALSE
            AND rao.folded = FALSE AND rao.epoch = rcr.snapshot_epoch
      )
)`), epoch).Scan(&exists); err != nil {
		return false, fmt.Errorf(
			"check unfolded reward credits through epoch %d: %w",
			snapshotEpoch,
			err,
		)
	}
	return exists, nil
}

func pendingRewardCreditOutputsExist(
	ctx context.Context,
	db queryer,
) (bool, error) {
	var exists bool
	// Driven from the few credited rounds: each probes the pending index for
	// its epoch. Driven from the outputs instead, the probe walks every
	// unfolded row of the round precomputed for the next boundary, which is
	// not credited yet, on every call.
	if err := db.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1 FROM reward_credit_round rcr
    WHERE EXISTS (
        SELECT 1 FROM reward_account_output rao
        WHERE rao.spendable = TRUE AND rao.guarded = FALSE
          AND rao.folded = FALSE AND rao.epoch = rcr.snapshot_epoch
    )
)`).Scan(&exists); err != nil {
		return false, fmt.Errorf("check pending reward credit outputs: %w", err)
	}
	return exists, nil
}

// FoldUncreditedRewardOutputsBefore marks folded the spendable, unguarded
// outputs of every epoch below beforeEpoch that has no reward_credit_round row,
// and drops that epoch's drep_pending_credit and drep_expiring_pending_credit
// rows, returning how many epochs it folded.
//
// A round the boundary credits straight to account.reward is never recorded in
// reward_credit_round, so compaction, which folds recorded rounds, never folds
// its outputs. No reader counts them, as readers add only recorded rounds, but
// every read that collects the epochs holding unfolded credits visits them,
// and the DRep pending-credit rows are kept for their epochs on every account
// write. Rounds are applied in epoch order and a round is recorded when it is
// applied, so an unrecorded epoch below a recorded one was credited directly;
// the round precomputed for the next boundary is above every recorded round.
// Folding them changes no balance.
func (s *Store) FoldUncreditedRewardOutputsBefore(
	beforeEpoch uint64,
	txn types.Txn,
) (int, error) {
	before, err := checkedInt64(beforeEpoch)
	if err != nil {
		return 0, fmt.Errorf("fold uncredited reward outputs epoch: %w", err)
	}
	folded := 0
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			credited := map[int64]struct{}{}
			rounds, err := s.pendingRewardCreditRounds(ctx, db)
			if err != nil {
				return err
			}
			for _, round := range rounds {
				credited[int64(round.SnapshotEpoch)] = struct{}{} //nolint:gosec // read back from an int64 column
			}
			probe := s.dialect.Rebind(unfoldedEpochProbeSQL)
			after := int64(-1)
			for {
				var next sql.NullInt64
				if err := db.QueryRowContext(ctx, probe, after).Scan(&next); err != nil {
					return fmt.Errorf(
						"find unfolded reward credit epoch: %w",
						err,
					)
				}
				if !next.Valid || next.Int64 >= before {
					return nil
				}
				after = next.Int64
				if _, ok := credited[after]; ok {
					continue
				}
				if _, err := db.ExecContext(ctx, s.dialect.Rebind(`
UPDATE reward_account_output SET folded = TRUE
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE AND epoch = ?`),
					after,
				); err != nil {
					return fmt.Errorf("fold uncredited reward outputs: %w", err)
				}
				for _, table := range []string{
					"drep_pending_credit", "drep_expiring_pending_credit",
				} {
					if _, err := db.ExecContext(ctx, s.dialect.Rebind(
						`DELETE FROM `+table+` WHERE epoch = ?`,
					), after); err != nil && !missingTable(err) {
						return fmt.Errorf(
							"drop %s of uncredited epoch: %w",
							table,
							err,
						)
					}
				}
				folded++
			}
		},
	)
	return folded, err
}

func (s *Store) SetPendingRewardCreditRounds(
	rounds []models.RewardCreditRound,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(ctx, `DELETE FROM reward_credit_round`); err != nil {
				return fmt.Errorf(
					"replace pending reward credit rounds: %w",
					err,
				)
			}
			for _, round := range rounds {
				if err := insertRewardCreditRound(ctx, db, s.dialect, round); err != nil {
					return err
				}
			}
			return s.rebuildPoolPendingReward(ctx, db)
		},
	)
}

func (s *Store) AddAppliedRewardCreditRound(
	round models.RewardCreditRound,
	txn types.Txn,
) error {
	epoch, err := checkedInt64(round.SnapshotEpoch)
	if err != nil {
		return fmt.Errorf("applied reward credit epoch: %w", err)
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			credited, err := s.creditedEpochsIntersect(ctx, db, []int64{epoch})
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, s.dialect.Rebind(
				`DELETE FROM reward_credit_round WHERE snapshot_epoch = ?`,
			), epoch); err != nil {
				return fmt.Errorf(
					"replace applied reward credit round: %w",
					err,
				)
			}
			if err := insertRewardCreditRound(
				ctx, db, s.dialect, round,
			); err != nil {
				return err
			}
			// Re-crediting a round leaves its outputs pending as they were.
			if credited {
				return nil
			}
			// Crediting a round makes its unfolded outputs pending at once; only
			// that round's outputs change, so only they are summed.
			var deltas poolLiveStakeDeltas
			if err := s.addPoolPendingShares(
				ctx, db, "prc.epoch = ?", []any{epoch}, &deltas,
			); err != nil {
				return err
			}
			return s.applyPoolLiveStakeDeltas(ctx, db, &deltas)
		},
	)
}

func (s *Store) HasAppliedRewardCreditRound(
	epoch uint64,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return false, fmt.Errorf("applied reward credit epoch: %w", err)
	}
	var exists bool
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		`SELECT EXISTS (SELECT 1 FROM reward_credit_round WHERE snapshot_epoch = ?)`,
	), sqlEpoch).Scan(&exists); err != nil {
		return false, fmt.Errorf("check applied reward credit round: %w", err)
	}
	return exists, nil
}

func insertRewardCreditRound(
	ctx context.Context,
	db queryer,
	dialect Dialect,
	round models.RewardCreditRound,
) error {
	epoch, err := checkedInt64(round.SnapshotEpoch)
	if err != nil {
		return fmt.Errorf("pending reward credit epoch: %w", err)
	}
	boundarySlot, err := checkedInt64(round.BoundarySlot)
	if err != nil {
		return fmt.Errorf("pending reward credit boundary slot: %w", err)
	}
	if _, err := db.ExecContext(ctx, dialect.Rebind(
		`INSERT INTO reward_credit_round (snapshot_epoch, boundary_slot) VALUES (?, ?)`,
	), epoch, boundarySlot); err != nil {
		return fmt.Errorf("save pending reward credit round: %w", err)
	}
	return nil
}

// pendingRewardCreditRounds reads the pending rounds through the caller's own
// handle, so a read inside a boundary transaction sees the round that
// transaction just applied.
func (s *Store) pendingRewardCreditRounds(
	ctx context.Context,
	db queryer,
) ([]models.RewardCreditRound, error) {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		`SELECT snapshot_epoch, boundary_slot FROM reward_credit_round ORDER BY snapshot_epoch`,
	))
	if err != nil {
		return nil, fmt.Errorf("list pending reward credit rounds: %w", err)
	}
	defer rows.Close()
	var rounds []models.RewardCreditRound
	for rows.Next() {
		var epoch, slot int64
		if err := rows.Scan(&epoch, &slot); err != nil {
			return nil, err
		}
		if epoch < 0 || slot < 0 {
			return nil, fmt.Errorf(
				"invalid pending reward credit round epoch %d slot %d",
				epoch,
				slot,
			)
		}
		rounds = append(rounds, models.RewardCreditRound{
			SnapshotEpoch: uint64(epoch),
			BoundarySlot:  uint64(slot),
		})
	}
	return rounds, rows.Err()
}

// pendingCreditsForCredentials totals, per credential, the unfolded credits
// visible at a historical slot.
func (s *Store) pendingCreditsForCredentials(
	ctx context.Context,
	db queryer,
	visibleAt uint64,
	selected map[historicalRewardKey]struct{},
) (map[historicalRewardKey]uint64, error) {
	ret := make(map[historicalRewardKey]uint64)
	if len(selected) == 0 {
		return ret, nil
	}
	keys := make([]historicalRewardKey, 0, len(selected))
	for key := range selected {
		keys = append(keys, key)
	}
	batch := max(1, (s.dialect.ParameterLimit()-1)/2)
	for start := 0; start < len(keys); start += batch {
		end := min(start+batch, len(keys))
		batchSelected := make(map[historicalRewardKey]struct{}, end-start)
		for _, key := range keys[start:end] {
			batchSelected[key] = struct{}{}
		}
		predicate, predicateArgs := historicalRewardCredentialPredicate(
			batchSelected,
		)
		args := make([]any, 0, 1+len(predicateArgs))
		args = append(args, visibleAt)
		args = append(args, predicateArgs...)
		if err := func() error {
			rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT rao.credential_tag, rao.staking_key,
       SUM(CAST(rao.amount AS `+s.pendingCreditCastType()+`))
FROM reward_account_output rao
WHERE rao.spendable AND NOT rao.guarded AND NOT rao.folded
  AND rao.epoch IN (
      SELECT rcr.snapshot_epoch FROM reward_credit_round rcr
      WHERE rcr.boundary_slot <= ?
  )
  AND (`+predicate+`)
GROUP BY rao.credential_tag, rao.staking_key`), args...)
			if err != nil {
				return fmt.Errorf("get unfolded reward credits: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var tag uint8
				var key []byte
				var amount int64
				if err := rows.Scan(&tag, &key, &amount); err != nil {
					return err
				}
				if amount < 0 {
					return fmt.Errorf("negative unfolded reward credit %d", amount)
				}
				ret[historicalRewardKey{tag: tag, key: string(key)}] += uint64(amount)
			}
			return rows.Err()
		}(); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// credentialUnfoldedRewardCreditPredicate selects the rows of a stake
// credential's credits not yet in account.reward, for a query that looks up
// one stake credential. The flag tests are boolean expressions, not
// equalities, so they do not match the (spendable, guarded, folded, epoch)
// index as a prefix and SQLite looks the rows up on the credential index
// instead of walking every unfolded row for each stake credential.
const credentialUnfoldedRewardCreditPredicate = `spendable AND NOT guarded AND NOT folded`

// FoldRewardAccountOutputs marks a credential's unfolded credits of the given
// rounds as included in account.reward, in the transaction establishing it.
func (s *Store) FoldRewardAccountOutputs(
	epochs []uint64,
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) error {
	if len(epochs) == 0 || len(stakingKey) == 0 {
		return nil
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			args := make([]any, 0, 2+len(epochs))
			args = append(args, credentialTag, stakingKey)
			for _, epoch := range epochs {
				args = append(args, epoch)
			}
			return s.trackDRepPower(
				ctx,
				db,
				[]models.StakeCredentialRef{
					models.NewStakeCredentialRef(credentialTag, stakingKey),
				},
				func(ctx context.Context) error {
					where := `credential_tag = ? AND staking_key = ?
  AND epoch IN (` + bindPlaceholders(len(epochs)) + `)
  AND ` + credentialUnfoldedRewardCreditPredicate
					folded, err := s.pendingRewardAmount(ctx, db, where, args)
					if err != nil {
						return err
					}
					if _, err := db.ExecContext(ctx, s.dialect.Rebind(`
UPDATE reward_account_output SET folded = TRUE
WHERE `+where), args...); err != nil {
						return fmt.Errorf(
							"fold reward account outputs: %w",
							err,
						)
					}
					return s.removeCredentialPendingReward(
						ctx, db, credentialTag, stakingKey, folded,
					)
				},
			)
		},
	)
}

func (s *Store) FoldPendingRewardAccountOutputs(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) error {
	if len(stakingKey) == 0 {
		return nil
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.trackDRepPower(
				ctx,
				db,
				[]models.StakeCredentialRef{
					models.NewStakeCredentialRef(credentialTag, stakingKey),
				},
				func(ctx context.Context) error {
					where := `credential_tag = ? AND staking_key = ?
  AND ` + credentialUnfoldedRewardCreditPredicate
					args := []any{credentialTag, stakingKey}
					folded, err := s.pendingRewardAmount(ctx, db, where, args)
					if err != nil {
						return err
					}
					if _, err := db.ExecContext(ctx, s.dialect.Rebind(`
UPDATE reward_account_output SET folded = TRUE
WHERE `+where+`
  AND epoch IN (SELECT snapshot_epoch FROM reward_credit_round)`), args...); err != nil {
						return fmt.Errorf(
							"fold pending reward account outputs: %w",
							err,
						)
					}
					return s.removeCredentialPendingReward(
						ctx, db, credentialTag, stakingKey, folded,
					)
				},
			)
		},
	)
}

// claimUnfoldedRewardCredits marks the unfolded credits the query selects as
// folded and returns them, so the caller writes exactly those to their
// accounts in the same transaction. On PostgreSQL and MySQL the selected rows
// are locked first: a concurrent claim of the same row waits, re-reads it as
// folded and skips it, so no credit is written twice.
func (s *Store) claimUnfoldedRewardCredits(
	txn types.Txn,
	where string,
	args ...any,
) ([]*models.RewardAccountOutput, error) {
	var ret []*models.RewardAccountOutput
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var epochs []any
			if s.dialect.Name() == "sqlite" {
				// SQLite serializes writers, so the probe and claim see the same
				// unfolded set, including this transaction's earlier folds. Other
				// dialects keep their single locking SELECT under READ COMMITTED.
				unfolded, err := s.drepPower().scanUnfoldedCreditEpochs(ctx, db)
				if err != nil {
					return err
				}
				if unfolded.none() {
					return nil
				}
				if !unfolded.all {
					epochs = unfolded.list
				}
			}
			reads := newFoldReads()
			var err error
			ret, err = s.claimUnfoldedRewardCreditsIn(
				db, ctx, reads, "reward_account_output AS rao", where, epochs,
				0, args...,
			)
			if err != nil {
				return err
			}
			s.stashFoldReads(txn, reads)
			return nil
		},
	)
	return ret, err
}

// claimUnfoldedRewardCreditsIn claims the unfolded credits of the credited
// rounds that the where condition selects. from is the source the query reads
// them from, reward_account_output under the alias rao, and a positive limit
// claims only the first limit of them in key order. The account and
// reward_live_stake rows of the claimed credentials are read once and kept in
// reads, for the credit that follows the claim.
func (s *Store) claimUnfoldedRewardCreditsIn(
	db queryer,
	ctx context.Context,
	reads *foldReads,
	from string,
	where string,
	epochs []any,
	limit int,
	args ...any,
) ([]*models.RewardAccountOutput, error) {
	if len(epochs) > 0 {
		bound := make([]any, 0, len(args)+len(epochs))
		bound = append(bound, args...)
		args = append(bound, epochs...)
	}
	query := s.claimUnfoldedRewardCreditsSQL(from, where, len(epochs), limit > 0)
	selectArgs := args
	if limit > 0 {
		selectArgs = append(slices.Clip(args), limit)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), selectArgs...)
	if err != nil {
		return nil, fmt.Errorf("claim unfolded reward credits: %w", err)
	}
	ret, err := scanRewardAccountOutputRows(rows)
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(ret))
	refs := make([]models.StakeCredentialRef, 0, len(ret))
	for _, output := range ret {
		ref := models.NewStakeCredentialRef(
			output.CredentialTag,
			output.StakingKey,
		)
		if _, ok := seen[ref.MapKey()]; !ok {
			seen[ref.MapKey()] = struct{}{}
			refs = append(refs, ref)
		}
	}
	// Folding writes reward_account_output only; the claimed amounts reach
	// account.reward through the caller's own bracketed write.
	err = s.drepPower().
		trackDRepPendingClaim(ctx, db, ret, refs, s.foldAccountKeys(reads), func(ctx context.Context) error {
			if len(ret) == 0 {
				return nil
			}
			if s.dialect.Name() != "sqlite" {
				return s.foldRewardAccountOutputs(ctx, db, ret)
			}
			return s.foldSelectedRewardCredits(
				ctx, db, from, where, len(epochs), limit > 0, args, ret,
			)
		})
	if err != nil {
		return nil, err
	}
	if err := s.removeClaimedPendingReward(ctx, db, ret, reads); err != nil {
		return nil, err
	}
	return ret, nil
}

// ClaimPendingRewardCreditsForCredential claims every unfolded credit of one
// stake credential in the credited rounds.
func (s *Store) ClaimPendingRewardCreditsForCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	if len(stakingKey) == 0 {
		return nil, nil
	}
	return s.claimUnfoldedRewardCredits(
		txn,
		"rao.credential_tag = ? AND rao.staking_key = ?",
		credentialTag, stakingKey,
	)
}

// ClaimUnfoldedRewardCredits claims up to limit unfolded credits of one
// credited round, in natural-key order.
func (s *Store) ClaimUnfoldedRewardCredits(
	snapshotEpoch uint64,
	limit int,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	epoch, err := checkedInt64(snapshotEpoch)
	if err != nil {
		return nil, fmt.Errorf("claim reward credits epoch: %w", err)
	}
	if limit <= 0 {
		return nil, nil
	}
	var ret []*models.RewardAccountOutput
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			reads := newFoldReads()
			var err error
			ret, err = s.claimUnfoldedRewardCreditsIn(
				db, ctx, reads, s.claimRoundFrom(), claimRoundWhere, nil,
				limit, epoch,
			)
			if err != nil {
				return err
			}
			s.stashFoldReads(txn, reads)
			return nil
		},
	)
	return ret, err
}

// claimUnfoldedRewardCreditsSQL selects the unfolded credits of the credited
// rounds that the where condition selects, read from from, which names
// reward_account_output under the alias rao. A limited claim names one epoch
// and takes its first rows in natural-key order.
func (s *Store) claimUnfoldedRewardCreditsSQL(
	from, where string,
	epochCount int,
	limited bool,
) string {
	query := `-- name: ClaimUnfoldedRewardCredits :many
SELECT ` + rewardAccountOutputColumns + `
FROM ` + from + `
WHERE ` + claimableRewardCredits(where, epochCount) + `
ORDER BY rao.epoch, rao.pool_key_hash, rao.credential_tag, rao.staking_key,
    rao.reward_type`
	if limited {
		query += `
LIMIT ?`
	}
	if s.dialect.Name() != "sqlite" {
		query += " FOR UPDATE"
	}
	return query
}

// claimableRewardCredits narrows where to the unfolded credits of the
// credited rounds.
func claimableRewardCredits(where string, epochCount int) string {
	credited := "SELECT snapshot_epoch FROM reward_credit_round"
	if epochCount > 0 {
		credited += " WHERE snapshot_epoch IN (" +
			bindPlaceholders(epochCount) + ")"
	}
	return where + `
  AND rao.spendable AND NOT rao.guarded AND NOT rao.folded
  AND rao.epoch IN (` + credited + `)`
}

// foldSelectedRewardCredits marks folded the rows a SQLite claim has just
// selected, by repeating its condition, bounded for a limited claim by the
// last key it returned. SQLite serializes writers, so both see the same rows.
// A list of keys would leave the planner free to scan the table instead of
// seeking it.
func (s *Store) foldSelectedRewardCredits(
	ctx context.Context,
	db queryer,
	from, where string,
	epochCount int,
	limited bool,
	args []any,
	selected []*models.RewardAccountOutput,
) error {
	condition := claimableRewardCredits(where, epochCount)
	if limited {
		last := selected[len(selected)-1]
		condition += `
  AND (rao.pool_key_hash, rao.credential_tag, rao.staking_key,
    rao.reward_type) <= (?, ?, ?, ?)`
		args = append(slices.Clip(args), last.PoolKeyHash, last.CredentialTag,
			last.StakingKey, last.RewardType)
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(
		"UPDATE "+from+" SET folded = TRUE WHERE "+condition), args...,
	); err != nil {
		return fmt.Errorf("fold claimed reward credits: %w", err)
	}
	return nil
}

// claimRoundFrom is the source of a claim of one round's next credits. The
// pending-round index holds the unfolded rows of an epoch in natural-key
// order; reading the epoch through the primary key would visit every folded
// row ahead of them on each claim. SQLite and MySQL are told the index, as
// their statistics can favour the primary key.
func (s *Store) claimRoundFrom() string {
	switch s.dialect.Name() {
	case "sqlite":
		return "reward_account_output AS rao INDEXED BY idx_reward_account_output_pending_round"
	case "mysql":
		return "reward_account_output AS rao FORCE INDEX (idx_reward_account_output_pending_round)"
	default:
		return "reward_account_output AS rao"
	}
}

// claimRoundWhere names the flags as equalities so the pending-round index
// matches them.
const claimRoundWhere = `rao.epoch = ? AND rao.spendable = TRUE
  AND rao.guarded = FALSE AND rao.folded = FALSE`

// rewardOutputByPrimaryKey makes SQLite read reward_account_output through
// its primary key, which is the table itself; NOT INDEXED does not on a
// WITHOUT ROWID table. The name is the one SQLite gives that key.
const rewardOutputByPrimaryKey = " INDEXED BY sqlite_autoindex_reward_account_output_1"

// rewardOutputKeyColumns is the number of columns in the natural key of
// reward_account_output.
const rewardOutputKeyColumns = 5

// foldRewardAccountOutputs marks the named outputs folded by natural key, on
// PostgreSQL and MySQL, where the claim locked exactly those rows.
func (s *Store) foldRewardAccountOutputs(
	ctx context.Context,
	db queryer,
	outputs []*models.RewardAccountOutput,
) error {
	chunk := max(1, s.dialect.ParameterLimit()/rewardOutputKeyColumns)
	for start := 0; start < len(outputs); start += chunk {
		part := outputs[start:min(start+chunk, len(outputs))]
		args := make([]any, 0, len(part)*rewardOutputKeyColumns)
		for _, output := range part {
			args = append(args, output.Epoch, output.PoolKeyHash,
				output.CredentialTag, output.StakingKey, output.RewardType)
		}
		keys := strings.TrimSuffix(
			strings.Repeat("(?, ?, ?, ?, ?),", len(part)), ",",
		)
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(`
UPDATE reward_account_output SET folded = TRUE
WHERE (epoch, pool_key_hash, credential_tag, staking_key, reward_type)
  IN (`+keys+`)`), args...); err != nil {
			return fmt.Errorf("fold claimed reward credits: %w", err)
		}
	}
	return nil
}

// rollbackUnfoldRewardAccountOutputsSQL unfolds the outputs of the rounds a
// rollback undoes, found through the epoch-leading primary key. With current
// planner statistics SQLite scans the whole table for it, so SQLite is told
// to use the index.
func (s *Store) rollbackUnfoldRewardAccountOutputsSQL() string {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += rewardOutputByPrimaryKey
	}
	return `
UPDATE ` + table + ` SET folded = FALSE
WHERE folded = TRUE
  AND epoch IN (
      SELECT snapshot_epoch FROM reward_credit_round WHERE boundary_slot > ?
  )`
}

// deleteRewardCreditRoundsAfterSlot drops rounds applied at a boundary a
// rollback undoes, and the fold progress recorded for them.
func (s *Store) deleteRewardCreditRoundsAfterSlot(
	ctx context.Context,
	db queryer,
	slot uint64,
) error {
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return fmt.Errorf("rollback slot: %w", err)
	}
	// A rollback removes account deltas through the same transaction. Outputs
	// that survive because their snapshot predates the rollback must be
	// unfolded before their applied-round marker is removed.
	unfolded, err := s.drepPower().
		rewardOutputEpochs(ctx, db, "reward_account_output",
			`folded = TRUE AND epoch IN (
      SELECT snapshot_epoch FROM reward_credit_round WHERE boundary_slot > ?)`,
			sqlSlot)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(
		ctx,
		s.dialect.Rebind(s.rollbackUnfoldRewardAccountOutputsSQL()),
		sqlSlot,
	)
	s.forgetUnfoldedEpochs(db)
	if err != nil {
		return fmt.Errorf("unfold reward account outputs: %w", err)
	}
	if err := s.drepPower().rebuildDRepPendingEpochs(ctx, db, unfolded); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(
		`DELETE FROM reward_credit_round WHERE boundary_slot > ?`,
	), sqlSlot); err != nil {
		return fmt.Errorf("delete rolled-back reward credit rounds: %w", err)
	}
	return nil
}

func (s *Store) pendingCreditCastType() string {
	switch s.dialect.Name() {
	case "postgres":
		return "BIGINT"
	case "mysql":
		return "UNSIGNED"
	default:
		return "INTEGER"
	}
}

// pendingRewardCreditTotals returns every credential's pending credit total:
// the rows pendingRewardCreditSubquery sums, read in one pass and totalled in
// Go. The subquery is right for a lookup of a few credentials, but a read of
// every delegator pays it once per row.
//
// The key is the credential tag byte followed by the staking key. A credential
// absent from the map has no pending credit, which is the subquery's
// COALESCE(..., 0).
func (s *Store) pendingRewardCreditTotals(
	ctx context.Context,
	db queryer,
) (map[string]uint64, error) {
	rows, err := db.QueryContext(ctx, s.pendingRewardCreditRowsSQL())
	if err != nil {
		return nil, fmt.Errorf("get pending reward credit totals: %w", err)
	}
	defer rows.Close()
	ret := make(map[string]uint64)
	for rows.Next() {
		var tag uint8
		var key []byte
		var raw string
		if err := rows.Scan(&tag, &key, &raw); err != nil {
			return nil, err
		}
		amount, err := parseUint64("pending reward credit", raw)
		if err != nil {
			return nil, err
		}
		mapKey := pendingRewardCreditKey(tag, key)
		total := ret[mapKey] + amount
		if total < amount {
			return nil, errors.New("pending reward credit total overflows")
		}
		ret[mapKey] = total
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get pending reward credit totals: %w", err)
	}
	return ret, nil
}

// pendingRewardCreditRowsSQL selects the unfolded credits of the credited
// rounds. The flag equalities and the epoch IN list are the four columns of
// idx_reward_account_output_pending_round, so only the credited rounds'
// unfolded rows are visited, in natural-key order, and no credential-keyed index
// is involved. Totalling in Go avoids a sort for GROUP BY. With current
// planner statistics SQLite judges the low-cardinality flag columns useless
// and scans the table, so SQLite is told to use the index.
func (s *Store) pendingRewardCreditRowsSQL() string {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += " INDEXED BY idx_reward_account_output_pending_round"
	}
	return `
SELECT credential_tag, staking_key, amount
FROM ` + table + `
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE
  AND epoch IN (SELECT snapshot_epoch FROM reward_credit_round)`
}

func pendingRewardCreditKey(tag uint8, stakingKey []byte) string {
	return string([]byte{tag}) + string(stakingKey)
}

// pendingRewardCreditSubquery is a scalar subquery totalling the pending
// rounds' spendable, unguarded outputs for the credential named by tagCol and
// keyCol. It is driven from the credited rounds, each probing
// idx_reward_account_output_credential_unfolded on (credential, epoch), so its
// cost does not grow with the credential's reward history and its bind count
// is independent of how many rounds remain unfolded.
func (s *Store) pendingRewardCreditSubquery(
	tagCol, keyCol string,
) string {
	return `(SELECT COALESCE(SUM(CAST(prc.amount AS ` + s.pendingCreditCastType() +
		`)), 0) FROM reward_credit_round rcr JOIN reward_account_output prc` +
		` ON prc.epoch = rcr.snapshot_epoch WHERE prc.credential_tag = ` +
		tagCol + ` AND prc.staking_key = ` + keyCol +
		` AND prc.spendable AND NOT prc.guarded AND NOT prc.folded)`
}

func scanRewardAccountOutputRows(
	rows *sql.Rows,
) ([]*models.RewardAccountOutput, error) {
	defer rows.Close()
	var ret []*models.RewardAccountOutput
	for rows.Next() {
		output, err := scanRewardAccountOutputRow(rows)
		if err != nil {
			return nil, err
		}
		ret = append(ret, output)
	}
	return ret, rows.Err()
}

func scanRewardAccountOutputRow(
	rows *sql.Rows,
) (*models.RewardAccountOutput, error) {
	var output models.RewardAccountOutput
	var epoch, tag, captured, boundary int64
	var amount string
	if err := rows.Scan(
		&output.StakingKey, &output.PoolKeyHash, &output.RewardType,
		&epoch, &tag, &amount, &output.Spendable, &output.Guarded,
		&captured, &boundary,
	); err != nil {
		return nil, err
	}
	value, err := parseUint64("reward account amount", amount)
	if err != nil {
		return nil, err
	}
	output.Epoch = uint64(epoch)           //nolint:gosec
	output.CredentialTag = uint8(tag)      //nolint:gosec
	output.CapturedSlot = uint64(captured) //nolint:gosec
	output.BoundarySlot = uint64(boundary) //nolint:gosec
	output.Amount = types.Uint64(value)
	return &output, nil
}

const rewardAccountOutputColumns = `staking_key, pool_key_hash, reward_type,
    epoch, credential_tag, amount, spendable, guarded, captured_slot,
    boundary_slot`

func (s *Store) GetRewardAccountOutputsForCredential(
	epochs []uint64,
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	return s.rewardAccountOutputsForCredential(
		epochs, credentialTag, stakingKey, txn, true,
	)
}

func (s *Store) GetRewardAccountOutputsForEligibility(
	epochs []uint64,
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	return s.rewardAccountOutputsForCredential(
		epochs, credentialTag, stakingKey, txn, false,
	)
}

func (s *Store) rewardAccountOutputsForCredential(
	epochs []uint64,
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
	spendableOnly bool,
) ([]*models.RewardAccountOutput, error) {
	if len(epochs) == 0 || len(stakingKey) == 0 {
		return nil, nil
	}
	outputPredicate := "NOT folded"
	if spendableOnly {
		outputPredicate = credentialUnfoldedRewardCreditPredicate
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	args := []any{credentialTag, stakingKey}
	for _, epoch := range epochs {
		args = append(args, epoch)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT `+rewardAccountOutputColumns+`
FROM reward_account_output
WHERE credential_tag = ? AND staking_key = ?
  AND epoch IN (`+bindPlaceholders(len(epochs))+`)
  AND `+outputPredicate+`
ORDER BY epoch, pool_key_hash, reward_type`), args...)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward account outputs for credential: %w", err,
		)
	}
	return scanRewardAccountOutputRows(rows)
}

func (s *Store) GetPendingRewardAccountOutputsForCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	if len(stakingKey) == 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT `+rewardAccountOutputColumns+`
FROM reward_account_output rao
WHERE rao.credential_tag = ? AND rao.staking_key = ?
  AND rao.spendable AND NOT rao.guarded AND NOT rao.folded
  AND rao.epoch IN (SELECT snapshot_epoch FROM reward_credit_round)
ORDER BY rao.epoch, rao.pool_key_hash, rao.reward_type`),
		credentialTag, stakingKey,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get pending reward account outputs for credential: %w",
			err,
		)
	}
	return scanRewardAccountOutputRows(rows)
}

// IterateUnfoldedRewardAccountOutputs calls fn with every spendable,
// unguarded output not yet folded, of any epoch, in natural-key order.
func (s *Store) IterateUnfoldedRewardAccountOutputs(
	txn types.Txn,
	fn func(*models.RewardAccountOutput) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT `+rewardAccountOutputColumns+`
FROM reward_account_output
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE
ORDER BY epoch, pool_key_hash, credential_tag, staking_key, reward_type`)
	if err != nil {
		return fmt.Errorf("iterate unfolded reward account outputs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		output, err := scanRewardAccountOutputRow(rows)
		if err != nil {
			return err
		}
		if err := fn(output); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Store) GetRewardAccountOutputsInPoolKeyHashRange(
	epoch uint64,
	lo, hi []byte,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT `+rewardAccountOutputColumns+`
FROM reward_account_output
WHERE epoch = ? AND pool_key_hash >= ? AND pool_key_hash <= ?
ORDER BY pool_key_hash, credential_tag, staking_key, reward_type`),
		epoch, lo, hi,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward account outputs in pool range: %w", err,
		)
	}
	return scanRewardAccountOutputRows(rows)
}

// GetRewardAccountOutputsAfter returns up to limit of the epoch's reward
// account outputs that follow after in pool key hash, credential tag, staking
// key and reward type order; a nil after starts at the first. The order is
// that of the primary key, so each page seeks it from after instead of sorting
// the rest of the epoch.
func (s *Store) GetRewardAccountOutputsAfter(
	epoch uint64,
	after *models.RewardAccountOutput,
	limit int,
	txn types.Txn,
) ([]*models.RewardAccountOutput, error) {
	if limit <= 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += rewardOutputByPrimaryKey
	}
	query := `
SELECT ` + rewardAccountOutputColumns + `
FROM ` + table + `
WHERE epoch = ?`
	args := []any{sqlEpoch}
	if after != nil {
		query += ` AND (pool_key_hash, credential_tag, staking_key,
    reward_type) > (?, ?, ?, ?)`
		args = append(
			args, after.PoolKeyHash, after.CredentialTag, after.StakingKey,
			after.RewardType,
		)
	}
	query += `
ORDER BY pool_key_hash, credential_tag, staking_key, reward_type
LIMIT ?`
	args = append(args, limit)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf(
			"get reward account outputs after position: %w", err,
		)
	}
	return scanRewardAccountOutputRows(rows)
}

// pendingDRepCreditsFor totals the credited rounds' spendable, unguarded,
// unfolded outputs by the DRep the credited account's active delegation
// counts toward, for accounts whose filterCol (drep or drep_type) is one of
// values and that the CIP-0163 gate expiryEpoch (zero for off) leaves
// counted. It reads the maintained per-round totals, less the
// drep_expiring_pending_credit rows of the accounts expired at expiryEpoch,
// without a lookup per delegator.
func (s *Store) pendingDRepCreditsFor(
	ctx context.Context,
	db queryer,
	expiryEpoch uint64,
	filterCol string,
	values []any,
) (map[string]uint64, map[uint64]uint64, error) {
	hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
	if err != nil {
		return nil, nil, fmt.Errorf(
			"check pending reward credit outputs for DRep power: %w",
			err,
		)
	}
	if !hasPending {
		return map[string]uint64{}, map[uint64]uint64{}, nil
	}
	return s.maintainedPendingDRepCredits(
		ctx,
		db,
		expiryEpoch,
		filterCol,
		values,
	)
}

// maintainedPendingDRepCredits totals the drep_pending_credit rows of the
// credited rounds, less the drep_expiring_pending_credit rows expired at
// expiryEpoch.
func (s *Store) maintainedPendingDRepCredits(
	ctx context.Context,
	db queryer,
	expiryEpoch uint64,
	filterCol string,
	values []any,
) (map[string]uint64, map[uint64]uint64, error) {
	amounts := make(map[drepPowerKey]int64)
	drepBytes := make(map[drepPowerKey][]byte)
	read := func(table, extra string, extraArgs []any, sign int64) error {
		chunkSize := max(1, s.dialect.ParameterLimit()-len(extraArgs))
		for start := 0; start < len(values); start += chunkSize {
			end := min(start+chunkSize, len(values))
			where := "drep_type IN (" + bindPlaceholders(end-start) + ")"
			if filterCol == "drep" {
				where = "drep_type IN (0, 1) AND drep IN (" +
					bindPlaceholders(end-start) + ")"
			}
			args := append(append([]any{}, values[start:end]...), extraArgs...)
			err := func() error {
				rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT drep_type, drep, SUM(amount)
FROM `+table+`
WHERE epoch IN (SELECT snapshot_epoch FROM reward_credit_round)
  AND `+where+extra+`
GROUP BY drep_type, drep`), args...)
				if err != nil {
					return fmt.Errorf(
						"get maintained pending drep credits: %w",
						err,
					)
				}
				defer rows.Close()
				for rows.Next() {
					var drep []byte
					var drepType, amount int64
					if err := rows.Scan(&drepType, &drep, &amount); err != nil {
						return err
					}
					key := drepPowerKey{typ: drepType, drep: string(drep)}
					amounts[key] += sign * amount
					drepBytes[key] = drep
				}
				return rows.Err()
			}()
			if err != nil {
				return err
			}
		}
		return nil
	}
	if err := read("drep_pending_credit", "", nil, 1); err != nil {
		return nil, nil, err
	}
	if expiryEpoch > 1 {
		expiry, err := checkedInt64(expiryEpoch)
		if err != nil {
			return nil, nil, err
		}
		if err := read(
			"drep_expiring_pending_credit", " AND expiration_epoch < ?",
			[]any{expiry}, -1,
		); err != nil {
			return nil, nil, err
		}
	}
	byCredential := make(map[string]uint64)
	byType := make(map[uint64]uint64)
	for key, amount := range amounts {
		if key.typ < 0 || amount < 0 {
			return nil, nil, fmt.Errorf(
				"invalid pending drep credit type %d amount %d",
				key.typ, amount,
			)
		}
		if amount == 0 {
			continue
		}
		if key.typ <= 1 {
			ref := models.NewStakeCredentialRef(
				uint8(key.typ), drepBytes[key], //nolint:gosec // 0 or 1
			).MapKey()
			byCredential[ref] += uint64(amount)
		}
		byType[uint64(key.typ)] += uint64(amount)
	}
	return byCredential, byType, nil
}

type rewardEligibilityRef struct {
	Tag uint8  `json:"tag"`
	Key []byte `json:"key"`
}

func (s *Store) recordRewardEligibilityRecheck(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) error {
	if len(refs) == 0 {
		return nil
	}
	var raw string
	err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`SELECT value FROM sync_state WHERE sync_key = ?`),
		models.RewardEligibilityRecheckKey,
	).Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read reward eligibility recheck: %w", err)
	}
	var current []rewardEligibilityRef
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &current); err != nil {
			return fmt.Errorf("decode reward eligibility recheck: %w", err)
		}
	}
	seen := make(map[string]struct{}, len(current)+len(refs))
	for _, ref := range current {
		mapKey := models.NewStakeCredentialRef(ref.Tag, ref.Key).MapKey()
		seen[mapKey] = struct{}{}
	}
	for _, ref := range refs {
		if _, ok := seen[ref.MapKey()]; ok {
			continue
		}
		seen[ref.MapKey()] = struct{}{}
		current = append(
			current,
			rewardEligibilityRef{Tag: ref.Tag, Key: ref.Key},
		)
	}
	encoded, err := json.Marshal(current)
	if err != nil {
		return err
	}
	return s.upsertSyncState(ctx, db, models.RewardEligibilityRecheckKey,
		string(encoded))
}

func (s *Store) upsertSyncState(
	ctx context.Context,
	db queryer,
	key, value string,
) error {
	_, err := db.ExecContext(
		ctx,
		s.dialect.Rebind(`-- name: UpsertSyncState :exec
INSERT INTO sync_state (sync_key, value) VALUES (?, ?)
ON CONFLICT (sync_key) DO UPDATE SET value = excluded.value`),
		key,
		value,
	)
	return err
}

func (s *Store) TakeRewardEligibilityRecheck(
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	raw, err := s.GetSyncState(models.RewardEligibilityRecheckKey, txn)
	if err != nil || raw == "" {
		return nil, err
	}
	var current []rewardEligibilityRef
	if err := json.Unmarshal([]byte(raw), &current); err != nil {
		return nil, fmt.Errorf("decode reward eligibility recheck: %w", err)
	}
	if err := s.DeleteSyncState(
		models.RewardEligibilityRecheckKey, txn,
	); err != nil {
		return nil, err
	}
	refs := make([]models.StakeCredentialRef, 0, len(current))
	for _, ref := range current {
		refs = append(refs, models.NewStakeCredentialRef(ref.Tag, ref.Key))
	}
	return refs, nil
}

// GetStakeCredentialsWithRegistrationEvents returns the credentials with a
// registration or deregistration certificate in the inclusive slot range.
func (s *Store) GetStakeCredentialsWithRegistrationEvents(
	fromSlot, toSlot uint64,
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	tables := append(
		append([]string(nil), accountRegistrationStateTables...),
		accountDeregistrationStateTables...,
	)
	selects := make([]string, 0, len(tables))
	args := make([]any, 0, len(tables)*2)
	for _, table := range tables {
		selects = append(selects, `SELECT credential_tag, staking_key FROM `+
			table+` WHERE added_slot >= ? AND added_slot <= ?`)
		args = append(args, fromSlot, toSlot)
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		strings.Join(selects, " UNION ")), args...)
	if err != nil {
		return nil, fmt.Errorf("get registration events in slot range: %w", err)
	}
	defer rows.Close()
	var refs []models.StakeCredentialRef
	for rows.Next() {
		var tag uint8
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		refs = append(refs, models.NewStakeCredentialRef(tag, key))
	}
	return refs, rows.Err()
}

// RewardCreditsAlreadyApplied reports, for each credit, whether
// AddAccountRewardByCredential has already journaled it.
func (s *Store) RewardCreditsAlreadyApplied(
	credits []models.AccountRewardCredit,
	txn types.Txn,
) ([]bool, error) {
	ret := make([]bool, len(credits))
	if len(credits) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	applied, err := s.appliedRewardCreditKeys(ctx, db, credits)
	if err != nil {
		return nil, fmt.Errorf("check reward credits applied: %w", err)
	}
	for i, credit := range credits {
		hash := credit.SourceHash
		if hash == nil {
			hash = []byte{}
		}
		_, ret[i] = applied[rewardCreditJournalKey{
			sourceHash:    string(hash),
			credentialTag: credit.CredentialTag,
			stakingKey:    string(credit.StakingKey),
			slot:          credit.Slot,
		}]
	}
	return ret, nil
}
