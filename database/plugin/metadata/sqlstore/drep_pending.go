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
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
)

// drep_pending_credit holds, per (reward round epoch, drep_type, drep), the
// sum of the spendable, unguarded, unfolded reward outputs of that epoch whose
// credential is an active account delegating to the DRep. A read of DRep power
// adds the rows of the credited rounds, so a round's credits reach their DRep
// without a lookup per delegator. A writer of account or reward_account_output
// keeps it equal through trackDRepPower, which compares each touched
// credential's pending amounts before and after; a sweep over outputs with no
// bounded credential set rebuilds the epochs it touched.
//
// drep_expiring_pending_credit splits the part of each row that comes from
// accounts with a nonzero expiration_epoch by that epoch, and is kept by the
// same writers, as drep_expiring_power is for drep_voting_power.

type pendingKey struct {
	epoch int64
	key   drepPowerKey
}

// drepPendingBatch accumulates per-(epoch, DRep) differences.
type drepPendingBatch map[pendingKey]int64

func (b drepPendingBatch) addAll(
	key drepPowerKey,
	byEpoch map[int64]int64,
	sign int64,
) {
	for epoch, amount := range byEpoch {
		if amount == 0 {
			continue
		}
		b[pendingKey{epoch: epoch, key: key}] += sign * amount
	}
}

func (s drepPowerOps) castType() string {
	switch s.dialect.Name() {
	case "postgres":
		return "BIGINT"
	case "mysql":
		return "SIGNED"
	default:
		return "INTEGER"
	}
}

// readPendingByEpoch adds the pending credits of refs, which share one
// credential tag, by round epoch to the accounts of out that contribute.
func (s drepPowerOps) readPendingByEpoch(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	out map[string]accountPower,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, s.credentialChunk(),
	)
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(
		`SELECT credential_tag, staking_key, epoch,
       SUM(CAST(amount AS `+s.castType()+`))
FROM reward_account_output
WHERE `+predicate+` AND `+credentialUnfoldedRewardCreditPredicate+`
GROUP BY credential_tag, staking_key, epoch`), args...)
	if err != nil {
		if missingTable(err) {
			return nil
		}
		return fmt.Errorf("read pending credits for drep power: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var tag, epoch, amount int64
		var stakeKey []byte
		if err := rows.Scan(&tag, &stakeKey, &epoch, &amount); err != nil {
			return err
		}
		k := models.NewStakeCredentialRef(uint8(tag), stakeKey).MapKey() //nolint:gosec // stored from uint8
		power, ok := out[k]
		if !ok {
			continue
		}
		if power.pending == nil {
			power.pending = map[int64]int64{}
		}
		power.pending[epoch] = amount
		out[k] = power
	}
	return rows.Err()
}

// flushDRepPending adds the batch's differences to drep_pending_credit in
// multi-row upserts and drops the rows that net to zero.
func (s drepPowerOps) flushDRepPending(
	ctx context.Context,
	db queryer,
	batch drepPendingBatch,
) error {
	totals := drepPendingBatch{}
	expiring := drepPendingBatch{}
	for key, delta := range batch {
		totals[pendingKey{epoch: key.epoch, key: key.key.powerRow()}] += delta
		if key.key.exp > 0 {
			expiring[key] += delta
		}
	}
	if err := s.flushDRepPendingTotals(ctx, db, totals); err != nil {
		return err
	}
	return s.flushDRepExpiringPending(ctx, db, expiring)
}

func (s drepPowerOps) flushDRepPendingTotals(
	ctx context.Context,
	db queryer,
	batch drepPendingBatch,
) error {
	keys := make([]pendingKey, 0, len(batch))
	epochs := map[int64]struct{}{}
	for key, delta := range batch {
		if delta == 0 {
			continue
		}
		keys = append(keys, key)
		epochs[key.epoch] = struct{}{}
	}
	if len(keys) == 0 {
		return nil
	}
	const columns = 4
	rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
	for start := 0; start < len(keys); start += rowsPerStatement {
		end := min(start+rowsPerStatement, len(keys))
		var sb strings.Builder
		sb.WriteString("INSERT INTO drep_pending_credit (epoch, drep_type, drep, amount) VALUES ")
		args := make([]any, 0, (end-start)*columns)
		for i, key := range keys[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?, ?, ?)")
			args = append(args, key.epoch, key.key.typ, []byte(key.key.drep), batch[key])
		}
		if s.dialect.Name() == "mysql" {
			sb.WriteString(" AS n ON DUPLICATE KEY UPDATE " +
				"amount = drep_pending_credit.amount + n.amount")
		} else {
			sb.WriteString(" ON CONFLICT (epoch, drep_type, drep) DO UPDATE SET " +
				"amount = drep_pending_credit.amount + excluded.amount")
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(sb.String()), args...); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("update drep pending credit: %w", err)
		}
	}
	return s.deleteZeroPending(ctx, db, "drep_pending_credit", epochs)
}

// flushDRepExpiringPending adds the batch's differences to
// drep_expiring_pending_credit and drops the rows that net to zero.
func (s drepPowerOps) flushDRepExpiringPending(
	ctx context.Context,
	db queryer,
	batch drepPendingBatch,
) error {
	keys := make([]pendingKey, 0, len(batch))
	epochs := map[int64]struct{}{}
	for key, delta := range batch {
		if delta == 0 {
			continue
		}
		keys = append(keys, key)
		epochs[key.epoch] = struct{}{}
	}
	if len(keys) == 0 {
		return nil
	}
	const columns = 5
	rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
	for start := 0; start < len(keys); start += rowsPerStatement {
		end := min(start+rowsPerStatement, len(keys))
		var sb strings.Builder
		sb.WriteString("INSERT INTO drep_expiring_pending_credit " +
			"(epoch, drep_type, drep, expiration_epoch, amount) VALUES ")
		args := make([]any, 0, (end-start)*columns)
		for i, key := range keys[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?, ?, ?, ?)")
			args = append(args, key.epoch, key.key.typ, []byte(key.key.drep),
				key.key.exp, batch[key])
		}
		if s.dialect.Name() == "mysql" {
			sb.WriteString(" AS n ON DUPLICATE KEY UPDATE " +
				"amount = drep_expiring_pending_credit.amount + n.amount")
		} else {
			sb.WriteString(" ON CONFLICT (epoch, drep_type, drep, expiration_epoch) DO UPDATE SET " +
				"amount = drep_expiring_pending_credit.amount + excluded.amount")
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(sb.String()), args...); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("update drep expiring pending credit: %w", err)
		}
	}
	return s.deleteZeroPending(ctx, db, "drep_expiring_pending_credit", epochs)
}

func (s drepPowerOps) deleteZeroPending(
	ctx context.Context,
	db queryer,
	table string,
	epochs map[int64]struct{},
) error {
	if len(epochs) == 0 {
		return nil
	}
	list := make([]int64, 0, len(epochs))
	for e := range epochs {
		list = append(list, e)
	}
	slices.Sort(list)
	for start := 0; start < len(list); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(list))
		args := make([]any, 0, end-start)
		for _, e := range list[start:end] {
			args = append(args, e)
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(
			"DELETE FROM "+table+" WHERE amount = 0 AND epoch IN ("+
				bindPlaceholders(len(args))+")"), args...); err != nil {
			return fmt.Errorf("delete empty drep pending credit: %w", err)
		}
	}
	return nil
}

// rebuildDRepPendingEpochs recomputes the rows of the given epochs from
// reward_account_output and account, for writers that change the outputs of
// whole epochs.
func (s drepPowerOps) rebuildDRepPendingEpochs(
	ctx context.Context,
	db queryer,
	epochs []int64,
) error {
	if len(epochs) == 0 {
		return nil
	}
	slices.Sort(epochs)
	epochs = slices.Compact(epochs)
	chunk := max(1, s.dialect.ParameterLimit())
	for start := 0; start < len(epochs); start += chunk {
		part := epochs[start:min(start+chunk, len(epochs))]
		args := make([]any, len(part))
		for i, e := range part {
			args[i] = e
		}
		statements := append(
			migrations.DRepPendingCreditRebuildSQL(s.dialect.Name(), len(part)),
			migrations.DRepExpiringPendingRebuildSQL(s.dialect.Name(), len(part))...,
		)
		for _, statement := range statements {
			if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement), args...); err != nil {
				if missingTable(err) {
					return nil
				}
				return fmt.Errorf("rebuild drep pending credit: %w", err)
			}
		}
	}
	return nil
}

// rewardOutputEpochs lists the distinct epochs of the reward outputs of table
// (the table name, with any index hint) matching where, read before a sweep deletes or changes them.
func (s drepPowerOps) rewardOutputEpochs(
	ctx context.Context,
	db queryer,
	table, where string,
	args ...any,
) ([]int64, error) {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT DISTINCT epoch FROM "+table+" WHERE "+where,
	), args...)
	if err != nil {
		return nil, fmt.Errorf("list reward output epochs: %w", err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var e int64
		if err := rows.Scan(&e); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// rewardOutputEpochsAfterSlot lists the distinct epochs of the reward outputs
// captured after slot. SQLite is told to use the captured-slot index: left to
// itself it walks the epoch index for the DISTINCT.
func (s drepPowerOps) rewardOutputEpochsAfterSlot(
	ctx context.Context,
	db queryer,
	slot int64,
) ([]int64, error) {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += " INDEXED BY idx_reward_account_output_captured_slot"
	}
	return s.rewardOutputEpochs(ctx, db, table, "captured_slot > ?", slot)
}

// rebuildDRepPendingAll recomputes every epoch.
func (s drepPowerOps) rebuildDRepPendingAll(ctx context.Context, db queryer) error {
	for _, statement := range migrations.DRepPendingCreditRebuildSQL(s.dialect.Name(), 0) {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement)); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("rebuild drep pending credit: %w", err)
		}
	}
	return s.rebuildDRepExpiringPendingAll(ctx, db)
}

// rebuildDRepExpiringPendingAll recomputes every epoch of
// drep_expiring_pending_credit.
func (s drepPowerOps) rebuildDRepExpiringPendingAll(ctx context.Context, db queryer) error {
	for _, statement := range migrations.DRepExpiringPendingRebuildSQL(s.dialect.Name(), 0) {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement)); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("rebuild drep expiring pending credit: %w", err)
		}
	}
	return nil
}
