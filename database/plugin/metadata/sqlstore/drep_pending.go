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
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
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

// maxUnfoldedCreditEpochs bounds the epoch list a pending-credit read binds.
// Unfolded credits sit in the few rounds compaction keeps unfolded, so a
// longer list means the compaction is behind; the read then names no epoch.
const maxUnfoldedCreditEpochs = 64

// unfoldedCreditEpochs is the distinct epochs that hold an unfolded credit,
// or all when there are more than maxUnfoldedCreditEpochs of them.
type unfoldedCreditEpochs struct {
	list []any
	all  bool
}

// none reports that no epoch holds an unfolded credit.
func (e unfoldedCreditEpochs) none() bool { return !e.all && len(e.list) == 0 }

// readUnfoldedCreditEpochs finds the distinct epochs holding an unfolded
// credit by seeking idx_reward_account_output_pending_round for the next
// epoch above the last, one seek per epoch. The equality form of the flags
// makes them the index prefix; reading the range instead would visit every
// unfolded credit.
func (s drepPowerOps) readUnfoldedCreditEpochs(
	ctx context.Context,
	db queryer,
) (unfoldedCreditEpochs, error) {
	out, err := s.scanUnfoldedCreditEpochs(ctx, db)
	if err != nil && missingTable(err) {
		return out, nil
	}
	return out, err
}

// scanUnfoldedCreditEpochs requires the output table to exist. Only the
// compatibility reader above tolerates its absence, not a credit claim. A
// SQLite write transaction keeps the listing (unfoldedEpochCache), so the
// result can name an epoch whose credits have since been folded.
func (s drepPowerOps) scanUnfoldedCreditEpochs(
	ctx context.Context,
	db queryer,
) (unfoldedCreditEpochs, error) {
	tx, inTx := unwrapQueryer(db).(*sql.Tx)
	if inTx && s.store != nil {
		if listed, ok := s.store.unfoldedEpochs.get(tx); ok {
			return listed, nil
		}
	}
	listed, err := s.probeUnfoldedCreditEpochs(ctx, db)
	if err == nil && inTx && s.store != nil {
		s.store.unfoldedEpochs.put(tx, listed)
	}
	return listed, err
}

// probeUnfoldedCreditEpochs lists the epochs from the table.
func (s drepPowerOps) probeUnfoldedCreditEpochs(
	ctx context.Context,
	db queryer,
) (unfoldedCreditEpochs, error) {
	var out unfoldedCreditEpochs
	query := s.dialect.Rebind(unfoldedEpochProbeSQL)
	after := int64(-1)
	for {
		next, err := s.nextUnfoldedCreditEpoch(ctx, db, query, after)
		if err != nil {
			return out, fmt.Errorf("read unfolded credit epochs: %w", err)
		}
		if !next.Valid {
			return out, nil
		}
		if len(out.list) == maxUnfoldedCreditEpochs {
			return unfoldedCreditEpochs{all: true}, nil
		}
		out.list = append(out.list, next.Int64)
		after = next.Int64
	}
}

// unfoldedEpochProbeSQL is the next epoch above a bound that holds an
// unfolded credit.
const unfoldedEpochProbeSQL = `SELECT MIN(epoch) FROM reward_account_output
WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE AND epoch > ?`

// nextUnfoldedCreditEpoch runs unfoldedEpochProbeSQL through the
// transaction's statement cache, which prepares it once however many epochs
// are probed.
func (s drepPowerOps) nextUnfoldedCreditEpoch(
	ctx context.Context,
	db queryer,
	query string,
	after int64,
) (sql.NullInt64, error) {
	var next sql.NullInt64
	rows, err := s.store.queryBatch(ctx, db, query, after)
	if err != nil {
		return next, err
	}
	defer rows.Close()
	if rows.Next() {
		if err := rows.Scan(&next); err != nil {
			return next, err
		}
	}
	return next, rows.Err()
}

// pendingByEpochQuery sums the unfolded credits of the credentials predicate
// names by round epoch, and returns the query with its arguments. With epochs
// it also names each epoch that holds an unfolded credit, so
// idx_reward_account_output_credential_unfolded is searched on (credential,
// epoch) instead of returning each credential's unfolded credits of every
// epoch to be filtered. The partial index holds only unfolded rows, which is
// all this read wants, and it stays resident while the full credential index
// is deferred, so the read names it.
//
// SQLite searches the index on (credential, epoch) only while its statistics
// count a credential's history as long. Statistics taken early in a sync
// count a few rows a credential, and SQLite then searches on the credential
// alone and filters the epoch per row, which reads hundreds of rows a
// credential by the later epochs. On SQLite the epochs therefore drive an
// outer loop (CROSS JOIN fixes the order), so each search has an epoch to
// match, and the index is named so that a pending-round search, which stale
// statistics also favour, is not chosen in its place.
func (s drepPowerOps) pendingByEpochQuery(
	predicate string,
	predicateArgs []any,
	epochs []any,
) (string, []any) {
	sum := `SELECT credential_tag, staking_key, epoch,
       SUM(CAST(amount AS ` + s.castType() + `))`
	group := `
GROUP BY credential_tag, staking_key, epoch`
	if len(epochs) > 0 && s.dialect.Name() == "sqlite" {
		args := make([]any, 0, len(epochs)+len(predicateArgs))
		args = append(args, epochs...)
		args = append(args, predicateArgs...)
		return `WITH unfolded_round(round_epoch) AS (VALUES ` +
			strings.TrimSuffix(strings.Repeat("(?),", len(epochs)), ",") + `)
` + sum + `
FROM unfolded_round CROSS JOIN reward_account_output
    INDEXED BY idx_reward_account_output_credential_unfolded
WHERE ` + predicate + ` AND ` + credentialUnfoldedRewardCreditPredicate + `
  AND epoch = round_epoch` + group, args
	}
	query := sum + `
FROM reward_account_output
WHERE ` + predicate + ` AND ` + credentialUnfoldedRewardCreditPredicate
	args := predicateArgs
	if len(epochs) > 0 {
		query += ` AND epoch IN (` + bindPlaceholders(len(epochs)) + `)`
		args = append(args, epochs...)
	}
	return query + group, args
}

// readPendingByEpoch adds the pending credits of refs, which share one
// credential tag, by round epoch to the accounts of out that contribute.
func (s drepPowerOps) readPendingByEpoch(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	epochs unfoldedCreditEpochs,
	out map[string]accountPower,
) error {
	if epochs.none() {
		return nil
	}
	predicate, predicateArgs := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, s.credentialChunk(),
	)
	query, args := s.pendingByEpochQuery(predicate, predicateArgs, epochs.list)
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(query), args...)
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
		//nolint:gosec // stored from uint8
		k := models.NewStakeCredentialRef(uint8(tag), stakeKey).
			MapKey()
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
		sb.WriteString(
			"INSERT INTO drep_pending_credit (epoch, drep_type, drep, amount) VALUES ",
		)
		args := make([]any, 0, (end-start)*columns)
		for i, key := range keys[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?, ?, ?)")
			args = append(
				args,
				key.epoch,
				key.key.typ,
				[]byte(key.key.drep),
				batch[key],
			)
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
			migrations.DRepExpiringPendingRebuildSQL(
				s.dialect.Name(),
				len(part),
			)...,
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
// captured after slot.
func (s drepPowerOps) rewardOutputEpochsAfterSlot(
	ctx context.Context,
	db queryer,
	slot int64,
) ([]int64, error) {
	table := "reward_account_output"
	if s.dialect.Name() == "sqlite" {
		table += rewardOutputByPrimaryKey
	}
	return s.rewardOutputEpochs(ctx, db, table, rewardOutputsAfterSlot, slot, slot)
}

// rebuildDRepPendingAll recomputes every epoch.
func (s drepPowerOps) rebuildDRepPendingAll(
	ctx context.Context,
	db queryer,
) error {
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
func (s drepPowerOps) rebuildDRepExpiringPendingAll(
	ctx context.Context,
	db queryer,
) error {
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

// delegatedPendingRefs returns the DRep key of every ref, which the
// credentials a trackDRepPower bracket covers are left out of, that
// contributes to a DRep, and those refs in order.
func (s drepPowerOps) delegatedPendingRefs(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	readKeys func(
		context.Context, queryer, []models.StakeCredentialRef,
		map[string]drepPowerKey,
	) error,
) (map[string]drepPowerKey, []models.StakeCredentialRef, error) {
	covered, _ := ctx.Value(trackedDRepPowerKey{}).(map[string]struct{})
	uncovered := make([]models.StakeCredentialRef, 0, len(refs))
	for _, ref := range uniqueRefs(refs) {
		if _, ok := covered[ref.MapKey()]; !ok {
			uncovered = append(uncovered, ref)
		}
	}
	keys := map[string]drepPowerKey{}
	var delegated []models.StakeCredentialRef
	for _, part := range chunkByTag(uncovered, s.credentialChunk()) {
		if err := readKeys(ctx, db, part, keys); err != nil {
			return nil, nil, err
		}
	}
	for _, ref := range uncovered {
		if _, ok := keys[ref.MapKey()]; ok {
			delegated = append(delegated, ref)
		}
	}
	return keys, delegated, nil
}

// trackDRepPendingSave runs fn, which upserts params and writes nothing else,
// and applies to drep_pending_credit the change those rows make. params must
// name each output key once. Such a write leaves each account's DRep, power
// and pool split as they were, and only the rows of the params' own keys
// change, so the change to a (credential, epoch) pending sum is the counted
// amounts of the params less those of the rows they replace, and the pending
// credits need not be read. Every counted row is in an unfolded epoch by
// definition, so the change needs no list of those epochs either. Nothing is
// read beyond the DRep keys when no account contributes to a DRep.
func (s drepPowerOps) trackDRepPendingSave(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardAccountOutputParams,
	fn func(context.Context) error,
) error {
	refs := make([]models.StakeCredentialRef, len(params))
	for i, p := range params {
		refs[i] = rewardOutputCredential(p)
	}
	keys, delegated, err := s.delegatedPendingRefs(
		ctx, db, refs, s.readDRepKeyChunk,
	)
	if err != nil {
		return err
	}
	if len(delegated) == 0 {
		return fn(ctx)
	}
	var saved []sqlitequery.SaveRewardAccountOutputParams
	for i, p := range params {
		if _, ok := keys[refs[i].MapKey()]; ok {
			saved = append(saved, p)
		}
	}
	replaced, err := s.readReplacedRewardOutputs(ctx, db, saved)
	if err != nil {
		return err
	}
	if err := fn(ctx); err != nil {
		return err
	}
	pending := drepPendingBatch{}
	for _, p := range saved {
		old, exists := replaced[rewardAccountOutputKeyOf(p)]
		// The upsert keeps a replaced row's folded flag, and a folded row
		// is pending neither before nor after it.
		if old.folded {
			continue
		}
		var change int64
		if p.Spendable && !p.Guarded {
			value, err := parseUint64("reward account amount", p.Amount)
			if err != nil {
				return err
			}
			if change, err = checkedInt64(value); err != nil {
				return fmt.Errorf("saved reward credit amount: %w", err)
			}
		}
		if exists && old.spendable && !old.guarded {
			change -= old.amount
		}
		if change == 0 {
			continue
		}
		key := pendingKey{
			epoch: p.Epoch,
			key:   keys[rewardOutputCredential(p).MapKey()],
		}
		sum, err := addInt64(pending[key], change)
		if err != nil {
			return fmt.Errorf("saved reward credit pending change: %w", err)
		}
		pending[key] = sum
	}
	return s.flushDRepPending(ctx, db, pending)
}

// addInt64 returns a+b, or an error when the sum does not fit in int64.
func addInt64(a, b int64) (int64, error) {
	sum := a + b
	if (b > 0 && sum < a) || (b < 0 && sum > a) {
		return 0, errors.New("integer overflow")
	}
	return sum, nil
}

func rewardOutputCredential(
	p sqlitequery.SaveRewardAccountOutputParams,
) models.StakeCredentialRef {
	//nolint:gosec // stored from uint8
	return models.NewStakeCredentialRef(uint8(p.CredentialTag), p.StakingKey)
}

// replacedRewardOutput is the part of a stored reward output that decides what
// it contributes to the pending credits.
type replacedRewardOutput struct {
	amount    int64
	spendable bool
	guarded   bool
	folded    bool
}

// readReplacedRewardOutputs returns the stored outputs that have the keys of
// params, which an upsert of params replaces. Each is found by its primary
// key, which a deferred-index cycle leaves in place.
func (s drepPowerOps) readReplacedRewardOutputs(
	ctx context.Context,
	db queryer,
	params []sqlitequery.SaveRewardAccountOutputParams,
) (map[rewardAccountOutputKey]replacedRewardOutput, error) {
	out := map[rewardAccountOutputKey]replacedRewardOutput{}
	limit := max(1, min(500, s.dialect.ParameterLimit()/rewardOutputKeyColumns))
	for start := 0; start < len(params); start += limit {
		part := params[start:min(start+limit, len(params))]
		// A power-of-two row count keeps the number of distinct statements
		// small; the last key is repeated to fill it.
		size := min(1<<bits.Len(uint(len(part)-1)), limit)
		args := make([]any, 0, size*rewardOutputKeyColumns)
		for i := range size {
			p := part[min(i, len(part)-1)]
			args = append(args, p.Epoch, p.PoolKeyHash, p.CredentialTag,
				p.StakingKey, p.RewardType)
		}
		if err := s.scanReplacedRewardOutputs(
			ctx, db, s.replacedRewardOutputsQuery(size), args, out,
		); err != nil {
			return nil, fmt.Errorf("read replaced reward outputs: %w", err)
		}
	}
	return out, nil
}

// replacedRewardOutputsQuery selects the outputs named by size keys, under one
// statement name for every size and dialect. SQLite and PostgreSQL join the
// keys as a table, so that each is one primary key search: SQLite takes a
// row-value list no other way (CROSS JOIN fixes the key list as the outer
// loop), and PostgreSQL plans a list of hundreds of rows an order of magnitude
// slower than the join. PostgreSQL types the table's columns by its first row,
// which is therefore cast. Only a counted row's amount is cast, as the pending
// credit sums do: PostgreSQL fails a cast beyond BIGINT.
func (s drepPowerOps) replacedRewardOutputsQuery(size int) string {
	const (
		name = "-- name: GetReplacedRewardAccountOutputs :many\n"
		row  = "(?, ?, ?, ?, ?)"
	)
	rest := strings.Repeat(","+row, size-1)
	columns := `SELECT o.epoch, o.pool_key_hash, o.credential_tag, o.staking_key,
       o.reward_type, CASE WHEN ` + credentialUnfoldedRewardCreditPredicate +
		` THEN CAST(o.amount AS ` + s.castType() + `) ELSE 0 END,
       o.spendable, o.guarded, o.folded
`
	first := row
	switch s.dialect.Name() {
	case "mysql":
		return name + columns + `FROM reward_account_output AS o
WHERE (o.epoch, o.pool_key_hash, o.credential_tag, o.staking_key, o.reward_type)
IN (` + row + rest + `)`
	case "postgres":
		first = "(?::bigint, ?::bytea, ?::bigint, ?::bytea, ?::text)"
	}
	return name + `WITH saved_output(epoch, pool_key_hash, credential_tag, staking_key, reward_type)
AS (VALUES ` + first + rest + `)
` + columns + `FROM saved_output AS k CROSS JOIN reward_account_output AS o
WHERE o.epoch = k.epoch AND o.pool_key_hash = k.pool_key_hash
  AND o.credential_tag = k.credential_tag AND o.staking_key = k.staking_key
  AND o.reward_type = k.reward_type`
}

func (s drepPowerOps) scanReplacedRewardOutputs(
	ctx context.Context,
	db queryer,
	query string,
	args []any,
	out map[rewardAccountOutputKey]replacedRewardOutput,
) error {
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			key      rewardAccountOutputKey
			poolHash []byte
			stakeKey []byte
			row      replacedRewardOutput
		)
		if err := rows.Scan(
			&key.epoch, &poolHash, &key.credentialTag, &stakeKey,
			&key.rewardType, &row.amount,
			&row.spendable, &row.guarded, &row.folded,
		); err != nil {
			return err
		}
		key.poolKeyHash, key.stakingKey = string(poolHash), string(stakeKey)
		out[key] = row
	}
	return rows.Err()
}

// trackDRepPendingClaim runs fn, which marks exactly the claimed rows folded
// and writes nothing else. Those rows are the unfolded credits of their
// credentials that the claim selected, so each (credential, epoch) pending sum
// falls by the sum of its claimed amounts and the pending credits need not be
// read before and after.
func (s drepPowerOps) trackDRepPendingClaim(
	ctx context.Context,
	db queryer,
	claimed []*models.RewardAccountOutput,
	refs []models.StakeCredentialRef,
	readKeys func(
		context.Context, queryer, []models.StakeCredentialRef,
		map[string]drepPowerKey,
	) error,
	fn func(context.Context) error,
) error {
	keys, delegated, err := s.delegatedPendingRefs(ctx, db, refs, readKeys)
	if err != nil {
		return err
	}
	if len(delegated) == 0 {
		return fn(ctx)
	}
	if err := fn(ctx); err != nil {
		return err
	}
	isDelegated := make(map[string]struct{}, len(delegated))
	for _, ref := range delegated {
		isDelegated[ref.MapKey()] = struct{}{}
	}
	pending := drepPendingBatch{}
	for _, output := range claimed {
		k := models.NewStakeCredentialRef(
			output.CredentialTag, output.StakingKey,
		).MapKey()
		if _, ok := isDelegated[k]; !ok {
			continue
		}
		amount, err := checkedInt64(uint64(output.Amount))
		if err != nil {
			return fmt.Errorf("claimed reward credit amount: %w", err)
		}
		epoch, err := checkedInt64(output.Epoch)
		if err != nil {
			return fmt.Errorf("claimed reward credit epoch: %w", err)
		}
		pending[pendingKey{epoch: epoch, key: keys[k]}] -= amount
	}
	return s.flushDRepPending(ctx, db, pending)
}

// readDRepKeyChunk adds to out the contribution key of each account of refs,
// which share one credential tag, that contributes to a DRep.
func (s drepPowerOps) readDRepKeyChunk(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	out map[string]drepPowerKey,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"credential_tag", "staking_key", refs, s.credentialChunk(),
	)
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(`
SELECT credential_tag, staking_key, drep, drep_type, active, expiration_epoch
FROM account
WHERE `+predicate+` AND active = TRUE AND drep_type IS NOT NULL`), args...,
	)
	if err != nil {
		return fmt.Errorf("read account drep keys: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			tag      int64
			stakeKey []byte
			drep     []byte
			drepType sql.NullInt64
			active   sql.NullBool
			expiry   sql.NullInt64
		)
		if err := rows.Scan(
			&tag, &stakeKey, &drep, &drepType, &active, &expiry,
		); err != nil {
			return fmt.Errorf("read account drep keys: %w", err)
		}
		key, ok := drepPowerKeyOf(active, drepType, drep, expiry)
		if !ok {
			continue
		}
		out[models.NewStakeCredentialRef(uint8(tag), stakeKey).MapKey()] = key //nolint:gosec // stored from uint8
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read account drep keys: %w", err)
	}
	return rows.Close()
}
