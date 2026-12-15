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
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// pool_live_stake holds, per pool, the sums over the reward_live_stake rows
// that delegate to it: utxo_stake, reward_stake, the row count and how many
// rows hold a positive utxo_stake plus reward_stake (funded), plus the pending
// reward credits of those credentials. A row delegates to a pool when
// it is registered and its pool_key_hash is set. Every writer of
// reward_live_stake, of a pending credit, or of the set of credited rounds
// updates it in the same transaction, so at every commit each pool's row
// equals those sums over the committed rows.
//
// pool_expiring_stake holds the same sums, without pending credits, per pool
// and CIP-0163 expiration epoch, over the rows whose account has that nonzero
// expiration_epoch. A stake capture gated at epoch E subtracts the rows with
// an expiration below E. A writer that knows the account's expiration adds
// the row's change under it (addShareChange); trackDRepPower, which brackets
// the writers of account, compares each touched credential's row and
// expiration before and after instead, so a change of expiration or the
// removal of the account moves the row between epochs.

// liveStakeShare is what one reward_live_stake row adds to its pool's
// pool_live_stake row. A nil pool adds nothing.
type liveStakeShare struct {
	pool   []byte
	utxo   uint64
	reward uint64
}

// funded reports whether the row holds a positive stake.
func (l liveStakeShare) funded() bool {
	return l.utxo > 0 || l.reward > 0
}

func newLiveStakeShare(
	registered bool,
	pool []byte,
	utxo, reward uint64,
) liveStakeShare {
	if !registered || len(pool) == 0 {
		return liveStakeShare{}
	}
	return liveStakeShare{pool: pool, utxo: utxo, reward: reward}
}

// poolLiveStakeChange is a signed change to one pool_live_stake row.
type poolLiveStakeChange struct {
	utxo, reward, pending, delegators, funded int64
}

func (c poolLiveStakeChange) zero() bool {
	return c == poolLiveStakeChange{}
}

// poolLiveStakeDeltas accumulates the changes one write makes, per pool, in
// first-touch order so the upserts run in a deterministic order, and per pool
// and expiration epoch for pool_expiring_stake.
type poolLiveStakeDeltas struct {
	order    []string
	byPool   map[string]poolLiveStakeChange
	expOrder []poolExpiringKey
	expiring map[poolExpiringKey]poolLiveStakeChange
}

// poolExpiringKey is a pool_expiring_stake row key.
type poolExpiringKey struct {
	pool string
	exp  int64
}

// addExpiring records a change to the pool_expiring_stake row of pool and
// exp. Pending credits are not part of that table.
func (d *poolLiveStakeDeltas) addExpiring(
	pool []byte,
	exp int64,
	c poolLiveStakeChange,
) error {
	c.pending = 0
	if len(pool) == 0 || exp <= 0 || c.zero() {
		return nil
	}
	if d.expiring == nil {
		d.expiring = make(map[poolExpiringKey]poolLiveStakeChange)
	}
	key := poolExpiringKey{pool: string(pool), exp: exp}
	cur, ok := d.expiring[key]
	if !ok {
		d.expOrder = append(d.expOrder, key)
	}
	var err error
	if cur.utxo, err = addSignedStake(cur.utxo, c.utxo); err != nil {
		return err
	}
	if cur.reward, err = addSignedStake(cur.reward, c.reward); err != nil {
		return err
	}
	if cur.delegators, err = addSignedStake(cur.delegators, c.delegators); err != nil {
		return err
	}
	if cur.funded, err = addSignedStake(cur.funded, c.funded); err != nil {
		return err
	}
	d.expiring[key] = cur
	return nil
}

func (d *poolLiveStakeDeltas) add(pool []byte, c poolLiveStakeChange) error {
	if len(pool) == 0 || c.zero() {
		return nil
	}
	if d.byPool == nil {
		d.byPool = make(map[string]poolLiveStakeChange)
	}
	key := string(pool)
	cur, ok := d.byPool[key]
	if !ok {
		d.order = append(d.order, key)
	}
	var err error
	if cur.utxo, err = addSignedStake(cur.utxo, c.utxo); err != nil {
		return err
	}
	if cur.reward, err = addSignedStake(cur.reward, c.reward); err != nil {
		return err
	}
	if cur.pending, err = addSignedStake(cur.pending, c.pending); err != nil {
		return err
	}
	if cur.delegators, err = addSignedStake(
		cur.delegators, c.delegators,
	); err != nil {
		return err
	}
	if cur.funded, err = addSignedStake(cur.funded, c.funded); err != nil {
		return err
	}
	d.byPool[key] = cur
	return nil
}

// subtract adds the negation of every change in other.
func (d *poolLiveStakeDeltas) subtract(other *poolLiveStakeDeltas) error {
	for _, key := range other.expOrder {
		c := other.expiring[key]
		if err := d.addExpiring([]byte(key.pool), key.exp, poolLiveStakeChange{
			utxo: -c.utxo, reward: -c.reward,
			delegators: -c.delegators, funded: -c.funded,
		}); err != nil {
			return err
		}
	}
	for _, key := range other.order {
		c := other.byPool[key]
		if err := d.add([]byte(key), poolLiveStakeChange{
			utxo:       -c.utxo,
			reward:     -c.reward,
			pending:    -c.pending,
			delegators: -c.delegators,
			funded:     -c.funded,
		}); err != nil {
			return err
		}
	}
	return nil
}

func addSignedStake(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, errors.New("pool live stake change overflows")
	}
	return a + b, nil
}

// stakeInt64 converts a lovelace amount. Every amount is bounded by the ada
// supply, far inside int64; a larger one is corrupt.
func stakeInt64(value uint64) (int64, error) {
	if value > math.MaxInt64 {
		return 0, fmt.Errorf("pool live stake amount %d out of range", value)
	}
	return int64(value), nil
}

func stakeDifference(next, old uint64) (int64, error) {
	n, err := stakeInt64(next)
	if err != nil {
		return 0, err
	}
	o, err := stakeInt64(old)
	if err != nil {
		return 0, err
	}
	return n - o, nil
}

// addShareChange records the change one credential's reward_live_stake row
// makes to the per-pool sums when it goes from old to next, and marks the
// credential dirty for the epoch-boundary stake capture. A credential that
// leaves or joins a pool takes its pending reward credits with it. exp is the
// credential's account expiration_epoch, unchanged by the write; inside
// trackDRepPower the bracket accounts for pool_expiring_stake instead.
func (s *Store) addShareChange(
	ctx context.Context,
	db queryer,
	ref models.StakeCredentialRef,
	old, next liveStakeShare,
	exp int64,
	deltas *poolLiveStakeDeltas,
) error {
	if !untrackedDRepPower(ctx) {
		exp = 0
	}
	if old.pool == nil && next.pool == nil {
		return nil
	}
	if bytes.Equal(old.pool, next.pool) && old.utxo == next.utxo &&
		old.reward == next.reward {
		return nil
	}
	if err := s.drepPower().markStakeDirty(ctx, db, ref); err != nil {
		return err
	}
	if old.pool != nil && next.pool != nil && bytes.Equal(old.pool, next.pool) {
		utxo, err := stakeDifference(next.utxo, old.utxo)
		if err != nil {
			return err
		}
		reward, err := stakeDifference(next.reward, old.reward)
		if err != nil {
			return err
		}
		change := poolLiveStakeChange{
			utxo: utxo, reward: reward,
			funded: fundedDifference(old, next),
		}
		if err := deltas.addExpiring(next.pool, exp, change); err != nil {
			return err
		}
		return deltas.add(next.pool, change)
	}
	pending, err := s.credentialPendingReward(ctx, db, ref)
	if err != nil {
		return err
	}
	for _, side := range []struct {
		share liveStakeShare
		sign  int64
	}{{old, -1}, {next, 1}} {
		if side.share.pool == nil {
			continue
		}
		utxo, err := stakeInt64(side.share.utxo)
		if err != nil {
			return err
		}
		reward, err := stakeInt64(side.share.reward)
		if err != nil {
			return err
		}
		change := poolLiveStakeChange{
			utxo:       side.sign * utxo,
			reward:     side.sign * reward,
			pending:    side.sign * pending,
			delegators: side.sign,
			funded:     side.sign * fundedDifference(liveStakeShare{}, side.share),
		}
		if err := deltas.addExpiring(side.share.pool, exp, change); err != nil {
			return err
		}
		if err := deltas.add(side.share.pool, change); err != nil {
			return err
		}
	}
	return nil
}

// fundedDifference is the change in a row's funded count when its share goes
// from old to next.
func fundedDifference(old, next liveStakeShare) int64 {
	var diff int64
	if next.funded() {
		diff++
	}
	if old.funded() {
		diff--
	}
	return diff
}

// credentialPendingReward is the credential's pending reward credits: the
// spendable, unguarded, unfolded outputs of credited rounds.
func (s *Store) credentialPendingReward(
	ctx context.Context,
	db queryer,
	ref models.StakeCredentialRef,
) (int64, error) {
	var pending int64
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		`SELECT `+s.pendingRewardCreditSubquery("?", "?"),
	), ref.Tag, ref.Key).Scan(&pending); err != nil {
		return 0, fmt.Errorf("sum pending reward credits: %w", err)
	}
	if pending < 0 {
		return 0, fmt.Errorf("negative pending reward credit %d", pending)
	}
	return pending, nil
}

// poolLiveStakeAddQuery adds a change to a pool's row, creating it at zero.
const poolLiveStakeAddQuery = `-- name: AddPoolLiveStake :exec
INSERT INTO pool_live_stake (
    pool_key_hash, utxo_stake, reward_stake, pending_reward, delegators, funded
) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (pool_key_hash) DO UPDATE SET
    utxo_stake = pool_live_stake.utxo_stake + excluded.utxo_stake,
    reward_stake = pool_live_stake.reward_stake + excluded.reward_stake,
    pending_reward = pool_live_stake.pending_reward + excluded.pending_reward,
    delegators = pool_live_stake.delegators + excluded.delegators,
    funded = pool_live_stake.funded + excluded.funded`

func (s *Store) applyPoolLiveStakeDeltas(
	ctx context.Context,
	db queryer,
	deltas *poolLiveStakeDeltas,
) error {
	for _, key := range deltas.order {
		c := deltas.byPool[key]
		if c.zero() {
			continue
		}
		if _, err := s.execCached(
			ctx, db, poolLiveStakeAddQuery,
			[]byte(key), c.utxo, c.reward, c.pending, c.delegators, c.funded,
		); err != nil {
			return fmt.Errorf("update pool live stake: %w", err)
		}
	}
	return s.drepPower().applyPoolExpiringDeltas(ctx, db, deltas)
}

// poolExpiringAddQuery adds a change to a pool_expiring_stake row, creating
// it at zero.
const poolExpiringAddQuery = `INSERT INTO pool_expiring_stake (
    pool_key_hash, expiration_epoch, utxo_stake, reward_stake, delegators,
    funded
) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (pool_key_hash, expiration_epoch) DO UPDATE SET
    utxo_stake = pool_expiring_stake.utxo_stake + excluded.utxo_stake,
    reward_stake = pool_expiring_stake.reward_stake + excluded.reward_stake,
    delegators = pool_expiring_stake.delegators + excluded.delegators,
    funded = pool_expiring_stake.funded + excluded.funded`

// applyPoolExpiringDeltas writes the pool_expiring_stake part of deltas.
// Rows that net to zero stay: a capture subtracts them as zero.
func (s drepPowerOps) applyPoolExpiringDeltas(
	ctx context.Context,
	db queryer,
	deltas *poolLiveStakeDeltas,
) error {
	for _, key := range deltas.expOrder {
		c := deltas.expiring[key]
		if c.zero() {
			continue
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(poolExpiringAddQuery),
			[]byte(key.pool), key.exp, c.utxo, c.reward, c.delegators, c.funded,
		); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("update pool expiring stake: %w", err)
		}
	}
	return nil
}

// credentialLiveStakePools reads, in one query per chunk of credentials, the
// pool each credential's reward_live_stake row delegates to. A credential
// with no row, an unregistered one, or one that delegates to none has no
// entry. Keys are models.StakeCredentialRef.MapKey.
func (s *Store) credentialLiveStakePools(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string][]byte, error) {
	pools := make(map[string][]byte, len(refs))
	size := s.credentialChunk()
	for _, part := range chunkByTag(refs, size) {
		predicate, args := paddedCredentialRefsPredicate(
			"credential_tag", "staking_key", part, size,
		)
		if err := s.readLiveStakePools(ctx, db, predicate, args, pools); err != nil {
			return nil, err
		}
	}
	return pools, nil
}

// readLiveStakePools adds to out the pools of the reward_live_stake rows
// matching predicate.
func (s *Store) readLiveStakePools(
	ctx context.Context,
	db queryer,
	predicate string,
	args []any,
	out map[string][]byte,
) error {
	rows, err := s.queryBatch(ctx, db, s.dialect.Rebind(`-- name: GetRewardLiveStakePools :many
SELECT credential_tag, staking_key, pool_key_hash, registered
FROM reward_live_stake
WHERE `+predicate), args...)
	if err != nil {
		return fmt.Errorf("read live stake pools: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			tag        int64
			key, pool  []byte
			registered sql.NullBool
		)
		if err := rows.Scan(&tag, &key, &pool, &registered); err != nil {
			return fmt.Errorf("read live stake pools: %w", err)
		}
		share := newLiveStakeShare(registered.Bool, pool, 0, 0)
		if share.pool == nil {
			continue
		}
		ref := models.NewStakeCredentialRef(uint8(tag), key) //nolint:gosec // stored from uint8
		out[ref.MapKey()] = share.pool
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read live stake pools: %w", err)
	}
	return rows.Close()
}

// removePendingReward subtracts credits that stopped being pending, a fold
// or claim, from the pools their credentials delegate to.
func (s *Store) removePendingReward(
	ctx context.Context,
	db queryer,
	amounts map[string]uint64,
	refs map[string]models.StakeCredentialRef,
	order []string,
) error {
	var deltas poolLiveStakeDeltas
	moved := make([]models.StakeCredentialRef, 0, len(order))
	for _, key := range order {
		if amounts[key] != 0 {
			moved = append(moved, refs[key])
		}
	}
	pools, err := s.credentialLiveStakePools(ctx, db, moved)
	if err != nil {
		return err
	}
	for _, key := range order {
		amount := amounts[key]
		if amount == 0 {
			continue
		}
		pool := pools[key]
		value, err := stakeInt64(amount)
		if err != nil {
			return err
		}
		if err := deltas.add(
			pool, poolLiveStakeChange{pending: -value},
		); err != nil {
			return err
		}
	}
	return s.applyPoolLiveStakeDeltas(ctx, db, &deltas)
}

// poolLiveStakeShares sums the reward_live_stake rows matching where, a
// predicate over alias r, per pool, with the pending credits of their
// credentials. The amounts are decimal text, summed in Go.
func (s *Store) poolLiveStakeShares(
	ctx context.Context,
	db queryer,
	where string,
	args []any,
) (*poolLiveStakeDeltas, error) {
	var deltas poolLiveStakeDeltas
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT r.pool_key_hash, r.utxo_stake, r.reward_stake,
       COALESCE(a.expiration_epoch, 0)
FROM reward_live_stake r
LEFT JOIN account a
  ON a.credential_tag = r.credential_tag
 AND a.staking_key = r.staking_key
WHERE r.registered = TRUE AND r.pool_key_hash IS NOT NULL
  AND LENGTH(r.pool_key_hash) > 0 AND (`+where+`)`), args...)
	if err != nil {
		return nil, fmt.Errorf("read live stake shares: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			pool        []byte
			utxo, rewrd sql.NullString
			exp         int64
		)
		if err := rows.Scan(&pool, &utxo, &rewrd, &exp); err != nil {
			return nil, fmt.Errorf("scan live stake share: %w", err)
		}
		u, err := shareAmount(utxo)
		if err != nil {
			return nil, err
		}
		r, err := shareAmount(rewrd)
		if err != nil {
			return nil, err
		}
		funded := int64(0)
		if u > 0 || r > 0 {
			funded = 1
		}
		change := poolLiveStakeChange{
			utxo: u, reward: r, delegators: 1, funded: funded,
		}
		if err := deltas.addExpiring(pool, exp, change); err != nil {
			return nil, err
		}
		if err := deltas.add(pool, change); err != nil {
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read live stake shares: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := s.addPoolPendingShares(ctx, db, where, args, &deltas); err != nil {
		return nil, err
	}
	return &deltas, nil
}

// addPoolPendingShares adds, per pool, the pending reward credits of the
// credentials whose reward_live_stake rows delegate to it, restricted by
// where, a predicate over the live stake row r and the output prc.
func (s *Store) addPoolPendingShares(
	ctx context.Context,
	db queryer,
	where string,
	args []any,
	deltas *poolLiveStakeDeltas,
) error {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT r.pool_key_hash, prc.amount
FROM reward_live_stake r
JOIN reward_account_output prc
  ON prc.credential_tag = r.credential_tag
 AND prc.staking_key = r.staking_key
JOIN reward_credit_round rcr ON rcr.snapshot_epoch = prc.epoch
WHERE r.registered = TRUE AND r.pool_key_hash IS NOT NULL
  AND LENGTH(r.pool_key_hash) > 0 AND (`+where+`)
  AND prc.spendable AND NOT prc.guarded AND NOT prc.folded`), args...)
	if err != nil {
		return fmt.Errorf("read pending reward shares: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			pool   []byte
			amount sql.NullString
		)
		if err := rows.Scan(&pool, &amount); err != nil {
			return fmt.Errorf("scan pending reward share: %w", err)
		}
		value, err := shareAmount(amount)
		if err != nil {
			return err
		}
		if err := deltas.add(
			pool, poolLiveStakeChange{pending: value},
		); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read pending reward shares: %w", err)
	}
	return nil
}

// shareAmount parses a stored lovelace amount; an empty one is zero, as the
// pre-aggregate network total counted it.
func shareAmount(value sql.NullString) (int64, error) {
	if !value.Valid || value.String == "" {
		return 0, nil
	}
	parsed, err := parseUint64("live stake share", value.String)
	if err != nil {
		return 0, err
	}
	return stakeInt64(parsed)
}

// rebuildPoolLiveStake recomputes every pool_live_stake row from
// reward_live_stake and the pending credits.
func (s *Store) rebuildPoolLiveStake(ctx context.Context, db queryer) error {
	if _, err := db.ExecContext(ctx, `DELETE FROM pool_live_stake`); err != nil {
		return fmt.Errorf("clear pool live stake: %w", err)
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM pool_expiring_stake`); err != nil &&
		!missingTable(err) {
		return fmt.Errorf("clear pool expiring stake: %w", err)
	}
	deltas, err := s.poolLiveStakeShares(ctx, db, "1 = 1", nil)
	if err != nil {
		return err
	}
	return s.applyPoolLiveStakeDeltas(ctx, db, deltas)
}

// rebuildPoolPendingReward recomputes every pool's pending_reward. A change
// to the set of credited rounds, or to outputs of a credited round, changes
// the pending credits of many credentials at once.
func (s *Store) rebuildPoolPendingReward(
	ctx context.Context,
	db queryer,
) error {
	if _, err := db.ExecContext(
		ctx, `UPDATE pool_live_stake SET pending_reward = 0`,
	); err != nil {
		return fmt.Errorf("clear pool pending reward: %w", err)
	}
	var deltas poolLiveStakeDeltas
	if err := s.addPoolPendingShares(ctx, db, "1 = 1", nil, &deltas); err != nil {
		return err
	}
	return s.applyPoolLiveStakeDeltas(ctx, db, &deltas)
}

// creditedEpochsIntersect reports whether any of epochs is a credited round,
// so its outputs' credits are pending. The probe is chunked to the dialect's
// bind limit.
func (s *Store) creditedEpochsIntersect(
	ctx context.Context,
	db queryer,
	epochs []int64,
) (bool, error) {
	chunk := max(1, s.dialect.ParameterLimit())
	for start := 0; start < len(epochs); start += chunk {
		end := min(start+chunk, len(epochs))
		args := make([]any, 0, end-start)
		for _, epoch := range epochs[start:end] {
			args = append(args, epoch)
		}
		var exists bool
		if err := db.QueryRowContext(ctx, s.dialect.Rebind(
			`SELECT EXISTS (SELECT 1 FROM reward_credit_round WHERE snapshot_epoch IN (`+
				bindPlaceholders(len(args))+`))`,
		), args...).Scan(&exists); err != nil {
			return false, fmt.Errorf("check credited reward rounds: %w", err)
		}
		if exists {
			return true, nil
		}
	}
	return false, nil
}

// poolLiveStakeTotals sums columns over the pool_live_stake rows of the
// pools active at the tip, and adds the column totals. Each column is summed
// with wideSumExpr, so a total past int64 reaches the uint64 check instead of
// failing SQLite's integer SUM. A negative row means a writer lost an update;
// it is reported rather than summed.
func (s *Store) poolLiveStakeTotals(
	txn types.Txn,
	columns ...string,
) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	slot, ok, err := activePoolTipSlot(ctx, db)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	epochID, err := activePoolEpochAtSlots(ctx, db, slot, slot)
	if err != nil {
		return 0, err
	}
	var negative sql.NullInt64
	raws := make([]any, len(columns))
	dest := make([]any, 0, 1+len(columns))
	dest = append(dest, &negative)
	for i := range raws {
		dest = append(dest, &raws[i])
	}
	if err := db.QueryRowContext(ctx, s.poolLiveStakeTotalsQuery(columns),
		slot, slot, epochID,
	).Scan(dest...); err != nil {
		return 0, fmt.Errorf("sum pool live stake: %w", err)
	}
	if negative.Int64 > 0 {
		return 0, fmt.Errorf(
			"pool live stake: %d active pool rows are negative",
			negative.Int64,
		)
	}
	total := new(big.Int)
	for _, raw := range raws {
		text, err := signedAmountText(raw)
		if err != nil {
			return 0, err
		}
		if text == "" {
			continue
		}
		part, err := parseBigInt("pool stake amount", text)
		if err != nil {
			return 0, err
		}
		total.Add(total, part)
	}
	return poolStakeSumUint64(total.String(), nil)
}

// poolLiveStakeTotalsQuery counts the negative rows of the active pools and
// sums each of columns over them. Its binds are the tip slot twice and the
// epoch.
func (s *Store) poolLiveStakeTotalsQuery(columns []string) string {
	sums := make([]string, 0, len(columns))
	for _, column := range columns {
		sums = append(sums, s.wideSumExpr(column))
	}
	return activePoolKeyHashesAtSlotCTE + `
SELECT SUM(CASE WHEN pls.utxo_stake < 0 OR pls.reward_stake < 0
                  OR pls.pending_reward < 0 OR pls.delegators < 0
                  OR pls.funded < 0
                THEN 1 ELSE 0 END),
       ` + strings.Join(sums, ", ") + `
FROM pool_live_stake pls
WHERE pls.pool_key_hash IN (
SELECT p.pool_key_hash ` + activePoolKeyHashesAtSlotFromSQL + `)`
}

// GetPoolLiveStakes returns, per requested pool, the live stake Blockfrost
// reports for it (the UTxO stake, reward balances and pending reward credits
// of its active delegators) and its delegator count, from one pool_live_stake
// row each. A pool with no delegators is present with zeros.
func (s *Store) GetPoolLiveStakes(
	poolKeyHashes [][]byte,
	txn types.Txn,
) (map[string]uint64, map[string]uint64, error) {
	stakes, delegators := emptyPoolStakeMaps(poolKeyHashes)
	if len(poolKeyHashes) == 0 {
		return stakes, delegators, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, nil, err
	}
	poolKeyHashes = dedupeByteSlices(poolKeyHashes)
	chunk := max(1, s.dialect.ParameterLimit())
	for start := 0; start < len(poolKeyHashes); start += chunk {
		end := min(start+chunk, len(poolKeyHashes))
		args := make([]any, 0, end-start)
		for _, hash := range poolKeyHashes[start:end] {
			args = append(args, hash)
		}
		if err := s.readPoolLiveStakes(
			ctx, db, args, stakes, delegators,
		); err != nil {
			return nil, nil, err
		}
	}
	return stakes, delegators, nil
}

func (s *Store) readPoolLiveStakes(
	ctx context.Context,
	db queryer,
	args []any,
	stakes, delegators map[string]uint64,
) error {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT pool_key_hash, utxo_stake, reward_stake, pending_reward, delegators
FROM pool_live_stake
WHERE pool_key_hash IN (`+bindPlaceholders(len(args))+`)`), args...)
	if err != nil {
		return fmt.Errorf("read pool live stake: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			pool                           []byte
			utxo, reward, pending, members uint64
		)
		// Scanning into uint64 rejects a negative column, which only a lost
		// update could leave.
		if err := rows.Scan(
			&pool, &utxo, &reward, &pending, &members,
		); err != nil {
			return fmt.Errorf("scan pool live stake for %x: %w", pool, err)
		}
		total := utxo
		for _, part := range []uint64{reward, pending} {
			if ^uint64(0)-total < part {
				return fmt.Errorf("pool live stake overflow for %x", pool)
			}
			total += part
		}
		stakes[string(pool)] = total
		delegators[string(pool)] = members
	}
	return rows.Err()
}

// rollbackChangesPendingReward reports whether a rollback to slot changes a
// pending credit: it drops a credited round, or an output of one captured
// after slot. The output probe is driven from the captured slot, so it
// visits only the outputs the rollback deletes.
func (s *Store) rollbackChangesPendingReward(
	ctx context.Context,
	db queryer,
	slot int64,
) (bool, error) {
	outputs := "reward_account_output AS rao"
	if s.dialect.Name() == "sqlite" {
		outputs += " INDEXED BY idx_reward_account_output_captured_slot"
	}
	var changed bool
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(`
SELECT EXISTS (
    SELECT 1 FROM reward_credit_round WHERE boundary_slot > ?
) OR EXISTS (
    SELECT 1 FROM `+outputs+`
    WHERE rao.captured_slot > ?
      AND rao.epoch IN (SELECT snapshot_epoch FROM reward_credit_round)
)`), slot, slot).Scan(&changed); err != nil {
		return false, fmt.Errorf("check rolled-back pending credits: %w", err)
	}
	return changed, nil
}

// pendingRewardAmount sums the outputs matching where, a predicate over
// reward_account_output, that are pending: in a credited round. A fold calls
// it before marking those outputs folded and subtracts the sum from the
// pool. On PostgreSQL and MySQL the rows are read with FOR UPDATE, as
// claimUnfoldedRewardCreditsIn reads them: a concurrent fold or claim of the
// same outputs waits, re-reads them as folded and sums nothing, so a credit
// leaves pending_reward once. A locking read also sees the latest committed
// rows under MySQL's repeatable-read snapshot. FOR UPDATE does not combine
// with an aggregate, so the amounts are summed here.
func (s *Store) pendingRewardAmount(
	ctx context.Context,
	db queryer,
	where string,
	args []any,
) (uint64, error) {
	query := `
SELECT amount FROM reward_account_output
WHERE ` + where + `
  AND epoch IN (SELECT snapshot_epoch FROM reward_credit_round)`
	if s.dialect.Name() != "sqlite" {
		query += " FOR UPDATE"
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return 0, fmt.Errorf("sum folded reward credits: %w", err)
	}
	defer rows.Close()
	var total uint64
	for rows.Next() {
		var amount sql.NullString
		if err := rows.Scan(&amount); err != nil {
			return 0, fmt.Errorf("sum folded reward credits: %w", err)
		}
		if !amount.Valid || amount.String == "" {
			continue
		}
		value, err := parseUint64("pending reward credit", amount.String)
		if err != nil {
			return 0, err
		}
		if ^uint64(0)-total < value {
			return 0, errors.New("folded reward credits overflow")
		}
		total += value
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("sum folded reward credits: %w", err)
	}
	return total, nil
}

func (s *Store) removeCredentialPendingReward(
	ctx context.Context,
	db queryer,
	credentialTag uint8,
	stakingKey []byte,
	amount uint64,
) error {
	ref := models.NewStakeCredentialRef(credentialTag, stakingKey)
	key := ref.MapKey()
	return s.removePendingReward(
		ctx, db,
		map[string]uint64{key: amount},
		map[string]models.StakeCredentialRef{key: ref},
		[]string{key},
	)
}

// removeClaimedPendingReward subtracts claimed credits, all of credited
// rounds, from their credentials' pools.
func (s *Store) removeClaimedPendingReward(
	ctx context.Context,
	db queryer,
	claimed []*models.RewardAccountOutput,
) error {
	amounts := make(map[string]uint64)
	refs := make(map[string]models.StakeCredentialRef)
	var order []string
	for _, output := range claimed {
		ref := models.NewStakeCredentialRef(
			output.CredentialTag, output.StakingKey,
		)
		key := ref.MapKey()
		if _, ok := refs[key]; !ok {
			refs[key] = ref
			order = append(order, key)
		}
		amount := uint64(output.Amount)
		if ^uint64(0)-amounts[key] < amount {
			return errors.New("claimed reward credits overflow")
		}
		amounts[key] += amount
	}
	return s.removePendingReward(ctx, db, amounts, refs, order)
}
