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
	"math"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
)

// drep_voting_power holds, per (drep_type, drep), the sum over active
// delegating accounts of the account reward plus its current-version
// reward_live_stake UTxO total, and the count of those accounts that have no
// such row. Every writer of account or reward_live_stake keeps it equal to
// that sum: a writer that knows the credential's old and new state applies the
// difference itself (applyAccountPowerChange); one that does not brackets its
// writes with trackDRepPower; a sweep with no bounded credential set rebuilds
// the table (rebuildDRepPower).
//
// drep_expiring_power holds the same sums restricted to the accounts with a
// nonzero CIP-0163 expiration_epoch, per (drep_type, drep, expiration_epoch).
// A row's contribution key carries the account's expiration, so every writer
// above keeps it as it keeps drep_voting_power, and a writer of
// expiration_epoch alone brackets its writes with trackDRepPower too. A read
// gated at epoch E subtracts the rows with expiration_epoch below E, the
// accounts CIP-0163 counts as expired there.

// drepPowerOps carries the dialect the maintenance statements need, so
// functions that hold a queryer but no Store can maintain the table too.
// store, when set, runs the credential reads on the write transaction's
// prepared statements.
type drepPowerOps struct {
	dialect Dialect
	store   *Store
}

func (s *Store) drepPower() drepPowerOps {
	return drepPowerOps{dialect: s.dialect, store: s}
}

func (s *Store) trackDRepPower(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	fn func(context.Context) error,
) error {
	return s.drepPower().trackDRepPower(ctx, db, refs, fn)
}

func (s *Store) flushDRepPower(
	ctx context.Context,
	db queryer,
	batch drepPowerBatch,
) error {
	return s.drepPower().flushDRepPower(ctx, db, batch)
}

// drepPowerFor returns the ops for the dialect db was opened for.
func drepPowerFor(db queryer) drepPowerOps {
	if wrapped, ok := unwrapDialectQueryer(db); ok {
		switch wrapped.dialect {
		case "postgres":
			return drepPowerOps{dialect: PostgresDialect()}
		case "mysql":
			return drepPowerOps{dialect: MySQLDialect()}
		}
	}
	return drepPowerOps{dialect: SQLiteDialect()}
}

// drepPowerKey is the row an account contributes to: a drep_voting_power
// row key, and with exp nonzero also a drep_expiring_power one. drep is empty
// for the predefined DRep types; exp is the account's expiration_epoch.
type drepPowerKey struct {
	typ  int64
	drep string
	exp  int64
}

// powerRow is the drep_voting_power row key of k.
func (k drepPowerKey) powerRow() drepPowerKey {
	return drepPowerKey{typ: k.typ, drep: k.drep}
}

type drepPowerDelta struct {
	power   int64
	missing int64
}

// drepPowerBatch accumulates per-DRep differences until flushDRepPower writes
// them as multi-row upserts.
type drepPowerBatch map[drepPowerKey]drepPowerDelta

func (b drepPowerBatch) add(key drepPowerKey, power, missing int64) {
	if power == 0 && missing == 0 {
		return
	}
	cur := b[key]
	cur.power += power
	cur.missing += missing
	b[key] = cur
}

// accountPower is one account's contribution to its DRep row. ok is false for
// an account that contributes nothing: absent, inactive or undelegated.
type accountPower struct {
	ok      bool
	key     drepPowerKey
	power   int64
	missing int64
	// pending is the account's unfolded reward credits by reward round
	// epoch, which drep_pending_credit holds for its DRep.
	pending map[int64]int64
}

// drepPowerKeyOf returns the row an account with these columns contributes
// to, mirroring the eligibility in the migration's rebuild SQL. A NULL
// expiration is unset, as zero is.
func drepPowerKeyOf(
	active sql.NullBool,
	drepType sql.NullInt64,
	drep []byte,
	expiration sql.NullInt64,
) (drepPowerKey, bool) {
	if !active.Valid || !active.Bool || !drepType.Valid {
		return drepPowerKey{}, false
	}
	exp := expirationOf(expiration)
	switch drepType.Int64 {
	case 0, 1:
		if drep == nil {
			return drepPowerKey{}, false
		}
		return drepPowerKey{typ: drepType.Int64, drep: string(drep), exp: exp}, true
	case 2, 3:
		return drepPowerKey{typ: drepType.Int64, exp: exp}, true
	}
	return drepPowerKey{}, false
}

// expirationOf is an account's expiration_epoch; NULL is unset, as zero is.
func expirationOf(expiration sql.NullInt64) int64 {
	if expiration.Valid && expiration.Int64 > 0 {
		return expiration.Int64
	}
	return 0
}

// trackedDRepPowerKey holds, as a set of MapKeys, the credentials a
// trackDRepPower bracket around the context already accounts for.
type trackedDRepPowerKey struct{}

type drepPowerBatchKey struct{}

// drepPowerCollector gathers, across the refreshes of one loop, the DRep
// differences to write as one multi-row upsert.
type drepPowerCollector struct {
	batch drepPowerBatch
	dirty stakeDirtyBatch
}

func collectorOf(ctx context.Context) *drepPowerCollector {
	c, _ := ctx.Value(drepPowerBatchKey{}).(*drepPowerCollector)
	return c
}

// withDRepPowerBatch runs fn with a collector that the refresh writers it
// calls add their DRep differences to, and writes them as one multi-row
// upsert when fn returns. A writer called outside it writes its own
// difference.
//
// The call is all-or-nothing inside a caller-owned transaction: the writes
// reach the collector before they are flushed, so an error after some of them
// would otherwise leave rows whose power differences were dropped. A savepoint
// restores every write fn and the flush made when either fails. A read inside
// fn can write the batch accumulator's queued rows through the read barrier,
// so its in-memory state is restored with the savepoint, and the asset
// identity ids the transaction resolved are dropped, as sqlTxn.RollbackTo
// does.
//
// db must belong to a transaction: PostgreSQL and MySQL reject a savepoint
// outside one, so an autocommit handle is refused on every dialect rather than
// only on those.
func (s drepPowerOps) withDRepPowerBatch(
	ctx context.Context,
	db queryer,
	fn func(context.Context) error,
) (err error) {
	if collectorOf(ctx) != nil {
		return fn(ctx)
	}
	if isAutocommitQueryer(db) {
		return errDRepPowerBatchAutocommit
	}
	const savepoint = "drep_power_batch"
	if _, err := db.ExecContext(ctx, "SAVEPOINT "+savepoint); err != nil {
		return err
	}
	accumulator, before := checkpointUnflushed(db)
	defer func() {
		if err != nil {
			_, rollbackErr := db.ExecContext(
				ctx,
				"ROLLBACK TO SAVEPOINT "+savepoint,
			)
			if s.store != nil {
				// The rollback restores what fn folded or deleted.
				s.store.forgetUnfoldedEpochs(db)
			}
			err = errors.Join(err, rollbackErr)
			if rollbackErr == nil && accumulator != nil {
				accumulator.restore(before)
			}
			// The rollback may have undone identity inserts the flushed
			// rows resolved, as sqlTxn.RollbackTo may.
			if tx, ok := unwrapQueryer(db).(*sql.Tx); ok && s.store != nil {
				s.store.discardPendingIDs(tx)
			}
		}
		_, releaseErr := db.ExecContext(ctx, "RELEASE SAVEPOINT "+savepoint)
		err = errors.Join(err, releaseErr)
	}()
	collector := &drepPowerCollector{
		batch: drepPowerBatch{},
		dirty: stakeDirtyBatch{},
	}
	if err := fn(context.WithValue(ctx, drepPowerBatchKey{}, collector)); err != nil {
		return err
	}
	if err := s.flushStakeDirty(ctx, db, collector.dirty); err != nil {
		return err
	}
	return s.flushDRepPower(ctx, db, collector.batch)
}

var errDRepPowerBatchAutocommit = errors.New(
	"sqlstore: DRep power batch needs a transaction, not the autocommit pool",
)

// isAutocommitQueryer reports whether db is the connection pool, which
// dbFromTxn returns for a nil transaction, rather than a transaction.
func isAutocommitQueryer(db queryer) bool {
	for {
		switch v := db.(type) {
		case barrierQueryer:
			db = v.queryer
		case countingQueryer:
			db = v.queryer
		case dialectQueryer:
			db = v.queryer
		case *sql.DB:
			return true
		default:
			return false
		}
	}
}

// checkpointUnflushed checkpoints the batch accumulator db reads through, when
// it holds rows a read would write. Nothing else can change the accumulator
// inside a savepoint, so a clean one needs no checkpoint.
func checkpointUnflushed(
	db queryer,
) (*transactionBatchAccumulator, transactionBatchCheckpoint) {
	barrier, ok := db.(barrierQueryer)
	if !ok {
		return nil, transactionBatchCheckpoint{}
	}
	acc := barrier.accumulator
	if acc.overlay == nil && !acc.replay.dirty() &&
		!acc.replay.outputsDirty() && !acc.replay.edgesDirty() &&
		!acc.replay.appliedDirty() {
		return nil, transactionBatchCheckpoint{}
	}
	return acc, acc.checkpoint()
}

func (s *Store) withDRepPowerBatch(
	ctx context.Context,
	db queryer,
	fn func(context.Context) error,
) error {
	return s.drepPower().withDRepPowerBatch(ctx, db, fn)
}

// untrackedDRepPower reports whether a writer must apply its own difference:
// false inside trackDRepPower, whose before/after comparison already
// includes every write the bracketed function makes.
func untrackedDRepPower(ctx context.Context) bool {
	return ctx.Value(trackedDRepPowerKey{}) == nil
}

func nullInt(raw sql.NullString) (int64, error) {
	if !raw.Valid || raw.String == "" {
		return 0, nil
	}
	v, err := parseUint64("drep power amount", raw.String)
	if err != nil {
		return 0, err
	}
	if v > 1<<62 {
		return 0, fmt.Errorf("drep power amount %d out of range", v)
	}
	return int64(v), nil
}

// poolSplit is what a credential's reward_live_stake row adds to the
// pool_expiring_stake row of its pool and its account's expiration epoch.
type poolSplit struct {
	pool         []byte
	exp          int64
	utxo, reward int64
}

// readAccountPowers reads the contribution of each credential in refs to its
// DRep and to pool_expiring_stake, one query per chunk of credentials.
func (s drepPowerOps) readAccountPowers(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string]accountPower, map[string]poolSplit, error) {
	out := make(map[string]accountPower, len(refs))
	splits := make(map[string]poolSplit)
	epochs, err := s.readUnfoldedCreditEpochs(ctx, db)
	if err != nil {
		return nil, nil, err
	}
	for _, part := range chunkByTag(refs, s.credentialChunk()) {
		if err := s.readAccountPowerChunk(
			ctx, db, part, epochs, out, splits,
		); err != nil {
			return nil, nil, err
		}
	}
	return out, splits, nil
}

// credentialChunk is the most credentials one read names. The pending-credit
// read binds the credential tag and up to maxUnfoldedCreditEpochs epochs
// beside them.
func (s drepPowerOps) credentialChunk() int {
	return max(1, min(500, s.dialect.ParameterLimit()-2-maxUnfoldedCreditEpochs))
}

// readAccountPowerChunk adds the contributions of refs, which share one
// credential tag, to out.
func (s drepPowerOps) readAccountPowerChunk(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	epochs unfoldedCreditEpochs,
	out map[string]accountPower,
	splits map[string]poolSplit,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"a.credential_tag", "a.staking_key", refs, s.credentialChunk(),
	)
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(`
SELECT a.credential_tag, a.staking_key, a.drep, a.drep_type, a.active,
       a.reward, r.utxo_stake, r.id, a.expiration_epoch,
       r.calculation_version, r.pool_key_hash, r.registered, r.reward_stake
FROM account a
LEFT JOIN reward_live_stake r
  ON r.credential_tag = a.credential_tag
 AND r.staking_key = a.staking_key
WHERE `+predicate), args...,
	)
	if err != nil {
		return fmt.Errorf("read account drep power: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			tag      int64
			stakeKey []byte
			drep     []byte
			drepType sql.NullInt64
			active   sql.NullBool
			reward   sql.NullString
			utxo     sql.NullString
			liveID   sql.NullInt64
			expiry   sql.NullInt64
			version  sql.NullInt64
			pool     []byte
			reg      sql.NullBool
			share    sql.NullString
		)
		if err := rows.Scan(
			&tag, &stakeKey, &drep, &drepType, &active, &reward, &utxo, &liveID,
			&expiry, &version, &pool, &reg, &share,
		); err != nil {
			return fmt.Errorf("read account drep power: %w", err)
		}
		mapKey := models.NewStakeCredentialRef(uint8(tag), stakeKey).MapKey() //nolint:gosec // stored from uint8
		if exp := expirationOf(expiry); exp > 0 && liveID.Valid &&
			reg.Valid && reg.Bool && len(pool) > 0 {
			u, err := nullInt(utxo)
			if err != nil {
				return err
			}
			r, err := nullInt(share)
			if err != nil {
				return err
			}
			splits[mapKey] = poolSplit{pool: pool, exp: exp, utxo: u, reward: r}
		}
		// drep_voting_power counts a live row of the current calculation
		// version only.
		if !version.Valid || version.Int64 != int64(models.RewardStakeCalculationVersion) {
			utxo = sql.NullString{}
			liveID = sql.NullInt64{}
		}
		key, ok := drepPowerKeyOf(active, drepType, drep, expiry)
		if !ok {
			continue
		}
		rewardValue, err := nullInt(reward)
		if err != nil {
			return err
		}
		utxoValue, err := nullInt(utxo)
		if err != nil {
			return err
		}
		if rewardValue > math.MaxInt64-utxoValue {
			return fmt.Errorf(
				"drep power amount %d + %d out of range", rewardValue, utxoValue,
			)
		}
		power := accountPower{ok: true, key: key, power: rewardValue + utxoValue}
		if !liveID.Valid {
			power.missing = 1
		}
		out[mapKey] = power
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read account drep power: %w", err)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return s.readPendingByEpoch(ctx, db, refs, epochs, out)
}

func hasSplit(m map[string]poolSplit, k string) bool {
	_, ok := m[k]
	return ok
}

// uniqueRefs drops repeated credentials: a credential listed twice would have
// its before and after contributions applied twice.
func uniqueRefs(refs []models.StakeCredentialRef) []models.StakeCredentialRef {
	seen := make(map[string]struct{}, len(refs))
	out := make([]models.StakeCredentialRef, 0, len(refs))
	for _, ref := range refs {
		if _, ok := seen[ref.MapKey()]; ok {
			continue
		}
		seen[ref.MapKey()] = struct{}{}
		out = append(out, ref)
	}
	return out
}

// trackDRepPower runs fn, which writes account or reward_live_stake rows of
// refs only, and applies to drep_voting_power the difference between the
// credentials' contributions before and after. Inside another bracket it
// brackets only the refs the enclosing one does not name.
func (s drepPowerOps) trackDRepPower(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	fn func(context.Context) error,
) error {
	if len(refs) == 0 {
		return fn(ctx)
	}
	refs = uniqueRefs(refs)
	// An enclosing bracket accounts only for its own credentials. A write
	// that reaches others, such as a read barrier flushing the queued stake
	// of every credential, brackets those itself.
	covered, _ := ctx.Value(trackedDRepPowerKey{}).(map[string]struct{})
	if covered != nil {
		uncovered := refs[:0:0]
		for _, ref := range refs {
			if _, ok := covered[ref.MapKey()]; !ok {
				uncovered = append(uncovered, ref)
			}
		}
		if len(uncovered) == 0 {
			return fn(ctx)
		}
		refs = uncovered
	}
	tracked := make(map[string]struct{}, len(covered)+len(refs))
	for key := range covered {
		tracked[key] = struct{}{}
	}
	for _, ref := range refs {
		tracked[ref.MapKey()] = struct{}{}
	}
	before, beforeSplits, err := s.readAccountPowers(ctx, db, refs)
	if err != nil {
		return err
	}
	if err := fn(context.WithValue(ctx, trackedDRepPowerKey{}, tracked)); err != nil {
		return err
	}
	after, afterSplits, err := s.readAccountPowers(ctx, db, refs)
	if err != nil {
		return err
	}
	var splits poolLiveStakeDeltas
	batch := drepPowerBatch{}
	pending := drepPendingBatch{}
	for _, ref := range refs {
		k := ref.MapKey()
		for _, side := range []struct {
			split poolSplit
			ok    bool
			sign  int64
		}{
			{beforeSplits[k], hasSplit(beforeSplits, k), -1},
			{afterSplits[k], hasSplit(afterSplits, k), 1},
		} {
			if !side.ok {
				continue
			}
			var funded int64
			if side.split.utxo+side.split.reward > 0 {
				funded = side.sign
			}
			if err := splits.addExpiring(side.split.pool, side.split.exp, poolLiveStakeChange{
				utxo: side.sign * side.split.utxo, reward: side.sign * side.split.reward,
				delegators: side.sign, funded: funded,
			}); err != nil {
				return err
			}
		}
		if old, ok := before[k]; ok {
			batch.add(old.key, -old.power, -old.missing)
			pending.addAll(old.key, old.pending, -1)
		}
		if next, ok := after[k]; ok {
			batch.add(next.key, next.power, next.missing)
			pending.addAll(next.key, next.pending, 1)
		}
	}
	if err := s.applyPoolExpiringDeltas(ctx, db, &splits); err != nil {
		return err
	}
	if err := s.flushDRepPending(ctx, db, pending); err != nil {
		return err
	}
	return s.flushDRepPower(ctx, db, batch)
}

// flushDRepPower adds the batch's differences to drep_voting_power and, for
// the keys with an expiration, to drep_expiring_power in multi-row upserts.
func (s drepPowerOps) flushDRepPower(
	ctx context.Context,
	db queryer,
	batch drepPowerBatch,
) error {
	if len(batch) == 0 {
		return nil
	}
	totals := drepPowerBatch{}
	expiring := drepPowerBatch{}
	for key, delta := range batch {
		totals.add(key.powerRow(), delta.power, delta.missing)
		if key.exp > 0 {
			expiring.add(key, delta.power, delta.missing)
		}
	}
	if err := s.flushDRepPowerTotals(ctx, db, totals); err != nil {
		return err
	}
	return s.flushDRepExpiringPower(ctx, db, expiring)
}

func (s drepPowerOps) flushDRepPowerTotals(
	ctx context.Context,
	db queryer,
	batch drepPowerBatch,
) error {
	const columns = 4
	rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
	keys := make([]drepPowerKey, 0, len(batch))
	for key := range batch {
		keys = append(keys, key)
	}
	for start := 0; start < len(keys); start += rowsPerStatement {
		end := min(start+rowsPerStatement, len(keys))
		var sb strings.Builder
		sb.WriteString("INSERT INTO drep_voting_power (drep_type, drep, power, missing) VALUES ")
		args := make([]any, 0, (end-start)*columns)
		for i, key := range keys[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?, ?, ?)")
			delta := batch[key]
			args = append(args, key.typ, []byte(key.drep), delta.power, delta.missing)
		}
		if s.dialect.Name() == "mysql" {
			sb.WriteString(" AS n ON DUPLICATE KEY UPDATE " +
				"power = drep_voting_power.power + n.power, " +
				"missing = drep_voting_power.missing + n.missing")
		} else {
			sb.WriteString(" ON CONFLICT (drep_type, drep) DO UPDATE SET " +
				"power = drep_voting_power.power + excluded.power, " +
				"missing = drep_voting_power.missing + excluded.missing")
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(sb.String()), args...); err != nil {
			return fmt.Errorf("update drep voting power: %w", err)
		}
	}
	return nil
}

// flushDRepExpiringPower adds the batch's differences to
// drep_expiring_power. Rows that net to zero stay: a read subtracts them as
// zero, and keeping them saves a delete per write.
func (s drepPowerOps) flushDRepExpiringPower(
	ctx context.Context,
	db queryer,
	batch drepPowerBatch,
) error {
	if len(batch) == 0 {
		return nil
	}
	const columns = 5
	rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
	keys := make([]drepPowerKey, 0, len(batch))
	for key := range batch {
		keys = append(keys, key)
	}
	for start := 0; start < len(keys); start += rowsPerStatement {
		end := min(start+rowsPerStatement, len(keys))
		var sb strings.Builder
		sb.WriteString("INSERT INTO drep_expiring_power " +
			"(drep_type, drep, expiration_epoch, power, missing) VALUES ")
		args := make([]any, 0, (end-start)*columns)
		for i, key := range keys[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?, ?, ?, ?)")
			delta := batch[key]
			args = append(args, key.typ, []byte(key.drep), key.exp,
				delta.power, delta.missing)
		}
		if s.dialect.Name() == "mysql" {
			sb.WriteString(" AS n ON DUPLICATE KEY UPDATE " +
				"power = drep_expiring_power.power + n.power, " +
				"missing = drep_expiring_power.missing + n.missing")
		} else {
			sb.WriteString(" ON CONFLICT (drep_type, drep, expiration_epoch) DO UPDATE SET " +
				"power = drep_expiring_power.power + excluded.power, " +
				"missing = drep_expiring_power.missing + excluded.missing")
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(sb.String()), args...); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("update drep expiring power: %w", err)
		}
	}
	return nil
}

// rebuildDRepPower recomputes the whole table from account and
// reward_live_stake, for writers whose affected credentials are unbounded.
func (s drepPowerOps) rebuildDRepPower(ctx context.Context, db queryer) error {
	for _, statement := range migrations.DRepVotingPowerRebuildSQL(s.dialect.Name()) {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement)); err != nil {
			return fmt.Errorf("rebuild drep voting power: %w", err)
		}
	}
	if err := s.rebuildDRepExpiringPower(ctx, db); err != nil {
		return err
	}
	return s.rebuildDRepPendingAll(ctx, db)
}

// rebuildDRepExpiring recomputes drep_expiring_power and
// drep_expiring_pending_credit, for writers of expiration_epoch whose affected
// credentials are unbounded. drep_voting_power and drep_pending_credit do not
// depend on expiration_epoch.
func (s drepPowerOps) rebuildDRepExpiring(ctx context.Context, db queryer) error {
	if err := s.rebuildDRepExpiringPower(ctx, db); err != nil {
		return err
	}
	return s.rebuildDRepExpiringPendingAll(ctx, db)
}

func (s drepPowerOps) rebuildDRepExpiringPower(ctx context.Context, db queryer) error {
	for _, statement := range migrations.DRepExpiringPowerRebuildSQL(s.dialect.Name()) {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement)); err != nil {
			if missingTable(err) {
				return nil
			}
			return fmt.Errorf("rebuild drep expiring power: %w", err)
		}
	}
	return nil
}

// accountRefsWhere lists the credentials of the accounts matching where, for
// a set-based account write whose affected credentials are not known up front.
func (s drepPowerOps) accountRefsWhere(
	ctx context.Context,
	db queryer,
	where string,
	args ...any,
) ([]models.StakeCredentialRef, error) {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT credential_tag, staking_key FROM account WHERE "+where,
	), args...)
	if err != nil {
		return nil, fmt.Errorf("list accounts for drep power: %w", err)
	}
	defer rows.Close()
	var refs []models.StakeCredentialRef
	for rows.Next() {
		var tag int64
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		refs = append(refs, models.NewStakeCredentialRef(uint8(tag), key)) //nolint:gosec // stored from uint8
	}
	return refs, rows.Err()
}

// missingTable reports whether err says a table does not exist, as in a store
// opened over a partial schema.
func missingTable(err error) bool {
	text := err.Error()
	return strings.Contains(text, "no such table") ||
		strings.Contains(text, "does not exist") ||
		strings.Contains(text, "doesn't exist")
}
