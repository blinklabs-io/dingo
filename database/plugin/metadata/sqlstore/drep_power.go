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

// drepPowerKey is a drep_voting_power row key. drep is empty for the
// predefined DRep types.
type drepPowerKey struct {
	typ  int64
	drep string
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
// to, mirroring the eligibility in the migration's rebuild SQL.
func drepPowerKeyOf(
	active sql.NullBool,
	drepType sql.NullInt64,
	drep []byte,
) (drepPowerKey, bool) {
	if !active.Valid || !active.Bool || !drepType.Valid {
		return drepPowerKey{}, false
	}
	switch drepType.Int64 {
	case 0, 1:
		if drep == nil {
			return drepPowerKey{}, false
		}
		return drepPowerKey{typ: drepType.Int64, drep: string(drep)}, true
	case 2, 3:
		return drepPowerKey{typ: drepType.Int64}, true
	}
	return drepPowerKey{}, false
}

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
func (s drepPowerOps) withDRepPowerBatch(
	ctx context.Context,
	db queryer,
	fn func(context.Context) error,
) error {
	if collectorOf(ctx) != nil {
		return fn(ctx)
	}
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

// readAccountPowers reads the contribution of each credential in refs, one
// query per chunk of credentials.
func (s drepPowerOps) readAccountPowers(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string]accountPower, error) {
	out := make(map[string]accountPower, len(refs))
	for _, part := range chunkByTag(refs, s.credentialChunk()) {
		if err := s.readAccountPowerChunk(ctx, db, part, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// credentialChunk is the most credentials one read names.
func (s drepPowerOps) credentialChunk() int {
	return max(1, min(500, s.dialect.ParameterLimit()-2))
}

// readAccountPowerChunk adds the contributions of refs, which share one
// credential tag, to out.
func (s drepPowerOps) readAccountPowerChunk(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	out map[string]accountPower,
) error {
	predicate, args := paddedCredentialRefsPredicate(
		"a.credential_tag", "a.staking_key", refs, s.credentialChunk(),
	)
	rows, err := s.store.queryBatch(ctx, db, s.dialect.Rebind(`
SELECT a.credential_tag, a.staking_key, a.drep, a.drep_type, a.active,
       a.reward, r.utxo_stake, r.id
FROM account a
LEFT JOIN reward_live_stake r
  ON r.credential_tag = a.credential_tag
 AND r.staking_key = a.staking_key
 AND r.calculation_version = ?
WHERE `+predicate),
		append([]any{models.RewardStakeCalculationVersion}, args...)...,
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
		)
		if err := rows.Scan(
			&tag, &stakeKey, &drep, &drepType, &active, &reward, &utxo, &liveID,
		); err != nil {
			return fmt.Errorf("read account drep power: %w", err)
		}
		key, ok := drepPowerKeyOf(active, drepType, drep)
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
		out[models.NewStakeCredentialRef(uint8(tag), stakeKey).MapKey()] = power //nolint:gosec // stored from uint8
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read account drep power: %w", err)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return s.readPendingByEpoch(ctx, db, refs, out)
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
// credentials' contributions before and after.
func (s drepPowerOps) trackDRepPower(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	fn func(context.Context) error,
) error {
	if len(refs) == 0 || !untrackedDRepPower(ctx) {
		return fn(ctx)
	}
	refs = uniqueRefs(refs)
	before, err := s.readAccountPowers(ctx, db, refs)
	if err != nil {
		return err
	}
	if err := fn(context.WithValue(ctx, trackedDRepPowerKey{}, true)); err != nil {
		return err
	}
	after, err := s.readAccountPowers(ctx, db, refs)
	if err != nil {
		return err
	}
	batch := drepPowerBatch{}
	pending := drepPendingBatch{}
	for _, ref := range refs {
		k := ref.MapKey()
		if old, ok := before[k]; ok {
			batch.add(old.key, -old.power, -old.missing)
			pending.addAll(old.key, old.pending, -1)
		}
		if next, ok := after[k]; ok {
			batch.add(next.key, next.power, next.missing)
			pending.addAll(next.key, next.pending, 1)
		}
	}
	if err := s.flushDRepPending(ctx, db, pending); err != nil {
		return err
	}
	return s.flushDRepPower(ctx, db, batch)
}

// flushDRepPower adds the batch's differences to drep_voting_power in
// multi-row upserts.
func (s drepPowerOps) flushDRepPower(
	ctx context.Context,
	db queryer,
	batch drepPowerBatch,
) error {
	if len(batch) == 0 {
		return nil
	}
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

// rebuildDRepPower recomputes the whole table from account and
// reward_live_stake, for writers whose affected credentials are unbounded.
func (s drepPowerOps) rebuildDRepPower(ctx context.Context, db queryer) error {
	for _, statement := range migrations.DRepVotingPowerRebuildSQL(s.dialect.Name()) {
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(statement)); err != nil {
			return fmt.Errorf("rebuild drep voting power: %w", err)
		}
	}
	return s.rebuildDRepPendingAll(ctx, db)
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
