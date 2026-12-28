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
	"math/bits"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// The epoch-boundary stake capture reads the credentials that changed rather
// than every credential. reward_stake_dirty lists, for the capture that began
// last, the credentials whose reward_live_stake row changed since: every
// writer of such a row that moves its pool, registration or stake records the
// credential where it moves the credential's pool_live_stake share
// (addShareChange). reward_stake_capture_base ties the list to the stored
// stake inputs it is measured against, so a capture whose base is not the
// immediately preceding stored set, or whose live rows were rewritten in bulk,
// reads every credential instead.
//
// The base row also records the CIP-0163 gate epoch the capture read under
// (expiry_epoch, zero for off). A gated capture takes the pool totals less
// the pool_expiring_stake rows expired at its gate, and reads again, besides
// the dirty credentials, the accounts whose expiration falls between the base
// capture's gate and its own: a passing epoch moves them in or out of the
// gated set with no write. A renewal marks its credentials dirty, and a
// rewrite of every expiration invalidates the base.

// stakeDirtyBatch accumulates the credentials to record until
// flushStakeDirty writes them as multi-row inserts.
type stakeDirtyBatch map[string]models.StakeCredentialRef

func (b stakeDirtyBatch) add(ref models.StakeCredentialRef) {
	key := ref.MapKey()
	if _, ok := b[key]; ok {
		return
	}
	b[key] = models.NewStakeCredentialRef(
		ref.Tag, append([]byte(nil), ref.Key...),
	)
}

// markStakeDirty records that ref's reward_live_stake row changed. Inside
// withDRepPowerBatch it joins the loop's batch; otherwise it is written at
// once.
func (s drepPowerOps) markStakeDirty(
	ctx context.Context,
	db queryer,
	ref models.StakeCredentialRef,
) error {
	if collector := collectorOf(ctx); collector != nil {
		collector.dirty.add(ref)
		return nil
	}
	batch := stakeDirtyBatch{}
	batch.add(ref)
	return s.flushStakeDirty(ctx, db, batch)
}

func (s drepPowerOps) flushStakeDirty(
	ctx context.Context,
	db queryer,
	batch stakeDirtyBatch,
) error {
	if len(batch) == 0 {
		return nil
	}
	const columns = 2
	rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
	refs := make([]models.StakeCredentialRef, 0, len(batch))
	for _, ref := range batch {
		refs = append(refs, ref)
	}
	// Key order inserts into the primary key's tree left to right.
	slices.SortFunc(refs, func(a, b models.StakeCredentialRef) int {
		if a.Tag != b.Tag {
			return int(a.Tag) - int(b.Tag)
		}
		return bytes.Compare(a.Key, b.Key)
	})
	insert := "INSERT INTO reward_stake_dirty (credential_tag, staking_key) VALUES "
	suffix := " ON CONFLICT DO NOTHING"
	if s.dialect.Name() == "mysql" {
		insert = "INSERT IGNORE INTO reward_stake_dirty (credential_tag, staking_key) VALUES "
		suffix = ""
	}
	for start := 0; start < len(refs); start += rowsPerStatement {
		end := min(start+rowsPerStatement, len(refs))
		var sb strings.Builder
		sb.WriteString(insert)
		args := make([]any, 0, (end-start)*columns)
		for i, ref := range refs[start:end] {
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteString("(?, ?)")
			args = append(args, int64(ref.Tag), ref.Key)
		}
		sb.WriteString(suffix)
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(sb.String()), args...); err != nil {
			return fmt.Errorf("record dirty reward stake credentials: %w", err)
		}
	}
	return nil
}

// markPoolStakeDirty records every credential whose live row names pool, for
// a writer that detaches them all at once.
func (s drepPowerOps) markPoolStakeDirty(
	ctx context.Context,
	db queryer,
	pool []byte,
) error {
	suffix := " ON CONFLICT DO NOTHING"
	insert := "INSERT INTO"
	if s.dialect.Name() == "mysql" {
		insert = "INSERT IGNORE INTO"
		suffix = ""
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(
		insert+" reward_stake_dirty (credential_tag, staking_key)"+
			" SELECT credential_tag, staking_key FROM reward_live_stake"+
			" WHERE pool_key_hash = ?"+suffix,
	), pool); err != nil {
		return fmt.Errorf("record dirty reward stake credentials: %w", err)
	}
	return nil
}

// invalidateRewardStakeCapture makes the next capture read every credential.
// A writer that rewrites reward_live_stake rows without naming them calls it,
// as does every full write of a stake input set.
func invalidateRewardStakeCapture(ctx context.Context, db queryer) error {
	if _, err := db.ExecContext(ctx,
		"UPDATE reward_stake_capture_base SET valid = FALSE",
	); err != nil {
		if missingTable(err) {
			return nil
		}
		return fmt.Errorf("invalidate reward stake capture: %w", err)
	}
	return nil
}

// ErrRewardStakeCaptureUnusable reports a delta write whose capture did not
// begin from a usable base.
var ErrRewardStakeCaptureUnusable = errors.New(
	"reward stake capture has no usable base",
)

type rewardStakeCaptureBaseRow struct {
	epoch       int64
	valid       bool
	baseEpoch   int64
	expiryEpoch int64
}

func (s *Store) rewardStakeCaptureBaseRow(
	ctx context.Context,
	db queryer,
) (rewardStakeCaptureBaseRow, bool, error) {
	var row rewardStakeCaptureBaseRow
	err := db.QueryRowContext(ctx,
		"SELECT epoch, valid, base_epoch, expiry_epoch FROM reward_stake_capture_base WHERE id = 1",
	).Scan(&row.epoch, &row.valid, &row.baseEpoch, &row.expiryEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	if err != nil {
		return row, false, fmt.Errorf("read reward stake capture base: %w", err)
	}
	return row, true, nil
}

// precedingStoredEpoch returns the epoch of the stored stake input set just
// below epoch, whichever form holds it, and whether that set is a delta set.
func (s *Store) precedingStoredEpoch(
	ctx context.Context,
	db queryer,
	epoch int64,
) (int64, bool, error) {
	var delta, full sql.NullInt64
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		"SELECT MAX(epoch) FROM reward_stake_input_epoch WHERE epoch < ?",
	), epoch).Scan(&delta); err != nil {
		return 0, false, fmt.Errorf("read reward stake input epochs: %w", err)
	}
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		"SELECT MAX(epoch) FROM reward_stake_input WHERE epoch < ?",
	), epoch).Scan(&full); err != nil {
		return 0, false, fmt.Errorf("read reward stake input epochs: %w", err)
	}
	if !delta.Valid {
		return 0, false, nil
	}
	if full.Valid && full.Int64 > delta.Int64 {
		return full.Int64, false, nil
	}
	return delta.Int64, true, nil
}

// usableCaptureBase returns the epoch the capture of epoch can be measured
// against and the gate epoch that capture read under, or false when it must
// read every credential: the last capture did not complete with a stored set,
// that set is not the immediately preceding one, or a set is already held at
// epoch or later.
func (s *Store) usableCaptureBase(
	ctx context.Context,
	db queryer,
	epoch int64,
) (int64, int64, bool, error) {
	row, ok, err := s.rewardStakeCaptureBaseRow(ctx, db)
	if err != nil || !ok || !row.valid {
		return 0, 0, false, err
	}
	preceding, delta, err := s.precedingStoredEpoch(ctx, db, epoch)
	if err != nil || !delta || preceding != row.epoch {
		return 0, 0, false, err
	}
	later, err := s.rewardStakeInputDeltaAfter(ctx, db, epoch-1)
	if err != nil || later {
		return 0, 0, false, err
	}
	return preceding, row.expiryEpoch, true, nil
}

// BeginRewardStakeCapture starts the stake capture of epoch under the CIP-0163
// gate expiryEpoch (zero for off). It returns what the capture reads in place
// of every credential, or nil when it must read every credential, and empties
// the dirty set: whatever changes after this call belongs to the next
// capture.
func (s *Store) BeginRewardStakeCapture(
	epoch uint64,
	expiryEpoch uint64,
	txn types.Txn,
) (*models.RewardStakeCaptureBase, error) {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	gate, err := checkedInt64(expiryEpoch)
	if err != nil {
		return nil, err
	}
	var base *models.RewardStakeCaptureBase
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			baseEpoch, baseGate, usable, err := s.usableCaptureBase(ctx, db, sqlEpoch)
			if err != nil {
				return err
			}
			recorded := int64(-1)
			if usable {
				base, err = s.readRewardStakeCaptureBase(
					ctx, db, baseEpoch, baseGate, gate,
				)
				if err != nil {
					return err
				}
				recorded = baseEpoch
			}
			if _, err := db.ExecContext(ctx,
				"DELETE FROM reward_stake_dirty"); err != nil {
				return fmt.Errorf("clear dirty reward stake credentials: %w", err)
			}
			if _, err := db.ExecContext(ctx,
				"DELETE FROM reward_stake_capture_base"); err != nil {
				return fmt.Errorf("reset reward stake capture base: %w", err)
			}
			if _, err := db.ExecContext(ctx, s.dialect.Rebind(
				"INSERT INTO reward_stake_capture_base (id, epoch, valid, base_epoch, expiry_epoch)"+
					" VALUES (1, ?, FALSE, ?, ?)",
			), sqlEpoch, recorded, gate); err != nil {
				return fmt.Errorf("record reward stake capture base: %w", err)
			}
			return nil
		},
	)
	if err != nil {
		return nil, fmt.Errorf("begin reward stake capture: %w", err)
	}
	return base, nil
}

// gateCounts reports whether a stake capture gated at gate (zero for off)
// counts an account with expiration exp, as the gated full read does.
func gateCounts(exp, gate int64) bool {
	return gate == 0 || exp == 0 || exp >= gate
}

func (s *Store) readRewardStakeCaptureBase(
	ctx context.Context,
	db queryer,
	baseEpoch int64,
	baseGate int64,
	gate int64,
) (*models.RewardStakeCaptureBase, error) {
	base := &models.RewardStakeCaptureBase{BaseEpoch: uint64(baseEpoch)} //nolint:gosec // non-negative
	pools, err := s.readPoolLiveStake(ctx, db, gate)
	if err != nil {
		return nil, err
	}
	hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
	if err != nil {
		return nil, err
	}
	dirty := stakeDirtyBatch{}
	if hasPending {
		pending, err := s.pendingRewardCreditTotals(ctx, db)
		if err != nil {
			return nil, err
		}
		refs := make([]models.StakeCredentialRef, 0, len(pending))
		for key := range pending {
			refs = append(refs, models.NewStakeCredentialRef(
				key[0], []byte(key[1:]),
			))
		}
		live, err := s.readLiveStakeRows(ctx, db, refs)
		if err != nil {
			return nil, err
		}
		for _, ref := range refs {
			dirty.add(ref)
			row, ok := live[ref.MapKey()]
			if !ok || !row.registered || len(row.pool) == 0 ||
				!gateCounts(row.exp, gate) {
				continue
			}
			entry := pools[string(row.pool)]
			if entry == nil {
				return nil, fmt.Errorf(
					"pool live stake has no row for pool %x",
					row.pool,
				)
			}
			credit := pending[ref.MapKey()]
			if entry.Stake > ^uint64(0)-credit {
				return nil, fmt.Errorf(
					"stake overflow for credential %d:%x", ref.Tag, ref.Key,
				)
			}
			entry.Stake += credit
			if row.total == 0 && credit > 0 {
				entry.Funded++
			}
		}
	}
	for _, entry := range pools {
		base.Pools = append(base.Pools, *entry)
	}
	dirtyRows, err := db.QueryContext(ctx,
		"SELECT credential_tag, staking_key FROM reward_stake_dirty")
	if err != nil {
		return nil, fmt.Errorf("read dirty reward stake credentials: %w", err)
	}
	if err := scanCredentialRefs(dirtyRows, dirty.add); err != nil {
		return nil, err
	}
	ownerRows, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT credential_tag, staking_key FROM reward_stake_input_span"+
			" WHERE owner = TRUE AND last_epoch = ?",
	), int64(rewardStakeInputOpenEpoch))
	if err != nil {
		return nil, fmt.Errorf("read owner reward stake spans: %w", err)
	}
	if err := scanCredentialRefs(ownerRows, dirty.add); err != nil {
		return nil, err
	}
	if err := s.addGateMoved(ctx, db, baseGate, gate, dirty.add); err != nil {
		return nil, err
	}
	base.Dirty = make([]models.StakeCredentialRef, 0, len(dirty))
	for _, ref := range dirty {
		base.Dirty = append(base.Dirty, ref)
	}
	return base, nil
}

// addGateMoved adds the accounts the gate at baseGate and the one at gate
// count differently: those with an expiration from the lower of the two up to
// the higher. Gate zero counts every account, as gate 1 does.
func (s *Store) addGateMoved(
	ctx context.Context,
	db queryer,
	baseGate int64,
	gate int64,
	add func(models.StakeCredentialRef),
) error {
	lo, hi := max(1, min(baseGate, gate)), max(1, max(baseGate, gate))
	if lo == hi {
		return nil
	}
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT credential_tag, staking_key FROM account"+
			" WHERE expiration_epoch >= ? AND expiration_epoch < ?",
	), lo, hi)
	if err != nil {
		return fmt.Errorf("read accounts expiring between capture gates: %w", err)
	}
	return scanCredentialRefs(rows, add)
}

// readPoolLiveStake reads each pool's stake, net of unfolded reward credits,
// from its pool_live_stake row, with its delegator and funded counts, less the
// pool_expiring_stake rows of the delegators the gate (zero for off) leaves
// out.
func (s *Store) readPoolLiveStake(
	ctx context.Context,
	db queryer,
	gate int64,
) (map[string]*models.RewardPoolLiveStake, error) {
	rows, err := db.QueryContext(ctx,
		"SELECT pool_key_hash, utxo_stake, reward_stake, delegators, funded"+
			" FROM pool_live_stake WHERE delegators > 0")
	if err != nil {
		return nil, fmt.Errorf("read pool live stake: %w", err)
	}
	defer rows.Close()
	pools := map[string]*models.RewardPoolLiveStake{}
	for rows.Next() {
		var pool []byte
		var utxo, reward, delegators, funded int64
		if err := rows.Scan(
			&pool, &utxo, &reward, &delegators, &funded,
		); err != nil {
			return nil, err
		}
		if utxo < 0 || reward < 0 || delegators < 0 || funded < 0 {
			return nil, fmt.Errorf(
				"pool live stake of pool %x is negative", pool,
			)
		}
		pools[string(pool)] = &models.RewardPoolLiveStake{
			PoolKeyHash: pool,
			Stake:       uint64(utxo) + uint64(reward), //nolint:gosec // non-negative, bounded by the supply
			Delegators:  uint64(delegators),
			Funded:      uint64(funded),
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if gate <= 1 {
		return pools, nil
	}
	expired, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT pool_key_hash, SUM(utxo_stake + reward_stake), SUM(delegators),"+
			" SUM(funded) FROM pool_expiring_stake WHERE expiration_epoch < ?"+
			" GROUP BY pool_key_hash",
	), gate)
	if err != nil {
		return nil, fmt.Errorf("read pool expiring stake: %w", err)
	}
	defer expired.Close()
	for expired.Next() {
		var pool []byte
		var stake, delegators, funded int64
		if err := expired.Scan(&pool, &stake, &delegators, &funded); err != nil {
			return nil, err
		}
		entry := pools[string(pool)]
		if entry == nil {
			if stake == 0 && delegators == 0 && funded == 0 {
				continue
			}
			return nil, fmt.Errorf(
				"pool expiring stake of pool %x has no pool live stake row", pool,
			)
		}
		if stake < 0 || delegators < 0 || funded < 0 ||
			uint64(stake) > entry.Stake || uint64(delegators) > entry.Delegators ||
			uint64(funded) > entry.Funded {
			return nil, fmt.Errorf(
				"pool expiring stake of pool %x exceeds its pool live stake", pool,
			)
		}
		entry.Stake -= uint64(stake)
		entry.Delegators -= uint64(delegators)
		entry.Funded -= uint64(funded)
		if entry.Delegators == 0 {
			delete(pools, string(pool))
		}
	}
	return pools, expired.Err()
}

func scanCredentialRefs(
	rows *sql.Rows,
	add func(models.StakeCredentialRef),
) error {
	defer rows.Close()
	for rows.Next() {
		var tag int64
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return err
		}
		add(models.NewStakeCredentialRef(uint8(tag), key)) //nolint:gosec // stored as a tag
	}
	return rows.Err()
}

type liveStakeRow struct {
	pool       []byte
	total      uint64
	registered bool
	// exp is the expiration_epoch of the credential's account, zero when it
	// has none.
	exp int64
}

// credentialRefsPredicate returns a predicate for refs, which must share one
// credential tag: an equality on the tag and a list on the key, which every
// dialect serves as seeks on the (credential_tag, staking_key) index.
func credentialRefsPredicate(
	tagColumn, keyColumn string,
	refs []models.StakeCredentialRef,
) (string, []any) {
	args := make([]any, 0, len(refs)+1)
	args = append(args, int64(refs[0].Tag))
	for _, ref := range refs {
		args = append(args, ref.Key)
	}
	return "(" + tagColumn + " = ? AND " + keyColumn + " IN (" +
		bindPlaceholders(len(refs)) + "))", args
}

// paddedCredentialRefsPredicate is credentialRefsPredicate with the key
// list padded with NULL, which matches no key, to the next power of two, at
// most limit, so one statement text serves every count up to its size.
func paddedCredentialRefsPredicate(
	tagColumn, keyColumn string,
	refs []models.StakeCredentialRef,
	limit int,
) (string, []any) {
	size := min(1<<bits.Len(uint(len(refs)-1)), max(limit, len(refs)))
	args := make([]any, 0, size+1)
	args = append(args, int64(refs[0].Tag))
	for _, ref := range refs {
		args = append(args, ref.Key)
	}
	for len(args) <= size {
		args = append(args, nil)
	}
	return "(" + tagColumn + " = ? AND " + keyColumn + " IN (" +
		bindPlaceholders(size) + "))", args
}

// chunkByTag splits refs into runs of at most size that share a credential
// tag.
func chunkByTag(
	refs []models.StakeCredentialRef,
	size int,
) [][]models.StakeCredentialRef {
	byTag := map[uint8][]models.StakeCredentialRef{}
	for _, ref := range refs {
		byTag[ref.Tag] = append(byTag[ref.Tag], ref)
	}
	var out [][]models.StakeCredentialRef
	for tag := range 256 {
		group := byTag[uint8(tag)] //nolint:gosec // bounded by the loop
		for start := 0; start < len(group); start += size {
			out = append(out, group[start:min(start+size, len(group))])
		}
	}
	return out
}

func (s *Store) credentialChunk() int {
	return max(1, min(500, s.dialect.ParameterLimit()-2))
}

// readLiveStakeRows returns the stored reward_live_stake rows of refs, keyed
// by MapKey.
func (s *Store) readLiveStakeRows(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string]liveStakeRow, error) {
	ret := make(map[string]liveStakeRow, len(refs))
	chunk := s.credentialChunk()
	for _, part := range chunkByTag(refs, chunk) {
		if err := s.readLiveStakeChunk(ctx, db, part, ret); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

func (s *Store) readLiveStakeChunk(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	into map[string]liveStakeRow,
) error {
	predicate, args := credentialRefsPredicate(
		"r.credential_tag", "r.staking_key", refs,
	)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		"SELECT r.credential_tag, r.staking_key, r.pool_key_hash, r.total_stake,"+
			" r.registered, COALESCE(a.expiration_epoch, 0)"+
			" FROM reward_live_stake r LEFT JOIN account a"+
			" ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key"+
			" WHERE "+predicate,
	), args...)
	if err != nil {
		return fmt.Errorf("read reward live stake rows: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var tag int64
		var key []byte
		var row liveStakeRow
		var total string
		if err := rows.Scan(&tag, &key, &row.pool, &total, &row.registered, &row.exp); err != nil {
			return err
		}
		if row.total, err = parseUint64("live stake", total); err != nil {
			return err
		}
		into[models.NewStakeCredentialRef(uint8(tag), key).MapKey()] = row //nolint:gosec // stored as a tag
	}
	return rows.Err()
}

// GetLiveStakeInputsForCredentials returns the stake input of each of refs
// that is registered and delegated: the rows GetLiveStakeInputsForPools
// returns for the pools they name, with unfolded reward credits counted.
//
// With the CIP-0163 gate expiryEpoch nonzero it leaves out the credentials
// whose account expired before it, as that read does.
func (s *Store) GetLiveStakeInputsForCredentials(
	refs []models.StakeCredentialRef,
	expiryEpoch uint64,
	txn types.Txn,
) ([]*models.RewardStakeInput, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	gate, err := checkedInt64(expiryEpoch)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetLiveStakeInputsForCredentials: %w", err)
	}
	live, err := s.readLiveStakeRows(ctx, db, refs)
	if err != nil {
		return nil, fmt.Errorf("GetLiveStakeInputsForCredentials: %w", err)
	}
	var pending map[string]uint64
	hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("GetLiveStakeInputsForCredentials: %w", err)
	}
	if hasPending {
		// One grouped pass costs a scan of the unfolded credits; a point
		// subquery per credential costs a probe each.
		if len(refs) < liveStakeGroupedPendingMinPools {
			pending, err = s.pendingRewardCreditTotalsFor(ctx, db, refs)
		} else {
			pending, err = s.pendingRewardCreditTotals(ctx, db)
		}
		if err != nil {
			return nil, fmt.Errorf("GetLiveStakeInputsForCredentials: %w", err)
		}
	}
	ret := make([]*models.RewardStakeInput, 0, len(live))
	for _, ref := range refs {
		row, ok := live[ref.MapKey()]
		if !ok || !row.registered || len(row.pool) == 0 ||
			!gateCounts(row.exp, gate) {
			continue
		}
		stake := row.total
		if credit, ok := pending[ref.MapKey()]; ok {
			if stake > ^uint64(0)-credit {
				return nil, fmt.Errorf(
					"GetLiveStakeInputsForCredentials: stake overflow for credential %d:%x",
					ref.Tag, ref.Key,
				)
			}
			stake += credit
		}
		ret = append(ret, &models.RewardStakeInput{
			PoolKeyHash:   row.pool,
			StakingKey:    append([]byte(nil), ref.Key...),
			CredentialTag: ref.Tag,
			Stake:         types.Uint64(stake),
			Registered:    true,
		})
	}
	return ret, nil
}

// pendingRewardCreditTotalsFor totals the unfolded credits of refs.
func (s *Store) pendingRewardCreditTotalsFor(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string]uint64, error) {
	ret := make(map[string]uint64)
	for _, ref := range refs {
		var raw sql.NullString
		if err := db.QueryRowContext(ctx, s.dialect.Rebind(
			"SELECT CAST("+s.pendingRewardCreditSubquery("?", "?")+" AS "+
				s.pendingCreditCastType()+")",
		), int64(ref.Tag), ref.Key).Scan(&raw); err != nil {
			return nil, fmt.Errorf("get pending reward credit: %w", err)
		}
		if !raw.Valid || raw.String == "" {
			continue
		}
		amount, err := parseUint64("pending reward credit", raw.String)
		if err != nil {
			return nil, err
		}
		if amount > 0 {
			ret[ref.MapKey()] = amount
		}
	}
	return ret, nil
}

// GetLivePoolDelegators returns the registered credentials whose live row
// names one of pools.
func (s *Store) GetLivePoolDelegators(
	pools [][]byte,
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	if len(pools) == 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetLivePoolDelegators: %w", err)
	}
	var ret []models.StakeCredentialRef
	chunk := max(1, s.dialect.ParameterLimit())
	for start := 0; start < len(pools); start += chunk {
		part := pools[start:min(start+chunk, len(pools))]
		args := make([]any, len(part))
		for i, pool := range part {
			args[i] = pool
		}
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(
			"SELECT credential_tag, staking_key FROM reward_live_stake"+
				" WHERE registered = TRUE AND pool_key_hash IN ("+
				bindPlaceholders(len(part))+")",
		), args...)
		if err != nil {
			return nil, fmt.Errorf("GetLivePoolDelegators: %w", err)
		}
		if err := scanCredentialRefs(rows, func(ref models.StakeCredentialRef) {
			ret = append(ret, ref)
		}); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// GetOpenRewardStakeInputs returns the stored stake inputs of refs in the
// current set: the rows of the latest stored epoch.
func (s *Store) GetOpenRewardStakeInputs(
	refs []models.StakeCredentialRef,
	txn types.Txn,
) ([]*models.RewardStakeInput, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetOpenRewardStakeInputs: %w", err)
	}
	open, err := s.openRewardStakeInputSpansFor(ctx, db, refs)
	if err != nil {
		return nil, err
	}
	ret := make([]*models.RewardStakeInput, 0, len(open))
	for _, ref := range refs {
		span, ok := open[ref.MapKey()]
		if !ok {
			continue
		}
		stake, err := parseUint64("reward stake input", span.stake)
		if err != nil {
			return nil, err
		}
		ret = append(ret, &models.RewardStakeInput{
			PoolKeyHash:   span.poolKeyHash,
			StakingKey:    append([]byte(nil), ref.Key...),
			CredentialTag: ref.Tag,
			Stake:         types.Uint64(stake),
			Owner:         span.owner,
			Registered:    span.registered,
		})
	}
	return ret, nil
}

// openRewardStakeInputSpansFor is openRewardStakeInputSpans for refs only,
// keyed by MapKey.
func (s *Store) openRewardStakeInputSpansFor(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) (map[string]rewardStakeInputSpan, error) {
	ret := make(map[string]rewardStakeInputSpan, len(refs))
	chunk := s.credentialChunk()
	for _, part := range chunkByTag(refs, chunk) {
		if err := s.readOpenSpanChunk(ctx, db, part, ret); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// openSpanReadSQL selects the open spans of the credentials predicate names.
// The open sentinel is a literal, not a bind: SQLite matches a partial index
// to a query only when the query states the index's WHERE term verbatim.
// idx_reward_stake_input_span_open holds just the open spans, so the read
// visits no closed span however much history a credential has. Without the
// hint the planner can pick idx_reward_stake_input_span_last_pool_first on the
// sentinel and scan every open span instead of seeking the credentials.
func (s *Store) openSpanReadSQL(predicate string) string {
	table := "reward_stake_input_span"
	if s.dialect.Name() == "sqlite" {
		table += " INDEXED BY idx_reward_stake_input_span_open"
	}
	return "SELECT id, pool_key_hash, credential_tag, staking_key, stake," +
		" owner, registered FROM " + table + " WHERE " + predicate +
		" AND last_epoch = " + strconv.FormatInt(rewardStakeInputOpenEpoch, 10)
}

func (s *Store) readOpenSpanChunk(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	into map[string]rewardStakeInputSpan,
) error {
	predicate, args := credentialRefsPredicate(
		"credential_tag", "staking_key", refs,
	)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(
		s.openSpanReadSQL(predicate),
	), args...)
	if err != nil {
		return fmt.Errorf("read open reward stake input spans: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var span rewardStakeInputSpan
		var tag int64
		var key []byte
		if err := rows.Scan(
			&span.id, &span.poolKeyHash, &tag, &key, &span.stake,
			&span.owner, &span.registered,
		); err != nil {
			return err
		}
		into[models.NewStakeCredentialRef(uint8(tag), key).MapKey()] = span //nolint:gosec // stored as a tag
	}
	return rows.Err()
}

// SaveRewardStakeInputDelta stores the stake input set of epoch as the set of
// the capture's base epoch changed at candidates: each candidate's value is
// its row in inputs, or nothing when inputs has none, and every other
// credential keeps its stored value. The spans of excludedPools are closed
// whole. It fails with ErrRewardStakeCaptureUnusable when the capture did not
// begin from a usable base.
func (s *Store) SaveRewardStakeInputDelta(
	epoch uint64,
	capturedSlot uint64,
	boundarySlot uint64,
	inputs []*models.RewardStakeInput,
	candidates []models.StakeCredentialRef,
	excludedPools [][]byte,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlCaptured, err := checkedInt64(capturedSlot)
	if err != nil {
		return err
	}
	sqlBoundary, err := checkedInt64(boundarySlot)
	if err != nil {
		return err
	}
	for _, input := range inputs {
		if input == nil {
			return errors.New("save reward stake input delta: input is nil")
		}
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.saveRewardStakeInputDelta(
				ctx, db, sqlEpoch, sqlCaptured, sqlBoundary, inputs,
				candidates, excludedPools,
			)
		},
	)
	if err != nil {
		return fmt.Errorf("save reward stake input delta: %w", err)
	}
	return nil
}

func (s *Store) saveRewardStakeInputDelta(
	ctx context.Context,
	db queryer,
	epoch int64,
	capturedSlot int64,
	boundarySlot int64,
	inputs []*models.RewardStakeInput,
	candidates []models.StakeCredentialRef,
	excludedPools [][]byte,
) error {
	row, ok, err := s.rewardStakeCaptureBaseRow(ctx, db)
	if err != nil {
		return err
	}
	if !ok || row.epoch != epoch || row.baseEpoch < 0 {
		return ErrRewardStakeCaptureUnusable
	}
	preceding, delta, err := s.precedingStoredEpoch(ctx, db, epoch)
	if err != nil {
		return err
	}
	later, err := s.rewardStakeInputDeltaAfter(ctx, db, epoch-1)
	if err != nil {
		return err
	}
	if !delta || preceding != row.baseEpoch || later {
		return ErrRewardStakeCaptureUnusable
	}
	prior, found, err := s.rewardStakeInputSetMark(ctx, db, row.baseEpoch)
	if err != nil {
		return err
	}
	if !found {
		return ErrRewardStakeCaptureUnusable
	}
	desired := make(map[string]*models.RewardStakeInput, len(inputs))
	for _, input := range inputs {
		desired[models.NewStakeCredentialRef(
			input.CredentialTag, input.StakingKey,
		).MapKey()] = input
	}
	keys := stakeDirtyBatch{}
	for _, ref := range candidates {
		keys.add(ref)
	}
	if len(excludedPools) > 0 {
		open, err := s.openRewardStakeInputSpans(ctx, db)
		if err != nil {
			return err
		}
		excluded := make(map[string]struct{}, len(excludedPools))
		for _, pool := range excludedPools {
			excluded[string(pool)] = struct{}{}
		}
		for key, span := range open {
			if _, ok := excluded[string(span.poolKeyHash)]; ok {
				keys.add(models.NewStakeCredentialRef(
					key[0], []byte(key[1:]),
				))
			}
		}
	}
	refs := make([]models.StakeCredentialRef, 0, len(keys))
	for _, ref := range keys {
		refs = append(refs, ref)
	}
	// Map order scatters the historical credential index's leaf access.
	// Keep neighboring credentials together for both reads and span writes.
	slices.SortFunc(refs, func(a, b models.StakeCredentialRef) int {
		if a.Tag != b.Tag {
			return int(a.Tag) - int(b.Tag)
		}
		return bytes.Compare(a.Key, b.Key)
	})
	if err := s.deleteRewardStakeInputEpoch(ctx, db, epoch); err != nil {
		return err
	}
	if err := s.undoRewardStakeInputDeltaFrom(ctx, db, epoch); err != nil {
		return err
	}
	var open map[string]rewardStakeInputSpan
	if int64(len(refs)) >= prior.rowCount {
		// The candidates may name every open credential (credential tags are 0
		// or 1, so both span keys agree). One pass over the
		// open spans then replaces a keyed seek per credential, which on a
		// long span history touches pages far apart. The map may hold spans
		// of credentials that are not candidates; the loop below reads only
		// candidates.
		open, err = s.openRewardStakeInputSpans(ctx, db)
	} else {
		open, err = s.openRewardStakeInputSpansFor(ctx, db, refs)
	}
	if err != nil {
		return err
	}
	var closeIDs []int64
	var write []*models.RewardStakeInput
	count := prior.rowCount
	for _, ref := range refs {
		key := ref.MapKey()
		want := desired[key]
		span, hasSpan := open[key]
		switch {
		case want == nil && hasSpan:
			closeIDs = append(closeIDs, span.id)
			count--
		case want != nil && !hasSpan:
			write = append(write, want)
			count++
		case want != nil && !span.equals(want):
			closeIDs = append(closeIDs, span.id)
			write = append(write, want)
		}
	}
	if err := s.closeRewardStakeInputSpans(ctx, db, closeIDs, epoch-1); err != nil {
		return err
	}
	if err := s.insertRewardStakeInputSpans(ctx, db, epoch, write); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, s.dialect.Rebind(
		`INSERT INTO reward_stake_input_epoch
(epoch, captured_slot, boundary_slot, row_count) VALUES (?, ?, ?, ?)`,
	), epoch, capturedSlot, boundarySlot, count); err != nil {
		return fmt.Errorf("insert reward stake input epoch: %w", err)
	}
	return nil
}

// FinalizeRewardStakeCapture marks the stored stake inputs of epoch as the
// base of the next capture when valid, and records as dirty sticky and every
// credential with unfolded reward credits: the credentials whose stake input
// this capture formed from something other than their live row, which can
// change with no row write.
func (s *Store) FinalizeRewardStakeCapture(
	epoch uint64,
	valid bool,
	sticky []models.StakeCredentialRef,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			batch := stakeDirtyBatch{}
			for _, ref := range sticky {
				batch.add(ref)
			}
			hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
			if err != nil {
				return err
			}
			if hasPending {
				pending, err := s.pendingRewardCreditTotals(ctx, db)
				if err != nil {
					return err
				}
				for key := range pending {
					batch.add(models.NewStakeCredentialRef(key[0], []byte(key[1:])))
				}
			}
			if err := s.drepPower().flushStakeDirty(ctx, db, batch); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, s.dialect.Rebind(
				"UPDATE reward_stake_capture_base SET valid = ? WHERE epoch = ?",
			), valid, sqlEpoch); err != nil {
				return fmt.Errorf("finalize reward stake capture: %w", err)
			}
			return nil
		},
	)
}
