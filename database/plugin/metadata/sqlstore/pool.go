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

//nolint:gosec,rowserrcheck,sqlclosecheck // SQL INTEGER mappings preserve the unsigned domain API; cursors are explicitly closed before dependent queries.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// poolRegistrationID returns the existing registration for the unique
// (pool, slot, certificate, registration index) key after an idempotent
// INSERT ... DO NOTHING.
// Keeping this lookup in one place ensures import and certificate paths
// preserve the first-write-wins behavior consistently across dialects.
func poolRegistrationID(
	ctx context.Context,
	db queryer,
	poolID int64,
	slot uint64,
	certificateID uint,
	registrationIndex uint,
) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, `-- name: GetPoolRegistrationIDByKey :one
SELECT id FROM pool_registration
WHERE pool_id = ? AND added_slot = ? AND certificate_id = ?
  AND registration_index = ?`,
		poolID,
		slot,
		certificateID,
		registrationIndex,
	).Scan(&id)
	return id, err
}

const poolRegistrationInsertSQL = `-- name: InsertPoolRegistration :one
INSERT INTO pool_registration (
    margin, metadata_url, vrf_key_hash, pool_key_hash, reward_account,
    reward_account_credential_tag, metadata_hash, pledge, cost,
    certificate_id, registration_index, pool_id, added_slot,
    deposit_amount, deposit_held,
    leios_key_public, leios_key_possession_proof,
    leios_key_registration_age_unknown, leios_key_registration_epoch,
    metadata_present
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (pool_id, added_slot, certificate_id, registration_index) DO NOTHING
RETURNING id`

// insertPoolRegistration is shared by genesis/import and certificate paths so
// conflict semantics cannot diverge. Registrations are first-write-wins for
// the unique (pool, slot, certificate, registration index) key; a duplicate
// returns the existing row ID. Synthetic imports use certificate zero and
// stable indexes for current and staged parameters, so replay resolves each
// row separately. The one exception is metadata_present: a duplicate whose
// metadataPresent is known records it on an existing row written before the
// presence migration, whose flag is NULL, as both callers rewrite the row's
// relays with their port presence. A known stored flag is never changed.
func insertPoolRegistration(
	ctx context.Context,
	db queryer,
	values []any,
	poolID int64,
	slot uint64,
	certificateID uint,
	registrationIndex uint,
	metadataPresent *bool,
) (int64, error) {
	id, err := queryReturnedID(ctx, db, poolRegistrationInsertSQL, values...)
	if !errors.Is(err, sql.ErrNoRows) {
		return id, err
	}
	id, err = poolRegistrationID(
		ctx, db, poolID, slot, certificateID, registrationIndex,
	)
	if err != nil || metadataPresent == nil {
		return id, err
	}
	if _, err := db.ExecContext(ctx, `-- name: SetPoolRegistrationMetadataPresent :exec
UPDATE pool_registration SET metadata_present = ?
WHERE id = ? AND metadata_present IS NULL`,
		*metadataPresent, id,
	); err != nil {
		return 0, fmt.Errorf("record pool registration metadata presence: %w", err)
	}
	return id, nil
}

// poolCertPosition is a pool certificate's position on the chain: the slot it
// was added at, the block index of its transaction, and its index within that
// transaction's certificate sequence. cert_index resets per transaction, so
// block_index is required to order two certificates inside one block.
type poolCertPosition struct {
	slot       uint64
	blockIndex uint64
	certIndex  uint64
}

func (p poolCertPosition) before(other poolCertPosition) bool {
	if p.slot != other.slot {
		return p.slot < other.slot
	}
	if p.blockIndex != other.blockIndex {
		return p.blockIndex < other.blockIndex
	}
	return p.certIndex < other.certIndex
}

// poolPositionPredicate matches the pool certificate rows strictly before a
// position, and returns the bind arguments for it. The joined block and
// certificate indexes are NULL for a synthesized row with no certs row, which
// is why both sides COALESCE to zero.
func poolPositionPredicate(
	table string,
	at poolCertPosition,
	blockIndex string,
) (string, []any) {
	args := []any{
		at.slot,
		at.slot, at.blockIndex,
		at.slot, at.blockIndex, at.certIndex,
	}
	return `(
      ` + table + `.added_slot < ?
      OR (` + table + `.added_slot = ?
          AND ` + blockIndex + ` < ?)
      OR (` + table + `.added_slot = ?
          AND ` + blockIndex + ` = ?
          AND COALESCE(c.cert_index, 0) < ?)
  )`, args
}

const poolRegistrationBlockIndex = `COALESCE((
    SELECT tx.block_index FROM applied_transaction tx WHERE tx.tx_id = c.transaction_id
), 0)`

// poolRegistrationDepositHeld returns the deposit the pool registration being
// written at `at` retains, given the `charged` amount the block era's
// certificate deposit function computed from the protocol parameters in force
// at that slot.
//
// cardano-ledger's POOL rule charges a pool deposit only when the pool is not
// already registered (Shelley Rules/Pool.hs: the not-in-poolParams branch
// inserts into psDeposits; the re-registration branch updates
// psFutureStakePoolParams and cancels any pending retirement, leaving
// psDeposits untouched). POOLREAP later refunds psDeposits. So the refundable
// amount belongs to the registration that paid it, and every re-registration
// on top of a still-registered pool carries that amount forward unchanged --
// which is what makes a poolDeposit parameter change between a pool's first
// and last registration value-neutral instead of minting or burning the
// difference at the retirement boundary.
//
// The pool stops being registered when its retirement is reaped, at the
// boundary into the epoch its retirement certificate names. A registration
// after that reap is a first registration again and pays the deposit in force
// at its own slot. A registration while a retirement is still pending cancels
// it and pays nothing.
//
// Only rows strictly before `at` are read, so the value is a function of the
// chain up to this certificate: a rollback that deletes later rows and a
// replay that rewrites them reproduce the same held amount, and a restart
// reads it back from the column.
//
// A nil `charged` means the era's deposit function could not compute an
// amount, and a nil return carries that through so the column stores NULL
// rather than an authoritative zero. A carried-forward amount
// may also be unknown when both deposit columns on the earlier row are NULL;
// preserve that absence rather than turning unknown into zero.
func poolRegistrationDepositHeld(
	ctx context.Context,
	db queryer,
	poolID int64,
	at poolCertPosition,
	charged *uint64,
	executionSlot uint64,
) (*uint64, error) {
	previous, found, err := latestPoolRegistrationBefore(ctx, db, poolID, at)
	if err != nil {
		return nil, err
	}
	if !found {
		// Nothing earlier to hold a deposit: this registration pays it.
		return charged, nil
	}
	retirement, found, err := latestPoolRetirementBefore(ctx, db, poolID, at)
	if err != nil {
		return nil, err
	}
	if !found || retirement.position.before(previous.position) {
		// The pool has never been retired, or the retirement was already
		// cancelled by the registration whose held amount this reads, so no
		// reap can have returned that deposit. A tie goes to the retirement,
		// the same way GetPoolsRetiringAtEpoch resolves it: two certificate
		// rows cannot share a position, but a Mithril import's synthesized
		// registration and its retirement tombstone both sit at the snapshot
		// slot with no certs join to separate them, and the tombstone is what
		// says the pool is gone.
		return previous.held, nil
	}
	epoch, resolved, err := epochAtSlot(ctx, db, executionSlot)
	if err != nil {
		return nil, err
	}
	if !resolved {
		// Without epoch data the reap cannot be placed. Charging the
		// registration is the pre-change behavior (the refund read the latest
		// registration's own deposit), so an unresolvable epoch cannot change
		// the refund relative to a node that never had this column.
		return charged, nil
	}
	if epoch >= retirement.epoch {
		// The reap has happened: the earlier deposit was already refunded to
		// the reward account or the treasury, and this registration pays a new
		// one at the parameters in force now.
		return charged, nil
	}
	// Retirement still pending at this slot: this registration cancels it and
	// the pool keeps holding the earlier deposit.
	return previous.held, nil
}

type poolRegistrationDepositRow struct {
	position poolCertPosition
	held     *uint64
}

func latestPoolRegistrationBefore(
	ctx context.Context,
	db queryer,
	poolID int64,
	at poolCertPosition,
) (poolRegistrationDepositRow, bool, error) {
	predicate, args := poolPositionPredicate(
		"pr", at, poolRegistrationBlockIndex,
	)
	var (
		row       poolRegistrationDepositRow
		held      sql.NullString
		charged   sql.NullString
		blockIdx  int64
		certIdx   int64
		addedSlot int64
	)
	err := db.QueryRowContext(ctx, `-- name: GetLatestPoolRegistrationBefore :one
SELECT pr.deposit_held, pr.deposit_amount, pr.added_slot,
       `+poolRegistrationBlockIndex+`, COALESCE(c.cert_index, 0)
FROM pool_registration pr
LEFT JOIN certs c ON c.id = pr.certificate_id
WHERE pr.pool_id = ?
  AND `+predicate+`
ORDER BY pr.added_slot DESC, `+poolRegistrationBlockIndex+` DESC,
         COALESCE(c.cert_index, 0) DESC, pr.registration_index DESC
LIMIT 1`,
		append([]any{poolID}, args...)...,
	).
		Scan(&held, &charged, &addedSlot, &blockIdx, &certIdx)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	if err != nil {
		return row, false, fmt.Errorf(
			"pool registration deposit held: read previous registration: %w",
			err,
		)
	}
	// A row written before the deposit_held column existed falls back to its
	// own deposit_amount, the same rule the v12 backfill applies, so an
	// interrupted or skipped backfill still reproduces the pre-change refund
	// instead of collapsing the held amount to zero.
	source := held
	if !source.Valid {
		source = charged
	}
	value, err := parseNullableUint64("pool registration deposit held", source)
	if err != nil {
		return row, false, err
	}
	row.held = value
	row.position = poolCertPosition{
		slot:       uint64(addedSlot),
		blockIndex: uint64(blockIdx),
		certIndex:  uint64(certIdx),
	}
	return row, true, nil
}

type poolRetirementPositionRow struct {
	position poolCertPosition
	epoch    uint64
}

func latestPoolRetirementBefore(
	ctx context.Context,
	db queryer,
	poolID int64,
	at poolCertPosition,
) (poolRetirementPositionRow, bool, error) {
	predicate, args := poolPositionPredicate(
		"rt", at, "COALESCE(t.block_index, 0)",
	)
	var (
		row       poolRetirementPositionRow
		epoch     int64
		addedSlot int64
		blockIdx  int64
		certIdx   int64
	)
	// Synthetic reconcile/bootstrap retirements (certificate_id = 0) sort ahead
	// of certificate-backed rows at the same slot, matching
	// GetActivePoolKeyHashesAtSlot: they carry no certs join, so their
	// COALESCE'd indexes would otherwise lose the tie and leave a
	// snapshot-retired pool looking still-registered.
	err := db.QueryRowContext(ctx, `-- name: GetLatestPoolRetirementBefore :one
SELECT rt.epoch, rt.added_slot,
       COALESCE(t.block_index, 0), COALESCE(c.cert_index, 0)
FROM pool_retirement rt
LEFT JOIN certs c ON c.id = rt.certificate_id
LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
WHERE rt.pool_id = ?
  AND `+predicate+`
ORDER BY rt.added_slot DESC,
         CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
         COALESCE(t.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC
LIMIT 1`,
		append([]any{poolID}, args...)...,
	).Scan(&epoch, &addedSlot, &blockIdx, &certIdx)
	if errors.Is(err, sql.ErrNoRows) {
		return row, false, nil
	}
	if err != nil {
		return row, false, fmt.Errorf(
			"pool registration deposit held: read previous retirement: %w",
			err,
		)
	}
	row.epoch = uint64(epoch)
	row.position = poolCertPosition{
		slot:       uint64(addedSlot),
		blockIndex: uint64(blockIdx),
		certIndex:  uint64(certIdx),
	}
	return row, true, nil
}

// epochAtSlot resolves the persisted epoch containing slot. It reports
// resolved=false rather than an error when the epoch table cannot place the
// slot -- no row starts at or before it, or the nearest row ends before it --
// because a pool registration write must not fail on missing epoch bookkeeping.
func epochAtSlot(
	ctx context.Context,
	db queryer,
	slot uint64,
) (uint64, bool, error) {
	var epoch, startSlot, length sql.NullInt64
	err := db.QueryRowContext(ctx, `-- name: GetEpochAtSlot :one
SELECT epoch_id, start_slot, length_in_slots
FROM epoch
WHERE start_slot <= ?
ORDER BY start_slot DESC
LIMIT 1`,
		slot,
	).Scan(&epoch, &startSlot, &length)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("epoch at slot %d: %w", slot, err)
	}
	if !epoch.Valid || !startSlot.Valid || !length.Valid {
		return 0, false, nil
	}
	if slot >= uint64(startSlot.Int64+length.Int64) {
		return 0, false, nil
	}
	return uint64(epoch.Int64), true, nil
}

func (s *Store) ImportPool(
	pool *models.Pool,
	registration *models.PoolRegistration,
	txn types.Txn,
) error {
	if pool == nil {
		return errors.New("import pool: pool is nil")
	}
	if registration == nil {
		return errors.New("import pool: registration is nil")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			margin := nullableRat(pool.Margin)
			id, err := queryReturnedID(ctx, db, `
INSERT INTO pool (
    margin, pool_key_hash, vrf_key_hash, reward_account,
    latest_op_cert_sequence, reward_account_credential_tag, pledge, cost,
    leios_key_public, leios_key_possession_proof
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (pool_key_hash) DO UPDATE SET
    vrf_key_hash = excluded.vrf_key_hash,
    pledge = excluded.pledge,
    cost = excluded.cost,
    margin = excluded.margin,
    reward_account = excluded.reward_account,
    reward_account_credential_tag =
        excluded.reward_account_credential_tag,
    leios_key_public = excluded.leios_key_public,
    leios_key_possession_proof = excluded.leios_key_possession_proof
RETURNING id`,
				margin,
				pool.PoolKeyHash,
				pool.VrfKeyHash,
				pool.RewardAccount,
				encodeOpCertSequence(pool.LatestOpCertSequence),
				pool.RewardAccountCredentialTag,
				decimalUint64(pool.Pledge),
				decimalUint64(pool.Cost),
				nullBytes(pool.LeiosKeyPublic),
				nullBytes(pool.LeiosKeyPossessionProof),
			)
			if err != nil {
				return fmt.Errorf("import pool: %w", err)
			}
			pool.ID = uint(id)
			registration.PoolID = pool.ID
			registrationID, err := insertPoolRegistration(ctx, db, []any{
				nullableRat(registration.Margin),
				registration.MetadataUrl,
				registration.VrfKeyHash,
				registration.PoolKeyHash,
				registration.RewardAccount,
				registration.RewardAccountCredentialTag,
				registration.MetadataHash,
				decimalUint64(registration.Pledge),
				decimalUint64(registration.Cost),
				registration.CertificateID,
				registration.RegistrationIndex,
				registration.PoolID,
				registration.AddedSlot,
				decimalUint64(registration.DepositAmount),
				// An import's recorded deposit is the amount the source says
				// the pool is holding: `ledgerstate` reads it out of the
				// snapshot's PState deposit map, genesis uses poolDeposit,
				// and reconcile tombstones record none. Charged and held are
				// therefore the same figure here -- there is no earlier
				// registration in this database to carry a held amount forward
				// from, because an import writes no certificate history.
				decimalUint64(registration.DepositAmount),
				nullBytes(registration.LeiosKeyPublic),
				nullBytes(registration.LeiosKeyPossessionProof),
				registration.LeiosKeyRegistrationAgeUnknown,
				registration.LeiosKeyRegistrationEpoch,
				registration.MetadataPresent,
			}, int64(registration.PoolID), registration.AddedSlot,
				registration.CertificateID, registration.RegistrationIndex,
				registration.MetadataPresent)
			if err != nil {
				return fmt.Errorf("import pool registration: %w", err)
			}
			registration.ID = uint(registrationID)
			if err := refreshPoolCurrentState(
				ctx, db, [][]byte{registration.PoolKeyHash, pool.PoolKeyHash},
			); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
DELETE FROM pool_registration_owner WHERE pool_registration_id = ?`,
				registrationID,
			); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
DELETE FROM pool_registration_relay WHERE pool_registration_id = ?`,
				registrationID,
			); err != nil {
				return err
			}
			for i := range registration.Owners {
				owner := &registration.Owners[i]
				owner.PoolID = pool.ID
				owner.PoolRegistrationID = registration.ID
				ownerID, err := queryReturnedID(ctx, db, `
INSERT INTO pool_registration_owner (
    key_hash, pool_registration_id, pool_id
) VALUES (?, ?, ?) RETURNING id`,
					owner.KeyHash,
					owner.PoolRegistrationID,
					owner.PoolID,
				)
				if err != nil {
					return err
				}
				owner.ID = uint(ownerID)
			}
			for i := range registration.Relays {
				relay := &registration.Relays[i]
				relay.PoolID = pool.ID
				relay.PoolRegistrationID = registration.ID
				relayID, err := queryReturnedID(ctx, db, `
INSERT INTO pool_registration_relay (
    ipv4, ipv6, relay_type, hostname, pool_registration_id, pool_id, port,
    port_present
) VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id`,
					netIPValue(relay.Ipv4),
					netIPValue(relay.Ipv6),
					relay.Type,
					relay.Hostname,
					relay.PoolRegistrationID,
					relay.PoolID,
					relay.Port,
					relay.PortPresent,
				)
				if err != nil {
					return err
				}
				relay.ID = uint(relayID)
			}
			return nil
		},
	)
}

func (s *Store) GetPool(
	poolKeyHash lcommon.PoolKeyHash,
	includeInactive bool,
	txn types.Txn,
) (*models.Pool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	pool, err := scanPoolOrNil(scanPool(s.queryRowCached(
		ctx, db, poolByKeyHashQuery, poolKeyHash.Bytes(),
	)))
	if err != nil || pool == nil {
		return pool, err
	}
	if err := s.loadPoolAssociations(ctx, db, pool, true); err != nil {
		return nil, err
	}
	if !includeInactive {
		return s.activePoolOrNil(ctx, db, pool)
	}
	return pool, nil
}

// GetPoolByVrfKeyHash returns the pool that currently claims the given VRF
// key hash as of the given epoch's start slot, or nil if no active pool
// claims it.
//
// This method backs LedgerView.IsVrfKeyInUse and returns only the registration
// effective in psStakePools for the view's epoch. GetFuturePoolByVrfKeyHash
// exposes the latest deferred same-epoch registration separately.
//
// Retirement precedence (a later re-registration can cancel an earlier
// retirement, and an already-effective retirement invalidates a
// registration that predates it) is resolved against epochStartSlot's own
// epoch, mirroring GetActivePoolKeyHashesAtSlot's precedence rule --
// deliberately NOT against the live tip (activePoolOrNil's contract): a
// pool that retired, and later submitted a fresh registration for a
// DIFFERENT key, un-retires via that new registration (cardano-ledger
// treats it as a first registration, not a deferred re-registration,
// since the pool had left psStakePools). Checking retirement against
// "now" rather than epochStartSlot let that pool's stale, pre-retirement
// registration for its OLD key still resolve as active_owner here,
// reporting the old key in use when the pool no longer holds it --
// reintroducing this method's own bug class (caught in review;
// TestGetPoolByVrfKeyHashFreesKeyAfterRetirementThenDifferentKeyReRegistration).
func (s *Store) GetPoolByVrfKeyHash(
	vrfKeyHash []byte,
	epochStartSlot uint64,
	txn types.Txn,
) (*models.Pool, error) {
	return s.getPoolByRegistrationKey(
		vrfKeyHash, "vrf_key_hash", epochStartSlot, false, txn,
	)
}

// GetFuturePoolByVrfKeyHash returns the latest deferred same-epoch owner of a
// VRF key, excluding a pool's first registration because it is effective
// immediately.
func (s *Store) GetFuturePoolByVrfKeyHash(
	vrfKeyHash []byte,
	epochStartSlot uint64,
	txn types.Txn,
) (*models.Pool, error) {
	return s.getPoolByRegistrationKey(
		vrfKeyHash, "vrf_key_hash", epochStartSlot, true, txn,
	)
}

// GetPoolByLeiosKey retrieves the active pool that claims a BLS public key.
func (s *Store) GetPoolByLeiosKey(
	publicKey []byte,
	epochStartSlot uint64,
	txn types.Txn,
) (*models.Pool, error) {
	return s.getPoolByRegistrationKey(
		publicKey, "leios_key_public", epochStartSlot, false, txn,
	)
}

// GetFuturePoolByLeiosKey retrieves the pool whose deferred parameters claim
// a BLS public key in the current epoch.
func (s *Store) GetFuturePoolByLeiosKey(
	publicKey []byte,
	epochStartSlot uint64,
	txn types.Txn,
) (*models.Pool, error) {
	return s.getPoolByRegistrationKey(
		publicKey, "leios_key_public", epochStartSlot, true, txn,
	)
}

func (s *Store) getPoolByRegistrationKey(
	key []byte,
	column string,
	epochStartSlot uint64,
	future bool,
	txn types.Txn,
) (*models.Pool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	slotValue, err := checkedInt64(epochStartSlot)
	if err != nil {
		return nil, fmt.Errorf("get pool by registration key: %w", err)
	}
	claimTier := 0
	if future {
		claimTier = 1
	}
	// Ranked, not a single winner picked in SQL: a pool_registration row
	// naming this key can belong to a pool that has since retired (its own
	// later history just never happened to touch this key again), and a
	// retired candidate must not shadow a different, genuinely active pool
	// that legitimately re-registered the same, by-then-free key. Trying
	// every ranked candidate in tier order and returning the first one
	// the query already confirms is active (via the retirement precedence
	// below) is what makes retirement correctly fall through to the next
	// candidate instead of resolving the whole lookup to nil.
	query := strings.ReplaceAll(
		`-- name: GetPoolByRegistrationKeyCandidates :many
WITH candidates AS (
    SELECT DISTINCT pool_id FROM pool_registration WHERE registration_key = ?
),
-- epoch_bound resolves to NULL, not an error, when no epoch row covers
-- epochStartSlot (e.g. a test fixture with no epoch data seeded): a
-- retirement is then never treated as confirmed-effective, which fails
-- toward "still active" rather than incorrectly freeing a key.
epoch_bound AS (
    SELECT epoch_id FROM epoch WHERE start_slot <= ?
    ORDER BY start_slot DESC LIMIT 1
),
pre_boundary_events AS (
    SELECT pr.pool_id, pr.id registration_id, 0 is_retirement,
           pr.registration_key, pr.added_slot, 0 synthetic_ret,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           pr.registration_index reg_idx
    FROM pool_registration pr
    JOIN candidates cd ON cd.pool_id = pr.pool_id
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.added_slot < ?
    UNION ALL
    -- Only the pool's latest pre-boundary retirement counts: a later one
    -- replaces the earlier schedule (POOL).
    SELECT pool_id, 0 registration_id, 1 is_retirement,
           NULL registration_key, added_slot, synthetic_ret, blk_idx,
           cert_idx, 0 reg_idx
    FROM (
        SELECT rt.pool_id, rt.epoch, rt.added_slot,
               CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
               COALESCE(t.block_index, 0) blk_idx,
               COALESCE(c.cert_index, 0) cert_idx,
               ROW_NUMBER() OVER (
                   PARTITION BY rt.pool_id
                   ORDER BY rt.added_slot DESC,
                            CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                            COALESCE(t.block_index, 0) DESC,
                            COALESCE(c.cert_index, 0) DESC,
                            rt.id DESC
               ) rn
        FROM pool_retirement rt
        JOIN candidates cd ON cd.pool_id = rt.pool_id
        LEFT JOIN certs c ON c.id = rt.certificate_id
        LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
        WHERE rt.added_slot < ?
    ) latest_pre_boundary_ret
    WHERE rn = 1
      AND epoch <= (SELECT epoch_id FROM epoch_bound)
),
pre_boundary_state AS (
    SELECT pool_id, registration_id, is_retirement, registration_key,
           added_slot, blk_idx, cert_idx, reg_idx,
           ROW_NUMBER() OVER (
               PARTITION BY pool_id
               -- A snapshot import's synthetic retirement (certificate_id = 0)
               -- has no block position, so it wins a same-slot tie by flag.
               ORDER BY added_slot DESC, synthetic_ret DESC, blk_idx DESC,
                        cert_idx DESC, is_retirement DESC, reg_idx DESC,
                        registration_id DESC
           ) rn
    FROM pre_boundary_events
),
first_same_epoch_registration AS (
    SELECT pr.pool_id, pr.id registration_id, pr.registration_key, pr.added_slot,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           pr.registration_index reg_idx,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY pr.added_slot ASC,
                        COALESCE(t.block_index, 0) ASC,
                        COALESCE(c.cert_index, 0) ASC,
                        pr.registration_index ASC,
                        pr.id ASC
           ) rn
    FROM pool_registration pr
    JOIN candidates cd ON cd.pool_id = pr.pool_id
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.added_slot >= ?
),
effective_reg AS (
    SELECT pbs.pool_id, pbs.registration_id, pbs.registration_key,
           pbs.added_slot, pbs.blk_idx, pbs.cert_idx
    FROM pre_boundary_state pbs
    WHERE pbs.rn = 1 AND pbs.is_retirement = 0
    UNION ALL
    SELECT fser.pool_id, fser.registration_id, fser.registration_key,
           fser.added_slot, fser.blk_idx, fser.cert_idx
    FROM candidates cd
    LEFT JOIN pre_boundary_state pbs ON pbs.pool_id = cd.pool_id AND pbs.rn = 1
    JOIN first_same_epoch_registration fser
      ON fser.pool_id = cd.pool_id AND fser.rn = 1
    WHERE pbs.pool_id IS NULL OR pbs.is_retirement = 1
),
-- Not slot-bounded: a retirement certificate's own added_slot only
-- matters for precedence against a registration (which happened more
-- recently), not for whether epochStartSlot has "seen" it yet -- that is
-- what comparing epoch_bound against rt.epoch (the retirement's target
-- epoch) below is for.
latest_ret AS (
    SELECT rt.pool_id, rt.added_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement rt
    JOIN candidates cd ON cd.pool_id = rt.pool_id
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
),
-- Whether a candidate pool is retired as of epochStartSlot, independent
-- of which key or tier is being asked about: a retired pool must not
-- claim a key through EITHER tier. Applied to both below, not only
-- active_owner -- restricting it to active_owner alone still let a
-- retired pool's own same-epoch registration leak through
-- same_epoch_claimant unfiltered (caught alongside the finding above by
-- TestGetPoolByVrfKeyHashExcludesRetiredPool regressing against this
-- fix's first draft).
pool_active AS (
    SELECT er.pool_id
    FROM effective_reg er
    LEFT JOIN latest_ret lrt ON lrt.pool_id = er.pool_id AND lrt.rn = 1
    WHERE lrt.pool_id IS NULL
      OR lrt.added_slot < er.added_slot
      OR (lrt.added_slot = er.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx < er.blk_idx)
      OR (lrt.added_slot = er.added_slot AND lrt.synthetic_ret = 0 AND lrt.blk_idx = er.blk_idx AND lrt.cert_idx < er.cert_idx)
      OR lrt.epoch > (SELECT epoch_id FROM epoch_bound)
      OR (SELECT epoch_id FROM epoch_bound) IS NULL
),
active_owner AS (
    SELECT er.pool_id
    FROM effective_reg er
    JOIN pool_active pa ON pa.pool_id = er.pool_id
    WHERE er.registration_key = ?
),
-- Only the latest same-epoch registration per pool reserves its key --
-- an earlier same-epoch registration that a later one has already
-- superseded is neither this pool's effective key (active_owner covers that,
-- resolved before the epoch began) nor its current pending key, so it
-- must not still claim this candidate the way an unqualified scan over
-- every same-epoch pool_registration row would.
latest_same_epoch_registration AS (
    SELECT pr.pool_id, pr.id registration_id, pr.registration_key, pr.added_slot,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    JOIN candidates cd ON cd.pool_id = pr.pool_id
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.added_slot >= ?
),
same_epoch_claimant AS (
    SELECT DISTINCT lser.pool_id
    FROM latest_same_epoch_registration lser
    JOIN pool_active pa ON pa.pool_id = lser.pool_id
    JOIN effective_reg er ON er.pool_id = lser.pool_id
    WHERE lser.registration_key = ? AND lser.rn = 1
      AND lser.registration_id != er.registration_id
)
SELECT pool_id, 0 AS tier FROM active_owner WHERE ? = 0
UNION
SELECT pool_id, 1 AS tier FROM same_epoch_claimant WHERE ? = 1
ORDER BY tier, pool_id`,
		"registration_key",
		column,
	)
	rows, err := db.QueryContext(ctx, query,
		key,
		slotValue,
		slotValue,
		slotValue,
		slotValue,
		key,
		slotValue,
		key,
		claimTier,
		claimTier,
	)
	if err != nil {
		return nil, err
	}
	var poolIDs []uint
	for rows.Next() {
		var poolID uint
		var tier int
		if err := rows.Scan(&poolID, &tier); err != nil {
			rows.Close()
			return nil, err
		}
		poolIDs = append(poolIDs, poolID)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	seen := make(map[uint]struct{}, len(poolIDs))
	for _, poolID := range poolIDs {
		if _, ok := seen[poolID]; ok {
			continue
		}
		seen[poolID] = struct{}{}
		// The query already resolved retirement precedence as of
		// epochStartSlot (see active_owner above), so a candidate
		// reaching here is confirmed active at that boundary -- no
		// second, live-tense check (activePoolOrNil) is applied, since
		// that would reintroduce exactly the inconsistency this method
		// exists to avoid.
		pool, err := queryPool(ctx, db, poolByIDQuery, poolID)
		if err != nil {
			return nil, err
		}
		if pool == nil {
			continue
		}
		if err := s.loadPoolAssociations(ctx, db, pool, true); err != nil {
			return nil, err
		}
		return pool, nil
	}
	return nil, nil
}

// activePoolOrNil applies the same current-registration/retirement semantics
// used by GetPool(..., false) to other lookups that expose active pools.
func (s *Store) activePoolOrNil(
	ctx context.Context,
	db queryer,
	pool *models.Pool,
) (*models.Pool, error) {
	if len(pool.Registration) == 0 {
		return nil, nil
	}
	if len(pool.Retirement) == 0 {
		return pool, nil
	}
	current, ok, err := currentEpoch(ctx, db)
	if err != nil {
		return nil, err
	}
	if ok && pool.Retirement[0].Epoch <= current {
		retired, err := latestPoolEventIsRetirement(ctx, db, pool.ID)
		if err != nil {
			return nil, err
		}
		if retired {
			return nil, nil
		}
	}
	return pool, nil
}

// ListPoolKeyHashes returns the key hash of every pool row, registered or
// not, in no particular order.
func (s *Store) ListPoolKeyHashes(txn types.Txn) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `SELECT pool_key_hash FROM pool`)
	if err != nil {
		return nil, fmt.Errorf("list pool key hashes: %w", err)
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var pkh []byte
		if err := rows.Scan(&pkh); err != nil {
			return nil, fmt.Errorf("list pool key hashes: %w", err)
		}
		out = append(out, pkh)
	}
	return out, rows.Err()
}

func (s *Store) GetPools(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn types.Txn,
) ([]models.Pool, error) {
	ret := []models.Pool{}
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// Deduplicated before chunking, which is what keeps chunking invisible to
	// the caller. A single `IN (...)` has set semantics -- naming a value twice
	// still matches its row once -- but two mentions landing in different
	// chunks match in both, and the chunks are concatenated. The caller would
	// then get a pool twice from a request that, unchunked, returned it once.
	//
	// The repeat does more damage than it looks. loadPoolsAssociations keys its
	// index by pool ID and so keeps only the last position for a repeated pool,
	// leaving the earlier copy with empty registrations and retirements. Callers
	// deciding on len(pool.Registration), as registeredPoolVrfKeyHash does,
	// would then get an answer that depends on which copy they reached.
	hashes := make([]any, 0, len(poolKeyHashes))
	seen := make(map[string]struct{}, len(poolKeyHashes))
	for i := range poolKeyHashes {
		raw := poolKeyHashes[i].Bytes()
		if _, ok := seen[string(raw)]; ok {
			continue
		}
		seen[string(raw)] = struct{}{}
		hashes = append(hashes, raw)
	}
	// Chunked over the same bound loadPoolsAssociations below uses. Callers
	// name every pool on the chain -- the pool distribution behind
	// leadership-schedule and the peer snapshot both do -- so the list length
	// is the chain's pool count rather than anything this code picks.
	//
	// ParameterLimit is the conservative figure the store contracts to, not
	// each driver's true ceiling: SQLite has allowed 32766 bound parameters
	// since 3.32 and PostgreSQL/MySQL allow 65535, so at Cardano's few
	// thousand registered pools an unchunked list happens to fit today. It
	// stays chunked because that headroom is a property of the deployment
	// rather than of this query, and exceeding it fails the read outright
	// instead of degrading.
	for start := 0; start < len(hashes); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(hashes))
		rows, err := db.QueryContext(ctx, `
SELECT margin, pool_key_hash, vrf_key_hash, reward_account,
       latest_op_cert_sequence, reward_account_credential_tag, id,
       pledge, cost, leios_key_public, leios_key_possession_proof
FROM pool
WHERE pool_key_hash IN (`+bindPlaceholders(end-start)+`)`,
			hashes[start:end]...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			pool, err := scanPool(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			ret = append(ret, *pool)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	if err := s.loadPoolsAssociations(ctx, db, ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) UpdatePoolOpCertSequence(
	poolKeyHash lcommon.PoolKeyHash,
	sequence uint64,
	slot uint64,
	txn types.Txn,
) error {
	sequenceValue := encodeOpCertSequence(sequence)
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// The pool's credential row is added without a read, so the
			// common path reads only on a conflict.
			if _, err := s.execCached(
				ctx, db, credentialInsertSQL, poolKeyHash.Bytes(),
			); err != nil {
				return err
			}
			result, err := s.execCached(ctx, db, poolOpCertSequenceInsertSQL,
				poolKeyHash.Bytes(),
				slotValue,
				sequenceValue,
			)
			if err != nil {
				return err
			}
			inserted, err := result.RowsAffected()
			if err != nil {
				return err
			}
			// MySQL CLIENT_FOUND_ROWS reports one row even for a duplicate no-op,
			// so its stored counter must be checked after every insert.
			if inserted == 0 || s.dialect.Name() == "mysql" {
				var storedSequence int64
				if err := s.queryRowCached(ctx, db, poolOpCertSequenceBySlotSQL,
					poolKeyHash.Bytes(), slotValue,
				).Scan(&storedSequence); err != nil {
					return err
				}
				if storedSequence != sequenceValue {
					return fmt.Errorf(
						"opcert counter conflict for pool %x at slot %d: existing %d, candidate %d",
						poolKeyHash.Bytes(),
						slot,
						decodeOpCertSequence(storedSequence),
						sequence,
					)
				}
			} else if inserted != 1 {
				return fmt.Errorf(
					"insert opcert counter for pool %x at slot %d affected %d rows",
					poolKeyHash.Bytes(), slot, inserted,
				)
			}
			_, err = s.execCached(ctx, db, poolUpdateLatestOpCertSequenceSQL,
				sequenceValue,
				poolKeyHash.Bytes(),
				sequenceValue,
			)
			return err
		},
	)
}

func (s *Store) UpdatePoolOpCertSequenceBatched(
	poolKeyHash lcommon.PoolKeyHash,
	sequence uint64,
	slot uint64,
	accumulator types.MetadataBatchAccumulator,
	txn types.Txn,
) error {
	batched, ok := accumulator.(*transactionBatchAccumulator)
	if !ok {
		return fmt.Errorf(
			"sqlstore UpdatePoolOpCertSequenceBatched: wrong accumulator type %T",
			accumulator,
		)
	}
	sequenceValue := encodeOpCertSequence(sequence)
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if transaction, ok := txn.(*sqlTxn); ok {
		if err := transaction.bindBatch(batched); err != nil {
			return err
		}
	}
	key := poolOpCertSequenceKey{poolKeyHash: poolKeyHash, slot: slot}
	if queued, exists := batched.opCertSequences[key]; exists {
		if queued.sequence != sequence {
			return fmt.Errorf(
				"opcert counter conflict for pool %x at slot %d: queued %d, candidate %d",
				poolKeyHash.Bytes(),
				slot,
				queued.sequence,
				sequence,
			)
		}
		return nil
	}
	if batched.opCertSequences == nil {
		batched.opCertSequences = make(
			map[poolOpCertSequenceKey]queuedPoolOpCertSequence,
		)
	}
	batched.opCertSequences[key] = queuedPoolOpCertSequence{
		key:           key,
		sequence:      sequence,
		slotValue:     slotValue,
		sequenceValue: sequenceValue,
	}
	batched.opCertOrder = append(batched.opCertOrder, key)
	return nil
}

func (s *Store) flushPoolOpCertSequences(
	ctx context.Context,
	db queryer,
	batched *transactionBatchAccumulator,
) error {
	if len(batched.opCertOrder) == 0 {
		return nil
	}
	hashes := make([][]byte, 0, len(batched.opCertOrder))
	for _, key := range batched.opCertOrder {
		hashes = append(hashes, key.poolKeyHash.Bytes())
	}
	poolIDs, err := credentialDictionary.ensure(
		ctx, db, s, hashes, s.dialect.ParameterLimit(),
	)
	if err != nil {
		return err
	}
	perStatement := max(1, s.dialect.ParameterLimit()/3)
	placeholder := "(?, ?, ?)"
	for start := 0; start < len(batched.opCertOrder); start += perStatement {
		end := min(start+perStatement, len(batched.opCertOrder))
		args := make([]any, 0, (end-start)*3)
		for _, key := range batched.opCertOrder[start:end] {
			queued := batched.opCertSequences[key]
			args = append(
				args,
				poolIDs[string(queued.key.poolKeyHash.Bytes())],
				queued.slotValue,
				queued.sequenceValue,
			)
		}
		query := `-- name: InsertPoolOpCertSequenceBatch :exec
INSERT INTO pool_opcert_sequence
(pool_key_id, slot, sequence) VALUES ` + strings.TrimSuffix(
			strings.Repeat(placeholder+", ", end-start),
			", ",
		) + `
ON CONFLICT (pool_key_id, slot) DO NOTHING`
		result, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			return fmt.Errorf("insert batched opcert counters: %w", err)
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if inserted != int64(end-start) || s.dialect.Name() == "mysql" {
			for _, key := range batched.opCertOrder[start:end] {
				queued := batched.opCertSequences[key]
				var storedSequence int64
				if err := db.QueryRowContext(
					ctx,
					poolOpCertSequenceBySlotSQL,
					queued.key.poolKeyHash.Bytes(),
					queued.slotValue,
				).Scan(&storedSequence); err != nil {
					return err
				}
				if storedSequence != queued.sequenceValue {
					return fmt.Errorf(
						"opcert counter conflict for pool %x at slot %d: existing %d, candidate %d",
						queued.key.poolKeyHash.Bytes(),
						queued.key.slot,
						decodeOpCertSequence(storedSequence),
						queued.sequence,
					)
				}
			}
		}
	}

	latest := make(map[lcommon.PoolKeyHash]int64)
	for _, key := range batched.opCertOrder {
		queued := batched.opCertSequences[key]
		if sequence, ok := latest[key.poolKeyHash]; !ok ||
			queued.sequenceValue > sequence {
			latest[key.poolKeyHash] = queued.sequenceValue
		}
	}
	updated := make(map[lcommon.PoolKeyHash]struct{}, len(latest))
	for _, key := range batched.opCertOrder {
		if _, ok := updated[key.poolKeyHash]; ok {
			continue
		}
		sequence := latest[key.poolKeyHash]
		if _, err := s.execCached(
			ctx,
			db,
			poolUpdateLatestOpCertSequenceSQL,
			sequence,
			key.poolKeyHash.Bytes(),
			sequence,
		); err != nil {
			return err
		}
		updated[key.poolKeyHash] = struct{}{}
	}
	return nil
}

const credentialInsertSQL = `-- name: InsertCredential :exec
INSERT INTO credential (hash) VALUES (?)
ON CONFLICT (hash) DO NOTHING`

const poolOpCertSequenceBySlotSQL = `-- name: GetPoolOpCertSequenceBySlot :one
SELECT sequence FROM pool_opcert_sequence
WHERE pool_key_id = ` + credentialIDSubquery + ` AND slot = ?`

const poolOpCertSequenceInsertSQL = `-- name: InsertPoolOpCertSequence :exec
INSERT INTO pool_opcert_sequence (pool_key_id, slot, sequence)
VALUES (` + credentialIDSubquery + `, ?, ?)
ON CONFLICT (pool_key_id, slot) DO NOTHING`

const poolUpdateLatestOpCertSequenceSQL = `-- name: UpdatePoolLatestOpCertSequence :execrows
UPDATE pool SET latest_op_cert_sequence = ?
WHERE pool_key_hash = ?
  AND latest_op_cert_sequence < ?`

func (s *Store) LatestPoolOpCertSequence(
	poolKeyHash lcommon.PoolKeyHash,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	// A lone MAX(sequence), with no other aggregate and no other predicate
	// in the same query, lets SQLite apply its min/max index optimization:
	// a single descent of idx_pool_opcert_sequence_pool_sequence to the
	// largest matching row instead of a scan of every row for this pool.
	// Pairing it with COUNT(*) (as this query used to) disables that
	// optimization, since COUNT(*) forces SQLite to visit every qualifying
	// row regardless of MAX. UpdatePoolOpCertSequence is the only writer of
	// this table and always inserts a concrete sequence value, so a NULL
	// result unambiguously means "no row for this pool" -- the same case
	// the old COUNT(*) == 0 check reported.
	var sequence sql.NullInt64
	err = db.QueryRowContext(ctx, `-- name: GetLatestPoolOpCertSequence :one
SELECT MAX(sequence)
FROM pool_opcert_sequence
WHERE pool_key_id = `+credentialIDSubquery,
		poolKeyHash.Bytes(),
	).Scan(&sequence)
	if err != nil || !sequence.Valid {
		return 0, false, err
	}
	return decodeOpCertSequence(sequence.Int64), true, nil
}

// latestPoolOpCertSequenceAfterSQL is the statement LatestPoolOpCertSequenceAfter
// issues. MAX(sequence) stays the only aggregate so SQLite can answer it from
// idx_pool_opcert_sequence_pool_sequence; a NULL result means no matching row.
// The unary plus on slot has the same purpose as in
// latestPoolOpCertSequenceAtOrBeforeSQL: without planner statistics SQLite
// otherwise takes the pool_slot range, which visits every row after the slot.
const latestPoolOpCertSequenceAfterSQL = `-- name: GetLatestPoolOpCertSequenceAfter :one
SELECT MAX(sequence)
FROM pool_opcert_sequence
WHERE pool_key_id = ` + credentialIDSubquery + ` AND +slot > ?`

// LatestPoolOpCertSequenceAfter returns the highest sequence recorded for a
// pool after afterSlot. A Mithril-restored ledger uses this to distinguish
// replayed counter history from rows imported at its trust boundary.
func (s *Store) LatestPoolOpCertSequenceAfter(
	poolKeyHash lcommon.PoolKeyHash,
	afterSlot uint64,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	var sequence sql.NullInt64
	err = db.QueryRowContext(ctx, s.dialect.Rebind(latestPoolOpCertSequenceAfterSQL),
		poolKeyHash.Bytes(),
		afterSlot,
	).
		Scan(&sequence)
	if err != nil || !sequence.Valid {
		return 0, false, err
	}
	return decodeOpCertSequence(sequence.Int64), true, nil
}

// PoolOpCertSequencesExistAtSlot reports whether any pool_opcert_sequence row
// is recorded at exactly slot, served from idx_pool_opcert_sequence_slot.
func (s *Store) PoolOpCertSequencesExistAtSlot(
	slot uint64,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return false, err
	}
	var one int64
	err = db.QueryRowContext(ctx, `-- name: PoolOpCertSequencesExistAtSlot :one
SELECT 1
FROM pool_opcert_sequence
WHERE slot = ?
LIMIT 1`,
		slotValue,
	).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// latestPoolOpCertSequenceAtOrBeforeSQL is the statement LatestPoolOpCertSequenceAtOrBefore
// issues. MAX(sequence) stays the only aggregate so SQLite can answer it from
// idx_pool_opcert_sequence_pool_sequence; a NULL result means no matching row.
// The unary plus on slot keeps the planner off the pool_slot index, whose
// range scan visits every earlier row of the pool before MAX can be taken,
// and on the sequence index, which descends from the pool's highest sequence
// and stops at the first row inside the slot bound. Counters rise with slot
// on a valid chain, so that costs one row per later block of the pool: cheap
// for the near-tip slots callers pass, linear for a slot deep in history.
// It is a no-op on every dialect's semantics.
const latestPoolOpCertSequenceAtOrBeforeSQL = `-- name: GetLatestPoolOpCertSequenceAtOrBefore :one
SELECT MAX(sequence)
FROM pool_opcert_sequence
WHERE pool_key_id = ` + credentialIDSubquery + ` AND +slot <= ?`

func (s *Store) LatestPoolOpCertSequenceAtOrBefore(
	poolKeyHash lcommon.PoolKeyHash,
	slot uint64,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return 0, false, err
	}
	var sequence sql.NullInt64
	err = db.QueryRowContext(ctx, s.dialect.Rebind(latestPoolOpCertSequenceAtOrBeforeSQL),
		poolKeyHash.Bytes(),
		slotValue,
	).
		Scan(&sequence)
	if err != nil || !sequence.Valid {
		return 0, false, err
	}
	return decodeOpCertSequence(sequence.Int64), true, nil
}

// latestPoolOpCertSequenceInRangeSQL is the statement LatestPoolOpCertSequenceInRange
// issues. MAX(sequence) stays the only aggregate so SQLite can answer it from
// idx_pool_opcert_sequence_pool_sequence; a NULL result means no matching row.
// The unary plus on slot has the same purpose as in
// latestPoolOpCertSequenceAtOrBeforeSQL: a Mithril-restored ledger passes its
// boundary as the lower bound, so the pool_slot range would visit every row
// since the boundary.
const latestPoolOpCertSequenceInRangeSQL = `-- name: GetLatestPoolOpCertSequenceInRange :one
SELECT MAX(sequence)
FROM pool_opcert_sequence
WHERE pool_key_id = ` + credentialIDSubquery + ` AND +slot >= ? AND +slot <= ?`

func (s *Store) LatestPoolOpCertSequenceInRange(
	poolKeyHash lcommon.PoolKeyHash,
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (uint64, bool, error) {
	if startSlot > endSlot {
		return 0, false, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	startValue, err := checkedInt64(startSlot)
	if err != nil {
		return 0, false, err
	}
	endValue, err := checkedInt64(endSlot)
	if err != nil {
		return 0, false, err
	}
	var sequence sql.NullInt64
	err = db.QueryRowContext(ctx, s.dialect.Rebind(latestPoolOpCertSequenceInRangeSQL),
		poolKeyHash.Bytes(),
		startValue,
		endValue,
	).
		Scan(&sequence)
	if err != nil || !sequence.Valid {
		return 0, false, err
	}
	return decodeOpCertSequence(sequence.Int64), true, nil
}

// LatestPoolOpCertSequencesSQL is the statement LatestPoolOpCertSequences
// issues.
//
// Exported so a test can pin its query plan against the statement the store
// actually runs. The index this reads is only worth its write cost while the
// planner chooses it, and a test EXPLAINing a hand-copied statement would keep
// passing against the copy after the store's own SQL moved off the index.
const LatestPoolOpCertSequencesSQL = `
SELECT ` + poolOpCertKeyExpr + `, MAX(sequence)
FROM pool_opcert_sequence
GROUP BY pool_key_id`

// LatestPoolOpCertSequences returns the highest observed op-cert sequence for
// every pool that has issued a block, keyed by pool key hash.
//
// The issuer table records one row per (pool, slot), so the highest sequence
// is an aggregate rather than the newest row: a pool that rotated to a lower
// issue number after a higher one has still had the higher number accepted,
// and that is the number the chain enforces.
func (s *Store) LatestPoolOpCertSequences(
	txn types.Txn,
) (map[string]uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		LatestPoolOpCertSequencesSQL,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := map[string]uint64{}
	for rows.Next() {
		var poolKeyHash []byte
		var sequence int64
		if err := rows.Scan(&poolKeyHash, &sequence); err != nil {
			return nil, err
		}
		ret[string(poolKeyHash)] = decodeOpCertSequence(sequence)
	}
	return ret, rows.Err()
}

// LatestPoolOpCertCountersSQL is the statement LatestPoolOpCertCounters
// issues.
const LatestPoolOpCertCountersSQL = `
SELECT (SELECT h.hash FROM credential AS h WHERE h.id = c.pool_key_id),
       c.max_sequence, c.max_slot, (
    SELECT MAX(l.sequence) FROM pool_opcert_sequence l
    WHERE l.pool_key_id = c.pool_key_id AND l.slot = c.max_slot
)
FROM (
    SELECT pool_key_id, MAX(sequence) AS max_sequence, MAX(slot) AS max_slot
    FROM pool_opcert_sequence
    GROUP BY pool_key_id
) c`

// LatestPoolOpCertCounters returns each pool's highest observed op-cert
// sequence, the highest slot of any of its rows, and the highest sequence of
// the rows at that slot.
func (s *Store) LatestPoolOpCertCounters(
	txn types.Txn,
) ([]models.PoolOpCertCounter, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, LatestPoolOpCertCountersSQL)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ret []models.PoolOpCertCounter
	for rows.Next() {
		var poolKeyHash []byte
		var sequence, slot, last int64
		if err := rows.Scan(&poolKeyHash, &sequence, &slot, &last); err != nil {
			return nil, err
		}
		ret = append(ret, models.PoolOpCertCounter{
			PoolKeyHash: poolKeyHash,
			Sequence:    decodeOpCertSequence(sequence),
			Slot: uint64(
				slot,
			), //nolint:gosec // a slot is stored as a non-negative int64
			LastSequence: decodeOpCertSequence(last),
		})
	}
	return ret, rows.Err()
}

// PoolOpCertSequencesChangedAfterSQL lists the pool of every op-cert row after
// a slot, read as a range of idx_pool_opcert_sequence_slot. It is not
// DISTINCT: that lets the planner prefer a full scan of the (pool_key_id,
// slot) primary key to deliver the pools in order, and the caller deduplicates the
// few rows a recent slot leaves. Exported, like LatestPoolOpCertSequencesSQL,
// so a test can pin its plan.
const PoolOpCertSequencesChangedAfterSQL = `
SELECT ` + poolOpCertKeyExpr + `
FROM pool_opcert_sequence
WHERE slot > ?`

func scanDistinctPoolKeyHashes(rows *sql.Rows) ([][]byte, error) {
	var hashes [][]byte
	seen := make(map[string]struct{})
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			rows.Close()
			return nil, err
		}
		if _, ok := seen[string(hash)]; ok {
			continue
		}
		seen[string(hash)] = struct{}{}
		hashes = append(hashes, hash)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return hashes, nil
}

// PoolOpCertSequenceAtOrBeforeSQL is one pool's highest sequence at or before
// a slot, read as a range of the (pool_key_id, slot) primary key.
const PoolOpCertSequenceAtOrBeforeSQL = `
SELECT MAX(sequence)
FROM pool_opcert_sequence
WHERE pool_key_id = ` + credentialIDSubquery + ` AND slot <= ?`

func (s *Store) LatestPoolOpCertSequencesAtOrBefore(
	slot uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	// A slot filter cannot use the (pool_key_id, sequence) index the
	// unbounded aggregate reads, and filtering the whole table by slot reads
	// every row at or before it. Rows after a recent slot are few, so the
	// unbounded result is corrected for just the pools that have one.
	ret, err := s.LatestPoolOpCertSequences(txn)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		PoolOpCertSequencesChangedAfterSQL,
		slotValue,
	)
	if err != nil {
		return nil, err
	}
	changed, err := scanDistinctPoolKeyHashes(rows)
	if err != nil {
		return nil, err
	}
	for _, poolKeyHash := range changed {
		var sequence sql.NullInt64
		if err := db.QueryRowContext(
			ctx,
			PoolOpCertSequenceAtOrBeforeSQL,
			poolKeyHash,
			slotValue,
		).Scan(&sequence); err != nil {
			return nil, err
		}
		if !sequence.Valid {
			delete(ret, string(poolKeyHash))
			continue
		}
		ret[string(poolKeyHash)] = decodeOpCertSequence(sequence.Int64)
	}
	return ret, nil
}

// encodeOpCertSequence flips the sign bit so signed SQL ordering matches the
// complete uint64 ordering used by the ledger.
func encodeOpCertSequence(sequence uint64) int64 {
	return int64(sequence ^ (uint64(1) << 63))
}

func decodeOpCertSequence(sequence int64) uint64 {
	return uint64(sequence) ^ (uint64(1) << 63)
}

// mithrilTrustBoundarySyncKey mirrors database.mithrilLedgerSlotSyncKey and
// ledgerstate's writer of the same key. It is duplicated here for the reason
// the database package duplicates it: nothing below the ledger may import the
// package that writes it.
const mithrilTrustBoundarySyncKey = "mithril_ledger_slot"

// firstMintedBlockSlot raises startSlot past the Mithril trust boundary when
// one is recorded, so a slot range asked about minted blocks never reaches
// rows that are not blocks.
//
// pool_opcert_sequence carries two kinds of row. A block-apply writes one per
// block minted (ledger.processBlockTransactions), which is what every block
// count here means. A Mithril restore also writes one row per pool in the
// certified HeaderState counter map, all at the snapshot's anchor slot
// (ledgerstate.importOpCertCounters), so post-boundary validation has an
// authoritative baseline to enforce counter monotonicity against. Those rows
// record a counter the node was told about, not a block it saw: a bootstrap
// applies no blocks at or below the anchor, and one slot cannot hold a block
// from every pool in the set in any case.
//
// Counting them as blocks credits every pool holding a certified counter with
// a block it never minted and inflates the epoch's block total by the size of
// the pool set, which reaches pool reward performance
// (ledger/epochengine/reward_calculation.go), the reward_pool_input rows seeded at the
// epoch boundary (ledger/snapshot/rotation.go), and Blockfrost's
// blocks_minted. The boundary is the same discriminator
// LedgerState.latestOpCertCounterForValidation already uses to tell an
// observed counter from an imported one.
//
// A failed or malformed read is returned as an error rather than treated as
// "no boundary": these callers distribute rewards from the result, and a
// silent fallback would restore the very inflation this removes at exactly
// the moment the boundary could not be confirmed.
//
// The bool reports whether any slot at all can be past the boundary. It is
// false only when the recorded boundary is the largest representable slot,
// where boundary+1 would wrap to zero and re-admit every row.
func (s *Store) firstMintedBlockSlot(
	db queryer,
	ctx context.Context,
	startSlot uint64,
) (uint64, bool, error) {
	value, err := s.operationalQueries(db).
		GetSyncState(ctx, mithrilTrustBoundarySyncKey)
	if errors.Is(err, sql.ErrNoRows) {
		return startSlot, true, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read Mithril trust boundary: %w", err)
	}
	if value == "" {
		// sqlc's GetSyncState returns sql.ErrNoRows for an absent key, which
		// the branch above already takes, so an empty string here is a row
		// that exists and holds nothing. That is a malformed boundary, not
		// the absence of one, and it gets the same treatment as an
		// unparseable value rather than silently re-admitting every imported
		// counter row.
		return 0, false, fmt.Errorf(
			"parse Mithril trust boundary %q: empty value", value,
		)
	}
	boundary, err := strconv.ParseUint(value, 10, 64)
	if err != nil {
		return 0, false, fmt.Errorf(
			"parse Mithril trust boundary %q: %w",
			value,
			err,
		)
	}
	if boundary < startSlot {
		return startSlot, true, nil
	}
	if boundary == math.MaxUint64 {
		return 0, false, nil
	}
	return boundary + 1, true, nil
}

func (s *Store) GetPoolBlockIssuersInSlotRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) ([]models.PoolOpCertSequence, error) {
	if endSlot < startSlot {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	startSlot, anyMinted, err := s.firstMintedBlockSlot(db, ctx, startSlot)
	if err != nil {
		return nil, err
	}
	if !anyMinted || endSlot < startSlot {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, `
SELECT pool.hash, pool_opcert_sequence.slot, pool_opcert_sequence.sequence
FROM pool_opcert_sequence
JOIN credential AS pool ON pool.id = pool_opcert_sequence.pool_key_id
WHERE pool_opcert_sequence.slot >= ? AND pool_opcert_sequence.slot <= ?
ORDER BY pool_opcert_sequence.slot ASC, pool.hash ASC`,
		startSlot,
		endSlot,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.PoolOpCertSequence{}
	for rows.Next() {
		var row models.PoolOpCertSequence
		var sequence int64
		if err := rows.Scan(
			&row.PoolKeyHash,
			&row.Slot,
			&sequence,
		); err != nil {
			return nil, err
		}
		row.Sequence = decodeOpCertSequence(sequence)
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) CountPoolBlocksInSlotRange(
	poolKeyHashes []lcommon.PoolKeyHash,
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (map[string]uint64, uint64, error) {
	return s.countPoolBlocksInSlotRange(
		poolKeyHashes, startSlot, endSlot, true, txn,
	)
}

// CountPoolBlocksByPoolInSlotRange is CountPoolBlocksInSlotRange without the
// network-wide total, which over a pool's lifetime ranges the slot index
// across every block.
func (s *Store) CountPoolBlocksByPoolInSlotRange(
	poolKeyHashes []lcommon.PoolKeyHash,
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	counts, _, err := s.countPoolBlocksInSlotRange(
		poolKeyHashes, startSlot, endSlot, false, txn,
	)
	return counts, err
}

func (s *Store) countPoolBlocksInSlotRange(
	poolKeyHashes []lcommon.PoolKeyHash,
	startSlot uint64,
	endSlot uint64,
	withTotal bool,
	txn types.Txn,
) (map[string]uint64, uint64, error) {
	counts := make(map[string]uint64, len(poolKeyHashes))
	for _, poolKeyHash := range poolKeyHashes {
		counts[string(poolKeyHash.Bytes())] = 0
	}
	if endSlot < startSlot {
		return counts, 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	startSlot, anyMinted, err := s.firstMintedBlockSlot(db, ctx, startSlot)
	if err != nil {
		return nil, 0, err
	}
	if !anyMinted || endSlot < startSlot {
		return counts, 0, nil
	}
	var total int64
	if withTotal {
		if err := db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM pool_opcert_sequence
WHERE slot >= ? AND slot <= ?`,
			startSlot,
			endSlot,
		).Scan(&total); err != nil {
			return nil, 0, err
		}
	}
	if len(poolKeyHashes) == 0 {
		return counts, uint64(total), nil
	}
	args := make([]any, 0, len(poolKeyHashes)+2)
	args = append(args, startSlot, endSlot)
	for _, poolKeyHash := range poolKeyHashes {
		args = append(args, poolKeyHash.Bytes())
	}
	rows, err := db.QueryContext(ctx, `
SELECT pool.hash, COUNT(*)
FROM pool_opcert_sequence
JOIN credential AS pool ON pool.id = pool_opcert_sequence.pool_key_id
WHERE pool_opcert_sequence.slot >= ? AND pool_opcert_sequence.slot <= ?
  AND pool.hash IN (`+bindPlaceholders(len(poolKeyHashes))+`)
GROUP BY pool.hash`,
		args...,
	)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var hash []byte
		var count int64
		if err := rows.Scan(&hash, &count); err != nil {
			return nil, 0, err
		}
		counts[string(hash)] = uint64(count)
	}
	return counts, uint64(total), rows.Err()
}

func (s *Store) RetirePools(
	txn types.Txn,
	poolKeyHashes [][]byte,
	epoch uint64,
	addedSlot uint64,
) error {
	if len(poolKeyHashes) == 0 {
		return nil
	}
	epochValue, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	slotValue, err := checkedInt64(addedSlot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			for start := 0; start < len(poolKeyHashes); start += 400 {
				end := min(start+400, len(poolKeyHashes))
				chunk := poolKeyHashes[start:end]
				args := make([]any, len(chunk))
				for i := range chunk {
					args[i] = chunk[i]
				}
				rows, err := db.QueryContext(ctx, `
SELECT id, pool_key_hash FROM pool
WHERE pool_key_hash IN (`+bindPlaceholders(len(chunk))+`)`,
					args...,
				)
				if err != nil {
					return err
				}
				type retiringPool struct {
					id   int64
					hash []byte
				}
				// Read every pool before writing: a server driver cannot run
				// a statement on the connection while a result is open.
				var retiring []retiringPool
				for rows.Next() {
					var pool retiringPool
					if err := rows.Scan(&pool.id, &pool.hash); err != nil {
						rows.Close()
						return err
					}
					retiring = append(retiring, pool)
				}
				if err := rows.Close(); err != nil {
					return err
				}
				if err := rows.Err(); err != nil {
					return err
				}
				for _, pool := range retiring {
					if _, err := db.ExecContext(ctx, `
INSERT INTO pool_retirement (
    pool_key_hash, certificate_id, pool_id, epoch, added_slot
)
SELECT ?, 0, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM pool_retirement
    WHERE certificate_id = 0 AND pool_id = ?
      AND epoch = ? AND added_slot = ?
)`,
						pool.hash,
						pool.id,
						epochValue,
						slotValue,
						pool.id,
						epochValue,
						slotValue,
					); err != nil {
						return err
					}
				}
				if err := refreshPoolCurrentState(ctx, db, chunk); err != nil {
					return err
				}
			}
			return nil
		},
	)
}

// retiringPoolsCTE ranks the registration and retirement certificates of the
// pools with at least one retirement row satisfying "epoch <epochOp> ?",
// newest first. That set is a superset of the pools whose latest retirement
// qualifies, so no result is lost. Ranking only those pools, found through the
// retirement epoch index, keeps the work off the history of every other pool;
// the full history of each candidate is still ranked. The epoch is bound once per ranked
// table ahead of the main query's own. The AtSlot form keeps only
// certificates added at or before a slot, so the ranking reads as that slot
// saw it.
func retiringPoolsCTE(epochOp string) string {
	return retiringPoolsCTEWhere("WHERE", "WHERE", epochOp)
}

func retiringPoolsCTEAtSlot(epochOp string) string {
	return retiringPoolsCTEWhere(
		"WHERE pr.added_slot <= ? AND",
		"WHERE pt.added_slot <= ? AND",
		epochOp,
	)
}

func retiringPoolsCTEWhere(regWhere, retWhere, epochOp string) string {
	return `
WITH latest_reg AS (
    SELECT pr.pool_key_hash, pr.added_slot,
           CASE WHEN pr.certificate_id = 0 THEN 1 ELSE 0 END synth,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_key_hash
               ORDER BY pr.added_slot DESC,
                        CASE WHEN pr.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    ` + regWhere + ` pr.pool_key_hash IN (
        SELECT pq.pool_key_hash FROM pool_retirement pq
        WHERE pq.epoch ` + epochOp + ` ?
    )
),
latest_ret AS (
    SELECT pt.pool_key_hash, pt.epoch, pt.added_slot,
           CASE WHEN pt.certificate_id = 0 THEN 1 ELSE 0 END synth,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pt.pool_key_hash
               ORDER BY pt.added_slot DESC,
                        CASE WHEN pt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement pt
    LEFT JOIN certs c ON c.id = pt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    ` + retWhere + ` pt.pool_key_hash IN (
        SELECT pq.pool_key_hash FROM pool_retirement pq
        WHERE pq.epoch ` + epochOp + ` ?
    )
)
`
}

func retiringPoolsFrom(epochOp string) string {
	return `
FROM latest_ret r
LEFT JOIN latest_reg g
  ON g.pool_key_hash = r.pool_key_hash AND g.rn = 1
WHERE r.rn = 1 AND r.epoch ` + epochOp + ` ?
  AND (
      g.pool_key_hash IS NULL
      OR (r.added_slot, r.synth, r.block_index, r.cert_index)
         > (g.added_slot, g.synth, g.block_index, g.cert_index)
      OR (
          (r.added_slot, r.synth, r.block_index, r.cert_index)
             = (g.added_slot, g.synth, g.block_index, g.cert_index)
          AND r.synth = 1
      )
  )`
}

// Synthetic retirements a bootstrap import writes share a slot and carry no
// certificate position, so the pool key hash is the final tie-breaker that
// keeps pages disjoint and the two directions mirror images.
const retiringPoolsOrder = `
ORDER BY r.epoch, r.added_slot, r.block_index, r.cert_index, r.pool_key_hash`

func scanRetiringPools(
	rows *sql.Rows,
	capacity int,
) ([]models.PoolRetiringRow, error) {
	defer rows.Close()
	ret := make([]models.PoolRetiringRow, 0, capacity)
	for rows.Next() {
		var row models.PoolRetiringRow
		if err := rows.Scan(&row.PoolKeyHash, &row.Epoch); err != nil {
			return nil, err
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) GetRetiringPools(
	currentEpoch uint64,
	txn types.Txn,
) ([]models.PoolRetiringRow, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(retiringPoolsCTE(">")+"SELECT r.pool_key_hash, r.epoch"+
			retiringPoolsFrom(">")+retiringPoolsOrder),
		currentEpoch, currentEpoch, currentEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("get retiring pools: %w", err)
	}
	return scanRetiringPools(rows, 0)
}

// GetRetiringPoolsAtSlot is GetRetiringPools as the chain stood at slot:
// only certificates added at or before it count, so a retirement announced
// later is not reported and a registration made later does not cancel one.
func (s *Store) GetRetiringPoolsAtSlot(
	currentEpoch uint64,
	slot uint64,
	txn types.Txn,
) ([]models.PoolRetiringRow, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(retiringPoolsCTEAtSlot(">")+"SELECT r.pool_key_hash, r.epoch"+
			retiringPoolsFrom(">")+retiringPoolsOrder),
		slot, currentEpoch, slot, currentEpoch, currentEpoch,
	)
	if err != nil {
		return nil, fmt.Errorf("get retiring pools at slot: %w", err)
	}
	return scanRetiringPools(rows, 0)
}

func (s *Store) GetRetiringPoolsPage(
	currentEpoch uint64,
	limit, offset int,
	descending bool,
	txn types.Txn,
) ([]models.PoolRetiringRow, int, error) {
	return s.poolsByRetirementPage(
		currentEpoch, ">", limit, offset, descending, txn,
	)
}

// GetRetiredPoolsPage pages the pools whose latest certificate is an
// uncancelled retirement that took effect at or before currentEpoch.
func (s *Store) GetRetiredPoolsPage(
	currentEpoch uint64,
	limit, offset int,
	descending bool,
	txn types.Txn,
) ([]models.PoolRetiringRow, int, error) {
	return s.poolsByRetirementPage(
		currentEpoch, "<=", limit, offset, descending, txn,
	)
}

// poolsByRetirementPage keeps pools whose retirement epoch satisfies
// "epoch <epochOp> currentEpoch". epochOp is a fixed operator chosen by the
// two callers above, never caller text.
func (s *Store) poolsByRetirementPage(
	currentEpoch uint64,
	epochOp string,
	limit, offset int,
	descending bool,
	txn types.Txn,
) ([]models.PoolRetiringRow, int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	var total int
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(retiringPoolsCTE(epochOp)+"SELECT COUNT(*)"+retiringPoolsFrom(epochOp)),
		currentEpoch, currentEpoch, currentEpoch,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count retiring pools: %w", err)
	}
	if limit < 1 || offset < 0 || offset >= total {
		return []models.PoolRetiringRow{}, total, nil
	}
	order := retiringPoolsOrder
	if descending {
		order = `
ORDER BY r.epoch DESC, r.added_slot DESC,
         r.block_index DESC, r.cert_index DESC, r.pool_key_hash DESC`
	}
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(retiringPoolsCTE(epochOp)+
			"SELECT r.pool_key_hash, r.epoch"+retiringPoolsFrom(epochOp)+order+
			" LIMIT ? OFFSET ?"),
		currentEpoch, currentEpoch, currentEpoch, limit, offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("get retiring pool page: %w", err)
	}
	ret, err := scanRetiringPools(rows, min(limit, total-offset))
	return ret, total, err
}

func (s *Store) GetActivePoolKeyHashes(
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetActivePoolKeyHashes: resolve db: %w", err)
	}
	slot, ok, err := activePoolTipSlot(ctx, db)
	if err != nil {
		return nil, err
	}
	if !ok {
		return [][]byte{}, nil
	}
	return s.GetActivePoolKeyHashesAtSlot(slot, txn)
}

// activePoolTipSlot returns the slot the active pool set is evaluated at.
// ok is false when no tip has been recorded, in which case no pool is active.
func activePoolTipSlot(
	ctx context.Context,
	db queryer,
) (slot uint64, ok bool, err error) {
	slot, err = currentTipSlot(ctx, db)
	if err != nil {
		return 0, false, err
	}
	if slot != 0 {
		return slot, true, nil
	}
	var exists bool
	if err := db.QueryRowContext(
		ctx,
		"SELECT EXISTS(SELECT 1 FROM tip WHERE id = 1)",
	).Scan(&exists); err != nil {
		return 0, false, err
	}
	return 0, exists, nil
}

func (s *Store) GetActivePoolKeyHashesPage(
	limit, offset int,
	descending bool,
	txn types.Txn,
) ([][]byte, int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, fmt.Errorf(
			"GetActivePoolKeyHashesPage: resolve db: %w", err,
		)
	}
	slot, err := currentTipSlot(ctx, db)
	if err != nil {
		return nil, 0, err
	}
	if slot == 0 {
		var exists bool
		if err := db.QueryRowContext(
			ctx,
			"SELECT EXISTS(SELECT 1 FROM tip WHERE id = 1)",
		).Scan(&exists); err != nil {
			return nil, 0, err
		}
		if !exists {
			return [][]byte{}, 0, nil
		}
	}
	epochID, err := activePoolEpochAtSlots(ctx, db, slot, slot)
	if err != nil {
		return nil, 0, err
	}
	args := []any{slot, slot, epochID}
	var total int
	if err := db.QueryRowContext(
		ctx,
		activePoolKeyHashesAtSlotCountSQL,
		args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count active pools: %w", err)
	}
	if limit < 1 || offset < 0 || offset >= total {
		return [][]byte{}, total, nil
	}
	query := activePoolKeyHashesAtSlotPageAscSQL
	if descending {
		query = activePoolKeyHashesAtSlotPageDescSQL
	}
	rows, err := db.QueryContext(ctx, query, slot, slot, epochID, limit, offset)
	if err != nil {
		return nil, 0, fmt.Errorf("get active pool page: %w", err)
	}
	defer rows.Close()
	hashes := make([][]byte, 0, min(limit, total-offset))
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			return nil, 0, err
		}
		hashes = append(hashes, hash)
	}
	return hashes, total, rows.Err()
}

func (s *Store) GetActivePoolKeyHashesOrdered(
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActivePoolKeyHashesOrdered: resolve db: %w",
			err,
		)
	}
	slot, err := currentTipSlot(ctx, db)
	if err != nil {
		return nil, err
	}
	var epochID, startSlot, length int64
	err = db.QueryRowContext(ctx, `
SELECT epoch_id, start_slot, length_in_slots
FROM epoch
WHERE start_slot <= ?
ORDER BY start_slot DESC
LIMIT 1`,
		slot,
	).Scan(&epochID, &startSlot, &length)
	if errors.Is(err, sql.ErrNoRows) ||
		(err == nil && slot >= uint64(startSlot+length)) {
		return nil, fmt.Errorf(
			"GetActivePoolKeyHashesOrdered: %w",
			types.ErrNoEpochData,
		)
	}
	if err != nil {
		return nil, fmt.Errorf(
			"GetActivePoolKeyHashesOrdered: get epoch at slot: %w",
			err,
		)
	}
	rows, err := db.QueryContext(ctx, `
WITH reg_ranked AS (
    SELECT pr.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) AS added_slot, pr.added_slot AS ownership_slot,
           COALESCE(t.block_index, 0) AS blk_idx,
           COALESCE(c.cert_index, 0) AS cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) DESC, pr.added_slot DESC, COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) AS rn_latest,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) ASC, pr.added_slot ASC, COALESCE(t.block_index, 0) ASC,
                        COALESCE(c.cert_index, 0) ASC,
                        pr.registration_index ASC
           ) AS rn_first
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot) <= ?
),
latest_ret AS (
    SELECT rt.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) AS added_slot, rt.added_slot AS ownership_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) AS blk_idx,
           COALESCE(c.cert_index, 0) AS cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) DESC, rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) AS rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = rt.certificate_id), rt.added_slot) <= ?
)
SELECT p.pool_key_hash
FROM pool p
JOIN reg_ranked lr ON lr.pool_id = p.id AND lr.rn_latest = 1
JOIN reg_ranked fr ON fr.pool_id = p.id AND fr.rn_first = 1
LEFT JOIN latest_ret lrt ON lrt.pool_id = p.id AND lrt.rn = 1
WHERE lrt.pool_id IS NULL
   OR lrt.added_slot < lr.added_slot
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot < lr.ownership_slot)
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot = lr.ownership_slot AND lrt.synthetic_ret = 0
       AND lrt.blk_idx < lr.blk_idx)
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot = lr.ownership_slot AND lrt.synthetic_ret = 0
       AND lrt.blk_idx = lr.blk_idx AND lrt.cert_idx < lr.cert_idx)
   OR lrt.epoch > ?
ORDER BY fr.added_slot ASC, fr.blk_idx ASC, fr.cert_idx ASC,
         p.pool_key_hash ASC`,
		slot,
		slot,
		epochID,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActivePoolKeyHashesOrdered: query pools: %w",
			err,
		)
	}
	defer rows.Close()
	ret := make([][]byte, 0)
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}
		ret = append(ret, hash)
	}
	return ret, rows.Err()
}

func (s *Store) GetPoolCertificateHistory(
	pkh lcommon.PoolKeyHash,
	txn types.Txn,
) ([][]byte, [][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, nil, err
	}
	query := func(table string) ([][]byte, error) {
		rows, err := db.QueryContext(ctx, `
SELECT txh.hash
FROM `+table+` item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.pool_key_hash = ?
ORDER BY item.added_slot ASC, tx.block_index ASC, c.cert_index ASC`,
			pkh.Bytes(),
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		ret := make([][]byte, 0)
		for rows.Next() {
			var hash []byte
			if err := rows.Scan(&hash); err != nil {
				return nil, err
			}
			ret = append(ret, hash)
		}
		return ret, rows.Err()
	}
	registrations, err := query("pool_registration")
	if err != nil {
		return nil, nil, fmt.Errorf(
			"GetPoolCertificateHistory: query registrations: %w",
			err,
		)
	}
	retirements, err := query("pool_retirement")
	if err != nil {
		return nil, nil, fmt.Errorf(
			"GetPoolCertificateHistory: query retirements: %w",
			err,
		)
	}
	return registrations, retirements, nil
}

// GetPoolVrfKeyHashAtSlot returns the VRF key hash the pool had registered as
// of slot, which is not necessarily the one it has registered now.
//
// A pool may rotate its VRF key, and a re-registration does not retroactively
// change the key it was elected under: the leader schedule for an epoch is
// built from a stake snapshot captured at an earlier boundary, and a block's
// header carries the key registered at that capture. Validating a header
// against the current registration rejects every block the pool makes for the
// rest of the epoch it rotated in.
//
// The selection is the same latest-certificate-wins ordering
// GetActivePoolKeyHashesAtSlot uses -- later added_slot, then later block
// index, then later certificate index -- so the two agree on which
// registration was in force.
//
// The bool reports whether any registration exists at or before slot. False
// means the pool had not registered yet, which is a different answer from a
// pool with no VRF key recorded.
func (s *Store) GetPoolVrfKeyHashAtSlot(
	poolKeyHash []byte,
	slot uint64,
	txn types.Txn,
) ([]byte, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, false, fmt.Errorf(
			"GetPoolVrfKeyHashAtSlot: resolve db: %w",
			err,
		)
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, false, fmt.Errorf("GetPoolVrfKeyHashAtSlot: %w", err)
	}
	var vrfKeyHash []byte
	err = db.QueryRowContext(ctx, `-- name: GetPoolVrfKeyHashAtSlot :one
SELECT pr.vrf_key_hash
FROM pool_registration pr
JOIN pool p ON p.id = pr.pool_id
LEFT JOIN certs c ON c.id = pr.certificate_id
LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
WHERE p.pool_key_hash = ?
  AND pr.added_slot <= ?
ORDER BY pr.added_slot DESC,
         COALESCE(t.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC,
         pr.registration_index DESC
LIMIT 1`,
		poolKeyHash,
		slotValue,
	).Scan(&vrfKeyHash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("GetPoolVrfKeyHashAtSlot: %w", err)
	}
	return vrfKeyHash, true, nil
}

// GetPoolEarliestVrfKeyHashAtSlot returns the VRF key hash from the pool's
// earliest registration at or before the given slot.
//
// This is the key cardano-ledger's psStakePools holds for a pool that first
// registered inside the captured epoch. The POOL rule inserts a first
// registration into psStakePools directly and defers only a re-registration
// through psFutureStakePoolParams, so when both land in that epoch the
// snapshot carries the first one's key. GetPoolVrfKeyHashAtSlot answers the
// opposite question and would resolve the deferred key.
func (s *Store) GetPoolEarliestVrfKeyHashAtSlot(
	poolKeyHash []byte,
	slot uint64,
	txn types.Txn,
) ([]byte, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, false, fmt.Errorf(
			"GetPoolEarliestVrfKeyHashAtSlot: resolve db: %w",
			err,
		)
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, false, fmt.Errorf(
			"GetPoolEarliestVrfKeyHashAtSlot: %w",
			err,
		)
	}
	var vrfKeyHash []byte
	err = db.QueryRowContext(ctx, `
SELECT pr.vrf_key_hash
FROM pool_registration pr
JOIN pool p ON p.id = pr.pool_id
LEFT JOIN certs c ON c.id = pr.certificate_id
LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
WHERE p.pool_key_hash = ?
  AND pr.added_slot <= ?
ORDER BY pr.added_slot ASC,
         COALESCE(t.block_index, 0) ASC,
         COALESCE(c.cert_index, 0) ASC,
         pr.registration_index ASC
LIMIT 1`,
		poolKeyHash,
		slotValue,
	).Scan(&vrfKeyHash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf(
			"GetPoolEarliestVrfKeyHashAtSlot: %w",
			err,
		)
	}
	return vrfKeyHash, true, nil
}

func (s *Store) GetActivePoolKeyHashesAtSlot(
	slot uint64,
	txn types.Txn,
) ([][]byte, error) {
	return s.getActivePoolKeyHashesAtSlots(slot, slot, false, txn)
}

// GetActivePoolKeyHashesAppliedAtSlot is GetActivePoolKeyHashesAtSlot over
// the certificates also added at or before slot: a Leios closure's
// certificate takes effect at its context slot but is not in the ledger as of
// a slot before the one it was applied at.
func (s *Store) GetActivePoolKeyHashesAppliedAtSlot(
	slot uint64,
	txn types.Txn,
) ([][]byte, error) {
	return s.getActivePoolKeyHashesAtSlots(slot, slot, true, txn)
}

func (s *Store) GetEpochBoundaryActivePoolKeyHashes(
	slot, boundarySlot uint64,
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	afterEnactment, err := boundarySnapshotAfterEnactment(ctx, db, boundarySlot)
	if err != nil {
		return nil, err
	}
	epochSlot := slot
	if afterEnactment {
		epochSlot = boundarySlot
	}
	return s.getActivePoolKeyHashesAtSlots(slot, epochSlot, false, txn)
}

// activePoolLatestRegSQL and activePoolLatestRetSQL rank each pool's
// registrations and retirements whose effective slot is at or before the
// first bind. activePoolKeyHashesAtSlotCTE closes them as they stand;
// activePoolKeyHashesAppliedAtSlotCTE also binds a second slot the
// certificate's added slot must be at or before, because a Leios closure's
// certificate takes effect at its context slot but is not in the ledger
// before the slot it was applied at.
const activePoolLatestRegSQL = `
WITH latest_reg AS (
    SELECT pr.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) AS added_slot, pr.added_slot AS ownership_slot,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) DESC, pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot) <= ?`

const activePoolLatestRetSQL = `latest_ret AS (
    SELECT rt.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) AS added_slot, rt.added_slot AS ownership_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) blk_idx,
           COALESCE(c.cert_index, 0) cert_idx,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) DESC, rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = rt.certificate_id), rt.added_slot) <= ?`

const activePoolKeyHashesAtSlotCTE = activePoolLatestRegSQL + `
),
` + activePoolLatestRetSQL + `
)
`

const activePoolKeyHashesAppliedAtSlotCTE = activePoolLatestRegSQL + `
      AND pr.added_slot <= ?
),
` + activePoolLatestRetSQL + `
      AND rt.added_slot <= ?
)
`

const activePoolKeyHashesAtSlotFromSQL = `FROM pool p
JOIN latest_reg lr ON lr.pool_id = p.id AND lr.rn = 1
LEFT JOIN latest_ret lrt ON lrt.pool_id = p.id AND lrt.rn = 1
WHERE lrt.pool_id IS NULL
   OR lrt.added_slot < lr.added_slot
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot < lr.ownership_slot)
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot = lr.ownership_slot AND lrt.synthetic_ret = 0
       AND lrt.blk_idx < lr.blk_idx)
   OR (lrt.added_slot = lr.added_slot AND lrt.ownership_slot = lr.ownership_slot AND lrt.synthetic_ret = 0
       AND lrt.blk_idx = lr.blk_idx AND lrt.cert_idx < lr.cert_idx)
   OR lrt.epoch > ?`

const (
	activePoolKeyHashesAtSlotCountSQL = activePoolKeyHashesAtSlotCTE +
		"SELECT COUNT(*) " + activePoolKeyHashesAtSlotFromSQL
	activePoolKeyHashesAtSlotPageAscSQL = activePoolKeyHashesAtSlotCTE +
		"SELECT p.pool_key_hash " + activePoolKeyHashesAtSlotFromSQL +
		" ORDER BY p.pool_key_hash ASC LIMIT ? OFFSET ?"
	activePoolKeyHashesAtSlotPageDescSQL = activePoolKeyHashesAtSlotCTE +
		"SELECT p.pool_key_hash " + activePoolKeyHashesAtSlotFromSQL +
		" ORDER BY p.pool_key_hash DESC LIMIT ? OFFSET ?"
)

func activePoolEpochAtSlots(
	ctx context.Context,
	db queryer,
	slot, epochSlot uint64,
) (int64, error) {
	var epochID, startSlot, length sql.NullInt64
	err := db.QueryRowContext(ctx, `
SELECT epoch_id, start_slot, length_in_slots
FROM epoch
WHERE start_slot <= ?
ORDER BY start_slot DESC
LIMIT 1`, epochSlot).Scan(&epochID, &startSlot, &length)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf(
			"GetActivePoolKeyHashesAtSlot: %w", types.ErrNoEpochData,
		)
	}
	if err != nil {
		return 0, err
	}
	if epochID.Valid && startSlot.Valid && length.Valid && epochSlot != slot &&
		epochSlot == uint64(startSlot.Int64+length.Int64) {
		return epochID.Int64 + 1, nil
	}
	if !epochID.Valid || !startSlot.Valid || !length.Valid ||
		epochSlot >= uint64(startSlot.Int64+length.Int64) {
		return 0, fmt.Errorf(
			"GetActivePoolKeyHashesAtSlot: %w", types.ErrNoEpochData,
		)
	}
	return epochID.Int64, nil
}

func (s *Store) getActivePoolKeyHashesAtSlots(
	slot, epochSlot uint64,
	applied bool,
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActivePoolKeyHashesAtSlot: resolve db: %w",
			err,
		)
	}
	epochID, err := activePoolEpochAtSlots(ctx, db, slot, epochSlot)
	if err != nil {
		return nil, err
	}
	cte := activePoolKeyHashesAtSlotCTE
	args := []any{slot, slot, epochID}
	if applied {
		cte = activePoolKeyHashesAppliedAtSlotCTE
		args = []any{slot, slot, slot, slot, epochID}
	}
	rows, err := db.QueryContext(
		ctx,
		cte+"SELECT p.pool_key_hash "+activePoolKeyHashesAtSlotFromSQL,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := [][]byte{}
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}
		ret = append(ret, hash)
	}
	return ret, rows.Err()
}

func (s *Store) GetStakeByPool(
	poolKeyHash []byte,
	txn types.Txn,
) (uint64, uint64, error) {
	stakes, delegators, err := s.GetStakeByPools(
		[][]byte{poolKeyHash},
		txn,
	)
	if err != nil {
		return 0, 0, err
	}
	return stakes[string(poolKeyHash)], delegators[string(poolKeyHash)], nil
}

func (s *Store) GetStakeByPools(
	poolKeyHashes [][]byte,
	txn types.Txn,
) (map[string]uint64, map[string]uint64, error) {
	if len(poolKeyHashes) == 0 {
		stakes, delegators := emptyPoolStakeMaps(poolKeyHashes)
		return stakes, delegators, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, nil, err
	}
	stakes, delegators := emptyPoolStakeMaps(poolKeyHashes)
	complete, err := s.getStakeByPoolsFromLive(
		ctx,
		db,
		poolKeyHashes,
		stakes,
		delegators,
	)
	if err == nil && complete {
		return stakes, delegators, nil
	}
	if err != nil &&
		!strings.Contains(strings.ToLower(err.Error()), "no such table") {
		return nil, nil, err
	}
	return s.getStakeByPoolsDirect(poolKeyHashes, txn)
}

// GetActiveAccountDepositTotal implements
// metadata.MetadataStore.GetActiveAccountDepositTotal.
func (s *Store) GetActiveAccountDepositTotal(
	txn types.Txn,
) (uint64, uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, 0, err
	}
	registrations := make([]string, 0, 5)
	for _, table := range []string{
		"stake_registration",
		"registration",
		"stake_registration_delegation",
		"vote_registration_delegation",
		"stake_vote_registration_delegation",
	} {
		registrations = append(registrations, `
    SELECT r.credential_tag, r.staking_key, r.added_slot, 1 AS kind, r.id,
           r.deposit_amount
    FROM `+table+` r
    JOIN active a
      ON a.credential_tag = r.credential_tag AND a.staking_key = r.staking_key`)
	}
	// Only the active accounts' certificates are ranked, so the cost follows
	// the live accounts rather than the whole registration history. An import
	// or genesis baseline is a registration at its added_slot; a certificate
	// in the same slot wins the tie. Two registrations of one account in one
	// slot need a deregistration between them and charge the same key
	// deposit, so the row id breaks the remaining ties either way.
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
WITH active AS (
    SELECT credential_tag, staking_key FROM account WHERE active = TRUE
),
registrations AS (`+strings.Join(registrations, "\n    UNION ALL")+`
    UNION ALL
    SELECT b.credential_tag, b.staking_key, b.added_slot, 0, 0,
           b.deposit_amount
    FROM account_import_baseline b
    JOIN active a
      ON a.credential_tag = b.credential_tag AND a.staking_key = b.staking_key
    WHERE b.active = TRUE
),
latest AS (
    SELECT credential_tag, staking_key, deposit_amount,
           ROW_NUMBER() OVER (
               PARTITION BY credential_tag, staking_key
               ORDER BY added_slot DESC, kind DESC, id DESC
           ) AS rn
    FROM registrations
)
SELECT latest.deposit_amount
FROM active
LEFT JOIN latest
  ON latest.credential_tag = active.credential_tag
 AND latest.staking_key = active.staking_key
 AND latest.rn = 1`))
	if err != nil {
		return 0, 0, fmt.Errorf("sum active account deposits: %w", err)
	}
	defer rows.Close()
	var total, unknown uint64
	for rows.Next() {
		var raw any
		if err := rows.Scan(&raw); err != nil {
			return 0, 0, err
		}
		text, err := decimalAmountText(raw)
		if err != nil {
			return 0, 0, err
		}
		if text == "" {
			unknown++
			continue
		}
		deposit, err := parseUint64("account deposit", text)
		if err != nil {
			return 0, 0, err
		}
		if deposit > math.MaxUint64-total {
			return 0, 0, errors.New("account deposit sum overflow")
		}
		total += deposit
	}
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	return total, unknown, nil
}

// GetActivePoolStakeTotal returns the total delegated UTxO stake across
// every active pool, summed over their pool_live_stake rows.
func (s *Store) GetActivePoolStakeTotal(txn types.Txn) (uint64, error) {
	return s.poolLiveStakeTotals(txn, "pls.utxo_stake")
}

func (s *Store) GetRewardBalanceByPools(
	poolKeyHashes [][]byte,
	txn types.Txn,
) (map[string]uint64, error) {
	balances := make(map[string]uint64, len(poolKeyHashes))
	if len(poolKeyHashes) == 0 {
		return balances, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	poolKeyHashes = dedupeByteSlices(poolKeyHashes)
	for start := 0; start < len(poolKeyHashes); start += 400 {
		end := min(start+400, len(poolKeyHashes))
		chunk := poolKeyHashes[start:end]
		args := make([]any, 0, len(chunk))
		for _, hash := range chunk {
			args = append(args, hash)
		}
		in := `account.active = TRUE AND account.pool IN (` +
			bindPlaceholders(len(chunk)) + `)`
		for _, query := range []string{
			`SELECT account.pool, ` + s.wideSumExpr("account.reward") + `
FROM account
WHERE ` + in + `
GROUP BY account.pool`,
			`SELECT account.pool, ` + s.wideSumExpr("rao.amount") + `
FROM account ` + pendingRewardCreditJoinSQL + `
WHERE ` + in + `
GROUP BY account.pool`,
		} {
			if err := addPoolRewardSums(
				ctx, db, query, args, balances,
			); err != nil {
				return nil, err
			}
		}
	}
	return balances, nil
}

// pendingRewardCreditJoinSQL joins each account to the credits of applied
// reward rounds not yet folded into account.reward, the same rows
// GetPendingRewardAccountOutputsForCredential returns for one credential.
// Folding sets folded and adds the amount to account.reward in one write, so
// a credit is counted once, on one side or the other.
const pendingRewardCreditJoinSQL = `JOIN reward_account_output rao
  ON rao.credential_tag = account.credential_tag
  AND rao.staking_key = account.staking_key
  AND rao.spendable AND NOT rao.guarded AND NOT rao.folded
  AND rao.epoch IN (SELECT snapshot_epoch FROM reward_credit_round)`

// addPoolRewardSums adds each pool's sum from query, which selects a pool key
// hash and a wideSumExpr total, to balances.
func addPoolRewardSums(
	ctx context.Context,
	db queryer,
	query string,
	args []any,
	balances map[string]uint64,
) error {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("sum delegated reward balances: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var hash []byte
		var raw any
		if err := rows.Scan(&hash, &raw); err != nil {
			return err
		}
		sum, err := poolStakeSumUint64(raw, hash)
		if err != nil {
			return err
		}
		total := balances[string(hash)]
		if ^uint64(0)-total < sum {
			return fmt.Errorf("pool reward balance overflow for %x", hash)
		}
		balances[string(hash)] = total + sum
	}
	return rows.Err()
}

// GetActivePoolRewardBalanceTotal returns the reward balances and pending
// reward credits of the active pools' delegators, summed over their
// pool_live_stake rows.
func (s *Store) GetActivePoolRewardBalanceTotal(
	txn types.Txn,
) (uint64, error) {
	return s.poolLiveStakeTotals(
		txn, "pls.reward_stake", "pls.pending_reward",
	)
}

// poolStakeSumUint64 decodes a database-side SUM of coin amounts. A total
// outside uint64 is an error rather than a wrapped value; pool names the pool
// in the message when the sum is per pool.
func poolStakeSumUint64(raw any, pool []byte) (uint64, error) {
	text, err := signedAmountText(raw)
	if err != nil {
		return 0, err
	}
	if text == "" {
		return 0, nil
	}
	total, err := parseBigInt("pool stake amount", text)
	if err != nil {
		return 0, err
	}
	if total.Sign() < 0 || !total.IsUint64() {
		if pool == nil {
			return 0, fmt.Errorf(
				"active pool stake total %s outside uint64", total,
			)
		}
		return 0, fmt.Errorf("pool stake overflow for %x", pool)
	}
	return total.Uint64(), nil
}

func emptyPoolStakeMaps(
	poolKeyHashes [][]byte,
) (map[string]uint64, map[string]uint64) {
	stakes := make(map[string]uint64, len(poolKeyHashes))
	delegators := make(map[string]uint64, len(poolKeyHashes))
	for _, hash := range poolKeyHashes {
		stakes[string(hash)] = 0
		delegators[string(hash)] = 0
	}
	return stakes, delegators
}

func (s *Store) getStakeByPoolsFromLive(
	ctx context.Context,
	db queryer,
	poolKeyHashes [][]byte,
	stakes, delegators map[string]uint64,
) (bool, error) {
	poolKeyHashes = dedupeByteSlices(poolKeyHashes)
	for start := 0; start < len(poolKeyHashes); start += 400 {
		end := min(start+400, len(poolKeyHashes))
		chunk := poolKeyHashes[start:end]
		args := make([]any, 0, len(chunk)+1)
		args = append(args, models.RewardStakeCalculationVersion)
		for _, hash := range chunk {
			args = append(args, hash)
		}
		rows, err := db.QueryContext(ctx, `
SELECT account.pool, COUNT(*),
       COUNT(NULLIF(reward_live_stake.utxo_stake, '')), `+
			s.wideSumExpr("NULLIF(reward_live_stake.utxo_stake, '')")+`
FROM account
LEFT JOIN reward_live_stake
  ON reward_live_stake.credential_tag = account.credential_tag
 AND reward_live_stake.staking_key = account.staking_key
 AND reward_live_stake.calculation_version = ?
WHERE account.active = TRUE AND account.pool IN (`+bindPlaceholders(len(chunk))+`)
GROUP BY account.pool`, args...)
		if err != nil {
			return false, err
		}
		complete := true
		for rows.Next() {
			var hash []byte
			var count, withStake int64
			var raw any
			if err := rows.Scan(&hash, &count, &withStake, &raw); err != nil {
				rows.Close()
				return false, err
			}
			stake, err := poolStakeSumUint64(raw, hash)
			if err != nil {
				rows.Close()
				return false, err
			}
			key := string(hash)
			delegators[key] = uint64(count)
			stakes[key] = stake
			if count != withStake {
				complete = false
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return false, err
		}
		if err := rows.Close(); err != nil {
			return false, err
		}
		if !complete {
			return false, nil
		}
	}
	return true, nil
}

func (s *Store) getStakeByPoolsDirect(
	poolKeyHashes [][]byte,
	txn types.Txn,
) (map[string]uint64, map[string]uint64, error) {
	stakes := make(map[string]uint64, len(poolKeyHashes))
	delegators := make(map[string]uint64, len(poolKeyHashes))
	for _, hash := range poolKeyHashes {
		stakes[string(hash)] = 0
		delegators[string(hash)] = 0
	}
	if len(poolKeyHashes) == 0 {
		return stakes, delegators, nil
	}
	if s.liveUtxo != nil {
		return nil, nil, errLiveUtxoStakeIncomplete
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, nil, err
	}
	poolKeyHashes = dedupeByteSlices(poolKeyHashes)
	for start := 0; start < len(poolKeyHashes); start += 400 {
		end := min(start+400, len(poolKeyHashes))
		chunk := poolKeyHashes[start:end]
		args := make([]any, len(chunk))
		for i := range chunk {
			args[i] = chunk[i]
		}
		rows, err := db.QueryContext(ctx, `
SELECT pool, COUNT(*)
FROM account
WHERE active = TRUE AND pool IN (`+bindPlaceholders(len(chunk))+`)
GROUP BY pool`,
			args...,
		)
		if err != nil {
			return nil, nil, err
		}
		for rows.Next() {
			var hash []byte
			var count int64
			if err := rows.Scan(&hash, &count); err != nil {
				rows.Close()
				return nil, nil, err
			}
			delegators[string(hash)] = uint64(count)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, nil, err
		}
		rows, err = db.QueryContext(ctx, `
		SELECT account.pool, utxo.amount
		FROM account
JOIN utxo
  ON utxo.credential_tag = account.credential_tag
 AND utxo.staking_key_id = (
     SELECT id FROM credential WHERE hash = account.staking_key)
WHERE account.active = TRUE AND `+liveUtxo+`
  AND account.pool IN (`+bindPlaceholders(len(chunk))+`)`,
			args...,
		)
		if err != nil {
			return nil, nil, err
		}
		for rows.Next() {
			var hash []byte
			var raw sql.NullString
			if err := rows.Scan(&hash, &raw); err != nil {
				rows.Close()
				return nil, nil, err
			}
			if !raw.Valid || raw.String == "" {
				continue
			}
			amount, err := parseUint64("pool stake amount", raw.String)
			if err != nil {
				rows.Close()
				return nil, nil, err
			}
			key := string(hash)
			if ^uint64(0)-stakes[key] < amount {
				rows.Close()
				return nil, nil, fmt.Errorf("pool stake overflow for %x", hash)
			}
			stakes[key] += amount
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, nil, err
		}
	}
	return stakes, delegators, nil
}

// getPoolRegistrationsAtSlotFromHistory ranks the certificate history of every
// requested pool. It is the definition of the result:
// GetPoolRegistrationsAppliedAtSlot answers from pool_current_state wherever
// that provably gives the same answer and calls this for the rest. A certificate also needs its added slot at or
// before appliedSlot, unless that is noAppliedBound: a Leios closure's
// certificate takes effect at its context slot but is not in the ledger
// before the slot it was applied at.
func (s *Store) getPoolRegistrationsAtSlotFromHistory(
	poolKeyHashes []lcommon.PoolKeyHash,
	slot uint64,
	appliedSlot uint64,
	txn types.Txn,
) ([]models.PoolRegistration, error) {
	ret := []models.PoolRegistration{}
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(poolKeyHashes); start += 400 {
		end := min(start+400, len(poolKeyHashes))
		args := make([]any, 0, end-start+1)
		for _, poolKeyHash := range poolKeyHashes[start:end] {
			args = append(args, poolKeyHash.Bytes())
		}
		args = append(args, slot)
		appliedFilter := ""
		if appliedSlot != noAppliedBound {
			appliedFilter = " AND pr.added_slot <= ?"
			args = append(args, appliedSlot)
		}
		rows, err := db.QueryContext(ctx, `
WITH ranked AS (
    SELECT pr.id,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_key_hash
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) DESC, pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC,
                        pr.id DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.pool_key_hash IN (`+
			bindPlaceholders(
				end-start,
			)+`) AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot) <= ?`+appliedFilter+`
)
SELECT pr.margin, pr.metadata_url, pr.vrf_key_hash, pr.pool_key_hash,
       pr.reward_account, pr.reward_account_credential_tag, pr.metadata_hash,
       pr.pledge, pr.cost, pr.certificate_id, pr.id, pr.pool_id,
       COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot), pr.deposit_amount, pr.leios_key_public,
       pr.leios_key_possession_proof,
       pr.leios_key_registration_age_unknown,
       pr.leios_key_registration_epoch,
       pr.registration_index,
       pr.metadata_present
FROM ranked r
JOIN pool_registration pr ON pr.id = r.id
WHERE r.rn = 1`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"GetPoolRegistrationsAppliedAtSlot: query registrations: %w",
				err,
			)
		}
		batch := make([]*models.PoolRegistration, 0)
		for rows.Next() {
			registration, err := scanPoolRegistration(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			batch = append(batch, registration)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if err := loadPoolRegistrationChildrenBatch(ctx, db, batch); err != nil {
			return nil, err
		}
		for _, registration := range batch {
			ret = append(ret, *registration)
		}
	}
	return ret, nil
}

// getPoolRegistrationsEffectiveForEpochFromHistory ranks the certificate
// history of every requested pool. It is the definition of the result:
// GetPoolRegistrationsEffectiveForEpoch answers from pool_current_state
// wherever that provably gives the same answer and calls this for the rest.
// Only the certificates added at or before appliedSlot count, unless that is
// noAppliedBound.
func (s *Store) getPoolRegistrationsEffectiveForEpochFromHistory(
	poolKeyHashes []lcommon.PoolKeyHash,
	epochStartSlot uint64,
	endedEpoch uint64,
	snapshotSlot uint64,
	appliedSlot uint64,
	txn types.Txn,
) ([]models.PoolRegistration, error) {
	ret := []models.PoolRegistration{}
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	applied := appliedSlot != noAppliedBound
	registrationApplied, retirementApplied := "", ""
	if applied {
		registrationApplied = "\n      AND registration.added_slot <= ?"
		retirementApplied = "\n          AND retirement.added_slot <= ?"
	}
	preEpochRegistrationIDs := []uint{}
	freshPools := [][]byte{}
	for start := 0; start < len(poolKeyHashes); start += 200 {
		end := min(start+200, len(poolKeyHashes))
		hashes := make([][]byte, end-start)
		args := make([]any, 0, 2*len(hashes)+5)
		for i, poolKeyHash := range poolKeyHashes[start:end] {
			hashes[i] = poolKeyHash.Bytes()
			args = append(args, hashes[i])
		}
		args = append(args, epochStartSlot)
		if applied {
			args = append(args, appliedSlot)
		}
		for _, hash := range hashes {
			args = append(args, hash)
		}
		args = append(args, epochStartSlot)
		if applied {
			args = append(args, appliedSlot)
		}
		args = append(args, endedEpoch)
		rows, err := db.QueryContext(ctx, `
WITH events AS (
    SELECT registration.pool_key_hash, registration.id registration_id,
           0 is_retirement,
           COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = registration.certificate_id), registration.added_slot) effective_slot,
           registration.added_slot, 0 synthetic_ret,
           COALESCE(tx.block_index, 0) block_index,
           COALESCE(certs.cert_index, 0) cert_index,
           registration.registration_index registration_index
    FROM pool_registration registration
    LEFT JOIN certs ON certs.id = registration.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
    WHERE registration.pool_key_hash IN (`+
			bindPlaceholders(len(hashes))+`)
      AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = registration.certificate_id), registration.added_slot) < ?`+registrationApplied+`
    UNION ALL
    -- Only the pool's latest retirement counts: a later one replaces the
    -- earlier schedule (POOL), so filtering on epoch before picking the
    -- latest would let a superseded retirement retire the pool early.
    SELECT pool_key_hash, 0, 1, effective_slot, added_slot, synthetic_ret,
           block_index, cert_index, 0
    FROM (
        SELECT retirement.pool_key_hash, retirement.epoch,
               COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = retirement.certificate_id), retirement.added_slot) effective_slot,
               retirement.added_slot,
               CASE WHEN retirement.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
               COALESCE(tx.block_index, 0) block_index,
               COALESCE(certs.cert_index, 0) cert_index,
               ROW_NUMBER() OVER (
                   PARTITION BY retirement.pool_key_hash
                   ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = retirement.certificate_id), retirement.added_slot) DESC,
                            retirement.added_slot DESC,
                            CASE WHEN retirement.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                            COALESCE(tx.block_index, 0) DESC,
                            COALESCE(certs.cert_index, 0) DESC,
                            retirement.id DESC
               ) rn
        FROM pool_retirement retirement
        LEFT JOIN certs ON certs.id = retirement.certificate_id
        LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
        WHERE retirement.pool_key_hash IN (`+
			bindPlaceholders(len(hashes))+`)
          AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = retirement.certificate_id), retirement.added_slot) < ?`+retirementApplied+`
    ) latest_retirement
    WHERE rn = 1 AND epoch <= ?
),
ranked AS (
    SELECT pool_key_hash, registration_id, is_retirement,
           ROW_NUMBER() OVER (
               PARTITION BY pool_key_hash
               -- A snapshot import's synthetic retirement (certificate_id = 0)
               -- has no block position, so it wins a same-slot tie by flag.
               ORDER BY effective_slot DESC, added_slot DESC,
                        synthetic_ret DESC, block_index DESC, cert_index DESC,
                        is_retirement DESC, registration_index DESC,
                        registration_id DESC
           ) rn
    FROM events
)
SELECT pool_key_hash, registration_id, is_retirement
FROM ranked WHERE rn = 1`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"query pre-epoch pool cert events: %w",
				err,
			)
		}
		seen := make(map[string]struct{}, len(hashes))
		for rows.Next() {
			var hash []byte
			var registrationID uint
			var isRetirement bool
			if err := rows.Scan(
				&hash,
				&registrationID,
				&isRetirement,
			); err != nil {
				rows.Close()
				return nil, err
			}
			seen[string(hash)] = struct{}{}
			if !isRetirement && registrationID != 0 {
				preEpochRegistrationIDs = append(
					preEpochRegistrationIDs,
					registrationID,
				)
			} else {
				freshPools = append(freshPools, hash)
			}
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("query pool certificate events: %w", err)
		}
		for _, hash := range hashes {
			if _, ok := seen[string(hash)]; !ok {
				freshPools = append(freshPools, hash)
			}
		}
	}
	registrationIDs := append([]uint{}, preEpochRegistrationIDs...)
	for start := 0; start < len(freshPools); start += 400 {
		end := min(start+400, len(freshPools))
		args := make([]any, 0, end-start+3)
		for _, hash := range freshPools[start:end] {
			args = append(args, hash)
		}
		args = append(args, epochStartSlot, snapshotSlot)
		if applied {
			args = append(args, appliedSlot)
		}
		rows, err := db.QueryContext(ctx, `
WITH ranked AS (
    SELECT registration.id,
           ROW_NUMBER() OVER (
               PARTITION BY registration.pool_key_hash
               ORDER BY registration.added_slot ASC,
                        COALESCE(tx.block_index, 0) ASC,
                        COALESCE(certs.cert_index, 0) ASC,
                        registration.registration_index ASC,
                        registration.id ASC
           ) rn
    FROM pool_registration registration
    LEFT JOIN certs ON certs.id = registration.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
    WHERE registration.pool_key_hash IN (`+
			bindPlaceholders(end-start)+`)
      AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = registration.certificate_id), registration.added_slot) >= ?
      AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = registration.certificate_id), registration.added_slot) <= ?`+registrationApplied+`
)
SELECT id FROM ranked WHERE rn = 1`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"query in-epoch fresh pool registrations: %w",
				err,
			)
		}
		for rows.Next() {
			var id uint
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			registrationIDs = append(registrationIDs, id)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf(
				"query in-epoch fresh pool registrations: %w",
				err,
			)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return loadPoolRegistrationsByID(ctx, db, registrationIDs)
}

// loadPoolRegistrationsByID loads the registration rows with the given ids,
// owners and relays included, in no particular order.
func loadPoolRegistrationsByID(
	ctx context.Context,
	db queryer,
	registrationIDs []uint,
) ([]models.PoolRegistration, error) {
	ret := []models.PoolRegistration{}
	for start := 0; start < len(registrationIDs); start += 400 {
		end := min(start+400, len(registrationIDs))
		args := make([]any, end-start)
		for i, id := range registrationIDs[start:end] {
			args[i] = id
		}
		rows, err := db.QueryContext(ctx, `
SELECT p.margin, p.metadata_url, p.vrf_key_hash, p.pool_key_hash, p.reward_account,
       p.reward_account_credential_tag, p.metadata_hash, p.pledge, p.cost,
       p.certificate_id, p.id, p.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = p.certificate_id), p.added_slot), p.deposit_amount,
       p.leios_key_public, p.leios_key_possession_proof,
       p.leios_key_registration_age_unknown,
       p.leios_key_registration_epoch,
       p.registration_index,
       p.metadata_present
FROM pool_registration p
WHERE p.id IN (`+bindPlaceholders(len(args))+`)`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		batch := make([]*models.PoolRegistration, 0)
		for rows.Next() {
			registration, err := scanPoolRegistration(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			batch = append(batch, registration)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		if err := loadPoolRegistrationChildrenBatch(ctx, db, batch); err != nil {
			return nil, err
		}
		for _, registration := range batch {
			ret = append(ret, *registration)
		}
	}
	return ret, nil
}

const poolRegistrationsSQL = `
	SELECT p.margin, p.metadata_url, p.vrf_key_hash, p.pool_key_hash, p.reward_account,
	       p.reward_account_credential_tag, p.metadata_hash, p.pledge, p.cost,
	       p.certificate_id, p.id, p.pool_id, p.added_slot, p.deposit_amount,
	       p.leios_key_public, p.leios_key_possession_proof,
	       p.leios_key_registration_age_unknown,
	       p.leios_key_registration_epoch,
	       p.registration_index,
	       p.metadata_present
FROM pool_registration p
LEFT JOIN certs c ON c.id = p.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE p.pool_key_hash = ?
ORDER BY p.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC, p.registration_index DESC,
         p.id DESC`

// HasPoolRegistrationByStakeCredential reports whether any retained pool
// registration names the stake credential as its reward account or, for a key
// credential, as an owner. Owners are always key hashes. Neither column is
// indexed; the lookup runs only for stake credentials with no account and no
// output, over a table holding one row per pool certificate.
func (s *Store) HasPoolRegistrationByStakeCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (bool, error) {
	if len(stakingKey) == 0 {
		return false, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	queries := []struct {
		query string
		args  []any
	}{{
		query: `
SELECT 1
FROM pool_registration
WHERE reward_account_credential_tag = ? AND reward_account = ?
LIMIT 1`,
		args: []any{credentialTag, stakingKey},
	}}
	if credentialTag == 0 {
		queries = append(queries, struct {
			query string
			args  []any
		}{
			query: `
SELECT 1
FROM pool_registration_owner
WHERE key_hash = ?
LIMIT 1`,
			args: []any{stakingKey},
		})
	}
	for _, q := range queries {
		var found int
		err := db.QueryRowContext(
			ctx, s.dialect.Rebind(q.query), q.args...,
		).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf(
				"find pool registration by stake credential: %w",
				err,
			)
		}
		return true, nil
	}
	return false, nil
}

// GetPoolRegistrations reconstructs the ledger certificates for a pool.
func (s *Store) GetPoolRegistrations(
	poolKeyHash lcommon.PoolKeyHash,
	txn types.Txn,
) ([]lcommon.PoolRegistrationCertificate, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, poolRegistrationsSQL,
		poolKeyHash.Bytes(),
	)
	if err != nil {
		return nil, err
	}
	registrations := []*models.PoolRegistration{}
	for rows.Next() {
		registration, err := scanPoolRegistration(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		registrations = append(registrations, registration)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := loadPoolRegistrationChildrenBatch(ctx, db, registrations); err != nil {
		return nil, err
	}
	ret := make([]lcommon.PoolRegistrationCertificate, 0, len(registrations))
	for _, registration := range registrations {
		if registration.Margin == nil || registration.Margin.Rat == nil {
			return nil, fmt.Errorf(
				"pool registration margin is nil (id=%d)",
				registration.ID,
			)
		}
		operator, err := lcommon.NewBlake2b224Checked(registration.PoolKeyHash)
		if err != nil {
			return nil, fmt.Errorf(
				"get pool registrations operator (id=%d): %w",
				registration.ID,
				err,
			)
		}
		vrfKeyHash, err := lcommon.NewBlake2b256Checked(registration.VrfKeyHash)
		if err != nil {
			return nil, fmt.Errorf(
				"get pool registrations VRF key hash (id=%d): %w",
				registration.ID,
				err,
			)
		}
		rewardAccount, err := lcommon.NewBlake2b224Checked(
			registration.RewardAccount,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"get pool registrations reward account (id=%d): %w",
				registration.ID,
				err,
			)
		}
		certificate := lcommon.PoolRegistrationCertificate{
			CertType:      uint(lcommon.CertificateTypePoolRegistration),
			Operator:      lcommon.PoolKeyHash(operator),
			VrfKeyHash:    lcommon.VrfKeyHash(vrfKeyHash),
			Pledge:        uint64(registration.Pledge),
			Cost:          uint64(registration.Cost),
			Margin:        lcommon.GenesisRat{Rat: registration.Margin.Rat},
			RewardAccount: lcommon.AddrKeyHash(rewardAccount),
		}
		if len(registration.LeiosKeyPublic) > 0 {
			certificate.LeiosKey = &lcommon.LeiosKey{
				PublicKey:       registration.LeiosKeyPublic,
				PossessionProof: registration.LeiosKeyPossessionProof,
			}
		}
		for _, owner := range registration.Owners {
			ownerKeyHash, err := lcommon.NewBlake2b224Checked(owner.KeyHash)
			if err != nil {
				return nil, fmt.Errorf(
					"get pool registrations owner key hash (registration id=%d, owner id=%d): %w",
					registration.ID,
					owner.ID,
					err,
				)
			}
			certificate.PoolOwners = append(
				certificate.PoolOwners,
				lcommon.AddrKeyHash(ownerKeyHash),
			)
		}
		for _, relay := range registration.Relays {
			converted, err := relay.LedgerRelay()
			if err != nil {
				return nil, err
			}
			certificate.Relays = append(certificate.Relays, converted)
		}
		// The ledger allows metadata with an empty URL and an empty hash, so
		// the stored presence flag, not the values, tells it from none.
		if registration.HasMetadata() {
			certificate.PoolMetadata = &lcommon.PoolMetadata{
				Url:  registration.MetadataUrl,
				Hash: lcommon.PoolMetadataHash(registration.MetadataHash),
			}
		}
		ret = append(ret, certificate)
	}
	return ret, nil
}

// GetActivePoolRelays returns relays from each active pool's latest
// registration. The query uses the same chain-position ordering as active-pool
// selection and avoids loading historical registrations into memory.
func (s *Store) GetActivePoolRelays(
	txn types.Txn,
) ([]models.PoolRegistrationRelay, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("GetActivePoolRelays: resolve db: %w", err)
	}
	current, ok, err := currentEpoch(ctx, db)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActivePoolRelays: get current epoch: %w",
			err,
		)
	}
	if !ok {
		return []models.PoolRegistrationRelay{}, nil
	}
	rows, err := db.QueryContext(ctx, `
WITH latest_reg AS (
    SELECT pr.id, pr.pool_id, pr.added_slot,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC,
                        pr.id DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
),
latest_ret AS (
    SELECT rt.pool_id, rt.epoch, rt.added_slot,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        rt.id DESC
           ) rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
)
SELECT relay.ipv4, relay.ipv6, relay.relay_type, relay.hostname, relay.id,
       relay.pool_registration_id, relay.pool_id, relay.port,
       relay.port_present, pool.pool_key_hash
FROM latest_reg reg
LEFT JOIN latest_ret ret ON ret.pool_id = reg.pool_id AND ret.rn = 1
JOIN pool_registration_relay relay ON relay.pool_registration_id = reg.id
JOIN pool ON pool.id = reg.pool_id
WHERE reg.rn = 1
  AND (
      ret.pool_id IS NULL
      OR ret.added_slot < reg.added_slot
      OR (ret.added_slot = reg.added_slot AND ret.synthetic = 0
          AND ret.block_index < reg.block_index)
      OR (ret.added_slot = reg.added_slot AND ret.synthetic = 0
          AND ret.block_index = reg.block_index
          AND ret.cert_index < reg.cert_index)
      OR ret.epoch > ?
  )
ORDER BY relay.id`,
		current,
	)
	if err != nil {
		return nil, fmt.Errorf("GetActivePoolRelays: query pools: %w", err)
	}
	defer rows.Close()
	ret := []models.PoolRegistrationRelay{}
	for rows.Next() {
		var relay models.PoolRegistrationRelay
		var ipv4 []byte
		var ipv6 []byte
		if err := rows.Scan(
			&ipv4,
			&ipv6,
			&relay.Type,
			&relay.Hostname,
			&relay.ID,
			&relay.PoolRegistrationID,
			&relay.PoolID,
			&relay.Port,
			&relay.PortPresent,
			&relay.PoolKeyHash,
		); err != nil {
			return nil, err
		}
		relay.Ipv4 = netIPPointer(ipv4)
		relay.Ipv6 = netIPPointer(ipv6)
		ret = append(ret, relay)
	}
	return ret, rows.Err()
}

// poolsRetiringAtEpochSQL ranks registrations and retirements only for the
// pools that have a retirement targeting the epoch (idx_pool_retirement_epoch).
// A pool whose latest retirement lands on the epoch always has such a row, and
// the ranking still sees all of that pool's history, so a later retirement or
// re-registration supersedes exactly as before. Placeholders: epoch, boundary
// slot, epoch, boundary slot, epoch.
const poolsRetiringAtEpochSQL = `
WITH latest_reg AS (
    SELECT pr.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) AS added_slot, pr.added_slot AS ownership_slot, pr.reward_account,
           pr.reward_account_credential_tag,
           COALESCE(pr.deposit_held, pr.deposit_amount) deposit_held,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), pr.added_slot) DESC, pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.pool_id IN (SELECT cp.pool_id FROM pool_retirement cp WHERE cp.epoch = ?)
      AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = pr.certificate_id), pr.added_slot) < ?
),
latest_ret AS (
    SELECT rt.pool_id, COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) AS added_slot, rt.added_slot AS ownership_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = t.tx_id), rt.added_slot) DESC, rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE rt.pool_id IN (SELECT cp.pool_id FROM pool_retirement cp WHERE cp.epoch = ?)
      AND COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id WHERE lc_cert.id = rt.certificate_id), rt.added_slot) < ?
)
SELECT p.pool_key_hash, reg.reward_account,
       reg.reward_account_credential_tag, reg.deposit_held
FROM pool p
JOIN latest_reg reg ON reg.pool_id = p.id AND reg.rn = 1
JOIN latest_ret ret ON ret.pool_id = p.id AND ret.rn = 1
WHERE ret.epoch = ?
  AND NOT (
      ret.added_slot < reg.added_slot
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot < reg.ownership_slot)
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot = reg.ownership_slot AND ret.synthetic_ret = 0
          AND ret.block_index < reg.block_index)
      OR (ret.added_slot = reg.added_slot AND ret.ownership_slot = reg.ownership_slot AND ret.synthetic_ret = 0
          AND ret.block_index = reg.block_index
          AND ret.cert_index < reg.cert_index)
  )`

func (s *Store) GetPoolsRetiringAtEpoch(
	epoch uint64,
	boundarySlot uint64,
	txn types.Txn,
) ([]models.PoolRetirementRefund, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetPoolsRetiringAtEpoch: resolve db: %w",
			err,
		)
	}
	rows, err := db.QueryContext(
		ctx,
		poolsRetiringAtEpochSQL,
		epoch,
		boundarySlot,
		epoch,
		boundarySlot,
		epoch,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"GetPoolsRetiringAtEpoch: query pools: %w",
			err,
		)
	}
	defer rows.Close()
	ret := []models.PoolRetirementRefund{}
	for rows.Next() {
		var refund models.PoolRetirementRefund
		var deposit sql.NullString
		if err := rows.Scan(
			&refund.PoolKeyHash,
			&refund.RewardAccount,
			&refund.RewardAccountCredentialTag,
			&deposit,
		); err != nil {
			return nil, err
		}
		value, err := parseNullUint64("pool retirement deposit", deposit)
		if err != nil {
			return nil, err
		}
		refund.DepositHeld = types.Uint64(value)
		ret = append(ret, refund)
	}
	return ret, rows.Err()
}

// GetPoolKeyHashesRetiredByEpoch is GetPoolsRetiringAtEpoch's "at or before"
// sibling: same latest-certificate resolution and same cancellation rule, but
// it matches every retirement effective up to and including epoch rather than
// only the one landing on it, and returns bare key hashes because no deposit
// refund is being applied. See MetadataStore's doc comment for why the parity
// checker needs the wider comparison.
//
// "Same resolution" includes the synthetic-retirement key every
// latest-retirement query in the tree shares. A reconcile retirement
// (certificate_id = 0) has no certs/transaction join, so its COALESCE'd
// block_index/cert_index are both zero: without ranking it first and exempting
// it from the same-slot cancellation clauses it would lose the tie-break to any
// certificate-backed registration in its own slot, and the pool would be
// reported as still active. ledgerstate's snapshot import writes exactly that
// shape during bootstrap when ImportPool and RetirePools run at the same slot.
func (s *Store) GetPoolKeyHashesRetiredByEpoch(
	epoch uint64,
	boundarySlot uint64,
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetPoolKeyHashesRetiredByEpoch: resolve db: %w",
			err,
		)
	}
	rows, err := db.QueryContext(ctx, `
WITH latest_reg AS (
    SELECT pr.pool_id, pr.added_slot,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.added_slot < ?
),
latest_ret AS (
    SELECT rt.pool_id, rt.added_slot, rt.epoch,
           CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END synthetic_ret,
           COALESCE(t.block_index, 0) block_index,
           COALESCE(c.cert_index, 0) cert_index,
           ROW_NUMBER() OVER (
               PARTITION BY rt.pool_id
               ORDER BY rt.added_slot DESC,
                        CASE WHEN rt.certificate_id = 0 THEN 1 ELSE 0 END DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC
           ) rn
    FROM pool_retirement rt
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE rt.added_slot < ?
)
SELECT p.pool_key_hash
FROM pool p
JOIN latest_reg reg ON reg.pool_id = p.id AND reg.rn = 1
JOIN latest_ret ret ON ret.pool_id = p.id AND ret.rn = 1
WHERE ret.epoch <= ?
  AND NOT (
      ret.added_slot < reg.added_slot
      OR (ret.added_slot = reg.added_slot AND ret.synthetic_ret = 0
          AND ret.block_index < reg.block_index)
      OR (ret.added_slot = reg.added_slot AND ret.synthetic_ret = 0
          AND ret.block_index = reg.block_index
          AND ret.cert_index < reg.cert_index)
  )`,
		boundarySlot,
		boundarySlot,
		epoch,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"GetPoolKeyHashesRetiredByEpoch: query pools: %w",
			err,
		)
	}
	defer rows.Close()
	ret := [][]byte{}
	for rows.Next() {
		var poolKeyHash []byte
		if err := rows.Scan(&poolKeyHash); err != nil {
			return nil, err
		}
		ret = append(ret, poolKeyHash)
	}
	return ret, rows.Err()
}

func (s *Store) RestorePoolStateAtSlot(
	slot uint64,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// Captured before the delete below removes exactly these rows:
			// restorePoolLatestOpCertSequence needs the set of pool_key_hash
			// values that lose a sequence row to this rollback, and that set
			// is unrecoverable from pool_opcert_sequence once the DELETE has
			// run.
			affectedOpCertPoolKeyHashes, err := queryPoolKeyHashesWithOpCertAfterSlot(
				ctx, db, slot,
			)
			if err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx,
				"DELETE FROM pool_opcert_sequence WHERE slot > ?",
				slot,
			); err != nil {
				return err
			}
			// pool_registration_owner and pool_registration_relay reference
			// pool through a plain foreign key (fk_pool_owners,
			// fk_pool_relays) as well as through their registration. The
			// registration cascade alone is not enough: MySQL checks the
			// direct reference row by row and PostgreSQL checks it before
			// the cascaded child deletes have run, so both reject the pool
			// delete while owner or relay rows remain.
			for _, table := range []string{
				"pool_registration_owner",
				"pool_registration_relay",
			} {
				if _, err := db.ExecContext(ctx, `
DELETE FROM `+table+`
WHERE pool_id IN (
    SELECT pool.id FROM pool
    WHERE NOT EXISTS (
        SELECT 1 FROM pool_registration registration
        WHERE registration.pool_id = pool.id
          AND registration.added_slot <= ?
    )
)`,
					slot,
				); err != nil {
					return err
				}
			}
			if _, err := db.ExecContext(ctx, `
DELETE FROM pool
WHERE NOT EXISTS (
    SELECT 1 FROM pool_registration registration
    WHERE registration.pool_id = pool.id
      AND registration.added_slot <= ?
)`,
				slot,
			); err != nil {
				return err
			}
			if _, err := s.restorePoolDenormalizedFields(ctx, db, slot); err != nil {
				return err
			}
			_, err = s.restorePoolLatestOpCertSequence(
				ctx,
				db,
				affectedOpCertPoolKeyHashes,
			)
			return err
		},
	)
}

// queryPoolKeyHashesWithOpCertAfterSlot returns the distinct pool_key_hash
// values with a pool_opcert_sequence row above slot -- exactly the rows
// RestorePoolStateAtSlot's own DELETE FROM pool_opcert_sequence is about to
// remove. Callers must read this before issuing that delete. Deduplication is
// intentionally outside SQL so SQLite ranges over the slot index instead of
// scanning the pool-ordered history to satisfy DISTINCT.
func queryPoolKeyHashesWithOpCertAfterSlot(
	ctx context.Context,
	db queryer,
	slot uint64,
) ([][]byte, error) {
	rows, err := db.QueryContext(
		ctx,
		PoolOpCertSequencesChangedAfterSQL,
		slot,
	)
	if err != nil {
		return nil, err
	}
	return scanDistinctPoolKeyHashes(rows)
}

// restorePoolDenormalizedFields reverts pledge/cost/margin/VRF/reward-account/
// leios-key state on every pool with a discarded registration above slot,
// restoring each from its surviving prior registration. It returns the
// number of pool rows the UPDATE actually touched, both to let a caller
// observe scope (the "affected" CTE below is what keeps this proportional to
// the rollback rather than to the whole pool table) and to satisfy
// database/sql's normal ExecContext contract.
//
// The affected CTE restricts ranked -- and therefore the UPDATE -- to pools
// with at least one registration strictly above slot; a pool never
// re-registered past the rollback target has nothing to revert and is left
// untouched. Both restrictions matter together: narrowing ranked's row count
// without also collapsing the eight independent correlated-subquery SET
// clauses the original statement used still left SQLite building a fresh
// scan of ranked per column per row, so the fix is this single-join UPDATE
// FROM/JOIN form, not the scope restriction alone.
//
// Preserve the ROW_NUMBER() tie-break order verbatim
// (added_slot DESC, block_index DESC, cert_index DESC, registration.id DESC):
// multiple certificates can land in the same slot, and cert_index alone
// cannot disambiguate across transactions in the same block (see this
// package's cert-ordering invariant).
func (s *Store) restorePoolDenormalizedFields(
	ctx context.Context,
	db queryer,
	slot uint64,
) (int64, error) {
	result, err := db.ExecContext(
		ctx,
		restorePoolDenormalizedFieldsQuery(s.dialect),
		slot,
		slot,
	)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// restorePoolDenormalizedFieldsQuery builds restorePoolDenormalizedFields'
// statement for dialect, factored out from that method so tests can inspect
// the assembled SQL (dialect-specific UPDATE shape, metrics classification)
// without a live database connection.
func restorePoolDenormalizedFieldsQuery(dialect Dialect) string {
	return `
-- name: RestorePoolStateAtSlot :execrows
WITH affected AS (
    SELECT DISTINCT pool_id
    FROM pool_registration
    WHERE added_slot > ?
),
latest AS (
    SELECT pool_id, pledge, cost, margin, vrf_key_hash, reward_account,
           reward_account_credential_tag, leios_key_public,
           leios_key_possession_proof
    FROM (
        SELECT registration.pool_id, registration.pledge, registration.cost,
               registration.margin, registration.vrf_key_hash,
               registration.reward_account,
               registration.reward_account_credential_tag,
               registration.leios_key_public,
               registration.leios_key_possession_proof,
               ROW_NUMBER() OVER (
                   PARTITION BY registration.pool_id
                   ORDER BY registration.added_slot DESC,
                            COALESCE(tx.block_index, 0) DESC,
                            COALESCE(certs.cert_index, 0) DESC,
                            registration.registration_index DESC,
                            registration.id DESC
               ) rn
        FROM pool_registration registration
        JOIN affected ON affected.pool_id = registration.pool_id
        LEFT JOIN certs ON certs.id = registration.certificate_id
        LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
        WHERE registration.added_slot <= ?
    ) ranked
    WHERE rn = 1
)
` + dialect.UpdateFromJoinSQL(
		"pool",
		"latest",
		"latest.pool_id = pool.id",
		[]JoinAssignment{
			{Column: "pledge", Expr: "latest.pledge"},
			{Column: "cost", Expr: "latest.cost"},
			{Column: "margin", Expr: "latest.margin"},
			{Column: "vrf_key_hash", Expr: "latest.vrf_key_hash"},
			{Column: "reward_account", Expr: "latest.reward_account"},
			{
				Column: "reward_account_credential_tag",
				Expr:   "latest.reward_account_credential_tag",
			},
			{Column: "leios_key_public", Expr: "latest.leios_key_public"},
			{
				Column: "leios_key_possession_proof",
				Expr:   "latest.leios_key_possession_proof",
			},
		},
	)
}

// restorePoolLatestOpCertSequence restores latest_op_cert_sequence only for
// the pools named by poolKeyHashes -- the ones whose pool_opcert_sequence
// rows RestorePoolStateAtSlot's DELETE actually removed -- rather than
// recomputing it for every pool in the table. It returns the total number of
// pool rows updated across all chunks.
//
// Chunked to stay within dialect.ParameterLimit(), reserving one parameter
// for the zero fallback: an unbounded disaster-recovery truncate
// (database/lifecycle) can affect far more pools in one call than a live,
// security-parameter-bounded rollback ever would.
func (s *Store) restorePoolLatestOpCertSequence(
	ctx context.Context,
	db queryer,
	poolKeyHashes [][]byte,
) (int64, error) {
	var total int64
	parameterLimit := s.dialect.ParameterLimit()
	if len(poolKeyHashes) > 0 && parameterLimit < 2 {
		return total, fmt.Errorf(
			"SQL parameter limit %d cannot restore pool op-cert sequences",
			parameterLimit,
		)
	}
	batchSize := parameterLimit - 1
	for start := 0; start < len(poolKeyHashes); start += batchSize {
		end := min(start+batchSize, len(poolKeyHashes))
		batch := poolKeyHashes[start:end]
		args := make([]any, 1, len(batch)+1)
		args[0] = encodeOpCertSequence(0)
		for _, hash := range batch {
			args = append(args, hash)
		}
		result, err := db.ExecContext(ctx, `
UPDATE pool
SET latest_op_cert_sequence = COALESCE((
    SELECT MAX(sequence) FROM pool_opcert_sequence sequence
    WHERE sequence.pool_key_id = (
        SELECT id FROM credential WHERE hash = pool.pool_key_hash)
), ?)
WHERE pool_key_hash IN (`+bindPlaceholders(len(batch))+`)`,
			args...,
		)
		if err != nil {
			return total, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return total, err
		}
		total += n
	}
	return total, nil
}

const poolSelectColumns = `
SELECT margin, pool_key_hash, vrf_key_hash, reward_account,
       latest_op_cert_sequence, reward_account_credential_tag, id,
       pledge, cost, leios_key_public, leios_key_possession_proof
FROM pool WHERE `

// poolByKeyHashQuery is the pool lookup GetPool issues.
const poolByKeyHashQuery = "-- name: GetPoolByKeyHash :one" +
	poolSelectColumns + "pool_key_hash = ? LIMIT 1"

const poolByIDQuery = "-- name: GetPoolByID :one" +
	poolSelectColumns + "id = ? LIMIT 1"

func queryPool(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) (*models.Pool, error) {
	return scanPoolOrNil(scanPool(db.QueryRowContext(ctx, query, args...)))
}

// scanPoolOrNil maps sql.ErrNoRows from scanPool to a nil pool.
func scanPoolOrNil(pool *models.Pool, err error) (*models.Pool, error) {
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return pool, err
}

type rowScanner interface {
	Scan(...any) error
}

func scanPool(row rowScanner) (*models.Pool, error) {
	var pool models.Pool
	var margin sql.NullString
	var latest sql.NullInt64
	var credentialTag int64
	var pledge sql.NullString
	var cost sql.NullString
	err := row.Scan(
		&margin,
		&pool.PoolKeyHash,
		&pool.VrfKeyHash,
		&pool.RewardAccount,
		&latest,
		&credentialTag,
		&pool.ID,
		&pledge,
		&cost,
		&pool.LeiosKeyPublic,
		&pool.LeiosKeyPossessionProof,
	)
	if err != nil {
		return nil, err
	}
	pool.Margin, err = parseRat(margin)
	if err != nil {
		return nil, err
	}
	pledgeValue, err := parseNullUint64("pool pledge", pledge)
	if err != nil {
		return nil, err
	}
	costValue, err := parseNullUint64("pool cost", cost)
	if err != nil {
		return nil, err
	}
	if latest.Valid {
		pool.LatestOpCertSequence = decodeOpCertSequence(latest.Int64)
	}
	pool.RewardAccountCredentialTag = uint8(credentialTag)
	pool.Pledge = types.Uint64(pledgeValue)
	pool.Cost = types.Uint64(costValue)
	return &pool, nil
}

func (s *Store) loadPoolAssociations(
	ctx context.Context,
	db queryer,
	pool *models.Pool,
	latestOnly bool,
) error {
	pool.Registration = []models.PoolRegistration{}
	pool.Retirement = []models.PoolRetirement{}
	// One fixed name per shape: the LIMIT 1 form is a different statement.
	name, limit := "GetPoolRegistrationsByPoolID :many", ""
	if latestOnly {
		name, limit = "GetLatestPoolRegistrationByPoolID :one", " LIMIT 1"
	}
	query := "-- name: " + name + `
SELECT p.margin, p.metadata_url, p.vrf_key_hash, p.pool_key_hash, p.reward_account,
       p.reward_account_credential_tag, p.metadata_hash, p.pledge, p.cost,
       p.certificate_id, p.id, p.pool_id, p.added_slot, p.deposit_amount,
       p.leios_key_public, p.leios_key_possession_proof,
       p.leios_key_registration_age_unknown,
       p.leios_key_registration_epoch,
       p.registration_index,
       p.metadata_present
FROM pool_registration p
LEFT JOIN certs c ON c.id = p.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE p.pool_id = ?
ORDER BY p.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC, p.registration_index DESC,
         p.id DESC` + limit
	rows, err := db.QueryContext(ctx, query, pool.ID)
	if err != nil {
		return fmt.Errorf("load pool registrations query: %w", err)
	}
	// Collect every registration row and fully close this cursor before
	// issuing any nested owner/relay query on the same queryer. On SQLite,
	// concurrently open cursors on one connection are fine, but MySQL and
	// PostgreSQL connections are strictly request/response: issuing a new
	// query while this outer result set is still open corrupts the
	// connection (observed as go-sql-driver/mysql's "busy buffer" /
	// "unexpected sequence nr", and equivalent protocol-desync failures on
	// PostgreSQL) once that connection is returned to the pool and reused
	// -- see the conformance suite's real-backend investigation. Load
	// children only after this cursor is closed, matching the safe
	// collect-then-batch-load pattern loadPoolsAssociations already uses.
	registrations := make([]*models.PoolRegistration, 0)
	for rows.Next() {
		registration, err := scanPoolRegistration(rows)
		if err != nil {
			rows.Close()
			return err
		}
		registrations = append(registrations, registration)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, registration := range registrations {
		if err := loadPoolRegistrationChildren(ctx, db, registration); err != nil {
			return err
		}
		pool.Registration = append(pool.Registration, *registration)
	}
	rows, err = db.QueryContext(ctx, `-- name: GetPoolRetirementsByPoolID :many
SELECT r.pool_key_hash, r.certificate_id, r.id, r.pool_id, r.epoch, r.added_slot
FROM pool_retirement r
LEFT JOIN certs c ON c.id = r.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE r.pool_id = ?
ORDER BY r.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC,
         CASE WHEN r.certificate_id = 0 THEN 1 ELSE 0 END DESC, r.id DESC`,
		pool.ID,
	)
	if err != nil {
		return err
	}
	for rows.Next() {
		var retirement models.PoolRetirement
		var certificateID sql.NullInt64
		var epoch sql.NullInt64
		var addedSlot sql.NullInt64
		if err := rows.Scan(
			&retirement.PoolKeyHash,
			&certificateID,
			&retirement.ID,
			&retirement.PoolID,
			&epoch,
			&addedSlot,
		); err != nil {
			rows.Close()
			return err
		}
		retirement.CertificateID = uint(certificateID.Int64)
		retirement.Epoch = uint64(epoch.Int64)
		retirement.AddedSlot = uint64(addedSlot.Int64)
		pool.Retirement = append(pool.Retirement, retirement)
		if latestOnly {
			break
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return rows.Err()
}

// loadPoolsAssociations hydrates all registrations, owners, and relays for a
// pool slice with bounded set queries.  GetPools is used by pool-list APIs and
// ledger snapshots, where the old per-pool loader issued three round trips for
// every result.  Keep the association order identical to loadPoolAssociations
// while reducing the query count to one query per association table (per
// parameter-limit chunk).
func (s *Store) loadPoolsAssociations(
	ctx context.Context,
	db queryer,
	pools []models.Pool,
) error {
	if len(pools) == 0 {
		return nil
	}
	poolIDs := make([]any, len(pools))
	poolByID := make(map[uint]int, len(pools))
	for i := range pools {
		pools[i].Registration = []models.PoolRegistration{}
		pools[i].Retirement = []models.PoolRetirement{}
		poolIDs[i] = pools[i].ID
		poolByID[pools[i].ID] = i
	}
	for start := 0; start < len(poolIDs); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(poolIDs))
		query := `
SELECT p.margin, p.metadata_url, p.vrf_key_hash, p.pool_key_hash, p.reward_account,
       p.reward_account_credential_tag, p.metadata_hash, p.pledge, p.cost,
       p.certificate_id, p.id, p.pool_id, p.added_slot, p.deposit_amount,
       p.leios_key_public, p.leios_key_possession_proof,
       p.leios_key_registration_age_unknown,
       p.leios_key_registration_epoch,
       p.registration_index,
       p.metadata_present
FROM pool_registration p
LEFT JOIN certs c ON c.id = p.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE p.pool_id IN (` + bindPlaceholders(end-start) + `)
ORDER BY p.pool_id, p.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC, p.registration_index DESC,
         p.id DESC`
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(query),
			poolIDs[start:end]...,
		)
		if err != nil {
			return fmt.Errorf("load pool registrations query: %w", err)
		}
		for rows.Next() {
			registration, err := scanPoolRegistration(rows)
			if err != nil {
				rows.Close()
				return err
			}
			poolIndex, ok := poolByID[registration.PoolID]
			if !ok {
				rows.Close()
				return fmt.Errorf(
					"pool registration %d references unknown pool %d",
					registration.ID,
					registration.PoolID,
				)
			}
			pools[poolIndex].Registration = append(
				pools[poolIndex].Registration,
				*registration,
			)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	registrationCount := 0
	for poolIndex := range pools {
		registrationCount += len(pools[poolIndex].Registration)
	}
	registrations := make([]*models.PoolRegistration, 0, registrationCount)
	for poolIndex := range pools {
		for registrationIndex := range pools[poolIndex].Registration {
			registrations = append(
				registrations,
				&pools[poolIndex].Registration[registrationIndex],
			)
		}
	}
	if err := loadPoolRegistrationChildrenBatch(ctx, db, registrations); err != nil {
		return err
	}
	if err := s.loadPoolRetirementsBatch(ctx, db, pools); err != nil {
		return err
	}
	return s.loadPoolCertEffectiveSlots(ctx, db, pools)
}

// loadPoolCertEffectiveSlots fills EffectiveSlot on each registration and
// retirement whose certificate is part of a Leios closure whose context slot
// differs from the slot the certificate was added at.
func (s *Store) loadPoolCertEffectiveSlots(
	ctx context.Context,
	db queryer,
	pools []models.Pool,
) error {
	type target struct {
		added uint64
		set   func(uint64)
	}
	byCert := make(map[uint][]target)
	var ids []any
	add := func(id uint, added uint64, set func(uint64)) {
		if id == 0 {
			return
		}
		if _, ok := byCert[id]; !ok {
			ids = append(ids, id)
		}
		byCert[id] = append(byCert[id], target{added, set})
	}
	for i := range pools {
		for j := range pools[i].Registration {
			r := &pools[i].Registration[j]
			add(
				r.CertificateID,
				r.AddedSlot,
				func(v uint64) { r.EffectiveSlot = v },
			)
		}
		for j := range pools[i].Retirement {
			r := &pools[i].Retirement[j]
			add(
				r.CertificateID,
				r.AddedSlot,
				func(v uint64) { r.EffectiveSlot = v },
			)
		}
	}
	for start := 0; start < len(ids); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(ids))
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(`
SELECT c.id, lc.slot
FROM certs c
JOIN leios_transaction_context lc ON lc.transaction_id = c.transaction_id
WHERE c.id IN (`+bindPlaceholders(end-start)+`)`),
			ids[start:end]...,
		)
		if err != nil {
			return fmt.Errorf("load pool certificate effective slots: %w", err)
		}
		for rows.Next() {
			var id uint
			var slot int64
			if err := rows.Scan(&id, &slot); err != nil {
				rows.Close()
				return err
			}
			for _, t := range byCert[id] {
				if uint64(
					slot,
				) != t.added { //nolint:gosec // a slot is stored as a non-negative int64
					t.set(
						uint64(slot),
					) //nolint:gosec // a slot is stored as a non-negative int64
				}
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) loadPoolRetirementsBatch(
	ctx context.Context,
	db queryer,
	pools []models.Pool,
) error {
	poolIDs := make([]any, len(pools))
	poolByID := make(map[uint]int, len(pools))
	for i := range pools {
		poolIDs[i] = pools[i].ID
		poolByID[pools[i].ID] = i
	}
	for start := 0; start < len(poolIDs); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(poolIDs))
		query := `
SELECT r.pool_key_hash, r.certificate_id, r.id, r.pool_id, r.epoch, r.added_slot
FROM pool_retirement r
LEFT JOIN certs c ON c.id = r.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE r.pool_id IN (` + bindPlaceholders(end-start) + `)
ORDER BY r.pool_id, r.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC,
         CASE WHEN r.certificate_id = 0 THEN 1 ELSE 0 END DESC, r.id DESC`
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(query),
			poolIDs[start:end]...)
		if err != nil {
			return fmt.Errorf("load pool retirements: %w", err)
		}
		for rows.Next() {
			var retirement models.PoolRetirement
			var certificateID, epoch, addedSlot sql.NullInt64
			if err := rows.Scan(&retirement.PoolKeyHash, &certificateID, &retirement.ID, &retirement.PoolID, &epoch, &addedSlot); err != nil {
				rows.Close()
				return err
			}
			retirement.CertificateID = uint(certificateID.Int64)
			retirement.Epoch = uint64(epoch.Int64)
			retirement.AddedSlot = uint64(addedSlot.Int64)
			index, ok := poolByID[retirement.PoolID]
			if !ok {
				rows.Close()
				return fmt.Errorf(
					"pool retirement %d references unknown pool %d",
					retirement.ID,
					retirement.PoolID,
				)
			}
			pools[index].Retirement = append(
				pools[index].Retirement,
				retirement,
			)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func scanPoolRegistration(
	row rowScanner,
) (*models.PoolRegistration, error) {
	var registration models.PoolRegistration
	var margin sql.NullString
	var metadataURL sql.NullString
	var credentialTag int64
	var pledge sql.NullString
	var cost sql.NullString
	var deposit sql.NullString
	var certificateID sql.NullInt64
	var addedSlot sql.NullInt64
	err := row.Scan(
		&margin,
		&metadataURL,
		&registration.VrfKeyHash,
		&registration.PoolKeyHash,
		&registration.RewardAccount,
		&credentialTag,
		&registration.MetadataHash,
		&pledge,
		&cost,
		&certificateID,
		&registration.ID,
		&registration.PoolID,
		&addedSlot,
		&deposit,
		&registration.LeiosKeyPublic,
		&registration.LeiosKeyPossessionProof,
		&registration.LeiosKeyRegistrationAgeUnknown,
		&registration.LeiosKeyRegistrationEpoch,
		&registration.RegistrationIndex,
		&registration.MetadataPresent,
	)
	if err != nil {
		return nil, err
	}
	registration.Margin, err = parseRat(margin)
	if err != nil {
		return nil, err
	}
	pledgeValue, err := parseNullUint64("pool registration pledge", pledge)
	if err != nil {
		return nil, err
	}
	costValue, err := parseNullUint64("pool registration cost", cost)
	if err != nil {
		return nil, err
	}
	depositValue, err := parseNullUint64(
		"pool registration deposit",
		deposit,
	)
	if err != nil {
		return nil, err
	}
	registration.MetadataUrl = metadataURL.String
	registration.CertificateID = uint(certificateID.Int64)
	registration.AddedSlot = uint64(addedSlot.Int64)
	registration.RewardAccountCredentialTag = uint8(credentialTag)
	registration.Pledge = types.Uint64(pledgeValue)
	registration.Cost = types.Uint64(costValue)
	registration.DepositAmount = types.Uint64(depositValue)
	registration.Owners = []models.PoolRegistrationOwner{}
	registration.Relays = []models.PoolRegistrationRelay{}
	return &registration, nil
}

func loadPoolRegistrationChildren(
	ctx context.Context,
	db queryer,
	registration *models.PoolRegistration,
) error {
	rows, err := db.QueryContext(ctx, `-- name: GetPoolRegistrationOwners :many
SELECT key_hash, id, pool_registration_id, pool_id
FROM pool_registration_owner
WHERE pool_registration_id = ?`,
		registration.ID,
	)
	if err != nil {
		return err
	}
	for rows.Next() {
		var owner models.PoolRegistrationOwner
		if err := rows.Scan(
			&owner.KeyHash,
			&owner.ID,
			&owner.PoolRegistrationID,
			&owner.PoolID,
		); err != nil {
			rows.Close()
			return err
		}
		registration.Owners = append(registration.Owners, owner)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows, err = db.QueryContext(ctx, `-- name: GetPoolRegistrationRelays :many
SELECT ipv4, ipv6, relay_type, hostname, id, pool_registration_id, pool_id, port,
       port_present
FROM pool_registration_relay
WHERE pool_registration_id = ?`,
		registration.ID,
	)
	if err != nil {
		return err
	}
	for rows.Next() {
		var relay models.PoolRegistrationRelay
		var ipv4 []byte
		var ipv6 []byte
		if err := rows.Scan(
			&ipv4,
			&ipv6,
			&relay.Type,
			&relay.Hostname,
			&relay.ID,
			&relay.PoolRegistrationID,
			&relay.PoolID,
			&relay.Port,
			&relay.PortPresent,
		); err != nil {
			rows.Close()
			return err
		}
		relay.Ipv4 = netIPPointer(ipv4)
		relay.Ipv6 = netIPPointer(ipv6)
		registration.Relays = append(registration.Relays, relay)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return rows.Err()
}

// loadPoolRegistrationChildrenBatch hydrates all owner and relay rows for a
// registration slice with two queries per parameter-limited chunk. Keeping
// the grouping in memory avoids the per-registration N+1 query pattern used
// by the legacy helper while preserving child insertion order.
func loadPoolRegistrationChildrenBatch(
	ctx context.Context,
	db queryer,
	registrations []*models.PoolRegistration,
) error {
	if len(registrations) == 0 {
		return nil
	}
	byID := make(map[uint]*models.PoolRegistration, len(registrations))
	ids := make([]any, len(registrations))
	for i, registration := range registrations {
		registration.Owners = []models.PoolRegistrationOwner{}
		registration.Relays = []models.PoolRegistrationRelay{}
		byID[registration.ID] = registration
		ids[i] = registration.ID
	}
	for start := 0; start < len(ids); start += 400 {
		end := min(start+400, len(ids))
		rows, err := db.QueryContext(ctx, `
SELECT key_hash, id, pool_registration_id, pool_id
FROM pool_registration_owner
WHERE pool_registration_id IN (`+bindPlaceholders(end-start)+`)
ORDER BY id`, ids[start:end]...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var owner models.PoolRegistrationOwner
			if err := rows.Scan(&owner.KeyHash, &owner.ID, &owner.PoolRegistrationID, &owner.PoolID); err != nil {
				rows.Close()
				return err
			}
			if registration := byID[owner.PoolRegistrationID]; registration != nil {
				registration.Owners = append(registration.Owners, owner)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		rows, err = db.QueryContext(ctx, `
SELECT ipv4, ipv6, relay_type, hostname, id, pool_registration_id, pool_id, port,
       port_present
FROM pool_registration_relay
WHERE pool_registration_id IN (`+bindPlaceholders(end-start)+`)
ORDER BY id`, ids[start:end]...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var relay models.PoolRegistrationRelay
			var ipv4, ipv6 []byte
			if err := rows.Scan(&ipv4, &ipv6, &relay.Type, &relay.Hostname, &relay.ID, &relay.PoolRegistrationID, &relay.PoolID, &relay.Port, &relay.PortPresent); err != nil {
				rows.Close()
				return err
			}
			relay.Ipv4 = netIPPointer(ipv4)
			relay.Ipv6 = netIPPointer(ipv6)
			if registration := byID[relay.PoolRegistrationID]; registration != nil {
				registration.Relays = append(registration.Relays, relay)
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	return nil
}

func queryReturnedID(
	ctx context.Context,
	db queryer,
	query string,
	args ...any,
) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, query, args...).Scan(&id)
	return id, err
}

// latestPoolEventIsRetirement compares registration and retirement events at
// their complete chain position. Slot alone is insufficient because multiple
// certificates may occur in one slot; the transaction block index and
// certificate index provide the remaining ordering, with retirement events
// winning ties through the synthetic is_retirement component.
func latestPoolEventIsRetirement(
	ctx context.Context,
	db queryer,
	poolID uint,
) (bool, error) {
	var retirement bool
	err := db.QueryRowContext(ctx, `
WITH events AS (
    SELECT 0 AS is_retirement, p.added_slot,
           COALESCE(tx.block_index, 0) AS block_index,
           COALESCE(c.cert_index, 0) AS cert_index,
           p.registration_index AS registration_index,
           p.id AS event_id
    FROM pool_registration p
    LEFT JOIN certs c ON c.id = p.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
    WHERE p.pool_id = ?
    UNION ALL
    SELECT 1 AS is_retirement, r.added_slot,
           COALESCE(tx.block_index, 0), COALESCE(c.cert_index, 0), 0, r.id
    FROM pool_retirement r
    LEFT JOIN certs c ON c.id = r.certificate_id
    LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
    WHERE r.pool_id = ?
)
SELECT is_retirement FROM events
ORDER BY added_slot DESC, block_index DESC, cert_index DESC,
         is_retirement DESC, registration_index DESC, event_id DESC
LIMIT 1`, poolID, poolID).Scan(&retirement)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return retirement, err
}

func parseRat(value sql.NullString) (*types.Rat, error) {
	return parseNullableRat(value)
}

func netIPValue(value *net.IP) any {
	if value == nil {
		return nil
	}
	return []byte(*value)
}

func netIPPointer(value []byte) *net.IP {
	if len(value) == 0 {
		return nil
	}
	ip := net.IP(value)
	return &ip
}

func currentEpoch(ctx context.Context, db queryer) (uint64, bool, error) {
	var epoch sql.NullInt64
	err := db.QueryRowContext(ctx, `
SELECT epoch_id FROM epoch
WHERE start_slot <= (SELECT slot FROM tip WHERE id = 1)
ORDER BY start_slot DESC
LIMIT 1`).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return uint64(epoch.Int64), true, nil
}

func (s *Store) GetPoolDepositsHeld(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn types.Txn,
) (map[string]uint64, error) {
	return s.poolDepositsHeld(poolKeyHashes, nil, txn)
}

// GetPoolDepositsHeldAtSlot is GetPoolDepositsHeld over the registrations
// added at or before slot, so each deposit is the one the pool held then.
func (s *Store) GetPoolDepositsHeldAtSlot(
	poolKeyHashes []lcommon.PoolKeyHash,
	slot uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	return s.poolDepositsHeld(poolKeyHashes, &slot, txn)
}

// poolDepositsHeld reads each pool's latest registration's retained deposit,
// restricted to registrations added at or before *slot when slot is set.
func (s *Store) poolDepositsHeld(
	poolKeyHashes []lcommon.PoolKeyHash,
	slot *uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	ret := make(map[string]uint64, len(poolKeyHashes))
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	slotWhere := ""
	if slot != nil {
		slotWhere = " AND pr.added_slot <= ?"
	}
	for start := 0; start < len(poolKeyHashes); start += activeDelegatorChunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+activeDelegatorChunkSize, len(poolKeyHashes))
		args := make([]any, 0, end-start+1)
		for _, poolKeyHash := range poolKeyHashes[start:end] {
			args = append(args, poolKeyHash.Bytes())
		}
		placeholders := bindPlaceholders(len(args))
		if slot != nil {
			args = append(args, *slot)
		}
		rows, err := db.QueryContext(ctx, `
SELECT pool_key_hash, held FROM (
    SELECT pr.pool_key_hash pool_key_hash,
           COALESCE(pr.deposit_held, pr.deposit_amount) held,
           ROW_NUMBER() OVER (
               PARTITION BY pr.pool_id
               ORDER BY pr.added_slot DESC,
                        COALESCE(t.block_index, 0) DESC,
                        COALESCE(c.cert_index, 0) DESC,
                        pr.registration_index DESC
           ) rn
    FROM pool_registration pr
    LEFT JOIN certs c ON c.id = pr.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE pr.pool_key_hash IN (`+placeholders+`)`+slotWhere+`
) latest WHERE rn = 1`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf("get pool deposits held: %w", err)
		}
		for rows.Next() {
			var hash []byte
			var held sql.NullString
			if err := rows.Scan(&hash, &held); err != nil {
				rows.Close()
				return nil, err
			}
			if !held.Valid || held.String == "" {
				continue
			}
			value, err := parseUint64("pool deposit held", held.String)
			if err != nil {
				rows.Close()
				return nil, err
			}
			ret[string(hash)] = value
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// GetPoolRetirementsBeforeSlot returns the retirement certificates of the pool
// with row ID poolID that take effect before slot and were added at or before
// appliedSlot, newest first, each with AddedSlot set to the slot it takes
// effect at.
func (s *Store) GetPoolRetirementsBeforeSlot(
	poolID uint,
	slot uint64,
	appliedSlot uint64,
	txn types.Txn,
) ([]models.PoolRetirement, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// A certified closure's retirement takes effect at the closure's ledger
	// context slot, which precedes the slot it was applied at; the
	// registration reads rank by the same slot, and callers compare the two.
	rows, err := db.QueryContext(ctx, `-- name: GetPoolRetirementsBeforeSlot :many
WITH r AS (
  SELECT pr.pool_key_hash, pr.certificate_id, pr.id, pr.pool_id, pr.epoch,
         COALESCE((SELECT lc.slot FROM leios_transaction_context lc
                   JOIN certs lc_cert ON lc_cert.transaction_id = lc.transaction_id
                   WHERE lc_cert.id = pr.certificate_id), pr.added_slot) AS effective_slot
  FROM pool_retirement pr
  WHERE pr.pool_id = ? AND pr.added_slot <= ?
)
SELECT pool_key_hash, certificate_id, id, pool_id, epoch, effective_slot
FROM r
WHERE effective_slot < ?
ORDER BY effective_slot DESC, id DESC`,
		poolID, appliedSlot, slot,
	)
	if err != nil {
		return nil, fmt.Errorf("get pool retirements before slot: %w", err)
	}
	defer rows.Close()
	ret := []models.PoolRetirement{}
	for rows.Next() {
		var retirement models.PoolRetirement
		var certificateID, epoch, addedSlot sql.NullInt64
		if err := rows.Scan(
			&retirement.PoolKeyHash,
			&certificateID,
			&retirement.ID,
			&retirement.PoolID,
			&epoch,
			&addedSlot,
		); err != nil {
			return nil, fmt.Errorf("scan pool retirement: %w", err)
		}
		retirement.CertificateID = uint(certificateID.Int64)
		retirement.Epoch = uint64(epoch.Int64)
		retirement.AddedSlot = uint64(addedSlot.Int64)
		ret = append(ret, retirement)
	}
	return ret, rows.Err()
}

// GetTransactionLedgerContextSlot returns the ledger context slot recorded for
// the transaction with row ID txID, and false when it has none.
func (s *Store) GetTransactionLedgerContextSlot(
	txID uint,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	var slot int64
	err = db.QueryRowContext(ctx, `-- name: GetTransactionLedgerContextSlot :one
SELECT slot FROM leios_transaction_context WHERE transaction_id = ?`,
		txID,
	).Scan(&slot)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf(
			"get transaction ledger context slot: %w", err,
		)
	}
	ret, err := checkedUint64(slot)
	if err != nil {
		return 0, false, err
	}
	return ret, true, nil
}
