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
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/migrations"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

const sqliteAccountColumns = "staking_key, credential_tag, pool, drep, id, " +
	"added_slot, created_slot, certificate_id, reward, drep_type, active, " +
	"expiration_epoch"

func (s *Store) CreateAccount(
	txn types.Txn,
	account *models.Account,
) error {
	if account == nil {
		return errors.New("create account: account is nil")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			ref := models.NewStakeCredentialRef(
				account.CredentialTag, account.StakingKey,
			)
			return s.trackDRepPower(ctx, db, []models.StakeCredentialRef{ref},
				func(ctx context.Context) error {
					q := s.operationalQueries(db)
					params, err := accountParams(account)
					if err != nil {
						return err
					}
					id, err := q.CreateAccount(
						ctx,
						sqlitequery.CreateAccountParams(params),
					)
					if err != nil {
						return fmt.Errorf("create account: %w", err)
					}
					account.ID = uint(id)
					account.Active = params.Active.Bool
					if isPredefinedDRepType(account.DrepType) {
						if err := s.refreshDRepDelegationPositions(
							ctx, db, []models.StakeCredentialRef{ref},
						); err != nil {
							return err
						}
					}
					return s.refreshRewardLiveStakeAggregate(
						ctx, db, ref, account.AddedSlot,
					)
				})
		},
	)
}

// ImportAccount writes a snapshot-imported or genesis-delegated account row
// together with the baseline a later rollback restores it to. Both writes share
// one transaction: an account row committed without its baseline leaves
// RestoreAccountStateAtSlot deriving the pre-fix state for that credential, and
// nothing rewrites the baseline afterwards unless the account is imported
// again.
func (s *Store) ImportAccount(
	account *models.Account,
	txn types.Txn,
) error {
	if account == nil {
		return errors.New("import account: account is nil")
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			ref := models.NewStakeCredentialRef(
				account.CredentialTag, account.StakingKey,
			)
			return s.trackDRepPower(ctx, db, []models.StakeCredentialRef{ref},
				func(ctx context.Context) error {
					params, err := accountParams(account)
					if err != nil {
						return err
					}
					id, err := s.operationalQueries(db).ImportAccount(
						ctx,
						sqlitequery.ImportAccountParams(params),
					)
					if err != nil {
						return fmt.Errorf("import account: %w", err)
					}
					if err := writeAccountImportBaseline(ctx, db, account); err != nil {
						return fmt.Errorf("import account: %w", err)
					}
					account.ID = uint(id)
					if !isPredefinedDRepType(account.DrepType) {
						return nil
					}
					return s.refreshDRepDelegationPositions(
						ctx, db, []models.StakeCredentialRef{ref},
					)
				})
		},
	)
}

// accountImportBaseline is the account state a Mithril snapshot import or a
// Shelley genesis stake delegation established. It stands in for the
// registration certificate this database does not hold, so a rollback can
// restore the pre-certificate state instead of keeping the state a rolled-away
// certificate wrote.
type accountImportBaseline struct {
	position accountCertificatePosition
	pool     []byte
	drep     []byte
	drepType uint64
	active   bool
}

// requireAccountBaselineTransaction refuses a baseline write issued on the
// autocommit handle. A baseline is only meaningful in the same transaction as
// the account row it describes, so a caller that resolved its handle through
// dbFromTxn with a nil txn would commit the two independently and leave a
// rollback deriving state that contradicts the account row. Failing here turns
// that split into an error rather than silent divergence.
func requireAccountBaselineTransaction(db queryer) error {
	for {
		if _, ok := db.(*sql.Tx); ok {
			return nil
		}
		// Both wrapper types unwrap the same way (a queryer field holding the
		// handle underneath); countingQueryer has to be checked here for the
		// same reason stmtForQueryer in prepared_stmt.go does: whenever
		// Config.PromRegistry is set, Store.instrumentedQueryer wraps every
		// handle it hands out in countingQueryer, including the *sql.Tx a
		// real write transaction passes down to this check. Without this
		// case, a real write transaction's *sql.Tx would never be seen
		// (countingQueryer, not dialectQueryer, is the outermost type in the
		// sqlite case), and this would reject every account-baseline write
		// as "outside a write transaction" on a metrics-enabled Store.
		if wrapped, ok := db.(countingQueryer); ok {
			db = wrapped.queryer
			continue
		}
		if wrapped, ok := db.(barrierQueryer); ok {
			db = wrapped.queryer
			continue
		}
		wrapped, ok := db.(dialectQueryer)
		if !ok {
			return errors.New(
				"account import baseline write outside a write transaction",
			)
		}
		db = wrapped.queryer
	}
}

// writeAccountImportBaseline records the baseline for an imported account.
// Re-importing an account (a second bootstrap into the same database) replaces
// it, because the newer snapshot is then the earliest state this database can
// reach.
func writeAccountImportBaseline(
	ctx context.Context,
	db queryer,
	account *models.Account,
) error {
	if err := requireAccountBaselineTransaction(db); err != nil {
		return err
	}
	// The baseline is read back by equality on the credential, which no NULL
	// or empty key can match, and its primary key rejects NULL outright.
	if len(account.StakingKey) == 0 {
		return errors.New(
			"write account import baseline: empty staking key",
		)
	}
	addedSlot, err := checkedInt64(account.AddedSlot)
	if err != nil {
		return err
	}
	drepType, err := checkedInt64(account.DrepType)
	if err != nil {
		return err
	}
	var deposit any
	if account.ImportDeposit != nil {
		deposit = decimalUint64(*account.ImportDeposit)
	}
	if _, err := db.ExecContext(ctx, `-- name: UpsertAccountImportBaseline :exec
INSERT INTO account_import_baseline (
    credential_tag, staking_key, pool, drep, drep_type, active, added_slot,
    deposit_amount
) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (credential_tag, staking_key) DO UPDATE SET
    pool = excluded.pool,
    drep = excluded.drep,
    drep_type = excluded.drep_type,
    active = excluded.active,
    added_slot = excluded.added_slot,
    deposit_amount = excluded.deposit_amount`,
		account.CredentialTag,
		account.StakingKey,
		nullBytes(account.Pool),
		nullBytes(account.Drep),
		drepType,
		account.Active,
		addedSlot,
		deposit,
	); err != nil {
		return fmt.Errorf("write account import baseline: %w", err)
	}
	return nil
}

// GetAccountImportRegistrationByCredential returns the virtual registration
// established by an import or genesis baseline. A nil Deposit means the
// baseline predates deposit preservation; callers must not substitute the
// current protocol-parameter value for an unknown historical deposit.
func (s *Store) GetAccountImportRegistrationByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (*models.AccountImportRegistration, error) {
	if len(stakingKey) == 0 {
		return nil, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var (
		active    bool
		addedSlot int64
		raw       sql.NullString
	)
	err = db.QueryRowContext(ctx, `-- name: GetAccountImportBaselineState :one
SELECT active, added_slot, deposit_amount
FROM account_import_baseline
WHERE credential_tag = ? AND staking_key = ?`,
		credentialTag,
		stakingKey,
	).Scan(&active, &addedSlot, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read account import registration: %w", err)
	}
	if !active {
		return nil, nil
	}
	slot, err := checkedUint64(addedSlot)
	if err != nil {
		return nil, fmt.Errorf("read account import registration: %w", err)
	}
	ret := &models.AccountImportRegistration{AddedSlot: slot}
	if raw.Valid {
		deposit, err := parseUint64("account import deposit", raw.String)
		if err != nil {
			return nil, err
		}
		ret.Deposit = &deposit
	}
	return ret, nil
}

// IterateAccountImportBaselines calls fn with every account import baseline,
// active or not.
func (s *Store) IterateAccountImportBaselines(
	txn types.Txn,
	fn func(models.AccountImportBaselineRow) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key, pool, drep, drep_type, active,
    added_slot, deposit_amount
FROM account_import_baseline`)
	if err != nil {
		return fmt.Errorf("iterate account import baselines: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.AccountImportBaselineRow
		var addedSlot int64
		var drepType sql.NullInt64
		var raw sql.NullString
		if err := rows.Scan(
			&row.CredentialTag, &row.StakingKey, &row.Pool, &row.Drep,
			&drepType, &row.Active, &addedSlot, &raw,
		); err != nil {
			return fmt.Errorf("iterate account import baselines: %w", err)
		}
		if drepType.Valid {
			row.DrepType, err = checkedUint64(drepType.Int64)
			if err != nil {
				return fmt.Errorf("iterate account import baselines: %w", err)
			}
		}
		row.AddedSlot, err = checkedUint64(addedSlot)
		if err != nil {
			return fmt.Errorf("iterate account import baselines: %w", err)
		}
		if raw.Valid {
			deposit, err := parseUint64("account import deposit", raw.String)
			if err != nil {
				return err
			}
			row.Deposit = &deposit
		}
		if err := fn(row); err != nil {
			return err
		}
	}
	return rows.Err()
}

func readAccountImportBaseline(
	ctx context.Context,
	db queryer,
	credentialTag uint8,
	stakingKey []byte,
) (accountImportBaseline, bool, error) {
	var (
		baseline  accountImportBaseline
		drepType  sql.NullInt64
		addedSlot int64
	)
	err := db.QueryRowContext(ctx, `-- name: GetAccountImportBaseline :one
SELECT pool, drep, drep_type, active, added_slot
FROM account_import_baseline
WHERE credential_tag = ? AND staking_key = ?`,
		credentialTag,
		stakingKey,
	).Scan(
		&baseline.pool,
		&baseline.drep,
		&drepType,
		&baseline.active,
		&addedSlot,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return accountImportBaseline{}, false, nil
	}
	if err != nil {
		return accountImportBaseline{}, false, fmt.Errorf(
			"read account import baseline: %w",
			err,
		)
	}
	if addedSlot < 0 || drepType.Int64 < 0 {
		return accountImportBaseline{}, false, fmt.Errorf(
			"read account import baseline: negative added_slot %d or drep_type %d",
			addedSlot,
			drepType.Int64,
		)
	}
	baseline.drepType = uint64(drepType.Int64)
	baseline.position = accountCertificatePosition{slot: uint64(addedSlot)}
	return baseline, true, nil
}

func deleteAccountImportBaseline(
	ctx context.Context,
	db queryer,
	credentialTag uint8,
	stakingKey []byte,
) error {
	if err := requireAccountBaselineTransaction(db); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `-- name: DeleteAccountImportBaseline :exec
DELETE FROM account_import_baseline
WHERE credential_tag = ? AND staking_key = ?`,
		credentialTag,
		stakingKey,
	); err != nil {
		return fmt.Errorf("delete account import baseline: %w", err)
	}
	return nil
}

func (s *Store) GetAccountByCredential(
	credentialTag uint8,
	stakeKey []byte,
	includeInactive bool,
	txn types.Txn,
) (*models.Account, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueriesCached(db)
	params := sqlitequery.GetActiveAccountByCredentialParams{
		CredentialTag: int64(credentialTag),
		StakingKey:    stakeKey,
	}
	var row sqlitequery.Account
	if includeInactive {
		row, err = q.GetAccountByCredential(
			ctx,
			sqlitequery.GetAccountByCredentialParams(params),
		)
	} else {
		row, err = q.GetActiveAccountByCredential(
			ctx,
			params,
		)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return accountFromSQLite(row)
}

// IterateAccounts calls fn with every account row, active or not, in no
// particular order. fn's account is its own to keep.
func (s *Store) IterateAccounts(
	txn types.Txn,
	fn func(*models.Account) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx,
		"SELECT "+sqliteAccountColumns+" FROM account")
	if err != nil {
		return fmt.Errorf("iterate accounts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		row, err := scanSQLiteAccount(rows)
		if err != nil {
			return fmt.Errorf("iterate accounts: %w", err)
		}
		account, err := accountFromSQLite(row)
		if err != nil {
			return err
		}
		if err := fn(account); err != nil {
			return err
		}
	}
	return rows.Err()
}

// accountsByCredentialChunkQuery builds the SELECT for one credential_tag
// chunk of GetAccountsByCredential: a single-column staking_key IN (...)
// predicate against idx_account_credential, never a per-ref
// (credential_tag = ? AND staking_key = ?) OR ... predicate. Split out so a
// test can pin the query's shape directly — an EXPLAIN QUERY PLAN assertion
// is not durable here, since the chosen plan depends on table size and
// whether ANALYZE has run, not on which of the two predicate forms is used.
func accountsByCredentialChunkQuery(
	tag uint8,
	keys [][]byte,
	includeInactive bool,
) (string, []any) {
	args := make([]any, 0, len(keys)+1)
	args = append(args, tag)
	for _, key := range keys {
		args = append(args, key)
	}
	query := "SELECT " + sqliteAccountColumns +
		" FROM account WHERE credential_tag = ? AND staking_key IN (" +
		bindPlaceholders(len(keys)) + ")"
	if !includeInactive {
		query += " AND active = TRUE"
	}
	return query, args
}

func (s *Store) GetAccountsByCredential(
	refs []models.StakeCredentialRef,
	includeInactive bool,
	txn types.Txn,
) (map[string]*models.Account, error) {
	ret := make(map[string]*models.Account, len(refs))
	if len(refs) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// Grouped by credential_tag and queried as a single-column staking_key IN
	// (...), matching the unique index idx_account_credential(credential_tag,
	// staking_key) so each chunk is a single index range scan.
	//
	// (credential_tag = ? AND staking_key = ?) OR ... per ref is drivable
	// from the same index via SQLite's multi-index OR optimization, but only
	// once sqlite_stat1 exists. Without statistics the AND active = TRUE
	// conjunct leads the planner to idx_account_active_pool_staking_key
	// (active=?) instead, and the whole OR chain is evaluated per row:
	// O(active rows x refs) per chunk. ANALYZE only runs at Mithril sync and
	// before backfill, so a genesis-synced node is in exactly that state.
	byTag := make(map[uint8][][]byte)
	for _, ref := range refs {
		byTag[ref.Tag] = append(byTag[ref.Tag], ref.Key)
	}
	// One bound parameter is reserved for credential_tag; the rest of the
	// chunk is the staking_key IN list.
	chunkSize := max(1, s.dialect.ParameterLimit()-1)
	for tag, keys := range byTag {
		for start := 0; start < len(keys); start += chunkSize {
			end := min(start+chunkSize, len(keys))
			query, args := accountsByCredentialChunkQuery(
				tag,
				keys[start:end],
				includeInactive,
			)
			rows, err := db.QueryContext(
				ctx,
				s.dialect.Rebind(query),
				args...,
			)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				row, err := scanSQLiteAccount(rows)
				if err != nil {
					rows.Close()
					return nil, err
				}
				account, err := accountFromSQLite(row)
				if err != nil {
					rows.Close()
					return nil, err
				}
				key := models.NewStakeCredentialRef(
					account.CredentialTag,
					account.StakingKey,
				).MapKey()
				ret[key] = account
			}
			if err := rows.Close(); err != nil {
				return nil, err
			}
			if err := rows.Err(); err != nil {
				return nil, err
			}
		}
	}
	return ret, nil
}

func (s *Store) RenewAccountExpirations(
	refs []models.StakeCredentialRef,
	expirationEpoch uint64,
	txn types.Txn,
) error {
	if len(refs) == 0 {
		return nil
	}
	expiration, err := checkedInt64(expirationEpoch)
	if err != nil {
		return err
	}
	// The expiration keys an account's drep_expiring_power and
	// pool_expiring_stake contributions, and it decides whether a gated
	// stake capture counts the credential, so the capture reads it again.
	// The account rows and those aggregates change in one transaction.
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.trackDRepPower(
				ctx,
				db,
				refs,
				func(ctx context.Context) error {
					dirty := stakeDirtyBatch{}
					for _, ref := range refs {
						dirty.add(ref)
					}
					if err := s.drepPower().flushStakeDirty(ctx, db, dirty); err != nil {
						return err
					}
					chunkSize := (s.dialect.ParameterLimit() - 1) / 2
					for start := 0; start < len(refs); start += chunkSize {
						end := min(start+chunkSize, len(refs))
						predicates := make([]string, 0, end-start)
						args := make([]any, 0, 1+(end-start)*2)
						args = append(args, expiration)
						for _, ref := range refs[start:end] {
							predicates = append(
								predicates,
								"(credential_tag = ? AND staking_key = ?)",
							)
							args = append(args, ref.Tag, ref.Key)
						}
						query := "UPDATE account SET expiration_epoch = ? WHERE " +
							strings.Join(
								predicates,
								" OR ",
							)
						if _, err := db.ExecContext(
							ctx,
							s.dialect.Rebind(query),
							args...,
						); err != nil {
							return err
						}
					}
					return nil
				},
			)
		},
	)
}

func (s *Store) StampAllActiveAccountExpirations(
	expirationEpoch uint64,
	txn types.Txn,
) (int64, error) {
	expiration, err := checkedInt64(expirationEpoch)
	if err != nil {
		return 0, err
	}
	var affected int64
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(ctx, `
INSERT INTO account_inactivity_activation (credential_tag, staking_key)
SELECT a.credential_tag, a.staking_key
FROM account a
WHERE a.active = TRUE
  AND NOT EXISTS (
      SELECT 1 FROM account_inactivity_activation x
      WHERE x.credential_tag = a.credential_tag
        AND x.staking_key = a.staking_key
  )`); err != nil {
				return err
			}
			result, err := db.ExecContext(ctx, `
UPDATE account SET expiration_epoch = ? WHERE active = TRUE`,
				expiration,
			)
			if err != nil {
				return err
			}
			affected, err = result.RowsAffected()
			if err != nil {
				return err
			}
			return s.expirationsRewritten(ctx, db)
		},
	)
	return affected, err
}

// expirationsRewritten follows a write of expiration_epoch to an unbounded
// set of accounts: the tables split by expiration are recomputed, and the
// next stake capture reads every credential, since the accounts whose gated
// stake input changed are not recorded.
func (s *Store) expirationsRewritten(ctx context.Context, db queryer) error {
	if err := s.drepPower().rebuildDRepExpiring(ctx, db); err != nil {
		return err
	}
	if err := migrations.RebuildPoolExpiringStake(
		ctx, db, s.dialect.Rebind,
	); err != nil && !missingTable(err) {
		return err
	}
	return invalidateRewardStakeCapture(ctx, db)
}

func (s *Store) AccountInactivityActivationMembership(
	refs []models.StakeCredentialRef,
	txn types.Txn,
) (map[string]struct{}, error) {
	ret := make(map[string]struct{})
	if len(refs) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	chunkSize := s.dialect.ParameterLimit() / 2
	for start := 0; start < len(refs); start += chunkSize {
		end := min(start+chunkSize, len(refs))
		predicates := make([]string, 0, end-start)
		args := make([]any, 0, (end-start)*2)
		for _, ref := range refs[start:end] {
			predicates = append(
				predicates,
				"(credential_tag = ? AND staking_key = ?)",
			)
			args = append(args, ref.Tag, ref.Key)
		}
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(`
SELECT credential_tag, staking_key
FROM account_inactivity_activation
WHERE `+strings.Join(predicates, " OR ")),
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tag int64
			var key []byte
			if err := rows.Scan(&tag, &key); err != nil {
				rows.Close()
				return nil, err
			}
			ref := models.NewStakeCredentialRef(uint8(tag), key)
			ret[ref.MapKey()] = struct{}{}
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

func (s *Store) ResetAccountExpirationActivation(
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	ret := []models.StakeCredentialRef{}
	err := s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key
FROM account_inactivity_activation`)
			if err != nil {
				return err
			}
			for rows.Next() {
				var tag int64
				var key []byte
				if err := rows.Scan(&tag, &key); err != nil {
					rows.Close()
					return err
				}
				ret = append(
					ret,
					models.NewStakeCredentialRef(uint8(tag), key),
				)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
UPDATE account
SET expiration_epoch = 0
WHERE EXISTS (
    SELECT 1 FROM account_inactivity_activation activation
    WHERE activation.credential_tag = account.credential_tag
      AND activation.staking_key = account.staking_key
)`); err != nil {
				return err
			}
			if _, err := db.ExecContext(
				ctx,
				"DELETE FROM account_inactivity_activation",
			); err != nil {
				return err
			}
			return s.expirationsRewritten(ctx, db)
		},
	)
	return ret, err
}

func (s *Store) GetActiveAccountCredentials(
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActiveAccountCredentials: resolve db: %w",
			err,
		)
	}
	rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key FROM account WHERE active = TRUE`)
	if err != nil {
		return nil, fmt.Errorf("GetActiveAccountCredentials: %w", err)
	}
	defer rows.Close()
	ret := []models.StakeCredentialRef{}
	for rows.Next() {
		var tag int64
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		ret = append(ret, models.NewStakeCredentialRef(uint8(tag), key))
	}
	return ret, rows.Err()
}

// activeDelegatorChunkSize bounds the pool key hashes bound to one statement
// of the active-delegator queries and of GetPoolDepositsHeld, which serve the
// same stake pool state reply for the same pool set.
const activeDelegatorChunkSize = 200

// GetActiveDelegatorCountsByPool counts the active accounts delegated to each
// requested pool. A pool with no delegator is absent from the result. The
// count is an aggregate over the (active, pool, credential_tag, staking_key)
// index, so its cost follows the delegators of the requested pools, not the
// account table.
func (s *Store) GetActiveDelegatorCountsByPool(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn types.Txn,
) (map[string]uint64, error) {
	ret := make(map[string]uint64, len(poolKeyHashes))
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActiveDelegatorCountsByPool: resolve db: %w",
			err,
		)
	}
	for start := 0; start < len(poolKeyHashes); start += activeDelegatorChunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+activeDelegatorChunkSize, len(poolKeyHashes))
		args := make([]any, 0, end-start)
		for _, poolKeyHash := range poolKeyHashes[start:end] {
			args = append(args, poolKeyHash.Bytes())
		}
		rows, err := db.QueryContext(ctx, `
SELECT pool, COUNT(*) FROM account
WHERE active = TRUE AND pool IN (`+bindPlaceholders(len(args))+`)
GROUP BY pool`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf("GetActiveDelegatorCountsByPool: %w", err)
		}
		for rows.Next() {
			var pool []byte
			var count int64
			if err := rows.Scan(&pool, &count); err != nil {
				rows.Close()
				return nil, err
			}
			if count < 0 {
				rows.Close()
				return nil, fmt.Errorf(
					"GetActiveDelegatorCountsByPool: negative count %d",
					count,
				)
			}
			ret[string(pool)] = uint64(count)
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

// GetActiveDelegatorCredentialsByPool returns the stake credentials of the
// active accounts delegated to each requested pool, keyed by pool key hash. A
// pool with no delegator is absent. Each list is in the ledger's credential
// order: script credentials before key credentials, then by hash ascending.
func (s *Store) GetActiveDelegatorCredentialsByPool(
	poolKeyHashes []lcommon.PoolKeyHash,
	txn types.Txn,
) (map[string][]models.StakeCredentialRef, error) {
	ret := make(map[string][]models.StakeCredentialRef, len(poolKeyHashes))
	if len(poolKeyHashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"GetActiveDelegatorCredentialsByPool: resolve db: %w",
			err,
		)
	}
	for start := 0; start < len(poolKeyHashes); start += activeDelegatorChunkSize {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		end := min(start+activeDelegatorChunkSize, len(poolKeyHashes))
		args := make([]any, 0, end-start)
		for _, poolKeyHash := range poolKeyHashes[start:end] {
			args = append(args, poolKeyHash.Bytes())
		}
		rows, err := db.QueryContext(ctx, `
SELECT pool, credential_tag, staking_key FROM account
WHERE active = TRUE AND pool IN (`+bindPlaceholders(len(args))+`)`,
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"GetActiveDelegatorCredentialsByPool: %w",
				err,
			)
		}
		for rows.Next() {
			var pool, key []byte
			var tag int64
			if err := rows.Scan(&pool, &tag, &key); err != nil {
				rows.Close()
				return nil, err
			}
			ret[string(pool)] = append(
				ret[string(pool)],
				models.NewStakeCredentialRef(
					uint8(tag),
					key,
				), // #nosec G115 -- 0 or 1
			)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	for _, refs := range ret {
		slices.SortFunc(refs, func(a, b models.StakeCredentialRef) int {
			if a.Tag != b.Tag {
				// The ledger's Credential orders ScriptHashObj (tag 1)
				// before KeyHashObj (tag 0).
				if a.Tag > b.Tag {
					return -1
				}
				return 1
			}
			return bytes.Compare(a.Key, b.Key)
		})
	}
	return ret, nil
}

// ClearDelegationsToRetiredPool removes every account delegation pointing at a
// pool reaped at an epoch boundary, the delegation half of the Shelley POOLREAP
// transition (domain-restrict the delegation map by the retired pools, Shelley
// spec Fig. 41).
//
// Called from epochengine.Engine.ApplyPoolRetirements with the same boundary slot the
// deposit refund is written at. Stamping added_slot with that slot is what
// makes the clear rollback-safe: RestoreAccountStateAtSlot only revisits
// accounts whose added_slot is past the rollback target, and re-derives the
// delegation from the certificates surviving there — so a rollback to before
// the reap restores the delegation, and one to after it leaves the account
// cleared. Without the stamp the account is never revisited and stays
// un-delegated with no certificate saying so.
//
// The reward_live_stake aggregate carries the same attribution and is cleared
// with it: it mirrors account.pool only when refreshRewardLiveStakeAggregate
// runs for the credential, which a reap does not trigger, and it is what the
// boundary snapshot actually reads.
//
// The import baseline is deliberately left alone. It records the delegation a
// Mithril snapshot observed at its anchor, which is a statement about a slot
// before this boundary; a rollback past the reap must restore exactly that.
func (s *Store) ClearDelegationsToRetiredPool(
	poolKeyHash []byte,
	boundarySlot uint64,
	txn types.Txn,
) error {
	if len(poolKeyHash) == 0 {
		return nil
	}
	slotValue, err := checkedInt64(boundarySlot)
	if err != nil {
		return fmt.Errorf("clear delegations to retired pool: %w", err)
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(ctx, `
UPDATE account SET pool = NULL, added_slot = ?
WHERE pool = ?`,
				slotValue,
				poolKeyHash,
			); err != nil {
				return fmt.Errorf(
					"clear delegations to retired pool: %w",
					err,
				)
			}
			// reward_live_stake mirrors account.pool, but only when
			// refreshRewardLiveStakeAggregate runs for the credential, and a
			// reap triggers no such refresh. It is the aggregate the boundary
			// snapshot reads (GetLiveStakeInputsForPools selects on
			// pool_key_hash), so leaving it behind would keep feeding the
			// stake distribution the delegation just removed. The values match
			// what a refresh would compute for an account with no pool.
			if err := s.drepPower().markPoolStakeDirty(ctx, db, poolKeyHash); err != nil {
				return err
			}
			if _, err := db.ExecContext(ctx, `
UPDATE reward_live_stake
SET pool_key_hash = NULL, pool_delegation_slot = 0,
    pool_delegation_block_index = 0, pool_delegation_cert_index = 0,
    updated_slot = ?
WHERE pool_key_hash = ?`,
				slotValue,
				poolKeyHash,
			); err != nil {
				return fmt.Errorf(
					"clear live stake attribution to retired pool: %w",
					err,
				)
			}
			// No reward_live_stake row delegates to the pool any more, so its
			// pool_live_stake and pool_expiring_stake sums are all zero.
			if _, err := db.ExecContext(ctx,
				`DELETE FROM pool_expiring_stake WHERE pool_key_hash = ?`,
				poolKeyHash,
			); err != nil && !missingTable(err) {
				return fmt.Errorf(
					"clear pool expiring stake of retired pool: %w",
					err,
				)
			}
			if _, err := db.ExecContext(ctx,
				`DELETE FROM pool_live_stake WHERE pool_key_hash = ?`,
				poolKeyHash,
			); err != nil {
				return fmt.Errorf(
					"clear pool live stake of retired pool: %w",
					err,
				)
			}
			return nil
		},
	)
}

// DeactivateAccounts records the newer snapshot's inactive state for the given
// credentials. The account and authoritative baseline writes share one
// transaction so historical reads cannot resurrect the prior imported state.
func (s *Store) DeactivateAccounts(
	txn types.Txn,
	refs []models.StakeCredentialRef,
	atSlot uint64,
) error {
	if len(refs) == 0 {
		return nil
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			return s.trackDRepPower(
				ctx,
				db,
				refs,
				func(ctx context.Context) error {
					slot, err := checkedInt64(atSlot)
					if err != nil {
						return err
					}
					chunkSize := s.dialect.ParameterLimit() / 2
					for start := 0; start < len(refs); start += chunkSize {
						end := min(start+chunkSize, len(refs))
						predicates := make([]string, 0, end-start)
						args := make([]any, 0, (end-start)*2)
						for _, ref := range refs[start:end] {
							predicates = append(
								predicates,
								"(credential_tag = ? AND staking_key = ?)",
							)
							args = append(args, ref.Tag, ref.Key)
						}
						predicate := strings.Join(predicates, " OR ")
						deactivated, err := s.accountRefsWhere(
							ctx,
							db,
							"active = TRUE AND ("+predicate+")",
							args...,
						)
						if err != nil {
							return fmt.Errorf("DeactivateAccounts: %w", err)
						}
						if _, err := db.ExecContext(
							ctx,
							s.dialect.Rebind(`
UPDATE account SET active = FALSE, pool = NULL, drep = NULL, drep_type = 0,
    added_slot = ?
WHERE active = TRUE AND (`+predicate+")"),
							append([]any{slot}, args...)...,
						); err != nil {
							return fmt.Errorf("DeactivateAccounts: %w", err)
						}
						if _, err := db.ExecContext(ctx, `
INSERT INTO account_import_baseline (
    credential_tag, staking_key, pool, drep, drep_type, active, added_slot,
    deposit_amount
)
SELECT credential_tag, staking_key, NULL, NULL, 0, FALSE, ?, NULL
FROM account WHERE `+predicate+`
ON CONFLICT (credential_tag, staking_key) DO UPDATE SET
    pool = excluded.pool,
    drep = excluded.drep,
    drep_type = excluded.drep_type,
    active = excluded.active,
    added_slot = excluded.added_slot,
    deposit_amount = excluded.deposit_amount`, append(
							[]any{slot},
							args...,
						)...); err != nil {
							return fmt.Errorf("DeactivateAccounts: %w", err)
						}
						if err := s.refreshAccountLiveStakeRows(
							ctx, db, deactivated, atSlot,
						); err != nil {
							return fmt.Errorf("DeactivateAccounts: %w", err)
						}
					}
					return nil
				},
			)
		},
	)
}

// accountRefsWhere returns the credentials of the account rows matching
// where, a predicate over account.
func (s *Store) accountRefsWhere(
	ctx context.Context,
	db queryer,
	where string,
	args ...any,
) ([]models.StakeCredentialRef, error) {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT credential_tag, staking_key FROM account WHERE `+where), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refs []models.StakeCredentialRef
	for rows.Next() {
		var (
			tag uint8
			key []byte
		)
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		refs = append(refs, models.NewStakeCredentialRef(tag, key))
	}
	return refs, rows.Err()
}

// refreshAccountLiveStakeRows refreshes the reward_live_stake rows, and with
// them the pool_live_stake rows, of credentials whose registration or
// delegation a bulk account write changed. The stored running UTxO total is
// kept: the account write moved no UTxO.
func (s *Store) refreshAccountLiveStakeRows(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	slot uint64,
) error {
	for _, ref := range refs {
		if err := s.refreshRewardLiveStakeAggregateDelta(
			ctx, db, ref, slot, 0,
		); err != nil {
			return fmt.Errorf("refresh reward live stake: %w", err)
		}
	}
	return nil
}

func (s *Store) GetAccountSumsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (models.AccountSums, error) {
	// The two MIR totals are non-nil on every return, including the failure
	// ones, so AccountSums never hands a caller a nil *big.Int.
	ret := models.NewAccountSums()
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return ret, fmt.Errorf("resolve read DB for account sums: %w", err)
	}
	// MIR amounts are delta_coin, so the two pot totals are summed as signed
	// values. A withdrawal is coin and stays unsigned.
	sumSigned := func(query string, args ...any) (*big.Int, error) {
		return s.sumWide(ctx, db, query, args...)
	}
	// The totals are exact database-side aggregates, so no row stream
	// crosses to the caller and a cancelled ctx stops the statement.
	ret.WithdrawalsSum, err = s.sumWideUint64(ctx, db, `
SELECT `+s.wideSumExpr("amount")+`
FROM account_reward_delta
WHERE withdrawal = TRUE AND credential_tag = ? AND staking_key = ?`,
		credentialTag,
		stakingKey,
	)
	if err != nil {
		return models.NewAccountSums(), fmt.Errorf(
			"query account sums: sum withdrawals: %w",
			err,
		)
	}
	ret.ReservesSum, err = sumSigned(`
SELECT `+s.wideSumExpr("reward.amount")+`
FROM move_instantaneous_rewards_reward reward
JOIN move_instantaneous_rewards mir ON mir.id = reward.mir_id
WHERE mir.pot = 0 AND reward.credential_tag = ?
  AND reward.credential = ?`,
		credentialTag,
		stakingKey,
	)
	if err != nil {
		return models.NewAccountSums(), fmt.Errorf(
			"query account sums: sum reserves MIR: %w",
			err,
		)
	}
	ret.TreasurySum, err = sumSigned(`
SELECT `+s.wideSumExpr("reward.amount")+`
FROM move_instantaneous_rewards_reward reward
JOIN move_instantaneous_rewards mir ON mir.id = reward.mir_id
WHERE mir.pot = 1 AND reward.credential_tag = ?
  AND reward.credential = ?`,
		credentialTag,
		stakingKey,
	)
	if err != nil {
		return models.NewAccountSums(), fmt.Errorf(
			"query account sums: sum treasury MIR: %w",
			err,
		)
	}
	return ret, nil
}

// accountVoteDelegationTables are the certificate tables that set an
// account's DRep delegation.
var accountVoteDelegationTables = []string{
	"vote_delegation",
	"vote_registration_delegation",
	"stake_vote_delegation",
	"stake_vote_registration_delegation",
}

// accountStateAtSlot is one account's registration, pool and DRep state at a
// slot, as derived from the certificate history and import baseline that
// survive at that slot.
type accountStateAtSlot struct {
	// absent means nothing at or before the slot created the account.
	absent   bool
	active   bool
	pool     []byte
	drep     []byte
	drepType uint64
	// setPool and setDrep are false when nothing at or before the slot
	// determines the value, so the live value stands.
	setPool    bool
	setDrep    bool
	latestSlot uint64
}

// deriveAccountStateAtSlot derives an account's state at slot without writing
// anything. RestoreAccountStateAtSlot writes the result back on rollback;
// GetAccountsByCredentialAtSlot answers queries at a past slot with it.
func deriveAccountStateAtSlot(
	ctx context.Context,
	db queryer,
	tag uint8,
	key []byte,
	createdSlot uint64,
	slot uint64,
) (accountStateAtSlot, error) {
	var state accountStateAtSlot
	registration, hasRegistration, err := latestAccountEvent(
		ctx,
		db,
		accountRegistrationStateTables,
		tag,
		key,
		slot,
		"",
	)
	if err != nil {
		return state, err
	}
	if !hasRegistration && createdSlot > slot {
		state.absent = true
		return state, nil
	}
	baseline, hasBaseline, err := readAccountImportBaseline(ctx, db, tag, key)
	if err != nil {
		return state, err
	}
	baselineAtSlot := hasBaseline && baseline.position.slot <= slot
	deregistration, hasDeregistration, err := latestAccountEvent(
		ctx,
		db,
		accountDeregistrationStateTables,
		tag,
		key,
		slot,
		"",
	)
	if err != nil {
		return state, err
	}
	pool, hasPool, err := latestAccountEvent(
		ctx,
		db,
		[]string{
			"stake_delegation",
			"stake_registration_delegation",
			"stake_vote_delegation",
			"stake_vote_registration_delegation",
		},
		tag,
		key,
		slot,
		"pool_key_hash",
	)
	if err != nil {
		return state, err
	}
	drep, hasDrep, err := latestAccountEvent(
		ctx,
		db,
		accountVoteDelegationTables,
		tag,
		key,
		slot,
		"drep",
	)
	if err != nil {
		return state, err
	}
	clear, hasClear, err := latestDRepClear(ctx, db, tag, key, slot)
	if err != nil {
		return state, err
	}
	// A snapshot baseline is the complete state at its slot. It supersedes
	// older certificates and boundary clears, and wins ties because imports
	// record the ledger state after processing that slot.
	usePoolBaseline := hasBaseline && baselineWinsAccountEvent(
		baseline.position,
		baselineAtSlot,
		pool.position,
		hasPool,
	)
	if usePoolBaseline {
		pool = accountRestoreEvent{
			position: baseline.position,
			value:    baseline.pool,
		}
		hasPool = true
	}
	useDRepBaseline := hasBaseline && baselineWinsAccountEvent(
		baseline.position,
		baselineAtSlot,
		drep.position,
		hasDrep,
	)
	if useDRepBaseline {
		drep = accountRestoreEvent{
			position:  baseline.position,
			value:     baseline.drep,
			valueType: baseline.drepType,
		}
		hasDrep = true
	}
	activeEvent := registration
	priorActive := hasRegistration
	baselineActiveSource := false
	if hasBaseline && baselineWinsAccountEvent(
		baseline.position,
		baselineAtSlot,
		registration.position,
		hasRegistration,
	) {
		activeEvent.position = baseline.position
		priorActive = baseline.active
		baselineActiveSource = true
	} else if !hasRegistration {
		priorActive = true
	}
	registrationWins := !hasDeregistration
	if hasDeregistration {
		if baselineActiveSource {
			registrationWins = activeEvent.position.slot >=
				deregistration.position.slot
		} else {
			registrationWins = compareCertificatePosition(
				activeEvent.position,
				deregistration.position,
			) > 0
		}
	}
	state.active = priorActive && registrationWins
	// A delegation certificate is not the last word on the delegation:
	// POOLREAP removes the delegations pointing at a pool reaped at an epoch
	// boundary and writes no certificate of its own, so a certificate
	// predating a reap that still stands at the slot must not put the account
	// back on that pool. Before the reap the certificate is authoritative
	// again, and the boundary check excludes that case.
	if hasPool && len(pool.value) > 0 {
		reaped, err := poolReapedAfterDelegation(
			ctx,
			db,
			pool.value,
			pool.position.slot,
			slot,
		)
		if err != nil {
			return state, err
		}
		if reaped {
			pool.value = nil
		}
	}
	// pool/drep are only known from a certificate, from the baseline, or
	// from the account being deregistered.
	state.setPool = hasRegistration || hasBaseline || hasPool || !state.active
	state.setDrep = hasRegistration || hasBaseline || hasDrep || hasClear ||
		!state.active
	if !state.active || hasDeregistration &&
		hasPool &&
		compareCertificatePosition(
			deregistration.position,
			pool.position,
		) > 0 {
		pool.value = nil
	}
	if !state.active || hasDeregistration &&
		hasDrep &&
		compareCertificatePosition(
			deregistration.position,
			drep.position,
		) > 0 {
		drep.value = nil
		drep.valueType = 0
	}
	if state.active && hasClear &&
		(!hasDrep || clear.position.slot > drep.position.slot) {
		drep.value = nil
		drep.valueType = 0
	}
	state.pool = pool.value
	state.drep = drep.value
	state.drepType = drep.valueType
	state.latestSlot = activeEvent.position.slot
	for _, event := range []accountRestoreEvent{
		deregistration,
		pool,
		drep,
		clear,
	} {
		if event.position.slot > state.latestSlot {
			state.latestSlot = event.position.slot
		}
	}
	// A baseline established after the slot (a slot before the snapshot)
	// must not leave the row claiming a modification slot ahead of it.
	if state.latestSlot > slot {
		state.latestSlot = slot
	}
	return state, nil
}

func (s *Store) RestoreAccountStateAtSlot(
	slot uint64,
	txn types.Txn,
) error {
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key, created_slot
FROM account WHERE added_slot > ?`,
				slot,
			)
			if err != nil {
				return err
			}
			type affectedAccount struct {
				tag         uint8
				key         []byte
				createdSlot uint64
			}
			accounts := []affectedAccount{}
			for rows.Next() {
				var account affectedAccount
				if err := rows.Scan(
					&account.tag,
					&account.key,
					&account.createdSlot,
				); err != nil {
					rows.Close()
					return err
				}
				accounts = append(accounts, account)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			refs := make([]models.StakeCredentialRef, 0, len(accounts))
			for _, account := range accounts {
				refs = append(
					refs,
					models.NewStakeCredentialRef(account.tag, account.key),
				)
			}
			return s.trackDRepPower(
				ctx,
				db,
				refs,
				func(ctx context.Context) error {
					for _, account := range accounts {
						state, err := deriveAccountStateAtSlot(
							ctx,
							db,
							account.tag,
							account.key,
							account.createdSlot,
							slot,
						)
						if err != nil {
							return err
						}
						if state.absent {
							slotValue, err := checkedInt64(slot)
							if err != nil {
								return err
							}
							for _, table := range []string{
								"account_reward_delta",
								"account_withdrawal_witness",
							} {
								if _, err := db.ExecContext(ctx,
									s.dialect.Rebind("DELETE FROM "+table+
										" WHERE added_slot > ? AND credential_tag = ? AND staking_key = ?"),
									slotValue,
									account.tag,
									account.key,
								); err != nil {
									return err
								}
							}
							if _, err := db.ExecContext(ctx, `
DELETE FROM account
WHERE credential_tag = ? AND staking_key = ?`,
								account.tag,
								account.key,
							); err != nil {
								return err
							}
							if err := deleteAccountImportBaseline(
								ctx,
								db,
								account.tag,
								account.key,
							); err != nil {
								return err
							}
							continue
						}
						assignments := []string{"active = ?", "added_slot = ?"}
						args := []any{state.active, state.latestSlot}
						if state.setPool {
							assignments = append(assignments, "pool = ?")
							args = append(args, nullBytes(state.pool))
						}
						if state.setDrep {
							assignments = append(
								assignments,
								"drep = ?",
								"drep_type = ?",
							)
							args = append(
								args,
								nullBytes(state.drep),
								state.drepType,
							)
						}
						args = append(args, account.tag, account.key)
						if _, err := db.ExecContext(ctx,
							"UPDATE account SET "+strings.Join(assignments, ", ")+
								" WHERE credential_tag = ? AND staking_key = ?",
							args...,
						); err != nil {
							return err
						}
					}
					if _, err := db.ExecContext(ctx, `
DELETE FROM account_drep_clear WHERE added_slot > ?`, slot); err != nil {
						return err
					}
					if err := s.refreshDRepDelegationPositions(
						ctx, db, refs,
					); err != nil {
						return err
					}
					if err := s.recordRewardEligibilityRecheck(
						ctx, db, refs,
					); err != nil {
						return err
					}
					return s.refreshRewardLiveStakeRefs(ctx, db, refs, slot)
				},
			)
		},
	)
}

type accountRestoreEvent struct {
	position  accountCertificatePosition
	value     []byte
	valueType uint64
}

func baselineWinsAccountEvent(
	baseline accountCertificatePosition,
	baselineAtSlot bool,
	event accountCertificatePosition,
	hasEvent bool,
) bool {
	// A rollback below an import boundary retains its baseline only as a
	// fallback for state no surviving certificate can derive; latestSlot is
	// clamped to the rollback target below.
	if !baselineAtSlot {
		return !hasEvent
	}
	return !hasEvent || baseline.slot >= event.slot
}

func latestDRepClear(
	ctx context.Context,
	db queryer,
	tag uint8,
	key []byte,
	slot uint64,
) (accountRestoreEvent, bool, error) {
	var event accountRestoreEvent
	err := db.QueryRowContext(ctx, `
SELECT added_slot FROM account_drep_clear
WHERE credential_tag = ? AND staking_key = ? AND added_slot <= ?
ORDER BY added_slot DESC
LIMIT 1`, tag, key, slot).Scan(&event.position.slot)
	if errors.Is(err, sql.ErrNoRows) {
		return accountRestoreEvent{}, false, nil
	}
	if err != nil {
		return accountRestoreEvent{}, false, err
	}
	return event, true, nil
}

// poolReapedAfterDelegation reports whether poolKeyHash was reaped at an epoch
// boundary strictly after delegationSlot and at or before slot.
//
// A reap removes the delegations pointing at the pool (POOLREAP; see
// ClearDelegationsToRetiredPool) but writes no certificate, so the certificate
// derivation RestoreAccountStateAtSlot performs cannot see it: the pre-reap
// delegation certificate is still the latest one at the rollback slot and would
// put the account straight back on the reaped pool, returning the stake the
// reap removed to the pool distribution.
//
// The reap boundary is the first slot of the retirement certificate's epoch,
// and the certificate only takes effect there if it is the pool's latest
// certificate before that boundary. Both a later retirement (which moves the
// retirement out to its own epoch) and a later registration (which cancels it)
// supersede it. That is the same rule GetPoolsRetiringAtEpoch encodes by
// selecting the latest retirement and registration before the boundary and
// requiring the retirement to win and to name that epoch: later added_slot
// wins, then later block index, then later certificate index.
//
// Rows above the rollback slot are excluded, so this sees exactly the
// certificate history that survives the rollback.
func poolReapedAfterDelegation(
	ctx context.Context,
	db queryer,
	poolKeyHash []byte,
	delegationSlot uint64,
	slot uint64,
) (bool, error) {
	if len(poolKeyHash) == 0 {
		return false, nil
	}
	var reaped bool
	if err := db.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1
    FROM pool_retirement rt
    JOIN pool p ON p.id = rt.pool_id
    JOIN epoch e ON e.epoch_id = rt.epoch
    LEFT JOIN certs c ON c.id = rt.certificate_id
    LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
    WHERE p.pool_key_hash = ?
      AND rt.added_slot <= ?
      AND e.start_slot > ?
      AND e.start_slot <= ?
      AND NOT EXISTS (
          SELECT 1
          FROM pool_registration pr
          LEFT JOIN certs c2 ON c2.id = pr.certificate_id
          LEFT JOIN applied_transaction t2 ON t2.tx_id = c2.transaction_id
          WHERE pr.pool_id = rt.pool_id
            AND pr.added_slot < e.start_slot
            AND (
                pr.added_slot > rt.added_slot
                OR (pr.added_slot = rt.added_slot
                    AND COALESCE(t2.block_index, 0) > COALESCE(t.block_index, 0))
                OR (pr.added_slot = rt.added_slot
                    AND COALESCE(t2.block_index, 0) = COALESCE(t.block_index, 0)
                    AND COALESCE(c2.cert_index, 0) > COALESCE(c.cert_index, 0))
            )
      )
      AND NOT EXISTS (
          SELECT 1
          FROM pool_retirement rt2
          LEFT JOIN certs c3 ON c3.id = rt2.certificate_id
          LEFT JOIN applied_transaction t3 ON t3.tx_id = c3.transaction_id
          WHERE rt2.pool_id = rt.pool_id
            AND rt2.id <> rt.id
            AND rt2.added_slot < e.start_slot
            AND (
                rt2.added_slot > rt.added_slot
                OR (rt2.added_slot = rt.added_slot
                    AND COALESCE(t3.block_index, 0) > COALESCE(t.block_index, 0))
                OR (rt2.added_slot = rt.added_slot
                    AND COALESCE(t3.block_index, 0) = COALESCE(t.block_index, 0)
                    AND COALESCE(c3.cert_index, 0) > COALESCE(c.cert_index, 0))
            )
      )
)`,
		poolKeyHash,
		slot,
		delegationSlot,
		slot,
	).Scan(&reaped); err != nil {
		return false, fmt.Errorf("check pool reaped after delegation: %w", err)
	}
	return reaped, nil
}

func latestAccountEvent(
	ctx context.Context,
	db queryer,
	tables []string,
	tag uint8,
	key []byte,
	slot uint64,
	valueColumn string,
) (accountRestoreEvent, bool, error) {
	var latest accountRestoreEvent
	found := false
	for _, table := range tables {
		valueExpr := "NULL"
		typeExpr := "0"
		if valueColumn != "" {
			valueExpr = "event." + valueColumn
		}
		if valueColumn == "drep" {
			typeExpr = "event.drep_type"
		}
		var event accountRestoreEvent
		err := db.QueryRowContext(ctx, `
SELECT event.added_slot, COALESCE(tx.block_index, 0),
       COALESCE(certs.cert_index, 0), `+valueExpr+`, `+typeExpr+`
FROM `+table+` event
LEFT JOIN certs ON certs.id = event.certificate_id
LEFT JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
WHERE event.credential_tag = ? AND event.staking_key = ?
  AND event.added_slot <= ?
ORDER BY event.added_slot DESC, COALESCE(tx.block_index, 0) DESC,
         COALESCE(certs.cert_index, 0) DESC, event.id DESC
LIMIT 1`,
			tag,
			key,
			slot,
		).Scan(
			&event.position.slot,
			&event.position.blockIndex,
			&event.position.certIndex,
			&event.value,
			&event.valueType,
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return accountRestoreEvent{}, false, err
		}
		if !found || compareCertificatePosition(
			event.position,
			latest.position,
		) > 0 {
			latest = event
			found = true
		}
	}
	return latest, found, nil
}

func (s *Store) AddAccountRewardByCredential(
	credentialTag uint8,
	stakeKey []byte,
	amount uint64,
	slot uint64,
	sourceHash []byte,
	txn types.Txn,
) error {
	if amount == 0 {
		return nil
	}
	if sourceHash == nil {
		sourceHash = []byte{}
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var accountID int64
			var reward sql.NullString
			err := db.QueryRowContext(ctx, `
SELECT id, reward FROM account
WHERE credential_tag = ? AND staking_key = ? AND active = TRUE`,
				credentialTag,
				stakeKey,
			).Scan(&accountID, &reward)
			if errors.Is(err, sql.ErrNoRows) {
				return models.ErrAccountNotFound
			}
			if err != nil {
				return err
			}
			current, err := parseNullUint64("account reward", reward)
			if err != nil {
				return err
			}
			if current > ^uint64(0)-amount {
				return fmt.Errorf(
					"account reward overflow for stake key %x",
					stakeKey,
				)
			}
			result, err := db.ExecContext(ctx, `
INSERT INTO account_reward_delta (
    staking_key, credential_tag, tx_hash, amount, previous_reward,
    added_slot, withdrawal
) VALUES (?, ?, ?, ?, NULL, ?, FALSE)
ON CONFLICT (
    withdrawal, tx_hash, credential_tag, staking_key, added_slot
) DO NOTHING`,
				stakeKey,
				credentialTag,
				sourceHash,
				strconv.FormatUint(amount, 10),
				slotValue,
			)
			if err != nil {
				return err
			}
			affected, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if affected == 0 {
				return nil
			}
			ref := models.NewStakeCredentialRef(credentialTag, stakeKey)
			return s.trackDRepPower(ctx, db, []models.StakeCredentialRef{ref},
				func(ctx context.Context) error {
					result, err = db.ExecContext(ctx, `
UPDATE account SET reward = ? WHERE id = ?`,
						strconv.FormatUint(current+amount, 10),
						accountID,
					)
					if err != nil {
						return err
					}
					affected, err = result.RowsAffected()
					if err != nil {
						return err
					}
					if affected == 0 {
						return models.ErrAccountNotFound
					}
					pending, err := pendingUtxoStakeDelta(
						ctx,
						db,
						txn,
						nil,
						ref,
					)
					if err != nil {
						return err
					}
					return s.refreshRewardLiveStakeAggregateNetOfPending(
						ctx, db, ref, slot, pending,
					)
				})
		},
	)
}

// maxRewardCreditBatchSize caps credit batches. The journal insert binds five
// parameters per credit, so the actual batch is also limited by the dialect.
const (
	maxRewardCreditBatchSize            = 200
	rewardCreditJournalInsertArgsPerRow = 5
)

type rewardCreditJournalKey struct {
	sourceHash    string
	credentialTag uint8
	stakingKey    string
	slot          uint64
}

func (s *Store) AddAccountRewardsByCredential(
	credits []models.AccountRewardCredit,
	txn types.Txn,
) error {
	if len(credits) == 0 {
		return nil
	}
	// The journal's unique index leads with the credential and holds every
	// earlier boundary's credits; applying credits in its key order walks its
	// leaf pages once. The sort is stable, so a credential's own credits keep
	// their order across batches.
	credits = slices.Clone(credits)
	slices.SortStableFunc(credits, func(a, b models.AccountRewardCredit) int {
		return cmp.Or(
			cmp.Compare(a.CredentialTag, b.CredentialTag),
			bytes.Compare(a.StakingKey, b.StakingKey),
		)
	})
	// A repeated credit counts once in the whole call. A batch drops the
	// repeats it holds and the journal those of an earlier batch, but a
	// credit written without a journal row has none to find, so the repeats
	// go before the call is split into batches.
	credits = dedupeRewardCredits(credits)
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			batchSize := min(
				maxRewardCreditBatchSize,
				s.dialect.ParameterLimit()/rewardCreditJournalInsertArgsPerRow,
			)
			if batchSize == 0 {
				return fmt.Errorf(
					"dialect parameter limit %d cannot fit reward credit insert",
					s.dialect.ParameterLimit(),
				)
			}
			// One collector spans every chunk, so the per-pool and per-DRep
			// differences are written once per call, not once per chunk.
			reads := s.takeFoldReads(txn)
			return s.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
				for start := 0; start < len(credits); start += batchSize {
					end := min(start+batchSize, len(credits))
					if err := s.addAccountRewardCreditBatch(
						ctx, db, credits[start:end], txn, reads,
					); err != nil {
						return err
					}
				}
				return nil
			})
		},
	)
}

// rewardCreditKey is the journal's natural key of a credit.
func rewardCreditKey(credit models.AccountRewardCredit) rewardCreditJournalKey {
	return rewardCreditJournalKey{
		sourceHash:    string(credit.SourceHash),
		credentialTag: credit.CredentialTag,
		stakingKey:    string(credit.StakingKey),
		slot:          credit.Slot,
	}
}

// dedupeRewardCredits keeps the first credit of each journal key, in order.
// A nil source hash is the empty one, as the journal stores it. A zero credit
// is kept and claims no key: the batch skips it, so a later credit of the key
// still applies.
func dedupeRewardCredits(
	credits []models.AccountRewardCredit,
) []models.AccountRewardCredit {
	seen := make(map[rewardCreditJournalKey]struct{}, len(credits))
	return slices.DeleteFunc(credits, func(credit models.AccountRewardCredit) bool {
		if credit.Amount == 0 {
			return false
		}
		key := rewardCreditKey(credit)
		if _, dup := seen[key]; dup {
			return true
		}
		seen[key] = struct{}{}
		return false
	})
}

// addAccountRewardCreditBatch is AddAccountRewardByCredential for a bounded
// batch. Batches run in order, so a credential repeated across batches sees
// the balance the earlier batch wrote.
func (s *Store) addAccountRewardCreditBatch(
	ctx context.Context,
	db queryer,
	credits []models.AccountRewardCredit,
	txn types.Txn,
	reads *foldReads,
) error {
	return s.applyAccountRewardCreditBatch(ctx, db, credits, txn, reads)
}

func (s *Store) applyAccountRewardCreditBatch(
	ctx context.Context,
	db queryer,
	credits []models.AccountRewardCredit,
	txn types.Txn,
	reads *foldReads,
) error {
	type pendingCredit struct {
		key    rewardCreditJournalKey
		credit models.AccountRewardCredit
		// unjournaled marks a credit the folded reward_account_output row
		// records, so no journal row is written or probed for it.
		unjournaled bool
	}
	pending := make([]pendingCredit, 0, len(credits))
	seen := make(map[rewardCreditJournalKey]struct{}, len(credits))
	var journalFreeFrom uint64
	haveWatermark := false
	for _, credit := range credits {
		if credit.Amount == 0 {
			continue
		}
		if credit.SourceHash == nil {
			credit.SourceHash = []byte{}
		}
		key := rewardCreditKey(credit)
		// The journal's unique key makes a repeated credit a no-op.
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		unjournaled := false
		if credit.FoldedRoundEpoch != nil {
			if !haveWatermark {
				var err error
				journalFreeFrom, err = s.ensureRewardCreditJournalWatermark(
					ctx, db,
				)
				if err != nil {
					return err
				}
				haveWatermark = true
			}
			unjournaled = *credit.FoldedRoundEpoch >= journalFreeFrom
		}
		pending = append(pending, pendingCredit{
			key: key, credit: credit, unjournaled: unjournaled,
		})
	}
	if len(pending) == 0 {
		return nil
	}

	candidates := make([]models.AccountRewardCredit, 0, len(pending))
	for _, item := range pending {
		if !item.unjournaled {
			candidates = append(candidates, item.credit)
		}
	}
	// RETURNING identifies only newly journaled credits, avoiding a second
	// lookup of every key in the history-sized journal index. MySQL retains
	// the pre-read because it cannot return the inserted natural keys.
	returning := s.dialect.SupportsReturning()
	var selected map[rewardCreditJournalKey]struct{}
	var err error
	if len(candidates) > 0 {
		if returning {
			selected, err = s.journalRewardCredits(ctx, db, candidates, true)
		} else {
			selected, err = s.appliedRewardCreditKeys(ctx, db, candidates)
		}
		if err != nil {
			return fmt.Errorf("identify fresh reward credits: %w", err)
		}
	}

	type accountCredit struct {
		ref    models.StakeCredentialRef
		amount uint64
		slot   uint64
	}
	byAccount := make(map[string]accountCredit)
	order := make([]string, 0, len(pending))
	fresh := pending[:0]
	for _, item := range pending {
		// With RETURNING, selected holds the keys the insert journaled (the
		// fresh credits); otherwise it holds the keys already journaled.
		_, inSelected := selected[item.key]
		isFresh := item.unjournaled || inSelected == returning
		if !isFresh {
			continue
		}
		fresh = append(fresh, item)
		ref := models.NewStakeCredentialRef(
			item.credit.CredentialTag, item.credit.StakingKey,
		)
		entry, ok := byAccount[ref.MapKey()]
		if !ok {
			entry = accountCredit{ref: ref}
			order = append(order, ref.MapKey())
		}
		if entry.amount > ^uint64(0)-item.credit.Amount {
			return fmt.Errorf(
				"account reward overflow for stake key %x",
				item.credit.StakingKey,
			)
		}
		entry.amount += item.credit.Amount
		// The live-stake refresh stamps the last credit's slot, as the
		// one-at-a-time path's final refresh does.
		entry.slot = item.credit.Slot
		byAccount[ref.MapKey()] = entry
	}
	if len(fresh) == 0 {
		return nil
	}

	refs := make([]models.StakeCredentialRef, 0, len(order))
	for _, mapKey := range order {
		refs = append(refs, byAccount[mapKey].ref)
	}
	accounts, err := s.creditedAccounts(ctx, db, refs, reads)
	if err != nil {
		return err
	}
	balances := make(map[string]uint64, len(order))
	for _, mapKey := range order {
		entry := byAccount[mapKey]
		account, ok := accounts[mapKey]
		if !ok {
			return models.ErrAccountNotFound
		}
		current, err := parseNullUint64("account reward", account.reward)
		if err != nil {
			return err
		}
		if current > ^uint64(0)-entry.amount {
			return fmt.Errorf(
				"account reward overflow for stake key %x", entry.ref.Key,
			)
		}
		balances[mapKey] = current
	}

	if !returning {
		freshCredits := make([]models.AccountRewardCredit, 0, len(fresh))
		for _, item := range fresh {
			if !item.unjournaled {
				freshCredits = append(freshCredits, item.credit)
			}
		}
		if len(freshCredits) > 0 {
			if _, err := s.journalRewardCredits(
				ctx, db, freshCredits, false,
			); err != nil {
				return err
			}
		}
	}
	updates := make([]rewardCreditAccountUpdate, 0, len(order))
	for _, mapKey := range order {
		entry := byAccount[mapKey]
		account := accounts[mapKey]
		updates = append(updates, rewardCreditAccountUpdate{
			ref:       entry.ref,
			id:        account.id,
			reward:    balances[mapKey] + entry.amount,
			slot:      entry.slot,
			pool:      account.pool,
			addedSlot: account.addedSlot,
			credited:  entry.amount,
			drep:      account.drep,
			counts:    account.counts,
			exp:       account.exp,
		})
	}
	return s.applyRewardCreditUpdates(ctx, db, txn, updates, reads)
}

// creditedAccountSelect starts the query of the account rows a reward credit
// reads; the caller appends the WHERE condition.
const creditedAccountSelect = `
SELECT id, staking_key, reward, pool, added_slot, drep, drep_type, expiration_epoch
FROM account
WHERE `

// scanCreditedAccounts passes visit each row of rows, a result of
// creditedAccountSelect for credentials of tag, with the credential's MapKey,
// and closes rows.
func scanCreditedAccounts(
	rows *sql.Rows,
	tag uint8,
	visit func(key string, account creditedAccount),
) error {
	defer rows.Close()
	for rows.Next() {
		var (
			id         int64
			key, pool  []byte
			reward     sql.NullString
			addedSlot  sql.NullInt64
			drep       []byte
			drepType   sql.NullInt64
			expiration sql.NullInt64
		)
		if err := rows.Scan(
			&id, &key, &reward, &pool, &addedSlot, &drep, &drepType,
			&expiration,
		); err != nil {
			return fmt.Errorf("scan credited account: %w", err)
		}
		account := creditedAccount{
			id: id, reward: reward, pool: pool, addedSlot: addedSlot,
			exp: expirationOf(expiration),
		}
		account.drep, account.counts = drepPowerKeyOf(
			sql.NullBool{Bool: true, Valid: true}, drepType, drep, expiration,
		)
		visit(models.NewStakeCredentialRef(tag, key).MapKey(), account)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate credited accounts: %w", err)
	}
	return rows.Close()
}

// creditedAccounts returns the active accounts of refs by MapKey, reading the
// ones reads does not hold in one query per tag. A credential with no active
// account has no entry.
func (s *Store) creditedAccounts(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
	reads *foldReads,
) (map[string]creditedAccount, error) {
	accounts := make(map[string]creditedAccount, len(refs))
	keysByTag := make(map[uint8][]any)
	for _, ref := range refs {
		if held, read := reads.takeAccount(ref.MapKey()); read {
			if held != nil {
				accounts[ref.MapKey()] = *held
			}
			continue
		}
		keysByTag[ref.Tag] = append(keysByTag[ref.Tag], ref.Key)
	}
	for tag, keys := range keysByTag {
		accountRows, err := db.QueryContext(ctx, s.dialect.Rebind(
			creditedAccountSelect+`credential_tag = ? AND active = TRUE
  AND staking_key IN (`+bindPlaceholders(len(keys))+`)`),
			append([]any{tag}, keys...)...,
		)
		if err != nil {
			return nil, fmt.Errorf("look up credited accounts: %w", err)
		}
		if err := scanCreditedAccounts(accountRows, tag, func(
			key string, account creditedAccount,
		) {
			accounts[key] = account
		}); err != nil {
			return nil, err
		}
	}
	return accounts, nil
}

// journalRewardCredits writes the replay journal in the account transaction.
// Returned keys are matched by their full identity, never by result order.
func (s *Store) journalRewardCredits(
	ctx context.Context,
	db queryer,
	credits []models.AccountRewardCredit,
	returning bool,
) (map[rewardCreditJournalKey]struct{}, error) {
	values := make([]string, len(credits))
	args := make([]any, 0, len(credits)*rewardCreditJournalInsertArgsPerRow)
	for i, credit := range credits {
		slot, err := checkedInt64(credit.Slot)
		if err != nil {
			return nil, err
		}
		values[i] = "(?, ?, ?, ?, NULL, ?, FALSE)"
		args = append(args, credit.StakingKey, credit.CredentialTag,
			credit.SourceHash, strconv.FormatUint(credit.Amount, 10), slot)
	}
	query := `INSERT INTO account_reward_delta (
    staking_key, credential_tag, tx_hash, amount, previous_reward,
    added_slot, withdrawal
) VALUES ` + strings.Join(values, ", ") + `
ON CONFLICT (
    withdrawal, tx_hash, credential_tag, staking_key, added_slot
) DO NOTHING`
	if !returning {
		_, err := db.ExecContext(ctx, query, args...)
		return nil, err
	}
	rows, err := db.QueryContext(ctx, query+
		" RETURNING tx_hash, credential_tag, staking_key, added_slot", args...)
	if err != nil {
		return nil, fmt.Errorf("journal reward credits: %w", err)
	}
	defer rows.Close()
	inserted := make(map[rewardCreditJournalKey]struct{}, len(credits))
	for rows.Next() {
		var hash, key []byte
		var tag uint8
		var slot uint64
		if err := rows.Scan(&hash, &tag, &key, &slot); err != nil {
			return nil, err
		}
		inserted[rewardCreditJournalKey{
			sourceHash: string(hash), credentialTag: tag,
			stakingKey: string(key), slot: slot,
		}] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return inserted, nil
}

// refreshRewardLiveStakeAfterRewardChange updates ref's reward_live_stake
// row after a credit or withdrawal. Neither changes UTxO stake, so the stored
// running total stays exact. A missing total takes the full scan, less the
// UTxO delta a batch has not yet folded into reward_live_stake.
func (s *Store) refreshRewardLiveStakeAfterRewardChange(
	ctx context.Context,
	db queryer,
	txn types.Txn,
	ref models.StakeCredentialRef,
	slot uint64,
	extra *transactionBatchAccumulator,
) error {
	if len(ref.Key) == 0 {
		return nil
	}
	// The cached lookup flushes ended overlay segments. Its running total
	// still excludes current-block deltas, which the batch folds later.
	prior, err := s.priorLiveStake(ctx, db, ref)
	if err != nil {
		return fmt.Errorf("read running reward live stake UTxO total: %w", err)
	}
	if prior.hasTotal {
		return s.applyRewardLiveStakeAggregateWithPrior(
			ctx, db, ref, slot, prior.utxo, &prior,
		)
	}
	pendingStake, err := pendingUtxoStakeDelta(ctx, db, txn, extra, ref)
	if err != nil {
		return err
	}
	return s.refreshRewardLiveStakeAggregateNetOfPending(
		ctx, db, ref, slot, pendingStake,
	)
}

// appliedRewardCreditKeys returns the exact journal keys already present.
// The complete-key probes use the credential-leading unique index without a
// second source-hash index, and are chunked for every supported dialect.
func (s *Store) appliedRewardCreditKeys(
	ctx context.Context,
	db queryer,
	credits []models.AccountRewardCredit,
) (map[rewardCreditJournalKey]struct{}, error) {
	applied := make(map[rewardCreditJournalKey]struct{})
	if len(credits) == 0 {
		return applied, nil
	}
	const argsPerCredit = 4
	batchSize := s.dialect.ParameterLimit() / argsPerCredit
	if batchSize == 0 {
		return nil, fmt.Errorf(
			"dialect parameter limit %d cannot fit reward credit lookup",
			s.dialect.ParameterLimit(),
		)
	}
	for start := 0; start < len(credits); start += batchSize {
		end := min(start+batchSize, len(credits))
		predicates := make([]string, 0, end-start)
		args := make([]any, 0, (end-start)*argsPerCredit)
		for _, credit := range credits[start:end] {
			hash := credit.SourceHash
			if hash == nil {
				hash = []byte{}
			}
			slot, err := checkedInt64(credit.Slot)
			if err != nil {
				return nil, err
			}
			predicates = append(predicates, `(credential_tag = ? AND
staking_key = ? AND added_slot = ? AND tx_hash = ?)`)
			args = append(
				args, credit.CredentialTag, credit.StakingKey, slot, hash,
			)
		}
		rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT tx_hash, credential_tag, staking_key, added_slot
FROM account_reward_delta
WHERE withdrawal = FALSE AND (`+strings.Join(predicates, " OR ")+`)`), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var hash, key []byte
			var tag, slot int64
			if err := rows.Scan(&hash, &tag, &key, &slot); err != nil {
				_ = rows.Close()
				return nil, err
			}
			applied[rewardCreditJournalKey{
				sourceHash:    string(hash),
				credentialTag: uint8(tag), //nolint:gosec // stored from uint8
				stakingKey:    string(key),
				slot:          uint64(slot), //nolint:gosec // stored from uint64
			}] = struct{}{}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
	}
	return applied, nil
}

func (s *Store) AddPostSnapshotAccountRewardByCredential(
	credentialTag uint8,
	stakeKey []byte,
	amount uint64,
	slot uint64,
	sourceHash []byte,
	txn types.Txn,
) error {
	if err := s.AddAccountRewardByCredential(
		credentialTag, stakeKey, amount, slot, sourceHash, txn,
	); err != nil {
		return err
	}
	if amount == 0 {
		return nil
	}
	if sourceHash == nil {
		sourceHash = []byte{}
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			_, err := db.ExecContext(ctx, `
UPDATE account_reward_delta
SET post_snapshot = TRUE
WHERE withdrawal = FALSE AND tx_hash = ?
  AND credential_tag = ? AND staking_key = ? AND added_slot = ?`,
				sourceHash, credentialTag, stakeKey, slotValue,
			)
			return err
		},
	)
}

func (s *Store) ApplyAccountRewardWithdrawal(
	credentialTag uint8,
	stakeKey []byte,
	amount uint64,
	slot uint64,
	txHash []byte,
	txn types.Txn,
) error {
	if amount == 0 {
		return nil
	}
	if txHash == nil {
		txHash = []byte{}
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			var accountID int64
			var reward sql.NullString
			err := db.QueryRowContext(ctx, `
SELECT id, reward FROM account
WHERE credential_tag = ? AND staking_key = ? AND active = TRUE`,
				credentialTag,
				stakeKey,
			).Scan(&accountID, &reward)
			if errors.Is(err, sql.ErrNoRows) {
				return models.ErrAccountNotFound
			}
			if err != nil {
				return err
			}
			var exists bool
			if err := db.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1 FROM account_reward_delta
    WHERE withdrawal = TRUE AND tx_hash = ?
      AND credential_tag = ? AND staking_key = ?
)`,
				txHash,
				credentialTag,
				stakeKey,
			).Scan(&exists); err != nil {
				return err
			}
			if exists {
				return nil
			}
			current, err := parseNullUint64("account reward", reward)
			if err != nil {
				return err
			}
			ref := models.NewStakeCredentialRef(credentialTag, stakeKey)
			return s.trackDRepPower(ctx, db, []models.StakeCredentialRef{ref},
				func(ctx context.Context) error {
					if _, err := db.ExecContext(ctx, `
UPDATE account SET reward = '0' WHERE id = ?`,
						accountID,
					); err != nil {
						return err
					}
					result, err := db.ExecContext(ctx, `
INSERT INTO account_reward_delta (
    staking_key, credential_tag, tx_hash, amount, previous_reward,
    added_slot, withdrawal
) VALUES (?, ?, ?, ?, ?, ?, TRUE)
ON CONFLICT (
    withdrawal, tx_hash, credential_tag, staking_key, added_slot
) DO NOTHING`,
						stakeKey,
						credentialTag,
						txHash,
						strconv.FormatUint(amount, 10),
						strconv.FormatUint(current, 10),
						slotValue,
					)
					if err != nil {
						return err
					}
					affected, err := result.RowsAffected()
					if err != nil {
						return err
					}
					if affected == 0 {
						return nil
					}
					return s.refreshRewardLiveStakeAfterRewardChange(
						ctx,
						db,
						txn,
						models.NewStakeCredentialRef(credentialTag, stakeKey),
						slot,
						nil,
					)
				})
		},
	)
}

// DeleteAccountRewardsAfterSlot reverts every reward balance change after slot:
// the journal rows, and the credits of folded outputs whose journal row was
// omitted (see unjournaledRewardCreditsAfter), at their round's boundary slot.
// The unjournaled credits are read from reward_account_output and
// reward_credit_round, which DeleteRewardStateAfterSlot unfolds and deletes,
// so this must run before it, as Database.Truncate does.
func (s *Store) DeleteAccountRewardsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			rows, err := db.QueryContext(ctx, `
SELECT staking_key, credential_tag, amount, previous_reward, withdrawal,
       added_slot
FROM account_reward_delta
WHERE added_slot > ?
ORDER BY added_slot DESC, id DESC`,
				slotValue,
			)
			if err != nil {
				return err
			}
			type delta struct {
				key        []byte
				tag        uint8
				amount     uint64
				previous   uint64
				withdrawal bool
				slot       uint64
			}
			deltas := []delta{}
			for rows.Next() {
				var item delta
				var tag int64
				var amount string
				var previous sql.NullString
				var addedSlot int64
				if err := rows.Scan(
					&item.key,
					&tag,
					&amount,
					&previous,
					&item.withdrawal,
					&addedSlot,
				); err != nil {
					rows.Close()
					return err
				}
				item.tag = uint8(tag)
				item.slot = uint64(addedSlot) //nolint:gosec // stored from uint64
				item.amount, err = parseUint64("reward delta amount", amount)
				if err != nil {
					rows.Close()
					return err
				}
				item.previous, err = parseNullUint64(
					"reward delta previous reward",
					previous,
				)
				if err != nil {
					rows.Close()
					return err
				}
				deltas = append(deltas, item)
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			// An unjournaled credit follows every journal row at its slot: the
			// fold that wrote it ran before any withdrawal at that slot, so
			// the withdrawal's restore comes first, as its higher id puts it
			// before a journaled credit's. The stable sort keeps the journal's
			// own order within a slot.
			unjournaled, err := s.unjournaledRewardCreditsAfter(
				ctx, db, slot, "", nil,
			)
			if err != nil {
				return err
			}
			for _, credit := range unjournaled {
				deltas = append(deltas, delta{
					key: credit.key, tag: credit.tag,
					amount: credit.amount, slot: credit.slot,
				})
			}
			if len(unjournaled) > 0 {
				slices.SortStableFunc(deltas, func(a, b delta) int {
					return cmp.Compare(b.slot, a.slot)
				})
			}
			affected := make(map[string]models.StakeCredentialRef)
			for _, item := range deltas {
				ref := models.NewStakeCredentialRef(item.tag, item.key)
				affected[ref.MapKey()] = ref
			}
			return s.trackDRepPower(
				ctx,
				db,
				slices.Collect(maps.Values(affected)),
				func(ctx context.Context) error {
					refs := make(map[string]models.StakeCredentialRef)
					for _, item := range deltas {
						var id int64
						var reward sql.NullString
						err := db.QueryRowContext(ctx, `
SELECT id, reward FROM account
WHERE credential_tag = ? AND staking_key = ?`,
							item.tag,
							item.key,
						).Scan(&id, &reward)
						ref := models.NewStakeCredentialRef(item.tag, item.key)
						refs[ref.MapKey()] = ref
						if errors.Is(err, sql.ErrNoRows) {
							continue
						}
						if err != nil {
							return err
						}
						value := item.previous
						if !item.withdrawal {
							current, err := parseNullUint64(
								"account reward",
								reward,
							)
							if err != nil {
								return err
							}
							if current < item.amount {
								return fmt.Errorf(
									"account reward rollback underflow for stake key %x",
									item.key,
								)
							}
							value = current - item.amount
						}
						if _, err := db.ExecContext(ctx, `
UPDATE account SET reward = ? WHERE id = ?`,
							strconv.FormatUint(value, 10),
							id,
						); err != nil {
							return err
						}
					}
					if _, err := db.ExecContext(ctx, `
DELETE FROM account_reward_delta WHERE added_slot > ?`,
						slotValue,
					); err != nil {
						return err
					}
					if _, err := db.ExecContext(ctx, `
DELETE FROM account_withdrawal_witness WHERE added_slot > ?`,
						slotValue,
					); err != nil {
						return err
					}
					for _, ref := range refs {
						if err := s.refreshRewardLiveStakeAggregate(
							ctx,
							db,
							ref,
							slot,
						); err != nil {
							return err
						}
					}
					return nil
				},
			)
		},
	)
}

// DeleteAccountRewardJournalForCredentialsAfterSlot deletes
// account_reward_delta/account_withdrawal_witness rows with added_slot >
// slot for exactly the given credentials, without reversing any balance.
//
// The caller has just overwritten account.reward from the snapshot, so the
// current balance is not the one the journal rows were applied against, and
// reversing them by subtraction can underflow. Clear only the stale journal
// rows; replay inserts fresh ones against the snapshot balance.
//
// A credential cert-state import did not write this run must not appear in
// refs: nothing else touches its account.reward, so deleting its journal
// here would let replay double-apply a credit already reflected in its
// current balance.
func (s *Store) DeleteAccountRewardJournalForCredentialsAfterSlot(
	slot uint64,
	refs []models.StakeCredentialRef,
	txn types.Txn,
) error {
	if len(refs) == 0 {
		return nil
	}
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	// Grouped by credential_tag and queried as a single-column staking_key
	// IN (...), matching the credential-leading reward-delta unique index
	// (credential_tag, staking_key) for the delta delete, the same grouping
	// GetAccountsByCredential uses and for the same reason. The witness
	// table's credential index (idx_account_withdrawal_witness_credential_slot)
	// orders staking_key before credential_tag instead, so this shape does
	// not drive it the same way; its delete still only inspects the rows
	// added_slot already narrows to.
	byTag := make(map[uint8][][]byte, 2)
	for _, ref := range refs {
		byTag[ref.Tag] = append(byTag[ref.Tag], ref.Key)
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			// One bound parameter is reserved for added_slot and one for
			// credential_tag; the rest of the chunk is the staking_key IN
			// list.
			chunkSize := max(1, s.dialect.ParameterLimit()-2)
			for tag, keys := range byTag {
				for start := 0; start < len(keys); start += chunkSize {
					end := min(start+chunkSize, len(keys))
					chunk := keys[start:end]
					placeholders := strings.TrimSuffix(
						strings.Repeat("?,", len(chunk)), ",",
					)
					args := make([]any, 0, 2+len(chunk))
					args = append(args, slotValue, tag)
					for _, key := range chunk {
						args = append(args, key)
					}
					if _, err := db.ExecContext(ctx, s.dialect.Rebind(
						"DELETE FROM account_reward_delta WHERE added_slot > ? "+
							"AND credential_tag = ? AND staking_key IN ("+placeholders+")",
					), args...); err != nil {
						return err
					}
					if _, err := db.ExecContext(ctx, s.dialect.Rebind(
						"DELETE FROM account_withdrawal_witness WHERE added_slot > ? "+
							"AND credential_tag = ? AND staking_key IN ("+placeholders+")",
					), args...); err != nil {
						return err
					}
				}
			}
			return nil
		},
	)
}

type accountQueryParams struct {
	StakingKey      []byte
	CredentialTag   int64
	Pool            []byte
	Drep            []byte
	AddedSlot       sql.NullInt64
	CreatedSlot     int64
	CertificateID   sql.NullInt64
	Reward          sql.NullString
	DrepType        sql.NullInt64
	Active          sql.NullBool
	ExpirationEpoch sql.NullInt64
}

func accountParams(account *models.Account) (accountQueryParams, error) {
	addedSlot, err := checkedInt64(account.AddedSlot)
	if err != nil {
		return accountQueryParams{}, err
	}
	createdSlot, err := checkedInt64(account.CreatedSlot)
	if err != nil {
		return accountQueryParams{}, err
	}
	expirationEpoch, err := checkedInt64(account.ExpirationEpoch)
	if err != nil {
		return accountQueryParams{}, err
	}
	drepType, err := checkedInt64(account.DrepType)
	if err != nil {
		return accountQueryParams{}, err
	}
	return accountQueryParams{
		StakingKey:    account.StakingKey,
		CredentialTag: int64(account.CredentialTag),
		Pool:          account.Pool,
		Drep:          account.Drep,
		AddedSlot:     sql.NullInt64{Int64: addedSlot, Valid: true},
		CreatedSlot:   createdSlot,
		CertificateID: sql.NullInt64{
			Int64: int64(account.CertificateID),
			Valid: true,
		},
		Reward: sql.NullString{
			String: decimalUint64(account.Reward),
			Valid:  true,
		},
		DrepType: sql.NullInt64{
			Int64: drepType,
			Valid: true,
		},
		Active: sql.NullBool{
			Bool:  account.Active,
			Valid: true,
		},
		ExpirationEpoch: sql.NullInt64{
			Int64: expirationEpoch,
			Valid: true,
		},
	}, nil
}

func accountFromSQLite(row sqlitequery.Account) (*models.Account, error) {
	reward := uint64(0)
	var err error
	if row.Reward.Valid {
		reward, err = parseUint64("account reward", row.Reward.String)
		if err != nil {
			return nil, err
		}
	}
	return &models.Account{
		StakingKey:      row.StakingKey,
		CredentialTag:   uint8(row.CredentialTag),
		Pool:            row.Pool,
		Drep:            row.Drep,
		ID:              uint(row.ID),
		AddedSlot:       uint64(row.AddedSlot.Int64),
		CreatedSlot:     uint64(row.CreatedSlot),
		CertificateID:   uint(row.CertificateID.Int64),
		Reward:          types.Uint64(reward),
		DrepType:        uint64(row.DrepType.Int64),
		Active:          row.Active.Bool,
		ExpirationEpoch: uint64(row.ExpirationEpoch.Int64),
	}, nil
}

func scanSQLiteAccount(rows *sql.Rows) (sqlitequery.Account, error) {
	var row sqlitequery.Account
	err := rows.Scan(
		&row.StakingKey,
		&row.CredentialTag,
		&row.Pool,
		&row.Drep,
		&row.ID,
		&row.AddedSlot,
		&row.CreatedSlot,
		&row.CertificateID,
		&row.Reward,
		&row.DrepType,
		&row.Active,
		&row.ExpirationEpoch,
	)
	return row, err
}
