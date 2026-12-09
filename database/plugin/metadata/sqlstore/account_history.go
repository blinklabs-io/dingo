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

//nolint:rowserrcheck,sqlclosecheck // Cursors are explicitly closed and close errors are propagated before dependent queries.
package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

type accountHistorySource struct {
	table         string
	certType      uint
	action        string
	depositColumn string
}

var accountDelegationHistorySources = []accountHistorySource{
	{"stake_delegation", uint(lcommon.CertificateTypeStakeDelegation), "", ""},
	{
		"stake_registration_delegation",
		uint(lcommon.CertificateTypeStakeRegistrationDelegation),
		"",
		"",
	},
	{
		"stake_vote_delegation",
		uint(lcommon.CertificateTypeStakeVoteDelegation),
		"",
		"",
	},
	{
		"stake_vote_registration_delegation",
		uint(lcommon.CertificateTypeStakeVoteRegistrationDelegation),
		"",
		"",
	},
}

var accountRegistrationHistorySources = []accountHistorySource{
	{
		"deregistration",
		uint(lcommon.CertificateTypeDeregistration),
		"deregistered",
		"amount",
	},
	{
		"registration",
		uint(lcommon.CertificateTypeRegistration),
		"registered",
		"deposit_amount",
	},
	{
		"stake_deregistration",
		uint(lcommon.CertificateTypeStakeDeregistration),
		"deregistered",
		"",
	},
	{
		"stake_registration",
		uint(lcommon.CertificateTypeStakeRegistration),
		"registered",
		"deposit_amount",
	},
	{
		"stake_registration_delegation",
		uint(lcommon.CertificateTypeStakeRegistrationDelegation),
		"registered",
		"deposit_amount",
	},
	{
		"stake_vote_registration_delegation",
		uint(lcommon.CertificateTypeStakeVoteRegistrationDelegation),
		"registered",
		"deposit_amount",
	},
	{
		"vote_registration_delegation",
		uint(lcommon.CertificateTypeVoteRegistrationDelegation),
		"registered",
		"deposit_amount",
	},
}

var accountWitnessTables = []string{
	"stake_registration",
	"stake_registration_delegation",
	"stake_vote_registration_delegation",
	"vote_registration_delegation",
	"registration",
	"stake_deregistration",
	"deregistration",
	"stake_delegation",
	"stake_vote_delegation",
	"vote_delegation",
}

type accountCertificatePosition struct {
	slot       uint64
	blockIndex uint64
	certIndex  uint64
}

// accountCertificateSlot is the newest slot of a credential's certificates
// in one direction, registering or deregistering, and the certificates it
// holds there. Their block and certificate indexes are read only when the
// other direction has a certificate in the same slot.
type accountCertificateSlot struct {
	slot           uint64
	certificateIDs []int64
}

var accountRegistrationStateTables = []string{
	"stake_registration",
	"stake_registration_delegation",
	"stake_vote_registration_delegation",
	"vote_registration_delegation",
	"registration",
}

var accountDeregistrationStateTables = []string{
	"stake_deregistration",
	"deregistration",
}

func (s *Store) GetAccountDelegationHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.AccountDelegationHistoryRow, error) {
	ret := []models.AccountDelegationHistoryRow{}
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve read DB for account delegation history: %w",
			err,
		)
	}
	query, args := accountDelegationHistoryQuery(credentialTag, stakingKey)
	if strings.EqualFold(order, "asc") {
		query += " ORDER BY added_slot ASC, block_index ASC, cert_index ASC, tx_hash ASC"
	} else {
		query += " ORDER BY added_slot DESC, block_index DESC, cert_index DESC, tx_hash DESC"
	}
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query account delegation history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.AccountDelegationHistoryRow
		if err := rows.Scan(
			&row.AddedSlot,
			&row.BlockIndex,
			&row.CertIndex,
			&row.TxHash,
			&row.PoolKeyHash,
			&row.TxSlot,
			&row.BlockHash,
		); err != nil {
			return nil, err
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) CountAccountDelegationHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query, args := accountDelegationHistoryQuery(credentialTag, stakingKey)
	var count int
	err = db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM ("+query+") delegation_history",
		args...,
	).Scan(&count)
	return count, err
}

func (s *Store) GetAccountRegistrationHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.AccountRegistrationHistoryRow, error) {
	ret := []models.AccountRegistrationHistoryRow{}
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve read DB for account registration history: %w",
			err,
		)
	}
	query, args := accountRegistrationHistoryQuery(credentialTag, stakingKey)
	if strings.EqualFold(order, "asc") {
		query += " ORDER BY added_slot ASC, block_index ASC, cert_index ASC, tx_hash ASC, action ASC"
	} else {
		query += " ORDER BY added_slot DESC, block_index DESC, cert_index DESC, tx_hash DESC, action DESC"
	}
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query account registration history: %w", err)
	}
	defer rows.Close()
	return scanAccountRegistrationHistoryRows(rows, ret)
}

func (s *Store) GetLatestAccountRegistrationAtOrBefore(
	credentialTag uint8,
	stakingKey []byte,
	slot uint64,
	txn types.Txn,
) (*models.AccountRegistrationHistoryRow, error) {
	if len(stakingKey) == 0 {
		return nil, nil
	}
	sqlSlot, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf(
			"resolve read DB for account registration history: %w",
			err,
		)
	}
	query, args := accountRegistrationHistoryQuery(credentialTag, stakingKey)
	query = "SELECT added_slot, block_index, cert_index, tx_hash, action, " +
		"deposit, tx_slot, block_hash, effective_slot FROM (" + query +
		") registration_history WHERE added_slot <= ? " +
		"ORDER BY added_slot DESC, block_index DESC, cert_index DESC, " +
		"tx_hash DESC, action DESC LIMIT 1"
	args = append(args, sqlSlot)
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query account registration history: %w", err)
	}
	defer rows.Close()
	found, err := scanAccountRegistrationHistoryRows(rows, nil)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return &found[0], nil
}

func scanAccountRegistrationHistoryRows(
	rows *sql.Rows,
	ret []models.AccountRegistrationHistoryRow,
) ([]models.AccountRegistrationHistoryRow, error) {
	for rows.Next() {
		var row models.AccountRegistrationHistoryRow
		var deposit sql.NullString
		var effective uint64
		if err := rows.Scan(
			&row.AddedSlot,
			&row.BlockIndex,
			&row.CertIndex,
			&row.TxHash,
			&row.Action,
			&deposit,
			&row.TxSlot,
			&row.BlockHash,
			&effective,
		); err != nil {
			return nil, err
		}
		if effective != row.AddedSlot {
			row.EffectiveSlot = effective
		}
		var err error
		row.Deposit, err = parseNullableUint64(
			"account registration deposit",
			deposit,
		)
		if err != nil {
			return nil, err
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) CountAccountRegistrationHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query, args := accountRegistrationHistoryQuery(credentialTag, stakingKey)
	var count int
	err = db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM ("+query+") registration_history",
		args...,
	).Scan(&count)
	return count, err
}

func (s *Store) GetAccountWithdrawalHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.AccountWithdrawalHistoryRow, error) {
	ret := make([]models.AccountWithdrawalHistoryRow, 0)
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	query, args := withdrawalHistoryQuery(credentialTag, stakingKey)
	if strings.EqualFold(order, "asc") {
		query += " ORDER BY tx_slot ASC, block_index ASC, tx_hash ASC"
	} else {
		query += " ORDER BY tx_slot DESC, block_index DESC, tx_hash DESC"
	}
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("get account withdrawal history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			row    models.AccountWithdrawalHistoryRow
			amount string
		)
		if err := rows.Scan(
			&row.TxHash,
			&amount,
			&row.TxSlot,
			&row.BlockIndex,
			&row.BlockHash,
		); err != nil {
			return nil, err
		}
		row.Amount, err = parseUint64("withdrawal amount", amount)
		if err != nil {
			return nil, err
		}
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) CountAccountWithdrawalHistoryByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query, args := withdrawalHistoryQuery(credentialTag, stakingKey)
	var count int
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(
			"SELECT COUNT(*) FROM ("+query+") withdrawal_history",
		),
		args...,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count account withdrawal history: %w", err)
	}
	return count, nil
}

func withdrawalHistoryQuery(
	credentialTag uint8,
	stakingKey []byte,
) (string, []any) {
	return `
SELECT ard.tx_hash AS tx_hash,
       ard.amount AS amount,
       tx.slot AS tx_slot,
       tx.block_index AS block_index,
       ` + appliedBlockHashSQL("tx") + ` AS block_hash
FROM account_reward_delta ard
JOIN "transaction" th ON th.hash = ard.tx_hash
JOIN applied_transaction tx ON tx.tx_id = th.id
WHERE ard.withdrawal = TRUE
  AND ard.credential_tag = ?
  AND ard.staking_key = ?`, []any{credentialTag, stakingKey}
}

const stakeRegistrationsBySourceSQL = `
SELECT sr.credential_tag, sr.staking_key
FROM stake_registration sr
LEFT JOIN certs c ON c.id = sr.certificate_id
LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
WHERE sr.credential_tag = ? AND sr.staking_key = ?
ORDER BY sr.added_slot DESC, COALESCE(t.block_index, 0) DESC,
         COALESCE(c.cert_index, 0) DESC`

func (s *Store) GetStakeRegistrationsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) ([]lcommon.StakeRegistrationCertificate, error) {
	ret := []lcommon.StakeRegistrationCertificate{}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return ret, err
	}
	rows, err := db.QueryContext(ctx, stakeRegistrationsBySourceSQL,
		credentialTag,
		stakingKey,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var tag uint8
		var key []byte
		if err := rows.Scan(&tag, &key); err != nil {
			return nil, err
		}
		credentialType := uint(lcommon.CredentialTypeAddrKeyHash)
		if tag == 1 {
			credentialType = lcommon.CredentialTypeScriptHash
		}
		credential, err := lcommon.NewBlake2b224Checked(key)
		if err != nil {
			return nil, fmt.Errorf("stake registration credential: %w", err)
		}
		ret = append(ret, lcommon.StakeRegistrationCertificate{
			CertType: uint(lcommon.CertificateTypeStakeRegistration),
			StakeCredential: lcommon.Credential{
				CredType:   credentialType,
				Credential: lcommon.CredentialHash(credential),
			},
		})
	}
	return ret, rows.Err()
}

func (s *Store) AccountLastWitnessSlots(
	refs []models.StakeCredentialRef,
	maxSlot uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	ret := make(map[string]uint64, len(refs))
	if len(refs) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	requested := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		requested[ref.MapKey()] = struct{}{}
	}
	sources := append(append([]string{}, accountWitnessTables...),
		"account_withdrawal_witness")
	tags, keysByTag := credentialKeysByTag(refs)
	for _, tag := range tags {
		keys := keysByTag[tag]
		for start := 0; start < len(keys); start += 400 {
			end := min(start+400, len(keys))
			for _, table := range sources {
				if err := mergeWitnessSlots(
					ctx,
					db,
					table,
					false,
					tag,
					keys[start:end],
					maxSlot,
					requested,
					ret,
				); err != nil {
					return nil, err
				}
			}
			if err := mergeWitnessSlots(
				ctx,
				db,
				"account_reward_delta",
				true,
				tag,
				keys[start:end],
				maxSlot,
				requested,
				ret,
			); err != nil {
				return nil, err
			}
		}
	}
	return ret, nil
}

// IterateAccountWitnessSlots calls fn with every distinct (credential, slot)
// AccountLastWitnessSlots takes the greatest slot of.
func (s *Store) IterateAccountWitnessSlots(
	txn types.Txn,
	fn func(ref models.StakeCredentialRef, slot uint64) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	parts := make([]string, 0, len(accountWitnessTables)+2)
	for _, table := range accountWitnessTables {
		parts = append(parts,
			"SELECT credential_tag, staking_key, added_slot FROM "+table)
	}
	parts = append(
		parts,
		"SELECT credential_tag, staking_key, added_slot FROM account_withdrawal_witness",
		"SELECT credential_tag, staking_key, added_slot FROM account_reward_delta WHERE withdrawal = TRUE",
	)
	rows, err := db.QueryContext(ctx,
		"SELECT DISTINCT credential_tag, staking_key, added_slot FROM ("+
			strings.Join(parts, " UNION ALL ")+") witnesses")
	if err != nil {
		return fmt.Errorf("iterate account witness slots: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref models.StakeCredentialRef
		var slot uint64
		if err := rows.Scan(&ref.Tag, &ref.Key, &slot); err != nil {
			return fmt.Errorf("iterate account witness slots: %w", err)
		}
		if err := fn(ref, slot); err != nil {
			return err
		}
	}
	return rows.Err()
}

// IterateAccountWitnessEffectiveSlots calls fn with every distinct
// (credential, applied slot, effective slot) witness. The effective slot is
// the closure's context slot where the witness's transaction is a Leios
// closure transaction, else the applied slot, as the witness events of
// historicalExpirationSQL read it.
func (s *Store) IterateAccountWitnessEffectiveSlots(
	txn types.Txn,
	fn func(ref models.StakeCredentialRef, slot, effective uint64) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	parts := make([]string, 0, len(accountWitnessTables)+2)
	for _, table := range accountWitnessTables {
		parts = append(parts, `
SELECT witness.credential_tag, witness.staking_key, witness.added_slot,
       COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN certs c ON c.transaction_id = lc.transaction_id WHERE c.id = witness.certificate_id), witness.added_slot) AS effective_slot
FROM `+table+` witness`)
	}
	parts = append(parts, `
SELECT witness.credential_tag, witness.staking_key, witness.added_slot,
       COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN "transaction" tx ON tx.id = lc.transaction_id WHERE tx.hash = witness.tx_hash), witness.added_slot) AS effective_slot
FROM account_withdrawal_witness witness`, `
SELECT witness.credential_tag, witness.staking_key, witness.added_slot,
       COALESCE((SELECT lc.slot FROM leios_transaction_context lc JOIN "transaction" tx ON tx.id = lc.transaction_id WHERE tx.hash = witness.tx_hash), witness.added_slot) AS effective_slot
FROM account_reward_delta witness WHERE witness.withdrawal = TRUE`)
	rows, err := db.QueryContext(ctx,
		"SELECT DISTINCT credential_tag, staking_key, added_slot, effective_slot FROM ("+
			strings.Join(parts, " UNION ALL ")+") witnesses")
	if err != nil {
		return fmt.Errorf("iterate account witness effective slots: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref models.StakeCredentialRef
		var slot, effective uint64
		if err := rows.Scan(&ref.Tag, &ref.Key, &slot, &effective); err != nil {
			return fmt.Errorf("iterate account witness effective slots: %w", err)
		}
		if err := fn(ref, slot, effective); err != nil {
			return err
		}
	}
	return rows.Err()
}

// IterateAccountWithdrawalEffectiveSlots calls fn with every distinct
// (credential, applied slot, effective slot) reward withdrawal whose
// transaction is a Leios closure transaction with a context slot before the
// slot it was applied at.
func (s *Store) IterateAccountWithdrawalEffectiveSlots(
	txn types.Txn,
	fn func(ref models.StakeCredentialRef, slot, effective uint64) error,
) error {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, `
SELECT DISTINCT credential_tag, staking_key, added_slot, effective_slot FROM (
SELECT witness.credential_tag, witness.staking_key, witness.added_slot,
       (SELECT lc.slot FROM leios_transaction_context lc JOIN "transaction" tx ON tx.id = lc.transaction_id WHERE tx.hash = witness.tx_hash) AS effective_slot
FROM account_withdrawal_witness witness
UNION ALL
SELECT witness.credential_tag, witness.staking_key, witness.added_slot,
       (SELECT lc.slot FROM leios_transaction_context lc JOIN "transaction" tx ON tx.id = lc.transaction_id WHERE tx.hash = witness.tx_hash) AS effective_slot
FROM account_reward_delta witness WHERE witness.withdrawal = TRUE
) withdrawals
WHERE effective_slot IS NOT NULL AND effective_slot <> added_slot`)
	if err != nil {
		return fmt.Errorf("iterate account withdrawal effective slots: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ref models.StakeCredentialRef
		var slot, effective uint64
		if err := rows.Scan(&ref.Tag, &ref.Key, &slot, &effective); err != nil {
			return fmt.Errorf("iterate account withdrawal effective slots: %w", err)
		}
		if err := fn(ref, slot, effective); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Store) AccountsWitnessedAfterSlot(
	slot uint64,
	txn types.Txn,
) ([]models.StakeCredentialRef, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	parts := make([]string, 0, len(accountWitnessTables)+2)
	args := make([]any, 0, len(accountWitnessTables)+2)
	for _, table := range accountWitnessTables {
		parts = append(parts,
			"SELECT credential_tag, staking_key FROM "+table+
				" WHERE added_slot > ?")
		args = append(args, slot)
	}
	parts = append(parts, `
SELECT credential_tag, staking_key FROM account_withdrawal_witness
WHERE added_slot > ?`)
	args = append(args, slot)
	parts = append(parts, `
SELECT credential_tag, staking_key FROM account_reward_delta
WHERE withdrawal = TRUE AND added_slot > ?`)
	args = append(args, slot)
	rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key
FROM (`+strings.Join(parts, " UNION ALL ")+`) witnesses
GROUP BY credential_tag, staking_key`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.StakeCredentialRef{}
	for rows.Next() {
		var ref models.StakeCredentialRef
		if err := rows.Scan(&ref.Tag, &ref.Key); err != nil {
			return nil, err
		}
		ret = append(ret, ref)
	}
	return ret, rows.Err()
}

func (s *Store) GetAccountsActiveAtSlot(
	refs []models.StakeCredentialRef,
	slot uint64,
	txn types.Txn,
) (map[string]struct{}, error) {
	ret := make(map[string]struct{}, len(refs))
	if len(refs) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	requested := make(map[string]models.StakeCredentialRef, len(refs))
	for _, ref := range refs {
		requested[ref.MapKey()] = ref
	}
	registrations := make(map[string]accountCertificateSlot, len(refs))
	deregistrations := make(
		map[string]accountCertificateSlot,
		len(refs),
	)
	if err := mergeAccountCertificateSlotsForRefs(
		ctx,
		db,
		accountRegistrationStateTables,
		refs,
		slot,
		requested,
		registrations,
		false,
	); err != nil {
		return nil, err
	}
	if err := mergeAccountCertificateSlotsForRefs(
		ctx,
		db,
		accountDeregistrationStateTables,
		refs,
		slot,
		requested,
		deregistrations,
		false,
	); err != nil {
		return nil, err
	}
	if err := dropRolledBackCertificates(
		ctx, db, slot, requested, registrations, deregistrations,
	); err != nil {
		return nil, err
	}
	registrationWins, err := sameSlotRegistrationWins(
		ctx, db, registrations, deregistrations,
	)
	if err != nil {
		return nil, err
	}
	fallback := make([]models.StakeCredentialRef, 0)
	for _, ref := range refs {
		key := ref.MapKey()
		registration, hasRegistration := registrations[key]
		if !hasRegistration {
			fallback = append(fallback, ref)
			continue
		}
		deregistration, hasDeregistration := deregistrations[key]
		switch {
		case !hasDeregistration, registration.slot > deregistration.slot:
			ret[key] = struct{}{}
		case registration.slot == deregistration.slot:
			if registrationWins[key] {
				ret[key] = struct{}{}
			}
		}
	}
	if len(fallback) == 0 {
		return ret, nil
	}
	everDeregistered := make(map[string]struct{}, len(fallback))
	fallbackStates := make(map[string]struct {
		createdSlot uint64
		active      bool
	}, len(fallback))
	for start := 0; start < len(fallback); start += 200 {
		end := min(start+200, len(fallback))
		predicate, args := credentialPredicate(fallback[start:end])
		rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key, created_slot, active
FROM account WHERE `+predicate,
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tag uint8
			var key []byte
			var state struct {
				createdSlot uint64
				active      bool
			}
			if err := rows.Scan(
				&tag,
				&key,
				&state.createdSlot,
				&state.active,
			); err != nil {
				rows.Close()
				return nil, err
			}
			fallbackStates[models.NewStakeCredentialRef(tag, key).MapKey()] = state
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		for _, table := range accountDeregistrationStateTables {
			rows, err := db.QueryContext(ctx, `
SELECT credential_tag, staking_key FROM `+table+`
WHERE `+predicate+`
GROUP BY credential_tag, staking_key`,
				args...,
			)
			if err != nil {
				return nil, err
			}
			for rows.Next() {
				var tag uint8
				var key []byte
				if err := rows.Scan(&tag, &key); err != nil {
					rows.Close()
					return nil, err
				}
				everDeregistered[models.NewStakeCredentialRef(tag, key).MapKey()] = struct{}{}
			}
			if err := rows.Close(); err != nil {
				return nil, err
			}
			if err := rows.Err(); err != nil {
				return nil, err
			}
		}
	}
	for _, ref := range fallback {
		key := ref.MapKey()
		state, exists := fallbackStates[key]
		if !exists || state.createdSlot > slot {
			continue
		}
		if _, hasDeregistration := deregistrations[key]; hasDeregistration {
			continue
		}
		if _, wasDeregistered := everDeregistered[key]; !state.active &&
			!wasDeregistered {
			continue
		}
		ret[key] = struct{}{}
	}
	return ret, nil
}

func accountDelegationHistoryQuery(
	credentialTag uint8,
	stakingKey []byte,
) (string, []any) {
	parts := make([]string, 0, len(accountDelegationHistorySources))
	args := make([]any, 0, len(accountDelegationHistorySources)*3)
	for _, source := range accountDelegationHistorySources {
		parts = append(parts, fmt.Sprintf(`
SELECT %[1]s.added_slot AS added_slot,
       tx.block_index AS block_index,
       certs.cert_index AS cert_index,
       txh.hash AS tx_hash,
       %[1]s.pool_key_hash AS pool_key_hash,
       tx.slot AS tx_slot,
       %[2]s AS block_hash
FROM %[1]s
JOIN certs ON certs.id = %[1]s.certificate_id AND certs.cert_type = ?
JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE %[1]s.credential_tag = ? AND %[1]s.staking_key = ?`,
			source.table,
			appliedBlockHashSQL("tx"),
		))
		args = append(args, source.certType, credentialTag, stakingKey)
	}
	return strings.Join(parts, " UNION ALL "), args
}

func accountRegistrationHistoryQuery(
	credentialTag uint8,
	stakingKey []byte,
) (string, []any) {
	parts := make([]string, 0, len(accountRegistrationHistorySources))
	args := make([]any, 0, len(accountRegistrationHistorySources)*4)
	for _, source := range accountRegistrationHistorySources {
		// A source with no deposit column selects the text literal '0':
		// that certificate type carries no deposit field at all. A source
		// with a column selects it raw, without COALESCE, so a NULL
		// survives to the caller as an unknown deposit rather than being
		// erased into zero.
		//
		// The literal is quoted because the deposit columns are TEXT
		// decimal strings in every dialect (the schema translation rewrites
		// integer and blob but leaves text alone). A bare 0 makes Postgres
		// reject the whole union with "UNION types integer and text cannot
		// be matched", and the COALESCE this replaced failed the same way
		// with "COALESCE types text and integer cannot be matched".
		deposit := "'0'"
		if source.depositColumn != "" {
			deposit = source.table + "." + source.depositColumn
		}
		parts = append(parts, fmt.Sprintf(`
SELECT %[1]s.added_slot AS added_slot,
       tx.block_index AS block_index,
       certs.cert_index AS cert_index,
       txh.hash AS tx_hash,
       ? AS action,
       %[2]s AS deposit,
       tx.slot AS tx_slot,
       %[3]s AS block_hash,
       COALESCE((SELECT lc.slot FROM leios_transaction_context lc WHERE lc.transaction_id = tx.tx_id), %[1]s.added_slot) AS effective_slot
FROM %[1]s
JOIN certs ON certs.id = %[1]s.certificate_id AND certs.cert_type = ?
JOIN applied_transaction tx ON tx.tx_id = certs.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE %[1]s.credential_tag = ? AND %[1]s.staking_key = ?`,
			source.table,
			deposit,
			appliedBlockHashSQL("tx"),
		))
		args = append(
			args,
			source.action,
			source.certType,
			credentialTag,
			stakingKey,
		)
	}
	return strings.Join(parts, " UNION ALL "), args
}

// unboundedLimit is the LIMIT operand used when a positive offset has no
// limit. MySQL requires a LIMIT before OFFSET and rejects SQLite's -1, while
// PostgreSQL and SQLite also accept the largest signed 64-bit value.
const unboundedLimit = "9223372036854775807"

func addLimitOffset(
	query string,
	args []any,
	limit int,
	offset int,
) (string, []any) {
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	} else if offset > 0 {
		query += " LIMIT " + unboundedLimit
	}
	if offset > 0 {
		query += " OFFSET ?"
		args = append(args, offset)
	}
	return query, args
}

// accountWitnessSlotsSQL selects the latest slot in table for keys of one
// credential tag, binding the tag as accountCertificateSlotsSQL does.
func accountWitnessSlotsSQL(
	table string,
	withdrawalsOnly bool,
	keys int,
) string {
	withdrawal := ""
	if withdrawalsOnly {
		withdrawal = "withdrawal = TRUE AND "
	}
	return `
SELECT credential_tag, staking_key, MAX(added_slot)
FROM ` + table + `
WHERE ` + withdrawal + `credential_tag = ?
  AND staking_key IN (` + bindPlaceholders(keys) + `)
  AND added_slot <= ?
GROUP BY credential_tag, staking_key`
}

func mergeWitnessSlots(
	ctx context.Context,
	db queryer,
	table string,
	withdrawalsOnly bool,
	tag uint8,
	keys [][]byte,
	maxSlot uint64,
	requested map[string]struct{},
	ret map[string]uint64,
) error {
	args := make([]any, 0, len(keys)+2)
	args = append(args, tag)
	for _, key := range keys {
		args = append(args, key)
	}
	args = append(args, maxSlot)
	rows, err := db.QueryContext(
		ctx,
		accountWitnessSlotsSQL(table, withdrawalsOnly, len(keys)),
		args...,
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var tag uint8
		var key []byte
		var last uint64
		if err := rows.Scan(&tag, &key, &last); err != nil {
			return err
		}
		mapKey := models.NewStakeCredentialRef(tag, key).MapKey()
		if _, ok := requested[mapKey]; !ok {
			continue
		}
		if current, ok := ret[mapKey]; !ok || last > current {
			ret[mapKey] = last
		}
	}
	return rows.Err()
}

// accountCertificateSlotsSQL selects the slot and certificate of each
// certificate in table for keys of one credential tag. The tag must be
// bound: every certificate table is indexed on (credential_tag,
// staking_key), and with staking_key alone SQLite can reach that index only
// by skip-scanning the tag, which costs tens of times more per key on a
// large table and dominated the reward prefilter at each epoch boundary.
// A row with no certificate ID, such as the slot-zero registration genesis
// writes with ID zero, names no certificate and is skipped, so such a
// credential's state comes from its account row. With requireCert the read
// also skips rows whose certs row is gone; see dropRolledBackCertificates.
func accountCertificateSlotsSQL(table string, keys int, requireCert bool) string {
	query := `
SELECT credential_tag, staking_key, added_slot, certificate_id
FROM ` + table + ` source
WHERE credential_tag = ?
  AND staking_key IN (` + bindPlaceholders(keys) + `)
  AND added_slot <= ?
  AND certificate_id > 0`
	if requireCert {
		query += `
  AND EXISTS (SELECT 1 FROM certs c WHERE c.id = source.certificate_id)`
	}
	return query
}

// mergeAccountCertificateSlots keeps, for each requested credential, the
// newest slot of its certificates in table and the certificates in that
// slot. It reads no certificate position: joining certs and
// applied_transaction for every row cost two random lookups into tables far
// larger than the certificate tables, for an order only a same-slot pair
// needs.
func mergeAccountCertificateSlots(
	ctx context.Context,
	db queryer,
	table string,
	tag uint8,
	keys [][]byte,
	slot uint64,
	requested map[string]models.StakeCredentialRef,
	slots map[string]accountCertificateSlot,
	requireCert bool,
) error {
	args := make([]any, 0, len(keys)+2)
	args = append(args, tag)
	for _, key := range keys {
		args = append(args, key)
	}
	args = append(args, slot)
	rows, err := db.QueryContext(
		ctx,
		accountCertificateSlotsSQL(table, len(keys), requireCert),
		args...,
	)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var tag uint8
		var key []byte
		var addedSlot uint64
		var certificateID int64
		if err := rows.Scan(&tag, &key, &addedSlot, &certificateID); err != nil {
			return err
		}
		mapKey := models.NewStakeCredentialRef(tag, key).MapKey()
		if _, ok := requested[mapKey]; !ok {
			continue
		}
		current, ok := slots[mapKey]
		switch {
		case !ok || addedSlot > current.slot:
			slots[mapKey] = accountCertificateSlot{
				slot:           addedSlot,
				certificateIDs: []int64{certificateID},
			}
		case addedSlot == current.slot:
			current.certificateIDs = append(
				current.certificateIDs, certificateID,
			)
			slots[mapKey] = current
		}
	}
	return rows.Err()
}

// mergeAccountCertificateSlotsForRefs runs mergeAccountCertificateSlots
// over tables for refs, in batches of keys sharing a credential tag.
func mergeAccountCertificateSlotsForRefs(
	ctx context.Context,
	db queryer,
	tables []string,
	refs []models.StakeCredentialRef,
	slot uint64,
	requested map[string]models.StakeCredentialRef,
	slots map[string]accountCertificateSlot,
	requireCert bool,
) error {
	tags, keysByTag := credentialKeysByTag(refs)
	for _, tag := range tags {
		keys := keysByTag[tag]
		for start := 0; start < len(keys); start += 400 {
			chunk := keys[start:min(start+400, len(keys))]
			for _, table := range tables {
				if err := mergeAccountCertificateSlots(
					ctx,
					db,
					table,
					tag,
					chunk,
					slot,
					requested,
					slots,
					requireCert,
				); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// dropRolledBackCertificates removes from registrations and deregistrations
// the certificates whose certs row is gone. Rolling back transactions
// deletes their certs rows but not the certificate table rows that name
// them, and the slot reads do not join certs. Only the certificates in each
// credential's newest slot are checked, in one batched read; a credential
// left with none there is read again requiring the certs row, which finds
// its newest surviving slot.
func dropRolledBackCertificates(
	ctx context.Context,
	db queryer,
	slot uint64,
	requested map[string]models.StakeCredentialRef,
	registrations map[string]accountCertificateSlot,
	deregistrations map[string]accountCertificateSlot,
) error {
	var ids []int64
	for _, slots := range []map[string]accountCertificateSlot{
		registrations, deregistrations,
	} {
		for _, entry := range slots {
			ids = append(ids, entry.certificateIDs...)
		}
	}
	existing := make(map[int64]struct{}, len(ids))
	for start := 0; start < len(ids); start += 400 {
		chunk := ids[start:min(start+400, len(ids))]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := db.QueryContext(ctx, `
SELECT id FROM certs WHERE id IN (`+bindPlaceholders(len(chunk))+`)`,
			args...,
		)
		if err != nil {
			return err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			existing[id] = struct{}{}
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	for _, direction := range []struct {
		tables []string
		slots  map[string]accountCertificateSlot
	}{
		{accountRegistrationStateTables, registrations},
		{accountDeregistrationStateTables, deregistrations},
	} {
		var stale []models.StakeCredentialRef
		for key, entry := range direction.slots {
			kept := entry.certificateIDs[:0]
			for _, id := range entry.certificateIDs {
				if _, ok := existing[id]; ok {
					kept = append(kept, id)
				}
			}
			if len(kept) == 0 {
				delete(direction.slots, key)
				stale = append(stale, requested[key])
				continue
			}
			entry.certificateIDs = kept
			direction.slots[key] = entry
		}
		if len(stale) == 0 {
			continue
		}
		if err := mergeAccountCertificateSlotsForRefs(
			ctx,
			db,
			direction.tables,
			stale,
			slot,
			requested,
			direction.slots,
			true,
		); err != nil {
			return err
		}
	}
	return nil
}

// credentialKeysByTag returns refs' keys grouped by credential tag, each key
// once per tag, and the tags in ascending order. A batched lookup binds the
// tag with its keys so it seeks the (credential_tag, staking_key) indexes
// instead of skip-scanning them.
func credentialKeysByTag(
	refs []models.StakeCredentialRef,
) ([]uint8, map[uint8][][]byte) {
	keysByTag := make(map[uint8][][]byte)
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		mapKey := ref.MapKey()
		if _, ok := seen[mapKey]; ok {
			continue
		}
		seen[mapKey] = struct{}{}
		keysByTag[ref.Tag] = append(keysByTag[ref.Tag], ref.Key)
	}
	tags := slices.Sorted(maps.Keys(keysByTag))
	return tags, keysByTag
}

// sameSlotRegistrationWins reports, for each credential whose newest
// registration and deregistration share a slot, whether the registration
// comes later in block order.
func sameSlotRegistrationWins(
	ctx context.Context,
	db queryer,
	registrations map[string]accountCertificateSlot,
	deregistrations map[string]accountCertificateSlot,
) (map[string]bool, error) {
	var ids []int64
	for key, registration := range registrations {
		deregistration, ok := deregistrations[key]
		if !ok || deregistration.slot != registration.slot {
			continue
		}
		ids = append(ids, registration.certificateIDs...)
		ids = append(ids, deregistration.certificateIDs...)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	positions := make(map[int64]accountCertificatePosition, len(ids))
	for start := 0; start < len(ids); start += 400 {
		chunk := ids[start:min(start+400, len(ids))]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := db.QueryContext(ctx, `
SELECT c.id, COALESCE(tx.block_index, 0), COALESCE(c.cert_index, 0)
FROM certs c
LEFT JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
WHERE c.id IN (`+bindPlaceholders(len(chunk))+`)`,
			args...,
		)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			var position accountCertificatePosition
			if err := rows.Scan(
				&id, &position.blockIndex, &position.certIndex,
			); err != nil {
				rows.Close()
				return nil, err
			}
			positions[id] = position
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	newest := func(slot accountCertificateSlot) accountCertificatePosition {
		ret := accountCertificatePosition{slot: slot.slot}
		for _, id := range slot.certificateIDs {
			position := positions[id]
			position.slot = slot.slot
			if compareCertificatePosition(position, ret) > 0 {
				ret = position
			}
		}
		return ret
	}
	wins := make(map[string]bool)
	for key, registration := range registrations {
		deregistration, ok := deregistrations[key]
		if !ok || deregistration.slot != registration.slot {
			continue
		}
		wins[key] = compareCertificatePosition(
			newest(registration), newest(deregistration),
		) > 0
	}
	return wins, nil
}

func compareCertificatePosition(
	left accountCertificatePosition,
	right accountCertificatePosition,
) int {
	switch {
	case left.slot < right.slot:
		return -1
	case left.slot > right.slot:
		return 1
	case left.blockIndex < right.blockIndex:
		return -1
	case left.blockIndex > right.blockIndex:
		return 1
	case left.certIndex < right.certIndex:
		return -1
	case left.certIndex > right.certIndex:
		return 1
	default:
		return 0
	}
}

func credentialPredicate(refs []models.StakeCredentialRef) (string, []any) {
	parts := make([]string, len(refs))
	args := make([]any, 0, len(refs)*2)
	for i, ref := range refs {
		parts[i] = "(credential_tag = ? AND staking_key = ?)"
		args = append(args, ref.Tag, ref.Key)
	}
	return strings.Join(parts, " OR "), args
}
