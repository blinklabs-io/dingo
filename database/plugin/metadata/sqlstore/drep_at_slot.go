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
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
)

func (s *Store) GetDrepsAtSlot(
	refs []models.StakeCredentialRef,
	slot uint64,
	txn types.Txn,
) ([]*models.Drep, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var candidates []*models.Drep
	if len(refs) == 0 {
		// Every row, inactive ones included: a DRep deregistered after slot
		// was active at it.
		rows, err := db.QueryContext(ctx, `
SELECT anchor_url, credential, anchor_hash, id, added_slot, credential_tag,
       last_activity_epoch, expiry_epoch, active
FROM drep`)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var row sqlitequery.Drep
			if err := rows.Scan(
				&row.AnchorUrl,
				&row.Credential,
				&row.AnchorHash,
				&row.ID,
				&row.AddedSlot,
				&row.CredentialTag,
				&row.LastActivityEpoch,
				&row.ExpiryEpoch,
				&row.Active,
			); err != nil {
				rows.Close()
				return nil, err
			}
			candidates = append(candidates, drepFromSQLite(row))
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	} else {
		for _, ref := range refs {
			drep, err := s.GetDrepByCredential(ref.Tag, ref.Key, true, txn)
			if err != nil {
				if errors.Is(err, models.ErrDrepNotFound) {
					continue
				}
				return nil, err
			}
			if drep != nil {
				candidates = append(candidates, drep)
			}
		}
	}
	// Activity renews expiry without touching drep.added_slot, so a row
	// last written at or before slot is exact there only when its expiry
	// history holds nothing later either.
	renewed := make(map[string]struct{})
	rows, err := db.QueryContext(ctx, `
SELECT DISTINCT credential_tag, credential
FROM drep_expiry_history WHERE added_slot > ?`,
		slotValue,
	)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var tag uint8
		var credential []byte
		if err := rows.Scan(&tag, &credential); err != nil {
			rows.Close()
			return nil, err
		}
		renewed[models.NewStakeCredentialRef(tag, credential).MapKey()] = struct{}{}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	ret := make([]*models.Drep, 0, len(candidates))
	for _, drep := range candidates {
		key := models.NewStakeCredentialRef(
			drep.CredentialTag,
			drep.Credential,
		).MapKey()
		if _, ok := renewed[key]; !ok && drep.AddedSlot <= slot {
			if drep.Active {
				ret = append(ret, drep)
			}
			continue
		}
		state, found, err := deriveDrepStateAtSlot(
			ctx,
			db,
			drep.CredentialTag,
			drep.Credential,
			slot,
		)
		if err != nil {
			return nil, err
		}
		if !found || !state.active {
			continue
		}
		atSlot := *drep
		atSlot.Active = true
		atSlot.AnchorURL = state.anchorURL
		atSlot.AnchorHash = state.anchorHash
		atSlot.AddedSlot = state.latestSlot
		// The same rule RestoreDrepStateAtSlot applies when the expiry
		// history has nothing at or before slot.
		if !state.keepsCurrentExpiry(drep.AddedSlot, slot) {
			atSlot.LastActivityEpoch = state.lastActivity
			atSlot.ExpiryEpoch = state.expiry
		}
		ret = append(ret, &atSlot)
	}
	return ret, nil
}

func (s *Store) GetDrepRegistrationDepositsAtSlot(
	refs []models.StakeCredentialRef,
	slot uint64,
	txn types.Txn,
) (map[string]uint64, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// The latest registration at or before slot, per DRep: registration_drep
	// is unique on (credential_tag, drep_credential, added_slot).
	query := `
SELECT r.credential_tag, r.drep_credential, r.deposit_amount
FROM registration_drep r
WHERE r.added_slot = (
    SELECT MAX(r2.added_slot) FROM registration_drep r2
    WHERE r2.credential_tag = r.credential_tag
      AND r2.drep_credential = r.drep_credential
      AND r2.added_slot <= ?
)`
	argSets := [][]any{{slotValue}}
	if len(refs) > 0 {
		query += " AND r.credential_tag = ? AND r.drep_credential = ?"
		argSets = argSets[:0]
		for _, ref := range refs {
			argSets = append(argSets, []any{slotValue, ref.Tag, ref.Key})
		}
	}
	ret := make(map[string]uint64)
	for _, args := range argSets {
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tag uint8
			var credential []byte
			var raw sql.NullString
			if err := rows.Scan(&tag, &credential, &raw); err != nil {
				rows.Close()
				return nil, err
			}
			if !raw.Valid {
				continue
			}
			deposit, err := parseUint64("drep registration deposit", raw.String)
			if err != nil {
				rows.Close()
				return nil, err
			}
			ret[models.DrepDepositKey(tag, credential)] = deposit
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

// drepDelegatorsLiveSQL selects the live account rows GetDRepDelegatorsAtSlot
// reads, restricted to one DRep credential when named is set.
func drepDelegatorsLiveSQL(named bool) string {
	query := `
SELECT credential_tag, staking_key, drep_type, drep
FROM account
WHERE active = TRUE AND drep IS NOT NULL AND drep_type <= 1
  AND added_slot <= ?`
	if named {
		// The unary plus on drep_type keeps SQLite off
		// idx_account_drep_type_active_staking_key; see the account index
		// notes in DATABASE.md.
		query += " AND +drep_type = ? AND drep = ?"
	}
	return query
}

func (s *Store) GetDRepDelegatorsAtSlot(
	dreps []models.StakeCredentialRef,
	slot uint64,
	txn types.Txn,
) (map[string][]models.StakeCredentialRef, error) {
	slotValue, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	wanted := make(map[string]struct{}, len(dreps))
	unique := make([]models.StakeCredentialRef, 0, len(dreps))
	for _, drep := range dreps {
		if _, dup := wanted[drep.MapKey()]; dup {
			continue
		}
		wanted[drep.MapKey()] = struct{}{}
		unique = append(unique, drep)
	}
	dreps = unique
	ret := make(map[string][]models.StakeCredentialRef)
	add := func(tag uint8, key []byte, drepType uint64, drep []byte) {
		if len(drep) == 0 || drepType > models.DrepTypeScriptHash {
			return
		}
		drepKey := models.NewStakeCredentialRef(uint8(drepType), drep).MapKey()
		if len(wanted) > 0 {
			if _, ok := wanted[drepKey]; !ok {
				return
			}
		}
		ret[drepKey] = append(ret[drepKey], models.NewStakeCredentialRef(tag, key))
	}
	// Rows written at or before slot hold their state there (see
	// GetAccountsByCredentialAtSlot).
	liveQuery := drepDelegatorsLiveSQL(len(dreps) > 0)
	liveArgs := [][]any{{slotValue}}
	if len(dreps) > 0 {
		liveArgs = liveArgs[:0]
		for _, drep := range dreps {
			liveArgs = append(liveArgs, []any{slotValue, drep.Tag, drep.Key})
		}
	}
	for _, args := range liveArgs {
		rows, err := db.QueryContext(ctx, liveQuery, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var tag uint8
			var key, drep []byte
			var drepType uint64
			if err := rows.Scan(&tag, &key, &drepType, &drep); err != nil {
				rows.Close()
				return nil, err
			}
			add(tag, key, drepType, drep)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	// An account written after slot is derived. For named DReps only the
	// accounts that could delegate to one of them at slot are: those whose
	// live row, import baseline or a vote delegation at or before slot names
	// it, the only sources the derivation takes a DRep from.
	changedQuery := `
SELECT credential_tag, staking_key, created_slot, drep_type, drep
FROM account WHERE added_slot > ?`
	changedArgs := [][]any{{slotValue}}
	if len(dreps) > 0 {
		var filter strings.Builder
		filter.WriteString(`
  AND (
      (drep_type = ? AND drep = ?)
      OR EXISTS (
          SELECT 1 FROM account_import_baseline b
          WHERE b.credential_tag = account.credential_tag
            AND b.staking_key = account.staking_key
            AND b.drep_type = ? AND b.drep = ?
      )`)
		for _, table := range accountVoteDelegationTables {
			filter.WriteString(`
      OR EXISTS (
          SELECT 1 FROM ` + table + ` e
          WHERE e.credential_tag = account.credential_tag
            AND e.staking_key = account.staking_key
            AND e.added_slot <= ? AND e.drep_type = ? AND e.drep = ?
      )`)
		}
		filter.WriteString(`
  )`)
		changedQuery += filter.String()
		changedArgs = changedArgs[:0]
		for _, drep := range dreps {
			args := []any{slotValue, drep.Tag, drep.Key, drep.Tag, drep.Key}
			for range accountVoteDelegationTables {
				args = append(args, slotValue, drep.Tag, drep.Key)
			}
			changedArgs = append(changedArgs, args)
		}
	}
	type changedAccount struct {
		tag         uint8
		key         []byte
		createdSlot uint64
		drepType    uint64
		drep        []byte
	}
	var changed []changedAccount
	seen := make(map[string]struct{})
	for _, args := range changedArgs {
		rows, err := db.QueryContext(ctx, changedQuery, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var account changedAccount
			var drepType sql.NullInt64
			if err := rows.Scan(
				&account.tag,
				&account.key,
				&account.createdSlot,
				&drepType,
				&account.drep,
			); err != nil {
				rows.Close()
				return nil, err
			}
			if drepType.Int64 < 0 {
				rows.Close()
				return nil, fmt.Errorf(
					"account drep_type %d is negative",
					drepType.Int64,
				)
			}
			account.drepType = uint64(drepType.Int64)
			key := models.NewStakeCredentialRef(account.tag, account.key).MapKey()
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			changed = append(changed, account)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	for _, account := range changed {
		state, err := deriveAccountStateAtSlot(
			ctx,
			db,
			account.tag,
			account.key,
			account.createdSlot,
			slot,
		)
		if err != nil {
			return nil, err
		}
		if state.absent || !state.active {
			continue
		}
		drepType, drep := account.drepType, account.drep
		if state.setDrep {
			drepType, drep = state.drepType, state.drep
		}
		add(account.tag, account.key, drepType, drep)
	}
	// The ledger's Credential Ord puts script hashes (tag 1) before key
	// hashes (tag 0), then orders by hash.
	for key := range ret {
		slices.SortFunc(ret[key], func(a, b models.StakeCredentialRef) int {
			if a.Tag != b.Tag {
				return int(b.Tag) - int(a.Tag)
			}
			return bytes.Compare(a.Key, b.Key)
		})
	}
	return ret, nil
}
