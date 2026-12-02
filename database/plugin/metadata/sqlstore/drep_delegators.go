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
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
)

func addDrepDelegator(
	ctx context.Context,
	db queryer,
	drepTag uint8,
	drepCredential []byte,
	stakeTag uint8,
	stakeCredential []byte,
	slot uint64,
) error {
	addedSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `-- name: InsertDrepDelegatorIfActive :exec
INSERT INTO drep_delegator (
    drep_credential_tag, drep_credential, stake_credential_tag,
    stake_credential, added_slot
)
SELECT ?, ?, ?, ?, ?
WHERE EXISTS (
    SELECT 1 FROM drep
    WHERE credential_tag = ? AND credential = ? AND active = TRUE
)
AND NOT EXISTS (
    SELECT 1 FROM drep_delegator
    WHERE drep_credential_tag = ? AND drep_credential = ?
      AND stake_credential_tag = ? AND stake_credential = ?
      AND removed_slot IS NULL
)`,
		drepTag,
		drepCredential,
		stakeTag,
		stakeCredential,
		addedSlot,
		drepTag,
		drepCredential,
		drepTag,
		drepCredential,
		stakeTag,
		stakeCredential,
	)
	return err
}

func removeDrepDelegator(
	ctx context.Context,
	db queryer,
	drepTag uint8,
	drepCredential []byte,
	stakeTag uint8,
	stakeCredential []byte,
	slot uint64,
) error {
	removedSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `-- name: RemoveDrepDelegator :exec
UPDATE drep_delegator SET removed_slot = ?
WHERE drep_credential_tag = ? AND drep_credential = ?
  AND stake_credential_tag = ? AND stake_credential = ?
  AND removed_slot IS NULL`,
		removedSlot,
		drepTag,
		drepCredential,
		stakeTag,
		stakeCredential,
	)
	return err
}

func removeAllDrepDelegators(
	ctx context.Context,
	db queryer,
	drepTag uint8,
	drepCredential []byte,
	slot uint64,
	protocolMajor uint64,
) error {
	removedSlot, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	predicate := `EXISTS (
    SELECT 1 FROM drep_delegator
    WHERE drep_credential_tag = ? AND drep_credential = ?
      AND removed_slot IS NULL
      AND account.credential_tag = drep_delegator.stake_credential_tag
      AND account.staking_key = drep_delegator.stake_credential
)`
	if protocolMajor >= 10 {
		// PV10 makes the reverse set equal to current vote delegations. Read
		// that authoritative state so stale or missing replay index entries
		// cannot clear an unrelated delegate or miss a real one. PV9 retains
		// its historical reverse-membership semantics.
		// The unary plus on drep_type keeps SQLite off
		// idx_account_drep_type_active_staking_key; see the account index
		// notes in DATABASE.md.
		predicate = `account.active = TRUE AND +account.drep_type = ? AND account.drep = ?`
	}
	insert := `-- name: InsertAccountDrepClearForDrep :exec
INSERT INTO account_drep_clear (credential_tag, staking_key, added_slot)
SELECT account.credential_tag, account.staking_key, ? FROM account
WHERE ` + predicate
	if wrapped, ok := unwrapDialectQueryer(db); ok &&
		wrapped.dialect == "mysql" {
		insert = strings.Replace(insert, "INSERT INTO", "INSERT IGNORE INTO", 1)
	} else {
		insert += "\nON CONFLICT (credential_tag, staking_key, added_slot) DO NOTHING"
	}
	if _, err := db.ExecContext(ctx, insert,
		removedSlot, drepTag, drepCredential,
	); err != nil {
		return fmt.Errorf("record DRep delegator account clears: %w", err)
	}
	power := drepPowerFor(db)
	affected, err := power.accountRefsWhere(ctx, db, predicate, drepTag, drepCredential)
	if err != nil {
		return err
	}
	if err := power.trackDRepPower(ctx, db, affected, func(ctx context.Context) error {
		if _, err := db.ExecContext(ctx, `-- name: ClearAccountDrepDelegationsForDrep :exec
UPDATE account SET drep = NULL, drep_type = 0, added_slot = ?
WHERE `+predicate, removedSlot, drepTag, drepCredential); err != nil {
			return fmt.Errorf("clear DRep delegator accounts: %w", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `-- name: RemoveAllDrepDelegatorsForDrep :exec
UPDATE drep_delegator SET removed_slot = ?
WHERE drep_credential_tag = ? AND drep_credential = ?
  AND removed_slot IS NULL`, removedSlot, drepTag, drepCredential); err != nil {
		return fmt.Errorf("remove reverse DRep delegations: %w", err)
	}
	return nil
}

func insertImportedDrepDelegators(
	ctx context.Context,
	db queryer,
	drep *models.Drep,
) error {
	for _, delegator := range drep.Delegators {
		if err := addDrepDelegator(
			ctx,
			db,
			drep.CredentialTag,
			drep.Credential,
			delegator.Tag,
			delegator.Key,
			drep.AddedSlot,
		); err != nil {
			return fmt.Errorf("import DRep delegator: %w", err)
		}
	}
	return nil
}
