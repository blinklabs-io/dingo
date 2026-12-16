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

	"github.com/blinklabs-io/dingo/database/models"
)

// An account on a predefined DRep stores the chain position of the newest
// certificate delegating it to that DRep type in drep_delegation_slot,
// drep_delegation_block_index and drep_delegation_cert_index; the delegator
// page of a predefined DRep is ordered by them. The columns are read only
// while drep_type is predefined, so a write that moves an account off a
// predefined DRep may leave them stale, and every write that puts one on a
// predefined DRep sets them.

const setDRepDelegationPositionSQL = `-- name: SetDRepDelegationPosition :exec
UPDATE account SET drep_delegation_slot = ?, drep_delegation_block_index = ?,
    drep_delegation_cert_index = ?
WHERE credential_tag = ? AND staking_key = ?`

// drepDelegationPositionSQL reads the position of the newest certificate
// delegating a credential to a DRep type. A certificate whose certs or
// applied_transaction row is missing counts block and certificate index 0.
const drepDelegationPositionSQL = `
SELECT d.added_slot, COALESCE(t.block_index, 0), COALESCE(c.cert_index, 0)
FROM (
    SELECT added_slot, certificate_id FROM vote_delegation
    WHERE credential_tag = ? AND staking_key = ? AND drep_type = ?
    UNION ALL
    SELECT added_slot, certificate_id FROM stake_vote_delegation
    WHERE credential_tag = ? AND staking_key = ? AND drep_type = ?
    UNION ALL
    SELECT added_slot, certificate_id FROM vote_registration_delegation
    WHERE credential_tag = ? AND staking_key = ? AND drep_type = ?
    UNION ALL
    SELECT added_slot, certificate_id FROM stake_vote_registration_delegation
    WHERE credential_tag = ? AND staking_key = ? AND drep_type = ?
) d
LEFT JOIN certs c ON c.id = d.certificate_id
LEFT JOIN applied_transaction t ON t.tx_id = c.transaction_id
ORDER BY 1 DESC, 2 DESC, 3 DESC
LIMIT 1`

func isPredefinedDRepType(drepType uint64) bool {
	return drepType == models.DrepTypeAlwaysAbstain ||
		drepType == models.DrepTypeAlwaysNoConfidence
}

// setDRepDelegationPosition records position as the newest delegation of the
// account to its current DRep.
func (s *Store) setDRepDelegationPosition(
	ctx context.Context,
	db queryer,
	tag uint8,
	key []byte,
	position accountCertificatePosition,
) error {
	slot, err := checkedInt64(position.slot)
	if err != nil {
		return err
	}
	blockIndex, err := checkedInt64(position.blockIndex)
	if err != nil {
		return err
	}
	certIndex, err := checkedInt64(position.certIndex)
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(
		ctx, s.dialect.Rebind(setDRepDelegationPositionSQL),
		slot, blockIndex, certIndex, tag, key,
	); err != nil {
		return fmt.Errorf("set drep delegation position: %w", err)
	}
	return nil
}

// refreshDRepDelegationPositions recomputes the stored delegation position of
// each account in refs that is on a predefined DRep, from the delegation
// certificates the database holds. Writes that set drep_type without applying
// a certificate in chain order (genesis, snapshot import, rollback) call it.
func (s *Store) refreshDRepDelegationPositions(
	ctx context.Context,
	db queryer,
	refs []models.StakeCredentialRef,
) error {
	for _, ref := range refs {
		var drepType uint64
		err := db.QueryRowContext(ctx, s.dialect.Rebind(`
SELECT drep_type FROM account WHERE credential_tag = ? AND staking_key = ?`),
			ref.Tag, ref.Key,
		).Scan(&drepType)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read account drep type: %w", err)
		}
		if !isPredefinedDRepType(drepType) {
			continue
		}
		args := make([]any, 0, 12)
		for range 4 {
			args = append(args, ref.Tag, ref.Key, drepType)
		}
		var position accountCertificatePosition
		err = db.QueryRowContext(
			ctx, s.dialect.Rebind(drepDelegationPositionSQL), args...,
		).Scan(
			&position.slot, &position.blockIndex, &position.certIndex,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("read drep delegation position: %w", err)
		}
		if err := s.setDRepDelegationPosition(
			ctx, db, ref.Tag, ref.Key, position,
		); err != nil {
			return err
		}
	}
	return nil
}
