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

package migrations

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
)

// accountDRepDelegationPositionBatchSize is the number of account rows one
// backfill batch covers. Each batch commits with its cursor, so an
// interrupted run resumes after the last committed range.
const accountDRepDelegationPositionBatchSize = 10_000

// accountDRepDelegationPositionSQL reads the chain position of the newest
// certificate delegating a credential to a DRep type. It is a frozen copy of
// the lookup sqlstore makes, so a later change there cannot alter what this
// backfill wrote.
const accountDRepDelegationPositionSQL = `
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

// accountDRepDelegationPositionBackfill records, for each account on a
// predefined DRep, the position of the newest certificate delegating it
// there, in id ranges of account. The cursor is the last id covered. Accounts
// with no such certificate keep the column default, 0.
func accountDRepDelegationPositionBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse account drep delegation position cursor: %w", err,
			)
		}
		lastID = parsed
	}
	var upper sql.NullInt64
	if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(id) FROM (
    SELECT id FROM account WHERE id > ? ORDER BY id LIMIT ?
) AS page`), lastID, batch.Limit).Scan(&upper); err != nil {
		return BatchResult{}, fmt.Errorf(
			"read account drep delegation position range: %w", err,
		)
	}
	if !upper.Valid {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	accounts, err := predefinedDRepAccounts(ctx, batch, lastID, upper.Int64)
	if err != nil {
		return BatchResult{}, err
	}
	lookup := batch.Rebind(accountDRepDelegationPositionSQL)
	update := batch.Rebind(`
UPDATE account SET drep_delegation_slot = ?, drep_delegation_block_index = ?,
    drep_delegation_cert_index = ?
WHERE id = ?`)
	var written int64
	for _, row := range accounts {
		var slot, blockIndex, certIndex int64
		args := make([]any, 0, 12)
		for range 4 {
			args = append(args, row.tag, row.key, row.drepType)
		}
		err := batch.Tx.QueryRowContext(ctx, lookup, args...).Scan(
			&slot, &blockIndex, &certIndex,
		)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"read drep delegation position of account %d: %w", row.id, err,
			)
		}
		if _, err := batch.Tx.ExecContext(
			ctx, update, slot, blockIndex, certIndex, row.id,
		); err != nil {
			return BatchResult{}, fmt.Errorf(
				"write drep delegation position of account %d: %w", row.id, err,
			)
		}
		written++
	}
	return BatchResult{
		Cursor: strconv.FormatInt(upper.Int64, 10),
		Rows:   written,
	}, nil
}

type predefinedDRepAccount struct {
	id       int64
	tag      int64
	key      []byte
	drepType int64
}

// predefinedDRepAccounts reads the accounts on a predefined DRep whose id is
// in (lastID, upper].
func predefinedDRepAccounts(
	ctx context.Context,
	batch Batch,
	lastID, upper int64,
) ([]predefinedDRepAccount, error) {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT id, credential_tag, staking_key, drep_type FROM account
WHERE id > ? AND id <= ? AND drep_type IN (2, 3)`), lastID, upper)
	if err != nil {
		return nil, fmt.Errorf("read accounts on predefined dreps: %w", err)
	}
	defer rows.Close()
	var accounts []predefinedDRepAccount
	for rows.Next() {
		var row predefinedDRepAccount
		if err := rows.Scan(&row.id, &row.tag, &row.key, &row.drepType); err != nil {
			return nil, err
		}
		accounts = append(accounts, row)
	}
	return accounts, rows.Err()
}
