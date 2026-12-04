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
	"encoding/hex"
	"errors"
	"fmt"
)

// mintedAssetSummaryBatchPolicies is the number of distinct policies one
// backfill batch covers. A batch is a policy range, not an asset range, so
// every event of an asset, including those stored with a NULL name, lands in
// one batch and the summary key never collides.
const mintedAssetSummaryBatchPolicies = 500

// mintedAssetSummaryBackfill fills minted_asset from asset_mint_burn in
// policy_id ranges. The cursor is the hex of the last policy covered. An
// asset's row holds its smallest (slot, tx_index) event. A NULL name is the
// empty asset name, which the summary stores as an empty value. Events with
// no slot cannot be placed in the listing order and are skipped, as the
// writer always records a slot; a missing tx_index counts as 0.
func mintedAssetSummaryBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var last []byte
	if batch.Cursor != "" {
		decoded, err := hex.DecodeString(batch.Cursor)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse minted asset summary cursor: %w", err,
			)
		}
		last = decoded
	}
	// A nil cursor must still bind a non-NULL value that sorts before every
	// policy.
	if last == nil {
		last = []byte{}
	}
	var upper []byte
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT policy_id FROM (
    SELECT policy_id FROM asset_mint_burn
    WHERE policy_id > ? GROUP BY policy_id ORDER BY policy_id LIMIT ?
) AS page ORDER BY policy_id DESC LIMIT 1`), last, batch.Limit).Scan(&upper)
	if errors.Is(err, sql.ErrNoRows) {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read minted asset policy range: %w", err,
		)
	}
	result, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
INSERT INTO minted_asset (policy_id, name, first_slot, first_tx_index)
SELECT policy_id, name, slot, tx_index FROM (
    SELECT policy_id, name, slot, tx_index,
        ROW_NUMBER() OVER (
            PARTITION BY policy_id, name ORDER BY slot, tx_index
        ) AS rn
    FROM (
        SELECT policy_id, COALESCE(name, ?) AS name, slot,
            COALESCE(tx_index, 0) AS tx_index
        FROM asset_mint_burn
        WHERE policy_id > ? AND policy_id <= ? AND slot IS NOT NULL
    ) AS events
) AS ranked
WHERE rn = 1`), []byte{}, last, upper)
	if err != nil {
		return BatchResult{}, fmt.Errorf("copy minted assets: %w", err)
	}
	rows, _ := result.RowsAffected()
	return BatchResult{Cursor: hex.EncodeToString(upper), Rows: rows}, nil
}
