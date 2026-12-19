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
	"fmt"
	"strconv"
)

// assetHoldingDeletedSlotBatchSize is the number of asset_holding rows one
// backfill batch covers. Each batch commits with its cursor, so an
// interrupted run resumes after the last committed range.
const assetHoldingDeletedSlotBatchSize = 50_000

// assetHoldingDeletedSlotCorrelatedUpdate is the portable form: an EXISTS
// predicate selects holdings of outputs that are not live and a scalar
// subquery reads the same output again for the new value.
const assetHoldingDeletedSlotCorrelatedUpdate = `
UPDATE asset_holding SET deleted_slot = (
    SELECT u.deleted_slot FROM utxo u WHERE u.id = asset_holding.utxo_id
)
WHERE utxo_id > ? AND utxo_id <= ?
  AND EXISTS (
      SELECT 1 FROM utxo u
      WHERE u.id = asset_holding.utxo_id
        AND (u.deleted_slot <> 0 OR u.deleted_slot IS NULL)
  )`

// assetHoldingDeletedSlotJoinUpdate does the same in SQLite with one read of
// the output for each holding: UPDATE ... FROM joins the holding to its output
// once and supplies both the filter and the value.
const assetHoldingDeletedSlotJoinUpdate = `
UPDATE asset_holding SET deleted_slot = u.deleted_slot
FROM utxo u
WHERE u.id = asset_holding.utxo_id
  AND asset_holding.utxo_id > ? AND asset_holding.utxo_id <= ?
  AND (u.deleted_slot <> 0 OR u.deleted_slot IS NULL)`

// assetHoldingDeletedSlotBackfill copies each output's deleted_slot onto its
// holdings, in utxo_id ranges of asset_holding. The cursor is the last
// utxo_id covered. The column was added with the live value, 0, so only the
// holdings of outputs that are not live are rewritten; a NULL deleted_slot is
// copied as NULL, which no liveness test matches either.
func assetHoldingDeletedSlotBackfill(dialect string) Backfill {
	update := assetHoldingDeletedSlotCorrelatedUpdate
	if dialect == "sqlite" {
		update = assetHoldingDeletedSlotJoinUpdate
	}
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		return runAssetHoldingDeletedSlotBatch(ctx, batch, update)
	}
}

func runAssetHoldingDeletedSlotBatch(
	ctx context.Context,
	batch Batch,
	update string,
) (BatchResult, error) {
	lastID := int64(0)
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse asset holding deleted slot cursor: %w", err,
			)
		}
		lastID = parsed
	}
	var upper sql.NullInt64
	if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(utxo_id) FROM (
    SELECT utxo_id FROM asset_holding
    WHERE utxo_id > ? ORDER BY utxo_id LIMIT ?
) AS page`), lastID, batch.Limit).Scan(&upper); err != nil {
		return BatchResult{}, fmt.Errorf(
			"read asset holding deleted slot range: %w", err,
		)
	}
	if !upper.Valid {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	result, err := batch.Tx.ExecContext(ctx, batch.Rebind(update), lastID, upper.Int64)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"copy asset holding deleted slot: %w", err,
		)
	}
	rows, _ := result.RowsAffected()
	return BatchResult{
		Cursor: strconv.FormatInt(upper.Int64, 10),
		Rows:   rows,
	}, nil
}
