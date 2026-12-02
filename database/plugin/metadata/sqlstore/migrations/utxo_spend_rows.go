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
	"strings"
)

// utxoSpendRowsBatchSize is the number of utxo rows one backfill batch covers.
const utxoSpendRowsBatchSize = 50_000

// utxoSpendRowsSwapCursor marks that every utxo row is copied and the rebuilt
// table is next to replace utxo.
const utxoSpendRowsSwapCursor = "swap"

// utxoSpendRowsColumns are the utxo columns that survive the migration, in
// the order utxo_rebuild declares them. Spent state lives in utxo_spend.
const utxoSpendRowsColumns = "id, tx_id, output_idx, " +
	"collateral_return_for_tx_id, payment_key, staking_key, credential_tag, " +
	"datum_hash, amount, payment_script, added_slot, created_slot, " +
	"created_block_index, cbor_offset"

// utxoSpendRowsBackfill moves the spent state of utxo into utxo_spend, in
// utxo id ranges. The spend row for a positive deleted_slot keeps the slot
// and any recorded spender. A NULL deleted_slot keeps an unavailable row with
// no spend slot, while a zero deleted_slot has no spend row. The cursor is the
// last utxo id covered.
//
// SQLite cannot drop spent_at_tx_id, which a foreign key names, so each range
// is also copied into utxo_rebuild, and a final batch replaces utxo with it.
// PostgreSQL and MySQL drop the columns in the contract phase.
func utxoSpendRowsBackfill(dialect string) Backfill {
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		if batch.Cursor == utxoSpendRowsSwapCursor {
			return swapUtxoRebuild(ctx, batch)
		}
		lastID := int64(0)
		if batch.Cursor != "" {
			parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
			if err != nil {
				return BatchResult{}, fmt.Errorf(
					"parse utxo spend rows cursor: %w", err,
				)
			}
			lastID = parsed
		}
		var upper sql.NullInt64
		if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(id) FROM (
    SELECT id FROM utxo WHERE id > ? ORDER BY id LIMIT ?
) AS page`), lastID, batch.Limit).Scan(&upper); err != nil {
			return BatchResult{}, fmt.Errorf("read utxo id range: %w", err)
		}
		if !upper.Valid {
			if dialect == "sqlite" {
				return BatchResult{Cursor: utxoSpendRowsSwapCursor}, nil
			}
			return BatchResult{Cursor: batch.Cursor, Done: true}, nil
		}
		result, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
INSERT INTO utxo_spend (utxo_id, spender_tx_id, slot)
SELECT id, spent_at_tx_id, deleted_slot FROM utxo
WHERE id > ? AND id <= ? AND (deleted_slot > 0 OR deleted_slot IS NULL)
ORDER BY id`), lastID, upper.Int64)
		if err != nil {
			return BatchResult{}, fmt.Errorf("copy utxo spend rows: %w", err)
		}
		rows, _ := result.RowsAffected()
		if dialect == "sqlite" {
			if _, err := batch.Tx.ExecContext(ctx, `
INSERT INTO utxo_rebuild (`+utxoSpendRowsColumns+`)
SELECT `+utxoSpendRowsColumns+` FROM utxo
WHERE id > ? AND id <= ? ORDER BY id`, lastID, upper.Int64); err != nil {
				return BatchResult{}, fmt.Errorf("rebuild utxo rows: %w", err)
			}
		}
		return BatchResult{
			Cursor: strconv.FormatInt(upper.Int64, 10),
			Rows:   rows,
		}, nil
	}
}

// swapUtxoRebuild replaces utxo with utxo_rebuild on SQLite. The children of
// utxo name it by table name and keep resolving to the replacement, and the
// replacement continues the id sequence of the table it replaces.
func swapUtxoRebuild(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var oldCount, newCount int64
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT COUNT(*) FROM utxo",
	).Scan(&oldCount); err != nil {
		return BatchResult{}, fmt.Errorf("count utxo rows: %w", err)
	}
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT COUNT(*) FROM utxo_rebuild",
	).Scan(&newCount); err != nil {
		return BatchResult{}, fmt.Errorf("count rebuilt utxo rows: %w", err)
	}
	if oldCount != newCount {
		return BatchResult{}, fmt.Errorf(
			"utxo has %d rows but utxo_rebuild has %d", oldCount, newCount,
		)
	}
	for _, statement := range []string{
		"DELETE FROM sqlite_sequence WHERE name = 'utxo_rebuild'",
		"INSERT INTO sqlite_sequence (name, seq) " +
			"SELECT 'utxo_rebuild', seq FROM sqlite_sequence " +
			"WHERE name = 'utxo'",
		"DROP TABLE utxo",
		"ALTER TABLE utxo_rebuild RENAME TO utxo",
	} {
		if _, err := batch.Tx.ExecContext(ctx, statement); err != nil {
			return BatchResult{}, fmt.Errorf(
				"swap rebuilt utxo table: %s: %w",
				strings.Fields(statement)[0], err,
			)
		}
	}
	return BatchResult{Cursor: utxoSpendRowsSwapCursor, Done: true}, nil
}
