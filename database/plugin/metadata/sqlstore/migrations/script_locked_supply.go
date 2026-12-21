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
	"math"
	"strconv"
)

// scriptLockedSupplyBackfill seeds script_locked_supply with the sum of the
// live script-locked outputs: the amount of every output whose payment
// credential is a script and that has no utxo_spend row. It runs before the
// contract statement drops the index that serves the scan. The row is written
// even when the total is zero: a rollback below its slot restores outputs that
// were spent before the migration, and it rebuilds the total by scan only if
// it deletes a row, so without the row it would read them as zero.
//
// The row sits at the newest slot the store's tip and utxo rows record: a
// rollback below that slot drops the seed and rebuilds by scan, whereas a seed
// stamped below a later change would survive a rollback to a slot it counts.
func scriptLockedSupplyBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var total uint64
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(
		"SELECT amount FROM utxo WHERE payment_script = TRUE "+
			"AND NOT EXISTS (SELECT 1 FROM utxo_spend s "+
			"WHERE s.utxo_id = utxo.id)",
	))
	if err != nil {
		return BatchResult{}, fmt.Errorf("scan script-locked supply: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var raw sql.NullString
		if err := rows.Scan(&raw); err != nil {
			return BatchResult{}, err
		}
		if !raw.Valid || raw.String == "" {
			continue
		}
		amount, err := strconv.ParseUint(raw.String, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse utxo amount %q: %w", raw.String, err,
			)
		}
		if amount > math.MaxInt64-total {
			return BatchResult{}, errors.New(
				"script-locked supply exceeds int64",
			)
		}
		total += amount
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, err
	}
	if err := rows.Close(); err != nil {
		return BatchResult{}, err
	}
	// Replace rather than upsert: MySQL has no ON CONFLICT, and a resumed
	// run must not duplicate the seed row.
	if _, err := batch.Tx.ExecContext(
		ctx, "DELETE FROM script_locked_supply",
	); err != nil {
		return BatchResult{}, fmt.Errorf("clear script-locked supply: %w", err)
	}
	var added, spent, tip sql.NullInt64
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT MAX(added_slot) FROM utxo",
	).Scan(&added); err != nil {
		return BatchResult{}, fmt.Errorf("read newest output slot: %w", err)
	}
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT MAX(slot) FROM utxo_spend",
	).Scan(&spent); err != nil {
		return BatchResult{}, fmt.Errorf("read newest spend slot: %w", err)
	}
	err = batch.Tx.QueryRowContext(ctx, "SELECT slot FROM tip WHERE id = 1").
		Scan(&tip)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return BatchResult{}, fmt.Errorf("read tip slot: %w", err)
	}
	if !added.Valid && !spent.Valid && !tip.Valid {
		// A store that records no slot has nothing to roll back; the empty
		// table already reads as zero.
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	slot := max(added.Int64, spent.Int64, tip.Int64)
	if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
		"INSERT INTO script_locked_supply (slot, total) VALUES (?, ?)",
	), slot, int64(total)); err != nil { //nolint:gosec // bounded above
		return BatchResult{}, fmt.Errorf("seed script-locked supply: %w", err)
	}
	return BatchResult{Cursor: batch.Cursor, Rows: 1, Done: true}, nil
}
