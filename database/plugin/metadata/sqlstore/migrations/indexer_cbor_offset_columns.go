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

// indexerCborOffsetBatchSize is the number of rows one backfill batch covers.
// Each batch commits with its cursor, so an interrupted run resumes after the
// last committed range.
const indexerCborOffsetBatchSize = 50_000

// indexerCborOffsetPhase copies one entry table into the column of the table
// that holds the rows the entries describe.
type indexerCborOffsetPhase struct {
	name string
	// table and key are the table and integer key the batches page over.
	table, key string
	// update copies the entries of the rows in (cursor, upper]. Its
	// predicate keeps a row without an entry unwritten.
	update string
}

// indexerCborOffsetPhases are run in order. An entry is keyed by the hash of
// its transaction; the rows reach it through the transaction's identity row.
func indexerCborOffsetPhases(dialect string) []indexerCborOffsetPhase {
	tx := identityQuote(dialect, "transaction")
	return []indexerCborOffsetPhase{{
		name: "utxo", table: "utxo", key: "id",
		update: `
UPDATE utxo SET cbor_offset = (
    SELECT o.data FROM utxo_offset AS o
    JOIN ` + tx + ` AS t ON t.hash = o.tx_id
    WHERE t.id = utxo.tx_id AND o.output_idx = utxo.output_idx
)
WHERE id > ? AND id <= ? AND EXISTS (
    SELECT 1 FROM utxo_offset AS o
    JOIN ` + tx + ` AS t ON t.hash = o.tx_id
    WHERE t.id = utxo.tx_id AND o.output_idx = utxo.output_idx
)`,
	}, {
		name: "tx", table: "applied_transaction", key: "tx_id",
		update: `
UPDATE applied_transaction SET cbor_offset = (
    SELECT o.data FROM transaction_offset AS o
    JOIN ` + tx + ` AS t ON t.hash = o.hash
    WHERE t.id = applied_transaction.tx_id
)
WHERE tx_id > ? AND tx_id <= ? AND EXISTS (
    SELECT 1 FROM transaction_offset AS o
    JOIN ` + tx + ` AS t ON t.hash = o.hash
    WHERE t.id = applied_transaction.tx_id
)`,
	}}
}

// indexerCborOffsetBackfill copies the CBOR entries of utxo_offset and
// transaction_offset into the cbor_offset column of the row each describes.
// The cursor is "<phase>:<last key>". An entry whose row does not exist is not
// copied: the entry of an output or transaction the IndexerDB never indexed
// has nothing to describe. Rerunning a range rewrites the values it already
// wrote.
func indexerCborOffsetBackfill(dialect string) Backfill {
	phases := indexerCborOffsetPhases(dialect)
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		present, err := indexerOffsetTablesExist(ctx, batch, dialect)
		if err != nil {
			return BatchResult{}, err
		}
		if !present {
			// Only the contract phase drops the tables, and it runs after
			// this backfill finished.
			return BatchResult{Cursor: batch.Cursor, Done: true}, nil
		}
		index, last := 0, int64(0)
		if batch.Cursor != "" {
			name, value, ok := strings.Cut(batch.Cursor, ":")
			if !ok {
				return BatchResult{}, fmt.Errorf(
					"parse indexer offset cursor %q", batch.Cursor,
				)
			}
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return BatchResult{}, fmt.Errorf(
					"parse indexer offset cursor %q: %w", batch.Cursor, err,
				)
			}
			index = -1
			for i, phase := range phases {
				if phase.name == name {
					index = i
				}
			}
			if index < 0 {
				return BatchResult{}, fmt.Errorf(
					"parse indexer offset cursor %q: unknown phase", batch.Cursor,
				)
			}
			last = parsed
		}
		phase := phases[index]
		var upper sql.NullInt64
		if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(`+phase.key+`) FROM (
    SELECT `+phase.key+` FROM `+phase.table+`
    WHERE `+phase.key+` > ? ORDER BY `+phase.key+` LIMIT ?
) AS page`), last, batch.Limit).Scan(&upper); err != nil {
			return BatchResult{}, fmt.Errorf(
				"read %s offset range: %w", phase.name, err,
			)
		}
		if !upper.Valid {
			if index == len(phases)-1 {
				return BatchResult{Cursor: batch.Cursor, Done: true}, nil
			}
			return BatchResult{
				Cursor: phases[index+1].name + ":0",
			}, nil
		}
		result, err := batch.Tx.ExecContext(
			ctx, batch.Rebind(phase.update), last, upper.Int64,
		)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"copy %s offsets: %w", phase.name, err,
			)
		}
		rows, _ := result.RowsAffected()
		return BatchResult{
			Cursor: phase.name + ":" + strconv.FormatInt(upper.Int64, 10),
			Rows:   rows,
		}, nil
	}
}

func indexerOffsetTablesExist(
	ctx context.Context,
	batch Batch,
	dialect string,
) (bool, error) {
	var query string
	switch dialect {
	case "postgres":
		query = `SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema = current_schema() AND table_name = 'utxo_offset'`
	case "mysql":
		query = `SELECT COUNT(*) FROM information_schema.tables
WHERE table_schema = DATABASE() AND table_name = 'utxo_offset'`
	default:
		query = `SELECT COUNT(*) FROM sqlite_master
WHERE type = 'table' AND name = 'utxo_offset'`
	}
	var count int64
	if err := batch.Tx.QueryRowContext(ctx, query).Scan(&count); err != nil {
		return false, fmt.Errorf("look up the indexer offset tables: %w", err)
	}
	return count > 0, nil
}
