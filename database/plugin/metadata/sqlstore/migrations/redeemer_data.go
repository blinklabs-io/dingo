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
	"fmt"
	"strconv"
	"strings"

	"golang.org/x/crypto/blake2b"
)

// redeemerDataBatchSize is the number of redeemer rows one backfill batch
// hashes.
const redeemerDataBatchSize = 5000

// redeemerDataInsertRows bounds the rows one INSERT binds: four parameters a
// row stays under SQLite's oldest default of 999 bound parameters.
const redeemerDataInsertRows = 200

// redeemerDataBackfill names every stored redeemer by the hash of its data.
// The cursor is the last redeemer id hashed. A row the writer already stored
// for a redeemer is left as it is.
func redeemerDataBackfill(dialect string) Backfill {
	index := `"index"`
	if dialect == "mysql" {
		index = "`index`"
	}
	selectRows := `SELECT id, transaction_id, tag, ` + index + `, data
FROM redeemer WHERE id > ? ORDER BY id LIMIT ?`
	insertPrefix := `INSERT INTO redeemer_data (transaction_id, tag, ` + index + `, hash) VALUES `
	insertSuffix := ` ON CONFLICT DO NOTHING`
	if dialect == "mysql" {
		insertPrefix = `INSERT IGNORE INTO redeemer_data (transaction_id, tag, ` + index + `, hash) VALUES `
		insertSuffix = ""
	}
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		var last int64
		if batch.Cursor != "" {
			parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
			if err != nil {
				return BatchResult{}, fmt.Errorf(
					"parse redeemer data cursor: %w", err,
				)
			}
			last = parsed
		}
		var args []any
		var count int
		err := func() error {
			rows, err := batch.Tx.QueryContext(
				ctx, batch.Rebind(selectRows), last, batch.Limit,
			)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var (
					id, transactionID, tag, redeemerIndex int64
					data                                  []byte
				)
				if err := rows.Scan(
					&id, &transactionID, &tag, &redeemerIndex, &data,
				); err != nil {
					return err
				}
				last = id
				count++
				hash := blake2b.Sum256(data)
				args = append(args, transactionID, tag, redeemerIndex, hash[:])
			}
			return rows.Err()
		}()
		if err != nil {
			return BatchResult{}, fmt.Errorf("read redeemers: %w", err)
		}
		if count == 0 {
			return BatchResult{Cursor: batch.Cursor, Done: true}, nil
		}
		const columns = 4
		for start := 0; start < len(args); start += redeemerDataInsertRows * columns {
			chunk := args[start:min(start+redeemerDataInsertRows*columns, len(args))]
			values := strings.TrimSuffix(
				strings.Repeat("(?, ?, ?, ?), ", len(chunk)/columns), ", ",
			)
			if _, err := batch.Tx.ExecContext(
				ctx,
				batch.Rebind(insertPrefix+values+insertSuffix),
				chunk...,
			); err != nil {
				return BatchResult{}, fmt.Errorf(
					"store redeemer data hashes: %w", err,
				)
			}
		}
		return BatchResult{
			Cursor: strconv.FormatInt(last, 10),
			Rows:   int64(count),
		}, nil
	}
}
