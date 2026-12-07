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

// addressTransactionReferenceOnlyBatchSize is the number of transactions
// with reference inputs one cleanup batch examines.
const addressTransactionReferenceOnlyBatchSize = 1000

// addressTransactionDeleteChunk bounds the ids one DELETE binds. It stays
// under SQLite's oldest default of 999 bound parameters; PostgreSQL and MySQL
// allow 65535.
const addressTransactionDeleteChunk = 500

// addressHistoryKey is an address_transaction credential set, normalized as
// the indexer writes it: a missing key is empty and a NULL payment_script is
// a key credential.
type addressHistoryKey struct {
	payment       string
	paymentScript bool
	tag           int64
	staking       string
}

// addressTransactionReferenceOnlyBackfill removes the address_transaction
// rows that earlier indexers wrote for an address a transaction touched only
// through a reference input. The indexer no longer writes them: db-sync's
// address history is a transaction's inputs and outputs, and a reference
// input only reads an output.
//
// It walks the transactions that have reference edges in tx_id order; the
// cursor is the last tx_id examined. A row is removed when its credentials
// match a referenced output and no output, collateral return, spent input or
// collateral input of the same transaction. A phase-2 invalid transaction is
// left alone: it spends none of its regular inputs, so no stored row records
// them and a row could not be told apart from one they wrote.
func addressTransactionReferenceOnlyBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var last int64
	if batch.Cursor != "" {
		parsed, err := strconv.ParseInt(batch.Cursor, 10, 64)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse reference-only address cursor: %w", err,
			)
		}
		last = parsed
	}
	var upper sql.NullInt64
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT MAX(tx_id) FROM (
    SELECT DISTINCT tx_id FROM utxo_reference_edge
    WHERE tx_id > ? ORDER BY tx_id LIMIT ?
) AS page`), last, batch.Limit).Scan(&upper)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read reference-only address range: %w", err,
		)
	}
	if !upper.Valid {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	const page = `SELECT DISTINCT tx_id FROM utxo_reference_edge
WHERE tx_id > ? AND tx_id <= ?`
	readKeys := func(query string) (map[int64]map[addressHistoryKey]bool, error) {
		rows, err := batch.Tx.QueryContext(
			ctx, batch.Rebind(query), last, upper.Int64,
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		ret := map[int64]map[addressHistoryKey]bool{}
		for rows.Next() {
			var (
				txID             int64
				payment, staking []byte
				script           sql.NullBool
				tag              sql.NullInt64
			)
			if err := rows.Scan(
				&txID, &payment, &script, &tag, &staking,
			); err != nil {
				return nil, err
			}
			if ret[txID] == nil {
				ret[txID] = map[addressHistoryKey]bool{}
			}
			ret[txID][addressHistoryKey{
				payment:       string(payment),
				paymentScript: script.Bool,
				tag:           tag.Int64,
				staking:       string(staking),
			}] = true
		}
		return ret, rows.Err()
	}
	const keys = `u.payment_key, u.payment_script, u.credential_tag, u.staking_key`
	referenced, err := readKeys(`
SELECT e.tx_id, ` + keys + `
FROM utxo_reference_edge e JOIN utxo u ON u.id = e.utxo_id
WHERE e.tx_id > ? AND e.tx_id <= ?`)
	if err != nil {
		return BatchResult{}, fmt.Errorf("read referenced outputs: %w", err)
	}
	touched := map[int64]map[addressHistoryKey]bool{}
	for _, query := range []string{
		// Outputs, and a collateral return, which is stored with its
		// transaction's tx_id.
		`SELECT u.tx_id, ` + keys + ` FROM utxo u
WHERE u.tx_id IN (` + page + `)`,
		`SELECT s.spender_tx_id, ` + keys + `
FROM utxo_spend s JOIN utxo u ON u.id = s.utxo_id
WHERE s.spender_tx_id IN (` + page + `)`,
		`SELECT e.tx_id, ` + keys + `
FROM utxo_collateral_edge e JOIN utxo u ON u.id = e.utxo_id
WHERE e.tx_id IN (` + page + `)`,
	} {
		found, err := readKeys(query)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"read outputs and inputs of referencing transactions: %w",
				err,
			)
		}
		for txID, set := range found {
			if touched[txID] == nil {
				touched[txID] = map[addressHistoryKey]bool{}
			}
			for key := range set {
				touched[txID][key] = true
			}
		}
	}
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT a.id, a.transaction_id, a.payment_key, a.payment_script,
       a.credential_tag, a.staking_key
FROM address_transaction a
JOIN applied_transaction t ON t.tx_id = a.transaction_id
WHERE a.transaction_id IN (`+page+`) AND t.valid = TRUE`), last, upper.Int64)
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read address rows of referencing transactions: %w", err,
		)
	}
	var stale []int64
	err = func() error {
		defer rows.Close()
		for rows.Next() {
			var (
				id, txID         int64
				payment, staking []byte
				script           sql.NullBool
				tag              sql.NullInt64
			)
			if err := rows.Scan(
				&id, &txID, &payment, &script, &tag, &staking,
			); err != nil {
				return err
			}
			key := addressHistoryKey{
				payment:       string(payment),
				paymentScript: script.Bool,
				tag:           tag.Int64,
				staking:       string(staking),
			}
			if referenced[txID][key] && !touched[txID][key] {
				stale = append(stale, id)
			}
		}
		return rows.Err()
	}()
	if err != nil {
		return BatchResult{}, fmt.Errorf(
			"read address rows of referencing transactions: %w", err,
		)
	}
	for start := 0; start < len(stale); start += addressTransactionDeleteChunk {
		chunk := stale[start:min(start+addressTransactionDeleteChunk, len(stale))]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		in := strings.TrimSuffix(strings.Repeat("?, ", len(chunk)), ", ")
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
			`DELETE FROM address_transaction WHERE id IN (`+in+`)`), args...,
		); err != nil {
			return BatchResult{}, fmt.Errorf(
				"delete reference-only address rows: %w", err,
			)
		}
	}
	return BatchResult{
		Cursor: strconv.FormatInt(upper.Int64, 10),
		Rows:   int64(len(stale)),
	}, nil
}
