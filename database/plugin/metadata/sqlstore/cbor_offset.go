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
	"github.com/blinklabs-io/dingo/database/types"
)

const (
	getUtxoCborOffsetSQL = `-- name: GetUtxoCborOffset :one
SELECT cbor_offset FROM utxo WHERE ` + refEq

	setUtxoCborOffsetSQL = `-- name: SetUtxoCborOffset :exec
UPDATE utxo SET cbor_offset = ? WHERE ` + refEq

	getTransactionCborOffsetSQL = `-- name: GetTransactionCborOffset :one
SELECT cbor_offset FROM applied_transaction
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`

	setTransactionCborOffsetSQL = `-- name: SetTransactionCborOffset :exec
UPDATE applied_transaction SET cbor_offset = ?
WHERE tx_id = (SELECT id FROM "transaction" WHERE hash = ?)`
)

// GetUtxoCborOffset returns the CBOR entry of output outputIdx of transaction
// txId, and false when its row is absent or holds none.
func (s *Store) GetUtxoCborOffset(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
) ([]byte, bool, error) {
	return s.readCborOffset(txn, getUtxoCborOffsetSQL, txId, int64(outputIdx))
}

// GetUtxoCborOffsets returns the CBOR entry of each requested output that has
// one, in a read per chunk of transaction hashes rather than one per output.
// An output with no row or no entry is absent from the result. Rows of the
// named transactions that were not requested are read and dropped, so the
// cost follows the outputs of the transactions, which a page of references
// bounds.
func (s *Store) GetUtxoCborOffsets(
	txn types.Txn,
	refs []models.UtxoId,
) ([]models.UtxoCborEntry, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	type key struct {
		hash string
		idx  uint32
	}
	wanted := make(map[key]struct{}, len(refs))
	hashes := make([][]byte, 0, len(refs))
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		wanted[key{string(ref.Hash), ref.Idx}] = struct{}{}
		if _, ok := seen[string(ref.Hash)]; !ok {
			seen[string(ref.Hash)] = struct{}{}
			hashes = append(hashes, ref.Hash)
		}
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, fmt.Errorf("get cbor offsets: %w", err)
	}
	// SQLite starts the join from the transaction hash index only when CROSS
	// JOIN fixes the loop order; PostgreSQL does not accept CROSS JOIN with
	// ON and plans the lookup from the hash index on its own.
	join := "JOIN"
	if s.dialect.Name() == "sqlite" {
		join = "CROSS JOIN"
	}
	limit := s.dialect.ParameterLimit()
	entries := make([]models.UtxoCborEntry, 0, len(refs))
	for start := 0; start < len(hashes); start += limit {
		chunk := hashes[start:min(start+limit, len(hashes))]
		args := make([]any, len(chunk))
		for i := range chunk {
			args[i] = chunk[i]
		}
		chunkEntries, err := s.queryUtxoCborOffsets(
			ctx, db, join, chunk, args, func(hash []byte, idx uint32) bool {
				_, ok := wanted[key{string(hash), idx}]
				return ok
			},
		)
		if err != nil {
			return nil, err
		}
		entries = append(entries, chunkEntries...)
	}
	return entries, nil
}

// queryUtxoCborOffsets reads the entries of every output of the transactions
// in chunk and returns those keep accepts.
func (s *Store) queryUtxoCborOffsets(
	ctx context.Context,
	db queryer,
	join string,
	chunk [][]byte,
	args []any,
	keep func(hash []byte, idx uint32) bool,
) ([]models.UtxoCborEntry, error) {
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(
			`SELECT t.hash, u.output_idx, u.cbor_offset
FROM "transaction" AS t `+join+` utxo AS u ON u.tx_id = t.id
WHERE t.hash IN (`+bindPlaceholders(len(chunk))+`)`,
		),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("get cbor offsets: %w", err)
	}
	defer rows.Close()
	var entries []models.UtxoCborEntry
	for rows.Next() {
		var hash, data []byte
		var idx uint32
		if err := rows.Scan(&hash, &idx, &data); err != nil {
			return nil, fmt.Errorf("scan cbor offset: %w", err)
		}
		if len(data) == 0 || !keep(hash, idx) {
			continue
		}
		entries = append(entries, models.UtxoCborEntry{
			Hash: hash, Idx: idx, Data: data,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get cbor offsets: %w", err)
	}
	return entries, nil
}

// SetUtxoCborOffset sets the CBOR entry of output outputIdx of transaction
// txId on its row, and clears it when data is nil. An absent row is left
// absent.
func (s *Store) SetUtxoCborOffset(
	txn types.Txn,
	txId []byte,
	outputIdx uint32,
	data []byte,
) error {
	return s.writeCborOffset(
		txn, setUtxoCborOffsetSQL, data, txId, int64(outputIdx),
	)
}

// GetTransactionCborOffset returns the CBOR entry of the transaction with
// hash txHash, and false when it is not applied or holds none.
func (s *Store) GetTransactionCborOffset(
	txn types.Txn,
	txHash []byte,
) ([]byte, bool, error) {
	return s.readCborOffset(txn, getTransactionCborOffsetSQL, txHash)
}

// SetTransactionCborOffset sets the CBOR entry of the transaction with hash
// txHash on its application row, and clears it when data is nil.
func (s *Store) SetTransactionCborOffset(
	txn types.Txn,
	txHash []byte,
	data []byte,
) error {
	return s.writeCborOffset(txn, setTransactionCborOffsetSQL, data, txHash)
}

func (s *Store) readCborOffset(
	txn types.Txn,
	query string,
	args ...any,
) ([]byte, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, false, fmt.Errorf("get cbor offset: %w", err)
	}
	var row *sql.Row
	if s.readCanUseWriteCache(txn) {
		row = s.queryRowCached(ctx, db, query, args...)
	} else {
		row = db.QueryRowContext(ctx, s.dialect.Rebind(query), args...)
	}
	var data []byte
	if err := row.Scan(&data); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get cbor offset: %w", err)
	}
	return data, len(data) > 0, nil
}

func (s *Store) writeCborOffset(
	txn types.Txn,
	query string,
	data []byte,
	keys ...any,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return fmt.Errorf("set cbor offset: %w", err)
	}
	if _, err := s.execCached(
		ctx, db, query, append([]any{data}, keys...)...,
	); err != nil {
		return fmt.Errorf("set cbor offset: %w", err)
	}
	return nil
}
