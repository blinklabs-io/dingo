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
	"database/sql"
	"errors"
	"fmt"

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
