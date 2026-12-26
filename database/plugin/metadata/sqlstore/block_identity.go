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
)

// A block's hash is held once, in block_identity, and every transaction of the
// block refers to it by integer id. Dictionary rows are not deleted, like
// asset_identity: a row left by a rolled-back block is unreachable because
// every read starts from applied_transaction, and the same hash gets the same
// row if the block is applied again. The exception is the dropped hash index
// window: a block applied again would take a second row with the same hash,
// so the drop prunes the rows no applied transaction names and a rollback
// deletes those of the blocks it undoes. Ids are therefore resolved against the
// database and remembered only by a batch accumulator, for its own SQL
// transaction: every rollback resets the accumulator, so a rolled-back insert
// cannot leave a stale id behind.
const blockIdentityIDSQL = `-- name: GetBlockIdentityID :one
SELECT id FROM block_identity WHERE hash = ?`

const blockIdentityInsertSQL = `-- name: InsertBlockIdentity :exec
INSERT INTO block_identity (hash) VALUES (?)
ON CONFLICT (hash) DO NOTHING`

// The append forms insert while the hash indexes are dropped, when there is
// no conflict target to name.
const blockIdentityAppendSQL = `-- name: AppendBlockIdentity :exec
INSERT INTO block_identity (hash) VALUES (?)`

const blockIdentityAppendReturningSQL = `-- name: AppendBlockIdentityReturning :one
INSERT INTO block_identity (hash) VALUES (?)
RETURNING id`

// appliedBlockHashSQL is the SQL expression for the hash of the block of the
// applied_transaction row aliased as alias. It is NULL for a transaction with
// no block.
func appliedBlockHashSQL(alias string) string {
	return "(SELECT bi.hash FROM block_identity AS bi WHERE bi.id = " +
		alias + ".block_id)"
}

// resolveBlockID returns the block_identity id of hash, inserting the row if
// absent, as the value to bind to applied_transaction.block_id. A transaction
// with no block hash binds NULL. A non-nil known holds the ids resolved
// earlier in the same SQL transaction and receives this one: a block missing
// from it is almost always new, so it is inserted first, and on a dialect whose
// driver reports the inserted id (insertID) the insert is the only statement.
// dropped says the hash index is gone, so the insert names no conflict target
// and reads its own id.
func resolveBlockID(
	queryRow func(string, ...any) *sql.Row,
	exec func(string, ...any) (sql.Result, error),
	hash any,
	known map[string]int64,
	insertID bool,
	dropped bool,
) (any, error) {
	value, ok := hash.([]byte)
	if !ok || len(value) == 0 {
		if hash == nil || ok {
			return nil, nil
		}
		return nil, fmt.Errorf("block hash has type %T, want []byte", hash)
	}
	if id, ok := known[string(value)]; ok {
		return id, nil
	}
	var (
		id  int64
		err error
	)
	if known == nil {
		err = queryRow(blockIdentityIDSQL, value).Scan(&id)
	} else {
		err = sql.ErrNoRows
	}
	if errors.Is(err, sql.ErrNoRows) && dropped && !insertID {
		err = queryRow(blockIdentityAppendReturningSQL, value).Scan(&id)
	} else if errors.Is(err, sql.ErrNoRows) {
		statement := blockIdentityInsertSQL
		if dropped {
			statement = blockIdentityAppendSQL
		}
		var result sql.Result
		if result, err = exec(statement, value); err != nil {
			return nil, fmt.Errorf("insert block identity: %w", err)
		}
		err = sql.ErrNoRows
		if insertID && (known != nil || dropped) {
			// A conflict, the block applied again, inserts nothing and
			// reports no id.
			id, err = insertedRowID(result)
		}
		if errors.Is(err, sql.ErrNoRows) {
			err = queryRow(blockIdentityIDSQL, value).Scan(&id)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("resolve block identity: %w", err)
	}
	if known != nil {
		known[string(value)] = id
	}
	return id, nil
}
