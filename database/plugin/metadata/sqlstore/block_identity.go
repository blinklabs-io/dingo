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
// block refers to it by integer id. Dictionary rows are never deleted, like
// asset_identity: a row left by a rolled-back block is unreachable because
// every read starts from applied_transaction, and the same hash gets the same
// row if the block is applied again. Ids are therefore resolved against the
// database on each write and never remembered, so a rolled-back insert cannot
// leave a stale id behind.
const blockIdentityIDSQL = `-- name: GetBlockIdentityID :one
SELECT id FROM block_identity WHERE hash = ?`

const blockIdentityInsertSQL = `-- name: InsertBlockIdentity :exec
INSERT INTO block_identity (hash) VALUES (?)
ON CONFLICT (hash) DO NOTHING`

// appliedBlockHashSQL is the SQL expression for the hash of the block of the
// applied_transaction row aliased as alias. It is NULL for a transaction with
// no block.
func appliedBlockHashSQL(alias string) string {
	return "(SELECT bi.hash FROM block_identity AS bi WHERE bi.id = " +
		alias + ".block_id)"
}

// resolveBlockID returns the block_identity id of hash, inserting the row if
// absent, as the value to bind to applied_transaction.block_id. A transaction
// with no block hash binds NULL.
func resolveBlockID(
	queryRow func(string, ...any) *sql.Row,
	exec func(string, ...any) (sql.Result, error),
	hash any,
) (any, error) {
	value, ok := hash.([]byte)
	if !ok || len(value) == 0 {
		if hash == nil || ok {
			return nil, nil
		}
		return nil, fmt.Errorf("block hash has type %T, want []byte", hash)
	}
	var id int64
	err := queryRow(blockIdentityIDSQL, value).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err = exec(blockIdentityInsertSQL, value); err != nil {
			return nil, fmt.Errorf("insert block identity: %w", err)
		}
		err = queryRow(blockIdentityIDSQL, value).Scan(&id)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve block identity: %w", err)
	}
	return id, nil
}
