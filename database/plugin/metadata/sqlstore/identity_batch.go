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
	"fmt"

	"github.com/blinklabs-io/dingo/database/types"
)

// batchIdentity is a transaction identity row a batch resolved before
// applying the transaction.
type batchIdentity struct {
	id int64
	// stored is set when the row existed before the batch resolved it, so
	// the transaction may already have outputs and an application row. A
	// row the batch inserted has neither until the transaction is applied:
	// only the producer's own write stores its outputs.
	stored bool
	// applied is set when a stored row has an application row.
	applied bool
}

// identityTable is a table of identity rows: an integer id and a unique hash.
type identityTable struct {
	table  string
	insert string
	lookup string
}

var (
	transactionIdentityTable = identityTable{
		table:  `"transaction"`,
		insert: "InsertTransactionIdentities",
		lookup: "GetTransactionIdentitiesByHash",
	}
	blockIdentityTable = identityTable{
		table:  "block_identity",
		insert: "InsertBlockIdentities",
		lookup: "GetBlockIdentitiesByHash",
	}
)

// lookupQuery reads the rows of up to size hashes; a shorter list is padded
// with NULL.
func (t identityTable) lookupQuery(size int) string {
	return "-- name: " + t.lookup + " :many\n" +
		"SELECT id, hash FROM " + t.table + " WHERE hash IN (" +
		bindPlaceholders(size) + ")"
}

// insertQuery inserts n rows, leaving a stored hash's row untouched.
func (t identityTable) insertQuery(n int) string {
	return "-- name: " + t.insert + " :exec\n" +
		"INSERT INTO " + t.table + " (hash) VALUES " + joinN(n, ", ", "(?)") +
		"\nON CONFLICT (hash) DO NOTHING"
}

const appliedTransactionIDsHead = "-- name: GetAppliedTransactionIDs :many\n" +
	"SELECT tx_id FROM applied_transaction WHERE tx_id IN ("

// ResolveBatchIdentities resolves the transaction and block identity rows a
// batch is about to apply, inserting the missing ones, with a few multi-row
// statements, and keeps their ids on the accumulator for the batch's SQL
// transaction. A stored row is found by its hash and never inserted again.
func (s *Store) ResolveBatchIdentities(
	accumulator types.MetadataBatchAccumulator,
	txn types.Txn,
	transactionHashes [][]byte,
	blockHashes [][]byte,
) error {
	batched, ok := accumulator.(*transactionBatchAccumulator)
	if !ok {
		return fmt.Errorf(
			"sqlstore ResolveBatchIdentities: wrong accumulator type %T",
			accumulator,
		)
	}
	// The ids are only valid inside the SQL transaction that resolved them,
	// which an implicit transaction would commit at once. The ledger's
	// store keeps no transaction rows.
	if txn == nil || s.liveUtxo != nil {
		return nil
	}
	transaction, ok := txn.(*sqlTxn)
	if !ok {
		return nil
	}
	// Binding the accumulator makes a rollback of txn reset it, dropping
	// the ids with the rows they name.
	if err := transaction.bindBatch(batched); err != nil {
		return err
	}
	return s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			txIDs, stored, err := s.resolveIdentityRows(
				ctx, db, transactionIdentityTable, transactionHashes,
			)
			if err != nil {
				return fmt.Errorf("resolve transaction identities: %w", err)
			}
			applied, err := s.appliedTransactionIDs(ctx, db, stored)
			if err != nil {
				return err
			}
			blockIDs, _, err := s.resolveIdentityRows(
				ctx, db, blockIdentityTable, blockHashes,
			)
			if err != nil {
				return fmt.Errorf("resolve block identities: %w", err)
			}
			if batched.txIDs == nil {
				batched.txIDs = make(map[string]batchIdentity, len(txIDs))
			}
			for hash, id := range txIDs {
				_, isStored := stored[id]
				_, isApplied := applied[id]
				batched.txIDs[hash] = batchIdentity{
					id: id, stored: isStored, applied: isApplied,
				}
			}
			if batched.blockIDs == nil {
				batched.blockIDs = make(map[string]int64, len(blockIDs))
			}
			for hash, id := range blockIDs {
				batched.blockIDs[hash] = id
			}
			return nil
		},
	)
}

// resolveIdentityRows returns the row id of every distinct hash in hashes,
// inserting the rows that are missing, and the ids of the rows that were
// already stored.
func (s *Store) resolveIdentityRows(
	ctx context.Context,
	db queryer,
	table identityTable,
	hashes [][]byte,
) (map[string]int64, map[int64]struct{}, error) {
	ids := make(map[string]int64, len(hashes))
	seen := make(map[string]struct{}, len(hashes))
	pending := make([][]byte, 0, len(hashes))
	for _, hash := range hashes {
		if _, dup := seen[string(hash)]; dup || len(hash) == 0 {
			continue
		}
		seen[string(hash)] = struct{}{}
		pending = append(pending, hash)
	}
	if err := s.lookupIdentityRows(ctx, db, table, pending, ids); err != nil {
		return nil, nil, err
	}
	stored := make(map[int64]struct{}, len(ids))
	for _, id := range ids {
		stored[id] = struct{}{}
	}
	missing := pending[:0:0]
	for _, hash := range pending {
		if _, ok := ids[string(hash)]; !ok {
			missing = append(missing, hash)
		}
	}
	for start := 0; start < len(missing); {
		// The statement sizes are the bounded list sizes, so the set of
		// statement texts stays finite.
		n := largestSizeWithin(sqliteInListSizes[:], len(missing)-start)
		args := make([]any, 0, n)
		for _, hash := range missing[start : start+n] {
			args = append(args, hash)
		}
		if err := s.execBatch(
			ctx, db, table.insertQuery(n), args...,
		); err != nil {
			return nil, nil, err
		}
		start += n
	}
	if err := s.lookupIdentityRows(ctx, db, table, missing, ids); err != nil {
		return nil, nil, err
	}
	for _, hash := range missing {
		if _, ok := ids[string(hash)]; !ok {
			return nil, nil, fmt.Errorf("identity row of %x was not stored", hash)
		}
	}
	return ids, stored, nil
}

// largestSizeWithin returns the largest of sizes that is at most n, or the
// smallest.
func largestSizeWithin(sizes []int, n int) int {
	best := sizes[0]
	for _, size := range sizes {
		if size <= n {
			best = size
		}
	}
	return best
}

func (s *Store) lookupIdentityRows(
	ctx context.Context,
	db queryer,
	table identityTable,
	hashes [][]byte,
	ids map[string]int64,
) error {
	limit := sqliteInListSizes[len(sqliteInListSizes)-1]
	for start := 0; start < len(hashes); start += limit {
		chunk := hashes[start:min(start+limit, len(hashes))]
		size := sizeFor(sqliteInListSizes[:], len(chunk))
		args := make([]any, 0, size)
		for _, hash := range chunk {
			args = append(args, hash)
		}
		for len(args) < size {
			args = append(args, nil)
		}
		rows, err := s.queryRowsCached(
			ctx, db, table.lookupQuery(size), args...,
		)
		if err != nil {
			return err
		}
		if err := collectIdentityRows(rows, ids); err != nil {
			return err
		}
	}
	return nil
}

// appliedTransactionIDs returns which of ids have an application row.
func (s *Store) appliedTransactionIDs(
	ctx context.Context,
	db queryer,
	ids map[int64]struct{},
) (map[int64]struct{}, error) {
	applied := make(map[int64]struct{})
	if len(ids) == 0 {
		return applied, nil
	}
	list := make([]int64, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	limit := sqliteInListSizes[len(sqliteInListSizes)-1]
	for start := 0; start < len(list); start += limit {
		chunk := list[start:min(start+limit, len(list))]
		size := sizeFor(sqliteInListSizes[:], len(chunk))
		args := make([]any, 0, size)
		for _, id := range chunk {
			args = append(args, id)
		}
		for len(args) < size {
			args = append(args, nil)
		}
		rows, err := s.queryRowsCached(
			ctx, db, appliedTransactionIDsHead+bindPlaceholders(size)+")",
			args...,
		)
		if err != nil {
			return nil, err
		}
		if err := collectIDs(rows, applied); err != nil {
			return nil, err
		}
	}
	return applied, nil
}

func collectIDs(rows *sql.Rows, ids map[int64]struct{}) error {
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids[id] = struct{}{}
	}
	return rows.Err()
}
