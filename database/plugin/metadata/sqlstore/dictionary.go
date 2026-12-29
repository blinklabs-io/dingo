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
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"slices"
	"strings"
)

// dictionary is a table that holds each distinct value of a key column once
// and names it by an integer id. Ids are resolved inside the caller's
// transaction. A dictionary whose rows are never updated or deleted may name
// a cache, which keeps ids across transactions once they are committed (see
// id_cache.go); a dictionary whose rows can be deleted, such as the datum
// dictionary, names none, so its ids are never kept past the transaction.
type dictionary struct {
	// name labels the dictionary's statements; table and column name the
	// dictionary table and its unique key column.
	name, table, column string
	// insertColumns and insertRow describe the row written for a missing key.
	// The key is the row's first argument, followed by extraArgs.
	insertColumns string
	insertRow     string
	extraArgs     []any
	// mysqlHashColumn, when set, is a column MySQL's table carries beside
	// the key holding the SHA-256 of the whole key, on which its unique key
	// is: MySQL keys a BLOB only by a prefix. The writer fills it.
	mysqlHashColumn string
	// cache returns the store's cache of this dictionary's ids, or is nil
	// for a dictionary that must not be cached.
	cache func(*Store) *idCache[string]
}

var (
	addressDictionary = dictionary{
		name: "Address", table: "address", column: "address",
		insertColumns: "address", insertRow: "(?)",
		mysqlHashColumn: "address_hash",
		cache:           func(s *Store) *idCache[string] { return s.addressIDs },
	}
	credentialDictionary = dictionary{
		name: "Credential", table: "credential", column: "hash",
		insertColumns: "hash", insertRow: "(?)",
		cache: func(s *Store) *idCache[string] { return s.credentialIDs },
	}
	// datumDictionary adds an unrevealed datum row for a hash no transaction
	// has revealed yet: an empty raw_datum, which no revealed datum has. A
	// later reveal fills the row in (see datumShape).
	datumDictionary = dictionary{
		name: "Datum", table: "datum", column: "hash",
		insertColumns: "hash, raw_datum, added_slot", insertRow: "(?, ?, 0)",
		extraArgs: []any{[]byte{}},
	}
)

// ensureAddresses returns the dictionary id of every address in all, adding
// the addresses that are missing.
func ensureAddresses(
	ctx context.Context,
	db queryer,
	s *Store,
	all [][]byte,
	parameterLimit int,
) (map[string]int64, error) {
	return addressDictionary.ensure(ctx, db, s, all, parameterLimit)
}

// dictionaryKeyPrefixBytes is the longest prefix a MySQL blob key indexes.
const dictionaryKeyPrefixBytes = 255

// ensure returns the id of every key in all, adding the keys that are
// missing. It resolves the distinct keys with chunked selects, inserts the
// missing ones in key order and resolves those again. A key that has no row
// after its insert is an error when the value is longer than a key prefix.
// With a store whose cache this dictionary names, a key committed earlier is
// answered from the cache; ids resolved here are cached once the transaction
// commits.
func (d dictionary) ensure(
	ctx context.Context,
	db queryer,
	s *Store,
	all [][]byte,
	parameterLimit int,
) (map[string]int64, error) {
	seen := make(map[string]struct{}, len(all))
	keys := make([][]byte, 0, len(all))
	for _, key := range all {
		if len(key) == 0 {
			continue
		}
		if _, ok := seen[string(key)]; !ok {
			seen[string(key)] = struct{}{}
			keys = append(keys, key)
		}
	}
	var cache *idCache[string]
	if s != nil && d.cache != nil {
		cache = d.cache(s)
	}
	tx, _ := unwrapQueryer(db).(*sql.Tx)
	_, plainDB := unwrapQueryer(db).(*sql.DB)
	cacheable := cache != nil && (tx != nil || plainDB)
	ids := make(map[string]int64, len(keys))
	uncached := keys
	if cacheable {
		uncached = make([][]byte, 0, len(keys))
		for _, key := range keys {
			if id, ok := cache.get(tx, string(key)); ok {
				ids[string(key)] = id
				continue
			}
			uncached = append(uncached, key)
		}
	}
	if err := d.resolve(
		ctx, db, uncached, ids, parameterLimit, false,
	); err != nil {
		return nil, err
	}
	var missing [][]byte
	for _, key := range uncached {
		if _, ok := ids[string(key)]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) == 0 {
		if cacheable {
			d.stage(cache, tx, uncached, ids)
		}
		return ids, nil
	}
	// Writers that insert overlapping keys must take the unique key's locks
	// in one order, or two of them can wait on each other.
	slices.SortFunc(missing, bytes.Compare)
	if err := d.insert(ctx, db, missing, parameterLimit); err != nil {
		return nil, err
	}
	// A concurrent writer may have created a key this call's insert skipped.
	// On the engines with snapshot reads that row is invisible to a plain
	// select, so the second resolve locks.
	wrapped, wrappedOK := unwrapDialectQueryer(db)
	lock := wrappedOK && wrapped.dialect != "sqlite"
	if err := d.resolve(
		ctx, db, missing, ids, parameterLimit, lock,
	); err != nil {
		return nil, err
	}
	// A key longer than a unique key's prefix whose insert was ignored and
	// that no row holds is one the table's key could not tell from another,
	// as a key over the first 255 bytes of a value cannot. Returning the map
	// without it would hand the caller the zero id of a row that does not
	// exist. A shorter value is left to the caller, as before.
	for _, key := range missing {
		if _, ok := ids[string(key)]; !ok && len(key) > dictionaryKeyPrefixBytes {
			return nil, fmt.Errorf(
				"%s dictionary holds no row for a %d-byte value after "+
					"inserting it: its unique key does not cover the "+
					"whole value",
				d.table, len(key),
			)
		}
	}
	if cacheable {
		d.stage(cache, tx, uncached, ids)
	}
	return ids, nil
}

// stage records the ids this call resolved in tx's pending set, which the
// store publishes when tx commits.
func (d dictionary) stage(
	cache *idCache[string],
	tx *sql.Tx,
	keys [][]byte,
	ids map[string]int64,
) {
	for _, key := range keys {
		if id, ok := ids[string(key)]; ok {
			cache.stage(tx, string(key), id)
		}
	}
}

func (d dictionary) resolve(
	ctx context.Context,
	db queryer,
	keys [][]byte,
	ids map[string]int64,
	parameterLimit int,
	lock bool,
) error {
	perStatement := max(1, parameterLimit)
	for start := 0; start < len(keys); start += perStatement {
		end := min(start+perStatement, len(keys))
		args := make([]any, 0, end-start)
		for _, key := range keys[start:end] {
			args = append(args, key)
		}
		query := "-- name: Resolve" + d.name + "Batch :many\n" +
			"SELECT id, " + d.column + " FROM " + d.table + " WHERE " +
			d.column + " IN (" +
			strings.TrimSuffix(strings.Repeat("?, ", end-start), ", ") + ")"
		if lock {
			query += "\nFOR SHARE"
		}
		if err := func() error {
			rows, err := db.QueryContext(ctx, query, args...)
			if err != nil {
				return fmt.Errorf("resolve %s rows: %w", d.table, err)
			}
			defer rows.Close()
			for rows.Next() {
				var (
					id  int64
					key []byte
				)
				if err := rows.Scan(&id, &key); err != nil {
					return fmt.Errorf("scan %s row: %w", d.table, err)
				}
				ids[string(key)] = id
			}
			return rows.Err()
		}(); err != nil {
			return err
		}
	}
	return nil
}

func (d dictionary) insert(
	ctx context.Context,
	db queryer,
	keys [][]byte,
	parameterLimit int,
) error {
	columns, row := d.insertColumns, d.insertRow
	hashed := d.mysqlHashColumn != "" && queryerDialect(db) == "mysql"
	width := 1 + len(d.extraArgs)
	if hashed {
		columns += ", " + d.mysqlHashColumn
		row = strings.TrimSuffix(row, ")") + ", ?)"
		width++
	}
	perStatement := max(1, parameterLimit/width)
	for start := 0; start < len(keys); start += perStatement {
		end := min(start+perStatement, len(keys))
		args := make([]any, 0, (end-start)*width)
		for _, key := range keys[start:end] {
			args = append(args, key)
			args = append(args, d.extraArgs...)
			if hashed {
				sum := sha256.Sum256(key)
				args = append(args, sum[:])
			}
		}
		query := "-- name: Insert" + d.name + "Batch :exec\n" +
			"INSERT INTO " + d.table + " (" + columns + ") VALUES " +
			strings.TrimSuffix(
				strings.Repeat(row+", ", end-start),
				", ",
			) +
			"\nON CONFLICT (" + d.column + ") DO NOTHING"
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			return fmt.Errorf("insert %s rows: %w", d.table, err)
		}
	}
	return nil
}

// resolveAddressRows returns rows with the address in column 1 replaced by its
// dictionary id, adding the addresses that are missing. The queued rows are
// left as they are.
func resolveAddressRows(
	ctx context.Context,
	db queryer,
	s *Store,
	rows [][]any,
	parameterLimit int,
) ([][]any, error) {
	addresses := make([][]byte, 0, len(rows))
	for _, row := range rows {
		address, _ := row[1].([]byte)
		addresses = append(addresses, address)
	}
	ids, err := ensureAddresses(ctx, db, s, addresses, parameterLimit)
	if err != nil {
		return nil, err
	}
	resolved := make([][]any, len(rows))
	for i, row := range rows {
		out := slices.Clone(row)
		out[1] = ids[string(addresses[i])]
		resolved[i] = out
	}
	return resolved, nil
}

// resolveCredentialRows returns address-transaction rows with the payment
// credential hash in column 0 and the stake credential hash in column 2
// replaced by their dictionary ids, adding the credentials that are missing.
// A row with no credential in a column holds NULL there. The queued rows are
// left as they are.
func resolveCredentialRows(
	ctx context.Context,
	db queryer,
	s *Store,
	rows [][]any,
	parameterLimit int,
) ([][]any, error) {
	hashes := make([][]byte, 0, 2*len(rows))
	for _, row := range rows {
		payment, _ := row[0].([]byte)
		staking, _ := row[2].([]byte)
		hashes = append(hashes, payment, staking)
	}
	ids, err := credentialDictionary.ensure(ctx, db, s, hashes, parameterLimit)
	if err != nil {
		return nil, err
	}
	idOf := func(value any) any {
		hash, _ := value.([]byte)
		if id, ok := ids[string(hash)]; ok && len(hash) > 0 {
			return id
		}
		return nil
	}
	resolved := make([][]any, len(rows))
	for i, row := range rows {
		out := slices.Clone(row)
		out[0], out[2] = idOf(row[0]), idOf(row[2])
		resolved[i] = out
	}
	return resolved, nil
}
