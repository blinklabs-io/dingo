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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
)

// An asset is stored once in asset_identity and each output's quantity of it
// in asset_holding. Identity ids are node-local surrogates, and an identity is
// never deleted: a rollback or prune removes holdings only, so every read
// joins holdings and an identity with none is invisible.
//
// No identity id is cached across statements. The store has no hook for a
// rolled-back transaction or savepoint, so a cached id could name an identity
// that was never committed.

// asset_holding.deleted_slot always equals the deleted_slot of the holding's
// utxo row. Live asset reads select holdings by (asset_id, deleted_slot = 0)
// and never read the utxo row of a spent holder, so a holding whose copy
// disagrees with its output is answered as live, or hidden, by every asset
// read. Every statement that writes utxo.deleted_slot is therefore followed,
// in the same transaction, by one that copies it onto the output's holdings,
// or preceded by one that clears them when the spend is about to be undone;
// and every holding insert reads the value from its utxo row, which an
// import or a provenance repair may have written spent.

// insertAssetHoldingQuery stores one holding when the asset's identity
// already exists. It affects no row when the identity is missing or the
// holding is already present. The cast types utxo_id for PostgreSQL, which
// otherwise infers text for a bare bind parameter in a SELECT list.
const insertAssetHoldingQuery = `-- name: InsertAssetHolding :exec
INSERT INTO asset_holding (utxo_id, asset_id, amount, deleted_slot)
SELECT CAST(? AS BIGINT), id, ?,
       (SELECT u.deleted_slot FROM utxo AS u WHERE u.id = ?)
FROM asset_identity
WHERE policy_id = ? AND name = ?
ON CONFLICT (utxo_id, asset_id) DO NOTHING`

// syncAssetHoldingsByIDQuery copies the deleted_slot of n utxo rows, named
// by primary key, onto their holdings.
func syncAssetHoldingsByIDQuery(n int) string {
	return "-- name: SyncAssetHoldingsByID :exec\n" +
		"UPDATE asset_holding SET deleted_slot = (\n" +
		"    SELECT u.deleted_slot FROM utxo AS u\n" +
		"    WHERE u.id = asset_holding.utxo_id\n" +
		")\nWHERE utxo_id IN (" + bindPlaceholders(n) + ")"
}

// syncAssetHoldingsByIDs copies the deleted_slot of the utxo rows ids onto
// their holdings. It writes nothing in core storage mode, which keeps no
// holdings.
func (s *Store) syncAssetHoldingsByIDs(
	ctx context.Context,
	db queryer,
	ids []int64,
) error {
	if !s.storesUtxoAssets() || len(ids) == 0 {
		return nil
	}
	chunk := max(1, s.dialect.ParameterLimit())
	for start := 0; start < len(ids); start += chunk {
		end := min(start+chunk, len(ids))
		args := make([]any, 0, end-start)
		for _, id := range ids[start:end] {
			args = append(args, id)
		}
		query := syncAssetHoldingsByIDQuery(end - start)
		var err error
		if end-start <= utxoSpendBatchSize {
			_, err = s.execCached(ctx, db, query, args...)
		} else {
			_, err = db.ExecContext(ctx, s.dialect.Rebind(query), args...)
		}
		if err != nil {
			return fmt.Errorf("sync asset holding spend state: %w", err)
		}
	}
	return nil
}

// syncAssetHoldingsByRef copies the deleted_slot of the output named by
// (hash, idx) onto its holdings.
func (s *Store) syncAssetHoldingsByRef(
	ctx context.Context,
	db queryer,
	hash []byte,
	idx any,
) error {
	if !s.storesUtxoAssets() {
		return nil
	}
	u := s.utxoSQL()
	if _, err := s.execCached(
		ctx, db, u.syncHoldingsByRef, u.refArgs(hash, idx)...,
	); err != nil {
		return fmt.Errorf("sync asset holding spend state: %w", err)
	}
	return nil
}

// clearAssetHoldingsSpentWhere marks live the holdings of every output that
// utxoFilter, a predicate over utxo aliased u, selects. A caller about to
// clear those outputs' spends runs it first, while the filter still finds
// them. MySQL updates through a join: an IN subquery in a single-table UPDATE
// is not reliably planned as a semijoin there, and would test every holding.
func (s *Store) clearAssetHoldingsSpentWhere(
	ctx context.Context,
	db queryer,
	utxoFilter string,
	args ...any,
) error {
	if !s.storesUtxoAssets() {
		return nil
	}
	query := `UPDATE asset_holding SET deleted_slot = 0
WHERE utxo_id IN (SELECT u.id FROM utxo AS u WHERE ` + utxoFilter + `)`
	if s.dialect.Name() == "mysql" {
		query = `UPDATE asset_holding AS h JOIN utxo AS u ON u.id = h.utxo_id
SET h.deleted_slot = 0 WHERE ` + utxoFilter
	}
	if _, err := db.ExecContext(
		ctx, s.dialect.Rebind(query), args...,
	); err != nil {
		return fmt.Errorf("clear asset holding spend state: %w", err)
	}
	return nil
}

const insertAssetIdentityQuery = `-- name: InsertAssetIdentity :exec
INSERT INTO asset_identity (policy_id, name) VALUES (?, ?)
ON CONFLICT (policy_id, name) DO NOTHING`

// insertAssetHolding records that utxoID holds asset. A nil name is stored as
// the empty name, the same asset a zero-length name means.
func (s *Store) insertAssetHolding(
	ctx context.Context,
	db queryer,
	utxoID int64,
	asset *models.Asset,
) error {
	policy := asset.PolicyId
	name := nonNilName(asset.Name)
	amount := validString(decimalUint64(asset.Amount))
	// The first statement writes nothing when the identity is new, and
	// again when the holding already exists, so the retry after creating the
	// identity may also write nothing.
	for attempt := range 2 {
		result, err := s.execCached(ctx, db, insertAssetHoldingQuery,
			utxoID, amount, utxoID, policy, name,
		)
		if err != nil {
			return fmt.Errorf("insert asset holding: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("insert asset holding: %w", err)
		}
		if affected > 0 || attempt == 1 {
			return nil
		}
		if _, err := s.execCached(ctx, db, insertAssetIdentityQuery,
			policy, name,
		); err != nil {
			return fmt.Errorf("insert asset identity: %w", err)
		}
	}
	return nil
}

// assetHoldingShape queues holdings for a batched write. Rows carry the
// asset's (policy_id, name) rather than an identity id: the id is resolved
// when the batch flushes, against the identities that exist then.
var assetHoldingShape = rowShape{
	name:          "InsertAssetHoldingBatch",
	table:         "asset_holding",
	columns:       []string{"utxo_id", "policy_id", "name", "amount"},
	resolveAssets: true,
}

// queueAssetHolding queues one holding on rows.
func queueAssetHolding(
	rows *rowBatch,
	utxoID int64,
	asset *models.Asset,
) {
	rows.add(
		assetHoldingShape,
		utxoID,
		asset.PolicyId,
		nonNilName(asset.Name),
		validString(decimalUint64(asset.Amount)),
	)
}

const (
	holdingRowUtxo = iota
	holdingRowPolicy
	holdingRowName
	holdingRowAmount
)

type assetIdentityKey struct {
	policy string
	name   string
}

// flushAssetHoldings writes queued holdings. It resolves the distinct assets
// with chunked selects, inserts the identities that are missing, resolves
// those again, then inserts the holdings in (utxo_id, asset_id) order so they
// append to the primary key.
func flushAssetHoldings(
	ctx context.Context,
	db queryer,
	s *Store,
	rows [][]any,
	parameterLimit int,
) error {
	if len(rows) == 0 {
		return nil
	}
	seen := make(map[assetIdentityKey]struct{}, len(rows))
	keys := make([]assetIdentityKey, 0, len(rows))
	for _, row := range rows {
		key := assetIdentityKey{
			policy: string(
				row[holdingRowPolicy].([]byte),
			), //nolint:forcetypeassert
			name: string(
				row[holdingRowName].([]byte),
			), //nolint:forcetypeassert
		}
		if _, ok := seen[key]; !ok {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	ids := make(map[assetIdentityKey]int64, len(keys))
	if err := resolveAssetIdentities(
		ctx, db, keys, ids, parameterLimit, false,
	); err != nil {
		return err
	}
	var missing []assetIdentityKey
	for _, key := range keys {
		if _, ok := ids[key]; !ok {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		// Writers that insert overlapping identities must take the unique
		// key's locks in one order, or two of them can wait on each other.
		slices.SortFunc(missing, func(a, b assetIdentityKey) int {
			return cmp.Or(
				strings.Compare(a.policy, b.policy),
				strings.Compare(a.name, b.name),
			)
		})
		if err := insertAssetIdentities(
			ctx, db, s, missing, parameterLimit,
		); err != nil {
			return err
		}
		// A concurrent writer may have created an identity this call's
		// insert skipped. On the engines with snapshot reads that row is
		// invisible to a plain select, so the second resolve locks.
		wrapped, wrappedOK := unwrapDialectQueryer(db)
		lock := wrappedOK && wrapped.dialect != "sqlite"
		if err := resolveAssetIdentities(
			ctx, db, missing, ids, parameterLimit, lock,
		); err != nil {
			return err
		}
	}
	type holding struct {
		utxo   any
		utxoID int64
		asset  int64
		amount any
	}
	holdings := make([]holding, 0, len(rows))
	for _, row := range rows {
		key := assetIdentityKey{
			policy: string(
				row[holdingRowPolicy].([]byte),
			), //nolint:forcetypeassert
			name: string(
				row[holdingRowName].([]byte),
			), //nolint:forcetypeassert
		}
		id, ok := ids[key]
		if !ok {
			return fmt.Errorf(
				"resolve asset identity %x/%x: not found after insert",
				key.policy, key.name,
			)
		}
		utxoID, _ := row[holdingRowUtxo].(int64)
		holdings = append(holdings, holding{
			utxo:   row[holdingRowUtxo],
			utxoID: utxoID,
			asset:  id,
			amount: row[holdingRowAmount],
		})
	}
	slices.SortStableFunc(holdings, func(a, b holding) int {
		if a.utxoID != b.utxoID {
			if a.utxoID < b.utxoID {
				return -1
			}
			return 1
		}
		switch {
		case a.asset < b.asset:
			return -1
		case a.asset > b.asset:
			return 1
		}
		return 0
	})
	const width = 4
	perStatement := max(1, parameterLimit/width)
	for start := 0; start < len(holdings); start += perStatement {
		end := min(start+perStatement, len(holdings))
		args := make([]any, 0, (end-start)*width)
		for _, item := range holdings[start:end] {
			args = append(args, item.utxo, item.asset, item.amount, item.utxo)
		}
		query := "-- name: InsertAssetHoldingBatch :exec\n" +
			"INSERT INTO asset_holding\n" +
			"(utxo_id, asset_id, amount, deleted_slot) VALUES " +
			strings.TrimSuffix(
				strings.Repeat(
					"(?, ?, ?, (SELECT u.deleted_slot FROM utxo AS u "+
						"WHERE u.id = ?)), ",
					end-start,
				), ", ",
			) +
			"\nON CONFLICT (utxo_id, asset_id) DO NOTHING"
		if err := s.execBatch(ctx, db, query, args...); err != nil {
			return fmt.Errorf("insert asset_holding rows: %w", err)
		}
	}
	return nil
}

// resolveAssetIdentities adds the id of each key that exists to ids. With lock
// set the select reads the latest committed identities, not the transaction's
// snapshot.
func resolveAssetIdentities(
	ctx context.Context,
	db queryer,
	keys []assetIdentityKey,
	ids map[assetIdentityKey]int64,
	parameterLimit int,
	lock bool,
) error {
	perStatement := max(1, parameterLimit/2)
	for start := 0; start < len(keys); start += perStatement {
		end := min(start+perStatement, len(keys))
		args := make([]any, 0, (end-start)*2)
		for _, key := range keys[start:end] {
			args = append(args, []byte(key.policy), []byte(key.name))
		}
		query := "-- name: ResolveAssetIdentityBatch :many\n" +
			"SELECT id, policy_id, name FROM asset_identity WHERE " +
			strings.TrimSuffix(
				strings.Repeat("(policy_id = ? AND name = ?) OR ", end-start),
				" OR ",
			)
		if lock {
			query += "\nFOR SHARE"
		}
		if err := func() error {
			rows, err := db.QueryContext(ctx, query, args...)
			if err != nil {
				return fmt.Errorf("resolve asset identities: %w", err)
			}
			defer rows.Close()
			for rows.Next() {
				var (
					id           int64
					policy, name []byte
				)
				if err := rows.Scan(&id, &policy, &name); err != nil {
					return fmt.Errorf("scan asset identity: %w", err)
				}
				ids[assetIdentityKey{
					policy: string(policy), name: string(name),
				}] = id
			}
			return rows.Err()
		}(); err != nil {
			return err
		}
	}
	return nil
}

func insertAssetIdentities(
	ctx context.Context,
	db queryer,
	s *Store,
	keys []assetIdentityKey,
	parameterLimit int,
) error {
	perStatement := max(1, parameterLimit/2)
	for start := 0; start < len(keys); start += perStatement {
		end := min(start+perStatement, len(keys))
		args := make([]any, 0, (end-start)*2)
		for _, key := range keys[start:end] {
			args = append(args, []byte(key.policy), []byte(key.name))
		}
		query := "-- name: InsertAssetIdentityBatch :exec\n" +
			"INSERT INTO asset_identity (policy_id, name) VALUES " +
			strings.TrimSuffix(strings.Repeat("(?, ?), ", end-start), ", ") +
			"\nON CONFLICT (policy_id, name) DO NOTHING"
		if err := s.execBatch(ctx, db, query, args...); err != nil {
			return fmt.Errorf("insert asset_identity rows: %w", err)
		}
	}
	return nil
}
