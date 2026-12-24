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

//nolint:gosec // SQL INTEGER mappings preserve the existing unsigned domain API.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Live asset reads select an asset's holdings through idx_asset_holding_asset_id
// and keep those whose output has no spend row, so they never read the utxo
// row of a holder.

func assetHolderGroups() string {
	return `
FROM asset_identity AS i
INNER JOIN asset_holding AS a ON a.asset_id = i.id
INNER JOIN utxo_address AS ua ON ua.utxo_id = a.utxo_id
INNER JOIN address AS ad ON ad.id = ua.address_id
WHERE i.policy_id = ? AND i.name = ? AND ` + liveUtxoOf("a.utxo_id") + `
GROUP BY ad.address`
}

func assetHolderAddressCheckQuery() string {
	return `
SELECT 1 FROM asset_identity AS i
INNER JOIN asset_holding AS a ON a.asset_id = i.id
LEFT JOIN utxo_address AS ua ON ua.utxo_id = a.utxo_id
WHERE i.policy_id = ? AND i.name = ? AND ` + liveUtxoOf("a.utxo_id") + `
  AND ua.utxo_id IS NULL
LIMIT 1`
}

// assetHolderPageQuery is the holder page statement: each holder address with
// its exact live total, ordered by that total and then by address.
func (s *Store) assetHolderPageQuery(descending bool) string {
	direction := orderDirection(descending)
	orderTerms := `quantity ` + direction
	if s.dialect.Name() == "sqlite" {
		// The SQLite aggregate yields unpadded decimal text, and holder totals
		// are never negative, so a shorter total is the smaller one.
		orderTerms = `LENGTH(quantity) ` + direction + `, quantity ` +
			direction
	}
	return `SELECT ad.address, ` + s.wideSumExpr("a.amount") +
		` AS quantity` + assetHolderGroups() + ` ORDER BY ` + orderTerms +
		`, ad.address ` + direction + ` LIMIT ? OFFSET ?`
}

func (s *Store) GetAssetHolders(
	query models.AssetHolderQuery,
	txn types.Txn,
) ([]models.AssetHolder, int, error) {
	if query.Limit <= 0 || query.Offset < 0 {
		return nil, 0, errors.New("asset holder page bounds must be positive")
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	args := []any{query.PolicyID, nonNilName(query.AssetName)}
	var missing int
	holderGroups := assetHolderGroups()
	err = db.QueryRowContext(ctx, s.dialect.Rebind(
		assetHolderAddressCheckQuery(),
	), args...).Scan(&missing)
	if err == nil {
		return nil, 0, errors.New("live UTxO address is unavailable")
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, 0, fmt.Errorf("check asset holder addresses: %w", err)
	}
	var total int
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		`SELECT COUNT(*) FROM (SELECT 1`+holderGroups+`) AS holders`,
	), args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count asset holders: %w", err)
	}
	if total == 0 || query.Offset >= total {
		return nil, total, nil
	}
	pageSQL := s.assetHolderPageQuery(query.Descending)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(pageSQL),
		query.PolicyID,
		nonNilName(query.AssetName),
		query.Limit,
		query.Offset,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("query asset holders: %w", err)
	}
	defer rows.Close()
	ret := make([]models.AssetHolder, 0, query.Limit)
	for rows.Next() {
		var holder models.AssetHolder
		var quantity string
		if err := rows.Scan(&holder.Address, &quantity); err != nil {
			return nil, 0, fmt.Errorf("scan asset holder: %w", err)
		}
		holder.Quantity, err = parseAssetQuantity(sql.NullString{
			String: quantity,
			Valid:  true,
		})
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, holder)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// AssetHeld reports whether any retained holding of the asset exists, live or
// spent and not yet pruned. An identity whose holdings are all gone does not
// count: the identity row outlives its holdings, so the answer comes from the
// holdings.
func (s *Store) AssetHeld(
	policyID lcommon.Blake2b224,
	assetName []byte,
	txn types.Txn,
) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	return s.operationalQueries(db).AssetHeld(
		ctx,
		sqlitequery.AssetHeldParams{
			PolicyID: policyID[:],
			Name:     nonNilName(assetName),
		},
	)
}

// PolicyHeld implements metadata.MetadataStore.
func (s *Store) PolicyHeld(policyID []byte, txn types.Txn) (bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return false, err
	}
	var held bool
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(`
SELECT EXISTS (
    SELECT 1
    FROM asset_identity i
    JOIN asset_holding h ON h.asset_id = i.id
    WHERE i.policy_id = ?
)`), policyID).Scan(&held); err != nil {
		return false, fmt.Errorf("check policy holdings: %w", err)
	}
	return held, nil
}

// assetQuantityQuery totals the live holdings of one asset with
// sumExpression, which reads h.amount.
func assetQuantityQuery(sumExpression string) string {
	return `
SELECT ` + sumExpression + `
FROM asset_identity AS i
INNER JOIN asset_holding AS h ON h.asset_id = i.id
WHERE i.policy_id = ? AND i.name = ? AND ` + liveUtxoOf("h.utxo_id") + `
  AND h.amount IS NOT NULL`
}

// assetQuantitySum is the dialect's arbitrary-precision aggregate over
// h.amount. A total can pass 64 bits even though every holding fits: an asset
// minted repeatedly up to the int64 mint bound is one.
func (s *Store) assetQuantitySum() string {
	return s.wideSumExpr("h.amount")
}

// parseAssetQuantity decodes a quantity total, treating NULL (no holding) as
// zero. The result is never nil.
func parseAssetQuantity(raw sql.NullString) (*big.Int, error) {
	total, err := parseNullBigInt("asset quantity", raw)
	if err != nil {
		return nil, err
	}
	if total.Sign() < 0 {
		return nil, fmt.Errorf("negative asset quantity %s", total)
	}
	return total, nil
}

// GetAssetQuantityByPolicyAndName sums the live holdings of an asset in the
// database, so one row crosses the driver however many UTxOs hold it. The scan
// runs under the transaction's context, so it stops when the caller's request
// does.
func (s *Store) GetAssetQuantityByPolicyAndName(
	policyID lcommon.Blake2b224,
	assetName []byte,
	txn types.Txn,
) (*big.Int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var raw sql.NullString
	err = db.QueryRowContext(ctx, s.dialect.Rebind(
		assetQuantityQuery(s.assetQuantitySum())),
		policyID[:], nonNilName(assetName),
	).Scan(&raw)
	if err != nil {
		return nil, err
	}
	return parseAssetQuantity(raw)
}

// GetAssetQuantitiesByPolicyAndName sums the live holdings of every asset in
// assets with one grouped statement per bind-parameter chunk, rather than one
// statement per asset. The result is aligned with assets; an asset with no
// live holding totals zero.
func (s *Store) GetAssetQuantitiesByPolicyAndName(
	assets []models.MintedAsset,
	txn types.Txn,
) ([]*big.Int, error) {
	ret := make([]*big.Int, len(assets))
	if len(assets) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// policy_id is a fixed 28 bytes, so policy || name is an unambiguous key.
	key := func(policyID, name []byte) string {
		return string(policyID) + string(name)
	}
	unique := make([]models.MintedAsset, 0, len(assets))
	seen := make(map[string]struct{}, len(assets))
	for _, asset := range assets {
		k := key(asset.PolicyId, asset.Name)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		unique = append(unique, asset)
	}
	// Each asset binds its policy ID and name.
	chunkSize := max(s.dialect.ParameterLimit()/2, 1)
	totals := make(map[string]*big.Int, len(unique))
	sum := s.assetQuantitySum()
	for start := 0; start < len(unique); start += chunkSize {
		chunk := unique[start:min(start+chunkSize, len(unique))]
		query, args := assetQuantitiesQuery(sum, chunk)
		if err := s.sumAssetQuantityChunk(
			ctx, db, query, args, totals, key,
		); err != nil {
			return nil, err
		}
	}
	for i, asset := range assets {
		total, ok := totals[key(asset.PolicyId, asset.Name)]
		if !ok {
			total = new(big.Int)
		}
		// Copy so a repeated asset does not share one mutable value.
		ret[i] = new(big.Int).Set(total)
	}
	return ret, nil
}

// assetQuantitiesQuery is the grouped quantity statement for assets, with
// its arguments, totalling each asset's live holdings with sumExpression.
// Grouping leads with h.asset_id: grouping by (policy_id, name) alone lets
// SQLite scan the asset_identity unique index for its order instead of
// searching it once per requested key.
func assetQuantitiesQuery(
	sumExpression string,
	assets []models.MintedAsset,
) (string, []any) {
	var where strings.Builder
	args := make([]any, 0, 2*len(assets))
	for i, asset := range assets {
		if i > 0 {
			where.WriteString(" OR ")
		}
		where.WriteString("(i.policy_id = ? AND i.name = ?)")
		args = append(args, asset.PolicyId, nonNilName(asset.Name))
	}
	return `
SELECT i.policy_id, i.name, ` + sumExpression + `
FROM asset_identity AS i
INNER JOIN asset_holding AS h ON h.asset_id = i.id
WHERE ` + liveUtxoOf("h.utxo_id") + ` AND h.amount IS NOT NULL
  AND (` + where.String() + `)
GROUP BY h.asset_id, i.policy_id, i.name`, args
}

// sumAssetQuantityChunk runs one grouped quantity statement and records each
// total in totals under key.
func (s *Store) sumAssetQuantityChunk(
	ctx context.Context,
	db queryer,
	query string,
	args []any,
	totals map[string]*big.Int,
	key func(policyID, name []byte) string,
) error {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var policyID, name []byte
		var raw sql.NullString
		if err := rows.Scan(&policyID, &name, &raw); err != nil {
			return err
		}
		total, err := parseAssetQuantity(raw)
		if err != nil {
			return err
		}
		totals[key(policyID, name)] = total
	}
	return rows.Err()
}

func (s *Store) GetAssetMintBurnInfo(
	policyID lcommon.Blake2b224,
	assetName []byte,
	txn types.Txn,
) ([]byte, int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	q := s.operationalQueries(db)
	name := nonNilName(assetName)
	row, err := q.GetAssetMintBurnInfo(
		ctx,
		sqlitequery.GetAssetMintBurnInfoParams{
			PolicyID:   policyID[:],
			Name:       name,
			PolicyID_2: policyID[:],
			Name_2:     name,
		},
	)
	if err != nil {
		return nil, 0, err
	}
	return row.InitialTxHash, int(row.EventCount), nil
}
