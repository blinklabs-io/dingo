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
	"fmt"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

func orderDirection(descending bool) string {
	if descending {
		return "DESC"
	}
	return "ASC"
}

// nonNilName keeps an empty asset name a real empty value: a nil slice binds
// as NULL, which matches no row, while the empty name is a legal asset name.
func nonNilName(name []byte) []byte {
	if name == nil {
		return []byte{}
	}
	return name
}

// ListMintedAssets implements metadata.MetadataStore. Assets are ordered by
// the position of their first recorded event (slot, then transaction index),
// with assets first minted by one transaction in policy ID then asset name
// order. Row ids are not used: rows written before canonical ordering hold
// one transaction's assets in arbitrary insertion order.
func (s *Store) ListMintedAssets(
	policyID []byte,
	limit int,
	offset int,
	descending bool,
	txn types.Txn,
) ([]models.MintedAsset, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	query := `SELECT i.policy_id, i.name FROM (` +
		`SELECT m.asset_id, MIN(m.slot) AS first_slot ` +
		`FROM asset_mint_burn AS m`
	args := []any{}
	if policyID != nil {
		query += ` WHERE m.asset_id IN (` +
			`SELECT id FROM asset_identity WHERE policy_id = ?)`
		args = append(args, policyID)
	}
	// The first event is the (slot, tx_index) pair minimum, so the
	// transaction index is the smallest one within the first slot. Folding
	// the pair into one integer overflows BIGINT once slots pass 2^31.
	dir := orderDirection(descending)
	query += ` GROUP BY m.asset_id) AS first_mint ` +
		`JOIN asset_identity AS i ON i.id = first_mint.asset_id ` +
		`ORDER BY first_mint.first_slot ` + dir + `, (` +
		`SELECT MIN(mint_event.tx_index) FROM asset_mint_burn AS mint_event ` +
		`WHERE mint_event.asset_id = first_mint.asset_id ` +
		`AND mint_event.slot = first_mint.first_slot) ` + dir +
		`, i.policy_id ` + dir + `, i.name ` + dir
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list minted assets: %w", err)
	}
	defer rows.Close()
	ret := []models.MintedAsset{}
	for rows.Next() {
		var asset models.MintedAsset
		if err := rows.Scan(&asset.PolicyId, &asset.Name); err != nil {
			return nil, fmt.Errorf("scan minted asset: %w", err)
		}
		ret = append(ret, asset)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list minted assets: %w", err)
	}
	return ret, nil
}

// CountMintedAssets implements metadata.MetadataStore.
func (s *Store) CountMintedAssets(
	policyID []byte,
	txn types.Txn,
) (int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query := `SELECT COUNT(*) FROM (SELECT 1 FROM asset_mint_burn AS m`
	args := []any{}
	if policyID != nil {
		query += ` WHERE m.asset_id IN (` +
			`SELECT id FROM asset_identity WHERE policy_id = ?)`
		args = append(args, policyID)
	}
	query += ` GROUP BY m.asset_id) AS minted`
	var count int
	if err := db.QueryRowContext(
		ctx, s.dialect.Rebind(query), args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count minted assets: %w", err)
	}
	return count, nil
}

// GetAssetMintBurnHistory implements metadata.MetadataStore.
func (s *Store) GetAssetMintBurnHistory(
	policyID lcommon.Blake2b224,
	assetName []byte,
	limit int,
	offset int,
	descending bool,
	txn types.Txn,
) ([]models.AssetMintBurn, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	dir := orderDirection(descending)
	query := `
SELECT t.hash, i.policy_id, i.name, m.slot, m.quantity, m.tx_index
FROM asset_identity AS i
JOIN asset_mint_burn AS m ON m.asset_id = i.id
JOIN "transaction" AS t ON t.id = m.transaction_id
WHERE i.policy_id = ? AND i.name = ?
ORDER BY m.slot ` + dir + `, m.tx_index ` + dir +
		`, m.transaction_id ` + dir
	query, args := addLimitOffset(
		query,
		[]any{policyID[:], nonNilName(assetName)},
		limit,
		offset,
	)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("get asset mint burn history: %w", err)
	}
	defer rows.Close()
	ret := []models.AssetMintBurn{}
	for rows.Next() {
		var (
			row      models.AssetMintBurn
			slot     int64
			quantity string
			txIndex  int64
		)
		if err := rows.Scan(
			&row.TxHash,
			&row.PolicyId,
			&row.Name,
			&slot,
			&quantity,
			&txIndex,
		); err != nil {
			return nil, fmt.Errorf("scan asset mint burn row: %w", err)
		}
		row.Slot, err = checkedUint64(slot)
		if err != nil {
			return nil, fmt.Errorf("asset mint burn slot: %w", err)
		}
		index, err := checkedUint64(txIndex)
		if err != nil || index > uint64(^uint32(0)) {
			return nil, fmt.Errorf(
				"asset mint burn tx index %d out of range", txIndex,
			)
		}
		row.TxIndex = uint32(index) // #nosec G115 -- range checked above
		row.Quantity = quantity
		// The fingerprint derives from the policy and name, so it is not
		// stored.
		row.Fingerprint = []byte(
			lcommon.NewAssetFingerprint(row.PolicyId, row.Name).String(),
		)
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get asset mint burn history: %w", err)
	}
	return ret, nil
}

// CountAssetMintBurnHistory implements metadata.MetadataStore.
func (s *Store) CountAssetMintBurnHistory(
	policyID lcommon.Blake2b224,
	assetName []byte,
	txn types.Txn,
) (int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var count int
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(
			`SELECT COUNT(*) FROM asset_identity AS i `+
				`JOIN asset_mint_burn AS m ON m.asset_id = i.id `+
				`WHERE i.policy_id = ? AND i.name = ?`,
		),
		policyID[:], nonNilName(assetName),
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count asset mint burn history: %w", err)
	}
	return count, nil
}

// assetTransactionsSource selects every transaction involving one asset as a
// derived table of (hash, block_hash, slot, block_index, id), with the range
// predicate applied by the caller. Each branch starts from an indexed asset
// or mint/burn lookup. Branches are UNIONed rather than OR-ed so that none
// loses its index and a transaction matching several branches appears once.
var assetTransactionsSource = `
SELECT t.hash AS hash, ` + appliedBlockHashSQL("a") + ` AS block_hash, a.slot AS slot,
       a.block_index AS block_index, t.id AS id
FROM "transaction" AS t
JOIN applied_transaction AS a ON a.tx_id = t.id
WHERE t.id IN (
    SELECT u.tx_id FROM asset_identity AS i
    JOIN asset_holding AS h ON h.asset_id = i.id
    JOIN utxo AS u ON u.id = h.utxo_id
    WHERE i.policy_id = ? AND i.name = ?
    UNION
    SELECT u.spent_at_tx_id FROM asset_identity AS i
    JOIN asset_holding AS h ON h.asset_id = i.id
    JOIN utxo AS u ON u.id = h.utxo_id
    WHERE i.policy_id = ? AND i.name = ? AND u.spent_at_tx_id IS NOT NULL
)
UNION
SELECT t.hash, ` + appliedBlockHashSQL("a") + `, a.slot, a.block_index, t.id
FROM "transaction" AS t
JOIN applied_transaction AS a ON a.tx_id = t.id
WHERE t.id IN (
    SELECT m.transaction_id FROM asset_identity AS i
    JOIN asset_mint_burn AS m ON m.asset_id = i.id
    WHERE i.policy_id = ? AND i.name = ?
)`

func assetTransactionsQuery(
	policyID lcommon.Blake2b224,
	assetName []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any, error) {
	name := nonNilName(assetName)
	args := make([]any, 0, 12)
	for range 3 {
		args = append(args, policyID[:], name)
	}
	predicate := ""
	if from != nil {
		slot, err := checkedInt64(from.Slot)
		if err != nil {
			return "", nil, err
		}
		predicate += ` AND (matched.slot > ? OR (matched.slot = ? AND COALESCE(matched.block_index, 0) >= ?))`
		args = append(args, slot, slot, from.TxIndex)
	}
	if to != nil {
		slot, err := checkedInt64(to.Slot)
		if err != nil {
			return "", nil, err
		}
		predicate += ` AND (matched.slot < ? OR (matched.slot = ? AND COALESCE(matched.block_index, 0) <= ?))`
		args = append(args, slot, slot, to.TxIndex)
	}
	return `(` + assetTransactionsSource + `) AS matched WHERE 1 = 1` + predicate,
		args, nil
}

// GetAssetTransactions implements metadata.MetadataStore.
func (s *Store) GetAssetTransactions(
	policyID lcommon.Blake2b224,
	assetName []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	limit int,
	offset int,
	descending bool,
	txn types.Txn,
) ([]models.Transaction, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	source, args, err := assetTransactionsQuery(policyID, assetName, from, to)
	if err != nil {
		return nil, fmt.Errorf("asset transactions range: %w", err)
	}
	dir := orderDirection(descending)
	query := `SELECT matched.hash, matched.block_hash, matched.slot,
       matched.block_index, matched.id FROM ` + source +
		` ORDER BY matched.slot ` + dir +
		`, COALESCE(matched.block_index, 0) ` + dir +
		`, matched.id ` + dir
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("get asset transactions: %w", err)
	}
	defer rows.Close()
	ret := []models.Transaction{}
	for rows.Next() {
		var (
			tx         models.Transaction
			slot       sql.NullInt64
			blockIndex sql.NullInt64
			id         int64
		)
		if err := rows.Scan(
			&tx.Hash, &tx.BlockHash, &slot, &blockIndex, &id,
		); err != nil {
			return nil, fmt.Errorf("scan asset transaction: %w", err)
		}
		tx.ID = uint(id) // #nosec G115 -- autoincrement ids are positive
		if slot.Valid {
			tx.Slot, err = checkedUint64(slot.Int64)
			if err != nil {
				return nil, fmt.Errorf("asset transaction slot: %w", err)
			}
		}
		if blockIndex.Valid {
			index, err := checkedUint64(blockIndex.Int64)
			if err != nil || index > uint64(^uint32(0)) {
				return nil, fmt.Errorf(
					"asset transaction block index %d out of range",
					blockIndex.Int64,
				)
			}
			tx.BlockIndex = uint32(index) // #nosec G115 -- range checked above
		}
		ret = append(ret, tx)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get asset transactions: %w", err)
	}
	return ret, nil
}

// CountAssetTransactions implements metadata.MetadataStore.
func (s *Store) CountAssetTransactions(
	policyID lcommon.Blake2b224,
	assetName []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) (int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	source, args, err := assetTransactionsQuery(policyID, assetName, from, to)
	if err != nil {
		return 0, fmt.Errorf("asset transactions range: %w", err)
	}
	var count int
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`SELECT COUNT(*) FROM `+source),
		args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count asset transactions: %w", err)
	}
	return count, nil
}
