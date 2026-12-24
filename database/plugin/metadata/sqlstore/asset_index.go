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
	"math"
	"math/big"
	"strconv"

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
// order. The pair is compared column by column, never folded into one
// integer, which overflows BIGINT once slots pass 2^31. The order is the
// column order of idx_minted_asset_first and idx_minted_asset_policy_first,
// so a page reads only its own index entries.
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
	query := `SELECT policy_id, name FROM minted_asset`
	args := []any{}
	// Under an equality on policy_id the order terms reduce to the policy's
	// own index order, so the policy is left out of ORDER BY there.
	dir := orderDirection(descending)
	order := ` ORDER BY first_slot ` + dir + `, first_tx_index ` + dir
	if policyID != nil {
		query += ` WHERE policy_id = ?`
		args = append(args, policyID)
	} else {
		order += `, policy_id ` + dir
	}
	query += order + `, name ` + dir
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
	query := `SELECT COUNT(*) FROM minted_asset`
	args := []any{}
	if policyID != nil {
		query += ` WHERE policy_id = ?`
		args = append(args, policyID)
	}
	var count int
	if err := db.QueryRowContext(
		ctx, s.dialect.Rebind(query), args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count minted assets: %w", err)
	}
	return count, nil
}

// slotRangeArgs binds the slots after afterSlot through throughSlot; a
// throughSlot past int64 is the open end of the range.
func slotRangeArgs(afterSlot, throughSlot uint64) (int64, int64, error) {
	after, err := checkedInt64(afterSlot)
	if err != nil {
		return 0, 0, err
	}
	through := int64(math.MaxInt64)
	if throughSlot < math.MaxInt64 {
		through = int64(throughSlot)
	}
	return after, through, nil
}

// CountMintedAssetsFirstIn implements metadata.MetadataStore. It reads the
// range of idx_minted_asset_first, so it costs the assets the range first
// minted rather than every asset.
func (s *Store) CountMintedAssetsFirstIn(
	afterSlot uint64,
	throughSlot uint64,
	txn types.Txn,
) (int, error) {
	if throughSlot <= afterSlot {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	after, through, err := slotRangeArgs(afterSlot, throughSlot)
	if err != nil {
		return 0, err
	}
	var count int
	if err := db.QueryRowContext(ctx, s.dialect.Rebind(
		`SELECT COUNT(*) FROM minted_asset WHERE first_slot > ? AND first_slot <= ?`,
	), after, through).Scan(&count); err != nil {
		return 0, fmt.Errorf("count minted assets in slot range: %w", err)
	}
	return count, nil
}

// assetHoldingAddedQuery and assetHoldingSpentQuery are the two reads of
// GetAssetHoldingChange: the holdings of outputs added in a slot range, and
// of outputs spent in one.
const (
	assetHoldingAddedQuery = `SELECT i.policy_id, i.name, h.amount
FROM utxo u
JOIN asset_holding h ON h.utxo_id = u.id
JOIN asset_identity i ON i.id = h.asset_id
WHERE u.added_slot > ? AND u.added_slot <= ? AND h.amount IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM utxo_spend sp WHERE sp.utxo_id = u.id AND sp.slot IS NULL
  )`
	assetHoldingSpentQuery = `SELECT i.policy_id, i.name, h.amount
FROM utxo_spend sp
JOIN asset_holding h ON h.utxo_id = sp.utxo_id
JOIN asset_identity i ON i.id = h.asset_id
WHERE sp.slot > ? AND sp.slot <= ? AND h.amount IS NOT NULL`
)

// GetAssetHoldingChange implements metadata.MetadataStore. The outputs come
// from idx_utxo_added_slot and the spends from idx_utxo_spend_slot, and each
// output's holdings from the asset_holding primary key, so the read costs the
// range's outputs and spends. A spend with no recorded slot, which the full
// quantity sum counts as spent, falls in no range, so an output carrying one
// is left out of the added side too.
func (s *Store) GetAssetHoldingChange(
	afterSlot uint64,
	throughSlot uint64,
	txn types.Txn,
) (map[string]*big.Int, error) {
	ret := make(map[string]*big.Int)
	if throughSlot <= afterSlot {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	after, through, err := slotRangeArgs(afterSlot, throughSlot)
	if err != nil {
		return nil, err
	}
	for _, read := range []struct {
		query string
		sign  int
	}{
		{assetHoldingAddedQuery, 1},
		{assetHoldingSpentQuery, -1},
	} {
		if err := func() error {
			rows, err := db.QueryContext(
				ctx, s.dialect.Rebind(read.query), after, through,
			)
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
				amount, err := parseAssetQuantity(raw)
				if err != nil {
					return err
				}
				if read.sign < 0 {
					amount.Neg(amount)
				}
				key := string(policyID) + string(name)
				if total, ok := ret[key]; ok {
					total.Add(total, amount)
				} else {
					ret[key] = amount
				}
			}
			return rows.Err()
		}(); err != nil {
			return nil, fmt.Errorf("read asset holding change: %w", err)
		}
	}
	return ret, nil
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

// GetAssetLatestMintTxWithMetadataLabel implements metadata.MetadataStore.
// quantity is a signed decimal string, so a mint is a value that is neither
// negative nor zero.
func (s *Store) GetAssetLatestMintTxWithMetadataLabel(
	policyID lcommon.Blake2b224,
	assetName []byte,
	label uint64,
	txn types.Txn,
) ([]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	var hash []byte
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`
SELECT t.hash
FROM asset_identity AS i
JOIN asset_mint_burn AS amb ON amb.asset_id = i.id
JOIN "transaction" AS t ON t.id = amb.transaction_id
JOIN transaction_metadata_label AS ml
  ON ml.transaction_id = t.id AND ml.label = ?
WHERE i.policy_id = ? AND i.name = ?
  AND amb.quantity NOT LIKE '-%' AND amb.quantity <> '0'
ORDER BY amb.slot DESC, amb.tx_index DESC, amb.transaction_id DESC
LIMIT 1`),
		strconv.FormatUint(label, 10),
		policyID[:],
		nonNilName(assetName),
	).Scan(&hash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get asset latest mint tx with label: %w", err)
	}
	return hash, nil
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
			`SELECT COUNT(*) FROM asset_mint_burn AS m
JOIN asset_identity AS i ON i.id = m.asset_id
WHERE i.policy_id = ? AND i.name = ?`,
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
    SELECT s.spender_tx_id FROM asset_identity AS i
    JOIN asset_holding AS h ON h.asset_id = i.id
    JOIN utxo_spend AS s ON s.utxo_id = h.utxo_id
    WHERE i.policy_id = ? AND i.name = ? AND s.spender_tx_id IS NOT NULL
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
