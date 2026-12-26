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

//nolint:gosec,sqlclosecheck // SQL INTEGER mappings preserve the unsigned domain API; cursors are explicitly closed before dependent queries.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	sqlitequery "github.com/blinklabs-io/dingo/database/plugin/metadata/sqlstore/internal/query/sqlite"
	"github.com/blinklabs-io/dingo/database/types"
)

// sqliteTransactionColumns and appliedTransactionFrom select a transaction
// the way every applied-transaction reader sees it: the identity row joined
// to its application row. An identity row with no application row, which an
// imported output's producer is until it is applied, is not a transaction
// here.
const (
	sqliteTransactionColumns = `t.hash, (SELECT bi.hash FROM block_identity AS bi
WHERE bi.id = a.block_id), a.metadata, a.slot,
a.type, t.id, a.fee, a.collateral_fee, a.ttl, a.block_index, a.valid`
	appliedTransactionFrom = `"transaction" AS t
JOIN applied_transaction AS a ON a.tx_id = t.id`
)

// transactionRow is one applied transaction as the readers select it.
type transactionRow struct {
	Hash          []byte
	BlockHash     []byte
	Metadata      []byte
	Slot          sql.NullInt64
	Type          sql.NullInt64
	ID            int64
	Fee           sql.NullString
	CollateralFee sql.NullString
	Ttl           sql.NullString
	BlockIndex    sql.NullInt64
	Valid         sql.NullBool
}

func (s *Store) GetTransactionByHash(
	hash []byte,
	txn types.Txn,
) (*models.Transaction, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	row, err := q.GetTransactionByHash(ctx, hash)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ret, err := s.transactionFromSQLite(transactionRow(row))
	if err != nil {
		return nil, err
	}
	if err := s.hydrateTransaction(ctx, db, ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) GetTransactionSlotByHash(
	hash []byte,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	q := s.operationalQueries(db)
	slot, err := q.GetTransactionSlotByHash(ctx, hash)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return uint64(slot.Int64), true, nil
}

func (s *Store) GetTransactionIDByHash(
	hash []byte,
	txn types.Txn,
) (uint, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	q := s.operationalQueries(db)
	id, err := q.GetTransactionIDByHash(ctx, hash)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return uint(id), true, nil
}

func (s *Store) GetTransactionMetadataByHash(
	hash []byte,
	txn types.Txn,
) ([]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	metadata, err := q.GetTransactionMetadataByHash(
		ctx,
		hash,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return s.resolvePayload(metadata)
}

func (s *Store) SumTransactionFeesInSlotRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (uint64, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	start, err := checkedInt64(startSlot)
	if err != nil {
		return 0, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return 0, err
	}
	query := `SELECT CASE WHEN tx.valid THEN tx.fee ELSE tx.collateral_fee END AS amount
FROM applied_transaction tx
WHERE tx.slot >= ? AND tx.slot <= ?
  AND NOT EXISTS (SELECT 1 FROM leios_transaction_context context WHERE context.transaction_id = tx.tx_id)
UNION ALL
SELECT CASE WHEN tx.valid THEN tx.fee ELSE tx.collateral_fee END
FROM leios_transaction_context context
JOIN applied_transaction tx ON tx.tx_id = context.transaction_id
WHERE context.slot >= ? AND context.slot <= ?`
	if s.dialect.Name() == "sqlite" {
		// Check each coin before summing; signed aggregation could hide a
		// corrupt negative row behind another transaction's positive fee.
		query = `-- name: SumTransactionFeesInSlotRangeAggregate :one
SELECT dingo_coin_sum(amount) FROM (` + query + `) AS fees`
	} else {
		query = "-- name: SumTransactionFeesInSlotRangeRows :many\n" + query
	}
	total, err := sumUint64Rows(ctx, db, s.dialect.Rebind(query),
		validInt64(start), validInt64(end), validInt64(start), validInt64(end))
	if err != nil {
		return 0, fmt.Errorf("sum transaction fees in slot range: %w", err)
	}
	return uint64(total), nil
}

func (s *Store) GetTransactionsByBlockHash(
	blockHash []byte,
	txn types.Txn,
) ([]models.Transaction, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	rows, err := q.GetTransactionsByBlockHash(
		ctx,
		blockHash,
	)
	if err != nil {
		return nil, fmt.Errorf("get txs by block %x: %w", blockHash, err)
	}
	converted := make([]transactionRow, len(rows))
	for i := range rows {
		converted[i] = transactionRow(rows[i])
	}
	ret, err := s.transactionsFromSQLite(converted)
	if err != nil {
		return nil, err
	}
	if err := s.hydrateTransactionSlice(ctx, db, ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func (s *Store) GetTransactionsByHashes(
	hashes [][]byte,
	txn types.Txn,
) ([]models.Transaction, error) {
	ret := []models.Transaction{}
	if len(hashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(hashes); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(hashes))
		chunk := hashes[start:end]
		args := make([]any, len(chunk))
		for i := range chunk {
			args[i] = chunk[i]
		}
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(
				`SELECT `+sqliteTransactionColumns+`
FROM `+appliedTransactionFrom+` WHERE t.hash IN (`+bindPlaceholders(len(chunk))+`)`,
			),
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf("get txs by hashes: %w", err)
		}
		for rows.Next() {
			row, err := scanSQLiteTransaction(rows)
			if err != nil {
				rows.Close()
				return nil, err
			}
			item, err := s.transactionFromSQLite(row)
			if err != nil {
				rows.Close()
				return nil, err
			}
			ret = append(ret, *item)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	if err := s.hydrateTransactionSlice(ctx, db, ret); err != nil {
		return nil, err
	}
	return ret, nil
}

// GetTransactionBlockHashes maps each applied transaction hash to the hash of
// the block that applied it. It reads two identity columns and none of the
// transaction's associations. A hash with no applied transaction is absent
// from the result.
func (s *Store) GetTransactionBlockHashes(
	hashes [][]byte,
	txn types.Txn,
) (map[string][]byte, error) {
	ret := make(map[string][]byte, len(hashes))
	if len(hashes) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	for start := 0; start < len(hashes); start += s.dialect.ParameterLimit() {
		end := min(start+s.dialect.ParameterLimit(), len(hashes))
		chunk := hashes[start:end]
		args := make([]any, len(chunk))
		for i := range chunk {
			args[i] = chunk[i]
		}
		rows, err := db.QueryContext(
			ctx,
			s.dialect.Rebind(
				`SELECT t.hash, bi.hash
FROM `+appliedTransactionFrom+`
LEFT JOIN block_identity AS bi ON bi.id = a.block_id
WHERE t.hash IN (`+bindPlaceholders(len(chunk))+`)`,
			),
			args...,
		)
		if err != nil {
			return nil, fmt.Errorf("get tx block hashes: %w", err)
		}
		for rows.Next() {
			var txHash, blockHash []byte
			if err := rows.Scan(&txHash, &blockHash); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan tx block hash: %w", err)
			}
			ret[string(txHash)] = blockHash
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

func (s *Store) GetTransactionHashesAfterSlot(
	slot uint64,
	txn types.Txn,
) ([][]byte, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	q := s.operationalQueries(db)
	value, err := checkedInt64(slot)
	if err != nil {
		return nil, err
	}
	ret, err := q.GetTransactionHashesAfterSlot(
		ctx,
		validInt64(value),
	)
	if err != nil {
		return nil, fmt.Errorf("query transaction hashes: %w", err)
	}
	return ret, nil
}

const countTransactionsByPaymentCredSQL = `
SELECT COUNT(DISTINCT transaction_id)
FROM address_transaction
WHERE payment_key_id = ` + credentialIDSubquery + ` AND payment_script = ?`

func (s *Store) CountTransactionsByPaymentCred(
	paymentKey []byte,
	paymentScript bool,
	txn types.Txn,
) (int, error) {
	if len(paymentKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var count int64
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(countTransactionsByPaymentCredSQL),
		paymentKey, paymentScript,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count txs by payment cred: %w", err)
	}
	return int(count), nil
}

func (s *Store) CountTransactionsByMetadataLabel(
	label uint64,
	txn types.Txn,
) (int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	q := s.operationalQueries(db)
	count, err := q.CountTransactionsByMetadataLabel(
		ctx,
		validString(strconv.FormatUint(label, 10)),
	)
	if err != nil {
		return 0, fmt.Errorf(
			"count txs by metadata label %d: %w",
			label,
			err,
		)
	}
	return int(count), nil
}

// Labels are stored as the decimal text of a uint64, without leading zeros,
// so ordering by length and then text is numeric order on every backend,
// including labels above the signed 64-bit range an integer cast would clamp.
const (
	listMetadataLabelCountsAscSQL = `
SELECT label, COUNT(*)
FROM transaction_metadata_label
GROUP BY label
ORDER BY LENGTH(label) ASC, label ASC`
	listMetadataLabelCountsDescSQL = `
SELECT label, COUNT(*)
FROM transaction_metadata_label
GROUP BY label
ORDER BY LENGTH(label) DESC, label DESC`
	countMetadataLabelsSQL = `
SELECT COUNT(DISTINCT label) FROM transaction_metadata_label`
)

func (s *Store) ListMetadataLabelCounts(
	limit int,
	offset int,
	descending bool,
	txn types.Txn,
) ([]models.MetadataLabelCount, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	query := listMetadataLabelCountsAscSQL
	if descending {
		query = listMetadataLabelCountsDescSQL
	}
	query, args := addLimitOffset(query, nil, limit, offset)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("list metadata label counts: %w", err)
	}
	defer rows.Close()
	ret := []models.MetadataLabelCount{}
	for rows.Next() {
		var (
			label string
			count int64
		)
		if err := rows.Scan(&label, &count); err != nil {
			return nil, fmt.Errorf("scan metadata label count: %w", err)
		}
		parsed, err := strconv.ParseUint(label, 10, 64)
		if err != nil {
			return nil, fmt.Errorf(
				"parse stored metadata label %q: %w",
				label,
				err,
			)
		}
		ret = append(ret, models.MetadataLabelCount{
			Label: parsed,
			Count: uint64(max(count, 0)),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list metadata label counts: %w", err)
	}
	return ret, nil
}

func (s *Store) CountMetadataLabels(txn types.Txn) (int, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var count int64
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(countMetadataLabelsSQL),
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count metadata labels: %w", err)
	}
	return int(count), nil
}

func (s *Store) CountTransactionsInSlotRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (int, error) {
	if endSlot < startSlot {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	q := s.operationalQueries(db)
	start, err := checkedInt64(startSlot)
	if err != nil {
		return 0, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return 0, err
	}
	count, err := q.CountTransactionsInSlotRange(
		ctx,
		sqlitequery.CountTransactionsInSlotRangeParams{
			Slot:   sql.NullInt64{Int64: start, Valid: true},
			Slot_2: sql.NullInt64{Int64: end, Valid: true},
		},
	)
	if err != nil {
		return 0, err
	}
	return int(count), nil
}

func (s *Store) GetBlockSlotRangeStats(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (metadata.SlotRangeStats, error) {
	if endSlot < startSlot {
		return metadata.SlotRangeStats{}, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return metadata.SlotRangeStats{}, err
	}
	q := s.operationalQueries(db)
	start, err := checkedInt64(startSlot)
	if err != nil {
		return metadata.SlotRangeStats{}, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return metadata.SlotRangeStats{}, err
	}
	row, err := q.GetBlockSlotRangeStats(
		ctx,
		sqlitequery.GetBlockSlotRangeStatsParams{
			Slot:   start,
			Slot_2: end,
		},
	)
	if err != nil {
		return metadata.SlotRangeStats{}, err
	}
	if row.Count == 0 {
		return metadata.SlotRangeStats{}, nil
	}
	return metadata.SlotRangeStats{
		Count:     int(row.Count),
		FirstSlot: uint64(row.FirstSlot),
		LastSlot:  uint64(row.LastSlot),
	}, nil
}

func (s *Store) DeleteAddressTransactionsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	q := s.operationalQueries(db)
	value, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if err := q.DeleteAddressTransactionsAfterSlot(
		ctx,
		validInt64(value),
	); err != nil {
		return fmt.Errorf("delete address transactions after slot: %w", err)
	}
	return nil
}

func (s *Store) DeleteTransactionMetadataLabelsAfterSlot(
	slot uint64,
	txn types.Txn,
) error {
	db, ctx, err := s.dbFromTxn(txn)
	if err != nil {
		return err
	}
	q := s.operationalQueries(db)
	value, err := checkedInt64(slot)
	if err != nil {
		return err
	}
	if err := q.DeleteTransactionMetadataLabelsAfterSlot(
		ctx,
		validInt64(value),
	); err != nil {
		return fmt.Errorf(
			"delete transaction metadata labels after slot %d: %w",
			slot,
			err,
		)
	}
	return nil
}

func (s *Store) CountTransactionsByAddress(
	paymentKey []byte,
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	predicate, args := addressTransactionPredicate(
		paymentKey,
		credentialTag,
		stakingKey,
	)
	if predicate == "" {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var count int64
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`
SELECT COUNT(DISTINCT transaction_id)
FROM address_transaction WHERE `+predicate),
		args...,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("count txs by address: %w", err)
	}
	return int(count), nil
}

// exactAddressTouchedTransactions lists the transactions whose outputs,
// collateral return, inputs or collateral include an output stored at the
// bound rendered address. A transaction that only references such an output
// is not one: db-sync's address history leaves reference inputs out. It
// binds that address exactAddressTouchedBinds times.
//
// The producers come from utxo_address.tx_id, the copy of utxo.tx_id every
// utxo_address writer stores with the row, so they are read from
// idx_utxo_address_order without visiting a utxo row. A collateral return's
// collateral_return_for_tx_id equals its tx_id, so the producers already
// include it.
const exactAddressTouchedTransactions = `
SELECT utxo_address.tx_id FROM utxo_address
WHERE utxo_address.address_id = ` + addressIDSubquery + `
  AND utxo_address.tx_id IS NOT NULL
UNION
SELECT s.spender_tx_id FROM utxo_address
JOIN utxo_spend AS s ON s.utxo_id = utxo_address.utxo_id
WHERE utxo_address.address_id = ` + addressIDSubquery + `
  AND s.spender_tx_id IS NOT NULL
UNION
SELECT edge.tx_id FROM utxo_address
JOIN utxo_collateral_edge AS edge ON edge.utxo_id = utxo_address.utxo_id
WHERE utxo_address.address_id = ` + addressIDSubquery + `
`

const exactAddressTouchedBinds = 3

// exactAddressTransactionRows selects the address_transaction candidates for
// the credential predicate that are applied and that touch an output stored at
// address, within the inclusive (slot, tx_index) range.
func exactAddressTransactionRows(
	predicate string,
	keyArgs []any,
	address []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any) {
	query := `address_transaction
WHERE ` + predicate
	args := append([]any{}, keyArgs...)
	if from != nil {
		query += " AND (slot, tx_index) >= (?, ?)"
		args = append(args, from.Slot, from.TxIndex)
	}
	if to != nil {
		query += " AND (slot, tx_index) <= (?, ?)"
		args = append(args, to.Slot, to.TxIndex)
	}
	query += `
  AND EXISTS (
    SELECT 1 FROM applied_transaction AS a
    WHERE a.tx_id = address_transaction.transaction_id
  )
  AND transaction_id IN (` + exactAddressTouchedTransactions + `
)`
	for range exactAddressTouchedBinds {
		args = append(args, address)
	}
	return query, args
}

// exactAddressTransactionCountQuery counts the exact-address candidates.
func exactAddressTransactionCountQuery(
	predicate string,
	keyArgs []any,
	address []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any) {
	rows, args := exactAddressTransactionRows(
		predicate, keyArgs, address, from, to,
	)
	return `SELECT COUNT(DISTINCT transaction_id) FROM ` + rows, args
}

func (s *Store) CountTransactionsByExactAddress(
	address []byte,
	paymentKey []byte,
	credentialTag uint8,
	stakingKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) (int, error) {
	predicate, keyArgs := addressTransactionPredicate(
		paymentKey,
		credentialTag,
		stakingKey,
	)
	if predicate == "" || len(address) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query, args := exactAddressTransactionCountQuery(
		predicate, keyArgs, address, from, to,
	)
	var count int64
	if err := db.QueryRowContext(
		ctx, s.dialect.Rebind(query), args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count txs by exact address: %w", err)
	}
	return int(count), nil
}

// GetTransactionsByExactAddress pages the transactions that
// CountTransactionsByExactAddress counts. The page is cut from the ordered
// candidate positions before any transaction is read, so a deep page costs an
// index walk to its offset rather than hydrating every earlier transaction.
func (s *Store) GetTransactionsByExactAddress(
	address []byte,
	paymentKey []byte,
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) ([]models.Transaction, error) {
	predicate, keyArgs := addressTransactionPredicate(
		paymentKey,
		credentialTag,
		stakingKey,
	)
	if predicate == "" || len(address) == 0 {
		return []models.Transaction{}, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, args := exactAddressTransactionRows(
		predicate, keyArgs, address, from, to,
	)
	query, args := pagedTransactionPositionsQuery(
		rows, args, order, limit, offset,
	)
	ret, err := s.queryTransactions(ctx, db, query, args)
	if err != nil {
		return nil, fmt.Errorf("get txs by exact address: %w", err)
	}
	return ret, nil
}

func (s *Store) GetTransactionsByAddress(
	paymentKey []byte,
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) ([]models.Transaction, error) {
	ret := []models.Transaction{}
	predicate, args := addressTransactionPredicate(
		paymentKey,
		credentialTag,
		stakingKey,
	)
	if predicate == "" {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	direction := "DESC"
	if strings.EqualFold(order, "asc") {
		direction = "ASC"
	}
	query := `SELECT ` + sqliteTransactionColumns + `
FROM ` + appliedTransactionFrom + `
WHERE t.id IN (
    SELECT DISTINCT transaction_id FROM address_transaction WHERE ` + predicate
	if from != nil {
		query += " AND (slot, tx_index) >= (?, ?)"
		args = append(args, from.Slot, from.TxIndex)
	}
	if to != nil {
		query += " AND (slot, tx_index) <= (?, ?)"
		args = append(args, to.Slot, to.TxIndex)
	}
	query += "\n)"
	query += `
ORDER BY a.slot ` + direction + `, a.block_index ` + direction + `,
         t.id ` + direction
	query, args = addLimitOffset(query, args, limit, offset)
	return s.queryTransactions(ctx, db, query, args)
}

// paymentKeyTransactionRows selects the address_transaction rows of a
// payment hash within the inclusive (slot, tx_index) range. It does not filter
// on payment_script: Blockfrost's payment-credential transaction listings
// match the hash whether addr_vkh or script names it. Every predicate is a
// column of idx_addr_tx_payment_position, so the rows are read from it alone.
func paymentKeyTransactionRows(
	paymentKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any) {
	query := `address_transaction WHERE payment_key_id = ` + credentialIDSubquery
	args := []any{paymentKey}
	if from != nil {
		query += " AND (slot, tx_index) >= (?, ?)"
		args = append(args, from.Slot, from.TxIndex)
	}
	if to != nil {
		query += " AND (slot, tx_index) <= (?, ?)"
		args = append(args, to.Slot, to.TxIndex)
	}
	return query, args
}

// CountTransactionsByPaymentKey counts distinct transaction ids. A row's
// transaction is always applied: rows are written with the application and
// removed with it (by slot on rollback, by transaction id on replay).
func (s *Store) CountTransactionsByPaymentKey(
	paymentKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) (int, error) {
	if len(paymentKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	rows, args := paymentKeyTransactionRows(paymentKey, from, to)
	var count int64
	if err := db.QueryRowContext(
		ctx,
		s.dialect.Rebind(`SELECT COUNT(DISTINCT transaction_id) FROM `+rows),
		args...,
	).Scan(&count); err != nil {
		return 0, fmt.Errorf("count txs by payment key: %w", err)
	}
	return int(count), nil
}

// pagedTransactionPositionsQuery pages the distinct
// (slot, tx_index, transaction_id) of the address_transaction rows selected
// by rows in index order before joining the transactions, so a page reads the
// index up to its offset plus limit and sorts nothing. A transaction with
// several rows (one per address form or input) has the same position in each,
// so DISTINCT over the ordered key lists it once. order is "asc" or anything
// else for descending.
func pagedTransactionPositionsQuery(
	rows string,
	args []any,
	order string,
	limit int,
	offset int,
) (string, []any) {
	direction := "DESC"
	if strings.EqualFold(order, "asc") {
		direction = "ASC"
	}
	query, args := addLimitOffset(`SELECT `+sqliteTransactionColumns+`
FROM (
    SELECT DISTINCT slot, tx_index, transaction_id FROM `+rows+`
    ORDER BY slot `+direction+`, tx_index `+direction+`,
             transaction_id `+direction, args, limit, offset)
	query += `
) AS p
JOIN "transaction" AS t ON t.id = p.transaction_id
JOIN applied_transaction AS a ON a.tx_id = t.id
ORDER BY p.slot ` + direction + `, p.tx_index ` + direction + `,
         p.transaction_id ` + direction
	return query, args
}

func (s *Store) GetTransactionsByPaymentKey(
	paymentKey []byte,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) ([]models.Transaction, error) {
	if len(paymentKey) == 0 {
		return []models.Transaction{}, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	rows, args := paymentKeyTransactionRows(paymentKey, from, to)
	query, args := pagedTransactionPositionsQuery(
		rows, args, order, limit, offset,
	)
	ret, err := s.queryTransactions(ctx, db, query, args)
	if err != nil {
		return nil, fmt.Errorf("get txs by payment key: %w", err)
	}
	return ret, nil
}

// metadataLabelPageQuery drives from the label rows so the
// (label, slot, transaction_id) index supplies slot order and the page stops
// early. Ordering by the transaction's own slot instead would sort every
// transaction with the label. A label row's slot equals its transaction's
// slot, and (transaction_id, label) is unique, so this returns the same rows
// as an IN subquery.
func metadataLabelPageQuery(direction string) string {
	return `SELECT ` + sqliteTransactionColumns + `
FROM transaction_metadata_label AS ml
JOIN "transaction" AS t ON t.id = ml.transaction_id
JOIN applied_transaction AS a ON a.tx_id = t.id
WHERE ml.label = ?
ORDER BY ml.slot ` + direction + `, a.block_index ` + direction + `,
         t.id ` + direction
}

func (s *Store) GetTransactionsByMetadataLabel(
	label uint64,
	limit int,
	offset int,
	descending bool,
	txn types.Txn,
) ([]models.Transaction, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	direction := "ASC"
	if descending {
		direction = "DESC"
	}
	query := metadataLabelPageQuery(direction)
	args := []any{strconv.FormatUint(label, 10)}
	query, args = addLimitOffset(query, args, limit, offset)
	ret, err := s.queryTransactions(ctx, db, query, args)
	if err != nil {
		return nil, fmt.Errorf("get txs by metadata label %d: %w", label, err)
	}
	return ret, nil
}

// GetAddressesByCredential lists the payment credentials paired with a stake
// credential in the order db-sync's Blockfrost query lists an account's
// addresses: by the first output that paid each one, that is by slot,
// transaction position in the block, then output index. An address enters
// address_transaction through an output before any input can spend it, so
// its earliest row is the transaction of that first output.
func (s *Store) GetAddressesByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.AddressTransaction, error) {
	ret := []models.AddressTransaction{}
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	// A payment credential is a hash and its kind: Blockfrost lists a hash
	// paid both as a key and as a script as two addresses. The innermost
	// grouping finds each credential's first slot, the second keeps the
	// lowest tx_index there, and the third its first row in that
	// transaction. Only then does each credential probe its first
	// transaction's outputs through utxo's (tx_id, output_idx) index, for
	// the output index that orders credentials first paid by one
	// transaction.
	direction := orderDirectionFromString(order)
	query := `
SELECT q.id, ` + paymentKeyHashExpr("q") + `, q.transaction_id, q.slot,
       q.tx_index, CASE WHEN q.payment_script THEN 1 ELSE 0 END
FROM (
  SELECT p.id, p.payment_key_id, p.payment_script, p.transaction_id, p.slot,
         p.tx_index,
         (SELECT MIN(u.output_idx) FROM utxo u
          WHERE u.tx_id = p.transaction_id AND u.credential_tag = ?
            AND u.staking_key_id = ` + credentialIDSubquery + `
            AND u.payment_key_id = p.payment_key_id
            AND u.payment_script = p.payment_script
         ) AS first_output
  FROM (
    SELECT f.payment_key_id, f.payment_script, f.slot, f.tx_index,
           MIN(a.id) AS id, MIN(a.transaction_id) AS transaction_id
    FROM (
      SELECT g.payment_key_id, g.payment_script, g.slot,
             MIN(b.tx_index) AS tx_index
      FROM (
        SELECT payment_key_id, payment_script, MIN(slot) AS slot
        FROM address_transaction
        WHERE credential_tag = ? AND staking_key_id = ` + credentialIDSubquery + `
          AND payment_key_id IS NOT NULL
        GROUP BY payment_key_id, payment_script
      ) g
      JOIN address_transaction b
        ON b.credential_tag = ?
       AND b.staking_key_id = ` + credentialIDSubquery + `
       AND b.slot = g.slot AND b.payment_key_id = g.payment_key_id
       AND b.payment_script = g.payment_script
      GROUP BY g.payment_key_id, g.payment_script, g.slot
    ) f
    JOIN address_transaction a
      ON a.credential_tag = ?
     AND a.staking_key_id = ` + credentialIDSubquery + `
     AND a.slot = f.slot AND a.tx_index = f.tx_index
     AND a.payment_key_id = f.payment_key_id
     AND a.payment_script = f.payment_script
    GROUP BY f.payment_key_id, f.payment_script, f.slot, f.tx_index
  ) p
) q
ORDER BY q.slot ` + direction + `, q.tx_index ` + direction +
		`, COALESCE(q.first_output, 0) ` + direction +
		`, ` + paymentKeyHashExpr("q") + ` ` + direction +
		`, CASE WHEN q.payment_script THEN 1 ELSE 0 END ` + direction
	args := make([]any, 0, 10)
	for range 4 {
		args = append(args, credentialTag, stakingKey)
	}
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("get addresses by stake credential: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			row           models.AddressTransaction
			paymentScript int64
		)
		if err := rows.Scan(
			&row.ID, &row.PaymentKey, &row.TransactionID, &row.Slot,
			&row.TxIndex, &paymentScript,
		); err != nil {
			return nil, fmt.Errorf(
				"get addresses by stake credential: %w", err,
			)
		}
		row.PaymentScript = paymentScript != 0
		row.CredentialTag = credentialTag
		row.StakingKey = stakingKey
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("get addresses by stake credential: %w", err)
	}
	return ret, nil
}

func (s *Store) CountAddressesByCredential(
	credentialTag uint8,
	stakingKey []byte,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	var count int64
	err = db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM (
  SELECT DISTINCT payment_key_id, payment_script
  FROM address_transaction
  WHERE credential_tag = ? AND staking_key_id = `+credentialIDSubquery+`
    AND payment_key_id IS NOT NULL
) d`,
		credentialTag,
		stakingKey,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf(
			"count addresses by stake credential: %w",
			err,
		)
	}
	return int(count), nil
}

func (s *Store) GetAddressTransactionsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	limit int,
	offset int,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) ([]models.AccountTransactionAssociationRow, error) {
	ret := make([]models.AccountTransactionAssociationRow, 0)
	if len(stakingKey) == 0 {
		return ret, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	query, args := accountTransactionsQuery(
		credentialTag, stakingKey, order, from, to,
	)
	query, args = addLimitOffset(query, args, limit, offset)
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf(
			"get address transactions by credential: %w",
			err,
		)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			row     models.AccountTransactionAssociationRow
			txSlot  int64
			txIndex int64
		)
		if err := rows.Scan(
			&row.PaymentKey,
			&row.PaymentScript,
			&row.TxHash,
			&txSlot,
			&txIndex,
			&row.BlockHash,
		); err != nil {
			return nil, err
		}
		row.TxSlot = uint64(txSlot)
		row.TxIndex = uint32(txIndex)
		ret = append(ret, row)
	}
	return ret, rows.Err()
}

func (s *Store) CountAddressTransactionsByCredential(
	credentialTag uint8,
	stakingKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
	txn types.Txn,
) (int, error) {
	if len(stakingKey) == 0 {
		return 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, err
	}
	query, args := addressTransactionRangeQuery(
		credentialTag,
		stakingKey,
		from,
		to,
	)
	var count int
	err = db.QueryRowContext(
		ctx,
		s.dialect.Rebind(
			"SELECT COUNT(*) FROM ("+query+") address_transaction_range",
		),
		args...,
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf(
			"count address transactions by credential: %w",
			err,
		)
	}
	return count, nil
}

// accountTransactionsQuery returns the unpaged query for an account's
// address-transaction rows in Blockfrost order.
func accountTransactionsQuery(
	credentialTag uint8,
	stakingKey []byte,
	order string,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any) {
	direction := "DESC"
	if strings.EqualFold(order, "asc") {
		direction = "ASC"
	}
	// Blockfrost orders the addresses of one transaction by db-sync's
	// address id, that is by when each address was first paid: its first
	// association row, then its output index in that transaction for
	// addresses first paid together. A key and a script payment credential
	// sharing hash bytes are distinct addresses, so payment_script is part of
	// the address throughout. Rows written before payment_script existed
	// hold NULL there, and the account's rows group NULLs together as one
	// address, so the address comparisons match NULL to NULL. The output-index
	// lookup keeps plain equality: a NULL never matches an output there and
	// orders as output 0.
	//
	// Those keys belong to the address, not the row, so address_order
	// computes them once per address of the account, over its whole history:
	// a range bound cannot change a retained row's first appearance, which is
	// never later than the row. Its GROUP BY keeps the planner from inlining
	// it into the row loop, which would recompute the lookups for every row.
	// The page then reads the account's rows in (slot, tx_index) order on
	// idx_addr_tx_stake_position and sorts only the rows of one position, so
	// it stops after its offset plus its limit instead of ordering the whole
	// history. The first-row lookups seek the stake index by slot and match
	// the address inside the aggregate: an equality on payment_key lets the
	// planner probe idx_addr_tx_payment_position, which for a script payment
	// key reads every account staking under it. The output-index lookup
	// filters utxo on tx_id alone for the same reason.
	query := `
WITH first_slots AS (
  SELECT payment_key_id, payment_script, MIN(slot) AS first_slot
  FROM address_transaction
  WHERE credential_tag = ? AND staking_key_id = ` + credentialIDSubquery + `
  GROUP BY payment_key_id, payment_script
), first_positions AS (
  SELECT g.payment_key_id, g.payment_script, g.first_slot,
         (SELECT MIN(CASE WHEN ` + sameAddressSQL("b", "g") + `
                     THEN b.tx_index END)
          FROM address_transaction b
          WHERE b.credential_tag = ? AND b.staking_key_id = ` + credentialIDSubquery + `
            AND b.slot = g.first_slot) AS first_tx_index
  FROM first_slots g
), first_seen AS (
  SELECT f.payment_key_id, f.payment_script, f.first_slot, f.first_tx_index,
         (SELECT MIN(CASE WHEN ` + sameAddressSQL("c", "f") + `
                           AND c.tx_index = f.first_tx_index
                     THEN c.transaction_id END)
          FROM address_transaction c
          WHERE c.credential_tag = ? AND c.staking_key_id = ` + credentialIDSubquery + `
            AND c.slot = f.first_slot) AS first_tx_id
  FROM first_positions f
), address_order AS (
  SELECT s.payment_key_id, s.payment_script, s.first_slot, s.first_tx_index,
         COALESCE((SELECT MIN(CASE WHEN u.credential_tag = ?
                                AND u.staking_key_id = ` + credentialIDSubquery + `
                                AND u.payment_key_id = s.payment_key_id
                                AND u.payment_script = s.payment_script
                              THEN u.output_idx END)
                   FROM utxo u WHERE u.tx_id = s.first_tx_id), 0)
           AS first_output,
         ` + addressNullCodeSQL("s") + ` AS null_code
  FROM first_seen s
  GROUP BY s.payment_key_id, s.payment_script, s.first_slot, s.first_tx_index,
           s.first_tx_id
)
SELECT ` + paymentKeyHashExpr("at") + ` AS payment_key, at.payment_script, th.hash, at.slot, at.tx_index, ` +
		appliedBlockHashSQL("tx") + `
FROM address_transaction at
JOIN address_order ao ON ao.null_code = ` + addressNullCodeSQL("at") + `
 AND (ao.payment_key_id = at.payment_key_id OR ao.payment_key_id IS NULL)
 AND (ao.payment_script = at.payment_script OR ao.payment_script IS NULL)
JOIN "transaction" th ON th.id = at.transaction_id
JOIN applied_transaction tx ON tx.tx_id = th.id
WHERE at.credential_tag = ? AND at.staking_key_id = ` + credentialIDSubquery
	args := make([]any, 0, 14)
	for range 5 {
		args = append(args, credentialTag, stakingKey)
	}
	if from != nil {
		query += " AND (at.slot, at.tx_index) >= (?, ?)"
		args = append(args, from.Slot, from.TxIndex)
	}
	if to != nil {
		query += " AND (at.slot, at.tx_index) <= (?, ?)"
		args = append(args, to.Slot, to.TxIndex)
	}
	query += `
ORDER BY at.slot ` + direction + `, at.tx_index ` + direction +
		`, ao.first_slot ` + direction + `, ao.first_tx_index ` + direction +
		`, ao.first_output ` + direction + `, ` + paymentKeyHashExpr("at") + ` ` + direction +
		`, at.payment_script ` + direction
	return query, args
}

// sameAddressSQL compares the payment_key_id and payment_script of two row
// aliases, a NULL matching a NULL as it does within one GROUP BY group.
func sameAddressSQL(a, b string) string {
	return `(` + a + `.payment_key_id = ` + b + `.payment_key_id
       OR (` + a + `.payment_key_id IS NULL AND ` + b + `.payment_key_id IS NULL))
   AND (` + a + `.payment_script = ` + b + `.payment_script
       OR (` + a + `.payment_script IS NULL AND ` + b + `.payment_script IS NULL))`
}

// addressNullCodeSQL encodes which of an alias's payment_key_id and
// payment_script are NULL. Equal codes leave only the non-NULL columns to
// compare, and the equality lets the planner index the small address_order
// result once instead of re-reading it for every row.
func addressNullCodeSQL(alias string) string {
	return `(CASE WHEN ` + alias + `.payment_key_id IS NULL THEN 1 ELSE 0 END
          + CASE WHEN ` + alias + `.payment_script IS NULL THEN 2 ELSE 0 END)`
}

func addressTransactionRangeQuery(
	credentialTag uint8,
	stakingKey []byte,
	from *models.AddressTransactionPosition,
	to *models.AddressTransactionPosition,
) (string, []any) {
	query := `
SELECT ` + paymentKeyHashExpr("at") + ` AS payment_key,
       th.hash, at.slot, at.tx_index, ` +
		appliedBlockHashSQL("tx") + `
FROM address_transaction at
JOIN "transaction" th ON th.id = at.transaction_id
JOIN applied_transaction tx ON tx.tx_id = th.id
WHERE at.credential_tag = ? AND at.staking_key_id = ` + credentialIDSubquery
	args := []any{credentialTag, stakingKey}
	if from != nil {
		query += " AND (at.slot, at.tx_index) >= (?, ?)"
		args = append(args, from.Slot, from.TxIndex)
	}
	if to != nil {
		query += " AND (at.slot, at.tx_index) <= (?, ?)"
		args = append(args, to.Slot, to.TxIndex)
	}
	return query, args
}

func (s *Store) queryTransactions(
	ctx context.Context,
	db queryer,
	query string,
	args []any,
) ([]models.Transaction, error) {
	rows, err := db.QueryContext(
		ctx,
		s.dialect.Rebind(query),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ret := []models.Transaction{}
	for rows.Next() {
		row, err := scanSQLiteTransaction(rows)
		if err != nil {
			return nil, err
		}
		item, err := s.transactionFromSQLite(row)
		if err != nil {
			return nil, err
		}
		ret = append(ret, *item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := s.hydrateTransactionSlice(ctx, db, ret); err != nil {
		return nil, err
	}
	return ret, nil
}

func addressTransactionPredicate(
	paymentKey []byte,
	credentialTag uint8,
	stakingKey []byte,
) (string, []any) {
	switch {
	case len(paymentKey) > 0 && len(stakingKey) > 0:
		return "payment_key_id = " + credentialIDSubquery +
				" AND credential_tag = ? AND staking_key_id = " +
				credentialIDSubquery,
			[]any{paymentKey, credentialTag, stakingKey}
	case len(paymentKey) > 0:
		return "payment_key_id = " + credentialIDSubquery +
				" AND staking_key_id IS NULL",
			[]any{
				paymentKey,
			}
	case len(stakingKey) > 0:
		return "credential_tag = ? AND staking_key_id = " +
				credentialIDSubquery,
			[]any{credentialTag, stakingKey}
	default:
		return "", nil
	}
}

func (s *Store) transactionsFromSQLite(
	rows []transactionRow,
) ([]models.Transaction, error) {
	ret := make([]models.Transaction, len(rows))
	for i := range rows {
		item, err := s.transactionFromSQLite(rows[i])
		if err != nil {
			return nil, err
		}
		ret[i] = *item
	}
	return ret, nil
}

func (s *Store) transactionFromSQLite(
	row transactionRow,
) (*models.Transaction, error) {
	metadata, err := s.resolvePayload(row.Metadata)
	if err != nil {
		return nil, fmt.Errorf("transaction metadata: %w", err)
	}
	fee, err := parseNullUint64("transaction fee", row.Fee)
	if err != nil {
		return nil, err
	}
	collateralFee, err := parseNullUint64(
		"transaction collateral fee",
		row.CollateralFee,
	)
	if err != nil {
		return nil, err
	}
	ttl, err := parseNullUint64("transaction ttl", row.Ttl)
	if err != nil {
		return nil, err
	}
	return &models.Transaction{
		PlutusData:      []models.PlutusData{},
		Certificates:    []models.Certificate{},
		Outputs:         []models.Utxo{},
		Hash:            row.Hash,
		Collateral:      []models.Utxo{},
		BlockHash:       row.BlockHash,
		KeyWitnesses:    []models.KeyWitness{},
		WitnessScripts:  []models.WitnessScripts{},
		Inputs:          []models.Utxo{},
		Redeemers:       []models.Redeemer{},
		ReferenceInputs: []models.Utxo{},
		Metadata:        metadata,
		Slot:            uint64(row.Slot.Int64),
		Type:            int(row.Type.Int64),
		ID:              uint(row.ID),
		Fee:             types.Uint64(fee),
		CollateralFee:   types.Uint64(collateralFee),
		TTL:             types.Uint64(ttl),
		BlockIndex:      uint32(row.BlockIndex.Int64),
		Valid:           row.Valid.Bool,
	}, nil
}

func scanSQLiteTransaction(
	rows *sql.Rows,
) (transactionRow, error) {
	var row transactionRow
	err := rows.Scan(
		&row.Hash,
		&row.BlockHash,
		&row.Metadata,
		&row.Slot,
		&row.Type,
		&row.ID,
		&row.Fee,
		&row.CollateralFee,
		&row.Ttl,
		&row.BlockIndex,
		&row.Valid,
	)
	return row, err
}

func parseNullUint64(name string, value sql.NullString) (uint64, error) {
	if !value.Valid || value.String == "" {
		return 0, nil
	}
	return parseUint64(name, value.String)
}

// parseNullableUint64 decodes a decimal TEXT column that distinguishes an
// absent value from zero, returning nil for SQL NULL instead of collapsing it
// to zero the way parseNullUint64 does. Use it wherever a stored zero and an
// unknown value are different answers -- a registration deposit of NULL must
// fall back to the current KeyDeposit in value conservation, while a recorded
// zero must be refunded as zero.
func parseNullableUint64(name string, value sql.NullString) (*uint64, error) {
	if !value.Valid || value.String == "" {
		return nil, nil
	}
	parsed, err := parseUint64(name, value.String)
	if err != nil {
		return nil, err
	}
	return &parsed, nil
}
