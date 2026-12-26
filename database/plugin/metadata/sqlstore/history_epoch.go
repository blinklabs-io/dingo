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

//nolint:rowserrcheck,sqlclosecheck // Cursors are explicitly closed and close errors are propagated before dependent queries.
package sqlstore

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// orderDirectionFromString normalizes a pagination order to an SQL keyword. Anything
// but "desc" sorts ascending, so a caller cannot inject a clause through it.
func orderDirectionFromString(order string) string {
	if strings.EqualFold(order, "desc") {
		return "DESC"
	}
	return "ASC"
}

// SumTransactionOutputsInSlotRange totals the lovelace each transaction in
// the slot range put on chain: the outputs of a valid transaction, or the
// collateral return of a phase-2 invalid one. A Leios closure transaction is
// stored at its certifying block's slot but counts at the slot it executes
// in (leios_transaction_context), as SumTransactionFeesInSlotRange counts its
// fee, so an epoch's outputs and fees cover the same transactions. Output flow
// has no supply bound: the same lovelace can be transferred repeatedly.
func (s *Store) SumTransactionOutputsInSlotRange(
	startSlot uint64,
	endSlot uint64,
	txn types.Txn,
) (*big.Int, error) {
	if endSlot < startSlot {
		return new(big.Int), nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	start, err := checkedInt64(startSlot)
	if err != nil {
		return nil, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return nil, err
	}
	total := new(big.Int)
	for _, collateral := range []bool{false, true} {
		value, err := s.sumWide(
			ctx,
			db,
			s.transactionOutputRangeQuery(collateral),
			start,
			end,
			start,
			end,
		)
		if err != nil {
			return nil, fmt.Errorf(
				"sum transaction outputs in slot range: %w",
				err,
			)
		}
		if value.Sign() < 0 {
			return nil, errors.New("transaction output sum is negative")
		}
		total.Add(total, value)
	}
	return total, nil
}

// The range predicates must select transactions before their output rows.
// COALESCE(context.slot, tx.slot) hides both range indexes and scans history.
// CROSS JOIN fixes that loop order on SQLite; INDEXED BY also protects sparse
// collateral lookups when statistics mostly describe NULL foreign keys.
func (s *Store) transactionOutputRangeQuery(collateral bool) string {
	name, column, valid := "SumValidTransactionOutputsInSlotRange", "tx_id", "TRUE"
	regular := " AND u.collateral_return_for_tx_id IS NULL"
	if collateral {
		regular = ""
		name, column, valid = "SumCollateralReturnsInSlotRange", "collateral_return_for_tx_id", "FALSE"
	}
	outputs := "utxo u"
	if collateral && s.dialect.Name() == "sqlite" {
		outputs += " INDEXED BY idx_utxo_" + column
	}
	return fmt.Sprintf(`-- name: %s :one
SELECT %s FROM (
 SELECT u.amount
 FROM applied_transaction tx CROSS JOIN %s
 WHERE tx.slot >= ? AND tx.slot <= ? AND tx.valid = %s
  AND u.%s = tx.tx_id%s
  AND NOT EXISTS (SELECT 1 FROM leios_transaction_context lc WHERE lc.transaction_id = tx.tx_id)
 UNION ALL
 SELECT u.amount
 FROM leios_transaction_context lc CROSS JOIN applied_transaction tx CROSS JOIN %s
 WHERE lc.slot >= ? AND lc.slot <= ? AND tx.valid = %s
  AND tx.tx_id = lc.transaction_id AND u.%s = tx.tx_id%s
) AS output_amounts`, name, s.wideSumExpr("amount"), outputs, valid, column, regular, outputs, valid, column, regular)
}

func (s *Store) GetBlockHashesInSlotRange(
	startSlot uint64,
	endSlot uint64,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([][]byte, int, error) {
	return s.blockHashesInSlotRange(
		"", "bn.slot", nil, startSlot, endSlot, limit, offset, order, txn,
	)
}

// poolBlocksJoin narrows block_nonce to the blocks a pool forged.
const poolBlocksJoin = "JOIN pool_opcert_sequence pos " +
	"ON pos.slot = bn.slot AND pos.pool_key_id = " + credentialIDSubquery

func (s *Store) GetPoolBlockHashesInSlotRange(
	poolKeyHash []byte,
	startSlot uint64,
	endSlot uint64,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([][]byte, int, error) {
	if len(poolKeyHash) == 0 {
		return [][]byte{}, 0, nil
	}
	return s.blockHashesInSlotRange(
		poolBlocksJoin,
		"pos.slot",
		[]any{poolKeyHash},
		startSlot,
		endSlot,
		limit,
		offset,
		order,
		txn,
	)
}

func (s *Store) GetEarliestNonCheckpointBlockSlot(
	fromSlot uint64,
	txn types.Txn,
) (uint64, bool, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return 0, false, err
	}
	from, err := checkedInt64(fromSlot)
	if err != nil {
		return 0, false, err
	}
	var slot sql.NullInt64
	if err := db.QueryRowContext(
		ctx,
		"SELECT MIN(slot) FROM block_nonce WHERE slot >= ? AND is_checkpoint = FALSE",
		from,
	).Scan(&slot); err != nil {
		return 0, false, fmt.Errorf("earliest non-checkpoint block: %w", err)
	}
	if !slot.Valid {
		return 0, false, nil
	}
	ret, err := checkedUint64(slot.Int64)
	if err != nil {
		return 0, false, err
	}
	return ret, true, nil
}

// blockHashesInSlotRangeQueries returns the count and page statements over
// block_nonce rows in an inclusive slot range, narrowed by join. slotColumn
// is the slot the join drives from: the join equates it with bn.slot, and
// ordering by the driving index's own column lets the page stop at its limit
// instead of sorting every joined row; only blocks sharing a slot are sorted
// by id.
func blockHashesInSlotRangeQueries(
	join string,
	slotColumn string,
	dir string,
) (string, string) {
	from := " FROM block_nonce bn " + join +
		" WHERE " + slotColumn + " >= ? AND " + slotColumn + " <= ?"
	return "SELECT COUNT(*)" + from,
		"SELECT bn.hash" + from + " ORDER BY " + slotColumn + " " + dir +
			", bn.ordinal " + dir
}

func (s *Store) blockHashesInSlotRange(
	join string,
	slotColumn string,
	joinArgs []any,
	startSlot uint64,
	endSlot uint64,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([][]byte, int, error) {
	ret := [][]byte{}
	if endSlot < startSlot {
		return ret, 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	start, err := checkedInt64(startSlot)
	if err != nil {
		return nil, 0, err
	}
	end, err := checkedInt64(endSlot)
	if err != nil {
		return nil, 0, err
	}
	countQuery, pageQuery := blockHashesInSlotRangeQueries(
		join, slotColumn, orderDirectionFromString(order),
	)
	args := append(append([]any{}, joinArgs...), start, end)
	var total int
	if err := db.QueryRowContext(
		ctx, countQuery, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count blocks in slot range: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	if offset >= total {
		return ret, total, nil
	}
	query, queryArgs := addLimitOffset(pageQuery, args, limit, offset)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query block hashes in slot range: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var hash []byte
		if err := rows.Scan(&hash); err != nil {
			return nil, 0, err
		}
		ret = append(ret, hash)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// The epoch-wide count is served by
// idx_reward_stake_input_epoch_registered_id, whose key leads with its
// equality terms, so it reads only matching index entries. A single pool's
// count is served by the unique (epoch, pool_key_hash, credential_tag,
// staking_key) index. A pool's page ranks the whole epoch (see
// epochStakeOrderedPage); an epoch-wide page ranks only the slices it touches
// (epochStakeSlicesPage), though both read every row of the epoch.
const epochStakesFrom = " FROM reward_stake_input" +
	" WHERE epoch = ? AND registered = TRUE"

func epochStakesWhere(withPool bool) string {
	if withPool {
		return epochStakesFrom + " AND pool_key_hash = ?"
	}
	return epochStakesFrom
}

func epochStakesCountQuery(withPool bool) string {
	return "SELECT COUNT(*)" + epochStakesWhere(withPool)
}

func epochStakesPageQuery(withPool bool) string {
	return epochStakeOrderedPage(epochStakesFrom, withPool)
}

func (s *Store) GetEpochStakes(
	epoch uint64,
	poolKeyHash []byte,
	limit int,
	offset int,
	txn types.Txn,
) ([]models.EpochStakeRow, int, error) {
	ret := []models.EpochStakeRow{}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, 0, err
	}
	args := []any{sqlEpoch}
	withPool := len(poolKeyHash) > 0
	if withPool {
		args = append(args, poolKeyHash)
	}
	mark, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return nil, 0, err
	}
	countQuery, pageQuery := epochStakesCountQuery(withPool),
		epochStakesPageQuery(withPool)
	from := epochStakesFrom
	if delta {
		// The delta set of an epoch is the spans covering it.
		args = []any{sqlEpoch, sqlEpoch}
		if withPool {
			args = append(args, poolKeyHash)
		}
		countQuery = epochStakeDeltaCountQuery(withPool)
		pageQuery = epochStakeDeltaPageQuery(withPool)
		if !withPool {
			from, err = s.epochStakeSpanFrom(ctx, db, sqlEpoch, mark.rowCount)
			if err != nil {
				return nil, 0, err
			}
			countQuery = "SELECT COUNT(*)" + from
		}
	}
	var total int
	if err := db.QueryRowContext(
		ctx, countQuery, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count epoch stakes: %w", err)
	}
	// A page that starts at or past the total can only be empty, and its
	// OFFSET would still walk every row before it.
	if total == 0 || offset >= total {
		return ret, total, nil
	}
	query, queryArgs := addLimitOffset(pageQuery, args, limit, offset)
	if !withPool && limit > 0 {
		query, queryArgs = epochStakeSlicesPage(
			from, args, total, limit, max(offset, 0),
		)
	}
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query epoch stakes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.EpochStakeRow
		var stake string
		if err := rows.Scan(
			&row.PoolKeyHash, &row.CredentialTag, &row.StakingKey, &stake,
		); err != nil {
			return nil, 0, err
		}
		row.Stake, err = parseUint64("epoch stake", stake)
		if err != nil {
			return nil, 0, err
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

const epochStakeDeltaFrom = " FROM reward_stake_input_span" +
	" WHERE first_epoch <= ? AND last_epoch >= ? AND registered = TRUE"

func epochStakeDeltaWhere(withPool bool) string {
	if withPool {
		return epochStakeDeltaFrom + " AND pool_key_hash = ?"
	}
	return epochStakeDeltaFrom
}

func epochStakeDeltaCountQuery(withPool bool) string {
	return "SELECT COUNT(*)" + epochStakeDeltaWhere(withPool)
}

func epochStakeDeltaPageQuery(withPool bool) string {
	return epochStakeOrderedPage(epochStakeDeltaFrom, withPool)
}

// epochStakeSliceSize is db-sync's minimum epoch_stake slice. db-sync grows a
// slice to 1 + 5*N/(10*k) for N delegations once that exceeds this (N above
// 1.728M on Preview, 8.64M on mainnet), which this order does not model.
const epochStakeSliceSize = 2000

// epochStakeOrderedPage selects an epoch's stake rows, optionally one pool's,
// in db-sync's epoch_stake insertion order, which Blockfrost pages by id.
// db-sync walks the ledger's active stake map in credential order (script
// credentials before key hashes, then hash bytes ascending) in slices of
// epochStakeSliceSize, inserts slices in that order, and inserts each slice
// reversed because it folds the slice onto a list. The rank is taken over the
// whole epoch before the pool filter, since slice boundaries are epoch-wide.
// The unique key admits one credential under several pools, so pool_key_hash
// breaks that tie to keep pages stable.
// from must not filter by pool, or the slices would be ranked per pool.
func epochStakeOrderedPage(from string, withPool bool) string {
	query := "SELECT pool_key_hash, credential_tag, staking_key, stake" +
		" FROM (SELECT pool_key_hash, credential_tag, staking_key, stake," +
		" ROW_NUMBER() OVER (" +
		"ORDER BY credential_tag DESC, staking_key ASC, pool_key_hash ASC)" +
		" - 1 AS pos" +
		from + ") ranked"
	if withPool {
		query += " WHERE pool_key_hash = ?"
	}
	return query + " ORDER BY pos - pos % " +
		strconv.Itoa(epochStakeSliceSize) + " ASC, pos DESC"
}

// GetEpochStakeSet identifies the stake rows stored for the snapshot
// labelled epoch. A delta set is identified by its reward_stake_input_epoch
// mark and the highest id of the spans it opened: it can be stored again only
// while it is the newest delta set, and storing it with any credential, pool
// or registration changed opens a span, whose AUTOINCREMENT id is new. Full
// rows are identified by their registered count and highest id, which
// idx_reward_stake_input_epoch_registered_id serves without reading a row.
func (s *Store) GetEpochStakeSet(
	epoch uint64,
	txn types.Txn,
) (models.EpochStakeSet, bool, error) {
	var ret models.EpochStakeSet
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return ret, false, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return ret, false, err
	}
	mark, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return ret, false, err
	}
	if delta {
		if mark.capturedSlot < 0 || mark.boundarySlot < 0 || mark.rowCount < 0 {
			return ret, false, fmt.Errorf(
				"reward stake input epoch %d has a negative mark", epoch,
			)
		}
		var lastSpan int64
		if err := db.QueryRowContext(
			ctx,
			"SELECT COALESCE(MAX(id), 0) FROM reward_stake_input_span"+
				" WHERE first_epoch = ?",
			sqlEpoch,
		).Scan(&lastSpan); err != nil {
			return ret, false, fmt.Errorf("identify epoch stakes: %w", err)
		}
		if lastSpan < 0 {
			return ret, false, fmt.Errorf(
				"reward stake input span id %d is negative", lastSpan,
			)
		}
		ret.Delta = true
		ret.CapturedSlot = uint64(mark.capturedSlot)
		ret.BoundarySlot = uint64(mark.boundarySlot)
		ret.Rows = uint64(mark.rowCount)
		ret.LastID = uint64(lastSpan)
		return ret, true, nil
	}
	var rows, lastID int64
	if err := db.QueryRowContext(
		ctx,
		"SELECT COUNT(*), COALESCE(MAX(id), 0)"+epochStakesFrom,
		sqlEpoch,
	).Scan(&rows, &lastID); err != nil {
		return ret, false, fmt.Errorf("identify epoch stakes: %w", err)
	}
	if rows <= 0 || lastID <= 0 {
		return ret, false, nil
	}
	var capturedSlot, boundarySlot int64
	if err := db.QueryRowContext(
		ctx,
		"SELECT captured_slot, boundary_slot FROM reward_stake_input"+
			" WHERE id = ?",
		lastID,
	).Scan(&capturedSlot, &boundarySlot); err != nil {
		return ret, false, fmt.Errorf("identify epoch stakes: %w", err)
	}
	if capturedSlot < 0 || boundarySlot < 0 {
		return ret, false, fmt.Errorf(
			"reward stake input %d has a negative slot", lastID,
		)
	}
	ret.CapturedSlot = uint64(capturedSlot)
	ret.BoundarySlot = uint64(boundarySlot)
	ret.Rows = uint64(rows)
	ret.LastID = uint64(lastID)
	return ret, true, nil
}

// epochStakeSliceStartsQuery selects the row at the start of each slice of
// the epochStakeOrderedPage ranking.
func epochStakeSliceStartsQuery(from string) string {
	return "SELECT pool_key_hash, credential_tag, staking_key" +
		" FROM (SELECT pool_key_hash, credential_tag, staking_key," +
		" ROW_NUMBER() OVER (" +
		"ORDER BY credential_tag DESC, staking_key ASC, pool_key_hash ASC)" +
		" - 1 AS pos" +
		from + ") ranked" +
		" WHERE pos % " + strconv.Itoa(epochStakeSliceSize) + " = 0" +
		" ORDER BY pos ASC"
}

// GetEpochStakeSliceStarts returns the first row of each slice of the
// epoch's ranked stake rows. It reads the whole epoch, as one GetEpochStakes
// page does.
func (s *Store) GetEpochStakeSliceStarts(
	epoch uint64,
	txn types.Txn,
) ([]models.EpochStakeKey, error) {
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, err
	}
	_, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return nil, err
	}
	query, args := epochStakeSliceStartsQuery(epochStakesFrom), []any{sqlEpoch}
	if delta {
		query = epochStakeSliceStartsQuery(epochStakeDeltaFrom)
		args = []any{sqlEpoch, sqlEpoch}
	}
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query epoch stake slices: %w", err)
	}
	defer rows.Close()
	ret := []models.EpochStakeKey{}
	for rows.Next() {
		var key models.EpochStakeKey
		if err := rows.Scan(
			&key.PoolKeyHash, &key.CredentialTag, &key.StakingKey,
		); err != nil {
			return nil, err
		}
		ret = append(ret, key)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ret, nil
}

// compareEpochStakeKeys orders keys as the epochStakeOrderedPage ranking
// does. Byte slices compare as the stores compare blobs.
func compareEpochStakeKeys(a, b models.EpochStakeKey) int {
	if a.CredentialTag != b.CredentialTag {
		if a.CredentialTag > b.CredentialTag {
			return -1
		}
		return 1
	}
	if c := bytes.Compare(a.StakingKey, b.StakingKey); c != 0 {
		return c
	}
	return bytes.Compare(a.PoolKeyHash, b.PoolKeyHash)
}

// GetPoolEpochStakesInSlices pages one pool's stake rows of epoch in the
// GetEpochStakes order. It reads the pool's rows in ranking order and places
// each in the slice whose start is the last at or before it, so the epoch is
// not ranked. Within a slice rows run in reverse, as in GetEpochStakes.
func (s *Store) GetPoolEpochStakesInSlices(
	epoch uint64,
	poolKeyHash []byte,
	starts []models.EpochStakeKey,
	limit int,
	offset int,
	txn types.Txn,
) ([]models.EpochStakeRow, int, error) {
	if len(poolKeyHash) == 0 {
		return nil, 0, errors.New("pool epoch stakes need a pool key hash")
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return nil, 0, err
	}
	_, delta, err := s.rewardStakeInputSetMark(ctx, db, sqlEpoch)
	if err != nil {
		return nil, 0, err
	}
	query, args := epochStakesWhere(true), []any{sqlEpoch, poolKeyHash}
	if delta {
		query = epochStakeDeltaWhere(true)
		args = []any{sqlEpoch, sqlEpoch, poolKeyHash}
	}
	rows, err := db.QueryContext(
		ctx,
		"SELECT pool_key_hash, credential_tag, staking_key, stake"+query+
			" ORDER BY credential_tag DESC, staking_key ASC,"+
			" pool_key_hash ASC",
		args...,
	)
	if err != nil {
		return nil, 0, fmt.Errorf("query pool epoch stakes: %w", err)
	}
	defer rows.Close()
	type sliced struct {
		row   models.EpochStakeRow
		slice int
	}
	all := []sliced{}
	for rows.Next() {
		var row models.EpochStakeRow
		var stake string
		if err := rows.Scan(
			&row.PoolKeyHash, &row.CredentialTag, &row.StakingKey, &stake,
		); err != nil {
			return nil, 0, err
		}
		row.Stake, err = parseUint64("epoch stake", stake)
		if err != nil {
			return nil, 0, err
		}
		key := models.EpochStakeKey{
			PoolKeyHash:   row.PoolKeyHash,
			StakingKey:    row.StakingKey,
			CredentialTag: row.CredentialTag,
		}
		// The number of starts at or before the row, less one.
		slice := sort.Search(len(starts), func(i int) bool {
			return compareEpochStakeKeys(starts[i], key) > 0
		}) - 1
		all = append(all, sliced{row: row, slice: max(slice, 0)})
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	total := len(all)
	ret := []models.EpochStakeRow{}
	// A negative offset starts at the first row, as GetEpochStakes does.
	offset = max(offset, 0)
	if offset >= total {
		return ret, total, nil
	}
	// Rows arrive in ranking order, so slices are already ascending; reverse
	// each slice's run.
	for lo := 0; lo < len(all); {
		hi := lo
		for hi < len(all) && all[hi].slice == all[lo].slice {
			hi++
		}
		slices.Reverse(all[lo:hi])
		lo = hi
	}
	end := total
	if limit > 0 {
		end = min(offset+limit, total)
	}
	for _, r := range all[offset:end] {
		ret = append(ret, r.row)
	}
	return ret, total, nil
}
