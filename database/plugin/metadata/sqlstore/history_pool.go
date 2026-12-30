// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
//nolint:rowserrcheck,sqlclosecheck // Cursors are explicitly closed and close errors are propagated before dependent queries.
package sqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"math/big"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

func (s *Store) GetPoolHistory(
	poolKeyHash []byte,
	throughLabel uint64,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.PoolHistoryRow, int, error) {
	ret := []models.PoolHistoryRow{}
	if len(poolKeyHash) == 0 {
		return ret, 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	through, err := checkedInt64(throughLabel)
	if err != nil {
		return nil, 0, err
	}
	// reward_pool_output and reward_pool_input are unique per (epoch, pool),
	// so the joins never multiply a snapshot row and the count can share the
	// FROM clause.
	const from = ` FROM pool_stake_snapshot s
LEFT JOIN reward_pool_output o
       ON o.epoch = s.epoch AND o.pool_key_hash = s.pool_key_hash
LEFT JOIN reward_pool_input i
       ON i.epoch = s.epoch AND i.pool_key_hash = s.pool_key_hash
WHERE s.pool_key_hash = ? AND s.snapshot_type = 'mark' AND s.epoch < ?`
	args := []any{poolKeyHash, through}
	var total int
	if err := db.QueryRowContext(
		ctx, "SELECT COUNT(*)"+from, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count pool history: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	query, queryArgs := addLimitOffset(
		`SELECT s.epoch, s.total_stake, s.delegator_count,
       (SELECT es.total_active_stake FROM epoch_summary es
        WHERE es.epoch = s.epoch AND es.snapshot_ready = TRUE),
       o.total_reward, o.undistributed, o.unspendable,
       i.cost, i.margin`+from+
			" ORDER BY s.epoch "+orderDirectionFromString(order),
		args, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query pool history: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.PoolHistoryRow
		var stake string
		var totalActive, totalReward, undistributed, unspendable sql.NullString
		var cost, margin sql.NullString
		if err := rows.Scan(
			&row.Epoch, &stake, &row.DelegatorCount,
			&totalActive, &totalReward, &undistributed, &unspendable,
			&cost, &margin,
		); err != nil {
			return nil, 0, err
		}
		if row.Stake, err = parseUint64("pool history stake", stake); err != nil {
			return nil, 0, err
		}
		if totalActive.Valid {
			row.TotalActiveStakeKnown = true
			if row.TotalActiveStake, err = parseUint64(
				"pool history total active stake", totalActive.String,
			); err != nil {
				return nil, 0, err
			}
		}
		if totalReward.Valid {
			row.RewardsCalculated = true
			if row.Rewards, err = poolHistoryCreditedRewards(
				totalReward.String, undistributed.String, unspendable.String,
			); err != nil {
				return nil, 0, err
			}
			// A NULL or empty margin is a missing pool parameter, not a zero
			// margin, so PoolMargin stays nil for the caller to reject.
			if cost.Valid && margin.Valid && margin.String != "" {
				if row.PoolCost, err = parseUint64(
					"pool history cost", cost.String,
				); err != nil {
					return nil, 0, err
				}
				poolMargin, ok := new(big.Rat).SetString(margin.String)
				if !ok {
					return nil, 0, fmt.Errorf(
						"pool history margin: decode rational %q", margin.String,
					)
				}
				row.PoolMargin = poolMargin
			}
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}

// poolHistoryCreditedRewards is the part of a pool's total reward the
// calculation credited to a registered account: total_reward less the
// undistributed remainder (rounding, and a leader or member the ledger never
// paid) and less the unspendable rewards the ledger withheld. That is the
// pool's leader plus member rewards as db-sync records them.
func poolHistoryCreditedRewards(
	totalReward, undistributed, unspendable string,
) (uint64, error) {
	values, err := parseUint64Fields(
		[]string{totalReward, undistributed, unspendable},
	)
	if err != nil {
		return 0, fmt.Errorf("pool history rewards: %w", err)
	}
	if values[1] > values[0] || values[2] > values[0]-values[1] {
		return 0, fmt.Errorf(
			"pool history rewards: undistributed %d and unspendable %d exceed total %d",
			values[1],
			values[2],
			values[0],
		)
	}
	return values[0] - values[1] - values[2], nil
}

func (s *Store) GetPoolDelegators(
	poolKeyHash []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.PoolDelegatorRow, int, error) {
	ret := []models.PoolDelegatorRow{}
	if len(poolKeyHash) == 0 {
		return ret, 0, nil
	}
	txn, end, err := s.readSnapshot(txn)
	if err != nil {
		return nil, 0, err
	}
	defer end()
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	where := " FROM reward_live_stake WHERE pool_key_hash = ? AND registered = TRUE"
	args := []any{poolKeyHash}
	var total int
	if err := db.QueryRowContext(
		ctx, "SELECT COUNT(*)"+where, args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count pool delegators: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	dir := orderDirectionFromString(order)
	query, queryArgs := addLimitOffset(
		"SELECT credential_tag, staking_key, total_stake"+where+
			" ORDER BY pool_delegation_slot "+dir+
			", pool_delegation_block_index "+dir+
			", pool_delegation_cert_index "+dir+
			", credential_tag "+dir+", staking_key "+dir,
		args, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query pool delegators: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row models.PoolDelegatorRow
		var stake string
		if err := rows.Scan(&row.CredentialTag, &row.StakingKey, &stake); err != nil {
			return nil, 0, err
		}
		if row.Stake, err = parseUint64("pool delegator stake", stake); err != nil {
			return nil, 0, err
		}
		ret = append(ret, row)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if err := s.addUnfoldedRewardCredits(ctx, db, ret); err != nil {
		return nil, 0, fmt.Errorf("pool delegators: %w", err)
	}
	return ret, total, nil
}

// addUnfoldedRewardCredits adds to each row's stake the credits of credited
// reward rounds that are not folded into the account yet, which
// reward_live_stake.total_stake leaves out. It reads them for the rows of a
// page: in the page query they would be totalled for every delegator sorted
// ahead of the page too. The rows must come from the same snapshot, since a
// fold committing in between would leave its credits out of both reads.
func (s *Store) addUnfoldedRewardCredits(
	ctx context.Context,
	db queryer,
	rows []models.PoolDelegatorRow,
) error {
	if len(rows) == 0 {
		return nil
	}
	hasPending, err := pendingRewardCreditOutputsExist(ctx, db)
	if err != nil || !hasPending {
		return err
	}
	refs := make([]models.StakeCredentialRef, len(rows))
	for i, row := range rows {
		refs[i] = models.NewStakeCredentialRef(
			row.CredentialTag, row.StakingKey,
		)
	}
	credits, err := s.pendingRewardCreditTotalsFor(ctx, db, refs)
	if err != nil {
		return err
	}
	for i, ref := range refs {
		credit := credits[ref.MapKey()]
		if rows[i].Stake > math.MaxUint64-credit {
			return fmt.Errorf(
				"delegator stake overflow for credential %d:%x",
				ref.Tag, ref.Key,
			)
		}
		rows[i].Stake += credit
	}
	return nil
}

const poolCertificateEventsQuery = `
SELECT item.added_slot AS added_slot, tx.block_index AS block_index,
       c.cert_index AS cert_index, txh.hash AS tx_hash, ? AS action
FROM pool_registration item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.pool_key_hash = ?
UNION ALL
SELECT item.added_slot, tx.block_index, c.cert_index, txh.hash, ?
FROM pool_retirement item
JOIN certs c ON c.id = item.certificate_id
JOIN applied_transaction tx ON tx.tx_id = c.transaction_id
JOIN "transaction" txh ON txh.id = tx.tx_id
WHERE item.pool_key_hash = ?`

func (s *Store) GetPoolCertificateEvents(
	poolKeyHash []byte,
	limit int,
	offset int,
	order string,
	txn types.Txn,
) ([]models.PoolCertificateEvent, int, error) {
	ret := []models.PoolCertificateEvent{}
	if len(poolKeyHash) == 0 {
		return ret, 0, nil
	}
	db, ctx, err := s.readDBFromTxn(txn)
	if err != nil {
		return nil, 0, err
	}
	args := []any{"registered", poolKeyHash, "deregistered", poolKeyHash}
	var total int
	if err := db.QueryRowContext(
		ctx,
		"SELECT COUNT(*) FROM ("+poolCertificateEventsQuery+") events",
		args...,
	).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count pool certificate events: %w", err)
	}
	if total == 0 {
		return ret, 0, nil
	}
	dir := orderDirectionFromString(order)
	query, queryArgs := addLimitOffset(
		poolCertificateEventsQuery+" ORDER BY added_slot "+dir+
			", block_index "+dir+", cert_index "+dir+", tx_hash "+dir,
		args, limit, offset,
	)
	rows, err := db.QueryContext(ctx, query, queryArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("query pool certificate events: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var event models.PoolCertificateEvent
		var addedSlot, blockIndex int64
		if err := rows.Scan(
			&addedSlot, &blockIndex, &event.CertIndex, &event.TxHash, &event.Action,
		); err != nil {
			return nil, 0, err
		}
		ret = append(ret, event)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return ret, total, nil
}
