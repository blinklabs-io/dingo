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
	"errors"
	"fmt"
	"strings"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
)

// rewardCreditAccountUpdate is one credited account: its new reward balance
// and the account columns its reward_live_stake row derives from, as read
// before the credit.
type rewardCreditAccountUpdate struct {
	ref       models.StakeCredentialRef
	id        int64
	reward    uint64
	slot      uint64
	pool      []byte
	addedSlot sql.NullInt64
	// credited is the amount the balance rose by; drep and counts name the
	// DRep row the account's delegation counts toward, if any.
	credited uint64
	drep     drepPowerKey
	counts   bool
	// exp is the account's expiration_epoch.
	exp int64
}

// applyRewardCreditUpdates writes the new balances of a credit batch and
// refreshes their reward_live_stake rows, with a number of statements that
// grows with the batch's size divided by the dialect's parameter limit, not
// with its accounts.
func (s *Store) applyRewardCreditUpdates(
	ctx context.Context,
	db queryer,
	txn types.Txn,
	updates []rewardCreditAccountUpdate,
) error {
	if len(updates) == 0 {
		return nil
	}
	return s.withDRepPowerBatch(ctx, db, func(ctx context.Context) error {
		// A batch UTxO overlay's unwritten rows and ended blocks' stake
		// deltas are written before reward_live_stake is read or upserted,
		// as the per-account path's pending-delta read did.
		if err := overlayReadBarrierAll(ctx, db); err != nil {
			return err
		}
		if collector := collectorOf(ctx); collector != nil &&
			untrackedDRepPower(ctx) {
			for _, u := range updates {
				if !u.counts {
					continue
				}
				if u.credited > uint64(1)<<62 {
					return fmt.Errorf(
						"drep power amount out of range for %x",
						u.ref.Key,
					)
				}
				collector.batch.add(
					u.drep,
					int64(u.credited),
					0,
				) //nolint:gosec // bounded above
			}
		}
		if err := s.updateAccountRewards(ctx, db, updates); err != nil {
			return err
		}
		return s.refreshRewardLiveStakeAfterCredits(ctx, db, txn, updates)
	})
}

func (s *Store) updateAccountRewards(
	ctx context.Context,
	db queryer,
	updates []rewardCreditAccountUpdate,
) error {
	const argsPerAccount = 3
	step := max(1, s.dialect.ParameterLimit()/argsPerAccount)
	for start := 0; start < len(updates); start += step {
		chunk := updates[start:min(start+step, len(updates))]
		var cases strings.Builder
		args := make([]any, 0, len(chunk)*argsPerAccount)
		ids := make([]any, 0, len(chunk))
		for _, u := range chunk {
			cases.WriteString(" WHEN ? THEN ?")
			args = append(args, u.id, decimalUint64(types.Uint64(u.reward)))
			ids = append(ids, u.id)
		}
		args = append(args, ids...)
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(
			"UPDATE account SET reward = CASE id"+cases.String()+
				" END WHERE id IN ("+bindPlaceholders(len(ids))+")",
		), args...); err != nil {
			return fmt.Errorf("credit account rewards: %w", err)
		}
	}
	return nil
}

// refreshRewardLiveStakeAfterCredits is refreshRewardLiveStakeAfterRewardChange for
// a batch. The credentials with a stored running UTxO total are written as
// one set; the rest take the per-credential scan.
func (s *Store) refreshRewardLiveStakeAfterCredits(
	ctx context.Context,
	db queryer,
	txn types.Txn,
	updates []rewardCreditAccountUpdate,
) error {
	priors, err := s.priorLiveStakes(ctx, db, updates)
	if err != nil {
		return err
	}
	var keepPool, replacePool []liveStakeUpsertRow
	var shares poolLiveStakeDeltas
	for _, u := range updates {
		if len(u.ref.Key) == 0 {
			continue
		}
		prior, ok := priors[u.ref.MapKey()]
		if !ok || !prior.hasTotal {
			if err := s.refreshRewardLiveStakeAfterRewardChange(
				ctx, db, txn, u.ref, u.slot, nil,
			); err != nil {
				return err
			}
			continue
		}
		row, keep, err := rewardLiveStakeRowValues(
			u.ref,
			liveStakeAccount{
				exists: true,
				reward: sql.NullString{
					String: decimalUint64(types.Uint64(u.reward)),
					Valid:  true,
				},
				pool:      u.pool,
				active:    sql.NullBool{Bool: true, Valid: true},
				addedSlot: u.addedSlot,
			},
			u.slot, prior.utxo,
		)
		if err != nil {
			return err
		}
		if !keep {
			return fmt.Errorf(
				"reward live stake row for registered account %x dropped",
				u.ref.Key,
			)
		}
		// The upsert stamps the current calculation version: a row of an
		// older one starts counting toward its DRep here.
		if collector := collectorOf(ctx); collector != nil && u.counts &&
			!prior.current && untrackedDRepPower(ctx) {
			if prior.utxo > uint64(1)<<62 {
				return fmt.Errorf(
					"drep power amount out of range for %x",
					u.ref.Key,
				)
			}
			collector.batch.add(
				u.drep,
				int64(prior.utxo),
				-1,
			) //nolint:gosec // bounded above
		}
		if err := s.addShareChange(
			ctx, db, u.ref, prior.share,
			newLiveStakeShare(row.registered, row.pool, row.utxo, row.reward),
			u.exp, &shares,
		); err != nil {
			return err
		}
		out := liveStakeUpsertRow{ref: u.ref, row: row}
		if samePool(prior.pool, row.pool) {
			keepPool = append(keepPool, out)
		} else {
			replacePool = append(replacePool, out)
		}
	}
	if err := s.applyPoolLiveStakeDeltas(ctx, db, &shares); err != nil {
		return err
	}
	if err := s.upsertRewardLiveStakeRows(
		ctx, db, rewardLiveStakeUpsertKeepPoolQuery, keepPool,
	); err != nil {
		return err
	}
	return s.upsertRewardLiveStakeRows(
		ctx, db, rewardLiveStakeUpsertQuery, replacePool,
	)
}

// priorLiveStakes reads the stored reward_live_stake rows of the updated
// credentials, keyed as models.StakeCredentialRef.MapKey.
func (s *Store) priorLiveStakes(
	ctx context.Context,
	db queryer,
	updates []rewardCreditAccountUpdate,
) (map[string]liveStakePrior, error) {
	keysByTag := make(map[uint8][]any)
	for _, u := range updates {
		if len(u.ref.Key) > 0 {
			keysByTag[u.ref.Tag] = append(keysByTag[u.ref.Tag], u.ref.Key)
		}
	}
	priors := make(map[string]liveStakePrior, len(updates))
	step := max(1, s.dialect.ParameterLimit()-1)
	for tag, keys := range keysByTag {
		for start := 0; start < len(keys); start += step {
			chunk := keys[start:min(start+step, len(keys))]
			if err := s.scanPriorLiveStakes(ctx, db, tag, chunk, priors); err != nil {
				return nil, err
			}
		}
	}
	return priors, nil
}

type liveStakeUpsertRow struct {
	ref models.StakeCredentialRef
	row liveStakeRowContent
}

// upsertRewardLiveStakeRows runs query, one of the two single-row
// reward_live_stake upserts, once per chunk of rows as a multi-row insert.
func (s *Store) upsertRewardLiveStakeRows(
	ctx context.Context,
	db queryer,
	query string,
	rows []liveStakeUpsertRow,
) error {
	if len(rows) == 0 {
		return nil
	}
	const argsPerRow = 10
	valuesAt := strings.Index(query, "VALUES (")
	conflictAt := strings.Index(query, "ON CONFLICT")
	if valuesAt < 0 || conflictAt < valuesAt {
		return errors.New("unexpected reward live stake upsert shape")
	}
	head := query[:valuesAt+len("VALUES ")]
	tuple := query[valuesAt+len("VALUES ") : conflictAt]
	tuple = strings.TrimSpace(tuple)
	tail := query[conflictAt:]
	step := max(1, s.dialect.ParameterLimit()/argsPerRow)
	for start := 0; start < len(rows); start += step {
		chunk := rows[start:min(start+step, len(rows))]
		tuples := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*argsPerRow)
		for i, r := range chunk {
			tuples[i] = tuple
			args = append(args,
				r.ref.Tag,
				r.ref.Key,
				r.row.pool,
				decimalUint64(types.Uint64(r.row.utxo)),
				decimalUint64(types.Uint64(r.row.reward)),
				decimalUint64(types.Uint64(r.row.total)),
				r.row.registered,
				r.row.delegationSlot,
				r.row.slot,
				models.RewardStakeCalculationVersion,
			)
		}
		if _, err := db.ExecContext(ctx, s.dialect.Rebind(
			head+strings.Join(tuples, ", ")+" "+tail,
		), args...); err != nil {
			return fmt.Errorf("upsert reward live stake: %w", err)
		}
	}
	return nil
}

func (s *Store) scanPriorLiveStakes(
	ctx context.Context,
	db queryer,
	tag uint8,
	keys []any,
	priors map[string]liveStakePrior,
) error {
	rows, err := db.QueryContext(ctx, s.dialect.Rebind(`
SELECT staking_key, utxo_stake, pool_key_hash, calculation_version,
       registered, reward_stake
FROM reward_live_stake
WHERE credential_tag = ? AND staking_key IN (`+
		bindPlaceholders(len(keys))+`)`),
		append([]any{tag}, keys...)...,
	)
	if err != nil {
		return fmt.Errorf("read reward live stake rows: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, pool []byte
		var raw, reward sql.NullString
		var version sql.NullInt64
		var registered sql.NullBool
		if err := rows.Scan(&key, &raw, &pool, &version, &registered, &reward); err != nil {
			return fmt.Errorf("scan reward live stake row: %w", err)
		}
		prior := liveStakePrior{
			exists: true,
			pool:   pool,
			current: version.Valid &&
				version.Int64 == int64(models.RewardStakeCalculationVersion),
		}
		var storedReward uint64
		if reward.Valid && reward.String != "" {
			storedReward, err = parseUint64(
				"reward live stake reward", reward.String,
			)
			if err != nil {
				return err
			}
		}
		if raw.Valid && raw.String != "" {
			prior.utxo, err = parseUint64(
				"reward live stake UTxO total", raw.String,
			)
			if err != nil {
				return err
			}
			prior.hasTotal = true
		}
		prior.share = newLiveStakeShare(
			registered.Bool, pool, prior.utxo, storedReward,
		)
		priors[models.NewStakeCredentialRef(tag, key).MapKey()] = prior
	}
	return rows.Err()
}
