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

package migrations

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// poolLiveStakeBatchPools is the number of pools one backfill batch sums. A
// batch reads the reward_live_stake rows of its pools, so its cost follows
// their delegators.
const poolLiveStakeBatchPools = 200

type poolLiveStakeSums struct {
	utxo, reward, pending, delegators int64
}

// poolLiveStakeBackfill fills pool_live_stake from the reward_live_stake rows
// and pending reward credits present at upgrade, one range of pool key hashes
// per batch. The cursor is the hex of the last pool key hash covered. Each
// pool's row is replaced with its sums rather than added to, so a repeated
// batch is idempotent.
func poolLiveStakeBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var last []byte
	if batch.Cursor != "" {
		parsed, err := hex.DecodeString(batch.Cursor)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse pool live stake cursor: %w", err,
			)
		}
		last = parsed
	}
	pools, err := poolLiveStakeBatchKeys(ctx, batch, last)
	if err != nil {
		return BatchResult{}, err
	}
	if len(pools) == 0 {
		return BatchResult{Cursor: batch.Cursor, Done: true}, nil
	}
	sums := make(map[string]poolLiveStakeSums, len(pools))
	args := make([]any, 0, len(pools))
	for _, pool := range pools {
		sums[string(pool)] = poolLiveStakeSums{}
		args = append(args, pool)
	}
	in := strings.TrimSuffix(strings.Repeat("?, ", len(pools)), ", ")
	if err := addPoolLiveStakeRows(ctx, batch, `
SELECT pool_key_hash, utxo_stake, reward_stake FROM reward_live_stake
WHERE registered = TRUE AND pool_key_hash IN (`+in+`)`,
		args, func(sum *poolLiveStakeSums, values []int64) error {
			var err error
			if sum.utxo, err = addInt64(sum.utxo, values[0]); err != nil {
				return err
			}
			if sum.reward, err = addInt64(sum.reward, values[1]); err != nil {
				return err
			}
			sum.delegators++
			return nil
		}, sums); err != nil {
		return BatchResult{}, err
	}
	if err := addPoolLiveStakeRows(ctx, batch, `
SELECT r.pool_key_hash, rao.amount
FROM reward_live_stake r
JOIN reward_account_output rao
  ON rao.credential_tag = r.credential_tag
 AND rao.staking_key = r.staking_key
JOIN reward_credit_round rcr ON rcr.snapshot_epoch = rao.epoch
WHERE r.registered = TRUE AND r.pool_key_hash IN (`+in+`)
  AND rao.spendable AND NOT rao.guarded AND NOT rao.folded`,
		args, func(sum *poolLiveStakeSums, values []int64) error {
			var err error
			sum.pending, err = addInt64(sum.pending, values[0])
			return err
		}, sums); err != nil {
		return BatchResult{}, err
	}
	for _, pool := range pools {
		sum := sums[string(pool)]
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
			`DELETE FROM pool_live_stake WHERE pool_key_hash = ?`,
		), pool); err != nil {
			return BatchResult{}, fmt.Errorf("clear pool live stake: %w", err)
		}
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(`
INSERT INTO pool_live_stake (
    pool_key_hash, utxo_stake, reward_stake, pending_reward, delegators
) VALUES (?, ?, ?, ?, ?)`),
			pool, sum.utxo, sum.reward, sum.pending, sum.delegators,
		); err != nil {
			return BatchResult{}, fmt.Errorf("write pool live stake: %w", err)
		}
	}
	return BatchResult{
		Cursor: hex.EncodeToString(pools[len(pools)-1]),
		Rows:   int64(len(pools)),
	}, nil
}

// poolLiveStakeBatchKeys returns the next pool key hashes after last that a
// registered reward_live_stake row delegates to, in key order.
func poolLiveStakeBatchKeys(
	ctx context.Context,
	batch Batch,
	last []byte,
) ([][]byte, error) {
	query := `
SELECT DISTINCT pool_key_hash FROM reward_live_stake
WHERE registered = TRUE AND pool_key_hash IS NOT NULL
  AND LENGTH(pool_key_hash) > 0`
	args := []any{}
	if last != nil {
		query += ` AND pool_key_hash > ?`
		args = append(args, last)
	}
	query += ` ORDER BY pool_key_hash LIMIT ?`
	args = append(args, batch.Limit)
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(query), args...)
	if err != nil {
		return nil, fmt.Errorf("read pool live stake keys: %w", err)
	}
	defer rows.Close()
	var pools [][]byte
	for rows.Next() {
		var pool []byte
		if err := rows.Scan(&pool); err != nil {
			return nil, fmt.Errorf("scan pool live stake key: %w", err)
		}
		pools = append(pools, pool)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pool live stake keys: %w", err)
	}
	return pools, nil
}

// addPoolLiveStakeRows reads query's rows, a pool key hash followed by
// decimal amounts, and passes each row's amounts to add with its pool's sums.
// The amounts are decimal text, summed in Go so every engine adds them the
// same way.
func addPoolLiveStakeRows(
	ctx context.Context,
	batch Batch,
	query string,
	args []any,
	add func(*poolLiveStakeSums, []int64) error,
	sums map[string]poolLiveStakeSums,
) error {
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(query), args...)
	if err != nil {
		return fmt.Errorf("read pool live stake rows: %w", err)
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	raw := make([]any, len(columns))
	targets := make([]any, len(columns))
	for i := range raw {
		targets[i] = &raw[i]
	}
	values := make([]int64, len(columns)-1)
	for rows.Next() {
		if err := rows.Scan(targets...); err != nil {
			return fmt.Errorf("scan pool live stake row: %w", err)
		}
		pool, ok := raw[0].([]byte)
		if !ok {
			return fmt.Errorf("pool live stake key has type %T", raw[0])
		}
		sum, ok := sums[string(pool)]
		if !ok {
			continue
		}
		for i := range values {
			if values[i], err = poolLiveStakeAmount(raw[i+1]); err != nil {
				return err
			}
		}
		if err := add(&sum, values); err != nil {
			return fmt.Errorf("pool %x: %w", pool, err)
		}
		sums[string(pool)] = sum
	}
	return rows.Err()
}

// poolLiveStakeAmount parses one lovelace amount. An empty or NULL amount is
// zero, as the network total counted it.
func poolLiveStakeAmount(value any) (int64, error) {
	var text string
	switch v := value.(type) {
	case nil:
		return 0, nil
	case int64:
		if v < 0 {
			return 0, fmt.Errorf("negative pool live stake amount %d", v)
		}
		return v, nil
	case []byte:
		text = string(v)
	case string:
		text = v
	default:
		return 0, fmt.Errorf("pool live stake amount has type %T", value)
	}
	if text == "" {
		return 0, nil
	}
	parsed, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse pool live stake amount %q: %w", text, err)
	}
	if parsed > math.MaxInt64 {
		return 0, fmt.Errorf("pool live stake amount %d out of range", parsed)
	}
	return int64(parsed), nil
}

func addInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, errors.New("pool live stake sum overflows")
	}
	return a + b, nil
}
