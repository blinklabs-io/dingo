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
	"fmt"
	"strings"
)

// poolLiveStakeFundedBackfill fills pool_live_stake.funded, one range of pool
// key hashes per batch with the cursor of poolLiveStakeBackfill. A pool's
// funded count is its registered reward_live_stake rows with a positive
// utxo_stake plus reward_stake. Each batch writes the count rather than adding
// to it, so a repeated batch is idempotent.
func poolLiveStakeFundedBackfill(
	ctx context.Context,
	batch Batch,
) (BatchResult, error) {
	var last []byte
	if batch.Cursor != "" {
		parsed, err := hex.DecodeString(batch.Cursor)
		if err != nil {
			return BatchResult{}, fmt.Errorf(
				"parse pool live stake funded cursor: %w", err,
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
	funded := make(map[string]int64, len(pools))
	args := make([]any, 0, len(pools))
	for _, pool := range pools {
		funded[string(pool)] = 0
		args = append(args, pool)
	}
	in := strings.TrimSuffix(strings.Repeat("?, ", len(pools)), ", ")
	rows, err := batch.Tx.QueryContext(ctx, batch.Rebind(`
SELECT pool_key_hash, utxo_stake, reward_stake FROM reward_live_stake
WHERE registered = TRUE AND pool_key_hash IN (`+in+`)`), args...)
	if err != nil {
		return BatchResult{}, fmt.Errorf("read funded pool live stake: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pool, utxo, reward any
		if err := rows.Scan(&pool, &utxo, &reward); err != nil {
			return BatchResult{}, fmt.Errorf(
				"scan funded pool live stake: %w", err,
			)
		}
		key, ok := pool.([]byte)
		if !ok {
			return BatchResult{}, fmt.Errorf(
				"pool live stake key has type %T", pool,
			)
		}
		u, err := poolLiveStakeAmount(utxo)
		if err != nil {
			return BatchResult{}, err
		}
		r, err := poolLiveStakeAmount(reward)
		if err != nil {
			return BatchResult{}, err
		}
		if u > 0 || r > 0 {
			funded[string(key)]++
		}
	}
	if err := rows.Err(); err != nil {
		return BatchResult{}, fmt.Errorf("read funded pool live stake: %w", err)
	}
	if err := rows.Close(); err != nil {
		return BatchResult{}, err
	}
	for _, pool := range pools {
		if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
			`UPDATE pool_live_stake SET funded = ? WHERE pool_key_hash = ?`,
		), funded[string(pool)], pool); err != nil {
			return BatchResult{}, fmt.Errorf("write funded pool live stake: %w", err)
		}
	}
	return BatchResult{
		Cursor: hex.EncodeToString(pools[len(pools)-1]),
		Rows:   int64(len(pools)),
	}, nil
}
