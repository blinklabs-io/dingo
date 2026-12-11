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
	"fmt"
)

// epochStakeSpanFrom is epochStakeDeltaFrom naming the span index SQLite
// reads a delta epoch through. No index orders spans by covering epoch, so the
// read walks either every span opened at or before the epoch
// (idx_reward_stake_input_span_first, fetching each row to test last_epoch) or
// every span that ends at or after it (idx_reward_stake_input_span_last_pool_first,
// testing first_epoch in the index). The planner cannot size either side and
// otherwise skip-scans idx_reward_stake_input_span_cred_first, fetching every
// span of the table. Captures open spans in epoch order, so AUTOINCREMENT ids
// split the table at the epoch: the first side is the spans below the split,
// the last side the spans above it plus the spans covering the epoch, which
// number covering (the epoch mark's row_count). The sizes only choose the
// index, never the rows.
func (s *Store) epochStakeSpanFrom(
	ctx context.Context,
	db queryer,
	epoch int64,
	covering int64,
) (string, error) {
	if s.dialect.Name() != "sqlite" {
		return epochStakeDeltaFrom, nil
	}
	var lowest, highest, after sql.NullInt64
	if err := db.QueryRowContext(
		ctx,
		`SELECT (SELECT MIN(id) FROM reward_stake_input_span),
(SELECT MAX(id) FROM reward_stake_input_span),
(SELECT id FROM reward_stake_input_span WHERE first_epoch > ?
 ORDER BY first_epoch LIMIT 1)`,
		epoch,
	).Scan(&lowest, &highest, &after); err != nil {
		return "", fmt.Errorf("size epoch stake spans: %w", err)
	}
	index := "idx_reward_stake_input_span_last_pool_first"
	if lowest.Valid && highest.Valid {
		split := highest.Int64 + 1
		if after.Valid {
			split = after.Int64
		}
		// An entry read through the first_epoch index also fetches its row.
		if 2*(split-lowest.Int64) < highest.Int64+1-split+covering {
			index = "idx_reward_stake_input_span_first"
		}
	}
	return " FROM reward_stake_input_span INDEXED BY " + index +
		" WHERE first_epoch <= ? AND last_epoch >= ? AND registered = TRUE", nil
}

// epochStakeSlicesPage pages epochStakeOrderedPage(from, false) by ranking
// only the slices the page touches. Slices are listed in rank order, so the
// page's rows are ranked within the run of whole slices from the one holding
// offset to the one holding the page's last row; that run starts on a slice
// boundary, so ranking it alone cuts the same slices. offset must lie in
// [0, total) and limit must be positive.
func epochStakeSlicesPage(
	from string,
	args []any,
	total int,
	limit int,
	offset int,
) (string, []any) {
	last := total - 1
	if limit < total-offset {
		last = offset + limit - 1
	}
	first := offset - offset%epochStakeSliceSize
	end := min(last-last%epochStakeSliceSize+epochStakeSliceSize, total)
	run := " FROM (SELECT pool_key_hash, credential_tag, staking_key, stake" +
		from +
		" ORDER BY credential_tag DESC, staking_key ASC, pool_key_hash ASC" +
		" LIMIT ? OFFSET ?) run"
	runArgs := append(append([]any{}, args...), end-first, first)
	return addLimitOffset(
		epochStakeOrderedPage(run, false), runArgs, limit, offset-first,
	)
}
