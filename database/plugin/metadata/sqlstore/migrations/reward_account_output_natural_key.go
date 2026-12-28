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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
)

const rewardOutputNaturalKeyBatchSize = 50_000

// rewardOutputNaturalKeyCursor is the durable progress of the copy: every row
// of the epochs before Epoch is copied, and of Epoch every pool up to Pool.
// Pool is nil when no pool of Epoch is copied yet.
type rewardOutputNaturalKeyCursor struct {
	Epoch  int64  `json:"epoch"`
	Pool   []byte `json:"pool"`
	Copied int64  `json:"copied"`
}

// rewardOutputNaturalKeyBackfill copies reward_account_output into its copy
// clustered on the natural key, whole pools at a time in key order, swaps the
// copy in under the original name, and recreates the secondary indexes.
func rewardOutputNaturalKeyBackfill(dialect string) Backfill {
	const (
		table     = "reward_account_output"
		clustered = table + "_clustered"
	)
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		legacy, err := columnExists(ctx, batch, dialect, table, "id")
		if err != nil {
			return BatchResult{}, err
		}
		if !legacy {
			// The swap already ran, or MySQL stopped part way through it.
			if err := completeSwap(
				ctx, batch, dialect, table, clustered,
			); err != nil {
				return BatchResult{}, err
			}
			if err := createRewardOutputIndexes(ctx, batch, dialect); err != nil {
				return BatchResult{}, err
			}
			return BatchResult{Cursor: batch.Cursor, Done: true}, nil
		}
		cursor := rewardOutputNaturalKeyCursor{Epoch: -1}
		if batch.Cursor != "" {
			if err := json.Unmarshal(
				[]byte(batch.Cursor), &cursor,
			); err != nil {
				return BatchResult{}, fmt.Errorf(
					"parse reward output cursor: %w", err,
				)
			}
		}
		rows, done, err := copyRewardOutputWindow(ctx, batch, dialect, &cursor)
		if err != nil {
			return BatchResult{}, err
		}
		if done {
			if err := swapRebuiltTable(
				ctx, batch, dialect, table, clustered,
				func() error {
					return verifyRewardOutputCopy(ctx, batch, cursor)
				},
			); err != nil {
				return BatchResult{}, err
			}
			if err := createRewardOutputIndexes(ctx, batch, dialect); err != nil {
				return BatchResult{}, err
			}
		}
		encoded, err := json.Marshal(cursor)
		if err != nil {
			return BatchResult{}, err
		}
		return BatchResult{Cursor: string(encoded), Rows: rows, Done: done}, nil
	}
}

// copyRewardOutputWindow copies the next pools after the cursor, holding at
// least Limit rows when the epoch has that many left, and advances the cursor.
// done reports that no row remains.
func copyRewardOutputWindow(
	ctx context.Context,
	batch Batch,
	dialect string,
	cursor *rewardOutputNaturalKeyCursor,
) (int64, bool, error) {
	source := "reward_account_output"
	if dialect == "sqlite" {
		source += " INDEXED BY idx_reward_account_output_epoch_pool_cred_type"
	}
	if cursor.Pool == nil {
		var next sql.NullInt64
		if err := batch.Tx.QueryRowContext(ctx, batch.Rebind(
			"SELECT MIN(epoch) FROM reward_account_output WHERE epoch > ?",
		), cursor.Epoch).Scan(&next); err != nil {
			return 0, false, fmt.Errorf("find next reward output epoch: %w", err)
		}
		if !next.Valid {
			return 0, true, nil
		}
		cursor.Epoch = next.Int64
	}
	where := " WHERE epoch = ?"
	args := []any{cursor.Epoch}
	if cursor.Pool != nil {
		where += " AND pool_key_hash > ?"
		args = append(args, cursor.Pool)
	}
	var upper []byte
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(
		"SELECT pool_key_hash FROM "+source+where+
			" ORDER BY pool_key_hash LIMIT 1 OFFSET ?",
	), append(args, max(batch.Limit-1, 0))...).Scan(&upper)
	bounded := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, false, fmt.Errorf("select reward output window: %w", err)
	}
	if bounded {
		where += " AND pool_key_hash <= ?"
		args = append(args, upper)
	}
	const columns = "staking_key, pool_key_hash, reward_type, epoch, " +
		"credential_tag, amount, spendable, guarded, captured_slot, " +
		"boundary_slot, folded"
	result, err := batch.Tx.ExecContext(ctx, batch.Rebind(
		"INSERT INTO reward_account_output_clustered ("+columns+") SELECT "+
			columns+" FROM "+source+where+
			" ORDER BY epoch, pool_key_hash, credential_tag, staking_key, "+
			"reward_type",
	), args...)
	if err != nil {
		return 0, false, fmt.Errorf("copy reward outputs: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return 0, false, fmt.Errorf("count copied reward outputs: %w", err)
	}
	slots := "INSERT INTO"
	suffix := " ON CONFLICT DO NOTHING"
	if dialect == "mysql" {
		slots, suffix = "INSERT IGNORE INTO", ""
	}
	if _, err := batch.Tx.ExecContext(ctx, batch.Rebind(
		slots+" reward_account_output_slot (captured_slot, epoch) "+
			"SELECT DISTINCT captured_slot, epoch FROM "+source+where+suffix,
	), args...); err != nil {
		return 0, false, fmt.Errorf("copy reward output slots: %w", err)
	}
	cursor.Copied += rows
	cursor.Pool = nil
	if bounded {
		// A non-nil empty hash still names a pool already copied.
		cursor.Pool = append([]byte{}, upper...)
	}
	return rows, false, nil
}

// verifyRewardOutputCopy refuses to drop the legacy table unless the copy
// holds exactly its rows.
func verifyRewardOutputCopy(
	ctx context.Context,
	batch Batch,
	cursor rewardOutputNaturalKeyCursor,
) error {
	var legacy, copied int64
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT COUNT(*) FROM reward_account_output",
	).Scan(&legacy); err != nil {
		return fmt.Errorf("count legacy reward outputs: %w", err)
	}
	if err := batch.Tx.QueryRowContext(
		ctx, "SELECT COUNT(*) FROM reward_account_output_clustered",
	).Scan(&copied); err != nil {
		return fmt.Errorf("count copied reward outputs: %w", err)
	}
	if legacy != copied || cursor.Copied != copied {
		return fmt.Errorf(
			"reward output copy is incomplete: legacy rows %d, copied %d, "+
				"rows in copy %d",
			legacy, cursor.Copied, copied,
		)
	}
	return nil
}

// createRewardOutputIndexes recreates the secondary indexes the swap dropped
// with the legacy table. It can be rerun. The full credential index stays
// dropped while a deferred-index rebuild is pending, which creates it; MySQL
// never drops it.
func createRewardOutputIndexes(
	ctx context.Context,
	batch Batch,
	dialect string,
) error {
	var pending int
	err := batch.Tx.QueryRowContext(ctx, batch.Rebind(`
SELECT 1 FROM sync_state WHERE sync_key = ?`), deferred.SyncStateKey).Scan(&pending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read deferred index marker: %w", err)
	}
	const credential = "credential_tag, staking_key, epoch, pool_key_hash, " +
		"reward_type"
	const unfolded = "`spendable` = TRUE AND `guarded` = FALSE " +
		"AND `folded` = FALSE"
	type index struct{ name, columns, where string }
	// Created in the order earlier versions created them: SQLite breaks a tie
	// between the two credential indexes in favor of the newer, and the
	// unfolded reads need the partial one.
	indexes := []index{
		{
			"idx_reward_account_output_pending_round",
			"spendable, guarded, folded, epoch", unfolded,
		},
	}
	if pending == 0 || dialect == "mysql" {
		indexes = append(indexes, index{
			"idx_reward_account_output_credential_epoch", credential, "",
		})
	}
	// MySQL has no partial indexes.
	if dialect != "mysql" {
		indexes = append(indexes, index{
			"idx_reward_account_output_credential_unfolded",
			credential, "NOT `folded`",
		})
	}
	for _, index := range indexes {
		statement := "CREATE INDEX IF NOT EXISTS " + index.name + //nolint:gosec // G202: identifiers are the constants above
			" ON reward_account_output (" + index.columns + ")"
		if index.where != "" {
			statement += " WHERE " + index.where
		}
		// The backquoted predicates match the earlier SQLite definitions.
		if dialect == "postgres" {
			statement = strings.ReplaceAll(statement, "`", "")
		}
		if dialect == "mysql" {
			// MySQL has neither partial indexes nor IF NOT EXISTS.
			var count int
			if err := batch.Tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM information_schema.statistics
WHERE table_schema = DATABASE() AND table_name = 'reward_account_output'
  AND index_name = ?`, index.name).Scan(&count); err != nil {
				return fmt.Errorf("look up index %s: %w", index.name, err)
			}
			if count > 0 {
				continue
			}
			statement = "CREATE INDEX " + index.name +
				" ON reward_account_output (" + index.columns + ")"
		}
		if _, err := batch.Tx.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create %s: %w", index.name, err)
		}
	}
	return nil
}
