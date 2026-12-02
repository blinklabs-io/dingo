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
	"fmt"
	"strings"
)

// drepPendingCreditBackfill fills drep_pending_credit from the account and
// reward_account_output tables. The table is rebuilt from scratch so an
// interrupted run can be repeated.
func drepPendingCreditBackfill(dialect string) Backfill {
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		statements := DRepPendingCreditRebuildSQL(dialect, 0)
		if statements == nil {
			return BatchResult{}, fmt.Errorf(
				"drep pending credit: unsupported dialect %q", dialect,
			)
		}
		for _, statement := range statements {
			if _, err := batch.Tx.ExecContext(ctx, statement); err != nil {
				return BatchResult{}, fmt.Errorf(
					"drep pending credit migration: %w", err,
				)
			}
		}
		return BatchResult{Cursor: "done", Done: true}, nil
	}
}

// DRepPendingCreditRebuildSQL returns the statements that rebuild
// drep_pending_credit for dialect, for the epochs named by epochCount bind
// parameters (the epochs are the statements' arguments, the DELETE's first)
// or for every epoch when epochCount is zero.
//
// A reward output contributes its amount to the DRep its credential's active
// account delegates to while the output is spendable, unguarded and unfolded.
// Predefined DReps (types 2 and 3) are keyed with an empty drep.
func DRepPendingCreditRebuildSQL(dialect string, epochCount int) []string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return nil
	}
	deleteSQL := "DELETE FROM drep_pending_credit"
	where := ""
	if epochCount > 0 {
		in := "(" + strings.TrimSuffix(strings.Repeat("?, ", epochCount), ", ") + ")"
		deleteSQL += " WHERE epoch IN " + in
		where = "o.epoch IN " + in + " AND "
	}
	insert := "INSERT INTO drep_pending_credit (epoch, drep_type, drep, amount)\n" +
		d.pendingSum(where)
	return []string{deleteSQL, insert}
}

// DRepPendingCreditSumSQL returns the query that sums every row of
// drep_pending_credit from account and reward_account_output: epoch,
// drep_type, drep, amount.
func DRepPendingCreditSumSQL(dialect string) string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return ""
	}
	return d.pendingSum("")
}

func (d *drepPowerDialect) pendingSum(where string) string {
	return fmt.Sprintf(`SELECT o.epoch, a.drep_type, %s, SUM(CAST(o.amount AS %s))
FROM reward_account_output o
JOIN account a
  ON a.credential_tag = o.credential_tag
 AND a.staking_key = o.staking_key
WHERE %so.spendable AND NOT o.guarded AND NOT o.folded AND %s
GROUP BY o.epoch, a.drep_type, %s`,
		d.key(), d.castType, where, d.eligible("a"), d.key())
}
