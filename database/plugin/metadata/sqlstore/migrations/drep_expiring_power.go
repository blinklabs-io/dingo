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

// drepExpiringPowerBackfill fills drep_expiring_power and
// drep_expiring_pending_credit from account, reward_live_stake and
// reward_account_output. Both are rebuilt from scratch so an interrupted run
// can be repeated.
func drepExpiringPowerBackfill(dialect string) Backfill {
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		power := DRepExpiringPowerRebuildSQL(dialect)
		pending := DRepExpiringPendingRebuildSQL(dialect, 0)
		if power == nil || pending == nil {
			return BatchResult{}, fmt.Errorf(
				"drep expiring power: unsupported dialect %q", dialect,
			)
		}
		for _, statement := range append(power, pending...) {
			if _, err := batch.Tx.ExecContext(ctx, statement); err != nil {
				return BatchResult{}, fmt.Errorf(
					"drep expiring power migration: %w", err,
				)
			}
		}
		return BatchResult{Cursor: "done", Done: true}, nil
	}
}

// DRepExpiringPowerRebuildSQL returns the statements that rebuild
// drep_expiring_power for dialect: the drep_voting_power sums restricted to
// accounts with a nonzero expiration_epoch, grouped by that epoch.
func DRepExpiringPowerRebuildSQL(dialect string) []string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return nil
	}
	return []string{
		"DELETE FROM drep_expiring_power",
		"INSERT INTO drep_expiring_power (drep_type, drep, expiration_epoch, power, missing)\n" +
			fmt.Sprintf(`SELECT a.drep_type, %s, a.expiration_epoch,
       SUM(COALESCE(CAST(NULLIF(r.utxo_stake, '') AS %s), 0) + COALESCE(CAST(NULLIF(a.reward, '') AS %s), 0)),
       SUM(CASE WHEN r.id IS NULL THEN 1 ELSE 0 END)
FROM account a
LEFT JOIN reward_live_stake r
  ON r.credential_tag = a.credential_tag
 AND r.staking_key = a.staking_key
 AND r.calculation_version = %d
WHERE %s AND a.expiration_epoch > 0
GROUP BY a.drep_type, %s, a.expiration_epoch`,
				d.key(), d.castType, d.castType, DRepVotingPowerStakeVersion,
				d.eligible(), d.key()),
	}
}

// DRepExpiringPendingRebuildSQL returns the statements that rebuild
// drep_expiring_pending_credit for dialect, for the epochs named by
// epochCount bind parameters (the epochs are the statements' arguments) or
// for every epoch when epochCount is zero: the drep_pending_credit sums
// restricted to accounts with a nonzero expiration_epoch, grouped by that
// epoch.
func DRepExpiringPendingRebuildSQL(dialect string, epochCount int) []string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return nil
	}
	deleteSQL := "DELETE FROM drep_expiring_pending_credit"
	where := ""
	if epochCount > 0 {
		in := "(" + strings.TrimSuffix(strings.Repeat("?, ", epochCount), ", ") + ")"
		deleteSQL += " WHERE epoch IN " + in
		where = "o.epoch IN " + in + " AND "
	}
	insert := "INSERT INTO drep_expiring_pending_credit (epoch, drep_type, drep, expiration_epoch, amount)\n" +
		fmt.Sprintf(`SELECT o.epoch, a.drep_type, %s, a.expiration_epoch, SUM(CAST(o.amount AS %s))
FROM reward_account_output o
JOIN account a
  ON a.credential_tag = o.credential_tag
 AND a.staking_key = o.staking_key
WHERE %so.spendable AND NOT o.guarded AND NOT o.folded AND %s AND a.expiration_epoch > 0
GROUP BY o.epoch, a.drep_type, %s, a.expiration_epoch`,
			d.key(), d.castType, where, d.eligible(), d.key())
	return []string{deleteSQL, insert}
}
