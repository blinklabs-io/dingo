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
)

// DRepVotingPowerStakeVersion is the reward_live_stake calculation_version
// the drep_voting_power maintenance accepts. It is a frozen copy of the model
// constant: a row of any other version is treated as absent, exactly as the
// voting-power read queries treat it, so changing the model constant requires
// a migration that rebuilds the table.
const DRepVotingPowerStakeVersion = 3

// drepVotingPowerBackfill fills drep_voting_power from account and
// reward_live_stake. The table is rebuilt from scratch so an interrupted run
// can be repeated.
func drepVotingPowerBackfill(dialect string) Backfill {
	return func(ctx context.Context, batch Batch) (BatchResult, error) {
		d := drepPowerDialects[dialect]
		if d == nil {
			return BatchResult{}, fmt.Errorf(
				"drep voting power: unsupported dialect %q", dialect,
			)
		}
		statements := []string{"DELETE FROM drep_voting_power", d.backfill()}
		for _, statement := range statements {
			if _, err := batch.Tx.ExecContext(ctx, statement); err != nil {
				return BatchResult{}, fmt.Errorf(
					"drep voting power migration: %w", err,
				)
			}
		}
		return BatchResult{Cursor: "done", Done: true}, nil
	}
}

// DRepVotingPowerRebuildSQL returns the statements that rebuild
// drep_voting_power from account and reward_live_stake for dialect.
func DRepVotingPowerRebuildSQL(dialect string) []string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return nil
	}
	return []string{"DELETE FROM drep_voting_power", d.backfill()}
}

// DRepVotingPowerSumSQL returns the query that sums every row of
// drep_voting_power from account and reward_live_stake: drep_type, drep,
// power, missing.
func DRepVotingPowerSumSQL(dialect string) string {
	d := drepPowerDialects[dialect]
	if d == nil {
		return ""
	}
	return d.sum()
}

// drepPowerDialect renders the rebuild SQL for one backend.
//
// An account contributes to the (drep_type, drep) row it delegates to while it
// is active: its reward balance plus its reward_live_stake UTxO total, and one
// to missing when it has no reward_live_stake row of the accepted version.
// Predefined DReps (types 2 and 3) are keyed with an empty drep.
type drepPowerDialect struct {
	name     string
	castType string
	emptyKey string
}

var drepPowerDialects = map[string]*drepPowerDialect{
	"sqlite":   {name: "sqlite", castType: "INTEGER", emptyKey: "x''"},
	"postgres": {name: "postgres", castType: "BIGINT", emptyKey: "''::bytea"},
	"mysql":    {name: "mysql", castType: "SIGNED", emptyKey: "''"},
}

// eligible is the predicate an account a contributes to a DRep under.
func (d *drepPowerDialect) eligible() string {
	return "a.active = TRUE AND ((a.drep_type IN (0, 1) AND a.drep IS NOT NULL) OR a.drep_type IN (2, 3))"
}

func (d *drepPowerDialect) key() string {
	return fmt.Sprintf(
		"CASE WHEN a.drep_type IN (0, 1) THEN a.drep ELSE %s END",
		d.emptyKey,
	)
}

func (d *drepPowerDialect) backfill() string {
	return "INSERT INTO drep_voting_power (drep_type, drep, power, missing)\n" + d.sum()
}

func (d *drepPowerDialect) sum() string {
	return fmt.Sprintf(`SELECT a.drep_type, %s,
       SUM(COALESCE(CAST(NULLIF(r.utxo_stake, '') AS %s), 0) + COALESCE(CAST(NULLIF(a.reward, '') AS %s), 0)),
       SUM(CASE WHEN r.id IS NULL THEN 1 ELSE 0 END)
FROM account a
LEFT JOIN reward_live_stake r
  ON r.credential_tag = a.credential_tag
 AND r.staking_key = a.staking_key
 AND r.calculation_version = %d
WHERE %s
GROUP BY a.drep_type, %s`,
		d.key(), d.castType, d.castType, DRepVotingPowerStakeVersion,
		d.eligible(), d.key(),
	)
}
