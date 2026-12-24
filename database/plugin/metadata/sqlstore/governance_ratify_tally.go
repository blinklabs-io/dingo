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
	"fmt"
	"strings"

	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
)

var _ metadata.GovernanceRatifyTallyStore = (*Store)(nil)

const governanceRatifyTallyColumns = "epoch, boundary_slot, proposal_id, " +
	"evaluation_order, evaluated, accepted, reason, " +
	"drep_yes, drep_no, drep_abstain, drep_denominator, drep_threshold, drep_met, " +
	"spo_yes, spo_no, spo_abstain, spo_denominator, spo_threshold, spo_met, " +
	"cc_yes, cc_no, cc_abstain, cc_denominator, cc_threshold, cc_met"

// governanceRatifyTallyColumnCount is the number of columns above.
const governanceRatifyTallyColumnCount = 25

// SaveGovernanceRatifyTallies implements
// metadata.GovernanceRatifyTallyStore. The epoch's rows are replaced, so a
// boundary derived again leaves no tally the new evaluation lacks.
func (s *Store) SaveGovernanceRatifyTallies(
	epoch uint64,
	boundarySlot uint64,
	tallies []metadata.GovernanceRatifyTally,
	txn types.Txn,
) error {
	sqlEpoch, err := checkedInt64(epoch)
	if err != nil {
		return err
	}
	sqlSlot, err := checkedInt64(boundarySlot)
	if err != nil {
		return err
	}
	err = s.withWriteTransaction(
		txn,
		func(db queryer, ctx context.Context) error {
			if _, err := db.ExecContext(
				ctx,
				s.dialect.Rebind(
					"DELETE FROM governance_ratify_tally WHERE epoch = ?",
				),
				sqlEpoch,
			); err != nil {
				return err
			}
			rowsPerStatement := max(
				1, s.dialect.ParameterLimit()/governanceRatifyTallyColumnCount,
			)
			placeholders := "(" + strings.TrimSuffix(
				strings.Repeat("?, ", governanceRatifyTallyColumnCount), ", ",
			) + ")"
			for start := 0; start < len(tallies); start += rowsPerStatement {
				end := min(start+rowsPerStatement, len(tallies))
				var sb strings.Builder
				sb.WriteString("INSERT INTO governance_ratify_tally (" +
					governanceRatifyTallyColumns + ") VALUES ")
				args := make(
					[]any, 0, (end-start)*governanceRatifyTallyColumnCount,
				)
				for i, t := range tallies[start:end] {
					if i > 0 {
						sb.WriteString(", ")
					}
					sb.WriteString(placeholders)
					proposalID, err := checkedInt64(uint64(t.ProposalID))
					if err != nil {
						return err
					}
					args = append(args,
						sqlEpoch, sqlSlot, proposalID, int64(start+i),
						t.Evaluated, t.Accepted, t.Reason,
					)
					for _, g := range []metadata.GovernanceRatifyGroupTally{
						t.DRep, t.SPO, t.CC,
					} {
						groupArgs, err := governanceRatifyGroupArgs(
							g, t.Evaluated,
						)
						if err != nil {
							return err
						}
						args = append(args, groupArgs...)
					}
				}
				if _, err := db.ExecContext(
					ctx, s.dialect.Rebind(sb.String()), args...,
				); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		return fmt.Errorf(
			"save governance ratify tallies of epoch %d: %w", epoch, err,
		)
	}
	return nil
}

// governanceRatifyGroupArgs returns a group's six column values in table
// order. A proposal RATIFY did not evaluate has a NULL threshold and met, and
// so does a threshold for a group that does not gate the action.
func governanceRatifyGroupArgs(
	g metadata.GovernanceRatifyGroupTally,
	evaluated bool,
) ([]any, error) {
	values := make([]any, 0, 6)
	for _, v := range []uint64{g.Yes, g.No, g.Abstain, g.Denominator} {
		n, err := checkedInt64(v)
		if err != nil {
			return nil, err
		}
		values = append(values, n)
	}
	var threshold any
	if evaluated && g.Threshold != "" {
		threshold = g.Threshold
	}
	var met any
	if evaluated {
		met = g.Met
	}
	return append(values, threshold, met), nil
}
