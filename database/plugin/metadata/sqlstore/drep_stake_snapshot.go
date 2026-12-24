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

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/types"
)

var _ metadata.DRepStakeSnapshotStore = (*Store)(nil)

// SaveDRepStakeSnapshot implements metadata.DRepStakeSnapshotStore. The
// epoch's rows are replaced, so a boundary derived again leaves no DRep the
// new distribution lacks.
func (s *Store) SaveDRepStakeSnapshot(
	epoch uint64,
	boundarySlot uint64,
	dist []models.DRepStakeDistributionEntry,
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
					"DELETE FROM drep_stake_snapshot WHERE epoch = ?",
				),
				sqlEpoch,
			); err != nil {
				return err
			}
			const columns = 5
			rowsPerStatement := max(1, s.dialect.ParameterLimit()/columns)
			for start := 0; start < len(dist); start += rowsPerStatement {
				end := min(start+rowsPerStatement, len(dist))
				var sb strings.Builder
				sb.WriteString("INSERT INTO drep_stake_snapshot " +
					"(epoch, drep_type, drep, amount, boundary_slot) VALUES ")
				args := make([]any, 0, (end-start)*columns)
				for i, e := range dist[start:end] {
					amount, err := checkedInt64(e.Stake)
					if err != nil {
						return err
					}
					if i > 0 {
						sb.WriteString(", ")
					}
					sb.WriteString("(?, ?, ?, ?, ?)")
					// The predefined DReps have no credential; drep is
					// NOT NULL, so they are stored with an empty one.
					drep := e.Credential
					if drep == nil {
						drep = []byte{}
					}
					args = append(args,
						sqlEpoch, int64(e.DRepType), drep, amount, sqlSlot,
					)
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
		return fmt.Errorf("save drep stake snapshot of epoch %d: %w", epoch, err)
	}
	return nil
}
