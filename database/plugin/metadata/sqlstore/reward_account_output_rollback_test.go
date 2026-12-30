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
	"errors"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/stretchr/testify/require"
)

// Both rollback paths delete exactly the outputs captured after the slot,
// whether an epoch's outputs share a slot, hold several, or moved by upsert.
func TestRewardAccountOutputRollbackByCapturedSlot(t *testing.T) {
	t.Parallel()
	facts := metadata.FactTable{
		Name: "reward_account_output", SlotColumns: []string{"captured_slot"},
	}
	for name, rollback := range map[string]func(*Store, uint64) error{
		"state": func(store *Store, slot uint64) error {
			return store.DeleteRewardStateAfterSlot(slot, nil)
		},
		"facts": func(store *Store, slot uint64) error {
			txn := store.Transaction(t.Context())
			if err := store.DeleteFactRowsAfter(facts, slot, txn); err != nil {
				return errors.Join(err, txn.Rollback())
			}
			return txn.Commit()
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store := newManagementTestStore(t)
			output := func(epoch, slot uint64, key byte) *models.RewardAccountOutput {
				return &models.RewardAccountOutput{
					Epoch: epoch, CapturedSlot: slot, BoundarySlot: 1000,
					StakingKey: []byte{key}, PoolKeyHash: []byte{9},
					RewardType: "member", Spendable: true,
				}
			}
			require.NoError(t, store.SaveRewardAccountOutputs(
				[]*models.RewardAccountOutput{
					output(1, 100, 1), output(2, 200, 2), output(2, 300, 3),
					output(3, 100, 4), output(4, 400, 5),
				}, nil,
			))
			// The upsert moves one output to a later slot.
			require.NoError(t, store.SaveRewardAccountOutputs(
				[]*models.RewardAccountOutput{output(3, 500, 4)}, nil,
			))
			require.NoError(t, rollback(store, 200))

			rows, err := store.writeDB.Query(`SELECT epoch, captured_slot
FROM reward_account_output ORDER BY epoch, captured_slot`)
			require.NoError(t, err)
			defer func() { require.NoError(t, rows.Close()) }()
			var left []string
			for rows.Next() {
				var epoch, slot int
				require.NoError(t, rows.Scan(&epoch, &slot))
				left = append(left, fmt.Sprintf("%d@%d", epoch, slot))
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"1@100", "2@200"}, left)
		})
	}
}
