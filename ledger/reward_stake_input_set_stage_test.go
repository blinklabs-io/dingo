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

package ledger

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

func stagedStakeRows(epoch uint64, n int) []*models.RewardStakeInput {
	out := make([]*models.RewardStakeInput, 0, n)
	for i := range n {
		out = append(out, &models.RewardStakeInput{
			PoolKeyHash:  bytes.Repeat([]byte{1}, 28),
			StakingKey:   bytes.Repeat([]byte{byte(i + 1)}, 28),
			Epoch:        epoch,
			Registered:   true,
			CapturedSlot: 90,
			BoundarySlot: 100,
		})
	}
	return out
}

// The boundary's save of a complete set reaches the set marked as one, so the
// set can keep it as the change from the epoch before; a set whose rows are of
// another epoch is staged as plain rows.
func TestSaveRewardStakeInputSetStagesACompleteSet(t *testing.T) {
	t.Parallel()
	batch := &utxoSetBatch{}
	ls := overlayLedger(batch)
	staging := stagingLedgerDB{ls: ls}

	require.NoError(t, staging.SaveRewardStakeInputSet(
		7, stagedStakeRows(7, 3), batch.txn,
	))
	mixed := append(stagedStakeRows(8, 2), stagedStakeRows(9, 1)...)
	require.NoError(t, staging.SaveRewardStakeInputSet(8, mixed, batch.txn))
	require.NoError(t, staging.SaveRewardStakeInputs(
		stagedStakeRows(10, 2), batch.txn,
	))

	var complete, plain []uint64
	for _, c := range batch.rewardInputs {
		require.Equal(t, RewardInputStakes, c.Kind)
		if c.Complete {
			complete = append(complete, c.Epoch)
		} else {
			plain = append(plain, c.Epoch)
		}
	}
	require.Equal(t, []uint64{7}, complete)
	require.Equal(t, []uint64{8, 9, 10}, plain)
}

// A staged rollback that undoes some of a complete set's rows leaves rows that
// are no longer the whole set.
func TestStagedRollbackLeavesNoCompleteSetOfPartialRows(t *testing.T) {
	t.Parallel()
	rows := stagedStakeRows(7, 3)
	rows[2].CapturedSlot, rows[2].BoundarySlot = 190, 200
	changes := []RewardInputChange{
		{Kind: RewardInputStakes, Epoch: 7, Stakes: rows, Complete: true},
		{
			Kind: RewardInputStakes, Epoch: 8, Complete: true,
			Stakes: stagedStakeRows(8, 2),
		},
	}
	kept := dropRewardInputsAfter(changes, 100)
	require.Len(t, kept, 2)
	require.False(t, kept[0].Complete)
	require.Len(t, kept[0].Stakes, 2)
	require.True(t, kept[1].Complete)
	require.Len(t, kept[1].Stakes, 2)
}
