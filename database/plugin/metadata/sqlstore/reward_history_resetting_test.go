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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

// A round clearing its previous outputs in batches leaves the epoch partly
// deleted between transactions; reward history must not return those rows
// until the clearing ends, and must keep returning other epochs.
func TestRewardHistoryHidesAnEpochWhoseRoundIsResetting(t *testing.T) {
	t.Parallel()
	store, _ := newRecordingSQLiteStore(t)
	staking := bytesRepeat(0x11, 28)
	pool := bytesRepeat(0x31, 28)
	var outputs []*models.RewardAccountOutput
	for _, epoch := range []uint64{1, 2} {
		outputs = append(outputs, &models.RewardAccountOutput{
			Epoch: epoch, StakingKey: staking, PoolKeyHash: pool,
			RewardType: "member", Amount: types.Uint64(epoch),
			Spendable: true,
		})
	}
	require.NoError(t, store.SaveRewardAccountOutputs(outputs, nil))

	read := func() ([]*models.RewardAccountOutput, int) {
		got, err := store.GetRewardAccountOutputsByCredential(
			0, staking, 10, 0, "asc", nil,
		)
		require.NoError(t, err)
		count, err := store.CountRewardAccountOutputsByCredential(
			0, staking, nil,
		)
		require.NoError(t, err)
		return got, count
	}
	got, count := read()
	require.Len(t, got, 2)
	require.Equal(t, 2, count)

	key := models.RewardPrecomputeCursorPrefix + "2"
	require.NoError(t, store.SetSyncState(
		key, `{"format_version":3,"snapshot_epoch":2,"resetting":true}`, nil,
	))
	got, count = read()
	require.Len(t, got, 1)
	require.Equal(t, uint64(1), got[0].Epoch)
	require.Equal(t, 1, count)

	require.NoError(t, store.SetSyncState(
		key, `{"format_version":3,"snapshot_epoch":2,"done":true}`, nil,
	))
	got, count = read()
	require.Len(t, got, 2)
	require.Equal(t, 2, count)
}
