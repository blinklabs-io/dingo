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

// TestGetEpochStakesPastTheEnd covers a page that starts at or past the
// registered total: it is empty and still reports the real total, which counts
// registered stakes only.
func TestGetEpochStakesPastTheEnd(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	var inputs []*models.RewardStakeInput
	for i := range 5 {
		key := bytesRepeat(0xe0, 28)
		key[27] = byte(i)
		inputs = append(inputs, &models.RewardStakeInput{
			Epoch: 7, CredentialTag: 0, StakingKey: key,
			PoolKeyHash: bytesRepeat(0xe1, 28),
			Stake:       types.Uint64(uint64(i) + 1),
			// The last stake is deregistered and must not be counted.
			Registered: i < 4,
		})
	}
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))

	rows, total, err := store.GetEpochStakes(7, nil, 2, 2, nil)
	require.NoError(t, err)
	require.Equal(t, 4, total)
	require.Len(t, rows, 2)

	for _, offset := range []int{4, 5, 1000} {
		rows, total, err = store.GetEpochStakes(7, nil, 2, offset, nil)
		require.NoError(t, err, offset)
		require.Equal(t, 4, total, offset)
		require.NotNil(t, rows, offset)
		require.Empty(t, rows, offset)
	}

	rows, total, err = store.GetEpochStakes(
		7, bytesRepeat(0xe1, 28), 2, 4, nil,
	)
	require.NoError(t, err)
	require.Equal(t, 4, total)
	require.Empty(t, rows)
}

// TestGetEpochStakesPastTheEndSkipsPageQuery covers the skip itself. An OFFSET
// past the end returns no rows whether or not the page query runs, so the
// fixture removes the column only the page query selects: any page query then
// fails, and a page past the total succeeds only if it never runs.
func TestGetEpochStakesPastTheEndSkipsPageQuery(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	var inputs []*models.RewardStakeInput
	for i := range 3 {
		key := bytesRepeat(0xe2, 28)
		key[27] = byte(i)
		inputs = append(inputs, &models.RewardStakeInput{
			Epoch: 7, CredentialTag: 0, StakingKey: key,
			PoolKeyHash: bytesRepeat(0xe3, 28),
			Stake:       types.Uint64(uint64(i) + 1), Registered: true,
		})
	}
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))
	_, err := store.writeDB.Exec(
		`ALTER TABLE reward_stake_input DROP COLUMN stake`,
	)
	require.NoError(t, err)

	// An in-range page must run the page query, which now fails.
	_, _, err = store.GetEpochStakes(7, nil, 2, 0, nil)
	require.Error(t, err)

	for _, offset := range []int{3, 4, 1000} {
		rows, total, err := store.GetEpochStakes(7, nil, 2, offset, nil)
		require.NoError(t, err, offset)
		require.Equal(t, 3, total, offset)
		require.Empty(t, rows, offset)
	}
}

// TestGetEpochStakesOrder pins db-sync's epoch_stake insertion order, which
// Blockfrost pages by: credentials ranked script first then by hash, cut
// into slices of epochStakeSliceSize, each slice listed in reverse. The pool
// route keeps the epoch-wide slices.
func TestGetEpochStakesOrder(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	poolA := bytesRepeat(0xe4, 28)
	poolB := bytesRepeat(0xe6, 28)
	keyCred := func(n int) []byte {
		key := bytesRepeat(0xe5, 28)
		key[26], key[27] = byte(n>>8), byte(n)
		return key
	}
	// One script credential with the highest hash, then key credentials
	// 0..sliceSize, so the ranked epoch spans two slices.
	script := bytesRepeat(0xff, 28)
	inputs := []*models.RewardStakeInput{{
		Epoch: 7, StakingKey: script, CredentialTag: 1, PoolKeyHash: poolA,
		Stake: 1, Registered: true,
	}}
	// Stored in descending credential order so insert order matches no
	// expected order by accident.
	for n := epochStakeSliceSize; n >= 0; n-- {
		pool := poolB
		if n == 0 || n >= epochStakeSliceSize-1 {
			pool = poolA
		}
		inputs = append(inputs, &models.RewardStakeInput{
			Epoch: 7, StakingKey: keyCred(n), PoolKeyHash: pool,
			Stake: types.Uint64(uint64(n)), Registered: true,
		})
	}
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))
	keys := func(rows []models.EpochStakeRow) [][]byte {
		ret := make([][]byte, 0, len(rows))
		for _, row := range rows {
			ret = append(ret, row.StakingKey)
		}
		return ret
	}

	rows, total, err := store.GetEpochStakes(7, nil, 2, 0, nil)
	require.NoError(t, err)
	require.Equal(t, epochStakeSliceSize+2, total)
	require.Equal(t, [][]byte{
		keyCred(epochStakeSliceSize - 2), keyCred(epochStakeSliceSize - 3),
	}, keys(rows))
	rows, _, err = store.GetEpochStakes(
		7, nil, 4, epochStakeSliceSize-2, nil,
	)
	require.NoError(t, err)
	require.Equal(t, [][]byte{
		keyCred(0), script,
		keyCred(epochStakeSliceSize), keyCred(epochStakeSliceSize - 1),
	}, keys(rows))

	rows, total, err = store.GetEpochStakes(7, poolA, 10, 0, nil)
	require.NoError(t, err)
	require.Equal(t, 4, total)
	require.Equal(t, [][]byte{
		keyCred(0), script,
		keyCred(epochStakeSliceSize), keyCred(epochStakeSliceSize - 1),
	}, keys(rows))
}
