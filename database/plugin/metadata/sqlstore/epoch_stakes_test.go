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
	"bytes"
	"fmt"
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

// sliceTestInputs is an epoch of more than two slices across three pools:
// script and key credentials, a deregistered credential in each slice, and,
// when sharedKey is set, one key credential delegated under two pools, which
// only full rows can hold.
func sliceTestInputs(epoch uint64, sharedKey bool) []*models.RewardStakeInput {
	pools := [][]byte{
		bytesRepeat(0xd1, 28), bytesRepeat(0xd2, 28), bytesRepeat(0xd3, 28),
	}
	var inputs []*models.RewardStakeInput
	for n := range 2*epochStakeSliceSize + 517 {
		key := bytesRepeat(0xd0, 28)
		key[25], key[26], key[27] = byte(n>>16), byte(n>>8), byte(n)
		inputs = append(inputs, &models.RewardStakeInput{
			Epoch: epoch, CredentialTag: uint8(n % 7 / 6), StakingKey: key,
			PoolKeyHash:  pools[(n+n/7)%len(pools)],
			Stake:        types.Uint64(uint64(n) + 1),
			Registered:   n%997 != 3,
			CapturedSlot: epoch * 100, BoundarySlot: epoch*100 + 10,
		})
	}
	if sharedKey {
		shared := *inputs[1500]
		shared.PoolKeyHash = pools[0]
		if bytes.Equal(inputs[1500].PoolKeyHash, pools[0]) {
			shared.PoolKeyHash = pools[1]
		}
		inputs = append(inputs, &shared)
	}
	return inputs
}

// TestPoolEpochStakesInSlicesMatchGetEpochStakes pins that a pool's page
// read from the slice starts is the page GetEpochStakes returns, for full
// rows and a delta set of an epoch spanning several slices.
func TestPoolEpochStakesInSlicesMatchGetEpochStakes(t *testing.T) {
	t.Parallel()
	full := newManagementTestStore(t)
	require.NoError(t, full.SaveRewardStakeInputs(sliceTestInputs(7, true), nil))
	delta := newManagementTestStore(t)
	require.NoError(t, delta.SaveRewardStakeInputSet(
		7, sliceTestInputs(7, false), nil,
	))
	for name, store := range map[string]*Store{"full": full, "delta": delta} {
		starts, err := store.GetEpochStakeSliceStarts(7, nil)
		require.NoError(t, err, name)
		_, epochTotal, err := store.GetEpochStakes(7, nil, 1, 0, nil)
		require.NoError(t, err, name)
		require.Len(t, starts,
			(epochTotal+epochStakeSliceSize-1)/epochStakeSliceSize, name)
		for _, pool := range [][]byte{
			bytesRepeat(0xd1, 28), bytesRepeat(0xd2, 28),
			bytesRepeat(0xd3, 28), bytesRepeat(0xd4, 28),
		} {
			_, poolTotal, err := store.GetEpochStakes(7, pool, 1, 0, nil)
			require.NoError(t, err, name)
			for _, page := range [][2]int{
				{0, 0}, {2, 0}, {100, 0}, {7, 600}, {100, 640},
				{100, 1300}, {3, poolTotal - 1}, {5, poolTotal}, {1, 1 << 30},
				{2, -5}, {0, -5},
			} {
				msg := fmt.Sprintf("%s pool %x page %v", name, pool[0], page)
				want, wantTotal, err := store.GetEpochStakes(
					7, pool, page[0], page[1], nil,
				)
				require.NoError(t, err, msg)
				got, gotTotal, err := store.GetPoolEpochStakesInSlices(
					7, pool, starts, page[0], page[1], nil,
				)
				require.NoError(t, err, msg)
				require.Equal(t, wantTotal, gotTotal, msg)
				require.Equal(t, want, got, msg)
			}
		}
	}
}

// TestGetEpochStakeSet covers the identity of each storage form: storing an
// epoch's full rows again changes it, and an epoch with no rows has none.
func TestGetEpochStakeSet(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	_, found, err := store.GetEpochStakeSet(7, nil)
	require.NoError(t, err)
	require.False(t, found)

	inputs := sliceTestInputs(7, false)[:20]
	require.NoError(t, store.SaveRewardStakeInputs(inputs, nil))
	first, found, err := store.GetEpochStakeSet(7, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.False(t, first.Delta)
	// Input 3 is deregistered.
	require.Equal(t, uint64(19), first.Rows)
	require.Equal(t, uint64(700), first.CapturedSlot)
	require.Equal(t, uint64(710), first.BoundarySlot)
	require.NotZero(t, first.LastID)

	require.NoError(t, store.DeleteRewardInputsForEpoch(7, nil))
	require.NoError(t, store.SaveRewardStakeInputs(
		sliceTestInputs(7, false)[:20], nil,
	))
	again, found, err := store.GetEpochStakeSet(7, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.NotEqual(t, first, again)

	delta := newManagementTestStore(t)
	require.NoError(t, delta.SaveRewardStakeInputSet(7, inputs, nil))
	set, found, err := delta.GetEpochStakeSet(7, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, set.Delta)
	require.NotZero(t, set.LastID)
	require.Equal(t, uint64(700), set.CapturedSlot)
	require.Equal(t, uint64(710), set.BoundarySlot)

	// Storing the newest delta set again with the same slots and row count
	// but one credential under another pool is a different set.
	moved := sliceTestInputs(7, false)[:20]
	moved[5].PoolKeyHash = bytesRepeat(0xd4, 28)
	require.NoError(t, delta.DeleteRewardInputsForEpoch(7, nil))
	require.NoError(t, delta.SaveRewardStakeInputSet(7, moved, nil))
	again, found, err = delta.GetEpochStakeSet(7, nil)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, again.Delta)
	require.Equal(t, set.Rows, again.Rows)
	require.Equal(t, set.CapturedSlot, again.CapturedSlot)
	require.Equal(t, set.BoundarySlot, again.BoundarySlot)
	require.NotEqual(t, set, again)
}
