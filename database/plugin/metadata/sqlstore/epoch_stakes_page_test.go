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
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

const slicedStakeCreds = 2*epochStakeSliceSize + 250

const slicedStakeEpochs = 6

// slicedStakeInputs is one epoch of a distribution in which every stake
// changes each epoch, as rewards change them on a live chain, and membership
// and registration shift a little, so each delta epoch opens a span per
// credential and the epochs differ.
func slicedStakeInputs(epoch uint64) []*models.RewardStakeInput {
	var ret []*models.RewardStakeInput
	for i := range slicedStakeCreds {
		if (i+int(epoch))%97 == 0 {
			continue
		}
		var tag uint8
		if i%50 == 0 {
			tag = 1
		}
		ret = append(ret, &models.RewardStakeInput{
			Epoch: epoch, CredentialTag: tag, StakingKey: deltaCredKey(i),
			PoolKeyHash:  deltaPoolKey(i % 3),
			Stake:        types.Uint64(uint64(i)*10 + epoch),
			Registered:   (i+int(epoch))%89 != 0,
			CapturedSlot: epoch * 100, BoundarySlot: epoch*100 + 10,
		})
	}
	return ret
}

// slicedStakeOrder is GetEpochStakes' order computed independently: the
// registered rows ranked script credentials first, then by hash and pool, cut
// into slices of epochStakeSliceSize, each slice reversed.
func slicedStakeOrder(inputs []*models.RewardStakeInput) []models.EpochStakeRow {
	var rows []models.EpochStakeRow
	for _, in := range inputs {
		if !in.Registered {
			continue
		}
		rows = append(rows, models.EpochStakeRow{
			PoolKeyHash: in.PoolKeyHash, CredentialTag: in.CredentialTag,
			StakingKey: in.StakingKey, Stake: uint64(in.Stake),
		})
	}
	slices.SortFunc(rows, func(a, b models.EpochStakeRow) int {
		if a.CredentialTag != b.CredentialTag {
			return int(b.CredentialTag) - int(a.CredentialTag)
		}
		if c := bytes.Compare(a.StakingKey, b.StakingKey); c != 0 {
			return c
		}
		return bytes.Compare(a.PoolKeyHash, b.PoolKeyHash)
	})
	for lo := 0; lo < len(rows); lo += epochStakeSliceSize {
		slices.Reverse(rows[lo:min(lo+epochStakeSliceSize, len(rows))])
	}
	return rows
}

// TestGetEpochStakesSlicedPagesKeepTheOrder pages full-row and delta epochs
// across slice boundaries, the short last slice, unbounded and oversized
// limits and negative offsets, and compares each page with the order ranked
// over the whole epoch.
func TestGetEpochStakesSlicedPagesKeepTheOrder(t *testing.T) {
	t.Parallel()
	store := newManagementTestStore(t)
	want := map[uint64][]models.EpochStakeRow{}
	for epoch := uint64(1); epoch <= slicedStakeEpochs; epoch++ {
		inputs := slicedStakeInputs(epoch)
		require.NoError(t, store.SaveRewardStakeInputSet(epoch, inputs, nil))
		want[epoch] = slicedStakeOrder(inputs)
	}
	full := slicedStakeInputs(slicedStakeEpochs + 10)
	require.NoError(t, store.SaveRewardStakeInputs(full, nil))
	want[slicedStakeEpochs+10] = slicedStakeOrder(full)

	type page struct{ limit, offset int }
	for epoch, rows := range want {
		total := len(rows)
		require.Greater(t, total, 2*epochStakeSliceSize, epoch)
		pages := []page{
			{100, 0}, {1, 0}, {100, -5}, {0, 0}, {0, 150}, {math.MaxInt, 3},
			{100, epochStakeSliceSize - 50}, {7, epochStakeSliceSize - 1},
			{100, epochStakeSliceSize}, {2500, epochStakeSliceSize - 300},
			{epochStakeSliceSize, epochStakeSliceSize},
			{100, 2*epochStakeSliceSize - 1}, {100, total - 100},
			{100, total - 1}, {total + 5, 0},
		}
		for _, p := range pages {
			name := fmt.Sprintf("epoch %d limit %d offset %d", epoch, p.limit, p.offset)
			got, gotTotal, err := store.GetEpochStakes(epoch, nil, p.limit, p.offset, nil)
			require.NoError(t, err, name)
			require.Equal(t, total, gotTotal, name)
			start := max(p.offset, 0)
			end := total
			if p.limit > 0 && p.limit < total-start {
				end = start + p.limit
			}
			require.Equal(t, rows[start:end], got, name)
		}
	}
}

// TestEpochStakesSpanReadChoosesTheSmallerSide reads the first page of the
// first and last delta epochs, where every stake changes each epoch. Spans
// opened at or before the first epoch are a sixth of the table, so its count
// and page name the first_epoch index; at the last epoch every span was opened
// before it and only its own set ends at or after it, so they name the
// last_epoch index. The page binds a rank run of the first slice alone.
func TestEpochStakesSpanReadChoosesTheSmallerSide(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	for epoch := uint64(1); epoch <= slicedStakeEpochs; epoch++ {
		require.NoError(t, store.SaveRewardStakeInputSet(
			epoch, slicedStakeInputs(epoch), nil,
		))
	}
	for epoch, index := range map[uint64]string{
		1:                 "idx_reward_stake_input_span_first",
		slicedStakeEpochs: "idx_reward_stake_input_span_last_pool_first",
	} {
		start := len(recorder.snapshot())
		_, _, err := store.GetEpochStakes(epoch, nil, 100, 0, nil)
		require.NoError(t, err)
		statements := recorder.snapshot()[start:]
		args := recorder.boundArgs()[start:]
		var count, page int
		for i, query := range statements {
			if !strings.Contains(query, "FROM reward_stake_input_span") ||
				!strings.Contains(query, "last_epoch >= ?") || args[i] == nil {
				continue
			}
			require.Contains(t, query,
				" FROM reward_stake_input_span INDEXED BY "+index+" WHERE ",
				"epoch %d", epoch)
			if strings.HasPrefix(query, "SELECT COUNT(*)") {
				count++
				continue
			}
			page++
			// Epoch, epoch, the run of rank rows (one slice from rank 0),
			// then the page within the run.
			require.Equal(t, []any{
				int64(epoch), int64(epoch),
				int64(epochStakeSliceSize), int64(0), int64(100),
			}, args[i], "epoch %d", epoch)
		}
		require.Equal(t, 1, count, "epoch %d count reads", epoch)
		require.Equal(t, 1, page, "epoch %d page reads", epoch)
	}
}

// TestEpochStakesSpanReadCountsLongLivedSpans reads the first delta epoch of
// a history in which most credentials never change, so their spans stay open
// and every later epoch opens spans only for the churning minority. The spans
// ending at or after the first epoch are the later ones plus the whole set
// still covering it; counting only the later ones makes that side look
// smaller than the spans opened at or before the epoch.
func TestEpochStakesSpanReadCountsLongLivedSpans(t *testing.T) {
	t.Parallel()
	store, recorder := newRecordingSQLiteStore(t)
	const stable, churn, epochs = 400, 200, 6
	for epoch := uint64(1); epoch <= epochs; epoch++ {
		var inputs []*models.RewardStakeInput
		for i := range stable + churn {
			stake := uint64(i) + 1
			if i >= stable {
				stake += epoch * 1000
			}
			inputs = append(inputs, &models.RewardStakeInput{
				Epoch: epoch, StakingKey: deltaCredKey(i),
				PoolKeyHash: deltaPoolKey(i % 3), Stake: types.Uint64(stake),
				Registered: true, CapturedSlot: epoch * 100,
				BoundarySlot: epoch*100 + 10,
			})
		}
		require.NoError(t, store.SaveRewardStakeInputSet(epoch, inputs, nil))
	}
	start := len(recorder.snapshot())
	_, total, err := store.GetEpochStakes(1, nil, 100, 0, nil)
	require.NoError(t, err)
	require.Equal(t, stable+churn, total)
	statements := recorder.snapshot()[start:]
	var count string
	for _, query := range statements {
		if strings.HasPrefix(query, "SELECT COUNT(*) FROM reward_stake_input_span") {
			count = query
		}
	}
	require.Contains(t, count, "INDEXED BY idx_reward_stake_input_span_first ")
}
