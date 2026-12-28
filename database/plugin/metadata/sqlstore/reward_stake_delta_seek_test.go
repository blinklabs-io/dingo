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
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const seekTestCredentials = 1100

func seekTestInputs(
	epoch uint64, count int, stake func(int) uint64,
) ([]*models.RewardStakeInput, []models.StakeCredentialRef) {
	rows := make([]*models.RewardStakeInput, count)
	refs := make([]models.StakeCredentialRef, count)
	for i := range count {
		tag := uint8(i % 2)
		rows[i] = &models.RewardStakeInput{
			Epoch:         epoch,
			CapturedSlot:  epoch * 100,
			BoundarySlot:  epoch*100 + 1,
			CredentialTag: tag,
			StakingKey:    deltaCredKey(i),
			PoolKeyHash:   deltaPoolKey(i % 4),
			Stake:         types.Uint64(stake(i)),
			Registered:    true,
		}
		refs[i] = models.NewStakeCredentialRef(tag, deltaCredKey(i))
	}
	return rows, refs
}

func seekTestStore(t *testing.T, count int) (*Store, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	store := newMigratedSQLiteStoreWithRegistry(t, reg)
	_, err := store.BeginRewardStakeCapture(1, 0, nil)
	require.NoError(t, err)
	rows, _ := seekTestInputs(1, count, func(i int) uint64 { return uint64(1000 + i) })
	require.NoError(t, store.SaveRewardStakeInputSet(1, rows, nil))
	require.NoError(t, store.FinalizeRewardStakeCapture(1, true, nil, nil))
	base, err := store.BeginRewardStakeCapture(2, 0, nil)
	require.NoError(t, err)
	require.NotNil(t, base, "epoch 1 is a usable base")
	return store, reg
}

func TestSaveRewardStakeInputDeltaAllCredentialsReadsOpenSpansOnce(
	t *testing.T,
) {
	t.Parallel()
	count := seekTestCredentials

	few, fewReg := seekTestStore(t, count)
	rows, refs := seekTestInputs(2, count, func(i int) uint64 { return uint64(1000 + i) })
	before := counterValue(t, fewReg, "select")
	require.NoError(t, few.SaveRewardStakeInputDelta(2, 200, 201, rows[:1], refs[:1], nil, nil))
	fewSelects := counterValue(t, fewReg, "select") - before

	all, allReg := seekTestStore(t, count)
	before = counterValue(t, allReg, "select")
	require.NoError(t, all.SaveRewardStakeInputDelta(2, 200, 201, rows, refs, nil, nil))
	allSelects := counterValue(t, allReg, "select") - before

	require.Equal(t, fewSelects, allSelects,
		"an all-credential capture reads the open spans with one statement")
}

func TestSaveRewardStakeInputDeltaAllCredentialsStoresChanges(t *testing.T) {
	t.Parallel()
	count := seekTestCredentials
	store, _ := seekTestStore(t, count)
	changed := func(i int) uint64 {
		if i%3 == 0 {
			return uint64(5000 + i)
		}
		return uint64(1000 + i)
	}
	rows, refs := seekTestInputs(2, count+1, changed)
	removed := 7
	rows = append(rows[:removed], rows[removed+1:]...)
	require.NoError(t, store.SaveRewardStakeInputDelta(2, 200, 201, rows, refs, nil, nil))

	got, err := store.GetRewardStakeInputs(2, nil)
	require.NoError(t, err)
	require.Len(t, got, count)
	byKey := map[string]*models.RewardStakeInput{}
	for _, row := range got {
		byKey[models.NewStakeCredentialRef(row.CredentialTag, row.StakingKey).MapKey()] = row
	}
	for i := range count + 1 {
		row := byKey[refs[i].MapKey()]
		if i == removed {
			require.Nil(t, row)
			continue
		}
		require.NotNil(t, row, i)
		require.Equal(t, types.Uint64(changed(i)), row.Stake, i)
	}
	prior, err := store.GetRewardStakeInputs(1, nil)
	require.NoError(t, err)
	require.Len(t, prior, count, "the earlier epoch is unchanged")
	priorByKey := map[string]*models.RewardStakeInput{}
	for _, row := range prior {
		priorByKey[models.NewStakeCredentialRef(row.CredentialTag, row.StakingKey).MapKey()] = row
	}
	for i := range count {
		require.Equal(t, types.Uint64(1000+uint64(i)), priorByKey[refs[i].MapKey()].Stake, i)
	}
}
