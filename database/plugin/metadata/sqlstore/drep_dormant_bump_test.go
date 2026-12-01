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
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func currentDrepExpiry(t *testing.T, store *Store, idx int) uint64 {
	t.Helper()
	drep, err := store.GetDrepByCredential(
		0, credentialKeyForIndex(idx), true, nil,
	)
	require.NoError(t, err)
	return drep.ExpiryEpoch
}

// TestDormantDRepBumpEffectiveExpiryAcrossSlotsAndRollback pins the expiry
// each DRep has after every rollback point across dormant epochs, an activity reset and a
// rollback. Never-expiring (0) and inactive DReps must not move.
func TestDormantDRepBumpEffectiveExpiryAcrossSlotsAndRollback(t *testing.T) {
	t.Parallel()

	testDormantDRepBumpExpiry(t, newMigratedSQLiteStore(t))
}

func testDormantDRepBumpExpiry(t *testing.T, store *Store) {
	t.Helper()
	for _, d := range []struct {
		idx      int
		expiry   uint64
		activity uint64
		active   bool
	}{
		{1, 20, 4, true},
		{2, 0, 0, true},
		{3, 50, 9, true},
		{4, 7, 1, false},
	} {
		require.NoError(t, store.CreateDrep(nil, &models.Drep{
			Credential:        credentialKeyForIndex(d.idx),
			AddedSlot:         10,
			ExpiryEpoch:       d.expiry,
			LastActivityEpoch: d.activity,
			Active:            d.active,
		}))
	}
	for _, slot := range []uint64{100, 200, 300} {
		_, err := store.BumpDormantDRepExpiries(slot, nil)
		require.NoError(t, err)
	}
	require.NoError(t, store.UpdateDRepActivity(
		0, credentialKeyForIndex(1), 12, 5, 350, nil,
	))

	require.Equal(t, uint64(17), currentDrepExpiry(t, store, 1))
	require.Equal(t, uint64(0), currentDrepExpiry(t, store, 2))
	require.Equal(t, uint64(53), currentDrepExpiry(t, store, 3))
	require.Equal(t, uint64(7), currentDrepExpiry(t, store, 4))
	dormant, err := store.GetDormantDRepEpochs(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(3), dormant)

	// Descending rollbacks read the history back at each slot.
	for _, step := range []struct {
		slot    uint64
		dormant uint64
		expiry  [4]uint64
	}{
		{349, 3, [4]uint64{23, 0, 53, 7}},
		{300, 3, [4]uint64{23, 0, 53, 7}},
		{250, 2, [4]uint64{22, 0, 52, 7}},
		{200, 2, [4]uint64{22, 0, 52, 7}},
		{150, 1, [4]uint64{21, 0, 51, 7}},
		{100, 1, [4]uint64{21, 0, 51, 7}},
		{99, 0, [4]uint64{20, 0, 50, 7}},
	} {
		require.NoError(t, store.RestoreDrepStateAtSlot(step.slot, nil))
		for i, want := range step.expiry {
			require.Equal(
				t, want, currentDrepExpiry(t, store, i+1),
				"drep %d expiry after rollback to slot %d", i+1, step.slot,
			)
		}
		dormant, err = store.GetDormantDRepEpochs(nil)
		require.NoError(t, err)
		require.Equal(
			t, step.dormant, dormant,
			"dormant epochs after rollback to slot %d", step.slot,
		)
	}
}

// TestDormantDRepBumpStatementCountIndependentOfDRepCount fails when a
// dormant epoch issues statements per DRep.
func TestDormantDRepBumpStatementCountIndependentOfDRepCount(t *testing.T) {
	t.Parallel()

	statements := func(drepCount int) float64 {
		reg := prometheus.NewRegistry()
		store := newMigratedSQLiteStoreWithRegistry(t, reg)
		for i := 1; i <= drepCount; i++ {
			require.NoError(t, store.CreateDrep(nil, &models.Drep{
				Credential:        credentialKeyForIndex(i),
				AddedSlot:         10,
				ExpiryEpoch:       uint64(20 + i),
				LastActivityEpoch: 4,
				Active:            true,
			}))
		}
		total := func() float64 {
			sum := 0.0
			for _, op := range []string{
				"insert", "update", "delete", "select", "other",
			} {
				sum += counterValue(t, reg, op)
			}
			return sum
		}
		before := total()
		updated, err := store.BumpDormantDRepExpiries(100, nil)
		require.NoError(t, err)
		require.Equal(t, drepCount, updated)
		return total() - before
	}
	small := statements(2)
	large := statements(40)
	require.Equal(
		t, small, large,
		fmt.Sprintf(
			"statements per dormant epoch grew with DRep count: 2 DReps=%v 40 DReps=%v",
			small, large,
		),
	)
}

func BenchmarkDormantDRepBump(b *testing.B) {
	for _, count := range []int{100, 1000, 10000} {
		b.Run(fmt.Sprintf("dreps=%d", count), func(b *testing.B) {
			store := newMigratedSQLiteStore(b)
			require.NoError(b, store.withWriteTransaction(
				nil,
				func(db queryer, ctx context.Context) error {
					for i := 1; i <= count; i++ {
						if err := store.CreateDrep(nil, &models.Drep{
							Credential:        credentialKeyForIndex(i),
							AddedSlot:         10,
							ExpiryEpoch:       uint64(1000 + i),
							LastActivityEpoch: 4,
							Active:            true,
						}); err != nil {
							return err
						}
					}
					return nil
				},
			))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := store.BumpDormantDRepExpiries(uint64(100+i), nil)
				require.NoError(b, err)
			}
		})
	}
}
