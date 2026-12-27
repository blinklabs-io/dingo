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
	"math"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// memSummarySet is a live set that holds epoch summaries and no epochs or
// snapshots.
type memSummarySet struct {
	*memNonceSet
	summaries map[uint64]models.EpochSummary
}

func (*memSummarySet) EpochStateLoaded() (bool, error)     { return true, nil }
func (*memSummarySet) Epochs() ([]models.Epoch, error)     { return nil, nil }
func (*memSummarySet) EpochSummariesLoaded() (bool, error) { return true, nil }
func (*memSummarySet) EraSwitch() (*database.MidEpochEraSwitch, error) {
	return nil, nil
}

func (*memSummarySet) PoolStakeSnapshots(
	uint64,
	string,
	int,
) ([]*models.PoolStakeSnapshot, error) {
	return nil, nil
}

func (*memSummarySet) PoolStakeSnapshot(
	uint64,
	string,
	[]byte,
) (*models.PoolStakeSnapshot, error) {
	return nil, nil
}

func (*memSummarySet) PoolStakeSnapshotsCapturedIn(
	uint64,
	uint64,
) ([]*models.PoolStakeSnapshot, error) {
	return nil, nil
}

func (s *memSummarySet) EpochSummary(epoch uint64) (*models.EpochSummary, error) {
	sm, ok := s.summaries[epoch]
	if !ok {
		return nil, nil
	}
	return &sm, nil
}

// The producing-pool check behind the header path reads the total active
// stake through the ledger's LedgerDB, so a set that answers reads is the
// source rather than the metadata store.
func TestPoolAbsentFromPopulatedSnapshotReadsTheSet(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.metrics.init(prometheus.NewRegistry())
	ls.config.UtxoSet = &memSummarySet{
		memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		summaries: map[uint64]models.EpochSummary{
			1: {Epoch: 1, TotalActiveStake: types.Uint64(500), SnapshotReady: true},
		},
	}
	snap := electingSnapshot{epoch: 1, kind: models.PoolStakeSnapshotTypeMark}
	require.True(t, ls.poolAbsentFromPopulatedSnapshot(snap),
		"the set's ready summary shows a populated snapshot")

}

// downEpochSet answers epoch rows from one epoch downwards, counts the rows it
// handed out, and fails a listing of every row.
type downEpochSet struct {
	*memSummarySet
	t *testing.T
	// epochs is in epoch order.
	epochs []models.Epoch
	reads  int
}

func newDownEpochSet(t *testing.T, epochs ...models.Epoch) *downEpochSet {
	return &downEpochSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		t:      t,
		epochs: epochs,
	}
}

func (s *downEpochSet) Epochs() ([]models.Epoch, error) {
	s.t.Error("an epoch was looked up by listing every epoch")
	return nil, nil
}

func (s *downEpochSet) EpochsDownFrom(
	epoch uint64,
	fn func(*models.Epoch) bool,
) error {
	for _, e := range slices.Backward(s.epochs) {
		if e.EpochId > epoch {
			continue
		}
		s.reads++
		if !fn(&e) {
			return nil
		}
	}
	return nil
}

// Every query looks up an epoch or two near the tip, and a chain holds hundreds
// of epoch rows. A lookup reads the rows from the newest one it can use and
// stops at its answer, or where no older row can hold one.
func TestEpochLookupStopsAtItsRow(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	// No row for the empty epoch 7.
	set := newDownEpochSet(t,
		models.Epoch{EpochId: 5, StartSlot: 500, LengthInSlots: 100},
		models.Epoch{EpochId: 6, StartSlot: 600, LengthInSlots: 100},
		models.Epoch{EpochId: 8, StartSlot: 800, LengthInSlots: 100},
	)
	ls.config.UtxoSet = set
	ldb := stagingLedgerDB{ls: ls}
	const none = math.MaxUint64
	for _, tc := range []struct {
		name  string
		get   func(uint64, ledgerdb.Txn) (*models.Epoch, error)
		at    uint64
		want  uint64
		reads int
	}{
		{"newest epoch", ldb.GetEpoch, 8, 8, 1},
		{"older epoch", ldb.GetEpoch, 6, 6, 1},
		{"epoch without a row", ldb.GetEpoch, 7, none, 1},
		{"future epoch", ldb.GetEpoch, 9, none, 1},
		{"epoch before the first", ldb.GetEpoch, 4, none, 0},
		{"first slot of the newest epoch", ldb.GetEpochBySlot, 800, 8, 1},
		{"last slot of the newest epoch", ldb.GetEpochBySlot, 899, 8, 1},
		{"last slot of an older epoch", ldb.GetEpochBySlot, 699, 6, 2},
		{"first slot of the oldest epoch", ldb.GetEpochBySlot, 500, 5, 3},
		{"slot of the empty epoch", ldb.GetEpochBySlot, 750, none, 2},
		{"future slot", ldb.GetEpochBySlot, 900, none, 1},
		{"slot before the first epoch", ldb.GetEpochBySlot, 499, none, 3},
	} {
		set.reads = 0
		got, err := tc.get(tc.at, nil)
		require.NoError(t, err, tc.name)
		if tc.want == none {
			require.Nil(t, got, tc.name)
		} else {
			require.NotNil(t, got, tc.name)
			require.Equal(t, tc.want, got.EpochId, tc.name)
		}
		require.Equal(t, tc.reads, set.reads, "%s: rows read", tc.name)
	}

	set.reads = 0
	got, err := ldb.GetLatestEpoch(nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(8), got.EpochId)
	require.Equal(t, 1, set.reads)

	set.epochs = nil
	got, err = ldb.GetLatestEpoch(nil)
	require.NoError(t, err)
	require.Nil(t, got, "a set with no epoch rows has no newest epoch")
}

// An epoch row staged in the transaction replaces the set's row with the same
// epoch, as a mid-epoch era switch rewrites the current epoch, and one that
// opens an epoch is newer than every row of the set.
func TestEpochLookupSeesStagedRows(t *testing.T) {
	t.Parallel()
	ls, db := newDiskTestLedger(t)
	ls.config.UtxoSet = newDownEpochSet(t,
		models.Epoch{EpochId: 6, StartSlot: 600, LengthInSlots: 100, EraId: 5},
		models.Epoch{EpochId: 7, StartSlot: 700, LengthInSlots: 100, EraId: 5},
	)
	ldb := stagingLedgerDB{ls: ls}
	txn := db.Transaction(t.Context(), true)
	defer txn.Release()
	requireEpoch := func(want uint64, era uint, got *models.Epoch, err error) {
		t.Helper()
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, want, got.EpochId)
		require.Equal(t, era, got.EraId)
	}

	require.NoError(t, ldb.SetEpoch(
		700, 7, nil, nil, nil, nil, 6, 1000, 100, txn,
	))
	got, err := ldb.GetLatestEpoch(txn)
	requireEpoch(7, 6, got, err)
	got, err = ldb.GetEpoch(7, txn)
	requireEpoch(7, 6, got, err)
	got, err = ldb.GetEpochBySlot(750, txn)
	requireEpoch(7, 6, got, err)
	got, err = ldb.GetEpochBySlot(650, txn)
	requireEpoch(6, 5, got, err)

	require.NoError(t, ldb.SetEpoch(
		800, 8, nil, nil, nil, nil, 6, 1000, 100, txn,
	))
	got, err = ldb.GetLatestEpoch(txn)
	requireEpoch(8, 6, got, err)
	got, err = ldb.GetEpochBySlot(850, txn)
	requireEpoch(8, 6, got, err)
	got, err = ldb.GetEpoch(6, txn)
	requireEpoch(6, 5, got, err)
}

// listedEpochSet also lists every epoch row.
type listedEpochSet struct{ *downEpochSet }

func (s listedEpochSet) Epochs() ([]models.Epoch, error) {
	return s.epochs, nil
}

// A rollback staged in the transaction removes the epochs that start after its
// point, which the set still holds.
func TestEpochLookupSeesStagedRollback(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.config.UtxoSet = listedEpochSet{newDownEpochSet(t,
		models.Epoch{EpochId: 6, StartSlot: 600, LengthInSlots: 100},
		models.Epoch{EpochId: 7, StartSlot: 700, LengthInSlots: 100},
	)}
	ldb := ls.LedgerDB()
	txn := ldb.Begin(t.Context(), true)
	defer func() { require.NoError(t, txn.Rollback()) }()
	ls.stageUtxoSetRollback(txn, ocommon.NewPoint(650, testHashBytes("650")))

	got, err := ldb.GetLatestEpoch(txn)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(6), got.EpochId)
	got, err = ldb.GetEpoch(7, txn)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = ldb.GetEpochBySlot(750, txn)
	require.NoError(t, err)
	require.Nil(t, got)
	got, err = ldb.GetEpochBySlot(650, txn)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(6), got.EpochId)
}
