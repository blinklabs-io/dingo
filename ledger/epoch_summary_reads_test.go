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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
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

// latestEpochSet answers the newest epoch row and fails a listing of every
// row.
type latestEpochSet struct {
	*memSummarySet
	t      *testing.T
	latest *models.Epoch
}

func (s *latestEpochSet) Epochs() ([]models.Epoch, error) {
	s.t.Error("the newest epoch was read by listing every epoch")
	return nil, nil
}

func (s *latestEpochSet) LatestEpoch() (*models.Epoch, error) {
	return s.latest, nil
}

// The newest epoch is read from the set's newest row, not by listing every
// epoch row.
func TestGetLatestEpochReadsOnlyTheNewestRow(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	set := &latestEpochSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		t:      t,
		latest: &models.Epoch{EpochId: 7, StartSlot: 700},
	}
	ls.config.UtxoSet = set
	ldb := stagingLedgerDB{ls: ls}

	got, err := ldb.GetLatestEpoch(nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(7), got.EpochId)

	set.latest = nil
	got, err = ldb.GetLatestEpoch(nil)
	require.NoError(t, err)
	require.Nil(t, got, "a set with no epoch rows has no newest epoch")
}

// An epoch row staged in the transaction replaces the set's row with the same
// epoch, as a mid-epoch era switch rewrites the current epoch.
func TestGetLatestEpochPrefersAStagedRewrite(t *testing.T) {
	t.Parallel()
	ls, db := newDiskTestLedger(t)
	set := &latestEpochSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		t:      t,
		latest: &models.Epoch{EpochId: 7, StartSlot: 700, EraId: 5},
	}
	ls.config.UtxoSet = set
	ldb := stagingLedgerDB{ls: ls}
	txn := db.Transaction(t.Context(), true)
	defer txn.Release()
	require.NoError(t, ldb.SetEpoch(
		700, 7, nil, nil, nil, nil, 6, 1000, 86400, txn,
	))
	got, err := ldb.GetLatestEpoch(txn)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(7), got.EpochId)
	require.Equal(t, uint(6), got.EraId, "the staged rewrite wins")
}

// The newest epoch is looked up by its number and by its slots from the set's
// newest row, not by listing every epoch row. Every query at the tip does both.
func TestEpochLookupReadsOnlyTheNewestRow(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.config.UtxoSet = &latestEpochSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		t:      t,
		latest: &models.Epoch{EpochId: 7, StartSlot: 700, LengthInSlots: 100},
	}
	ldb := stagingLedgerDB{ls: ls}

	got, err := ldb.GetEpoch(7, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(7), got.EpochId)
	for _, slot := range []uint64{700, 799} {
		got, err := ldb.GetEpochBySlot(slot, nil)
		require.NoError(t, err)
		require.NotNil(t, got, "slot %d", slot)
		require.Equal(t, uint64(7), got.EpochId, "slot %d", slot)
	}
}

// listedEpochSet also lists every epoch row.
type listedEpochSet struct {
	*latestEpochSet
	epochs []models.Epoch
}

func (s *listedEpochSet) Epochs() ([]models.Epoch, error) {
	return s.epochs, nil
}

// An older epoch is looked up in all rows, and a number or a slot that no row
// has gives no epoch.
func TestEpochLookupOutsideTheNewestEpoch(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	epochs := []models.Epoch{
		{EpochId: 6, StartSlot: 600, LengthInSlots: 100},
		{EpochId: 7, StartSlot: 700, LengthInSlots: 100},
	}
	newest := &latestEpochSet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		},
		t:      t,
		latest: &epochs[1],
	}
	ls.config.UtxoSet = &listedEpochSet{latestEpochSet: newest, epochs: epochs}
	ldb := stagingLedgerDB{ls: ls}

	got, err := ldb.GetEpoch(6, nil)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, uint64(600), got.StartSlot)
	for _, slot := range []uint64{600, 699} {
		got, err := ldb.GetEpochBySlot(slot, nil)
		require.NoError(t, err)
		require.NotNil(t, got, "slot %d", slot)
		require.Equal(t, uint64(6), got.EpochId, "slot %d", slot)
	}
	for _, epoch := range []uint64{5, 8} {
		got, err := ldb.GetEpoch(epoch, nil)
		require.NoError(t, err)
		require.Nil(t, got, "epoch %d", epoch)
	}
	for _, slot := range []uint64{599, 800} {
		got, err := ldb.GetEpochBySlot(slot, nil)
		require.NoError(t, err)
		require.Nil(t, got, "slot %d", slot)
	}
}
