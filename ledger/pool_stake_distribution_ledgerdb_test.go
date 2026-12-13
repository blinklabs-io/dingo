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
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A bounded pool stake distribution is read from the LedgerDB set, the only
// store of the snapshot rows it reports.
func TestPoolStakeDistributionBoundedReadsLedgerDB(t *testing.T) {
	t.Parallel()

	db := newTestDB(t)
	OpenLiveSetForTest(t, db)
	const snapshotEpoch = 0
	poolA := seedPoolDistr2Fixture(
		t, db, repeatedBytes(28, 0x11), repeatedBytes(32, 0xAA),
		3_000_000, snapshotEpoch,
	)
	poolB := seedPoolDistr2Fixture(
		t, db, repeatedBytes(28, 0x22), repeatedBytes(32, 0xBB),
		1_000_000, snapshotEpoch,
	)
	ls := newPoolDistr2Ledger(t, db)

	require.Nil(t, db.Metadata(), "the snapshot rows have no SQL home")

	dist, err := ls.PoolStakeDistributionBounded(
		t.Context(), nil, QueryPoint{}, nil, 2,
	)
	require.NoError(t, err)
	stakes := map[string]uint64{}
	for _, p := range dist.Pools {
		stakes[string(p.PoolKeyHash[:])] = p.Stake
	}
	require.Equal(t, map[string]uint64{
		string(poolA[:]): 3_000_000,
		string(poolB[:]): 1_000_000,
	}, stakes)

	_, err = ls.PoolStakeDistributionBounded(
		t.Context(), nil, QueryPoint{}, nil, 1,
	)
	require.ErrorIs(t, err, ErrPoolStakeDistributionLimitExceeded)
}

// countingSnapshotSet is a live set holding one mark snapshot. It records the
// most rows a single read took from it.
type countingSnapshotSet struct {
	*memSummarySet
	rows    []*models.PoolStakeSnapshot
	maxRead int
}

func (s *countingSnapshotSet) PoolStakeSnapshots(
	epoch uint64,
	typ string,
	limit int,
) ([]*models.PoolStakeSnapshot, error) {
	var rows []*models.PoolStakeSnapshot
	for _, r := range s.rows {
		if r.Epoch == epoch && r.SnapshotType == typ {
			rows = append(rows, r)
		}
	}
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	s.maxRead = max(s.maxRead, len(rows))
	return rows, nil
}

func (s *countingSnapshotSet) PoolStakeSnapshot(
	epoch uint64,
	typ string,
	poolKeyHash []byte,
) (*models.PoolStakeSnapshot, error) {
	for _, r := range s.rows {
		if r.Epoch == epoch && r.SnapshotType == typ &&
			bytes.Equal(r.PoolKeyHash, poolKeyHash) {
			s.maxRead = max(s.maxRead, 1)
			return r, nil
		}
	}
	return nil, nil
}

// One pool's snapshot row is read from LedgerDB alone, whatever the size of
// the snapshot: header verification asks for it on every delivered header.
func TestPoolStakeSnapshotReadsOneRow(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.metrics.init(prometheus.NewRegistry())
	set := &countingSnapshotSet{memSummarySet: &memSummarySet{
		memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
	}}
	for _, key := range []byte{0x11, 0x22, 0x33, 0x44, 0x55} {
		set.rows = append(set.rows, &models.PoolStakeSnapshot{
			Epoch:        1,
			SnapshotType: snapshotTypeMark,
			PoolKeyHash:  repeatedBytes(28, key),
			TotalStake:   dbtypes.Uint64(uint64(key)),
		})
	}
	ls.config.UtxoSet = set

	row, err := ls.ledgerDB().GetPoolStakeSnapshot(
		1, snapshotTypeMark, repeatedBytes(28, 0x33), nil,
	)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, dbtypes.Uint64(0x33), row.TotalStake)
	require.Equal(t, 1, set.maxRead)

	row, err = ls.ledgerDB().GetPoolStakeSnapshot(
		1, snapshotTypeMark, repeatedBytes(28, 0x66), nil,
	)
	require.NoError(t, err)
	require.Nil(t, row)
	require.Equal(t, 1, set.maxRead)
}

// A mark total that a ready epoch summary answers reads no snapshot rows.
func TestTotalActiveStakeFromReadySummaryReadsNoRows(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.metrics.init(prometheus.NewRegistry())
	set := &countingSnapshotSet{memSummarySet: &memSummarySet{
		memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
		summaries: map[uint64]models.EpochSummary{
			1: {
				Epoch:            1,
				TotalActiveStake: dbtypes.Uint64(500),
				SnapshotReady:    true,
			},
			2: {Epoch: 2, TotalActiveStake: dbtypes.Uint64(900)},
		},
	}}
	for i, epoch := range []uint64{1, 2, 2} {
		set.rows = append(set.rows, &models.PoolStakeSnapshot{
			Epoch:        epoch,
			SnapshotType: snapshotTypeMark,
			PoolKeyHash:  repeatedBytes(28, byte(i+1)),
			TotalStake:   dbtypes.Uint64(7),
		})
	}
	ls.config.UtxoSet = set

	total, err := ls.ledgerDB().GetTotalActiveStake(1, snapshotTypeMark, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(500), total)
	require.Zero(t, set.maxRead)

	// A summary that is not ready does not answer: that epoch's rows are
	// summed.
	total, err = ls.ledgerDB().GetTotalActiveStake(2, snapshotTypeMark, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(14), total)
	require.Equal(t, 2, set.maxRead)
}

// The staged changes one pool's row sees are the ones the whole view sees.
func TestStagedSnapshotOpsForOnePoolMatchTheView(t *testing.T) {
	t.Parallel()
	row := func(
		epoch uint64,
		pool byte,
		stake uint64,
	) *models.PoolStakeSnapshot {
		return &models.PoolStakeSnapshot{
			Epoch:        epoch,
			SnapshotType: snapshotTypeMark,
			PoolKeyHash:  repeatedBytes(28, pool),
			TotalStake:   dbtypes.Uint64(stake),
		}
	}
	save := func(s *models.PoolStakeSnapshot) SnapshotChange {
		return SnapshotChange{Kind: SnapshotSave, Snapshot: s}
	}
	deleteEpoch := SnapshotChange{
		Kind: SnapshotDeleteForEpoch, Epoch: 2, Type: snapshotTypeMark,
	}
	deleteBefore := SnapshotChange{Kind: SnapshotDeleteBeforeEpoch, Epoch: 3}
	rollbackTo := uint64(150)
	stored := []*models.PoolStakeSnapshot{row(2, 0x11, 1), row(2, 0x22, 2)}
	cases := map[string][]epochStateOps{
		"none":         nil,
		"save":         {{snapshots: []SnapshotChange{save(row(2, 0x11, 9))}}},
		"save other":   {{snapshots: []SnapshotChange{save(row(2, 0x33, 9))}}},
		"other epoch":  {{snapshots: []SnapshotChange{save(row(3, 0x11, 9))}}},
		"delete epoch": {{snapshots: []SnapshotChange{deleteEpoch}}},
		"delete then save": {{snapshots: []SnapshotChange{
			deleteEpoch,
			save(row(2, 0x22, 8)),
		}}},
		"delete before": {{snapshots: []SnapshotChange{deleteBefore}}},
		"rollback":      {{rollbackTo: &rollbackTo}},
		"rollback then save": {
			{rollbackTo: &rollbackTo},
			{
				epochs:    []models.Epoch{{EpochId: 2, StartSlot: 200}},
				snapshots: []SnapshotChange{save(row(2, 0x11, 5))},
			},
		},
	}
	for name, ops := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			starts := func() map[uint64]uint64 {
				return map[uint64]uint64{1: 100, 2: 200}
			}
			full := map[string]*models.PoolStakeSnapshot{}
			for _, s := range stored {
				full[string(s.PoolKeyHash)] = s
			}
			applyStagedSnapshotOps(
				full, ops, starts(), 2, snapshotTypeMark, nil,
			)
			for _, pool := range []byte{0x11, 0x22, 0x33} {
				key := repeatedBytes(28, pool)
				one := map[string]*models.PoolStakeSnapshot{}
				for _, s := range stored {
					if bytes.Equal(s.PoolKeyHash, key) {
						one[string(key)] = s
					}
				}
				applyStagedSnapshotOps(
					one, ops, starts(), 2, snapshotTypeMark, key,
				)
				require.Equal(t, full[string(key)], one[string(key)])
				delete(one, string(key))
				require.Empty(t, one)
			}
		})
	}
}

// A bounded snapshot read takes no more rows from LedgerDB than its bound,
// whatever the size of the snapshot.
func TestBoundedSnapshotReadStopsAtItsBound(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	ls.metrics.init(prometheus.NewRegistry())
	set := &countingSnapshotSet{memSummarySet: &memSummarySet{
		memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
	}}
	for _, key := range []byte{0x11, 0x22, 0x33, 0x44, 0x55} {
		set.rows = append(set.rows, &models.PoolStakeSnapshot{
			Epoch:        1,
			SnapshotType: snapshotTypeMark,
			PoolKeyHash:  repeatedBytes(28, key),
			TotalStake:   1_000_000,
		})
	}
	ls.config.UtxoSet = set

	rows, err := ls.ledgerDB().GetPoolStakeSnapshotsByEpochBounded(
		1, snapshotTypeMark, 2, nil,
	)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, repeatedBytes(28, 0x11), rows[0].PoolKeyHash)
	require.Equal(t, repeatedBytes(28, 0x22), rows[1].PoolKeyHash)
	require.Equal(t, 2, set.maxRead)
}
