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
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// racingApplySet is a live set that keeps the snapshot row and summary row
// its applies write. Its first read of either runs onFirstRead, which is
// where a commit's apply lands between a lock-free header read's listing of
// the staged batches and its read of the set.
type racingApplySet struct {
	*memSummarySet
	mu          sync.Mutex
	row         *models.PoolStakeSnapshot
	onFirstRead func()
	once        sync.Once
}

func (s *racingApplySet) firstRead() {
	s.once.Do(s.onFirstRead)
}

func (s *racingApplySet) PoolStakeSnapshot(
	uint64,
	string,
	[]byte,
) (*models.PoolStakeSnapshot, error) {
	s.firstRead()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.row, nil
}

func (s *racingApplySet) EpochSummary(
	epoch uint64,
) (*models.EpochSummary, error) {
	s.firstRead()
	s.mu.Lock()
	defer s.mu.Unlock()
	sm, ok := s.summaries[epoch]
	if !ok {
		return nil, nil
	}
	return &sm, nil
}

func (s *racingApplySet) ApplyLedgerChanges(
	_ *ocommon.Point,
	changes LedgerChanges,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range changes.Snapshots {
		if c.Kind == SnapshotSave {
			s.row = c.Snapshot
		}
	}
	for _, sm := range changes.Summaries {
		s.summaries[sm.Epoch] = sm
	}
	return nil
}

// newRacingApplyLedger returns a ledger whose staged batch older holds the
// first write of the row and summary. During the first read of the set,
// older and then a newer commit that rewrites both are applied and dropped
// from the staged batches, as a commit's apply does.
func newRacingApplyLedger(
	t *testing.T,
	older, newer *utxoSetBatch,
) (*LedgerState, *racingApplySet) {
	t.Helper()
	set := &racingApplySet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
			summaries:   map[uint64]models.EpochSummary{},
		},
	}
	ls := overlayLedger(older)
	ls.config = LedgerStateConfig{UtxoSet: set, Logger: testLogger()}
	set.onFirstRead = func() {
		ls.applyUtxoSet(older)
		newerTxn := &overlayTxn{}
		newer.txn = newerTxn
		newer.seq = older.seq + 1
		ls.utxoSetMu.Lock()
		ls.utxoSetBatches[newerTxn] = newer
		ls.utxoSetMu.Unlock()
		ls.applyUtxoSet(newer)
	}
	return ls, set
}

func snapshotWrite(stake uint64) *utxoSetBatch {
	return &utxoSetBatch{
		snapshots: []SnapshotChange{{
			Kind: SnapshotSave,
			Snapshot: &models.PoolStakeSnapshot{
				Epoch:        7,
				SnapshotType: models.PoolStakeSnapshotTypeMark,
				PoolKeyHash:  []byte{9},
				TotalStake:   types.Uint64(stake),
			},
		}},
	}
}

func summaryWrite(total uint64) *utxoSetBatch {
	return &utxoSetBatch{
		summaries: []models.EpochSummary{{
			Epoch:            7,
			TotalActiveStake: types.Uint64(total),
			SnapshotReady:    true,
		}},
	}
}

// A commit that applies after the header read listed the staged batches
// leaves the set holding a newer row than the listed batch wrote. The read
// must not lay the listed batch over that newer row.
func TestPoolStakeSnapshotRereadsWhenACommitAppliesMidRead(t *testing.T) {
	t.Parallel()
	ls, _ := newRacingApplyLedger(t, snapshotWrite(1), snapshotWrite(2))
	var db ledgerdb.LedgerDB = stagingLedgerDB{ls: ls}
	row, err := db.GetPoolStakeSnapshot(
		7, models.PoolStakeSnapshotTypeMark, []byte{9}, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, types.Uint64(2), row.TotalStake,
		"the read replayed an older listed batch over a newer applied row")
}

// The ready summary that answers the total active stake is read the same way.
func TestTotalActiveStakeRereadsWhenACommitAppliesMidRead(t *testing.T) {
	t.Parallel()
	ls, _ := newRacingApplyLedger(t, summaryWrite(100), summaryWrite(200))
	var db ledgerdb.LedgerDB = stagingLedgerDB{ls: ls}
	total, err := db.GetTotalActiveStake(
		7, models.PoolStakeSnapshotTypeMark, nil,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(200), total,
		"the read replayed an older listed batch over a newer applied row")
}
