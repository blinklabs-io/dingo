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
	"time"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// blockingApplySet is a live set whose apply of a commit stops until the test
// lets it go, as the store's does while it writes a large batch.
type blockingApplySet struct {
	*memSummarySet
	row     *models.PoolStakeSnapshot
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *blockingApplySet) ApplyLedgerChanges(
	*ocommon.Point,
	LedgerChanges,
) error {
	close(s.entered)
	<-s.release
	return nil
}

func (s *blockingApplySet) PoolStakeSnapshot(
	uint64,
	string,
	[]byte,
) (*models.PoolStakeSnapshot, error) {
	return s.row, nil
}

func (s *blockingApplySet) letGo() {
	s.once.Do(func() { close(s.release) })
}

// startBlockedApply starts the apply of a commit and returns once the set is
// inside it, which is when the ledger holds whatever it holds across a set
// apply. The returned function lets the apply finish and waits for it.
func startBlockedApply(
	t *testing.T,
	set *blockingApplySet,
	ls *LedgerState,
) func() {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ls.applyUtxoSet(&utxoSetBatch{
			tip: &ocommon.Point{Slot: 10, Hash: []byte{1}},
		})
	}()
	testutil.RequireReceive(
		t, set.entered, 30*time.Second, "the set apply never started",
	)
	return func() {
		set.letGo()
		testutil.RequireReceive(
			t, done, 30*time.Second, "the set apply never finished",
		)
	}
}

func newBlockingApplyLedger(t *testing.T) (*LedgerState, *blockingApplySet) {
	t.Helper()
	set := &blockingApplySet{
		memSummarySet: &memSummarySet{
			memNonceSet: &memNonceSet{nonces: map[string]models.BlockNonce{}},
			summaries: map[uint64]models.EpochSummary{
				7: {
					Epoch:            7,
					TotalActiveStake: types.Uint64(900),
					SnapshotReady:    true,
				},
			},
		},
		row: &models.PoolStakeSnapshot{
			Epoch:        7,
			SnapshotType: models.PoolStakeSnapshotTypeMark,
			PoolKeyHash:  []byte{9},
			TotalStake:   types.Uint64(5),
		},
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	ls := &LedgerState{
		config: LedgerStateConfig{UtxoSet: set, Logger: testLogger()},
	}
	return ls, set
}

// Header verification reads the electing pool's stake row for every header a
// peer delivers. The read answers while a commit is being applied to the
// live set, which for the ratification job's batch of reward stake inputs
// lasts minutes, instead of waiting for the apply to finish.
func TestPoolStakeSnapshotAnswersDuringSetApply(t *testing.T) {
	t.Parallel()
	ls, set := newBlockingApplyLedger(t)
	var db ledgerdb.LedgerDB = stagingLedgerDB{ls: ls}
	finish := startBlockedApply(t, set, ls)
	defer set.letGo() // runs before a failing test's return, never hangs it
	type result struct {
		row *models.PoolStakeSnapshot
		err error
	}
	got := make(chan result, 1)
	go func() {
		row, err := db.GetPoolStakeSnapshot(
			7, models.PoolStakeSnapshotTypeMark, []byte{9}, nil,
		)
		got <- result{row, err}
	}()
	res, ok := receiveOrRelease(t, got, set)
	require.True(t, ok, "the header read waited for the set apply")
	require.NoError(t, res.err)
	require.Equal(t, set.row, res.row)
	finish()
}

// The total active stake of the electing snapshot is read for every header
// as well, and a ready summary answers it without any snapshot row.
func TestTotalActiveStakeAnswersDuringSetApply(t *testing.T) {
	t.Parallel()
	ls, set := newBlockingApplyLedger(t)
	var db ledgerdb.LedgerDB = stagingLedgerDB{ls: ls}
	finish := startBlockedApply(t, set, ls)
	defer set.letGo()
	type result struct {
		total uint64
		err   error
	}
	got := make(chan result, 1)
	go func() {
		total, err := db.GetTotalActiveStake(
			7, models.PoolStakeSnapshotTypeMark, nil,
		)
		got <- result{total, err}
	}()
	res, ok := receiveOrRelease(t, got, set)
	require.True(t, ok, "the header read waited for the set apply")
	require.NoError(t, res.err)
	require.Equal(t, uint64(900), res.total)
	finish()
}

// receiveOrRelease waits for a read's result. A read that is still waiting
// when the bound passes reports false; the apply is let go either way, so the
// read goroutine ends.
func receiveOrRelease[T any](
	t *testing.T,
	ch <-chan T,
	set *blockingApplySet,
) (T, bool) {
	t.Helper()
	select {
	case v := <-ch:
		return v, true
	case <-time.After(5 * time.Second):
		set.letGo()
		var zero T
		return zero, false
	}
}
