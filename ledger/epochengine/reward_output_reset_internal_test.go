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

package epochengine

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

type resetHost struct {
	Host
	ldb ledgerdb.LedgerDB
}

func (h resetHost) LedgerDB() ledgerdb.LedgerDB { return h.ldb }

func (resetHost) RewardRollbackSeq(ledgerdb.Txn) (uint64, error) {
	return 3, nil
}

// resetLedger holds one epoch's account output count and the sync state the
// cursor lives in.
type resetLedger struct {
	ledgerdb.LedgerDB
	rows        int
	credited    bool
	state       map[string]string
	batches     []int
	fullDeletes int
}

func (l *resetLedger) HasAppliedRewardCreditRound(
	uint64, ledgerdb.Txn,
) (bool, error) {
	return l.credited, nil
}

func (l *resetLedger) DeleteRewardAccountOutputBatchForEpoch(
	_ uint64, limit int, _ ledgerdb.Txn,
) (int, error) {
	n := min(limit, l.rows)
	l.rows -= n
	l.batches = append(l.batches, n)
	return n, nil
}

func (l *resetLedger) DeleteRewardOutputsForEpoch(
	uint64, ledgerdb.Txn,
) error {
	l.rows = 0
	l.fullDeletes++
	return nil
}

func (l *resetLedger) GetSyncState(key string, _ ledgerdb.Txn) (string, error) {
	return l.state[key], nil
}

func (l *resetLedger) SetSyncState(key, value string, _ ledgerdb.Txn) error {
	l.state[key] = value
	return nil
}

func newResetFixture(rows int) (*Engine, *resetLedger, *StakeRewardPrecomputeRound) {
	l := &resetLedger{rows: rows, state: map[string]string{}}
	e := New(Config{}, resetHost{ldb: l})
	round := &StakeRewardPrecomputeRound{
		Epochs:           StakeRewardEpochs{Snapshot: 9},
		InputFingerprint: "fp",
	}
	return e, l, round
}

func TestRewardOutputResetCommitsInBoundedBatchesAndResumes(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(2*rewardOutputResetRows + 7)

	// Each call is one transaction under a one-chunk budget.
	cleared, err := e.resetRewardOutputsChunked(l, nil, round, nil, 1)
	require.NoError(t, err)
	require.False(t, cleared)
	require.Equal(t, []int{rewardOutputResetRows}, l.batches)
	require.Zero(t, l.fullDeletes, "the epoch must not be wiped in one call")

	cursor, err := LoadRewardPrecomputeCursor(l, nil, 9)
	require.NoError(t, err)
	require.NotNil(t, cursor, "progress is saved for the next transaction")
	require.True(t, cursor.Resetting)

	// A later run adopts the saved cursor and continues the clearing.
	resumed, start, err := e.ResumableRewardPrecomputeCursor(l, nil, round)
	require.NoError(t, err)
	require.Equal(t, cursor, resumed)
	require.Zero(t, start)

	cleared, err = e.resetRewardOutputsChunked(l, nil, round, resumed, 1)
	require.NoError(t, err)
	require.False(t, cleared)
	cleared, err = e.resetRewardOutputsChunked(l, nil, round, resumed, 1)
	require.NoError(t, err)
	require.True(t, cleared)
	require.Equal(t, 1, l.fullDeletes)
	require.Zero(t, l.rows)
	require.Equal(t, []int{
		rewardOutputResetRows, rewardOutputResetRows, 7,
	}, l.batches)
}

func TestRewardOutputResetWithoutBudgetClearsInOneCall(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(3*rewardOutputResetRows + 1)
	cleared, err := e.resetRewardOutputsChunked(l, nil, round, nil, 0)
	require.NoError(t, err)
	require.True(t, cleared)
	require.Zero(t, l.rows)
	require.Equal(t, []int{
		rewardOutputResetRows, rewardOutputResetRows, rewardOutputResetRows, 1,
	}, l.batches, "the unbudgeted clearing still deletes in bounded batches")
}

func TestRewardOutputResetResumeAdoptsTheCursorSlot(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(rewardOutputResetRows + 1)
	round.CapturedSlot = 111
	cleared, err := e.resetRewardOutputsChunked(l, nil, round, nil, 1)
	require.NoError(t, err)
	require.False(t, cleared)

	// A later run, as at the boundary or after a restart, resolves the same
	// round at another slot.
	later := *round
	later.CapturedSlot = 222
	cursor, _, err := e.ResumableRewardPrecomputeCursor(l, nil, &later)
	require.NoError(t, err)
	require.NotNil(t, cursor)
	require.True(t, cursor.Resetting)
	require.Equal(t, uint64(111), later.CapturedSlot)
}

// A writer that predates the resetting phase must not resume its cursor as a
// round with no completed pool, which would skip the epoch's clearing, so the
// cursor's version is one such a writer reads as absent.
func TestRewardOutputResetCursorIsUnknownToEarlierWriters(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(rewardOutputResetRows + 1)
	cleared, err := e.resetRewardOutputsChunked(l, nil, round, nil, 1)
	require.NoError(t, err)
	require.False(t, cleared)
	cursor, err := LoadRewardPrecomputeCursor(l, nil, round.Epochs.Snapshot)
	require.NoError(t, err)
	require.NotNil(t, cursor)
	require.True(t, cursor.Resetting)
	require.Greater(t, cursor.FormatVersion, 2,
		"version 2 is the last one that has no resetting phase")
}

func TestRewardOutputResetRefusesACreditedRound(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(10)
	l.credited = true
	_, err := e.resetRewardOutputsChunked(l, nil, round, nil, 1)
	require.Error(t, err)
	require.Equal(t, 10, l.rows, "a credited round's outputs are balances")
}

func TestRewardOutputResetCursorIsDroppedWhenInputsChange(t *testing.T) {
	t.Parallel()
	e, l, round := newResetFixture(2 * rewardOutputResetRows)
	_, err := e.resetRewardOutputsChunked(l, nil, round, nil, 1)
	require.NoError(t, err)
	round.InputFingerprint = "other"
	cursor, _, err := e.ResumableRewardPrecomputeCursor(l, nil, round)
	require.NoError(t, err)
	require.Nil(t, cursor, "a different round clears the epoch from the start")
}

// cappedBatchLedger caps the rows a real LedgerDB deletes per batch and
// reports a capped batch as full, so a few rows stand in for the production
// batch size.
type cappedBatchLedger struct {
	ledgerdb.LedgerDB
	cap     int
	batches []int
}

func (l *cappedBatchLedger) DeleteRewardAccountOutputBatchForEpoch(
	epoch uint64,
	limit int,
	txn ledgerdb.Txn,
) (int, error) {
	n, err := l.LedgerDB.DeleteRewardAccountOutputBatchForEpoch(
		epoch, min(limit, l.cap), txn,
	)
	l.batches = append(l.batches, n)
	if err == nil && n == l.cap {
		return limit, nil
	}
	return n, err
}

// The clearing runs against a real IndexerDB, one committed transaction per
// batch, and resumes from the saved cursor until nothing of the epoch is left.
func TestRewardOutputResetClearsARealIndexerDBAcrossTransactions(t *testing.T) {
	t.Parallel()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	db, err := dbtest.NewIndexerDatabase(t, consensus, dbtest.IndexerOptions{})
	require.NoError(t, err)
	ldb := &cappedBatchLedger{LedgerDB: dbadapter.New(db), cap: 3}

	const epoch, rows = uint64(9), 8
	seed := func(epoch uint64, n int) {
		var outputs []*models.RewardAccountOutput
		for i := range n {
			outputs = append(outputs, &models.RewardAccountOutput{
				StakingKey:  bytes.Repeat([]byte{byte(i + 1)}, 28),
				PoolKeyHash: bytes.Repeat([]byte{8}, 28),
				RewardType:  "member", Epoch: epoch, Amount: 10,
				Spendable: true, CapturedSlot: 100, BoundarySlot: 200,
			})
		}
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return ldb.SaveRewardAccountOutputs(outputs, txn)
			},
		))
	}
	seed(epoch, rows)
	seed(epoch+1, 2)
	count := func(epoch uint64) int {
		out, err := ldb.GetRewardAccountOutputs(epoch, nil)
		require.NoError(t, err)
		return len(out)
	}

	e := New(Config{}, resetHost{ldb: ldb})
	round := &StakeRewardPrecomputeRound{
		Epochs:           StakeRewardEpochs{Snapshot: epoch},
		InputFingerprint: "fp",
	}
	var cursor *RewardPrecomputeCursor
	for calls := 1; ; calls++ {
		require.Less(t, calls, 10, "the clearing never finished")
		var cleared bool
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				var err error
				cleared, err = e.resetRewardOutputsChunked(
					ldb, txn, round, cursor, 1,
				)
				return err
			},
		))
		if cleared {
			break
		}
		require.Equal(t, rows-3*calls, count(epoch),
			"each committed call deletes one batch")
		cursor, _, err = e.ResumableRewardPrecomputeCursor(ldb, nil, round)
		require.NoError(t, err)
		require.NotNil(t, cursor)
		require.True(t, cursor.Resetting)
	}
	require.Equal(t, []int{3, 3, 2}, ldb.batches)
	require.Zero(t, count(epoch))
	require.Equal(t, 2, count(epoch+1), "another epoch's outputs stay")
}
