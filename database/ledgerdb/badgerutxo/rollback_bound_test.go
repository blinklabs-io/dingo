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

package badgerutxo_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// journaledRows is n puts under the test prefix Z<epoch> that each keep a
// journal entry of their own, as a boundary's reward folds do.
func journaledRows(slot uint64, epoch byte, n int, value byte) []badgerutxo.RowPut {
	prefix := []byte{'Z', epoch}
	rows := make([]badgerutxo.RowPut, 0, n)
	for i := range n {
		rows = append(rows, badgerutxo.RowPut{
			Slot: slot,
			Key: binary.BigEndian.AppendUint32(
				bytes.Clone(prefix),
				uint32(i), //nolint:gosec // a test index
			),
			Value: []byte{value},
		})
	}
	return rows
}

// A rollback across one commit whose journaled rows exceed Badger's
// transaction limit restores them in as many transactions as it takes. A
// boundary commit journals a row per credited account, far more than one
// transaction holds, and the rollback of a block after it must still run.
func TestRollbackRestoresMoreJournaledRowsThanOneTransactionHolds(t *testing.T) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"single-goroutine rollback over 70k journaled rows at "+
			"Badger's real transaction limit; the small-budget "+
			"rollback tests keep the chunking under -race",
	)
	s := open(t, t.TempDir())
	defer s.Close()
	start := point(0, 0)
	bootstrap(t, s, start)
	tip := point(20, 0x14)
	const n = 70_000
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Rows: journaledRows(tip.Slot, 7, n, 1),
	})
	require.NoError(t, err)
	require.Equal(t, n, countRows(t, s, []byte{'Z', 7}))

	_, err = s.Rollback(start)
	require.NoError(t, err)
	requireTip(t, s, start)
	require.Zero(t, countRows(t, s, []byte{'Z', 7}))
}

// At 375 KiB per memtable Badger allows 600 entries. The rollback plan
// uses half of those, at six entries per restored row.
const (
	rollbackMemtable           = 375 << 10
	rollbackRowsPerTransaction = 50
)

func smallRollbackStore(t *testing.T, dir string) *badgerutxo.Store {
	t.Helper()
	return storeWithMemtable(t, dir, rollbackMemtable)
}

func seedRollback(t *testing.T, s *badgerutxo.Store) (mid, tip ocommon.Point) {
	t.Helper()
	bootstrap(t, s, point(0, 0))
	mid, tip = point(10, 0x0a), point(20, 0x14)
	_, err := s.ApplyLedgerBatch(&mid, badgerutxo.LedgerBatch{
		Rows: journaledRows(mid.Slot, 7, 120, 9),
	})
	require.NoError(t, err)
	_, err = s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Changes: []badgerutxo.Change{{Point: tip, Added: []badgerutxo.Output{out(0x14, 0)}}},
		Rows: slices.Concat(
			journaledRows(tip.Slot, 7, 300, 1),
			bulkRows(tip.Slot, 8, 200, 1),
		),
	})
	require.NoError(t, err)
	return mid, tip
}

func requireRolledBackToMid(t *testing.T, s *badgerutxo.Store, mid ocommon.Point) {
	t.Helper()
	requireTip(t, s, mid)
	requireLive(t, s, false, ref(0x14, 0))
	require.Equal(t, 120, countRows(t, s, []byte{'Z', 7}))
	require.Zero(t, countRows(t, s, []byte{'Z', 8}))
	for i := range 120 {
		v, ok, err := s.Row(binary.BigEndian.AppendUint32([]byte{'Z', 7}, uint32(i))) //nolint:gosec // a test index
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte{9}, v)
	}
	_, ok, err := s.PendingRollbackForTest()
	require.NoError(t, err)
	require.False(t, ok, "the rollback's last transaction clears the mark")
}

// A rollback that stops between its transactions leaves the pending mark and
// a tip ahead of the target; the next start finishes it, whichever
// transaction it stopped after, including right after the rows under the
// undone range tombstones were dropped.
func TestRollbackStoppedBetweenChunksResumesFromTheMark(t *testing.T) {
	t.Parallel()
	for _, stopAt := range []int{0, 1, 3, 7, 8} {
		t.Run(fmt.Sprintf("after-%d-steps", stopAt), func(t *testing.T) {
			dir := t.TempDir()
			var interrupt func()
			s := storeWithMemtable(t, dir, rollbackMemtable, badgerutxo.WithAggregator(
				func([]byte) ([]byte, uint64, bool) {
					if interrupt != nil {
						fail := interrupt
						interrupt = nil
						fail()
					}
					return nil, 0, false
				},
			))
			t.Cleanup(func() { _ = s.Close() })
			mid, tip := seedRollback(t, s)
			before, err := s.RollbackSeq()
			require.NoError(t, err)
			var restore func(*badgerutxo.Store) error
			switch stopAt {
			case 7:
				// All rows have been restored. A competing write to the
				// output now makes Badger abort the block undo's commit.
				interrupt = func() { require.NoError(t, s.RewriteOutputForTest(out(0x14, 0))) }
			case 8:
				// The block undo is in progress. Break the next
				// transaction's retained record read without touching
				// any key the block undo has read.
				interrupt = func() {
					var err error
					restore, err = s.EmptyJournalRecordForTest(mid)
					require.NoError(t, err)
				}
			default:
				// Leave the newest entry, a range tombstone, readable
				// so its prefix is cleared before the first drain attempt.
				restore, err = s.EmptyStateJournalValueForTest(
					mid.Slot, max(1, stopAt*rollbackRowsPerTransaction),
				)
				require.NoError(t, err)
			}
			_, err = s.Rollback(mid)
			switch stopAt {
			case 7:
				require.ErrorIs(t, err, badger.ErrConflict)
			case 8:
				require.ErrorContains(t, err, "truncated journal record")
			default:
				require.ErrorContains(t, err, "malformed state journal entry")
			}
			require.NoError(t, s.Close())

			s = open(t, dir)
			target, pending, err := s.PendingRollbackForTest()
			require.NoError(t, err)
			require.True(t, pending)
			require.Equal(t, mid, target)
			after, err := s.RollbackSeq()
			require.NoError(t, err)
			require.Equal(t, before+uint64(stopAt), after)
			require.Zero(t, countRows(t, s, []byte{'Z', 8}),
				"the prefix delete must already be durable")
			if stopAt < 8 {
				// Only the transaction that undoes the batch moves the tip.
				requireTip(t, s, tip)
				requireLive(t, s, true, ref(0x14, 0))
			} else {
				requireTip(t, s, mid)
				requireLive(t, s, false, ref(0x14, 0))
			}
			if restore != nil {
				require.NoError(t, restore(s))
			}

			resumed, err := s.ResumeRollback()
			require.NoError(t, err)
			require.True(t, resumed)
			requireRolledBackToMid(t, s, mid)
			resumed, err = s.ResumeRollback()
			require.NoError(t, err)
			require.False(t, resumed)
			require.NoError(t, s.Close())
		})
	}
}

// A store with a rollback pending takes no batch until it is finished.
func TestApplyRefusedWhileARollbackIsPending(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := smallRollbackStore(t, dir)
	t.Cleanup(func() { _ = s.Close() })
	mid, tip := seedRollback(t, s)
	_, err := s.EmptyStateJournalValueForTest(mid.Slot, 1)
	require.NoError(t, err)
	_, err = s.Rollback(mid)
	require.ErrorContains(t, err, "malformed state journal entry")
	require.NoError(t, s.Close())
	s = open(t, dir)

	next := point(30, 0x1e)
	_, err = s.ApplyLedgerBatch(&next, badgerutxo.LedgerBatch{})
	require.ErrorIs(t, err, badgerutxo.ErrRollbackPending)
	requireTip(t, s, tip)
}

// A small rollback commits the block undo and finalization without an
// additional transaction for a pending mark.
func TestSmallRollbackLeavesNoMark(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	defer s.Close()
	bootstrap(t, s, point(0, 0))
	tip := point(10, 0x0a)
	_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Rows: journaledRows(tip.Slot, 7, 5, 1),
	})
	require.NoError(t, err)
	before := s.DurableVersionForTest()
	_, err = s.Rollback(point(0, 0))
	require.NoError(t, err)
	require.Equal(t, before+2, s.DurableVersionForTest())
	_, pending, err := s.PendingRollbackForTest()
	require.NoError(t, err)
	require.False(t, pending)
}

// A batch that carries a rollback across more state journal entries than one
// transaction holds undoes them in bounded transactions first.
func TestBatchRollbackUndoesMoreJournaledRowsThanOneTransactionHolds(t *testing.T) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"single-goroutine batch rollback over 70k journaled rows "+
			"at Badger's real transaction limit; the small-budget "+
			"rollback tests keep the chunking under -race",
	)
	s := open(t, t.TempDir())
	defer s.Close()
	bootstrap(t, s, point(0, 0))
	mid, tip := point(10, 0x0a), point(20, 0x14)
	_, err := s.ApplyLedgerBatch(&mid, badgerutxo.LedgerBatch{
		Rows: journaledRows(mid.Slot, 7, 1_000, 9),
	})
	require.NoError(t, err)
	_, err = s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
		Rows: journaledRows(tip.Slot, 7, 70_000, 1),
	})
	require.NoError(t, err)

	to := mid.Slot
	next := point(15, 0x0f)
	_, err = s.ApplyLedgerBatch(&next, badgerutxo.LedgerBatch{
		DeleteNoncesAfter: &to,
		Rows:              journaledRows(15, 8, 3, 5),
	})
	require.NoError(t, err)
	requireTip(t, s, next)
	require.Equal(t, 1_000, countRows(t, s, []byte{'Z', 7}))
	v, ok, err := s.Row(binary.BigEndian.AppendUint32([]byte{'Z', 7}, 5))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte{9}, v)
	require.Equal(t, 3, countRows(t, s, []byte{'Z', 8}))
	_, failed, err := s.Failed()
	require.NoError(t, err)
	require.False(t, failed, "the batch clears the mark it set for its rollback")
}

// A batch rollback that stops between its transactions leaves a failure mark
// the next start rewinds from, to the point the rollback was going to.
func TestBatchRollbackStoppedBetweenChunksLeavesAMarkThatRewindsToTheTarget(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := smallRollbackStore(t, dir)
	mid, tip := seedRollback(t, s)
	beforeSeq, err := s.RollbackSeq()
	require.NoError(t, err)
	restore, err := s.EmptyStateJournalValueForTest(mid.Slot, 2*rollbackRowsPerTransaction)
	require.NoError(t, err)
	to := mid.Slot
	next := point(15, 0x0f)
	_, err = s.ApplyLedgerBatch(&next, badgerutxo.LedgerBatch{
		DeleteNoncesAfter: &to,
		Rows:              journaledRows(15, 9, 3, 5),
	})
	require.ErrorContains(t, err, "malformed state journal entry")
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	requireTip(t, s, tip)
	seq, err := s.RollbackSeq()
	require.NoError(t, err)
	require.Equal(t, beforeSeq+2, seq)
	require.Zero(t, countRows(t, s, []byte{'Z', 8}))
	require.Zero(t, countRows(t, s, []byte{'Z', 9}))
	slot, failed, err := s.Failed()
	require.NoError(t, err)
	require.True(t, failed)
	require.Equal(t, mid.Slot+1, slot)
	before, found, err := s.PointBefore(slot)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, mid.Slot, before.Slot)
	require.NoError(t, restore(s))
	_, err = s.Rollback(before)
	require.NoError(t, err)
	requireRolledBackToMid(t, s, mid)
}

// RollbackReaches answers, without changing the store, whether Rollback would
// refuse a point as older than the journal. A point the lineage never held is
// refused by Rollback for another reason, and is not reported as too old.
func TestRollbackReachesAgreesWithRollbackOnJournalDepth(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	defer s.Close()
	start := point(0, 0)
	bootstrap(t, s, start)
	mid, tip := point(10, 0x0a), point(20, 0x14)
	for _, p := range []ocommon.Point{mid, tip} {
		_, err := s.ApplyLedgerBatch(&p, badgerutxo.LedgerBatch{
			Rows: journaledRows(p.Slot, 7, 3, 1),
		})
		require.NoError(t, err)
	}
	reaches := func(p ocommon.Point) bool {
		ok, err := s.RollbackReaches(p)
		require.NoError(t, err)
		return ok
	}
	require.True(t, reaches(start))
	require.True(t, reaches(mid))
	require.True(t, reaches(tip))

	// The journal now starts at the commit that moved the tip off mid.
	require.NoError(t, s.PruneJournal(mid.Slot+1))
	require.True(t, reaches(tip))
	require.True(t, reaches(mid))
	require.False(t, reaches(start))
	require.True(t, reaches(point(15, 0x0f)),
		"a point the lineage never held is not one the journal is too short for")
	requireTip(t, s, tip)

	_, err := s.Rollback(start)
	require.ErrorIs(t, err, badgerutxo.ErrRollbackBeyondJournal)
	_, err = s.Rollback(mid)
	require.NoError(t, err)
	requireTip(t, s, mid)
}
