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
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// lateFamiliesForTest are the pruned families a batch may write below an
// earlier prune.
var lateFamiliesForTest = []byte{
	badgerutxo.StateJournalTag, badgerutxo.RewardRecordTag,
}

// writeAt applies a batch at tip that puts a state journal entry and a reward
// record at slot.
func writeAt(t *testing.T, s *badgerutxo.Store, tip, slot uint64, key byte) {
	t.Helper()
	p := point(tip, byte(tip))
	_, err := s.ApplyLedgerBatch(&p, badgerutxo.LedgerBatch{
		Accounts: []badgerutxo.AccountPut{
			{Slot: slot, Row: acct(key, 'p', 0, true, tip)},
		},
		RewardRecords: []badgerutxo.RewardRecord{{
			Slot: slot, Source: []byte{key}, Tag: 0,
			Key: []byte{key, 1}, Amount: tip,
		}},
	})
	require.NoError(t, err)
}

// requireLateFamilies checks the slots of the live rows of the state journal
// and the reward records, the slots that hold a late slot marker, and that
// each family still has its prune cursor.
func requireLateFamilies(
	t *testing.T,
	s *badgerutxo.Store,
	rows, marked []uint64,
) {
	t.Helper()
	for _, tag := range lateFamiliesForTest {
		slots, err := s.FamilySlotsForTest(tag)
		require.NoError(t, err, "family %q", tag)
		require.Equal(t, rows, slots, "rows of family %q", tag)
		marks, err := s.LateSlotsForTest(tag)
		require.NoError(t, err)
		require.Equal(t, marked, marks, "markers of family %q", tag)
		ok, err := s.HasKeyForTest(append([]byte("mprune"), tag))
		require.NoError(t, err)
		require.True(t, ok, "prune cursor of family %q", tag)
	}
}

// A row written below an earlier prune is the lowest live key of its family.
// Opening the store drops only the ranges below it, and keeps the row, its
// late slot marker and the family's prune cursor, so the next prune deletes
// the row. A later open then drops the ranges the cursor lies in, and a prune
// still starts from that cursor and still reaches a row written below it.
func TestOpenKeepsRowsWrittenBelowAnEarlierPrune(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	bootstrap(t, s, point(1, 0x01))
	for i, slot := range []uint64{
		10, span + 5, 2*span + 5, 3*span + 7, 4 * span, 5 * span,
	} {
		writeAt(t, s, slot, slot, byte(i+1))
	}
	require.NoError(t, s.PruneJournal(3*span))
	// Below the prune, in the second range.
	writeAt(t, s, 6*span, span+9, 7)
	requireLateFamilies(
		t, s,
		[]uint64{span + 9, 3*span + 7, 4 * span, 5 * span},
		[]uint64{span + 9},
	)
	require.NoError(t, s.Close())

	s = open(t, dir)
	requireLateFamilies(
		t, s,
		[]uint64{span + 9, 3*span + 7, 4 * span, 5 * span},
		[]uint64{span + 9},
	)
	for _, tag := range lateFamiliesForTest {
		stored, err := s.StoredSlotsForTest(tag)
		require.NoError(t, err)
		require.GreaterOrEqual(
			t, stored[0], span, "first range of family %q is dropped", tag,
		)
	}
	require.NoError(t, s.PruneJournal(4*span))
	requireLateFamilies(t, s, []uint64{4 * span, 5 * span}, nil)
	require.NoError(t, s.Close())

	// Every range below the fifth is dropped now, the cursors' own among
	// them.
	s = open(t, dir)
	defer s.Close()
	requireLateFamilies(t, s, []uint64{4 * span, 5 * span}, nil)
	for _, tag := range lateFamiliesForTest {
		stored, err := s.StoredSlotsForTest(tag)
		require.NoError(t, err)
		require.Equal(t, []uint64{4 * span, 5 * span}, stored, "family %q", tag)
		n, err := s.DeleteMarkersBeforePruneStartForTest(tag)
		require.NoError(t, err)
		require.Zero(t, n, "family %q", tag)
	}
	// A row written into a dropped range, below the cursor, is still marked
	// and still pruned.
	writeAt(t, s, 7*span, 2*span, 8)
	requireLateFamilies(
		t, s, []uint64{2 * span, 4 * span, 5 * span}, []uint64{2 * span},
	)
	require.NoError(t, s.PruneJournal(4*span+1))
	requireLateFamilies(t, s, []uint64{5 * span}, nil)
}

// A reclaim that stopped part way is finished before a prune scans from its
// cursor or reads a late slot: neither meets a placeholder key, and the
// finished reclaim keeps the cursors, the late slot markers and the rows they
// name.
func TestOpenFinishesAReclaimBeforeAPruneScans(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	bootstrap(t, s, point(1, 0x01))
	for i, slot := range []uint64{10, span + 5, 2*span + 5, 3 * span} {
		writeAt(t, s, slot, slot, byte(i+1))
	}
	require.NoError(t, s.PruneJournal(2*span))
	writeAt(t, s, 4*span, span+9, 5)
	require.NoError(t, s.BeginReclaimForTest(badgerutxo.StateJournalTag, 10))
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	pending, err := s.ReclaimPendingForTest()
	require.NoError(t, err)
	require.False(t, pending)
	requireLateFamilies(
		t, s, []uint64{span + 9, 2*span + 5, 3 * span}, []uint64{span + 9},
	)
	for _, tag := range lateFamiliesForTest {
		stored, err := s.StoredSlotsForTest(tag)
		require.NoError(t, err)
		require.NotContains(t, stored, ^uint64(0), "placeholder of family %q", tag)
	}
	require.NoError(t, s.PruneJournal(3*span))
	requireLateFamilies(t, s, []uint64{3 * span}, nil)
}
