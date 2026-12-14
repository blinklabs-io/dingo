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
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// journalRowAt writes a state journal entry at slot, and deletes it again
// when dead, as a prune does.
func journalRowAt(
	t *testing.T,
	s *badgerutxo.Store,
	slot uint64,
	dead bool,
) {
	t.Helper()
	key := badgerutxo.StateJournalKeyForTest(slot, []byte("row"))
	require.NoError(t, s.PutRawForTest(key, []byte{0}))
	if dead {
		require.NoError(t, s.DeleteRawForTest(key))
	}
}

// Opening a store drops the pruned state journal entries in the ranges below
// the lowest live one, and keeps the live entries.
func TestOpenDropsPrunedJournalRanges(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	for _, slot := range []uint64{10, span + 5, 2*span + 5} {
		journalRowAt(t, s, slot, true)
	}
	live := []uint64{3*span + 7, 4 * span}
	for _, slot := range live {
		journalRowAt(t, s, slot, false)
	}
	stored, err := s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, uint64(10), stored[0], "pruned entries stay stored")
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	stored, err = s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, live, stored)
	for _, slot := range live {
		ok, err := s.HasKeyForTest(
			badgerutxo.StateJournalKeyForTest(slot, []byte("row")),
		)
		require.NoError(t, err)
		require.True(t, ok, "live entry at slot %d", slot)
	}
	pending, err := s.ReclaimPendingForTest()
	require.NoError(t, err)
	require.False(t, pending)
}

// The UTxO journal, keyed by batch sequence number, is dropped in ranges of
// 256 batches, and the other slot-keyed families as the state journal is.
// Each family has a store of its own: dropping one family's ranges compacts
// the tables that hold the others' entries too.
func TestOpenDropsEveryPrunedFamily(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	key := func(tag byte, pos uint64) []byte {
		return binary.BigEndian.AppendUint64([]byte{tag}, pos)
	}
	for _, f := range []struct {
		tag        byte
		dead, live uint64
	}{
		{badgerutxo.JournalTag, 3, 256 + 4},
		{badgerutxo.RewardRecordTag, 10, span + 5},
		{badgerutxo.ClosureUtxoTag, 10, span + 5},
	} {
		dir := t.TempDir()
		s := open(t, dir)
		require.NoError(t, s.PutRawForTest(key(f.tag, f.dead), []byte{0}))
		require.NoError(t, s.DeleteRawForTest(key(f.tag, f.dead)))
		require.NoError(t, s.PutRawForTest(key(f.tag, f.live), []byte{0}))
		require.NoError(t, s.Close())

		s = open(t, dir)
		stored, err := s.StoredSlotsForTest(f.tag)
		require.NoError(t, err)
		require.Equal(t, []uint64{f.live}, stored, "family %q", f.tag)
		require.NoError(t, s.Close())
	}
}

// A range that holds a live entry is kept whole, as is every range above it.
func TestOpenKeepsRangesFromTheLowestLiveEntry(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	journalRowAt(t, s, 10, true)
	journalRowAt(t, s, span+5, false)
	journalRowAt(t, s, 2*span+5, true)
	journalRowAt(t, s, 3*span+5, false)
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	stored, err := s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.NotContains(t, stored, uint64(10))
	for _, slot := range []uint64{span + 5, 3*span + 5} {
		ok, err := s.HasKeyForTest(
			badgerutxo.StateJournalKeyForTest(slot, []byte("row")),
		)
		require.NoError(t, err)
		require.True(t, ok, "live entry at slot %d", slot)
	}
}

// A family with no live entry has no range known to be wholly pruned.
func TestOpenKeepsAFamilyWithNoLiveEntry(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := open(t, dir)
	journalRowAt(t, s, 10, true)
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	pending, err := s.ReclaimPendingForTest()
	require.NoError(t, err)
	require.False(t, pending)
	stored, err := s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, []uint64{10}, stored, "pruned entry of a family with no live key is kept")
}

// A reclaim that stopped before it dropped its ranges is finished by the next
// open, which leaves none of its placeholder keys behind.
func TestOpenFinishesAReclaimThatStopped(t *testing.T) {
	t.Parallel()
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	journalRowAt(t, s, 10, true)
	journalRowAt(t, s, span+5, true)
	journalRowAt(t, s, 2*span+5, false)
	require.NoError(t, s.BeginReclaimForTest(
		badgerutxo.StateJournalTag, 10, span+5,
	))
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	stored, err := s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, []uint64{2*span + 5}, stored)
	pending, err := s.ReclaimPendingForTest()
	require.NoError(t, err)
	require.False(t, pending)
}

// A store with more ranges to drop than one badger transaction holds splits
// the placeholder writes and still drops them all.
func TestOpenDropsMoreRangesThanOneTransactionHolds(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// The smallest memtable badger opens with its default value threshold;
	// the UTxO journal below spans twice as many ranges of 256 batches as
	// one transaction holds writes.
	opt := badgerutxo.WithMemTableSize(8 << 20)
	s, err := badgerutxo.Open(dir, opt)
	require.NoError(t, err)
	key := func(pos uint64) []byte {
		return binary.BigEndian.AppendUint64([]byte{badgerutxo.JournalTag}, pos)
	}
	live := 2 * uint64(s.MaxBatchCountForTest()) * 256
	require.NoError(t, s.PutRawForTest(key(3), []byte{0}))
	require.NoError(t, s.DeleteRawForTest(key(3)))
	require.NoError(t, s.PutRawForTest(key(live), []byte{0}))
	require.NoError(t, s.Close())

	s, err = badgerutxo.Open(dir, opt)
	require.NoError(t, err)
	defer s.Close()
	stored, err := s.StoredSlotsForTest(badgerutxo.JournalTag)
	require.NoError(t, err)
	require.Equal(t, []uint64{live}, stored)
}

// DropPrefix reports success when its level 0 compaction fails, leaving the
// placeholder keys in place. The reclaim deletes them before it clears its
// record, so no placeholder is left for a reader, and the ranges stay for a
// later open.
func TestOpenDeletesPlaceholdersADropLeft(t *testing.T) {
	// Not t.Parallel: replaces the package-level DropPrefix seam.
	const span = badgerutxo.ReclaimRangeSlotsForTest
	dir := t.TempDir()
	s := open(t, dir)
	journalRowAt(t, s, 10, true)
	journalRowAt(t, s, span+5, false)
	require.NoError(t, s.Close())

	restore := badgerutxo.SkipDropPrefixForTest()
	s = open(t, dir)
	restore()
	placeholder := badgerutxo.ReclaimPrefixForTest(badgerutxo.StateJournalTag, 10)
	ok, err := s.HasKeyForTest(placeholder)
	require.NoError(t, err)
	require.False(t, ok, "placeholder left live")
	pending, err := s.ReclaimPendingForTest()
	require.NoError(t, err)
	require.False(t, pending)
	stored, err := s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Contains(t, stored, uint64(10), "nothing was dropped")
	require.NoError(t, s.Close())

	s = open(t, dir)
	defer s.Close()
	stored, err = s.StoredSlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, []uint64{span + 5}, stored, "a later open drops the range")
}
