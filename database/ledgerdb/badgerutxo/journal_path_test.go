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
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// denseRows is far more state journal entries than a walk steps over in one
// slot before it seeks within the slot.
const denseRows = 4000

// denseEpochRowKey is the epoch index row key of output i of epoch.
func denseEpochRowKey(epoch uint64, i int) []byte {
	return badgerutxo.RewardEpochRowKey(badgerutxo.RewardOutputKey{
		Tag: 0, Key: []byte{byte(i >> 8), byte(i)}, Epoch: epoch,
		Pool: []byte{1}, Type: "member",
	})
}

// denseSlotStore writes rows of epochs 12 and 14 at slot 10, then at slot 20
// one batch that journals denseRows rows of epoch 9, rewrites the rows of
// epoch 12, tombstones the empty epoch 13 and fills it without journal
// entries, and rewrites the rows of epoch 14. Epochs 12, 13 and 14 sort after
// the dense rows of epoch 9 in the slot's entries.
func denseSlotStore(t *testing.T) *badgerutxo.Store {
	t.Helper()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	apply := func(slot uint64, puts []badgerutxo.RowPut) {
		t.Helper()
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: puts})
		require.NoError(t, err)
	}
	var puts []badgerutxo.RowPut
	for i := range 3 {
		for _, epoch := range []uint64{12, 14} {
			puts = append(puts, badgerutxo.RowPut{
				Slot: 10, Key: denseEpochRowKey(epoch, i), Value: []byte{10},
			})
		}
	}
	apply(10, puts)
	puts = nil
	for i := range denseRows {
		puts = append(puts, badgerutxo.RowPut{
			Slot: 20, Key: denseEpochRowKey(9, i), Value: []byte{20},
		})
	}
	for i := range 3 {
		puts = append(puts, badgerutxo.RowPut{
			Slot: 20, Key: denseEpochRowKey(12, i), Value: []byte{20},
		})
	}
	puts = append(puts, badgerutxo.RowPut{
		Slot: 20, Key: badgerutxo.RewardEpochPrefix(13), TombstonePrefix: true,
	})
	for i := range 3 {
		puts = append(puts,
			badgerutxo.RowPut{
				Slot: 20, Key: denseEpochRowKey(13, i), Value: []byte{20},
				SkipJournal: true,
			},
			badgerutxo.RowPut{
				Slot: 20, Key: denseEpochRowKey(14, i), Value: []byte{20},
			},
		)
	}
	apply(20, puts)
	return s
}

// walkBound is the most entries a walk for one key visits after slot 10 in
// denseSlotStore: those it steps over before it seeks within the slot, a
// seek to each prefix of the key, and the entries on its path.
func walkBound(key []byte) uint64 {
	return 256 + uint64(len(key)) + 8
}

// A row read as of a slot before a slot that journaled many rows seeks
// within that slot to the row's entry rather than stepping over every entry,
// and finds the same value.
func TestRowAtSeeksWithinADenseSlot(t *testing.T) {
	t.Parallel()
	s := denseSlotStore(t)
	for _, epoch := range []uint64{12, 14} {
		key := denseEpochRowKey(epoch, 1)
		before := s.JournalEntriesVisited()
		v, ok, err := s.RowAt(key, 15)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte{10}, v, "epoch %d", epoch)
		require.LessOrEqual(t, s.JournalEntriesVisited()-before, walkBound(key),
			"epoch %d", epoch)
		v, ok, err = s.RowAt(key, 25)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, []byte{20}, v)
	}
	// A row of the dense slot itself did not exist before it.
	_, ok, err := s.RowAt(denseEpochRowKey(9, denseRows-1), 15)
	require.NoError(t, err)
	require.False(t, ok)
}

// A range tombstone inside a dense slot still covers the rows under its
// prefix: the seek within the slot visits each prefix of the key.
func TestRowAtFindsATombstoneInADenseSlot(t *testing.T) {
	t.Parallel()
	s := denseSlotStore(t)
	key := denseEpochRowKey(13, 2)
	before := s.JournalEntriesVisited()
	_, ok, err := s.RowAt(key, 15)
	require.NoError(t, err)
	require.False(t, ok, "the prefix was empty before slot 20")
	require.LessOrEqual(t, s.JournalEntriesVisited()-before, walkBound(key))
	v, ok, err := s.RowAt(key, 25)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte{20}, v)
}

// Reads of the rows under a prefix as of a slot before a dense slot seek
// within it too.
func TestPrefixReadsSeekWithinADenseSlot(t *testing.T) {
	t.Parallel()
	s := denseSlotStore(t)
	for _, tc := range []struct {
		epoch uint64
		want  int
	}{{12, 3}, {13, 0}, {14, 3}} {
		prefix := badgerutxo.RewardEpochPrefix(tc.epoch)
		before := s.JournalEntriesVisited()
		var got int
		require.NoError(t, s.RowsAt(prefix, 15, func(_, v []byte) error {
			require.Equal(t, []byte{10}, v)
			got++
			return nil
		}))
		require.Equal(t, tc.want, got, "epoch %d", tc.epoch)
		require.LessOrEqual(t, s.JournalEntriesVisited()-before,
			walkBound(prefix), "rows of epoch %d", tc.epoch)

		before = s.JournalEntriesVisited()
		keys, err := s.RowKeysChangedAfter(prefix, 15)
		require.NoError(t, err)
		want := make([][]byte, 0, 3)
		for i := range 3 {
			want = append(want, denseEpochRowKey(tc.epoch, i))
		}
		require.ElementsMatch(t, want, keys, "epoch %d", tc.epoch)
		require.LessOrEqual(t, s.JournalEntriesVisited()-before,
			walkBound(prefix), "changed keys of epoch %d", tc.epoch)
	}
}

// A conditional range tombstone is not written over a prefix that already
// holds rows, and the rows written under it then keep journal entries of
// their own, so reads as of an earlier slot still see the older rows.
func TestTombstoneIfEmptyKeepsAPrefixThatHoldsRows(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	prefix := badgerutxo.RewardEpochPrefix(7)
	apply := func(slot uint64, value byte, rows ...int) {
		t.Helper()
		puts := []badgerutxo.RowPut{{
			Slot: slot, Key: prefix, TombstoneIfEmpty: true,
		}}
		for _, i := range rows {
			puts = append(puts, badgerutxo.RowPut{
				Slot: slot, Key: denseEpochRowKey(7, i), Value: []byte{value},
				UnlessTombstoned: prefix,
			})
		}
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: puts})
		require.NoError(t, err)
	}
	apply(10, 10, 0, 1)
	apply(20, 20, 1, 2)
	for _, tc := range []struct {
		slot uint64
		row  int
		want []byte
	}{
		{5, 0, nil}, {5, 1, nil},
		{15, 0, []byte{10}}, {15, 1, []byte{10}}, {15, 2, nil},
		{25, 1, []byte{20}}, {25, 2, []byte{20}},
	} {
		v, ok, err := s.RowAt(denseEpochRowKey(7, tc.row), tc.slot)
		require.NoError(t, err)
		require.Equal(t, tc.want != nil, ok, "row %d as of slot %d", tc.row, tc.slot)
		if ok {
			require.Equal(t, tc.want, v, "row %d as of slot %d", tc.row, tc.slot)
		}
	}
	var got int
	require.NoError(t, s.RowsAt(prefix, 15, func(_, _ []byte) error {
		got++
		return nil
	}))
	require.Equal(t, 2, got, "rows as of slot 15")
}

// TestTombstoneIfEmptyKeepsARowDeletedAtItsSlot checks that a conditional
// tombstone is not written over a prefix whose last row was deleted at the
// tombstone's slot, in the same batch or in an earlier one, so a rollback
// past the slot restores the deleted row.
func TestTombstoneIfEmptyKeepsARowDeletedAtItsSlot(t *testing.T) {
	t.Parallel()
	for _, split := range []bool{false, true} {
		s := open(t, t.TempDir())
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		bootstrap(t, s, point(1, 0x01))
		prefix := badgerutxo.RewardEpochPrefix(7)
		row := func(slot uint64, i int, del bool) badgerutxo.RowPut {
			return badgerutxo.RowPut{
				Slot: slot, Key: denseEpochRowKey(7, i), Value: []byte{byte(slot)},
				Delete: del, UnlessTombstoned: prefix,
			}
		}
		apply := func(tipSlot uint64, puts ...badgerutxo.RowPut) {
			t.Helper()
			tip := point(tipSlot, byte(tipSlot))
			_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: puts})
			require.NoError(t, err)
		}
		mark := badgerutxo.RowPut{Slot: 20, Key: prefix, TombstoneIfEmpty: true}
		apply(10, badgerutxo.RowPut{Slot: 10, Key: prefix, TombstoneIfEmpty: true},
			row(10, 0, false))
		if split {
			apply(20, row(20, 0, true))
			apply(21, mark, row(20, 1, false))
		} else {
			apply(20, row(20, 0, true), mark, row(20, 1, false))
		}
		_, err := s.Rollback(point(10, 10))
		require.NoError(t, err)
		v, ok, err := s.RowAt(denseEpochRowKey(7, 0), 15)
		require.NoError(t, err)
		require.True(t, ok, "split %v: the row deleted at slot 20 after a rollback to 10", split)
		require.Equal(t, []byte{10}, v)
		_, ok, err = s.RowAt(denseEpochRowKey(7, 1), 15)
		require.NoError(t, err)
		require.False(t, ok, "split %v: the row put at slot 20 after a rollback to 10", split)
	}
}

// TestRowsAtKeepsARowRestoredBeforeALaterTombstone checks that a read of the
// rows under a prefix as of a slot returns a row whose first change after
// the slot comes before a later tombstone on its prefix, as RowAt and a
// rollback to the slot do.
func TestRowsAtKeepsARowRestoredBeforeALaterTombstone(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	prefix := badgerutxo.RewardEpochPrefix(7)
	apply := func(slot uint64, puts ...badgerutxo.RowPut) {
		t.Helper()
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: puts})
		require.NoError(t, err)
	}
	a, b := denseEpochRowKey(7, 0), denseEpochRowKey(7, 1)
	apply(10, badgerutxo.RowPut{Slot: 10, Key: a, Value: []byte{10}})
	apply(20, badgerutxo.RowPut{Slot: 20, Key: a, Delete: true})
	apply(30,
		badgerutxo.RowPut{Slot: 30, Key: prefix, TombstoneIfEmpty: true},
		badgerutxo.RowPut{
			Slot: 30, Key: b, Value: []byte{30}, UnlessTombstoned: prefix,
		},
	)
	rowsAt := func(slot uint64) map[string][]byte {
		t.Helper()
		got := map[string][]byte{}
		require.NoError(t, s.RowsAt(prefix, slot, func(k, v []byte) error {
			got[string(k)] = bytes.Clone(v)
			return nil
		}))
		// The read of several prefixes collects the journal in a walk of
		// its own and returns the same rows.
		each := map[string][]byte{}
		require.NoError(t, s.RowsAtPrefixes(t.Context(), [][]byte{prefix}, slot,
			func(_ int, k, v []byte) error {
				each[string(k)] = bytes.Clone(v)
				return nil
			}))
		require.Equal(t, got, each, "rows of several prefixes as of slot %d", slot)
		return got
	}
	v, ok, err := s.RowAt(a, 15)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte{10}, v)
	require.Equal(t, map[string][]byte{string(a): {10}}, rowsAt(15),
		"rows as of slot 15")
	require.Empty(t, rowsAt(25), "rows as of slot 25")
	require.Equal(t, map[string][]byte{string(b): {30}}, rowsAt(35),
		"rows as of slot 35")

	// A tombstone at the slot of the row's entry drops the row, as a
	// rollback that undoes the row's entry before its prefix's does.
	apply(40,
		badgerutxo.RowPut{Slot: 40, Key: b, Value: []byte{40}},
		badgerutxo.RowPut{Slot: 40, Key: prefix, TombstonePrefix: true},
	)
	_, ok, err = s.RowAt(b, 35)
	require.NoError(t, err)
	require.False(t, ok)
	require.Empty(t, rowsAt(35), "rows as of slot 35 behind a tombstone at 40")
}
