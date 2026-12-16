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
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb/badgerutxo"
	"github.com/stretchr/testify/require"
)

// rewardEpochRows fills a store with rows epoch index rows for each of the
// epochs 5, 6 and 7 at slot 10, adds epoch 8 at slot 30, deletes epoch 5 at
// slot 40 and rewrites every row of epoch 7 at slot 50.
func rewardEpochRows(t *testing.T, s *badgerutxo.Store, rows int) {
	t.Helper()
	key := func(epoch uint64, i int) []byte {
		return badgerutxo.RewardEpochRowKey(badgerutxo.RewardOutputKey{
			Tag: 0, Key: []byte{byte(i >> 8), byte(i)}, Epoch: epoch,
			Pool: []byte{1}, Type: "member",
		})
	}
	put := func(slot uint64, del bool, epochs ...uint64) {
		t.Helper()
		var puts []badgerutxo.RowPut
		for _, epoch := range epochs {
			for i := range rows {
				puts = append(puts, badgerutxo.RowPut{
					Slot: slot, Key: key(epoch, i), Value: []byte{byte(slot)},
					Delete: del,
				})
			}
		}
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{Rows: puts})
		require.NoError(t, err)
	}
	put(10, false, 5, 6, 7)
	put(30, false, 8)
	put(40, true, 5)
	put(50, false, 7)
}

// A reader that wants the first rows of a prefix as of a past slot stops its
// callback there. The read stops with it rather than walking the prefix.
func TestRowsAtStopsReadingWhenItsCallbackStops(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	const rows = 300
	rewardEpochRows(t, s, rows)
	stop := errors.New("stop")
	// Epoch 6 is unchanged since slot 10. Every row of epoch 7 is rewritten
	// at slot 50, so as of an earlier slot each one comes from the journal.
	for _, epoch := range []uint64{6, 7} {
		for _, slot := range []uint64{20, 35, 45, 55} {
			var got int
			before := s.RangeRowsVisited()
			err := s.RowsAt(
				badgerutxo.RewardEpochPrefix(epoch), slot,
				func(_, v []byte) error {
					want := byte(10)
					if epoch == 7 && slot >= 50 {
						want = 50
					}
					require.Equal(t, []byte{want}, v)
					got++
					if got == 3 {
						return stop
					}
					return nil
				})
			require.ErrorIs(t, err, stop)
			require.LessOrEqual(
				t, s.RangeRowsVisited()-before, uint64(3),
				"epoch %d as of slot %d", epoch, slot,
			)
		}
	}
}

// The epochs that have a reward output row as of a past slot are the ones a
// read of every row as of that slot finds, and listing them reads a row per
// epoch, not every row.
func TestRewardEpochsAtReadsARowPerEpoch(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	const rows = 300
	rewardEpochRows(t, s, rows)
	want := map[uint64][]uint64{
		5:  nil,
		20: {5, 6, 7},
		35: {5, 6, 7, 8},
		45: {6, 7, 8},
	}
	for slot, epochs := range want {
		var all []uint64
		require.NoError(t, s.RowsAt(
			[]byte{badgerutxo.RewardEpochTag}, slot,
			func(k, _ []byte) error {
				ref, err := badgerutxo.DecodeRewardEpochRowKey(k)
				if n := len(all); n == 0 || all[n-1] != ref.Epoch {
					all = append(all, ref.Epoch)
				}
				return err
			}))
		require.Equal(t, epochs, all, "every row as of slot %d", slot)
		before := s.RangeRowsVisited()
		ordered := s.RestoredKeysOrderedForTest()
		got, err := s.RewardEpochsAt(slot)
		require.NoError(t, err)
		require.Equal(t, epochs, got, "as of slot %d", slot)
		// The restored rows are put in order once for the read, not once
		// per epoch: every row of epochs 7 and 8, and of 5 from slot 40,
		// is restored as of an earlier slot.
		require.LessOrEqual(
			t, s.RestoredKeysOrderedForTest()-ordered, uint64(4*rows),
			"rows ordered as of slot %d", slot,
		)
		// A row per epoch, and every row of an epoch the store holds now
		// that did not exist yet as of the slot: epoch 8 before slot 30,
		// and epochs 6 and 7 too before slot 10. Each such row has a
		// journal entry the read has already walked.
		bound := uint64(4)
		if slot < 30 {
			bound += rows
		}
		if slot < 10 {
			bound += 2 * rows
		}
		require.LessOrEqual(
			t, s.RangeRowsVisited()-before, bound, "as of slot %d", slot,
		)
	}
}
