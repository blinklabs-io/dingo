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
// epochs 5, 6 and 7 at slot 10, adds epoch 8 at slot 30 and deletes epoch 5
// at slot 40.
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
					Slot: slot, Key: key(epoch, i), Value: []byte{1},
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
	for _, slot := range []uint64{20, 35, 45} {
		var got int
		before := s.RangeRowsVisited()
		err := s.RowsAt(
			badgerutxo.RewardEpochPrefix(6), slot,
			func(_, _ []byte) error {
				got++
				if got == 3 {
					return stop
				}
				return nil
			})
		require.ErrorIs(t, err, stop)
		require.LessOrEqual(
			t, s.RangeRowsVisited()-before, uint64(3), "as of slot %d", slot,
		)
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
		got, err := s.RewardEpochsAt(slot)
		require.NoError(t, err)
		require.Equal(t, epochs, got, "as of slot %d", slot)
		if slot >= 35 {
			// Before slot 35 the walk steps over the rows of an epoch
			// that did not exist yet.
			require.LessOrEqual(
				t, s.RangeRowsVisited()-before, uint64(4), "as of slot %d", slot,
			)
		}
	}
}
