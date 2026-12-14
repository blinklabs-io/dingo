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

// A prune deletes from the lowest key of a family upward and leaves a delete
// marker for each key. The next prune must not step over those markers to
// reach its first live key, or its cost grows with every prune before it.
func TestPruneDoesNotStepOverEarlierPrunesDeleteMarkers(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	for i := uint64(1); i <= 12; i++ {
		slot := i * 10
		tip := point(slot, byte(i))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			Accounts: []badgerutxo.AccountPut{
				{Slot: slot, Row: acct(1, 'p', 0, true, i)},
				{Slot: slot, Row: acct(2, 'q', 0, true, i)},
			},
			RewardRecords: []badgerutxo.RewardRecord{{
				Slot: slot, Source: []byte{byte(i)}, Tag: 0, Key: []byte{1, 1},
				Amount: i,
			}},
		})
		require.NoError(t, err)
	}
	families := map[string]byte{
		"journal":        badgerutxo.JournalTag,
		"state journal":  badgerutxo.StateJournalTag,
		"reward records": badgerutxo.RewardRecordTag,
	}
	for _, floor := range []uint64{35, 65, 95} {
		require.NoError(t, s.PruneJournal(floor))
		for name, tag := range families {
			n, err := s.DeleteMarkersBeforePruneStartForTest(tag)
			require.NoError(t, err)
			require.Zero(t, n, "%s after the prune below slot %d", name, floor)
		}
		for _, tag := range []byte{
			badgerutxo.StateJournalTag, badgerutxo.RewardRecordTag,
		} {
			slots, err := s.FamilySlotsForTest(tag)
			require.NoError(t, err)
			require.NotEmpty(t, slots)
			for _, slot := range slots {
				require.GreaterOrEqual(t, slot, floor, "family %q", tag)
			}
		}
	}
}

// A load replaces a family with rows that may lie below the ones a prune
// already deleted. The next prune still reaches them.
func TestPruneReachesRowsLoadedBelowAnEarlierPrune(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	ref := badgerutxo.NewRef(bytes.Repeat([]byte{0x07}, 32), 1)
	load := func(applied ...uint64) {
		t.Helper()
		require.NoError(t, s.LoadClosureUtxoEffects(
			func(put func(k, v []byte) error) error {
				for _, a := range applied {
					if err := put(
						badgerutxo.ClosureUtxoKey(a, false, ref),
						make([]byte, 17),
					); err != nil {
						return err
					}
				}
				return nil
			}))
	}
	slots := func(tag byte) []uint64 {
		t.Helper()
		out, err := s.FamilySlotsForTest(tag)
		require.NoError(t, err)
		return out
	}
	load(5, 20, 40)
	require.NoError(t, s.PruneJournal(10))
	require.Equal(t, []uint64{20, 40}, slots(badgerutxo.ClosureUtxoTag))
	load(3, 20, 40)
	require.NoError(t, s.PruneJournal(10))
	require.Equal(t, []uint64{20, 40}, slots(badgerutxo.ClosureUtxoTag))

	rec := func(slot uint64) badgerutxo.RewardRecord {
		return badgerutxo.RewardRecord{
			Slot: slot, Source: []byte{byte(slot)}, Tag: 0, Key: []byte{1, 1},
		}
	}
	for _, slot := range []uint64{50, 60} {
		tip := point(slot, byte(slot))
		_, err := s.ApplyLedgerBatch(&tip, badgerutxo.LedgerBatch{
			RewardRecords: []badgerutxo.RewardRecord{rec(slot)},
		})
		require.NoError(t, err)
	}
	require.NoError(t, s.PruneJournal(55))
	require.Equal(t, []uint64{60}, slots(badgerutxo.RewardRecordTag))
	require.NoError(t, s.LoadRewardRecords(
		func(put func(badgerutxo.RewardRecord) error) error {
			return put(rec(45))
		}))
	require.NoError(t, s.PruneJournal(55))
	require.Equal(t, []uint64{60}, slots(badgerutxo.RewardRecordTag))
}

// A bootstrap replaces the journals with ones that may start below the keys a
// prune already deleted. The next prune still reaches their oldest entries.
func TestPruneReachesJournalEntriesWrittenAfterABootstrap(t *testing.T) {
	t.Parallel()
	s := open(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	bootstrap(t, s, point(1, 0x01))
	for i := uint64(1); i <= 4; i++ {
		applyAccounts(t, s, point(i*100, byte(i)), acct(1, 'p', 0, true, i))
	}
	require.NoError(t, s.PruneJournal(350))

	bootstrap(t, s, point(2, 0x02))
	for i := uint64(1); i <= 4; i++ {
		applyAccounts(t, s, point(i*10, byte(i)), acct(1, 'p', 0, true, i))
	}
	require.NoError(t, s.PruneJournal(35))
	slots, err := s.FamilySlotsForTest(badgerutxo.StateJournalTag)
	require.NoError(t, err)
	require.Equal(t, []uint64{40}, slots)
	for _, tag := range []byte{
		badgerutxo.JournalTag, badgerutxo.StateJournalTag,
	} {
		n, err := s.DeleteMarkersBeforePruneStartForTest(tag)
		require.NoError(t, err)
		require.Zero(t, n, "family %q", tag)
	}
}
