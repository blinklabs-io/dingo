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
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// removalCase seeds points blocks of perPoint outputs of size bytes each,
// then spends them all, one block of removals per seeded block.
type removalCase struct {
	seed     []badgerutxo.Change
	removals []badgerutxo.Change
}

func newRemovalCase(points, perPoint, size int) removalCase {
	seed := bigChanges(points, perPoint)
	removals := make([]badgerutxo.Change, len(seed))
	for i, c := range seed {
		removals[i].Point = point(
			seed[len(seed)-1].Point.Slot+c.Point.Slot, c.Point.Hash[0],
		)
		for j, o := range c.Added {
			body := make([]byte, size)
			copy(body, o.Cbor)
			seed[i].Added[j].Cbor = body
			removals[i].Removed = append(removals[i].Removed, o.Ref)
		}
	}
	return removalCase{seed: seed, removals: removals}
}

// run seeds and spends on s, returning the seed tip and the journal points
// left after the spend.
func (c removalCase) run(t *testing.T, s *badgerutxo.Store) (
	ocommon.Point, []ocommon.Point,
) {
	t.Helper()
	bootstrap(t, s, point(0, 0))
	seedTip := c.seed[len(c.seed)-1].Point
	_, err := s.ApplyBatch(&seedTip, c.seed)
	require.NoError(t, err)
	tip := c.removals[len(c.removals)-1].Point
	_, err = s.ApplyBatch(&tip, c.removals)
	require.NoError(t, err)
	requireTip(t, s, tip)
	requireCount(t, s, 0)
	points, err := s.JournalPoints()
	require.NoError(t, err)
	return seedTip, points
}

// journalSlots returns the slots of the journal points of a store.
func journalSlots(t *testing.T, s *badgerutxo.Store) []uint64 {
	t.Helper()
	points, err := s.JournalPoints()
	require.NoError(t, err)
	slots := make([]uint64, len(points))
	for i, p := range points {
		slots[i] = p.Slot
	}
	return slots
}

// requireSameJournalAsOneTransaction applies c on a store whose memtable is
// the real size under test and on one whose limit it never nears, and
// requires the same journal points: the rollback targets do not depend on
// how many transactions the batch took. It then rolls the first store back to
// the seed tip and requires every seeded output back.
func requireSameJournalAsOneTransaction(
	t *testing.T, c removalCase, memtable int64, outputs uint64,
) {
	t.Helper()
	whole, err := badgerutxo.Open(
		t.TempDir(), badgerutxo.WithMemTableSize(256<<20),
	)
	require.NoError(t, err)
	defer whole.Close()
	c.run(t, whole)

	s, err := badgerutxo.Open(
		t.TempDir(), badgerutxo.WithMemTableSize(memtable),
	)
	require.NoError(t, err)
	defer s.Close()
	seedTip, _ := c.run(t, s)
	require.Equal(t, journalSlots(t, whole), journalSlots(t, s))

	_, err = s.Rollback(seedTip)
	require.NoError(t, err)
	requireTip(t, s, seedTip)
	requireCount(t, s, outputs)
}

// A batch whose estimate fits one transaction but whose removed outputs'
// previous values do not is halved until each part commits, and the points it
// is written in stay the rollback targets a single transaction would leave.
func TestRefusedBatchKeepsTheJournalPoints(t *testing.T) {
	t.Parallel()
	requireSameJournalAsOneTransaction(
		t, newRemovalCase(6, 30, 16<<10), 8<<20, 6*30,
	)
}

// One block whose removed outputs' undo fits one transaction only in parts
// is still one rollback point.
func TestOnePointOfLargeRemovalsStaysOneRollbackPoint(t *testing.T) {
	t.Parallel()
	requireSameJournalAsOneTransaction(
		t, newRemovalCase(1, 625, 16<<10), 8<<20, 625,
	)
}

// A single transaction Badger refuses at its last write, the tip, has already
// chained a journal record. The parts it is written in next still begin from
// the tip before the batch. The sizes swept step by less than the tip write
// across the real limit of an 8 MiB memtable, so one of them is refused
// there; the journal points of that one must not differ from the rest.
func TestTransactionRefusedAtTheTipKeepsTheJournalChain(t *testing.T) {
	t.Parallel()
	testutil.SkipUnderRace(
		t,
		"sweeps seventy 1.2 MiB applies to land one on the real "+
			"transaction limit",
	)
	const points, perPoint = 4, 5
	for size := 62_760; size <= 62_830; size++ {
		requireSameJournalAsOneTransaction(
			t, newRemovalCase(points, perPoint, size), 8<<20,
			points*perPoint,
		)
		if t.Failed() {
			t.Fatalf("size %d", size)
		}
	}
}
