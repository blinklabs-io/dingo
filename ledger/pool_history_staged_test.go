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
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// sequentialPoolHistoryView applies the batches to committed one at a time,
// as the set applies them: a batch's rollback, then each of its events
// replacing any event at its slot and position.
func sequentialPoolHistoryView(
	committed []PoolEvent,
	batches []*utxoSetBatch,
	pool []byte,
) []PoolEvent {
	events := slices.Clone(committed)
	for _, b := range batches {
		if to := batchRollbackTo(b); to != nil {
			events = slices.DeleteFunc(events, func(e PoolEvent) bool {
				return e.Slot > *to
			})
		}
		for _, c := range b.poolEvents {
			if !bytes.Equal(c.Pool, pool) {
				continue
			}
			events = slices.DeleteFunc(events, func(e PoolEvent) bool {
				return e.Slot == c.Event.Slot && e.Position == c.Event.Position
			})
			events = append(events, c.Event)
		}
	}
	slices.SortFunc(events, comparePoolEvents)
	return events
}

// TestStagedPoolHistoryViewMatchesSequentialApply requires the indexed view
// of staged pool events to equal applying the batches one at a time, over
// random batches with rollbacks (on the batch and among its UTxO changes),
// re-staged slots and positions, retirements and several pools.
func TestStagedPoolHistoryViewMatchesSequentialApply(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // a deterministic test
	pools := [][]byte{testPoolKey(1), testPoolKey(2), testPoolKey(3)}
	// ordered rounds stage each pool's events at increasing slots after
	// its committed ones, as a chain does; the others stage them anywhere.
	ordered := false
	var nextSlot uint64
	event := func(i int) PoolEvent {
		e := PoolEvent{
			Slot:     rng.Uint64N(40),
			Position: rng.Uint64N(3),
		}
		if ordered {
			nextSlot += 1 + rng.Uint64N(3)
			e.Slot, e.Position = nextSlot, rng.Uint64N(3)
		}
		if rng.IntN(4) == 0 {
			e.RetiringEpoch = rng.Uint64N(10)
		} else {
			vrf := byte(rng.IntN(4)) //nolint:gosec // < 4
			tag := uint64(i)         //nolint:gosec // i >= 0
			e.Registration = testPoolRegistration(vrf, tag)
		}
		return e
	}
	merges := 0
	for round := range 2000 {
		ordered = round%2 == 0
		nextSlot = 0
		committed := map[string][]PoolEvent{}
		for _, p := range pools {
			seen := map[[2]uint64]bool{}
			for i := range rng.IntN(6) {
				e := event(i)
				if seen[[2]uint64{e.Slot, e.Position}] {
					continue
				}
				seen[[2]uint64{e.Slot, e.Position}] = true
				committed[string(p)] = append(committed[string(p)], e)
			}
			slices.SortFunc(committed[string(p)], comparePoolEvents)
		}
		var batches []*utxoSetBatch
		for range rng.IntN(6) {
			b := &utxoSetBatch{}
			switch rng.IntN(map[bool]int{false: 5, true: 12}[ordered]) {
			case 0:
				b.rollbackTo = &ocommon.Point{Slot: rng.Uint64N(40)}
			case 1:
				b.changes = []UtxoEvent{{
					Cause: UtxoChangeRollback,
					Point: ocommon.Point{Slot: rng.Uint64N(40)},
				}}
			}
			for i := range rng.IntN(8) {
				b.poolEvents = append(b.poolEvents, PoolEventChange{
					Pool:  pools[rng.IntN(len(pools))],
					Event: event(100 + i),
				})
			}
			batches = append(batches, b)
		}
		ls := overlayLedger(batches...)
		staged, _ := ls.stagedPoolHistory(nil)
		for _, p := range pools {
			want := sequentialPoolHistoryView(committed[string(p)], batches, p)
			got := staged.view(slices.Clone(committed[string(p)]), p)
			overlaid := staged.overlay(
				slices.Clone(committed[string(p)]), staged.byPool[string(p)],
			)
			if len(want) == 0 {
				require.Empty(t, got, "round %d pool %x", round, p[:4])
				require.Empty(t, overlaid, "round %d pool %x", round, p[:4])
				continue
			}
			require.Equal(t, want, got, "round %d pool %x", round, p[:4])
			require.Equal(t, want, overlaid, "round %d pool %x", round, p[:4])
			if merged, ok := staged.merge(
				slices.Clone(committed[string(p)]), staged.byPool[string(p)],
			); ok && !staged.rollsBack {
				merges++
				require.Equal(t, want, merged, "round %d pool %x", round, p[:4])
			}
		}
	}
	require.Greater(t, merges, 500, "the merge path ran")
}
