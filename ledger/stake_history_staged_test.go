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
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// sequentialStakeHistoryView applies the batches to committed one at a time,
// as the set applies them: a batch's rollback, then each of its events
// replacing any event at its slot and position.
func sequentialStakeHistoryView(
	committed []StakeEvent,
	batches []*utxoSetBatch,
	ref models.StakeCredentialRef,
) []StakeEvent {
	events := slices.Clone(committed)
	for _, b := range batches {
		if to := batchRollbackTo(b); to != nil {
			events = slices.DeleteFunc(events, func(e StakeEvent) bool {
				return e.Slot > *to
			})
		}
		for _, c := range b.stakeEvents {
			if !sameRef(c.Ref, ref) {
				continue
			}
			events = slices.DeleteFunc(events, func(e StakeEvent) bool {
				return e.Slot == c.Event.Slot && e.Position == c.Event.Position
			})
			events = append(events, c.Event)
		}
	}
	slices.SortFunc(events, compareStakeEvents)
	return events
}

// TestStagedStakeHistoryViewMatchesSequentialApply requires the one-pass view
// of staged stake events to equal applying the batches one at a time, over
// random batches with rollbacks (on the batch and among its UTxO changes),
// re-staged slots and positions, registrations, deregistrations and several
// credentials, read through stakeHistoryView as a validation reads it. The
// merge, when it applies, and the replay pass must each equal it too.
func TestStagedStakeHistoryViewMatchesSequentialApply(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // a deterministic test
	refs := []models.StakeCredentialRef{
		testStakeRef(1),
		testStakeRef(2),
		models.NewStakeCredentialRef(1, testStakeRef(1).Key),
	}
	// ordered rounds stage each credential's events at increasing slots
	// after its committed ones, as a chain does; the others stage them
	// anywhere.
	ordered := false
	var nextSlot uint64
	event := func(i int) StakeEvent {
		deposit := uint64(i) //nolint:gosec // i >= 0
		e := StakeEvent{
			Slot:       rng.Uint64N(40),
			Position:   rng.Uint64N(3) << 32,
			Registered: rng.IntN(2) == 0,
			Deposit:    &deposit,
			Class:      StakeRegistrationClass(rng.IntN(3)), //nolint:gosec // < 3
		}
		if ordered {
			nextSlot += 1 + rng.Uint64N(3)
			e.Slot = nextSlot
		}
		return e
	}
	rollbacks, merges, replaces := 0, 0, 0
	for round := range 2000 {
		ordered = round%2 == 0
		nextSlot = 0
		r := stagedStakeHistoryReader{committed: map[string][]StakeEvent{}}
		for _, ref := range refs {
			seen := map[[2]uint64]bool{}
			for i := range rng.IntN(6) {
				e := event(i)
				if seen[[2]uint64{e.Slot, e.Position}] {
					continue
				}
				seen[[2]uint64{e.Slot, e.Position}] = true
				r.committed[ref.MapKey()] = append(r.committed[ref.MapKey()], e)
			}
			slices.SortFunc(r.committed[ref.MapKey()], compareStakeEvents)
		}
		var batches []*utxoSetBatch
		restaged := map[string]bool{}
		for range rng.IntN(6) {
			b := &utxoSetBatch{}
			switch rng.IntN(map[bool]int{false: 5, true: 12}[ordered]) {
			case 0:
				b.rollbackTo = &ocommon.Point{Slot: rng.Uint64N(40)}
				rollbacks++
			case 1:
				b.changes = []UtxoEvent{{
					Cause: UtxoChangeRollback,
					Point: ocommon.Point{Slot: rng.Uint64N(40)},
				}}
				rollbacks++
			}
			for i := range rng.IntN(8) {
				ref := refs[rng.IntN(len(refs))]
				e := event(100 + i)
				// A credential's first staged event sometimes re-stages
				// its newest committed event's slot and position, which
				// the merge replaces.
				if c := r.committed[ref.MapKey()]; ordered && len(c) > 0 &&
					!restaged[ref.MapKey()] && rng.IntN(3) == 0 {
					e.Slot, e.Position = c[len(c)-1].Slot, c[len(c)-1].Position
				}
				restaged[ref.MapKey()] = true
				b.stakeEvents = append(b.stakeEvents, StakeEventChange{
					Ref: ref, Event: e,
				})
			}
			batches = append(batches, b)
		}
		ls := overlayLedger(batches...)
		for _, ref := range refs {
			want := sequentialStakeHistoryView(
				r.committed[ref.MapKey()], batches, ref,
			)
			got, err := ls.stakeHistoryView(r, nil, ref)
			require.NoError(t, err)
			staged := ls.stagedStakeHistoryLocked(nil, ref)
			replayed := replayStakeEvents(
				slices.Clone(r.committed[ref.MapKey()]), staged,
			)
			if len(want) == 0 {
				require.Empty(t, got, "round %d ref %x", round, ref.MapKey())
				require.Empty(t, replayed, "round %d ref %x", round, ref.MapKey())
				continue
			}
			require.Equal(t, want, got, "round %d ref %x", round, ref.MapKey())
			require.Equal(t, want, replayed, "round %d ref %x", round, ref.MapKey())
			if merged, ok := mergeStakeEvents(
				slices.Clone(r.committed[ref.MapKey()]), staged,
			); ok {
				merges++
				require.Equal(t, want, merged, "round %d ref %x", round, ref.MapKey())
				if len(merged) < len(r.committed[ref.MapKey()])+
					len(slices.Concat(stagedEventsOf(staged)...)) {
					replaces++
				}
			}
		}
	}
	require.Positive(t, rollbacks)
	require.Positive(t, merges)
	require.Positive(t, replaces)
}

func stagedEventsOf(staged []stagedStakeBatch) [][]StakeEvent {
	out := make([][]StakeEvent, 0, len(staged))
	for _, b := range staged {
		out = append(out, b.events)
	}
	return out
}

// stakeHistoryApplyProbe is a reader whose committed read tries to apply the
// staged batch, as the apply goroutine does, and records whether the apply
// finished while the read was in progress.
type stakeHistoryApplyProbe struct {
	stagedStakeHistoryReader
	ls      *LedgerState
	batch   *utxoSetBatch
	done    chan struct{}
	applied bool
}

func (p *stakeHistoryApplyProbe) StakeHistory(
	ref models.StakeCredentialRef,
) ([]StakeEvent, error) {
	go func() {
		p.ls.applyAndForgetUtxoSet(p.batch)
		close(p.done)
	}()
	select {
	case <-p.done:
		p.applied = true
	case <-time.After(200 * time.Millisecond):
	}
	return p.stagedStakeHistoryReader.StakeHistory(ref)
}

// A read of a credential's history takes the staged batches and the
// committed events as one view: the set must not apply a batch between the
// two, or a batch applied after the sample would lay its older events over
// the newer committed ones.
func TestStakeHistoryViewHoldsApplyAcrossSampleAndRead(t *testing.T) {
	t.Parallel()
	ref := testStakeRef(1)
	batch := &utxoSetBatch{stakeEvents: []StakeEventChange{{
		Ref:   ref,
		Event: StakeEvent{Slot: 30, Registered: true},
	}}}
	ls := overlayLedger(batch)
	probe := &stakeHistoryApplyProbe{
		stagedStakeHistoryReader: stagedStakeHistoryReader{
			committed: map[string][]StakeEvent{},
		},
		ls: ls, batch: batch, done: make(chan struct{}),
	}
	events, err := ls.stakeHistoryView(probe, nil, ref)
	require.NoError(t, err)
	require.False(
		t, probe.applied,
		"the set applied a batch between the staged sample and the committed read",
	)
	require.Equal(t, []StakeEvent{{Slot: 30, Registered: true}}, events)
	<-probe.done
}
