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

package leader

import "maps"

// slotObservation is what ObserveSlot remembers between calls. It lives for
// the Election, not for one Start, so an election that is stopped and started
// again inside a process does not count a slot twice.
type slotObservation struct {
	started bool
	// floor is the first slot ever observed. Slots below it passed before
	// this process was watching and are never counted.
	floor uint64
	// last is the highest slot observed.
	last uint64
	// counted maps an epoch to the highest slot of it already counted.
	counted map[uint64]uint64
	// closed is the oldest epoch still counted. An older epoch's entry has
	// been dropped from counted, so its schedule, should it still be cached,
	// is skipped rather than counted again from the floor.
	closed uint64
}

// ObserveSlot reports the slot the slot clock has reached. It counts the
// scheduled leader slots the clock has reached since the last call, so the
// elapsed-slot counter moves for a slot the forger refused (syncing, stale
// tip) or never evaluated, which the forger's own counters cannot say. It
// then refreshes the current-epoch schedule gauges and the next-leader-slot
// gauge.
//
// Each slot counts once. A reading at or below the highest slot already
// counted for an epoch counts nothing, so a repeated or backwards reading is
// harmless, and a reading several slots ahead counts every scheduled slot it
// skipped. The first reading sets the floor: slots before it are not counted,
// the slot itself is. A schedule that arrives after its slots passed counts
// them from the floor on, once.
//
// Only epochs with a cached schedule are counted. A slot of an epoch whose
// schedule cannot be produced (no nonce yet, as in a deep sync) is not
// counted, because nothing says whether this pool led it.
//
// It does nothing without a metrics registry, and is cheap enough for the
// forger to call every slot.
func (e *Election) ObserveSlot(slot uint64) {
	m := e.metrics
	if m == nil {
		return
	}
	e.mu.RLock()
	schedules := maps.Clone(e.schedules)
	e.mu.RUnlock()
	// Resolve the slot's epoch before taking obsMu: the provider is outside
	// this package, and a panic out of it, which the forger recovers, must
	// not leave obsMu held for the next forge cycle.
	slotEpoch, err := e.epochProvider.EpochForSlot(slot)
	elapsed := e.countObservedSlot(slot, schedules, slotEpoch, err == nil)

	if elapsed > 0 {
		m.scheduledSlotsElapsed.Add(float64(elapsed))
	}
	e.publishScheduleGauges()
}

// countObservedSlot updates the observation for slot under obsMu and returns
// how many scheduled leader slots it newly reached. slotEpoch is the epoch of
// slot when epochKnown is set.
func (e *Election) countObservedSlot(
	slot uint64,
	schedules map[uint64]*Schedule,
	slotEpoch uint64,
	epochKnown bool,
) uint64 {
	e.obsMu.Lock()
	defer e.obsMu.Unlock()
	obs := &e.obs
	if !obs.started {
		obs.started = true
		obs.floor = slot
		obs.last = slot
		obs.counted = make(map[uint64]uint64)
	}
	obs.last = max(obs.last, slot)
	e.gaugeVersion.Add(1)
	var elapsed uint64
	for epoch, schedule := range schedules {
		if epoch < obs.closed {
			continue
		}
		from := obs.floor
		if done, ok := obs.counted[epoch]; ok {
			if done >= slot {
				continue
			}
			// A reading behind the floor leaves done below it.
			from = max(from, done+1)
		}
		elapsed += schedule.countLeaderSlotsBetween(from, slot)
		obs.counted[epoch] = slot
	}
	if epochKnown && slotEpoch >= maxCachedSchedules {
		// Close the epochs older than the schedule cache's window and drop
		// their entries. The cache prunes relative to the newest schedule it
		// stored, not to the slot clock, so it can still hold a closed
		// epoch's schedule when no newer one could be produced.
		obs.closed = max(obs.closed, slotEpoch-maxCachedSchedules+1)
		for epoch := range obs.counted {
			if epoch < obs.closed {
				delete(obs.counted, epoch)
			}
		}
	}
	return elapsed
}

// observedLast returns whether the slot clock has been read and its highest
// reading.
func (e *Election) observedLast() (bool, uint64) {
	e.obsMu.Lock()
	defer e.obsMu.Unlock()
	return e.obs.started, e.obs.last
}

// gaugeReading is what a publisher worked out, without holding gaugeMu, to
// describe the slot clock's current state. version is the gaugeVersion it was
// taken at.
type gaugeReading struct {
	version  uint64
	epoch    uint64
	observed bool
	schedule *Schedule
	next     uint64
}

// readGauges resolves everything the gauges show. Every call into the epoch
// provider happens here, before gaugeMu is taken: a slow provider delays only
// its own publisher, and a panic out of it leaves no lock held.
func (e *Election) readGauges() gaugeReading {
	// The version is read first, so any change the reading below could have
	// missed is a change of the version.
	r := gaugeReading{version: e.gaugeVersion.Load()}
	var lastSlot uint64
	r.observed, lastSlot = e.observedLast()
	r.epoch = e.epochProvider.CurrentEpoch()
	if r.observed {
		if epoch, err := e.epochProvider.EpochForSlot(lastSlot); err == nil {
			r.epoch = epoch
		}
	}
	e.mu.RLock()
	r.schedule = e.schedules[r.epoch]
	e.mu.RUnlock()
	if r.observed {
		r.next, _ = e.NextLeaderSlot(lastSlot + 1)
	}
	return r
}

// publishScheduleGauges sets the current-epoch schedule gauges from the
// cached schedule of the current epoch, when there is one, and the
// next-leader-slot gauge when the slot clock has been read. The schedule
// gauges keep their last values until the current epoch's schedule is cached.
//
// ObserveSlot, the epoch transition and the background schedule store all
// publish, so a reading taken while another publisher worked can be older than
// what that publisher set. gaugeVersion changes with every slot reading,
// every cached schedule and every epoch transition, and the gauges are set
// under gaugeMu only if it still holds the value the reading started at;
// otherwise the publisher starts over from a fresh reading.
func (e *Election) publishScheduleGauges() {
	m := e.metrics
	if m == nil {
		return
	}
	for {
		if e.setScheduleGauges(m, e.readGauges()) {
			return
		}
	}
}

// setScheduleGauges sets the gauges from r and reports false, setting
// nothing, when something r depends on has changed since it was read. It
// calls nothing outside this package.
func (e *Election) setScheduleGauges(
	m *electionMetrics,
	r gaugeReading,
) bool {
	e.gaugeMu.Lock()
	defer e.gaugeMu.Unlock()
	if e.gaugeVersion.Load() != r.version {
		return false
	}
	if r.schedule != nil {
		m.scheduleEpoch.Set(float64(r.epoch))
		m.scheduleLeaderSlots.Set(float64(r.schedule.SlotCount()))
	}
	if r.observed {
		m.nextLeaderSlot.Set(float64(r.next))
	}
	return true
}
