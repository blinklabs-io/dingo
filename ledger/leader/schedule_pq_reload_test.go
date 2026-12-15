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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// At an epoch boundary the election replaces the schedule precomputed for the
// new epoch with the copy loaded from the store, which holds no VRF proofs.
// The proofs must survive the swap, or every slot of the epoch is proved
// in-slot.
func TestCacheScheduleKeepsPrecomputedVRFProofs(t *testing.T) {
	t.Parallel()
	e := &Election{running: true, schedules: make(map[uint64]*Schedule)}
	input := []byte("vrf input for slot 205")
	computed := &Schedule{Epoch: 1, LeaderSlots: []uint64{205}}
	computed.addVRFProof(205, PrecomputedVRF{Input: input, Proof: []byte("proof"), Output: []byte("output")})
	require.True(t, e.cacheSchedule(1, computed, 0))

	loaded := &Schedule{Epoch: 1, LeaderSlots: []uint64{205}}
	require.True(t, e.cacheSchedule(1, loaded, 0))

	proof, output, ok := e.schedules[1].PrecomputedVRF(205, input)
	require.True(t, ok, "the precomputed proof survives a reload from the store")
	require.Equal(t, []byte("proof"), proof)
	require.Equal(t, []byte("output"), output)
}

func TestCacheScheduleDropsProofsForSlotsNoLongerLed(t *testing.T) {
	t.Parallel()
	e := &Election{running: true, schedules: make(map[uint64]*Schedule)}
	input := []byte("vrf input for slot 205")
	computed := &Schedule{Epoch: 1, LeaderSlots: []uint64{205}}
	computed.addVRFProof(205, PrecomputedVRF{Input: input, Proof: []byte("proof"), Output: []byte("output")})
	require.True(t, e.cacheSchedule(1, computed, 0))

	loaded := &Schedule{Epoch: 1, LeaderSlots: []uint64{206}}
	require.True(t, e.cacheSchedule(1, loaded, 0))

	_, _, ok := e.schedules[1].PrecomputedVRF(205, input)
	require.False(t, ok, "a slot the new schedule does not lead keeps no proof")
}

// A rollback drops the cached future schedules before the stored copy is
// reloaded, so the proofs must outlive the schedule that carried them.
func TestCacheScheduleKeepsProofsAcrossInvalidation(t *testing.T) {
	t.Parallel()
	e := &Election{running: true, schedules: make(map[uint64]*Schedule)}
	input := []byte("vrf input for slot 205")
	computed := &Schedule{Epoch: 1, LeaderSlots: []uint64{205}}
	computed.addVRFProof(205, PrecomputedVRF{Input: input, Proof: []byte("proof"), Output: []byte("output")})
	require.True(t, e.cacheSchedule(1, computed, 0))

	e.invalidatePraosFutureSchedules(0)
	require.Nil(t, e.schedules[1])

	loaded := &Schedule{Epoch: 1, LeaderSlots: []uint64{205}}
	require.True(t, e.cacheSchedule(1, loaded, e.scheduleGeneration))
	_, _, ok := e.schedules[1].PrecomputedVRF(205, input)
	require.True(t, ok, "the proof survives the rollback invalidation")
}
