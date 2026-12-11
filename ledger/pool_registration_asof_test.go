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
	"math"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/require"
)

// A Leios closure applied at slot 110 with context slot 100 takes effect at
// 100, but the ledger as of slot 105 has not applied it: the registration as
// of 105 is the earlier one, as a rollback to 105 would leave it.
func TestLatestPoolRegistrationAtSkipsClosureAppliedLater(t *testing.T) {
	t.Parallel()
	events := []PoolEvent{
		{
			Slot:         50,
			Registration: &models.PoolRegistration{VrfKeyHash: []byte{0x0a}},
		},
		{
			Slot:          110,
			EffectiveSlot: 100,
			Registration:  &models.PoolRegistration{VrfKeyHash: []byte{0x0b}},
		},
	}
	for _, tc := range []struct {
		slot      uint64
		vrf       []byte
		addedSlot uint64
	}{
		{slot: 49},
		{slot: 100, vrf: []byte{0x0a}, addedSlot: 50},
		{slot: 105, vrf: []byte{0x0a}, addedSlot: 50},
		{slot: 110, vrf: []byte{0x0b}, addedSlot: 100},
	} {
		reg := latestPoolRegistrationEffectiveAt(events, tc.slot)
		if tc.vrf == nil {
			require.Nil(t, reg, "slot %d", tc.slot)
			continue
		}
		require.NotNil(t, reg, "slot %d", tc.slot)
		require.Equal(t, tc.vrf, reg.VrfKeyHash, "slot %d", tc.slot)
		require.Equal(t, tc.addedSlot, reg.AddedSlot, "slot %d", tc.slot)
	}
}

// The active pools as of slot 105 leave out a pool whose only registration is
// a closure applied at 110 with context slot 100, and keep a pool whose
// closure retirement, for an epoch already started, is applied at 110 with
// context slot 100. The boundary read keeps the effective-slot selection.
func TestPoolActiveAtSkipsClosureAppliedLater(t *testing.T) {
	t.Parallel()
	registered := []PoolEvent{{
		Slot:          110,
		EffectiveSlot: 100,
		Registration:  &models.PoolRegistration{},
	}}
	retired := []PoolEvent{
		{Slot: 50, Registration: &models.PoolRegistration{}},
		{Slot: 110, EffectiveSlot: 100, RetiringEpoch: 1},
	}
	for _, tc := range []struct {
		name            string
		events          []PoolEvent
		slot            uint64
		applied, active bool
	}{
		{"registered_applied", registered, 105, true, false},
		{"registered_effective", registered, 105, false, true},
		{"registered_after_apply", registered, 110, true, true},
		{"retired_applied", retired, 105, true, true},
		{"retired_effective", retired, 105, false, false},
		{"retired_after_apply", retired, 110, true, false},
	} {
		require.Equal(t, tc.active,
			poolActiveEffectiveAt(tc.events, tc.slot, 2, tc.applied), tc.name)
	}
}

// The registration selected for an epoch as of slot 105 leaves out a Leios
// closure applied at 110 with context slot 100, both as the fresh
// registration of a pool it first registers and as the newest registration or
// retirement before the epoch. The epoch boundary read, with no applied
// bound, keeps the effective-slot selection.
func TestEffectivePoolRegistrationSkipsClosureAppliedLater(t *testing.T) {
	t.Parallel()
	earlier := PoolEvent{
		Slot:         50,
		Registration: &models.PoolRegistration{VrfKeyHash: []byte{0x0a}},
	}
	closureReg := PoolEvent{
		Slot:          110,
		EffectiveSlot: 100,
		Registration:  &models.PoolRegistration{VrfKeyHash: []byte{0x0b}},
	}
	closureRet := PoolEvent{Slot: 110, EffectiveSlot: 100, RetiringEpoch: 1}
	for _, tc := range []struct {
		name       string
		events     []PoolEvent
		epochStart uint64
		applied    uint64
		vrf        []byte
	}{
		{"fresh_applied", []PoolEvent{closureReg}, 100, 105, nil},
		{"fresh_effective", []PoolEvent{closureReg}, 100, math.MaxUint64, []byte{0x0b}},
		{"fresh_after_apply", []PoolEvent{closureReg}, 100, 110, []byte{0x0b}},
		{"pre_epoch_applied", []PoolEvent{earlier, closureReg}, 103, 105, []byte{0x0a}},
		{"pre_epoch_effective", []PoolEvent{earlier, closureReg}, 103, math.MaxUint64, []byte{0x0b}},
		{"retired_applied", []PoolEvent{earlier, closureRet}, 103, 105, []byte{0x0a}},
		{"retired_effective", []PoolEvent{earlier, closureRet}, 103, math.MaxUint64, nil},
	} {
		reg := effectivePoolRegistration(
			tc.events,
			tc.epochStart,
			1,
			105,
			tc.applied,
		)
		if tc.vrf == nil {
			require.Nil(t, reg, tc.name)
			continue
		}
		require.NotNil(t, reg, tc.name)
		require.Equal(t, tc.vrf, reg.VrfKeyHash, tc.name)
	}
}
