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

package sqlstore

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// A Leios closure registration takes effect at its context slot but is not in
// the ledger before the slot it is applied at, so the registration at a slot
// between the two is the earlier one, as a rollback to that slot would leave
// it. The scenario store's pool_current_state horizon is slot 3,000: the
// cases cover the history ranking below it, the stored rows above it, and a
// row whose only kept registration below the horizon is such a closure.
// noAppliedBound keeps the effective-slot selection.
func TestPoolRegistrationsAppliedAtSlotExcludeClosureAppliedLater(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                      string
		seed                      byte
		earlier, applied, ctxSlot uint64
		query                     uint64
	}{
		{"history", 0xc1, 1_000, 2_000, 1_500, 1_800},
		{"current_state", 0xc2, 3_100, 3_500, 3_200, 3_300},
		{"closure_below_horizon", 0xc3, 1_000, 3_500, 2_000, 3_200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newPoolCurrentScenario(t, tc.seed)
			pool := w.pools[0]
			w.apply(tc.earlier, 0, depositHeldRegistration(pool), nil)
			ctxSlot := tc.ctxSlot
			w.apply(tc.applied, 0, depositHeldRegistration(pool), &ctxSlot)

			for _, slot := range []uint64{tc.query, tc.applied} {
				want := tc.earlier
				if slot >= tc.applied {
					want = tc.ctxSlot
				}
				regs, err := w.store.GetPoolRegistrationsAppliedAtSlot(
					w.pools, slot, slot, nil,
				)
				require.NoError(t, err)
				require.Len(t, regs, 1, "slot %d", slot)
				require.Equal(t, want, regs[0].AddedSlot, "slot %d", slot)
				history, err := w.store.getPoolRegistrationsAtSlotFromHistory(
					w.pools, slot, slot, nil,
				)
				require.NoError(t, err)
				require.Equal(t, registrationIDs(history), registrationIDs(regs),
					"slot %d", slot)
			}

			regs, err := w.store.GetPoolRegistrationsAppliedAtSlot(
				w.pools, tc.query, noAppliedBound, nil,
			)
			require.NoError(t, err)
			require.Len(t, regs, 1)
			require.Equal(t, tc.ctxSlot, regs[0].AddedSlot)
		})
	}
}

// The active pools as of a slot between a Leios closure's context slot and
// the slot it was applied at leave out a pool the closure first registers and
// keep a pool the closure retires, as a rollback to that slot would leave
// them. GetActivePoolKeyHashesAtSlot keeps the effective-slot selection.
func TestActivePoolsAppliedAtSlotExcludeClosureAppliedLater(t *testing.T) {
	t.Parallel()
	w := newPoolCurrentScenario(t, 0xc4)
	retiring := w.pools[0]
	joining := depositHeldPoolKey(0xc5)
	w.apply(1_000, 0, depositHeldRegistration(retiring), nil)
	ctxSlot := uint64(1_500)
	w.apply(2_000, 0, depositHeldRetirement(retiring, 1), &ctxSlot)
	w.apply(2_000, 1, depositHeldRegistration(joining), &ctxSlot)

	active, err := w.store.GetActivePoolKeyHashesAppliedAtSlot(1_800, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{retiring.Bytes()}, active)
	active, err = w.store.GetActivePoolKeyHashesAppliedAtSlot(2_000, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{joining.Bytes()}, active)
	active, err = w.store.GetActivePoolKeyHashesAtSlot(1_800, nil)
	require.NoError(t, err)
	require.Equal(t, [][]byte{joining.Bytes()}, active)
}

// The registration a pinned pool-state query reads for an epoch leaves out a
// Leios closure applied after the snapshot slot, even when its context slot
// lies in the epoch's window or before the epoch: a rollback to the snapshot
// slot would not hold it. The scenario store's pool_current_state horizon is
// slot 3,000: the cases cover the history ranking below it, the stored rows
// above it, and a row whose only kept registration below the horizon is such
// a closure. GetPoolRegistrationsEffectiveForEpoch keeps the effective-slot
// selection the epoch boundary reads.
func TestPoolRegistrationsAppliedEffectiveForEpochExcludeClosureAppliedLater(
	t *testing.T,
) {
	t.Parallel()
	type event struct {
		applied, ctxSlot uint64 // ctxSlot 0: not a closure
		retireEpoch      uint64 // 0: a registration
	}
	for _, tc := range []struct {
		name                        string
		seed                        byte
		events                      []event
		epochStart, ended, snapshot uint64
		// wantEffective and wantApplied are the selected registration's
		// effective slot, 0 for none.
		wantEffective, wantApplied uint64
	}{
		{
			name: "fresh_history", seed: 0xd1,
			events:     []event{{applied: 2_500, ctxSlot: 1_200}},
			epochStart: 1_000, ended: 0, snapshot: 1_800,
			wantEffective: 1_200,
		},
		{
			name: "fresh_current_state", seed: 0xd2,
			events:     []event{{applied: 3_900, ctxSlot: 3_200}},
			epochStart: 3_000, ended: 2, snapshot: 3_500,
			wantEffective: 3_200,
		},
		{
			name: "pre_epoch_current_state", seed: 0xd3,
			events: []event{
				{applied: 3_050},
				{applied: 4_500, ctxSlot: 3_800},
			},
			epochStart: 4_000, ended: 3, snapshot: 4_200,
			wantEffective: 3_800, wantApplied: 3_050,
		},
		{
			name: "retirement_current_state", seed: 0xd4,
			events: []event{
				{applied: 3_050},
				{applied: 4_500, ctxSlot: 3_800, retireEpoch: 3},
			},
			epochStart: 4_000, ended: 3, snapshot: 4_200,
			wantApplied: 3_050,
		},
		{
			name: "closure_below_horizon", seed: 0xd5,
			events: []event{
				{applied: 1_000},
				{applied: 3_600, ctxSlot: 2_000},
			},
			epochStart: 3_000, ended: 2, snapshot: 3_300,
			wantEffective: 2_000, wantApplied: 1_000,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w := newPoolCurrentScenario(t, tc.seed)
			pool := w.pools[0]
			for _, e := range tc.events {
				var cert lcommon.Certificate = depositHeldRegistration(pool)
				if e.retireEpoch != 0 {
					cert = depositHeldRetirement(pool, e.retireEpoch)
				}
				var ctxSlot *uint64
				if e.ctxSlot != 0 {
					ctxSlot = &e.ctxSlot
				}
				w.apply(e.applied, 0, cert, ctxSlot)
			}
			selected := func(regs []models.PoolRegistration) uint64 {
				t.Helper()
				if len(regs) == 0 {
					return 0
				}
				require.Len(t, regs, 1)
				return regs[0].AddedSlot
			}

			regs, err := w.store.GetPoolRegistrationsEffectiveForEpoch(
				w.pools, tc.epochStart, tc.ended, tc.snapshot, nil,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantEffective, selected(regs), "effective")

			regs, err = w.store.GetPoolRegistrationsAppliedEffectiveForEpoch(
				w.pools, tc.epochStart, tc.ended, tc.snapshot, nil,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantApplied, selected(regs), "applied")
			history, err := w.store.getPoolRegistrationsEffectiveForEpochFromHistory(
				w.pools, tc.epochStart, tc.ended, tc.snapshot, tc.snapshot, nil,
			)
			require.NoError(t, err)
			require.Equal(t, registrationIDs(history), registrationIDs(regs))
		})
	}
}

// A pool update in a transaction at a slot counts as predecessors only the
// registrations and retirements applied by that slot: a Leios closure applied
// later, with a context slot before the update, was not in the ledger when the
// update applied.
func TestPoolRegistrationsAppliedAtSlotBoundsAppliedSlotSeparately(
	t *testing.T,
) {
	t.Parallel()
	w := newPoolCurrentScenario(t, 0xd6)
	pool := w.pools[0]
	w.apply(3_050, 0, depositHeldRegistration(pool), nil)
	ctxSlot := uint64(3_400)
	w.apply(3_800, 0, depositHeldRegistration(pool), &ctxSlot)
	w.apply(3_800, 1, depositHeldRetirement(pool, 9), &ctxSlot)

	for _, tc := range []struct {
		appliedSlot uint64
		want        uint64
		retirements int
	}{
		{appliedSlot: 3_600, want: 3_050},
		{appliedSlot: 3_800, want: 3_400, retirements: 1},
	} {
		regs, err := w.store.GetPoolRegistrationsAppliedAtSlot(
			w.pools, 3_599, tc.appliedSlot, nil,
		)
		require.NoError(t, err)
		require.Len(t, regs, 1, "applied by %d", tc.appliedSlot)
		require.Equal(t, tc.want, regs[0].AddedSlot, "applied by %d",
			tc.appliedSlot)
		history, err := w.store.getPoolRegistrationsAtSlotFromHistory(
			w.pools, 3_599, tc.appliedSlot, nil,
		)
		require.NoError(t, err)
		require.Equal(t, registrationIDs(history), registrationIDs(regs))

		stored, err := w.store.GetPool(pool, true, nil)
		require.NoError(t, err)
		retirements, err := w.store.GetPoolRetirementsBeforeSlot(
			stored.ID, 3_600, tc.appliedSlot, nil,
		)
		require.NoError(t, err)
		require.Len(t, retirements, tc.retirements, "applied by %d",
			tc.appliedSlot)
	}
}
