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

	"github.com/stretchr/testify/require"
)

// A Leios closure registration takes effect at its context slot but is not in
// the ledger before the slot it is applied at, so the registration at a slot
// between the two is the earlier one, as a rollback to that slot would leave
// it. The scenario store's pool_current_state horizon is slot 3,000: the
// cases cover the history ranking below it, the stored rows above it, and a
// row whose only kept registration below the horizon is such a closure.
// GetPoolRegistrationsAtSlot keeps the effective-slot selection.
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
					w.pools, slot, nil,
				)
				require.NoError(t, err)
				require.Len(t, regs, 1, "slot %d", slot)
				require.Equal(t, want, regs[0].AddedSlot, "slot %d", slot)
				history, err := w.store.getPoolRegistrationsAtSlotFromHistory(
					w.pools, slot, true, nil,
				)
				require.NoError(t, err)
				require.Equal(t, registrationIDs(history), registrationIDs(regs),
					"slot %d", slot)
			}

			regs, err := w.store.GetPoolRegistrationsAtSlot(
				w.pools, tc.query, nil,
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
