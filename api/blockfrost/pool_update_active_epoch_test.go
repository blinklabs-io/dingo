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

package blockfrost

import (
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/stretchr/testify/assert"
)

// db-sync activates a pool registration two epochs on when the pool is not
// registered at the time, and an update of a registered pool three epochs on.
// A retirement that has taken effect makes the next registration a new one; a
// pending retirement does not.
func TestPoolRegistrationActiveEpoch(t *testing.T) {
	t.Parallel()
	pool := &models.Pool{
		Registration: []models.PoolRegistration{
			{AddedSlot: 100}, {AddedSlot: 200}, {AddedSlot: 400},
			{AddedSlot: 600},
		},
		Retirement: []models.PoolRetirement{
			// Pending when re-registered at 400, which cancels it.
			{AddedSlot: 300, Epoch: 9},
			// Effective from epoch 7, before the registration at 600.
			{AddedSlot: 500, Epoch: 7},
		},
	}
	for _, tc := range []struct {
		name  string
		slot  uint64
		epoch uint64
		want  uint64
	}{
		{"first registration", 100, 1, 3},
		{"update", 200, 2, 5},
		{"re-registration cancelling a pending retirement", 400, 5, 8},
		{"registration after the pool retired", 600, 8, 10},
	} {
		assert.Equal(
			t, tc.want, poolRegistrationActiveEpoch(pool, tc.slot, tc.epoch),
			tc.name,
		)
	}
	assert.Equal(t, uint64(3), poolRegistrationActiveEpoch(nil, 100, 1))

	// A retirement effective between two registrations ends only the older
	// one, so a certificate after the newer one is an update.
	reRegistered := &models.Pool{
		Registration: []models.PoolRegistration{
			{AddedSlot: 10}, {AddedSlot: 30},
		},
		Retirement: []models.PoolRetirement{{AddedSlot: 20, Epoch: 1}},
	}
	assert.Equal(t, uint64(7), poolRegistrationActiveEpoch(reRegistered, 40, 4))
}
