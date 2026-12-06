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
	"github.com/blinklabs-io/dingo/database/types"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// The store's pool carries only its latest registration. For an update that
// is the update itself, so the active epoch must come from the registration
// in effect before the certificate, read from the store's history.
func TestPoolRegistrationsBeforeReadsStoreHistory(t *testing.T) {
	t.Parallel()
	fx := newEpochFixture(t)
	db := fx.adapter.db()
	importAt := func(slot uint64) {
		pool := &models.Pool{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    bytes32of(32, 0x77),
			RewardAccount: bytes32of(28, 0x66),
			Pledge:        types.Uint64(1),
			Cost:          types.Uint64(2),
		}
		require.NoError(t, db.Metadata().ImportPool(pool, &models.PoolRegistration{
			PoolKeyHash:   fx.poolA,
			VrfKeyHash:    pool.VrfKeyHash,
			RewardAccount: pool.RewardAccount,
			Pledge:        pool.Pledge,
			Cost:          pool.Cost,
			AddedSlot:     slot,
		}, nil))
	}
	importAt(10)
	importAt(500)

	operator := lcommon.PoolKeyHash(lcommon.NewBlake2b224(fx.poolA))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	latest, err := db.GetPool(t.Context(), operator, true, txn)
	require.NoError(t, err)

	update, err := poolRegistrationsBefore(db, txn, latest, operator, 500)
	require.NoError(t, err)
	require.Equal(t, uint64(8), poolRegistrationActiveEpoch(update, 500, 5))

	first, err := poolRegistrationsBefore(db, txn, latest, operator, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(3), poolRegistrationActiveEpoch(first, 10, 1))
}
