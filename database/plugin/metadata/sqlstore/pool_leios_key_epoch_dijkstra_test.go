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

	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// dijkstraLeiosKeyEpochs records count Dijkstra epoch rows of
// depositHeldEpochLength slots each.
func dijkstraLeiosKeyEpochs(t *testing.T, store *Store, count uint64) {
	t.Helper()
	for epoch := range count {
		require.NoError(t, store.SetEpoch(
			epoch*depositHeldEpochLength,
			epoch,
			nil, nil, nil, nil,
			gdijkstra.EraIdDijkstra,
			1,
			depositHeldEpochLength,
			nil,
		))
	}
}

// Dijkstra runs POOLUPDATE after SNAP, so a rotated key is first captured by
// the Mark snapshot of the boundary after its adoption: two epochs after the
// re-registration's transaction, matching the ledger's stamp. A fresh
// registration and an unchanged key are not rotations.
func TestPoolLeiosKeyEpochDijkstraRotatedKeyTakesFirstMarkSnapshot(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	dijkstraLeiosKeyEpochs(t, store, 12)
	pool := depositHeldPoolKey(0xe1)

	writeDepositHeldCert(t, store, 2_100, 0, leiosKeyEpochCert(pool, 0x11, 0x21), 500)
	writeDepositHeldCert(t, store, 5_100, 0, leiosKeyEpochCert(pool, 0x12, 0x22), 0)
	writeDepositHeldCert(t, store, 8_100, 0, leiosKeyEpochCert(pool, 0x12, 0x22), 0)

	requireLeiosKeyEpoch(t, store, pool, 2_100, 2)
	requireLeiosKeyEpoch(t, store, pool, 5_100, 7)
	requireLeiosKeyEpoch(t, store, pool, 8_100, 7)
}

// A Dijkstra snapshot's staged key is adopted at the boundary after the import
// and first captured one boundary later.
func TestPoolLeiosKeyEpochDijkstraSnapshotStagedKeyTakesFirstMarkSnapshot(t *testing.T) {
	t.Parallel()
	store := newDepositHeldStore(t)
	dijkstraLeiosKeyEpochs(t, store, 12)
	pool := depositHeldPoolKey(0xe2)

	importLeiosKeyPoolStaged(t, store, pool, 4_050, 0x11, 2, 0x12)
	writeDepositHeldCert(t, store, 7_100, 0, leiosKeyEpochCert(pool, 0x12, 0x22), 0)

	staged := leiosKeyEpochsInOrder(t, store, pool)
	require.Equal(t, int64(6), staged[len(staged)-1])
}
