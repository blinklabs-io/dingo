// Copyright 2026 Blink Labs Software
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package snapshot

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

const autoVoteEpochLength = 300

// seedAutoVoteReregistration registers pool at slot with a reward account that
// has no default vote, and re-registers it at reregistered with one delegated
// to drepType.
func seedAutoVoteReregistration(
	t *testing.T,
	db *database.Database,
	pool []byte,
	slot, reregistered, drepType uint64,
) {
	t.Helper()
	ctx := context.Background()
	accountA := bytes.Repeat([]byte{0x0a}, 28)
	accountB := bytes.Repeat([]byte{0x0b}, 28)
	seedPoolAndDelegationsWithRewardAccount(
		t, db, pool, accountA, []markerDelegation{{
			stakingKey:  bytes.Repeat([]byte{0xd1}, 28),
			utxoAmounts: []types.Uint64{75_000_000},
		}}, slot,
	)
	require.NoError(t, db.CreateAccount(ctx, nil, &models.Account{
		StakingKey: accountA, AddedSlot: slot, Active: true,
	}))
	require.NoError(t, db.CreateAccount(ctx, nil, &models.Account{
		StakingKey: accountB, AddedSlot: slot, Active: true, DrepType: drepType,
	}))
	require.NoError(t, db.ImportPool(ctx, nil,
		&models.Pool{
			PoolKeyHash: pool, VrfKeyHash: make([]byte, 32),
			RewardAccount: accountB,
		},
		&models.PoolRegistration{
			PoolKeyHash: pool, VrfKeyHash: make([]byte, 32),
			RewardAccount: accountB, AddedSlot: reregistered,
		},
	))
}

// TestBoundaryAutoVoteUsesRegistrationByEra re-registers a pool in epoch 1 with
// a reward account whose DRep delegation gives it a default vote. A Dijkstra
// boundary freezes the votes before POOLUPDATE, so the mark of epoch 2 holds
// the active account's vote and the mark of epoch 3 the new one's. Conway
// freezes them after POOLREAP adopted the re-registration. The boundary into
// Dijkstra already runs the Dijkstra rules. RATIFY's rows are read before the
// new epoch's row exists and the stored ones after, from an event without the
// era, and both must hold the same vote.
func TestBoundaryAutoVoteUsesRegistrationByEra(t *testing.T) {
	t.Parallel()
	conway, dijkstra := eras.ConwayEraDesc.Id, eras.DijkstraEraDesc.Id
	none := models.PoolRewardAccountAutoVoteNone
	for _, tc := range []struct {
		name         string
		ended, eraID uint
		drepType     uint64
		want         [2]uint8
	}{
		{
			"dijkstra abstain", dijkstra, dijkstra,
			models.DrepTypeAlwaysAbstain,
			[2]uint8{none, models.PoolRewardAccountAutoVoteAbstain},
		},
		{
			"dijkstra no confidence", dijkstra, dijkstra,
			models.DrepTypeAlwaysNoConfidence,
			[2]uint8{none, models.PoolRewardAccountAutoVoteNoConfidence},
		},
		{
			"conway into dijkstra", conway, dijkstra,
			models.DrepTypeAlwaysAbstain,
			[2]uint8{none, models.PoolRewardAccountAutoVoteAbstain},
		},
		{
			"conway abstain", conway, conway,
			models.DrepTypeAlwaysAbstain,
			[2]uint8{
				models.PoolRewardAccountAutoVoteAbstain,
				models.PoolRewardAccountAutoVoteAbstain,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := setupTestDB(t)
			for epoch := range uint64(2) {
				seedEpochRow(
					t, db, nil, epoch*autoVoteEpochLength, epoch,
					autoVoteEpochLength, tc.ended,
				)
			}
			pool := bytes.Repeat([]byte{0xb1}, 28)
			seedAutoVoteReregistration(
				t, db, pool, 10, autoVoteEpochLength+50, tc.drepType,
			)
			bus := event.NewEventBus(nil, nil)
			t.Cleanup(bus.Close)
			mgr := NewManager(dbadapter.New(db), bus, nil)
			for i, want := range tc.want {
				newEpoch := uint64(i) + 2
				boundary := newEpoch * autoVoteEpochLength
				evt := event.EpochTransitionEvent{
					PreviousEpoch: newEpoch - 1,
					NewEpoch:      newEpoch,
					BoundarySlot:  boundary,
					SnapshotSlot:  boundary - 1,
				}
				txn := db.Transaction(ctx, true)
				rows, err := mgr.CurrentBoundarySPOStakeRows(
					ctx, txn, evt, tc.eraID,
				)
				require.NoError(t, err)
				require.Len(t, rows, 1)
				require.True(t, rows[0].RewardAccountAutoVoteResolved)
				require.Equal(t, want, rows[0].RewardAccountAutoVote,
					"RATIFY's row of epoch %d", newEpoch)

				seedEpochRow(
					t,
					db,
					txn,
					boundary,
					newEpoch,
					autoVoteEpochLength,
					tc.eraID,
				)
				evt.EpochNonce = []byte{0x0a}
				require.NoError(
					t,
					mgr.CaptureEpochBoundarySnapshot(ctx, txn, evt),
				)
				if inputs, ok := mgr.TakeDeferredRewardStakeInputs(txn); ok {
					require.NoError(t, inputs.Write(txn))
				}
				require.NoError(t, txn.Commit())
				stored, err := db.Metadata().GetPoolStakeSnapshot(
					newEpoch, "mark", pool, nil,
				)
				require.NoError(t, err)
				require.NotNil(t, stored)
				require.True(t, stored.RewardAccountAutoVoteResolved)
				require.Equal(t, want, stored.RewardAccountAutoVote,
					"the stored row of epoch %d", newEpoch)
			}
		})
	}
}

// TestDijkstraSeedCaptureResolvesImportedPool: the capture that seeds the
// current epoch after a Mithril import crosses no boundary, and an imported
// pool has no registration before the import slot. Its vote comes from the
// imported registration.
func TestDijkstraSeedCaptureResolvesImportedPool(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := setupTestDB(t)
	seedEpochRow(
		t, db, nil, 5*autoVoteEpochLength, 5, autoVoteEpochLength,
		eras.DijkstraEraDesc.Id,
	)
	pool := bytes.Repeat([]byte{0xb2}, 28)
	account := bytes.Repeat([]byte{0x0c}, 28)
	slot := uint64(5*autoVoteEpochLength + 20)
	seedPoolAndDelegationsWithRewardAccount(
		t, db, pool, account, []markerDelegation{{
			stakingKey:  bytes.Repeat([]byte{0xd2}, 28),
			utxoAmounts: []types.Uint64{1_000_000},
		}}, slot,
	)
	require.NoError(t, db.CreateAccount(ctx, nil, &models.Account{
		StakingKey: account, AddedSlot: slot, Active: true,
		DrepType: models.DrepTypeAlwaysAbstain,
	}))
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	mgr := NewManager(dbadapter.New(db), bus, nil)
	distribution, err := mgr.calculateSnapshotDistribution(ctx, slot, 0, 0)
	require.NoError(t, err)
	require.NoError(t, mgr.saveSnapshot(
		ctx, 5, "mark", distribution,
		event.EpochTransitionEvent{NewEpoch: 5}, true, false,
	))
	stored, err := db.Metadata().GetPoolStakeSnapshot(5, "mark", pool, nil)
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.True(t, stored.RewardAccountAutoVoteResolved)
	require.Equal(t, models.PoolRewardAccountAutoVoteAbstain,
		stored.RewardAccountAutoVote)
}
