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
package ledger

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/stretchr/testify/require"
)

// TestApplyPoolRetirements_ReregisteredRewardAccountByEra is the refund of a
// pool that re-registered with another reward account in the epoch it retires
// at the end of, over the LedgerDB set. Dijkstra refunds the account in effect
// in that epoch, Conway the one its reap adopts first.
func TestApplyPoolRetirements_ReregisteredRewardAccountByEra(t *testing.T) {
	t.Parallel()
	const (
		deposit    = uint64(500)
		epochStart = uint64(1_000)
		boundary   = uint64(2_000)
		newEpoch   = uint64(6)
		treasury   = uint64(1_000)
	)
	pool, accountA, accountB := reapCred28(
		0xaa,
	), reapCred28(
		0x0a,
	), reapCred28(
		0x0b,
	)
	for _, tc := range []struct {
		name         string
		eraID        uint
		registered   uint64
		reregistered uint64
		aInactive    bool
		wantA, wantB uint64
		wantTreasury uint64
	}{
		{
			name: "dijkstra refunds the active account", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart + 100, wantA: deposit, wantTreasury: treasury,
		},
		{
			name: "dijkstra active account deregistered", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart + 100, aInactive: true,
			wantTreasury: treasury + deposit,
		},
		{
			name: "dijkstra re-registration adopted before", eraID: eras.DijkstraEraDesc.Id,
			reregistered: epochStart - 1, wantB: deposit, wantTreasury: treasury,
		},
		{
			name: "dijkstra registered in the ended epoch", eraID: eras.DijkstraEraDesc.Id,
			registered: epochStart + 50, reregistered: epochStart + 100,
			wantA: deposit, wantTreasury: treasury,
		},
		{
			// An import stamps the parameters in force and the staged ones
			// with its own slot, told apart by registration index.
			name: "dijkstra imported with a staged re-registration", eraID: eras.DijkstraEraDesc.Id,
			registered: epochStart + 50, reregistered: epochStart + 50,
			wantA: deposit, wantTreasury: treasury,
		},
		{
			name: "conway refunds the adopted account", eraID: eras.ConwayEraDesc.Id,
			reregistered: epochStart + 100, wantB: deposit, wantTreasury: treasury,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ls, db, _ := newPoolreapTestLedger(t)
			ctx := context.Background()
			registration := func(slot uint64, account []byte) *models.PoolRegistration {
				return &models.PoolRegistration{
					PoolKeyHash: pool, VrfKeyHash: make([]byte, 32),
					RewardAccount: account, AddedSlot: slot,
				}
			}
			registered := tc.registered
			if registered == 0 {
				registered = 100
			}
			require.NoError(t, fxImportPool(
				t, db, ctx, nil,
				&models.Pool{PoolKeyHash: pool},
				registration(registered, accountA),
			))
			fxPoolDeposit(t, db, pool, registered, deposit)
			staged := registration(tc.reregistered, accountB)
			staged.RegistrationIndex = 1
			fxReregisterPool(t, db, staged)
			fxRetirePool(t, db, pool, newEpoch, epochStart+200)
			for _, account := range []models.Account{
				{StakingKey: accountA, Active: !tc.aInactive},
				{StakingKey: accountB, Active: true},
			} {
				require.NoError(t, seedCreateAccount(t, db, ctx, nil, &account))
			}
			require.NoError(t, seedDB(t, db).SetEpoch(
				epochStart, newEpoch-1, nil, nil, nil, nil,
				tc.eraID, 1, uint(boundary-epochStart), nil,
			))
			require.NoError(t, seedDB(t, db).SetNetworkState(
				treasury, 5_000, 50, nil,
			))

			fxReapBlockInEra(t, ls, newEpoch, boundary, tc.eraID)

			require.Equal(t, tc.wantA,
				uint64(reapAccount(t, db, accountA).Reward), "account A")
			require.Equal(t, tc.wantB,
				uint64(reapAccount(t, db, accountB).Reward), "account B")
			got, _, _ := fxNetworkState(t, db)
			require.Equal(t, tc.wantTreasury, got, "treasury")
		})
	}
}

// TestApplyPoolRetirements_DijkstraNeedsEndedEpoch: without the ended epoch's
// row the registration in effect cannot be told from one waiting for the
// boundary, so the reap fails instead of refunding the latest.
func TestApplyPoolRetirements_DijkstraNeedsEndedEpoch(t *testing.T) {
	t.Parallel()
	ls, db, _ := newPoolreapTestLedger(t)
	fxRetiringPool(
		t, db, reapCred28(0xaa), reapCred28(0x0a), 500, 100, 6, 200,
	)
	txn := ls.ledgerDB().Begin(t.Context(), true)
	defer txn.Release()
	require.ErrorContains(t, ls.engine().ApplyPoolReapRefunds(
		t.Context(), txn, 6, 2_000, eras.DijkstraEraDesc.Id,
	), "ended epoch 5 not found")
}

// TestSetBoundaryAutoVoteRegistrationByEra runs two boundaries over the
// LedgerDB set after a pool re-registered in epoch 0 with a reward account
// that always abstains. In Dijkstra order the reap has already promoted the
// set's pool state when SNAP freezes the votes, and the first boundary must
// still freeze the vote of the account in effect in epoch 0. Conway freezes
// the adopted account's vote at the first boundary.
func TestSetBoundaryAutoVoteRegistrationByEra(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		eraID uint
		want  [2]uint8
	}{
		{"dijkstra", eras.DijkstraEraDesc.Id, [2]uint8{
			models.PoolRewardAccountAutoVoteNone,
			models.PoolRewardAccountAutoVoteAbstain,
		}},
		{"conway", eras.ConwayEraDesc.Id, [2]uint8{
			models.PoolRewardAccountAutoVoteAbstain,
			models.PoolRewardAccountAutoVoteAbstain,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			h := newStakeCaptureHarness(t, false)
			require.NoError(t, seedDB(t, h.db).SetEpoch(
				0, 0, nil, nil, nil, nil, tc.eraID, 1,
				stakeCaptureEpochSlots, nil,
			))
			abstaining := h.account("ownerA2", nil, 0, true)
			abstaining.DrepType = models.DrepTypeAlwaysAbstain
			h.block(20, []models.Account{
				h.account("ownerA", h.poolA, 0, true), abstaining,
				h.account("d1", h.poolA, 1_000_000, true),
			}, nil)
			fxReregisterPool(t, h.db, h.registration(h.poolA, 50, "ownerA2"))

			for i, want := range tc.want {
				epoch := uint64(i) + 1
				slot := epoch * stakeCaptureEpochSlots
				evt := event.EpochTransitionEvent{
					PreviousEpoch: epoch - 1,
					NewEpoch:      epoch,
					BoundarySlot:  slot,
					SnapshotSlot:  slot - 1,
				}
				snapEvt := evt
				snapEvt.IncomingEraID = &tc.eraID
				persistEvt := evt
				persistEvt.EpochNonce = []byte{0x0a}
				reap := func(txn ledgerdb.Txn) {
					require.NoError(t, h.ls.engine().ApplyPoolRetirements(
						ctx, txn, epoch, slot, tc.eraID,
					))
				}
				dijkstra := tc.eraID == eras.DijkstraEraDesc.Id
				txn := h.db.Transaction(ctx, true)
				if dijkstra {
					reap(txn)
				}
				require.NoError(t, h.mgr.ComputeEpochBoundarySnapshot(
					ctx, txn, snapEvt,
				))
				rows, err := h.mgr.CurrentBoundarySPOStakeRows(
					ctx, txn, evt, tc.eraID,
				)
				require.NoError(t, err)
				requireAutoVote(
					t,
					rows,
					h.poolA,
					want,
					"RATIFY, epoch %d",
					epoch,
				)
				if !dijkstra {
					reap(txn)
				}
				require.NoError(t, h.ls.ledgerDB().SetEpoch(
					slot, epoch, nil, nil, nil, nil, tc.eraID, 1,
					stakeCaptureEpochSlots, txn,
				))
				require.NoError(t, h.mgr.CaptureEpochBoundarySnapshot(
					ctx, txn, persistEvt,
				))
				require.NoError(t, txn.Commit())
				stored, err := h.ls.ledgerDB().GetPoolStakeSnapshotsByEpoch(
					epoch, "mark", nil,
				)
				require.NoError(t, err)
				requireAutoVote(
					t,
					stored,
					h.poolA,
					want,
					"stored, epoch %d",
					epoch,
				)
			}
		})
	}
}

func requireAutoVote(
	t *testing.T,
	rows []*models.PoolStakeSnapshot,
	pool []byte,
	want uint8,
	msg string,
	args ...any,
) {
	t.Helper()
	for _, row := range rows {
		if bytes.Equal(row.PoolKeyHash, pool) {
			require.True(t, row.RewardAccountAutoVoteResolved, "resolved")
			require.Equalf(t, want, row.RewardAccountAutoVote, msg, args...)
			return
		}
	}
	require.Fail(t, "the mark has no row for the pool")
}
