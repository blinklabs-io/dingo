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

package ledger_test

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/stretchr/testify/require"
)

// TestBoundaryStakeReadsCountAPoolTheBoundaryReaped requires the epoch-boundary
// stake reads of a snapshot slot to still count a pool whose retirement the
// boundary into the next epoch reaped, when the set holds that boundary but its
// tip is still at the snapshot slot: SNAP precedes POOLREAP, so the snapshot
// holds the pool and its delegators, and the pool keeps electing leaders for
// the epochs the snapshot serves.
func TestBoundaryStakeReadsCountAPoolTheBoundaryReaped(t *testing.T) {
	t.Parallel()
	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	h.scenario.ApplyBoundary()
	tip, _, err := h.set.Tip()
	require.NoError(t, err)
	require.LessOrEqual(t, tip.Slot, f.Slot, "the set's tip is at the snapshot slot")
	got := h.scenario.ReadBoundaryStake(f)
	require.ElementsMatch(t, [][]byte{f.Pool}, got.Active, "active pools")
	requireFixtureFigures(t, f, got)
}

// TestBoundaryStakeReadsCountAReapedPool is the
// reap scenario for a node whose metadata store holds no ledger state.
func TestBoundaryStakeReadsCountAReapedPool(
	t *testing.T,
) {
	t.Parallel()
	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	h.scenario.ApplyBoundary()
	reached, hide := h.scenario.HideStoreReads(boundaryStakeReads...)
	hide(true)
	got := h.scenario.ReadBoundaryStake(f)
	require.Zero(t, reached(), "a read reached the metadata store")
	require.ElementsMatch(t, [][]byte{f.Pool}, got.Active, "active pools")
	requireFixtureFigures(t, f, got)
}

// TestDeferredBoundarySnapshotHoldsAPoolTheBoundaryReaped requires the mark
// snapshot a Conway boundary prepares after it commits to hold a pool whose
// retirement the boundary reaped, with the stake its delegators had at SNAP, as
// the snapshot the boundary captures itself does.
func TestDeferredBoundarySnapshotHoldsAPoolTheBoundaryReaped(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"set", "set sources"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			own := newBoundaryStakeHarness(t, "set")
			ownFixture := own.scenario.BoundaryStake(6)
			own.scenario.ApplyBoundary()
			want, err := own.scenario.LedgerDB().GetPoolStakeSnapshot(
				6, "mark", ownFixture.Pool, nil,
			)
			require.NoError(t, err)
			require.NotNil(t, want, "the boundary's own snapshot holds the pool")
			h := newBoundaryStakeHarness(t, "set")
			f := h.scenario.BoundaryStake(6)
			if name == "set sources" {
				h.scenario.InstallSetSources()
			}
			rows := h.scenario.DeferredBoundaryRows(f)
			require.Len(t, rows, 1, "the reaped pool is in the snapshot")
			require.Equal(t, f.Pool, rows[0].PoolKeyHash)
			require.Equal(t, want.TotalStake, rows[0].TotalStake)
			require.Equal(t, want.DelegatorCount, rows[0].DelegatorCount)
		})
	}
}

// TestResolvedBoundarySnapshotHoldsAPoolTheBoundaryReaped resolves the
// SNAP-point capture after POOLREAP, as a Conway boundary that enacts a hard
// fork does. Conway's SNAP precedes POOLREAP, so the mark it tallies and
// persists holds the retiring pool's stake, as the boundary's own snapshot
// does.
func TestResolvedBoundarySnapshotHoldsAPoolTheBoundaryReaped(t *testing.T) {
	t.Parallel()
	own := newBoundaryStakeHarness(t, "set")
	ownFixture := own.scenario.BoundaryStake(6)
	own.scenario.ApplyBoundary()
	want, err := own.scenario.LedgerDB().GetPoolStakeSnapshot(
		6, "mark", ownFixture.Pool, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, want, "the boundary's own snapshot holds the pool")

	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	rows := h.scenario.ResolvedBoundaryRows(f)
	var got *models.PoolStakeSnapshot
	for _, row := range rows {
		if bytes.Equal(row.PoolKeyHash, f.Pool) {
			got = row
		}
	}
	require.NotNil(t, got, "the reaped pool is in the snapshot")
	require.Equal(t, want.TotalStake, got.TotalStake)
	require.Equal(t, want.DelegatorCount, got.DelegatorCount)
}

// TestDijkstraBoundarySnapshotsAfterPoolReap drives the production rollover
// with a pool retiring at its boundary. Dijkstra's SNAP follows POOLREAP, so
// the rollover must complete and omit the retired pool from mark.
func TestDijkstraBoundarySnapshotsAfterPoolReap(t *testing.T) {
	t.Parallel()
	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	h.scenario.ApplyDijkstraBoundary()

	got, err := h.scenario.LedgerDB().GetPoolStakeSnapshot(
		6, "mark", f.Pool, nil,
	)
	require.NoError(t, err)
	require.Nil(t, got)
}

// TestConwayHardForkBoundaryMarkHoldsAPoolTheBoundaryReaped drives a Conway
// boundary that enacts an intra-era hard fork while it reaps a pool, with the
// production snapshot manager behind the deferred mark snapshot hooks.
// Conway's SNAP precedes POOLREAP, so the mark the boundary persists and the
// stake RATIFY tallies hold the retiring pool with the stake a boundary
// without the fork gives it.
func TestConwayHardForkBoundaryMarkHoldsAPoolTheBoundaryReaped(t *testing.T) {
	t.Parallel()
	own := newBoundaryStakeHarness(t, "set")
	ownFixture := own.scenario.BoundaryStake(6)
	ownEffects := own.scenario.ApplyHardForkBoundary(0)
	require.Empty(t, ownEffects.Resolved)
	want, err := own.scenario.LedgerDB().GetPoolStakeSnapshot(
		6, "mark", ownFixture.Pool, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, want, "the boundary without the fork holds the pool")
	require.Positive(t, uint64(want.TotalStake))

	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	effects := h.scenario.ApplyHardForkBoundary(10)

	got, err := h.scenario.LedgerDB().GetPoolStakeSnapshot(
		6, "mark", f.Pool, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, got, "the persisted mark holds the reaped pool")
	require.Equal(t, want.TotalStake, got.TotalStake)
	require.Equal(t, want.DelegatorCount, got.DelegatorCount)

	require.NotEmpty(t, effects.RatifyStake, "RATIFY read no SPO stake")
	for _, rows := range effects.RatifyStake {
		var tallied *models.PoolStakeSnapshot
		for _, row := range rows {
			if bytes.Equal(row.PoolKeyHash, f.Pool) {
				tallied = row
			}
		}
		require.NotNil(t, tallied, "RATIFY's stake holds the reaped pool")
		require.Equal(t, want.TotalStake, tallied.TotalStake)
	}
	require.Equal(t, []uint64{6}, effects.Resolved)
	require.Empty(t, effects.Discarded)
}

// TestDijkstraHardForkBoundaryDiscardsTheSnapPointCapture drives a Conway
// boundary that enacts the hard fork into Dijkstra while it reaps a pool,
// with the production snapshot manager behind the deferred mark snapshot
// hooks. Dijkstra's SNAP follows POOLREAP and enactment, so the SNAP-point
// capture is discarded rather than resolved, and neither the persisted mark
// nor the stake RATIFY tallies holds the retired pool.
func TestDijkstraHardForkBoundaryDiscardsTheSnapPointCapture(t *testing.T) {
	t.Parallel()
	h := newBoundaryStakeHarness(t, "set")
	f := h.scenario.BoundaryStake(6)
	effects := h.scenario.ApplyHardForkBoundary(
		gdijkstra.MinProtocolVersionDijkstra,
	)

	got, err := h.scenario.LedgerDB().GetPoolStakeSnapshot(
		6, "mark", f.Pool, nil,
	)
	require.NoError(t, err)
	require.Nil(t, got, "the persisted mark holds the retired pool")
	require.NotEmpty(t, effects.RatifyStake, "RATIFY read no SPO stake")
	for _, rows := range effects.RatifyStake {
		for _, row := range rows {
			require.NotEqual(t, f.Pool, row.PoolKeyHash,
				"RATIFY's stake holds the retired pool")
		}
	}
	require.Equal(t, []uint64{6}, effects.Discarded)
	require.Empty(t, effects.Resolved)
}
