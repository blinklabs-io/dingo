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

package mempool

import (
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// A chain update that confirms a pooled transaction leaves the snapshot as it
// was until a rebuild judges the pool against a ledger that applied the
// update; the rebuild then moves the tip and drops the confirmed transaction
// in one change.
func TestSnapshotHeldUntilLedgerAppliesConfirmingBlock(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, nil)
		ctx := context.Background()
		parentHash := f.parent.Hash().String()
		childHash := f.child.Hash().String()

		f.m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: 100},
			Block: blockCarryingTxs(t, 100, f.parentRaw),
		}))
		snapshot, _ := f.m.SnapshotHashes()
		changed := snapshot.Changed
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.has(parentHash), "confirmed parent is evicted")
		require.True(t, f.m.chainSyncPending())

		snapshot, hashes := f.m.SnapshotHashes()
		require.True(t, snapshot.HaveTip)
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		require.Equal(t, []string{parentHash, childHash}, hashes)
		select {
		case <-changed:
			require.FailNow(t, "the held snapshot must not signal a change")
		default:
		}

		f.v.applyBlock(100, f.parent)
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.m.chainSyncPending())
		testutil.RequireReceive(
			t, changed, testutil.AsyncWait,
			"releasing the held snapshot must signal a change",
		)
		snapshot, hashes = f.m.SnapshotHashes()
		require.Equal(t, uint64(100), snapshot.Tip.Point.Slot)
		require.Equal(t, []string{childHash}, hashes)
	})
}

// A rollback of the confirming block before the ledger applied it releases
// the held snapshot at the rollback point: the snapshot is the pool's, with
// the confirmed transaction back in it.
func TestSnapshotReleasedByRollbackOfConfirmingBlock(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, nil)
		ctx := context.Background()
		block := blockCarryingTxs(t, 100, f.parentRaw)
		block.Hash = []byte{0xb1}

		f.m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: 100, Hash: block.Hash},
			Block: block,
		}))
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.True(t, f.m.chainSyncPending())

		f.m.noteChainUpdate(chainUpdate(chain.ChainRollbackEvent{
			Point:            ocommon.Point{Slot: 99},
			RolledBackBlocks: []models.Block{block},
		}))
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.m.chainSyncPending())
		snapshot, hashes := f.m.SnapshotHashes()
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		require.Contains(t, hashes, f.parent.Hash().String())
		live, _ := f.m.TransactionHashes(0)
		require.Equal(t, live, hashes)
	})
}

// An admission into a pool judged against an older tip than the ledger's
// re-judges the pool first, so the snapshot's tip is the one every listed
// transaction, the new one included, was judged against.
func TestSnapshotAdmissionAfterLedgerAdvanceMovesTip(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, nil)
		snapshot, _ := f.m.SnapshotHashes()
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		changed := snapshot.Changed

		f.v.applyBlock(100)
		require.NoError(t, f.m.AddTransaction(
			context.Background(), uint(conway.EraIdConway), f.siblingRaw,
		))
		snapshot, hashes := f.m.SnapshotHashes()
		require.Contains(t, hashes, f.sibling.Hash().String())
		require.Equal(t, uint64(100), snapshot.Tip.Point.Slot)
		testutil.RequireReceive(
			t, changed, testutil.AsyncWait,
			"moving the snapshot tip must signal a change",
		)
	})
}

// An empty pool reports the ledger's applied tip; a rebuild that judges it
// against a tip newer than the one last recorded closes Changed, though the
// ledger moved before the rebuild read it.
func TestSnapshotEmptyPoolRebuildSignalsTipMove(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, nil)
		f.m.RemoveTransaction(f.child.Hash().String())
		f.m.RemoveTransaction(f.parent.Hash().String())
		snapshot, hashes := f.m.SnapshotHashes()
		require.Empty(t, hashes)
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		changed := snapshot.Changed

		f.v.applyBlock(100)
		require.NoError(t, f.m.rebuildOverlay(context.Background()))
		testutil.RequireReceive(
			t, changed, testutil.AsyncWait,
			"judging the pool at a newer tip must signal a change",
		)
	})
}

// A ledger that switched to a fork past the confirming block's slot has not
// applied that block, so the held snapshot stays until the pool sees the
// rollback; the snapshot then reports the pool, with the confirmed
// transaction back in it.
func TestSnapshotHeldAcrossForkPastConfirmingSlot(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, nil)
		ctx := context.Background()
		parentHash := f.parent.Hash().String()
		childHash := f.child.Hash().String()
		block := blockCarryingTxs(t, 100, f.parentRaw)
		block.Hash = []byte{0xb1}

		f.m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: 100, Hash: block.Hash},
			Block: block,
		}))
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.has(parentHash), "confirmed parent is evicted")

		// The ledger applies a fork block at slot 101 that does not carry
		// the parent, before the pool sees the rollback.
		f.v.applyBlock(101)
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.True(t, f.m.chainSyncPending())
		snapshot, hashes := f.m.SnapshotHashes()
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		require.Equal(t, []string{parentHash, childHash}, hashes)

		f.m.noteChainUpdate(chainUpdate(chain.ChainRollbackEvent{
			Point:            ocommon.Point{Slot: 99},
			RolledBackBlocks: []models.Block{block},
		}))
		f.m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: 101},
			Block: blockCarryingTxs(t, 101),
		}))
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.m.chainSyncPending())
		snapshot, hashes = f.m.SnapshotHashes()
		require.Equal(t, uint64(101), snapshot.Tip.Point.Slot)
		require.Contains(t, hashes, parentHash)
		live, _ := f.m.TransactionHashes(0)
		require.Equal(t, live, hashes)
	})
}
