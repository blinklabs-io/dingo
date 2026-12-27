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
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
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

// publishingLedgerValidator is a laggingLedgerValidator whose applied blocks
// are published, as LedgerState publishes a new state, through
// TxValidationSettledChan.
type publishingLedgerValidator struct {
	*laggingLedgerValidator
	settledMu sync.Mutex
	settled   chan struct{}
}

func (v *publishingLedgerValidator) TxValidationSettledChan() <-chan struct{} {
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	return v.settled
}

func (v *publishingLedgerValidator) publishBlock(slot uint64) {
	v.applyBlock(slot)
	v.settledMu.Lock()
	defer v.settledMu.Unlock()
	close(v.settled)
	v.settled = make(chan struct{})
}

// An empty pool reports the ledger's applied tip, so a tip the ledger
// publishes closes Changed though no chain update or rebuild follows.
func TestSnapshotEmptyPoolLedgerPublicationSignalsTipMove(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		v := &publishingLedgerValidator{
			laggingLedgerValidator: newLaggingLedgerValidator(99),
			settled:                make(chan struct{}),
		}
		cfg := MempoolConfig{
			Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EventBus:        event.NewEventBus(nil, nil),
			PromRegistry:    prometheus.NewRegistry(),
			Validator:       v,
			MempoolCapacity: 1024 * 1024,
		}
		var m *Mempool
		if useDAG {
			pool, err := NewDAG(cfg)
			require.NoError(t, err)
			m = pool.Mempool
		} else {
			var err error
			m, err = newTestFIFOMempool(cfg)
			require.NoError(t, err)
		}
		t.Cleanup(func() {
			require.NoError(t, m.Stop(context.Background()))
			cfg.EventBus.Close()
		})
		require.NoError(t, m.Start(context.Background()))

		for _, slot := range []uint64{100, 101} {
			snapshot, hashes := m.SnapshotHashes()
			require.Empty(t, hashes)
			require.Equal(t, slot-1, snapshot.Tip.Point.Slot)
			v.publishBlock(slot)
			testutil.RequireReceive(
				t, snapshot.Changed, testutil.AsyncWait,
				"a published tip must signal a change",
			)
			snapshot, _ = m.SnapshotHashes()
			require.Equal(t, slot, snapshot.Tip.Point.Slot)
		}
	})
}

// A forged block is removed from the pool at its own slot, not the current
// one: once the ledger applies it, the held snapshot is released, though
// the clock has moved past the block's slot.
func TestSnapshotForgedBlockReleasedAtItsSlot(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		f := newLedgerLagFixture(t, useDAG, func() uint64 { return 101 })
		ctx := context.Background()
		parentHash := f.parent.Hash().String()
		childHash := f.child.Hash().String()
		block := blockCarryingTxs(t, 100, f.parentRaw)

		f.m.RemoveTxsConfirmedAt(100, []string{parentHash})
		snapshot, hashes := f.m.SnapshotHashes()
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
		require.Equal(t, []string{parentHash, childHash}, hashes)

		f.m.noteChainUpdate(chainUpdate(chain.ChainBlockEvent{
			Point: ocommon.Point{Slot: 100},
			Block: block,
		}))
		f.v.applyBlock(100, f.parent)
		require.NoError(t, f.m.rebuildAfterChainUpdate(ctx))
		require.False(t, f.m.chainSyncPending())
		snapshot, hashes = f.m.SnapshotHashes()
		require.Equal(t, uint64(100), snapshot.Tip.Point.Slot)
		require.Equal(t, []string{childHash}, hashes)
	})
}

// visibleTipLedgerValidator is a publishingLedgerValidator whose ledger holds
// readers at an earlier tip while visible is set, as a ledger switching forks
// does between its rewind to the fork's ancestor and applying the fork.
type visibleTipLedgerValidator struct {
	*publishingLedgerValidator
	visibleMu sync.Mutex
	visible   *uint64
}

func (v *visibleTipLedgerValidator) VisibleTip() ochainsync.Tip {
	v.visibleMu.Lock()
	visible := v.visible
	v.visibleMu.Unlock()
	if visible != nil {
		return ochainsync.Tip{Point: ocommon.Point{Slot: *visible}}
	}
	return v.Tip()
}

func (v *visibleTipLedgerValidator) holdVisible(slot *uint64) {
	v.visibleMu.Lock()
	defer v.visibleMu.Unlock()
	v.visible = slot
}

// An empty pool reports the tip the ledger shows readers, so a fork switch's
// rewind to the ancestor never moves the snapshot back.
func TestSnapshotEmptyPoolReportsVisibleTipDuringForkSwitch(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		v := &visibleTipLedgerValidator{
			publishingLedgerValidator: &publishingLedgerValidator{
				laggingLedgerValidator: newLaggingLedgerValidator(100),
				settled:                make(chan struct{}),
			},
		}
		cfg := MempoolConfig{
			Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EventBus:        event.NewEventBus(nil, nil),
			PromRegistry:    prometheus.NewRegistry(),
			Validator:       v,
			MempoolCapacity: 1024 * 1024,
		}
		var m *Mempool
		if useDAG {
			pool, err := NewDAG(cfg)
			require.NoError(t, err)
			m = pool.Mempool
		} else {
			var err error
			m, err = newTestFIFOMempool(cfg)
			require.NoError(t, err)
		}
		t.Cleanup(func() {
			require.NoError(t, m.Stop(context.Background()))
			cfg.EventBus.Close()
		})
		require.NoError(t, m.Start(context.Background()))

		prior := uint64(100)
		v.holdVisible(&prior)
		snapshot, _ := m.SnapshotHashes()
		v.publishBlock(99)
		testutil.RequireNever(t, func() bool {
			snapshot, _ := m.SnapshotHashes()
			return snapshot.Tip.Point.Slot != prior
		}, 200*time.Millisecond, 5*time.Millisecond,
			"the snapshot must not report the fork's ancestor")

		v.holdVisible(nil)
		v.publishBlock(101)
		testutil.RequireReceive(
			t, snapshot.Changed, testutil.AsyncWait,
			"applying the fork must move the snapshot",
		)
		snapshot, _ = m.SnapshotHashes()
		require.Equal(t, uint64(101), snapshot.Tip.Point.Slot)
	})
}

// A fork switch that ends without applying the fork leaves the ledger at the
// ancestor. An empty pool reported the old tip throughout the switch while it
// recorded the ancestor it was judged at, so the end of the switch must still
// move the snapshot.
func TestSnapshotEmptyPoolSignalsForkSwitchEndingAtAncestor(t *testing.T) {
	t.Parallel()
	forBothPools(t, func(t *testing.T, useDAG bool) {
		v := &visibleTipLedgerValidator{
			publishingLedgerValidator: &publishingLedgerValidator{
				laggingLedgerValidator: newLaggingLedgerValidator(100),
				settled:                make(chan struct{}),
			},
		}
		cfg := MempoolConfig{
			Logger:          slog.New(slog.NewJSONHandler(io.Discard, nil)),
			EventBus:        event.NewEventBus(nil, nil),
			PromRegistry:    prometheus.NewRegistry(),
			Validator:       v,
			MempoolCapacity: 1024 * 1024,
		}
		var m *Mempool
		if useDAG {
			pool, err := NewDAG(cfg)
			require.NoError(t, err)
			m = pool.Mempool
		} else {
			var err error
			m, err = newTestFIFOMempool(cfg)
			require.NoError(t, err)
		}
		t.Cleanup(func() {
			require.NoError(t, m.Stop(context.Background()))
			cfg.EventBus.Close()
		})
		require.NoError(t, m.Start(context.Background()))

		prior := uint64(100)
		v.holdVisible(&prior)
		v.publishBlock(99)
		testutil.WaitForCondition(t, func() bool {
			m.RLock()
			defer m.RUnlock()
			return m.haveSyncedTip && m.syncedTip.Point.Slot == 99
		}, testutil.AsyncWait, "the pool must be judged at the ancestor")
		snapshot, _ := m.SnapshotHashes()
		require.Equal(t, prior, snapshot.Tip.Point.Slot)

		v.holdVisible(nil)
		v.publishBlock(99)
		testutil.RequireReceive(
			t, snapshot.Changed, testutil.AsyncWait,
			"the switch ending at the ancestor must move the snapshot",
		)
		snapshot, _ = m.SnapshotHashes()
		require.Equal(t, uint64(99), snapshot.Tip.Point.Slot)
	})
}
