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

package dingo

import (
	"bytes"
	"io"
	"log/slog"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/api/utxorpc"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// featureChain is a node over a stored chain of Conway blocks that carry
// transactions, with both storage features enabled.
type featureChain struct {
	node   *Node
	worker *storageFeatureBackfill
	blocks []models.Block
}

func newFeatureChain(t *testing.T, count int) *featureChain {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	cm, err := chain.NewManager(t.Context(), db, bus)
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database: db, UtxoSet: set, ChainManager: cm, EventBus: bus,
		Logger: logger, PromRegistry: prometheus.NewRegistry(),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })
	generated, err := testfixtures.GenerateConwayChainWithTransactions(count)
	require.NoError(t, err)
	var stored []models.Block
	for _, block := range generated {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
		got, err := database.BlockByPoint(
			t.Context(),
			db,
			ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes()),
		)
		require.NoError(t, err)
		stored = append(stored, got)
	}
	last := stored[len(stored)-1]
	ls.SetTipForTesting(ochainsync.Tip{
		Point:       ocommon.NewPoint(last.Slot, last.Hash),
		BlockNumber: last.Number,
	})
	n := &Node{db: db, datumIndexDB: datumDB, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	return &featureChain{
		node: n,
		worker: &storageFeatureBackfill{
			node:         n,
			datumEnabled: true,
			txEnabled:    true,
			datumWake:    make(chan struct{}, 1),
			txWake:       make(chan struct{}, 1),
		},
		blocks: stored,
	}
}

// txEntries returns the index entries of the block at position i.
func (c *featureChain) txEntries(
	t *testing.T,
	i int,
) []ledger.TxIndexEntry {
	t.Helper()
	block := c.blocks[i]
	transactions, err := c.node.ledgerState.BlockTransactions(t.Context(), block)
	require.NoError(t, err)
	entries, err := ledger.TxIndexEntriesForBlock(
		ocommon.NewPoint(block.Slot, block.Hash),
		transactions,
	)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	return entries
}

// seedTxIndex backfills every block and returns the progress it committed.
func (c *featureChain) seedTxIndex(t *testing.T) ledger.TxIndexBackfillProgress {
	t.Helper()
	var progress ledger.TxIndexBackfillProgress
	for i, block := range c.blocks {
		progress = ledger.TxIndexBackfillProgress{
			Cursor:   block.ID + 1,
			Floor:    c.blocks[0].Slot,
			Complete: true,
			Lineage: &ledger.TxIndexBackfillLineage{
				Index: block.ID, Slot: block.Slot, Hash: block.Hash,
			},
		}
		require.NoError(t, c.node.utxoSet.MergeTxIndexBackfill(
			c.txEntries(t, i), progress,
		))
	}
	return progress
}

// Expiring the oldest covered block drops only its rows and raises the floor to
// the next retained block. The cursors the pruner's ceiling reads survive, so
// the next block can expire in the same round.
func TestHistoryExpiryAdvancesFeatureFloorsWithoutReset(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 3)
	first, last := c.blocks[0], c.blocks[2]
	c.seedTxIndex(t)
	setDatumFeatureProgress(t, c.node.datumIndexDB, last.ID, last.Slot, first.Slot, true)

	for _, block := range c.blocks[:2] {
		require.NoError(t, c.worker.prepareBlockExpiry(
			t.Context(), block.Slot, block.Hash,
		))
		_, ok, err := c.worker.expiryCeiling()
		require.NoError(t, err)
		require.True(t, ok, "expiring slot %d must keep the ceiling valid", block.Slot)
	}

	progress, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.Equal(t, last.Slot, progress.Floor)
	require.Equal(t, last.ID, progress.Lineage.Index)
	for _, i := range []int{0, 1} {
		for _, entry := range c.txEntries(t, i) {
			got, err := c.node.utxoSet.TxIndexEntry(entry.Hash)
			require.NoError(t, err)
			require.Nil(t, got, "expired block %d keeps a row", i)
		}
	}
	for _, entry := range c.txEntries(t, 2) {
		got, err := c.node.utxoSet.TxIndexEntry(entry.Hash)
		require.NoError(t, err)
		require.NotNil(t, got, "retained block lost a row")
	}

	cp, err := c.node.datumIndexDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, cp.LastIndexID)
	require.Equal(t, last.ID, *cp.LastIndexID)
	floor, err := c.node.datumIndexDB.Metadata().GetSyncState(datumIndexFloorKey, nil)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(last.Slot, 10), floor)
	require.Equal(t, last.Slot, c.worker.datumFloor.Load())
	require.Equal(t, last.Slot, c.worker.txFloor.Load())
	// Each raised floor restarts a pass that holds the earlier one.
	require.Equal(t, uint64(2), c.worker.datumGen.Load())
	require.Equal(t, uint64(2), c.worker.txGen.Load())
}

// A reorg removes the block a feature last indexed. The feature resumes from a
// block both chains share instead of rebuilding all retained history.
func TestStorageFeaturesRewindAfterRollback(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 4)
	progress := c.seedTxIndex(t)
	depth := uint64(max(c.node.ledgerState.SecurityParam(), 0))
	// The lineage names a block the chain no longer holds, depth blocks above
	// the one both chains share.
	gone := c.blocks[2].ID + depth
	lineage := &ledger.TxIndexBackfillLineage{
		Index: gone, Slot: c.blocks[3].Slot + 1, Hash: bytes.Repeat([]byte{0xee}, 32),
	}
	require.NoError(t, c.node.utxoSet.MergeTxIndexBackfill(nil, ledger.TxIndexBackfillProgress{
		Cursor: gone + 1, Floor: progress.Floor, Complete: true, Lineage: lineage,
	}))
	setDatumFeatureProgress(t, c.node.datumIndexDB, gone, lineage.Slot, c.blocks[0].Slot, true)

	stored, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	start, previous, floor, empty, err := c.worker.txResume(t.Context(), stored)
	require.NoError(t, err)
	require.False(t, empty)
	require.Equal(t, c.blocks[2].ID+1, start)
	require.Equal(t, c.blocks[2].Slot, previous.Slot)
	require.Equal(t, c.blocks[0].Slot, floor)
	for i := range c.blocks {
		for _, entry := range c.txEntries(t, i) {
			got, err := c.node.utxoSet.TxIndexEntry(entry.Hash)
			require.NoError(t, err)
			require.NotNil(t, got, "rewind rebuilt block %d from scratch", i)
		}
	}
	rewound, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Equal(t, c.blocks[2].ID, rewound.Lineage.Index)

	cp, err := c.node.datumIndexDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase, nil,
	)
	require.NoError(t, err)
	start, previous, floor, empty, err = c.worker.datumResume(t.Context(), cp)
	require.NoError(t, err)
	require.False(t, empty)
	require.Equal(t, c.blocks[2].ID+1, start)
	require.Equal(t, c.blocks[2].Slot, previous.Slot)
	require.Equal(t, c.blocks[0].Slot, floor)
	require.NotNil(t, cp.LastIndexID)
	require.Equal(t, c.blocks[2].ID, *cp.LastIndexID)
}

// A block arriving between worker passes lowers readiness only past the lag
// bound; it does not make every read fail until the worker catches up.
func TestStorageFeatureReadinessToleratesTipLag(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 2)
	last := c.blocks[1]
	c.node.config.indexerMaxReadyLagBlocks = 2
	c.worker.datumReady.Store(true)
	c.worker.setTip(
		plugin.StorageFeatureDatumIndex,
		ocommon.NewPoint(last.Slot, last.Hash),
		last.Number,
	)
	c.worker.wake()
	require.True(t, c.worker.datumReady.Load(), "a new block must not clear readiness")
	for lag, want := range map[uint64]bool{1: true, 2: true, 3: false} {
		c.node.ledgerState.SetTipForTesting(ochainsync.Tip{
			Point:       ocommon.NewPoint(last.Slot+lag, last.Hash),
			BlockNumber: last.Number + lag,
		})
		ready, err := c.worker.readiness(utxorpc.ReadinessDatumIndex)
		require.NoError(t, err)
		require.Equal(t, want, ready, "lag %d", lag)
	}
}
