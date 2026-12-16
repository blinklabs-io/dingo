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
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/api/utxorpc"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/leiosclosurefixture"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/plugin"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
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
		CardanoNodeConfig: devnetNodeConfigForTest(t),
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
	setLedgerTipForTest(t, ls, ochainsync.Tip{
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
			0,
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
	// A raised floor is counted apart from the generations, which only a
	// rollback or a reset changes.
	require.Equal(t, uint64(2), c.worker.datumFloorRaises.Load())
	require.Equal(t, uint64(2), c.worker.txFloorRaises.Load())
	require.Zero(t, c.worker.datumGen.Load())
	require.Zero(t, c.worker.txGen.Load())
}

func TestHistoryExpiryRemovesCertifiedClosureAfterParentExpiry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scenario, err := leiosclosurefixture.New()
	require.NoError(t, err)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	scenario.StoreChain(t, db)
	parent := leiosclosurefixture.Model(scenario.Announcing)
	certifier := leiosclosurefixture.Model(scenario.Certifying)
	next, err := mockfixtures.NewBlockBuilder(
		gledger.GetEraById(dijkstra.EraIdDijkstra),
	).WithSlot(certifier.Slot + 10).WithBlockNumber(certifier.Number + 1).
		WithPreviousHash(scenario.Certifying.Hash()).Build()
	require.NoError(t, err)
	tail := leiosclosurefixture.Model(next)
	require.NoError(t, db.BlockCreate(tail, nil))

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	cm, err := chain.NewManager(ctx, db, bus)
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	ls, err := ledger.NewLedgerState(ledger.LedgerStateConfig{
		Database: db, UtxoSet: set, ChainManager: cm, EventBus: bus,
		Logger: logger, PromRegistry: prometheus.NewRegistry(),
		CardanoNodeConfig: devnetNodeConfigForTest(t),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ls.Close()) })
	setLiveSetTipForTest(t, set, ocommon.NewPoint(tail.Slot, tail.Hash))
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point: ocommon.NewPoint(tail.Slot, tail.Hash), BlockNumber: tail.Number,
	})
	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n, txEnabled: true}
	require.NoError(t, worker.backfillTransactions(ctx))

	for _, tx := range scenario.Txs {
		got, err := set.TxIndexEntry(tx.Hash().Bytes())
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, certifier.Hash, got.BlockHash)
	}
	require.NoError(t, worker.prepareBlockExpiry(ctx, parent.Slot, parent.Hash))
	_, _, err = db.PruneBlock(ctx, parent.Slot, parent.Hash)
	require.NoError(t, err)
	parentPoint := ocommon.NewPoint(parent.Slot, parent.Hash)
	_, err = database.BlockByPoint(ctx, db, parentPoint)
	require.ErrorIs(t, err, types.ErrHistoryExpired)
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.Equal(t, certifier.Slot, progress.Floor)

	require.NoError(
		t, worker.prepareBlockExpiry(ctx, certifier.Slot, certifier.Hash),
	)
	_, _, err = db.PruneBlock(ctx, certifier.Slot, certifier.Hash)
	require.NoError(t, err)
	for _, tx := range scenario.Txs {
		got, err := set.TxIndexEntry(tx.Hash().Bytes())
		require.NoError(t, err)
		require.Nil(t, got)
	}
	progress, err = set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.Equal(t, tail.Slot, progress.Floor)
	require.True(t, progress.Complete)
	_, err = database.BlockByPoint(ctx, db, ocommon.NewPoint(tail.Slot, tail.Hash))
	require.NoError(t, err)
}

func TestHistoryExpiryDeletesTransactionsOfReleasedHeldBlock(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 3)
	c.worker.datumEnabled = false
	c.seedTxIndex(t)
	ctx := t.Context()
	held, middle, tail := c.blocks[0], c.blocks[1], c.blocks[2]
	heldEntries := c.txEntries(t, 0)

	// The pruner can pass a held block and return once its payloads are no
	// longer in use.
	require.NoError(t, c.worker.prepareBlockExpiry(ctx, middle.Slot, middle.Hash))
	_, _, err := c.node.db.PruneBlock(ctx, middle.Slot, middle.Hash)
	require.NoError(t, err)
	for _, entry := range heldEntries {
		got, err := c.node.utxoSet.TxIndexEntry(entry.Hash)
		require.NoError(t, err)
		require.NotNil(t, got)
	}
	require.NoError(t, c.worker.prepareBlockExpiry(ctx, held.Slot, held.Hash))
	_, _, err = c.node.db.PruneBlock(ctx, held.Slot, held.Hash)
	require.NoError(t, err)
	for _, entry := range heldEntries {
		got, err := c.node.utxoSet.TxIndexEntry(entry.Hash)
		require.NoError(t, err)
		require.Nil(t, got)
	}
	progress, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.Equal(t, tail.Slot, progress.Floor)
	require.True(t, progress.Complete)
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
	}, 0))
	setDatumFeatureProgress(t, c.node.datumIndexDB, gone, lineage.Slot, c.blocks[0].Slot, true)

	stored, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	txFeature := plugin.StorageFeatureTxHistoryBackfill
	txGen := c.worker.generation(txFeature)
	require.True(t, c.worker.publishResult(txFeature, txGen, nil))
	_, _, _, _, err = c.worker.txResume(t.Context(), stored)
	require.ErrorIs(t, err, errStorageFeatureBackfillReset)
	require.False(t, c.worker.txReady.Load())
	require.Greater(t, c.worker.generation(txFeature), txGen)
	require.Equal(t, gone, stored.Lineage.Index)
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
	// The worker can detect a fork before the rollback event arrives.
	feature := plugin.StorageFeatureDatumIndex
	generation := c.worker.generation(feature)
	require.True(t, c.worker.publishResult(feature, generation, nil))
	_, _, _, _, err = c.worker.datumResume(t.Context(), cp)
	require.ErrorIs(t, err, errStorageFeatureBackfillReset)
	after, ready := c.worker.datumReadGeneration()
	require.False(t, ready)
	require.Greater(t, after, generation)
	require.Equal(t, gone, *cp.LastIndexID)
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
	c := newFeatureChain(t, 5)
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
	for _, block := range c.blocks[2:] {
		setLedgerTipForTest(t, c.node.ledgerState, ochainsync.Tip{
			Point:       ocommon.NewPoint(block.Slot, block.Hash),
			BlockNumber: block.Number,
		})
		ready, err := c.worker.readiness(utxorpc.ReadinessDatumIndex)
		require.NoError(t, err)
		lag := block.Number - last.Number
		require.Equal(t, lag <= 2, ready, "lag %d", lag)
	}
}

func TestStorageFeatureReadinessTracksRollbackLineage(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 2)
	c.node.config.indexerMaxReadyLagBlocks = 1
	feature := plugin.StorageFeatureDatumIndex
	common, last := c.blocks[0], c.blocks[1]
	c.worker.setTip(feature, ocommon.NewPoint(common.Slot, common.Hash), common.Number)
	c.worker.publishResult(feature, c.worker.generation(feature), nil)
	ready, err := c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.True(t, ready, "the index is one block behind on the applied chain")

	// The chain rollback can commit before the ledger processes it.
	require.NoError(t, c.node.db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		return database.BlockDeleteTxn(txn, last)
	}))
	ready, err = c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.False(t, ready, "the applied tip has left the canonical chain")

	setLedgerTipForTest(t, c.node.ledgerState, ochainsync.Tip{
		Point:       ocommon.NewPoint(common.Slot, common.Hash),
		BlockNumber: common.Number,
	})
	ready, err = c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.True(t, ready, "the rolled-back tip agrees with the indexed point")
}

type datumReadHook struct {
	types.PayloadResolver
	onRead func()
}

func (h datumReadHook) ResolvePayload(offset []byte) ([]byte, error) {
	data, err := h.PayloadResolver.ResolvePayload(offset)
	h.onRead()
	return data, err
}

func TestDatumReadRejectsRebuiltIndexAtSameTip(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 2)
	feature := plugin.StorageFeatureDatumIndex
	c.node.config.storageFeatures = []plugin.StorageFeature{feature}
	c.node.storageFeatureBackfill.Store(c.worker)
	last := c.blocks[1]
	c.worker.setTip(
		feature,
		ocommon.NewPoint(last.Slot, last.Hash),
		last.Number,
	)
	generation := c.worker.generation(feature)
	require.True(t, c.worker.publishResult(feature, generation, nil))

	db := c.node.datumIndexDB
	archive := testutil.NewPayloadArchive()
	body := []byte{0x01}
	keys := [][]byte{lcommon.Blake2b256Hash(body).Bytes()}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			txn.Metadata().(types.PayloadLocatorSetter).SetPayloadLocator(
				archive,
			)
			return db.SetDatum(body, last.Slot, txn)
		},
	))
	resolver := db.Metadata().(types.PayloadResolverSetter)
	resolver.SetPayloadResolver(datumReadHook{archive, func() {
		// The worker can finish a fresh pass before the reader checks
		// readiness again. Both the ledger point and readiness match.
		c.worker.invalidate(feature)
		c.worker.publishResult(feature, c.worker.generation(feature), nil)
	}})
	q := c.node.utxorpcQueryDatabase()
	rows, _, err := q.Datums(t.Context(), keys)
	require.Greater(t, c.worker.generation(feature), generation)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Nil(t, rows)

	resolver.SetPayloadResolver(datumReadHook{archive, func() {
		gen := c.worker.generation(feature)
		require.True(t, c.worker.publishResult(feature, gen, io.ErrUnexpectedEOF))
		gen = c.worker.generation(feature)
		require.True(t, c.worker.publishResult(feature, gen, nil))
	}})
	rows, _, err = q.Datums(t.Context(), keys)
	require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
	require.Nil(t, rows)

	resolver.SetPayloadResolver(archive)
	rows, _, err = q.Datums(t.Context(), keys)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NotNil(t, rows[0])
	require.Equal(t, body, rows[0].RawDatum)
}

func TestStorageFeatureReadinessDiscardsInvalidatedResults(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 2)
	feature := plugin.StorageFeatureDatumIndex
	last := c.blocks[1]
	c.worker.setTip(feature, ocommon.NewPoint(last.Slot, last.Hash), last.Number)
	generation := c.worker.generation(feature)
	c.worker.publishResult(feature, generation, nil)
	ready, err := c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.True(t, ready)

	// A pass began before the rollback invalidated its result. Its tip can
	// still be canonical if the rollback was above the index's coverage.
	c.worker.invalidate(feature)
	c.worker.publishResult(feature, generation, nil)
	ready, err = c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.False(t, ready, "a result from before invalidation cannot restore readiness")

	c.worker.publishResult(feature, c.worker.generation(feature), nil)
	ready, err = c.worker.readiness(utxorpc.ReadinessDatumIndex)
	require.NoError(t, err)
	require.True(t, ready, "a new result can restore readiness")
}

// A raised floor leaves every indexed row valid, so it must not discard a pass
// that started before it or a datum read that brackets it; only a rollback or
// a reset does. Discarding them starved the workers while expiry ran, so a
// feature stayed unready for as long as expiry kept deleting blocks.
func TestHistoryExpiryFloorRaiseKeepsPassesAndReads(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 3)
	first, second, last := c.blocks[0], c.blocks[1], c.blocks[2]
	c.seedTxIndex(t)
	setDatumFeatureProgress(t, c.node.datumIndexDB, last.ID, last.Slot, first.Slot, true)
	txGen := c.worker.generation(plugin.StorageFeatureTxHistoryBackfill)
	datumGen := c.worker.generation(plugin.StorageFeatureDatumIndex)

	require.NoError(t, c.worker.prepareBlockExpiry(
		t.Context(), first.Slot, first.Hash,
	))
	require.Equal(t, second.Slot, c.worker.txFloor.Load())
	require.Equal(t, second.Slot, c.worker.datumFloor.Load())

	gen, readable := c.worker.datumReadGeneration()
	require.False(t, readable, "nothing has published the datum index yet")
	require.Equal(t, datumGen, gen, "a datum read bracketing the raise is discarded")
	require.True(t, c.worker.publishResult(
		plugin.StorageFeatureTxHistoryBackfill, txGen, nil,
	), "a transaction pass started before the raise is discarded")
	require.True(t, c.worker.txReady.Load())
	require.True(t, c.worker.publishResult(
		plugin.StorageFeatureDatumIndex, datumGen, nil,
	), "a datum pass started before the raise is discarded")
	require.True(t, c.worker.datumReady.Load())

	c.worker.invalidate(plugin.StorageFeatureTxHistoryBackfill)
	require.False(t, c.worker.publishResult(
		plugin.StorageFeatureTxHistoryBackfill, txGen, nil,
	), "a rollback must still discard the pass")
	require.False(t, c.worker.txReady.Load())
}

// A pass that history expiry overtakes keeps running, so it must take up the
// raised floor before it writes progress again. Writing the floor it started
// with would point the feature at an expired block, and the next resume would
// throw the whole index away.
func TestBackfillPassAdoptsFloorRaisedDuringIt(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 4)
	b := c.blocks
	for i := range 2 {
		require.NoError(t, c.node.utxoSet.MergeTxIndexBackfill(
			c.txEntries(t, i),
			ledger.TxIndexBackfillProgress{
				Cursor: b[i].ID + 1,
				Floor:  b[0].Slot,
				Lineage: &ledger.TxIndexBackfillLineage{
					Index: b[i].ID, Slot: b[i].Slot, Hash: b[i].Hash,
				},
			},
			0,
		))
	}
	setDatumFeatureProgress(t, c.node.datumIndexDB, b[1].ID, b[1].Slot, b[0].Slot, false)
	datumCP, err := c.node.datumIndexDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase, nil,
	)
	require.NoError(t, err)
	datumCP.LastBlockHash = b[1].Hash
	txProgress, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)

	// Both passes have read their progress when expiry overtakes them.
	txGen, datumGen := c.worker.txGen.Load(), c.worker.datumGen.Load()
	txRaisesAtStart := c.worker.txFloorRaises.Load()
	datumRaisesAtStart := c.worker.datumFloorRaises.Load()
	txRaises, datumRaises := txRaisesAtStart, datumRaisesAtStart
	txFloor, datumFloor := b[0].Slot, b[0].Slot
	txFloorSet, datumFloorSet := true, true
	require.NoError(t, c.worker.prepareBlockExpiry(t.Context(), b[0].Slot, b[0].Hash))

	previous := ocommon.NewPoint(b[1].Slot, b[1].Hash)
	endSlot := b[3].Slot
	iterate := func() *database.BlobBlockIterator {
		it, err := c.node.db.CanonicalBlocksFromIndex(
			t.Context(), b[2].ID, &previous, &endSlot,
		)
		require.NoError(t, err)
		t.Cleanup(it.Close)
		return it
	}

	txIt := iterate()
	var scanned, indexed uint64
	for {
		done, err := c.worker.backfillTransactionStep(
			t.Context(), txIt, &txProgress, &txFloor, &txFloorSet,
			&txRaises, false, txGen, &scanned, &indexed,
		)
		require.NoError(t, err, "the raise restarted the transaction pass")
		if done {
			break
		}
		stored, err := c.node.utxoSet.TxIndexBackfillProgress()
		require.NoError(t, err)
		require.Equal(t, b[1].Slot, stored.Floor)
	}
	require.Equal(t, uint64(2), scanned)
	// Finishing with what the pass held at its start, as a pass with nothing
	// left to scan does, still writes the raised floor.
	require.NoError(t, c.worker.finishTransactionBackfill(
		txProgress, b[0].Slot, txRaisesAtStart, txGen, time.Now(), 0, scanned, indexed,
	))
	stored, err := c.node.utxoSet.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.True(t, stored.Complete)
	require.Equal(t, b[1].Slot, stored.Floor)

	datumIt := iterate()
	for {
		done, err := c.worker.backfillDatumStep(
			t.Context(), datumIt, &datumCP, &datumFloor, &datumFloorSet,
			&datumRaises, datumGen,
		)
		require.NoError(t, err, "the raise restarted the datum pass")
		if done {
			break
		}
		floor, err := c.node.datumIndexDB.Metadata().GetSyncState(datumIndexFloorKey, nil)
		require.NoError(t, err)
		require.Equal(t, strconv.FormatUint(b[1].Slot, 10), floor)
	}
	require.NoError(t, c.worker.finishDatumBackfill(
		t.Context(), datumCP, b[0].Slot, datumRaisesAtStart, datumGen,
	))
	require.Equal(t, b[1].Slot, c.worker.datumFloor.Load())
}
