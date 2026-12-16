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
	"context"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/api/utxorpc"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/leiosclosurefixture"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/plugin"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestStorageFeatureBackfillStopRetainsManagerUntilWorkerExits(t *testing.T) {
	t.Parallel()
	n := &Node{}
	m := &storageFeatureBackfill{
		node:      n,
		txEnabled: true,
		stopDone:  make(chan struct{}),
	}
	m.txReady.Store(true)
	m.wg.Add(1)
	n.storageFeatureBackfill.Store(m)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := n.stopStorageFeatureBackfill(ctx)
	require.ErrorIs(t, err, errStorageDrainUnconfirmed)
	require.Same(t, m, n.storageFeatureBackfill.Load())
	require.False(t, m.txReady.Load())

	m.publishResult(plugin.StorageFeatureTxHistoryBackfill, 0, nil)
	require.False(t, m.txReady.Load(), "a stopped worker cannot restore readiness")

	m.wg.Done()
	require.NoError(t, n.stopStorageFeatureBackfill(t.Context()))
	require.Nil(t, n.storageFeatureBackfill.Load())
}

func TestHistoryExpiryCallbacksRemainBoundToTheirBackfillManager(t *testing.T) {
	t.Parallel()
	n := &Node{}
	first := &storageFeatureBackfill{node: n}
	second := &storageFeatureBackfill{node: n}
	n.storageFeatureBackfill.Store(first)
	cfg := n.newHistoryExpiryPrunerConfig(first)
	n.storageFeatureBackfill.Store(second)

	release, err := cfg.ExpireGuard(t.Context(), 1, nil)
	require.NoError(t, err)
	require.NotNil(t, release)
	require.False(t, first.expiryMu.TryLock())
	require.True(t, second.expiryMu.TryLock())
	second.expiryMu.Unlock()
	release()
	require.True(t, first.expiryMu.TryLock())
	first.expiryMu.Unlock()
}

func TestStorageFeatureBackfillStopsAfterHistoryExpiry(t *testing.T) {
	t.Parallel()
	n := &Node{}
	n.storageFeatureBackfill.Store(&storageFeatureBackfill{node: n})
	n.historyExpiry = n.newHistoryExpiryPruner()

	stops := n.quiesceComponentStops()
	require.Len(t, stops, 2)
	require.Equal(t, "history expiry", stops[0].name)
	require.Equal(t, "storage feature backfill", stops[1].name)
}

func setDatumFeatureProgress(
	t *testing.T,
	db *database.Database,
	index, slot, floor uint64,
	complete bool,
) {
	t.Helper()
	cp := &models.BackfillCheckpoint{
		Phase:         datumIndexBackfillPhase,
		LastIndexID:   &index,
		LastSlot:      slot,
		LastBlockHash: bytes.Repeat([]byte{byte(slot)}, 32),
		StartedAt:     time.Unix(1, 0),
		UpdatedAt:     time.Unix(2, 0),
		Completed:     complete,
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			if err := db.Metadata().SetSyncState(
				datumIndexFloorKey,
				strconv.FormatUint(floor, 10),
				txn.Metadata(),
			); err != nil {
				return err
			}
			return db.Metadata().SetBackfillCheckpoint(cp, txn.Metadata())
		},
	))
}

func TestStorageFeatureResumePreservesProgressOnBlockReadError(t *testing.T) {
	t.Parallel()
	c := newFeatureChain(t, 2)
	progress := c.seedTxIndex(t)
	require.NoError(t, c.worker.backfillDatums(t.Context()))
	last := c.blocks[1]
	db := c.node.db
	// An unreadable index entry does not establish that the block rolled back.
	require.NoError(t, db.BlockBlobTxn().Do(func(txn *database.Txn) error {
		return db.Blob().Set(
			txn.Blob(), types.BlockBlobIndexKey(last.ID), []byte{1},
		)
	}))
	_, readErr := db.BlockByIndex(last.ID, nil)
	require.Error(t, readErr)

	t.Run("transactions", func(t *testing.T) {
		_, _, _, _, err := c.worker.txResume(t.Context(), &progress)
		require.ErrorContains(t, err, readErr.Error())
		stored, err := c.node.utxoSet.TxIndexBackfillProgress()
		require.NoError(t, err)
		require.NotNil(t, stored)
		require.NotNil(t, stored.Lineage)
		require.Equal(t, last.ID, stored.Lineage.Index)
	})
	t.Run("datums", func(t *testing.T) {
		meta := c.node.datumIndexDB.Metadata()
		cp, err := meta.GetBackfillCheckpoint(datumIndexBackfillPhase, nil)
		require.NoError(t, err)
		_, _, _, _, err = c.worker.datumResume(t.Context(), cp)
		require.ErrorContains(t, err, readErr.Error())
		stored, err := meta.GetBackfillCheckpoint(datumIndexBackfillPhase, nil)
		require.NoError(t, err)
		require.NotNil(t, stored)
		require.Equal(t, &last.ID, stored.LastIndexID)
	})
}

// A Mithril-shaped store has retained blocks before its imported live-state
// anchor but no transaction-index rows for them. The feature resumes after an
// already committed block and fills the remainder without ledger replay.
func TestTransactionHistoryBackfillResumesFromRetainedBlocks(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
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

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	var hashes [][]byte
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
		for _, tx := range block.Transactions() {
			hashes = append(hashes, tx.Hash().Bytes())
		}
	}
	require.NotEmpty(t, hashes)
	last := blocks[len(blocks)-1]
	setLiveSetTipForTest(t, set, ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()))
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	})
	missing, err := ls.TransactionByHash(t.Context(), hashes[len(hashes)-1])
	require.NoError(t, err)
	require.Nil(t, missing)

	first, err := db.BlockAtOrAfterIndex(database.BlockInitialIndex, nil)
	require.NoError(t, err)
	firstTxs, err := ls.BlockTransactions(t.Context(), first)
	require.NoError(t, err)
	firstEntries, err := ledger.TxIndexEntriesForBlock(
		ocommon.NewPoint(first.Slot, first.Hash),
		firstTxs,
	)
	require.NoError(t, err)
	require.NoError(t, set.MergeTxIndexBackfill(
		firstEntries,
		ledger.TxIndexBackfillProgress{
			Cursor: first.ID + 1,
			Floor:  first.Slot,
			Lineage: &ledger.TxIndexBackfillLineage{
				Index: first.ID, Slot: first.Slot, Hash: first.Hash,
			},
		},
		0,
	))

	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}
	require.NoError(t, worker.backfillTransactions(t.Context()))

	for _, hash := range hashes {
		got, err := ls.TransactionByHash(t.Context(), hash)
		require.NoError(t, err)
		require.NotNil(t, got, "transaction %x", hash)
	}
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.True(t, progress.Complete)
	require.Equal(t, first.Slot, progress.Floor)

	// A completed restart is idempotent and remains complete while it checks
	// for blocks after the persisted cursor.
	require.NoError(t, worker.backfillTransactions(t.Context()))
	restarted, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Equal(t, progress, restarted)

	worker.txEnabled = true
	worker.txReady.Store(true)
	worker.setTip(
		plugin.StorageFeatureTxHistoryBackfill,
		ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		last.BlockNumber(),
	)
	ready, err := worker.readiness(utxorpc.ReadinessTxHistory)
	require.NoError(t, err)
	require.True(t, ready)
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber()+1, last.Hash().Bytes()),
		BlockNumber: last.BlockNumber() + 1,
	})
	ready, err = worker.readiness(utxorpc.ReadinessTxHistory)
	require.NoError(t, err)
	require.False(t, ready, "a newer ledger tip is unavailable until indexed")
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	})

	// The query database keeps the manager it was constructed with. Quiescing
	// the node can clear its manager pointer while the API is still draining.
	n.config.storageFeatures = []plugin.StorageFeature{
		plugin.StorageFeatureTxHistoryBackfill,
	}
	n.storageFeatureBackfill.Store(worker)
	queryDB := n.utxorpcQueryDatabase()
	n.storageFeatureBackfill.Store(nil)
	featureReadiness, ok := queryDB.(utxorpc.QueryFeatureReadiness)
	require.True(t, ok)
	ready, err = featureReadiness.ReadyFeature(utxorpc.ReadinessTxHistory)
	require.NoError(t, err)
	require.True(t, ready)
	n.storageFeatureBackfill.Store(worker)
	require.NoError(t, n.stopStorageFeatureBackfill(t.Context()))
	ready, err = featureReadiness.ReadyFeature(utxorpc.ReadinessTxHistory)
	require.NoError(t, err)
	require.False(t, ready, "stopping the captured manager fails closed")
}

func TestTransactionHistoryBackfillStartsAfterExpiredBlocks(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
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

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	hashes := make([][][]byte, 0, len(blocks))
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
		blockHashes := make([][]byte, 0, len(block.Transactions()))
		for _, tx := range block.Transactions() {
			blockHashes = append(blockHashes, tx.Hash().Bytes())
		}
		hashes = append(hashes, blockHashes)
	}
	first, err := db.BlockAtOrAfterIndex(database.BlockInitialIndex, nil)
	require.NoError(t, err)
	_, _, err = db.PruneBlock(t.Context(), first.Slot, first.Hash)
	require.NoError(t, err)
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey,
		strconv.FormatUint(first.Slot, 10),
		nil,
	))
	last := blocks[len(blocks)-1]
	setLiveSetTipForTest(t, set, ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()))
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	})

	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}
	require.NoError(t, worker.backfillTransactions(t.Context()))

	for _, hash := range hashes[0] {
		entry, err := set.TxIndexEntry(hash)
		require.NoError(t, err)
		require.Nil(t, entry)
	}
	for _, blockHashes := range hashes[1:] {
		for _, hash := range blockHashes {
			entry, err := set.TxIndexEntry(hash)
			require.NoError(t, err)
			require.NotNil(t, entry)
		}
	}
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.True(t, progress.Complete)
	require.Equal(t, blocks[1].SlotNumber(), progress.Floor)
}

func TestTransactionHistoryBackfillSkipsRepeatedLeiosClosureTransactions(
	t *testing.T,
) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	scenario, err := leiosclosurefixture.New()
	require.NoError(t, err)
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	scenario.StoreChain(t, db)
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

	firstPoint := ocommon.NewPoint(
		leiosclosurefixture.AnnouncingSlot-1,
		bytes.Repeat([]byte{0x41}, 32),
	)
	firstEntries, err := ledger.TxIndexEntriesForBlock(
		firstPoint,
		scenario.Txs,
	)
	require.NoError(t, err)
	require.Len(t, firstEntries, 2)
	require.NoError(t, set.ApplyLedgerChanges(
		&firstPoint,
		ledger.LedgerChanges{TxIndex: firstEntries[:1]},
	))
	certifyingPoint := ocommon.NewPoint(
		scenario.Certifying.SlotNumber(),
		scenario.Certifying.Hash().Bytes(),
	)
	setLiveSetTipForTest(t, set, certifyingPoint)
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       certifyingPoint,
		BlockNumber: scenario.Certifying.BlockNumber(),
	})

	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}
	require.NoError(t, worker.backfillTransactions(t.Context()))

	repeated, err := set.TxIndexEntry(firstEntries[0].Hash)
	require.NoError(t, err)
	require.NotNil(t, repeated)
	require.Equal(t, firstPoint.Slot, repeated.Slot)
	require.Equal(t, firstPoint.Hash, repeated.BlockHash)

	newEntry, err := set.TxIndexEntry(firstEntries[1].Hash)
	require.NoError(t, err)
	require.NotNil(t, newEntry)
	require.Equal(t, certifyingPoint.Slot, newEntry.Slot)
	require.Equal(t, certifyingPoint.Hash, newEntry.BlockHash)
	require.Equal(t, firstEntries[1].BlockIndex, newEntry.BlockIndex)
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress)
	require.True(t, progress.Complete)
	require.Equal(t, scenario.Certifying.Hash().Bytes(), progress.Lineage.Hash)
}

func TestTransactionHistoryBackfillFinishesEmptyResetProgress(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	n := &Node{db: db, utxoSet: set}
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	worker := &storageFeatureBackfill{node: n}

	require.NoError(t, worker.finishTransactionBackfill(
		&ledger.TxIndexBackfillProgress{},
		0,
		0,
		0,
		time.Now(),
		set.DataBytes(),
		0,
		0,
	))
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
}

func TestDatumBackfillStartsAfterExpiredBlocks(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(
		t,
		db,
		dbtest.IndexerOptions{},
	)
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

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
	}
	first, err := db.BlockAtOrAfterIndex(database.BlockInitialIndex, nil)
	require.NoError(t, err)
	_, _, err = db.PruneBlock(t.Context(), first.Slot, first.Hash)
	require.NoError(t, err)
	require.NoError(t, db.SetChainState(
		database.HistoryExpiryCursorKey,
		strconv.FormatUint(first.Slot, 10),
		nil,
	))
	last := blocks[len(blocks)-1]
	setLiveSetTipForTest(t, set, ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()))
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	})

	n := &Node{db: db, datumIndexDB: datumDB, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}
	require.NoError(t, worker.backfillDatums(t.Context()))
	cp, err := datumDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.True(t, cp.Completed)
	require.Equal(t, last.SlotNumber(), cp.LastSlot)
	floor, err := datumDB.Metadata().GetSyncState(datumIndexFloorKey, nil)
	require.NoError(t, err)
	require.Equal(t, strconv.FormatUint(blocks[1].SlotNumber(), 10), floor)
}

// History expiry is bounded by the least advanced enabled feature cursor,
// including an incomplete backfill. It cannot prune a block neither worker has
// consumed yet.
func TestHistoryExpiryCeilingFollowsStorageFeatureBackfills(t *testing.T) {
	t.Parallel()
	waiting := &Node{}
	waiting.config.storageFeatures = []plugin.StorageFeature{
		plugin.StorageFeatureTxHistoryBackfill,
	}
	_, ok, err := waiting.historyExpiryCeilingWithManager(t.Context(), nil)
	require.NoError(t, err)
	require.False(t, ok, "expiry started before the feature worker")

	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	setDatumFeatureProgress(t, datumDB, 5, 30, 10, false)
	require.NoError(t, set.MergeTxIndexBackfill(
		nil,
		ledger.TxIndexBackfillProgress{
			Cursor: 9,
			Floor:  10,
			Lineage: &ledger.TxIndexBackfillLineage{
				Index: 8,
				Slot:  40,
				Hash:  bytes.Repeat([]byte{0x40}, 32),
			},
		},
		0,
	))
	n := &Node{db: db, datumIndexDB: datumDB, utxoSet: set}
	m := &storageFeatureBackfill{
		node:         n,
		datumEnabled: true,
		txEnabled:    true,
		datumWake:    make(chan struct{}, 1),
		txWake:       make(chan struct{}, 1),
	}
	n.storageFeatureBackfill.Store(m)

	ceiling, ok, err := n.historyExpiryCeilingWithManager(t.Context(), m)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(30), ceiling)
}

func TestHistoryExpiryStorageFeatureHooksAreNoOpsWhenDisabled(t *testing.T) {
	t.Parallel()
	n := &Node{}

	release, err := n.storageFeatureExpiryGuardWithManager(
		t.Context(), 20, nil, nil,
	)
	require.NoError(t, err)
	require.Nil(t, release)
	require.NoError(t, n.prepareIndexerBlockExpiryWithManager(
		t.Context(), 20, nil, nil,
	))
	ceiling, ok, err := n.historyExpiryCeilingWithManager(t.Context(), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, ^uint64(0), ceiling)
}

func TestAPIIndexerOwnsHistoryExpiryDespiteDeclaredFeatures(t *testing.T) {
	t.Parallel()
	ledgerDB, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	idx, err := dbtest.NewIndexerDatabase(
		t,
		ledgerDB,
		dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	store, err := indexerdb.NewStore(idx, idx, 10)
	require.NoError(t, err)
	n := &Node{indexerDB: idx, indexerStore: store}
	n.config.storageFeatures = []plugin.StorageFeature{
		plugin.StorageFeatureDatumIndex,
		plugin.StorageFeatureTxHistoryBackfill,
	}

	release, err := n.storageFeatureExpiryGuardWithManager(
		t.Context(), 20, nil, nil,
	)
	require.NoError(t, err)
	require.Nil(t, release)
	_, ok, err := n.historyExpiryCeilingWithManager(t.Context(), nil)
	require.NoError(t, err)
	require.False(t, ok, "the empty full IndexerDB remains the only ceiling")
}

// Before expiry, ready feature data that can name the block is synchronously
// reset under the expiry guard. Readiness falls before the block can disappear,
// stale transaction rows are removed, and both workers are woken to rebuild
// from the new retained-history floor.
func TestHistoryExpiryResetsReadyStorageFeaturesBeforePruning(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	set := livesettest.OpenLedgerDB(t, db)
	setDatumFeatureProgress(t, datumDB, 5, 30, 10, true)
	txHash := bytes.Repeat([]byte{0xa1}, 32)
	blockHash := bytes.Repeat([]byte{0xb1}, 32)
	require.NoError(t, set.MergeTxIndexBackfill(
		[]ledger.TxIndexEntry{{
			Hash: txHash, BlockHash: blockHash, Slot: 20, Type: 7, Valid: true,
		}},
		ledger.TxIndexBackfillProgress{
			Cursor:   9,
			Floor:    10,
			Complete: true,
			Lineage: &ledger.TxIndexBackfillLineage{
				Index: 8,
				Slot:  40,
				Hash:  bytes.Repeat([]byte{0x40}, 32),
			},
		},
		0,
	))
	n := &Node{db: db, datumIndexDB: datumDB, utxoSet: set}
	n.config.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	m := &storageFeatureBackfill{
		node:         n,
		datumEnabled: true,
		txEnabled:    true,
		datumWake:    make(chan struct{}, 1),
		txWake:       make(chan struct{}, 1),
	}
	m.datumReady.Store(true)
	m.txReady.Store(true)
	n.storageFeatureBackfill.Store(m)

	release, err := n.storageFeatureExpiryGuardWithManager(
		t.Context(), 20, blockHash, m,
	)
	require.NoError(t, err)
	require.NotNil(t, release)
	require.NoError(t, n.prepareIndexerBlockExpiryWithManager(
		t.Context(),
		20,
		blockHash,
		m,
	))
	release()

	require.False(t, m.datumReady.Load())
	require.False(t, m.txReady.Load())
	select {
	case <-m.datumWake:
	default:
		t.Fatal("datum worker was not woken after expiry reset")
	}
	select {
	case <-m.txWake:
	default:
		t.Fatal("transaction worker was not woken after expiry reset")
	}
	cp, err := datumDB.Metadata().GetBackfillCheckpoint(
		datumIndexBackfillPhase,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Nil(t, cp.LastIndexID)
	require.False(t, cp.Completed)
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.Nil(t, progress)
	stale, err := set.TxIndexEntry(txHash)
	require.NoError(t, err)
	require.Nil(t, stale)
}

func TestDatumTransactionsUseCertifiedClosurePayloads(t *testing.T) {
	t.Parallel()
	scenario, err := leiosclosurefixture.NewWithPayloads()
	require.NoError(t, err)
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	scenario.StoreChain(t, db)

	worker := &storageFeatureBackfill{node: &Node{db: db}}
	block := leiosclosurefixture.Model(scenario.Certifying)
	transactions, offsets, err := worker.datumTransactions(
		t.Context(), block, scenario.Certifying,
	)
	require.NoError(t, err)
	require.Len(t, transactions, len(scenario.Txs))
	for i := range scenario.Txs {
		require.Equal(t, scenario.Txs[i].Hash(), transactions[i].Hash())
	}
	require.NotNil(t, offsets)
	require.NotNil(t, offsets.Payloads)

	encoded, err := offsets.Payloads.LocatePayload(
		leiosclosurefixture.PayloadDatum,
	)
	require.NoError(t, err)
	require.True(t, types.IsEndorserOffset(encoded))
	offset, err := types.DecodeEndorserOffset(encoded)
	require.NoError(t, err)
	require.Equal(t, leiosclosurefixture.AnnouncingSlot, offset.BlockSlot)
	require.Equal(t, scenario.EBHash.Bytes(), offset.BlockHash[:])
	resolved, err := db.ResolvePayload(encoded)
	require.NoError(t, err)
	require.Equal(t, leiosclosurefixture.PayloadDatum, resolved)
}

// A quiesce that failed without closing storage resumes into
// openStorageFeatureStores with the previous store and worker still held. The
// store closes before a second one opens over the same profile.
func TestOpenStorageFeatureStoresReleasesPreviousStore(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	datumDB, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	n := &Node{db: db, datumIndexDB: datumDB}
	n.config.logger = logger
	n.config.storageFeatures = []plugin.StorageFeature{
		plugin.StorageFeatureDatumIndex,
	}
	m := &storageFeatureBackfill{node: n, stopDone: make(chan struct{})}
	n.storageFeatureBackfill.Store(m)

	// The open itself fails here: there is no plugin host. What matters is
	// that nothing still points at the previous store or its worker.
	require.Error(t, n.openStorageFeatureStores(t.Context()))
	require.Nil(t, n.datumIndexDB, "previous store left open")
	require.Nil(t, n.storageFeatureBackfill.Load(), "previous worker left running")
}

// The backfill writes no row for a block after the LedgerDB tip. Live apply
// indexes such a block when the ledger applies it, and an endorser block's
// transaction already indexed by the backfill it would skip as applied
// (#7392). A block the ledger never applies, an orphan, must leave no row.
func TestTransactionHistoryBackfillSkipsBlocksAfterLedgerDBTip(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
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

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	hashes := make([][][]byte, 0, len(blocks))
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
		blockHashes := make([][]byte, 0, len(block.Transactions()))
		for _, tx := range block.Transactions() {
			blockHashes = append(blockHashes, tx.Hash().Bytes())
		}
		require.NotEmpty(t, blockHashes)
		hashes = append(hashes, blockHashes)
	}
	applied, last := blocks[0], blocks[len(blocks)-1]
	setLiveSetTipForTest(
		t, set, ocommon.NewPoint(applied.SlotNumber(), applied.Hash().Bytes()),
	)
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point:       ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes()),
		BlockNumber: last.BlockNumber(),
	})

	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}
	require.NoError(t, worker.backfillTransactions(t.Context()))

	for i, blockHashes := range hashes {
		for _, hash := range blockHashes {
			entry, err := set.TxIndexEntry(hash)
			require.NoError(t, err)
			if i == 0 {
				require.NotNil(t, entry, "applied block's transaction %x", hash)
				continue
			}
			require.Nil(t, entry, "unapplied block's transaction %x", hash)
		}
	}
	progress, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, progress.Lineage)
	require.Equal(t, last.SlotNumber(), progress.Lineage.Slot)
}

// setLiveSetTipForTest moves the LedgerDB tip to point, as applying the blocks
// up to it would. The transaction-history backfill writes rows only for
// blocks at or before that tip.
func setLiveSetTipForTest(t *testing.T, set *utxoset.Set, point ocommon.Point) {
	t.Helper()
	require.NoError(t, set.ApplyUtxoChanges(&point, nil))
}

// setLedgerTipForTest persists tip as the applied tip and reloads the
// ledger's in-memory view of it. The ledger must not have been started.
func setLedgerTipForTest(
	t *testing.T,
	ls *ledger.LedgerState,
	tip ochainsync.Tip,
) {
	t.Helper()
	require.NoError(t, ls.Database().SetTip(tip, nil))
	require.NoError(t, ls.PrepareEpochCacheForStartup(t.Context()))
}

func devnetNodeConfigForTest(t *testing.T) *cardano.CardanoNodeConfig {
	t.Helper()
	cfg, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS, cardano.EmbeddedConfigPath("devnet"),
	)
	require.NoError(t, err)
	return cfg
}

// newBackfillStepFixture builds a node holding three canonical blocks and runs
// one transaction-history backfill step, so the iterator has scanned the index
// keys of the remaining blocks. It returns the database, the live set, the
// blocks, the worker, and a function that runs the next step.
func newBackfillStepFixture(t *testing.T) (
	*database.Database,
	*utxoset.Set,
	[]gledger.Block,
	*storageFeatureBackfill,
	func() (bool, error),
) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{DataDir: t.TempDir()},
	)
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

	blocks, err := testfixtures.GenerateConwayChainWithTransactions(3)
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, db.BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Cbor:     block.Cbor(),
			Slot:     block.SlotNumber(),
			Number:   block.BlockNumber(),
			Type:     uint(block.Type()),
		}, nil))
	}
	last := blocks[len(blocks)-1]
	lastPoint := ocommon.NewPoint(last.SlotNumber(), last.Hash().Bytes())
	setLiveSetTipForTest(t, set, lastPoint)
	setLedgerTipForTest(t, ls, ochainsync.Tip{
		Point: lastPoint, BlockNumber: last.BlockNumber(),
	})

	n := &Node{db: db, utxoSet: set, ledgerState: ls}
	n.config.logger = logger
	worker := &storageFeatureBackfill{node: n}

	endSlot := last.SlotNumber()
	iterator, err := db.CanonicalBlocksFromIndex(
		t.Context(), database.BlockInitialIndex, nil, &endSlot,
	)
	require.NoError(t, err)
	t.Cleanup(iterator.Close)
	var (
		progress            *ledger.TxIndexBackfillProgress
		floor               uint64
		floorSet            bool
		raises              uint64
		blocksScanned       uint64
		transactionsIndexed uint64
	)
	step := func() (bool, error) {
		return worker.backfillTransactionStep(
			t.Context(), iterator, &progress, &floor, &floorSet, &raises,
			false, worker.txGen.Load(), &blocksScanned, &transactionsIndexed,
		)
	}
	done, err := step()
	require.NoError(t, err)
	require.False(t, done)
	return db, set, blocks, worker, step
}

// A rollback that removes blocks after the iterator has scanned its batch of
// canonical index keys makes the later index read miss. That is a removal, not
// corruption: the pass must restart, and the restarted pass must finish.
func TestTransactionHistoryBackfillRestartsWhenRollbackRemovesScannedBlocks(
	t *testing.T,
) {
	t.Parallel()
	db, set, blocks, worker, step := newBackfillStepFixture(t)

	// Remove the two blocks after the first the way a rollback does, while
	// the iterator still holds their scanned index keys.
	for _, block := range blocks[1:] {
		removed, err := database.BlockByPoint(
			t.Context(), db,
			ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes()),
		)
		require.NoError(t, err)
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return database.BlockDeleteTxn(txn, removed)
			},
		))
	}

	_, err := step()
	require.ErrorIs(t, err, errStorageFeatureBackfillReset)

	// The restarted pass sees only the surviving block and finishes.
	require.NoError(t, worker.backfillTransactions(t.Context()))
	final, err := set.TxIndexBackfillProgress()
	require.NoError(t, err)
	require.NotNil(t, final.Lineage)
	require.Equal(t, blocks[0].SlotNumber(), final.Lineage.Slot)
}

// A block genuinely missing from the store while its canonical index entry is
// still present is corruption, not a rollback: the pass must report it rather
// than restart.
func TestTransactionHistoryBackfillErrorsWhenIndexedBlockBodyIsMissing(
	t *testing.T,
) {
	t.Parallel()
	db, _, blocks, _, step := newBackfillStepFixture(t)

	missing := blocks[1]
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return txn.BlobStore().Delete(
				txn.Blob(),
				types.BlockBlobKey(missing.SlotNumber(), missing.Hash().Bytes()),
			)
		},
	))

	_, err := step()
	require.Error(t, err)
	require.NotErrorIs(t, err, errStorageFeatureBackfillReset)
	require.ErrorIs(t, err, types.ErrBlobKeyNotFound)
}
