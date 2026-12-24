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
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/api/utxorpc"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	internalplugins "github.com/blinklabs-io/dingo/internal/plugins"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/plugin"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

const (
	datumIndexBackfillPhase = "datum_index/v1"
	datumIndexFloorKey      = "storage_feature/datum_index/v1/floor"
)

var errStorageFeatureBackfillReset = errors.New(
	"storage feature backfill was invalidated",
)

type storageFeatureBackfill struct {
	node         *Node
	datumEnabled bool
	txEnabled    bool
	datumReady   atomic.Bool
	txReady      atomic.Bool
	datumFloor   atomic.Uint64
	txFloor      atomic.Uint64
	datumGen     atomic.Uint64
	txGen        atomic.Uint64
	// datumFloorRaises and txFloorRaises count the floors history expiry
	// raised under expiryMu. They are kept apart from the generations: a
	// raised floor leaves every indexed row valid, so it must not discard a
	// pass or a read the way a rollback does.
	datumFloorRaises atomic.Uint64
	txFloorRaises    atomic.Uint64
	expiryMu         sync.RWMutex

	mu       sync.Mutex
	stopOnce sync.Once
	stopDone chan struct{}
	stopping bool
	datumErr error
	txErr    error
	datumTip ocommon.Point
	txTip    ocommon.Point
	// datumTipNumber and txTipNumber are the block numbers of datumTip and
	// txTip, which readiness compares with the ledger tip.
	datumTipNumber uint64
	txTipNumber    uint64
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	datumWake      chan struct{}
	txWake         chan struct{}
	tipSub         event.EventSubscriberId
	rollbackSub    event.EventSubscriberId
}

func (n *Node) openStorageFeatureStores(ctx context.Context) error {
	if n.hasIndexerDB() ||
		!n.storageFeatureEnabled(plugin.StorageFeatureDatumIndex) {
		return nil
	}
	// A quiesce that failed without closing storage resumes through here
	// with the previous store and its backfill worker still held. A second
	// store over the same profile would leak the first one's pool and
	// goroutines, so the worker stops and the store closes first.
	if err := n.stopStorageFeatureBackfill(ctx); err != nil {
		return err
	}
	if err := n.closeStorageFeatureStores(); err != nil {
		return err
	}
	deps, err := n.storageDependencies(n.config.dataDir)
	if err != nil {
		return err
	}
	deps.PromRegistry = n.config.promRegistry
	selections := n.storageSelections()
	selections.IndexerProfile = string(plugin.StorageFeatureDatumIndex)
	db, err := internalplugins.OpenIndexerDatabase(
		ctx,
		n.pluginHost,
		n.db,
		n.databaseConfig(),
		selections,
		deps,
	)
	if err != nil {
		return fmt.Errorf("open datum index: %w", err)
	}
	n.datumIndexDB = db
	return nil
}

func (n *Node) closeStorageFeatureStores() error {
	if n.datumIndexDB == nil {
		return nil
	}
	db := n.datumIndexDB
	n.datumIndexDB = nil
	if err := db.Close(); err != nil {
		return fmt.Errorf("datum index close: %w", err)
	}
	return nil
}

func (n *Node) startStorageFeatureBackfill(ctx context.Context) error {
	if n.hasIndexerDB() {
		return nil
	}
	m := &storageFeatureBackfill{
		node: n,
		datumEnabled: n.storageFeatureEnabled(
			plugin.StorageFeatureDatumIndex,
		),
		txEnabled: n.storageFeatureEnabled(
			plugin.StorageFeatureTxHistoryBackfill,
		),
		datumWake: make(chan struct{}, 1),
		txWake:    make(chan struct{}, 1),
		stopDone:  make(chan struct{}),
	}
	if !m.datumEnabled && !m.txEnabled {
		return nil
	}
	if m.datumEnabled && n.datumIndexDB == nil {
		return errors.New("datum-index feature has no database")
	}
	workerCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.tipSub = n.eventBus.SubscribeFunc(ledger.TipEventType, func(event.Event) {
		m.wake()
	})
	// A rollback withdraws readiness at once: the feature still holds the
	// rolled-back block until its worker rewinds, so it must not answer.
	m.rollbackSub = n.eventBus.SubscribeFunc(
		chain.ChainUpdateEventType,
		func(evt event.Event) {
			if _, ok := evt.Data.(chain.ChainRollbackEvent); !ok {
				return
			}
			if m.datumEnabled {
				m.invalidate(plugin.StorageFeatureDatumIndex)
			}
			if m.txEnabled {
				m.invalidate(plugin.StorageFeatureTxHistoryBackfill)
			}
		},
	)
	n.storageFeatureBackfill.Store(m)
	if m.datumEnabled {
		m.wg.Add(1)
		go m.run(workerCtx, plugin.StorageFeatureDatumIndex, m.datumWake)
	}
	if m.txEnabled {
		m.wg.Add(1)
		go m.run(
			workerCtx,
			plugin.StorageFeatureTxHistoryBackfill,
			m.txWake,
		)
	}
	return nil
}

func (m *storageFeatureBackfill) wake() {
	if m.datumEnabled {
		m.wakeFeature(plugin.StorageFeatureDatumIndex)
	}
	if m.txEnabled {
		m.wakeFeature(plugin.StorageFeatureTxHistoryBackfill)
	}
}

// invalidate withdraws a feature's readiness, discards any outstanding result,
// and wakes the worker. A new block only wakes the worker.
func (m *storageFeatureBackfill) invalidate(feature plugin.StorageFeature) {
	m.withdrawReadiness(feature)
	m.wakeFeature(feature)
}

func (m *storageFeatureBackfill) withdrawReadiness(feature plugin.StorageFeature) {
	m.mu.Lock()
	switch feature {
	case plugin.StorageFeatureDatumIndex:
		m.datumGen.Add(1)
		m.datumReady.Store(false)
	case plugin.StorageFeatureTxHistoryBackfill:
		m.txGen.Add(1)
		m.txReady.Store(false)
	case plugin.StorageFeatureBark,
		plugin.StorageFeatureBlockfrost,
		plugin.StorageFeatureCIP26,
		plugin.StorageFeatureKupo,
		plugin.StorageFeatureMCP,
		plugin.StorageFeatureMesh,
		plugin.StorageFeatureMidnight,
		plugin.StorageFeatureOgmios,
		plugin.StorageFeatureOffchainMetadata,
		plugin.StorageFeatureUtxorpc:
	default:
	}
	m.mu.Unlock()
}

func (m *storageFeatureBackfill) wakeFeature(feature plugin.StorageFeature) {
	switch feature {
	case plugin.StorageFeatureDatumIndex:
		select {
		case m.datumWake <- struct{}{}:
		default:
		}
	case plugin.StorageFeatureTxHistoryBackfill:
		select {
		case m.txWake <- struct{}{}:
		default:
		}
	case plugin.StorageFeatureBark,
		plugin.StorageFeatureBlockfrost,
		plugin.StorageFeatureCIP26,
		plugin.StorageFeatureKupo,
		plugin.StorageFeatureMCP,
		plugin.StorageFeatureMesh,
		plugin.StorageFeatureMidnight,
		plugin.StorageFeatureOgmios,
		plugin.StorageFeatureOffchainMetadata,
		plugin.StorageFeatureUtxorpc:
	default:
	}
}

func (m *storageFeatureBackfill) run(
	ctx context.Context,
	feature plugin.StorageFeature,
	wake <-chan struct{},
) {
	defer m.wg.Done()
	for {
		var err error
		generation := m.generation(feature)
		switch feature {
		case plugin.StorageFeatureDatumIndex:
			err = m.backfillDatums(ctx)
		case plugin.StorageFeatureTxHistoryBackfill:
			err = m.backfillTransactions(ctx)
		case plugin.StorageFeatureBark,
			plugin.StorageFeatureBlockfrost,
			plugin.StorageFeatureCIP26,
			plugin.StorageFeatureKupo,
			plugin.StorageFeatureMCP,
			plugin.StorageFeatureMesh,
			plugin.StorageFeatureMidnight,
			plugin.StorageFeatureOgmios,
			plugin.StorageFeatureOffchainMetadata,
			plugin.StorageFeatureUtxorpc:
			return
		default:
			return
		}
		if !m.publishResult(feature, generation, err) {
			if ctx.Err() != nil {
				return
			}
			continue
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			m.node.config.logger.Error(
				"storage feature backfill failed",
				"feature", feature,
				"error", err,
			)
		}
		if err == nil {
			select {
			case <-ctx.Done():
				return
			case <-wake:
			}
			continue
		}
		retry := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			if !retry.Stop() {
				select {
				case <-retry.C:
				default:
				}
			}
			return
		case <-wake:
			if !retry.Stop() {
				select {
				case <-retry.C:
				default:
				}
			}
		case <-retry.C:
		}
	}
}

// Sample readiness and generation under the same lock as invalidation.
// A missing worker leaves an enabled index unavailable during startup.
func (m *storageFeatureBackfill) datumReadGeneration() (uint64, bool) {
	if m == nil {
		return 0, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.datumGen.Load(), m.datumReady.Load() && !m.stopping
}

// generation changes when a feature loses readiness.
func (m *storageFeatureBackfill) generation(
	feature plugin.StorageFeature,
) uint64 {
	switch feature {
	case plugin.StorageFeatureDatumIndex:
		return m.datumGen.Load()
	case plugin.StorageFeatureTxHistoryBackfill:
		return m.txGen.Load()
	case plugin.StorageFeatureBark,
		plugin.StorageFeatureBlockfrost,
		plugin.StorageFeatureCIP26,
		plugin.StorageFeatureKupo,
		plugin.StorageFeatureMCP,
		plugin.StorageFeatureMesh,
		plugin.StorageFeatureMidnight,
		plugin.StorageFeatureOgmios,
		plugin.StorageFeatureOffchainMetadata,
		plugin.StorageFeatureUtxorpc:
	default:
	}
	return 0
}

func (m *storageFeatureBackfill) publishResult(
	feature plugin.StorageFeature,
	generation uint64,
	err error,
) bool {
	// Rollback and reset invalidation change the generation under mu, which
	// also guards readiness.
	m.mu.Lock()
	defer m.mu.Unlock()
	if errors.Is(err, errStorageFeatureBackfillReset) ||
		generation != m.generation(feature) {
		return false
	}
	ready := err == nil && !m.stopping
	switch feature {
	case plugin.StorageFeatureDatumIndex:
		m.datumErr = err
		// A successful retry can hide a failed pass from an in-flight read.
		if !ready && m.datumReady.Load() {
			m.datumGen.Add(1)
		}
		m.datumReady.Store(ready)
	case plugin.StorageFeatureTxHistoryBackfill:
		m.txErr = err
		if !ready && m.txReady.Load() {
			m.txGen.Add(1)
		}
		m.txReady.Store(ready)
	case plugin.StorageFeatureBark,
		plugin.StorageFeatureBlockfrost,
		plugin.StorageFeatureCIP26,
		plugin.StorageFeatureKupo,
		plugin.StorageFeatureMCP,
		plugin.StorageFeatureMesh,
		plugin.StorageFeatureMidnight,
		plugin.StorageFeatureOgmios,
		plugin.StorageFeatureOffchainMetadata,
		plugin.StorageFeatureUtxorpc:
	default:
	}
	return true
}

func (m *storageFeatureBackfill) readiness(
	kind utxorpc.ReadinessKind,
) (bool, error) {
	var feature plugin.StorageFeature
	var ready *atomic.Bool
	var tip ocommon.Point
	var number uint64
	var backfillErr error
	m.mu.Lock()
	switch kind {
	case utxorpc.ReadinessDatumIndex:
		if m.datumEnabled {
			feature = plugin.StorageFeatureDatumIndex
			ready, backfillErr = &m.datumReady, m.datumErr
			tip, number = m.datumTip, m.datumTipNumber
		}
	case utxorpc.ReadinessTxHistory:
		if m.txEnabled {
			feature = plugin.StorageFeatureTxHistoryBackfill
			ready, backfillErr = &m.txReady, m.txErr
			tip, number = m.txTip, m.txTipNumber
		}
	case utxorpc.ReadinessCurrent:
	default:
	}
	generation := m.generation(feature)
	m.mu.Unlock()
	if ready == nil {
		return true, nil
	}
	if backfillErr != nil || !ready.Load() {
		return false, backfillErr
	}
	// A blob provider can require remote reads. Leave rollback free to
	// invalidate the pass while checking lineage.
	ok, err := m.featureTipReady(tip, number)
	return ok && ready.Load() && generation == m.generation(feature), err
}

// featureTipReady checks both points against the same view of the block
// index. The chain can switch to a new branch before the applied ledger
// tip has moved to it.
func (m *storageFeatureBackfill) featureTipReady(
	tip ocommon.Point,
	number uint64,
) (bool, error) {
	ledgerTip := m.node.ledgerState.Tip()
	if tip.Slot > ledgerTip.Point.Slot || number > ledgerTip.BlockNumber ||
		ledgerTip.BlockNumber-number > m.node.config.indexerMaxReadyLagBlocks {
		return false, nil
	}
	if len(ledgerTip.Point.Hash) == 0 {
		return len(tip.Hash) == 0, nil
	}
	txn := m.node.db.BlobTxn(false)
	defer txn.Rollback() //nolint:errcheck
	if len(tip.Hash) == 0 {
		ledgerIndex, err := featureCanonicalIndex(txn, ledgerTip.Point)
		return ledgerIndex != 0, err
	}
	index, err := featureCanonicalIndex(txn, tip)
	if err != nil || index == 0 {
		return false, err
	}
	if tip.Slot == ledgerTip.Point.Slot && bytes.Equal(tip.Hash, ledgerTip.Point.Hash) {
		return true, nil
	}
	ledgerIndex, err := featureCanonicalIndex(txn, ledgerTip.Point)
	return err == nil && index <= ledgerIndex, err
}

func featureCanonicalIndex(txn *database.Txn, point ocommon.Point) (uint64, error) {
	index, err := database.BlockIDByPointMetadataTxn(txn, point)
	if errors.Is(err, models.ErrBlockNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read storage feature point: %w", err)
	}
	canonical, err := txn.DB().BlockPointByIndex(index, txn)
	if errors.Is(err, models.ErrBlockNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read storage feature point index: %w", err)
	}
	if canonical.Slot != point.Slot || !bytes.Equal(canonical.Hash, point.Hash) {
		return 0, nil
	}
	return index, nil
}

// expiryCeiling returns the last slot every enabled feature has durably
// processed. No block may expire before each feature has committed a cursor.
func (m *storageFeatureBackfill) expiryCeiling() (uint64, bool, error) {
	ceiling := ^uint64(0)
	if m.datumEnabled {
		cp, err := m.node.datumIndexDB.Metadata().GetBackfillCheckpoint(
			datumIndexBackfillPhase,
			nil,
		)
		if err != nil {
			return 0, false, fmt.Errorf(
				"load datum-index expiry cursor: %w",
				err,
			)
		}
		if cp == nil || cp.LastIndexID == nil {
			return 0, false, nil
		}
		ceiling = min(ceiling, cp.LastSlot)
	}
	if m.txEnabled {
		progress, err := m.node.utxoSet.TxIndexBackfillProgress()
		if err != nil {
			return 0, false, fmt.Errorf(
				"load transaction-history expiry cursor: %w",
				err,
			)
		}
		if progress == nil || progress.Lineage == nil {
			return 0, false, nil
		}
		ceiling = min(ceiling, progress.Lineage.Slot)
	}
	return ceiling, true, nil
}

// prepareBlockExpiry is called with expiryMu held exclusively, before the
// pruner removes the block at slot. Each feature drops the rows that name the
// block and raises its floor to the next retained block, so the cursors the
// pruner's ceiling reads stay valid and expiry keeps pace with the chain. Only
// when no covered block remains after the expiring one does a feature reset and
// rebuild from the retained history.
func (m *storageFeatureBackfill) prepareBlockExpiry(
	ctx context.Context,
	slot uint64,
	hash []byte,
) error {
	next, hasNext, err := m.nextRetainedSlot(ctx, slot)
	if err != nil {
		return err
	}
	if m.txEnabled {
		if err := m.expireTxBlock(slot, hash, next, hasNext); err != nil {
			return err
		}
	}
	if m.datumEnabled {
		if err := m.expireDatumBlock(ctx, slot, next, hasNext); err != nil {
			return err
		}
	}
	return nil
}

// nextRetainedSlot returns the slot of the first block after slot. The pruner
// expires blocks in order, so that block is still retained.
func (m *storageFeatureBackfill) nextRetainedSlot(
	ctx context.Context,
	slot uint64,
) (uint64, bool, error) {
	var next uint64
	err := m.node.db.Transaction(ctx, false).Do(func(txn *database.Txn) error {
		point, err := database.BlockPointAtOrAfterSlotTxn(ctx, txn, slot+1)
		next = point.Slot
		return err
	})
	if errors.Is(err, models.ErrBlockNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("find block after expiring slot: %w", err)
	}
	return next, true, nil
}

func (m *storageFeatureBackfill) expireDatumBlock(
	ctx context.Context,
	slot, next uint64,
	hasNext bool,
) error {
	db := m.node.datumIndexDB
	cp, err := db.Metadata().GetBackfillCheckpoint(datumIndexBackfillPhase, nil)
	if err != nil {
		return fmt.Errorf("load datum-index expiry progress: %w", err)
	}
	if cp == nil || cp.LastIndexID == nil || slot > cp.LastSlot {
		return nil
	}
	floorRaw, err := db.Metadata().GetSyncState(datumIndexFloorKey, nil)
	if err != nil {
		return fmt.Errorf("load datum-index expiry floor: %w", err)
	}
	floor, err := strconv.ParseUint(floorRaw, 10, 64)
	if err != nil {
		return fmt.Errorf("parse datum-index expiry floor: %w", err)
	}
	if slot < floor {
		return nil
	}
	if hasNext && next <= cp.LastSlot {
		if err := db.Transaction(ctx, true).Do(func(txn *database.Txn) error {
			if err := db.DeleteIndexedDatumsBeforeSlot(next, txn); err != nil {
				return err
			}
			return db.Metadata().SetSyncState(
				datumIndexFloorKey,
				strconv.FormatUint(next, 10),
				txn.Metadata(),
			)
		}); err != nil {
			return fmt.Errorf("expire datum-index block: %w", err)
		}
		m.datumFloor.Store(next)
		m.datumFloorRaises.Add(1)
		return nil
	}
	m.invalidate(plugin.StorageFeatureDatumIndex)
	if err := m.resetDatumIndex(ctx, cp); err != nil {
		return fmt.Errorf("reset datum index before expiry: %w", err)
	}
	m.datumFloor.Store(0)
	m.setTip(plugin.StorageFeatureDatumIndex, ocommon.Point{}, 0)
	return nil
}

func (m *storageFeatureBackfill) expireTxBlock(
	slot uint64,
	hash []byte,
	next uint64,
	hasNext bool,
) error {
	progress, err := m.node.utxoSet.TxIndexBackfillProgress()
	if err != nil {
		return fmt.Errorf("load transaction-history expiry progress: %w", err)
	}
	if progress == nil || progress.Lineage == nil ||
		slot > progress.Lineage.Slot {
		return nil
	}
	// A held block can expire after the floor has passed it.
	beforeFloor := slot < progress.Floor
	if beforeFloor || (hasNext && next <= progress.Lineage.Slot) {
		point := ocommon.NewPoint(slot, hash)
		adjusted := *progress
		if !beforeFloor {
			adjusted.Floor = next
		}
		if err := m.node.utxoSet.AdjustTxIndexBackfill(
			&point, adjusted,
		); err != nil {
			return fmt.Errorf("expire transaction-history block: %w", err)
		}
		if !beforeFloor {
			m.txFloor.Store(next)
			m.txFloorRaises.Add(1)
		}
		return nil
	}
	m.invalidate(plugin.StorageFeatureTxHistoryBackfill)
	if err := m.node.utxoSet.ResetTxIndexBackfill(); err != nil {
		return fmt.Errorf("reset transaction history before expiry: %w", err)
	}
	m.txFloor.Store(0)
	m.setTip(plugin.StorageFeatureTxHistoryBackfill, ocommon.Point{}, 0)
	return nil
}

// adoptRaisedFloor moves a pass to the floor history expiry raised since the
// pass last looked, so the progress the pass writes next cannot lower the
// floor back onto an expired block. The caller holds expiryMu for reading,
// which orders the read after the raise that stored the floor.
func adoptRaisedFloor(
	floor *uint64,
	seen *uint64,
	raises *atomic.Uint64,
	raised *atomic.Uint64,
) {
	if current := raises.Load(); current != *seen {
		*seen = current
		*floor = raised.Load()
	}
}

func (n *Node) stopStorageFeatureBackfill(ctx context.Context) error {
	m := n.storageFeatureBackfill.Load()
	if m == nil {
		return nil
	}
	m.stopOnce.Do(func() {
		m.mu.Lock()
		m.stopping = true
		m.datumReady.Store(false)
		m.txReady.Store(false)
		if m.stopDone == nil {
			m.stopDone = make(chan struct{})
		}
		done := m.stopDone
		tipSub := m.tipSub
		m.tipSub = 0
		rollbackSub := m.rollbackSub
		m.rollbackSub = 0
		cancel := m.cancel
		m.mu.Unlock()
		if tipSub != 0 {
			n.eventBus.Unsubscribe(ledger.TipEventType, tipSub)
		}
		if rollbackSub != 0 {
			n.eventBus.Unsubscribe(chain.ChainUpdateEventType, rollbackSub)
		}
		if cancel != nil {
			cancel()
		}
		go func() {
			m.wg.Wait()
			n.storageFeatureBackfill.CompareAndSwap(m, nil)
			close(done)
		}()
	})
	m.mu.Lock()
	done := m.stopDone
	m.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return errors.Join(
			errStorageDrainUnconfirmed,
			fmt.Errorf("storage feature backfill stop: %w", ctx.Err()),
		)
	}
}

func (m *storageFeatureBackfill) backfillDatums(ctx context.Context) error {
	db := m.node.datumIndexDB
	generation := m.datumGen.Load()
	var cp *models.BackfillCheckpoint
	var start, floor uint64
	var empty bool
	var previous *ocommon.Point
	m.expiryMu.RLock()
	if generation != m.datumGen.Load() {
		m.expiryMu.RUnlock()
		return errStorageFeatureBackfillReset
	}
	raises := m.datumFloorRaises.Load()
	var err error
	cp, err = db.Metadata().GetBackfillCheckpoint(datumIndexBackfillPhase, nil)
	if err == nil {
		start, previous, floor, empty, err = m.datumResume(ctx, cp)
	}
	m.expiryMu.RUnlock()
	if err != nil {
		return fmt.Errorf("load datum-index progress: %w", err)
	}
	if empty {
		return m.finishDatumBackfill(ctx, cp, floor, raises, generation)
	}
	floorSet := cp != nil && cp.LastIndexID != nil
	endSlot := m.node.ledgerState.Tip().Point.Slot
	iterator, err := m.node.db.CanonicalBlocksFromIndex(
		ctx,
		start,
		previous,
		&endSlot,
	)
	if err != nil {
		return err
	}
	defer iterator.Close()
	for {
		done, err := m.backfillDatumStep(
			ctx, iterator, &cp, &floor, &floorSet, &raises, generation,
		)
		if err != nil {
			return err
		}
		if done {
			break
		}
	}
	return m.finishDatumBackfill(ctx, cp, floor, raises, generation)
}

func (m *storageFeatureBackfill) backfillDatumStep(
	ctx context.Context,
	iterator *database.BlobBlockIterator,
	cp **models.BackfillCheckpoint,
	floor *uint64,
	floorSet *bool,
	raises *uint64,
	generation uint64,
) (bool, error) {
	m.expiryMu.RLock()
	defer m.expiryMu.RUnlock()
	if generation != m.datumGen.Load() {
		return false, errStorageFeatureBackfillReset
	}
	adoptRaisedFloor(floor, raises, &m.datumFloorRaises, &m.datumFloor)
	raw, err := iterator.NextRaw()
	if err != nil {
		return false, fmt.Errorf("iterate datum-index blocks: %w", err)
	}
	if raw == nil {
		return true, nil
	}
	block := retainedBlock(raw)
	decoded, err := block.Decode()
	if err != nil {
		return false, err
	}
	transactions, offsets, err := m.datumTransactions(ctx, block, decoded)
	if err != nil {
		return false, err
	}
	if *cp == nil {
		*cp = &models.BackfillCheckpoint{
			Phase:     datumIndexBackfillPhase,
			StartedAt: time.Now(),
		}
	}
	if !*floorSet {
		*floor = block.Slot
		*floorSet = true
	}
	index := block.ID
	(*cp).LastIndexID = &index
	(*cp).LastSlot = block.Slot
	(*cp).LastBlockHash = bytes.Clone(block.Hash)
	(*cp).UpdatedAt = time.Now()
	(*cp).Completed = false
	if err := m.node.datumIndexDB.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			if err := m.node.datumIndexDB.IndexBlockDatums(
				transactions,
				block.Slot,
				offsets,
				txn,
			); err != nil {
				return err
			}
			if err := m.node.datumIndexDB.Metadata().SetSyncState(
				datumIndexFloorKey,
				strconv.FormatUint(*floor, 10),
				txn.Metadata(),
			); err != nil {
				return err
			}
			return m.node.datumIndexDB.Metadata().SetBackfillCheckpoint(
				*cp,
				txn.Metadata(),
			)
		},
	); err != nil {
		return false, err
	}
	return false, nil
}

func (m *storageFeatureBackfill) finishDatumBackfill(
	ctx context.Context,
	cp *models.BackfillCheckpoint,
	floor uint64,
	raises uint64,
	generation uint64,
) error {
	m.expiryMu.RLock()
	defer m.expiryMu.RUnlock()
	if generation != m.datumGen.Load() {
		return errStorageFeatureBackfillReset
	}
	adoptRaisedFloor(&floor, &raises, &m.datumFloorRaises, &m.datumFloor)
	if cp == nil {
		cp = &models.BackfillCheckpoint{
			Phase:     datumIndexBackfillPhase,
			StartedAt: time.Now(),
			UpdatedAt: time.Now(),
		}
	}
	cp.UpdatedAt = time.Now()
	cp.Completed = true
	if err := m.node.datumIndexDB.Transaction(ctx, true).Do(func(txn *database.Txn) error {
		return m.node.datumIndexDB.Metadata().SetBackfillCheckpoint(
			cp,
			txn.Metadata(),
		)
	}); err != nil {
		return err
	}
	var number uint64
	if cp.LastIndexID != nil {
		var err error
		if number, err = m.blockNumberAtIndex(*cp.LastIndexID); err != nil {
			return err
		}
	}
	m.datumFloor.Store(floor)
	m.setTip(plugin.StorageFeatureDatumIndex, checkpointPoint(cp), number)
	m.node.config.logger.Info(
		"storage feature backfill complete",
		"feature", plugin.StorageFeatureDatumIndex,
		"earliest_slot", floor,
	)
	return nil
}

// Only a missing, expired or replaced block warrants discarding progress.
// A storage error leaves the checkpoint intact for a retry.
func (m *storageFeatureBackfill) checkResumePoint(
	floor, index, slot uint64,
	hash []byte,
) (matches, floorExpired bool, err error) {
	if oldest, ok := m.node.db.OldestRetainedSlot(); ok && oldest > floor {
		return false, true, nil
	}
	block, err := m.node.db.BlockByIndex(index, nil)
	if errors.Is(err, models.ErrBlockNotFound) ||
		errors.Is(err, dbtypes.ErrHistoryExpired) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf(
			"read backfill checkpoint block %d: %w", index, err,
		)
	}
	return block.Slot == slot && bytes.Equal(block.Hash, hash), false, nil
}

func (m *storageFeatureBackfill) datumResume(
	ctx context.Context,
	cp *models.BackfillCheckpoint,
) (uint64, *ocommon.Point, uint64, bool, error) {
	if cp == nil || cp.LastIndexID == nil {
		start, empty, err := m.firstRetainedIndex(ctx)
		return start, nil, 0, empty, err
	}
	floorRaw, err := m.node.datumIndexDB.Metadata().GetSyncState(
		datumIndexFloorKey,
		nil,
	)
	if err != nil {
		return 0, nil, 0, false, fmt.Errorf("load datum-index floor: %w", err)
	}
	floor, err := strconv.ParseUint(floorRaw, 10, 64)
	if err != nil {
		return 0, nil, 0, false, fmt.Errorf("parse datum-index floor: %w", err)
	}
	matches, expired, err := m.checkResumePoint(
		floor, *cp.LastIndexID, cp.LastSlot, cp.LastBlockHash,
	)
	if err != nil {
		return 0, nil, 0, false, err
	}
	if matches {
		point := ocommon.NewPoint(cp.LastSlot, cp.LastBlockHash)
		return *cp.LastIndexID + 1, &point, floor, false, nil
	}
	// The worker can observe a rollback before the event subscriber.
	// Restart in a new generation before deleting any rows.
	if m.datumReady.Load() {
		m.withdrawReadiness(plugin.StorageFeatureDatumIndex)
		return 0, nil, 0, false, errStorageFeatureBackfillReset
	}
	if expired {
		if err := m.resetDatumIndex(ctx, cp); err != nil {
			return 0, nil, 0, false, fmt.Errorf("expire datum index: %w", err)
		}
		start, empty, err := m.firstRetainedIndex(ctx)
		return start, nil, 0, empty, err
	}
	if start, previous, ok, err := m.rewindDatumIndex(ctx, cp, floor); err != nil {
		return 0, nil, 0, false, fmt.Errorf("rewind datum index: %w", err)
	} else if ok {
		return start, previous, floor, false, nil
	}
	if err := m.resetDatumIndex(ctx, cp); err != nil {
		return 0, nil, 0, false, fmt.Errorf("reset datum index: %w", err)
	}
	start, empty, err := m.firstRetainedIndex(ctx)
	return start, nil, 0, empty, err
}

// rollbackRewindTarget finds the canonical block a feature resumes from after
// the block it last indexed left the chain. A rollback is at most the security
// parameter deep, so the block that many places earlier is on both chains.
// ok is false when that block is not retained or lies below floor, and the
// feature must rebuild instead.
func (m *storageFeatureBackfill) rollbackRewindTarget(
	ctx context.Context,
	lastIndex, floor uint64,
) (uint64, ocommon.Point, bool, error) {
	depth := uint64(max(m.node.ledgerState.SecurityParam(), 0)) //nolint:gosec
	target := uint64(0)
	if lastIndex > depth {
		target = lastIndex - depth
	}
	index, point, err := m.node.db.BlockPointAtOrBeforeIndex(ctx, target, nil)
	if errors.Is(err, models.ErrBlockNotFound) {
		return 0, ocommon.Point{}, false, nil
	}
	if err != nil {
		return 0, ocommon.Point{}, false, err
	}
	if point.Slot < floor {
		return 0, ocommon.Point{}, false, nil
	}
	if _, err := m.node.db.BlockByIndex(index, nil); err != nil {
		if errors.Is(err, dbtypes.ErrHistoryExpired) {
			return 0, ocommon.Point{}, false, nil
		}
		return 0, ocommon.Point{}, false, err
	}
	return index, point, true, nil
}

// rewindDatumIndex drops the rows indexed after the last block the chain still
// shares with the checkpoint and resumes from that block, instead of rescanning
// all retained history after a rollback.
func (m *storageFeatureBackfill) rewindDatumIndex(
	ctx context.Context,
	cp *models.BackfillCheckpoint,
	floor uint64,
) (uint64, *ocommon.Point, bool, error) {
	index, point, ok, err := m.rollbackRewindTarget(ctx, *cp.LastIndexID, floor)
	if err != nil || !ok {
		return 0, nil, false, err
	}
	rewound := *cp
	rewound.LastIndexID = &index
	rewound.LastSlot = point.Slot
	rewound.LastBlockHash = bytes.Clone(point.Hash)
	rewound.UpdatedAt = time.Now()
	rewound.Completed = false
	db := m.node.datumIndexDB
	if err := db.Transaction(ctx, true).Do(func(txn *database.Txn) error {
		if err := db.DeleteIndexedDatumsAtOrAfterSlot(point.Slot+1, txn); err != nil {
			return err
		}
		return db.Metadata().SetBackfillCheckpoint(&rewound, txn.Metadata())
	}); err != nil {
		return 0, nil, false, err
	}
	*cp = rewound
	return index + 1, &point, true, nil
}

func (m *storageFeatureBackfill) resetDatumIndex(
	ctx context.Context,
	cp *models.BackfillCheckpoint,
) error {
	reset := &models.BackfillCheckpoint{
		Phase:     datumIndexBackfillPhase,
		StartedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	db := m.node.datumIndexDB
	if err := db.Transaction(ctx, true).Do(func(txn *database.Txn) error {
		if err := db.DeleteIndexedDatumsAtOrAfterSlot(0, txn); err != nil {
			return err
		}
		if err := db.Metadata().DeleteSyncState(
			datumIndexFloorKey,
			txn.Metadata(),
		); err != nil {
			return err
		}
		return db.Metadata().SetBackfillCheckpoint(reset, txn.Metadata())
	}); err != nil {
		return err
	}
	if cp != nil {
		*cp = *reset
	}
	return nil
}

func (m *storageFeatureBackfill) backfillTransactions(
	ctx context.Context,
) error {
	started := time.Now()
	bytesBefore := m.node.utxoSet.DataBytes()
	var blocksScanned, transactionsIndexed uint64
	generation := m.txGen.Load()
	var progress *ledger.TxIndexBackfillProgress
	var start, floor uint64
	var empty bool
	var previous *ocommon.Point
	m.expiryMu.RLock()
	if generation != m.txGen.Load() {
		m.expiryMu.RUnlock()
		return errStorageFeatureBackfillReset
	}
	raises := m.txFloorRaises.Load()
	progress, err := m.node.utxoSet.TxIndexBackfillProgress()
	if err == nil {
		start, previous, floor, empty, err = m.txResume(ctx, progress)
	}
	m.expiryMu.RUnlock()
	if err != nil {
		return fmt.Errorf("load transaction-history progress: %w", err)
	}
	if empty {
		return m.finishTransactionBackfill(
			progress,
			floor,
			raises,
			generation,
			started,
			bytesBefore,
			blocksScanned,
			transactionsIndexed,
		)
	}
	floorSet := progress != nil && progress.Lineage != nil
	wasComplete := progress != nil && progress.Complete
	endSlot := m.node.ledgerState.Tip().Point.Slot
	iterator, err := m.node.db.CanonicalBlocksFromIndex(
		ctx,
		start,
		previous,
		&endSlot,
	)
	if err != nil {
		return err
	}
	defer iterator.Close()
	for {
		done, err := m.backfillTransactionStep(
			ctx,
			iterator,
			&progress,
			&floor,
			&floorSet,
			&raises,
			wasComplete,
			generation,
			&blocksScanned,
			&transactionsIndexed,
		)
		if err != nil {
			return err
		}
		if done {
			break
		}
	}
	return m.finishTransactionBackfill(
		progress,
		floor,
		raises,
		generation,
		started,
		bytesBefore,
		blocksScanned,
		transactionsIndexed,
	)
}

func (m *storageFeatureBackfill) backfillTransactionStep(
	ctx context.Context,
	iterator *database.BlobBlockIterator,
	progress **ledger.TxIndexBackfillProgress,
	floor *uint64,
	floorSet *bool,
	raises *uint64,
	wasComplete bool,
	generation uint64,
	blocksScanned *uint64,
	transactionsIndexed *uint64,
) (bool, error) {
	m.expiryMu.RLock()
	defer m.expiryMu.RUnlock()
	if generation != m.txGen.Load() {
		return false, errStorageFeatureBackfillReset
	}
	adoptRaisedFloor(floor, raises, &m.txFloorRaises, &m.txFloor)
	// The guard is read before the block so that a rollback after it, which
	// can take the block off the chain, makes the merge refuse its rows.
	guard, err := m.node.utxoSet.TxIndexBackfillGuard()
	if err != nil {
		return false, fmt.Errorf("read transaction-history guard: %w", err)
	}
	raw, err := iterator.NextRaw()
	if errors.Is(err, database.ErrCanonicalBlockRemoved) {
		// A rollback removed a block the iterator had already scanned. The
		// rollback event that invalidates this pass is delivered
		// asynchronously and can arrive after the read fails, so restart
		// here instead of publishing a failure.
		return false, errStorageFeatureBackfillReset
	}
	if err != nil {
		return false, fmt.Errorf("iterate transaction-history blocks: %w", err)
	}
	if raw == nil {
		return true, nil
	}
	block := retainedBlock(raw)
	var entries []ledger.TxIndexEntry
	// A block after the LedgerDB tip gets no rows: live apply indexes it if
	// the ledger applies it, and would skip as already applied an endorser
	// block's transactions it found indexed. The cursor still moves past it.
	if txBackfillBlockApplied(guard, block.Slot, block.Hash) {
		transactions, err := m.node.ledgerState.BlockTransactions(ctx, block)
		if err != nil {
			return false, err
		}
		entries, err = ledger.TxIndexEntriesForBlock(
			ocommon.NewPoint(block.Slot, block.Hash),
			transactions,
		)
		if err != nil {
			return false, err
		}
		entries, err = m.unindexedTxBackfillEntries(ctx, entries)
		if err != nil {
			return false, err
		}
	}
	*blocksScanned++
	*transactionsIndexed += uint64(len(entries))
	if !*floorSet {
		*floor = block.Slot
		*floorSet = true
	}
	*progress = &ledger.TxIndexBackfillProgress{
		Cursor:   block.ID + 1,
		Floor:    *floor,
		Complete: wasComplete,
		Lineage: &ledger.TxIndexBackfillLineage{
			Index: block.ID,
			Slot:  block.Slot,
			Hash:  bytes.Clone(block.Hash),
		},
	}
	return false, m.mergeTxBackfill(entries, **progress, guard.RollbackSeq)
}

// txBackfillBlockApplied reports whether a canonical block is at or before the
// LedgerDB tip in the guard. A block at the tip's slot under another hash is
// not the applied one.
func txBackfillBlockApplied(
	guard ledger.TxIndexBackfillGuard,
	slot uint64,
	hash []byte,
) bool {
	if !guard.HasTip || slot > guard.Tip.Slot {
		return false
	}
	return slot < guard.Tip.Slot || bytes.Equal(hash, guard.Tip.Hash)
}

// mergeTxBackfill merges a block's rows, and turns a refusal because the
// block was read before a rollback or a concurrent write into a new pass,
// which reads the block again.
func (m *storageFeatureBackfill) mergeTxBackfill(
	entries []ledger.TxIndexEntry,
	progress ledger.TxIndexBackfillProgress,
	rollbackSeq uint64,
) error {
	err := m.node.utxoSet.MergeTxIndexBackfill(entries, progress, rollbackSeq)
	if errors.Is(err, ledger.ErrTxIndexBackfillStale) {
		m.node.config.logger.Debug(
			"transaction-history backfill block changed under it, restarting the pass",
			"slot", progress.Lineage.Slot,
			"error", err,
		)
		return errStorageFeatureBackfillReset
	}
	return err
}

// unindexedTxBackfillEntries keeps the first occurrence of each transaction
// hash that the LedgerDB has not already indexed. A Leios closure may repeat a
// transaction from an earlier closure; live apply records its effects once, so
// historical reconstruction must preserve the first recorded location too.
func (m *storageFeatureBackfill) unindexedTxBackfillEntries(
	ctx context.Context,
	entries []ledger.TxIndexEntry,
) ([]ledger.TxIndexEntry, error) {
	hashes := make([][]byte, 0, len(entries))
	for _, entry := range entries {
		hashes = append(hashes, entry.Hash)
	}
	indexed, err := m.node.ledgerState.ExistingTransactionHashes(ctx, hashes)
	if err != nil {
		return nil, fmt.Errorf(
			"read transaction index during backfill: %w",
			err,
		)
	}
	existing := make(map[string]struct{}, len(indexed))
	for _, hash := range indexed {
		existing[string(hash)] = struct{}{}
	}
	ret := make([]ledger.TxIndexEntry, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		key := string(entry.Hash)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		if _, ok := existing[key]; ok {
			continue
		}
		ret = append(ret, entry)
	}
	return ret, nil
}

func (m *storageFeatureBackfill) finishTransactionBackfill(
	progress *ledger.TxIndexBackfillProgress,
	floor uint64,
	raises uint64,
	generation uint64,
	started time.Time,
	bytesBefore int64,
	blocksScanned uint64,
	transactionsIndexed uint64,
) error {
	m.expiryMu.RLock()
	defer m.expiryMu.RUnlock()
	if generation != m.txGen.Load() {
		return errStorageFeatureBackfillReset
	}
	adoptRaisedFloor(&floor, &raises, &m.txFloorRaises, &m.txFloor)
	if progress == nil || progress.Lineage == nil {
		m.txFloor.Store(0)
		m.setTip(plugin.StorageFeatureTxHistoryBackfill, ocommon.Point{}, 0)
		m.node.config.logger.Info(
			"storage feature backfill complete",
			"feature", plugin.StorageFeatureTxHistoryBackfill,
			"earliest_slot", uint64(0),
			"blocks", blocksScanned,
			"transactions", transactionsIndexed,
			"elapsed", time.Since(started),
			"ledger_db_bytes_before", bytesBefore,
			"ledger_db_bytes_after", m.node.utxoSet.DataBytes(),
			"ledger_db_bytes_delta", m.node.utxoSet.DataBytes()-bytesBefore,
		)
		return nil
	}
	progress.Floor = floor
	progress.Complete = true
	// No rows, so the rollback counter is not checked.
	if err := m.mergeTxBackfill(nil, *progress, 0); err != nil {
		return err
	}
	number, err := m.blockNumberAtIndex(progress.Lineage.Index)
	if err != nil {
		return err
	}
	m.txFloor.Store(floor)
	m.setTip(
		plugin.StorageFeatureTxHistoryBackfill,
		ocommon.NewPoint(progress.Lineage.Slot, progress.Lineage.Hash),
		number,
	)
	bytesAfter := m.node.utxoSet.DataBytes()
	m.node.config.logger.Info(
		"storage feature backfill complete",
		"feature", plugin.StorageFeatureTxHistoryBackfill,
		"earliest_slot", floor,
		"blocks", blocksScanned,
		"transactions", transactionsIndexed,
		"elapsed", time.Since(started),
		"ledger_db_bytes_before", bytesBefore,
		"ledger_db_bytes_after", bytesAfter,
		"ledger_db_bytes_delta", bytesAfter-bytesBefore,
	)
	return nil
}

func (m *storageFeatureBackfill) txResume(
	ctx context.Context,
	progress *ledger.TxIndexBackfillProgress,
) (uint64, *ocommon.Point, uint64, bool, error) {
	if progress == nil {
		if err := m.node.utxoSet.ResetTxIndexBackfill(); err != nil {
			return 0, nil, 0, false, fmt.Errorf(
				"finish transaction-index reset: %w",
				err,
			)
		}
		start, empty, err := m.firstRetainedIndex(ctx)
		return start, nil, 0, empty, err
	}
	if progress.Lineage == nil {
		start, empty, err := m.firstRetainedIndex(ctx)
		return start, nil, 0, empty, err
	}
	lineage := progress.Lineage
	matches, expired, err := m.checkResumePoint(
		progress.Floor, lineage.Index, lineage.Slot, lineage.Hash,
	)
	if err != nil {
		return 0, nil, 0, false, err
	}
	if matches {
		point := ocommon.NewPoint(lineage.Slot, lineage.Hash)
		return progress.Cursor, &point, progress.Floor, false, nil
	}
	if m.txReady.Load() {
		m.withdrawReadiness(plugin.StorageFeatureTxHistoryBackfill)
		return 0, nil, 0, false, errStorageFeatureBackfillReset
	}
	if expired {
		if err := m.node.utxoSet.ResetTxIndexBackfill(); err != nil {
			return 0, nil, 0, false, fmt.Errorf(
				"expire transaction index: %w",
				err,
			)
		}
		*progress = ledger.TxIndexBackfillProgress{}
		start, empty, err := m.firstRetainedIndex(ctx)
		return start, nil, 0, empty, err
	}
	index, point, ok, err := m.rollbackRewindTarget(
		ctx, lineage.Index, progress.Floor,
	)
	if err != nil {
		return 0, nil, 0, false, fmt.Errorf("rewind transaction index: %w", err)
	}
	if ok {
		// Live apply rolls its own rows back, and the LedgerDB rollback
		// removes backfill rows after its point, so only the lineage moves.
		rewound := ledger.TxIndexBackfillProgress{
			Cursor:   index + 1,
			Floor:    progress.Floor,
			Complete: progress.Complete,
			Lineage: &ledger.TxIndexBackfillLineage{
				Index: index,
				Slot:  point.Slot,
				Hash:  bytes.Clone(point.Hash),
			},
		}
		if err := m.node.utxoSet.AdjustTxIndexBackfill(nil, rewound); err != nil {
			return 0, nil, 0, false, fmt.Errorf(
				"rewind transaction index: %w", err,
			)
		}
		*progress = rewound
		return rewound.Cursor, &point, rewound.Floor, false, nil
	}
	if err := m.node.utxoSet.ResetTxIndexBackfill(); err != nil {
		return 0, nil, 0, false, fmt.Errorf("reset transaction index: %w", err)
	}
	*progress = ledger.TxIndexBackfillProgress{}
	start, empty, err := m.firstRetainedIndex(ctx)
	return start, nil, 0, empty, err
}

// firstRetainedIndex finds the first canonical block whose body remains
// available after history expiry. The expiry cursor is a lower slot bound;
// the canonical index walk skips every tombstone after that bound so a fresh
// or reset feature never retries an expired block forever.
func (m *storageFeatureBackfill) firstRetainedIndex(
	ctx context.Context,
) (uint64, bool, error) {
	startSlot, ok := m.node.db.OldestRetainedSlot()
	if !ok {
		if err := m.node.db.RefreshOldestRetainedSlot(ctx); err != nil {
			return 0, false, err
		}
		startSlot, ok = m.node.db.OldestRetainedSlot()
	}
	if !ok {
		cursor, err := m.node.db.GetChainState(
			database.HistoryExpiryCursorKey,
			nil,
		)
		if err != nil {
			return 0, false, err
		}
		if cursor == "" {
			return 0, false, nil
		}
		startSlot, err = strconv.ParseUint(cursor, 10, 64)
		if err != nil {
			return 0, false, fmt.Errorf(
				"parse history-expiry cursor: %w",
				err,
			)
		}
	}
	var start uint64
	txn := m.node.db.Transaction(ctx, false)
	if err := txn.Do(func(txn *database.Txn) error {
		point, err := database.BlockPointAtOrAfterSlotTxn(ctx, txn, startSlot)
		if err != nil {
			return err
		}
		start, err = database.BlockIDByPointLocalTxn(txn, point)
		return err
	}); err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			return 0, true, nil
		}
		return 0, false, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		index, _, err := m.node.db.BlockPointAtOrAfterIndex(start, nil)
		if errors.Is(err, models.ErrBlockNotFound) {
			return 0, true, nil
		}
		if err != nil {
			return 0, false, err
		}
		if _, err := m.node.db.BlockByIndex(index, nil); err == nil {
			return index, false, nil
		} else if !errors.Is(err, dbtypes.ErrHistoryExpired) {
			return 0, false, err
		}
		if index == ^uint64(0) {
			return 0, true, nil
		}
		start = index + 1
	}
}

func retainedBlock(raw *database.BlobBlockResult) models.Block {
	return models.Block{
		Hash:     bytes.Clone(raw.Hash),
		PrevHash: bytes.Clone(raw.PrevHash),
		Cbor:     bytes.Clone(raw.Cbor),
		ID:       raw.Index,
		Slot:     raw.Slot,
		Number:   raw.Height,
		Type:     raw.BlockType,
	}
}

func (m *storageFeatureBackfill) datumTransactions(
	ctx context.Context,
	block models.Block,
	decoded gledger.Block,
) ([]lcommon.Transaction, *database.BlockIngestionResult, error) {
	source := ledger.NewDatabaseClosureSource(m.node.db)
	closure, err := ledger.LoadCertifiedClosure(ctx, source, decoded)
	if err != nil {
		return nil, nil, err
	}
	if closure == nil {
		offsets, err := database.NewBlockIndexer(
			block.Slot,
			block.Hash,
		).ComputeOffsets(block.Cbor, decoded)
		return decoded.Transactions(), offsets, err
	}
	if len(decoded.Transactions()) != 0 {
		return nil, nil, errors.New(
			"certifying block also contains ranking-block transactions",
		)
	}
	transactions, err := closure.Decode()
	if err != nil {
		return nil, nil, err
	}
	bodies, err := closure.BodyCbors()
	if err != nil {
		return nil, nil, err
	}
	transactionBacking, err := source.UsesTransactionBacking(
		closure.EndorserBlockHash.Bytes(),
		closure.EndorserBlockSlot,
	)
	if err != nil {
		return nil, nil, err
	}
	var offsets *database.BlockIngestionResult
	if transactionBacking {
		offsets, err = ledger.EndorserBlockTransactionOffsets(
			transactions,
			bodies,
			closure.RawTransactions(),
			closure.EndorserBlockSlot,
			closure.EndorserBlockHash,
		)
	} else {
		offsets, err = ledger.EndorserBlockOffsets(
			transactions,
			bodies,
			closure.EndorserBlockSlot,
			closure.EndorserBlockHash,
		)
	}
	if err != nil {
		return nil, nil, err
	}
	offsets.Payloads, err = closure.PayloadLocator()
	if err != nil {
		return nil, nil, err
	}
	return transactions, offsets, nil
}

func checkpointPoint(cp *models.BackfillCheckpoint) ocommon.Point {
	if cp == nil || cp.LastIndexID == nil {
		return ocommon.Point{}
	}
	return ocommon.NewPoint(cp.LastSlot, cp.LastBlockHash)
}

func (m *storageFeatureBackfill) setTip(
	feature plugin.StorageFeature,
	point ocommon.Point,
	number uint64,
) {
	m.mu.Lock()
	defer m.mu.Unlock()
	switch feature {
	case plugin.StorageFeatureDatumIndex:
		m.datumTip = point
		m.datumTipNumber = number
	case plugin.StorageFeatureTxHistoryBackfill:
		m.txTip = point
		m.txTipNumber = number
	case plugin.StorageFeatureBark,
		plugin.StorageFeatureBlockfrost,
		plugin.StorageFeatureCIP26,
		plugin.StorageFeatureKupo,
		plugin.StorageFeatureMCP,
		plugin.StorageFeatureMesh,
		plugin.StorageFeatureMidnight,
		plugin.StorageFeatureOgmios,
		plugin.StorageFeatureOffchainMetadata,
		plugin.StorageFeatureUtxorpc:
	default:
	}
}

// blockNumberAtIndex returns the block number of the canonical block at index.
func (m *storageFeatureBackfill) blockNumberAtIndex(
	index uint64,
) (uint64, error) {
	block, err := m.node.db.BlockByIndex(index, nil)
	if err != nil {
		return 0, fmt.Errorf("load feature tip block: %w", err)
	}
	return block.Number, nil
}
