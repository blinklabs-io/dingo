// Copyright 2025 Blink Labs Software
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

package chain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/prometheus/client_golang/prometheus"
)

type ChainId uint64

const (
	primaryChainId ChainId = 1
)

type ChainManager struct {
	db            *database.Database
	eventBus      *event.EventBus
	securityParam int
	ledgerRole    sdkchain.Ledger
	chains        map[ChainId]*Chain
	// primary is immutable after loadPrimaryChain. Keeping the pointer
	// separately lets callers establish the chain -> primary -> manager lock
	// order without first reading cm.chains while a chain-creation writer may
	// already hold the primary-chain lock.
	primary             *Chain
	chainRollbackEvents map[ChainId][]uint64
	blockCache          *blockCache
	// rollbackPointNotOnChain counts rollback targets rejected because the
	// chain no longer holds the resolved block at its retained index. A
	// non-zero value means a peer (or local recovery) tried to splice a
	// continuation onto an abandoned fork; see Chain.rollbackPointBlock.
	rollbackPointNotOnChain prometheus.Counter
	mutex                   sync.RWMutex
	// headerSeq numbers the chain mutations that affect any owned chain's
	// header queue. It is stamped on ChainHeaderEventType events and, for a
	// rollback, on the matching ChainRollbackEvent, so a consumer
	// subscribed to both event types -- which the bus delivers on
	// independent channels, with no ordering between them -- can still tell
	// which mutation came first.
	//
	// It lives here rather than on Chain because a fork chain stamps
	// numbers too, and a fork's header mutations must not reuse a number
	// the primary chain has published. Only the primary chain publishes:
	// the fork constructors build chains without the event bus, because a
	// fork's headers and blocks are not the node's chain. It is atomic
	// because a chain stamps under its own c.mutex, not under cm.mutex.
	headerSeq atomic.Uint64
	// headerQueueFullObserver, when set, is called for every header the
	// primary chain rejects with ErrHeaderQueueFull.
	headerQueueFullObserver atomic.Pointer[func()]
	// genesisHash is the network's genesis hash, the previous hash a first
	// Byron header must carry. Nil until SetGenesisHash runs.
	genesisHash atomic.Pointer[[]byte]
}

// SetGenesisHash configures the genesis hash that anchors the first header of
// an empty chain. A Byron header at origin must name it as its previous hash;
// a header of a later era at origin must carry the null previous hash that the
// reference reads as GenesisHash. Until it is set only the first block number
// is enforced at origin. The hash must be 32 bytes.
func (cm *ChainManager) SetGenesisHash(hash []byte) error {
	if len(hash) != 32 {
		return fmt.Errorf(
			"genesis hash must be 32 bytes, got %d",
			len(hash),
		)
	}
	cloned := bytes.Clone(hash)
	cm.genesisHash.Store(&cloned)
	return nil
}

// SetHeaderQueueFullObserver installs fn to be called once for every header
// the primary chain rejects with ErrHeaderQueueFull, replacing a previous
// observer; nil removes it. Fork chains are not reported, so a counter fed by
// fn describes the same queue as PrimaryChain().HeaderCount. The call is made
// with the chain's lock held, so fn must not block or call back into a chain.
func (cm *ChainManager) SetHeaderQueueFullObserver(fn func()) {
	if fn == nil {
		cm.headerQueueFullObserver.Store(nil)
		return
	}
	cm.headerQueueFullObserver.Store(&fn)
}

// notifyHeaderQueueFull reports one ErrHeaderQueueFull rejection.
func (cm *ChainManager) notifyHeaderQueueFull() {
	if cm == nil {
		return
	}
	if fn := cm.headerQueueFullObserver.Load(); fn != nil {
		(*fn)()
	}
}

// nextHeaderSeq stamps the next chain-mutation sequence number shared by every
// chain this manager owns. It starts at 1: zero means "unsequenced" to
// consumers.
func (cm *ChainManager) nextHeaderSeq() uint64 {
	return cm.headerSeq.Add(1)
}

func NewManager(
	ctx context.Context,
	db *database.Database,
	eventBus *event.EventBus,
	promRegistry ...prometheus.Registerer,
) (*ChainManager, error) {
	var registry prometheus.Registerer
	if len(promRegistry) > 0 {
		registry = promRegistry[0]
	}
	blockCache, err := newBlockCache(
		DefaultBlockCacheCapacity,
		registry,
	)
	if err != nil {
		return nil, err
	}
	cm := &ChainManager{
		db:       db,
		eventBus: eventBus,
		chains:   make(map[ChainId]*Chain),
		chainRollbackEvents: make(
			map[ChainId][]uint64,
		),
		blockCache: blockCache,
	}
	if registry != nil {
		counter := prometheus.NewCounter(prometheus.CounterOpts{
			Name: rollbackPointNotOnChainMetricName,
			Help: "rollback targets rejected because the chain no longer holds the resolved block at its retained index",
		})
		registered, err := registerPrometheusMetric(registry, counter)
		if err != nil {
			return nil, fmt.Errorf("register rollback point metric: %w", err)
		}
		cm.rollbackPointNotOnChain = registered
	}
	if err := cm.loadPrimaryChain(ctx); err != nil {
		return nil, err
	}
	return cm, nil
}

// recordRollbackPointNotOnChain increments the rejected-rollback-target
// counter when metrics are registered.
func (cm *ChainManager) recordRollbackPointNotOnChain() {
	if cm == nil || cm.rollbackPointNotOnChain == nil {
		return
	}
	cm.rollbackPointNotOnChain.Inc()
}

// SetLedger configures the Ouroboros security parameter K from the ledger.
// K must be positive; otherwise SetLedger returns ErrInvalidSecurityParam and
// leaves the previous configuration unchanged.
func (cm *ChainManager) SetLedger(
	ledgerState interface{ SecurityParam() int },
) error {
	return cm.setSecurityParam(ledgerState.SecurityParam())
}

// SetLedgerRole configures the manager from the chain-neutral ledger role.
// SetLedger remains available for callers that only provide the legacy
// security-parameter source.
func (cm *ChainManager) SetLedgerRole(role sdkchain.Ledger) error {
	if role == nil {
		return errors.New("ledger role is nil")
	}
	k := role.SecurityParam()
	if k <= 0 {
		return fmt.Errorf(
			"%w: got %d",
			ErrInvalidSecurityParam,
			k,
		)
	}
	cm.mutex.Lock()
	cm.securityParam = k
	cm.ledgerRole = role
	cm.mutex.Unlock()
	return nil
}

func (cm *ChainManager) setSecurityParam(k int) error {
	if k <= 0 {
		return fmt.Errorf(
			"%w: got %d",
			ErrInvalidSecurityParam,
			k,
		)
	}
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	cm.securityParam = k
	cm.ledgerRole = nil
	return nil
}

// LedgerTip returns the neutral tip reported by the configured ledger role.
func (cm *ChainManager) LedgerTip() (sdkchain.Tip, bool) {
	if cm == nil {
		return sdkchain.Tip{}, false
	}
	cm.mutex.RLock()
	role := cm.ledgerRole
	cm.mutex.RUnlock()
	if role == nil {
		return sdkchain.Tip{}, false
	}
	return role.Tip(), true
}

// SecurityParam returns the configured Ouroboros security parameter K, or zero
// before SetLedger has run. SetLedger is not confined to startup — the state
// database can be reloaded while the node is serving chainsync — so readers
// outside the manager lock must go through here.
func (cm *ChainManager) SecurityParam() int {
	if cm == nil {
		return 0
	}
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	return cm.securityParam
}

func (cm *ChainManager) PrimaryChain() *Chain {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	chain := cm.primaryChainLocked()
	if chain == nil {
		panic("chain manager primary chain is not initialized")
	}
	return chain
}

// primaryChainLocked returns the primary chain without acquiring the mutex.
// The caller must already hold cm.mutex (read or write).
func (cm *ChainManager) primaryChainLocked() *Chain {
	if cm.chains == nil {
		return nil
	}
	return cm.chains[primaryChainId]
}

func (cm *ChainManager) primaryChain() (*Chain, error) {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	chain := cm.primaryChainLocked()
	if chain == nil {
		return nil, errors.New("primary chain not available")
	}
	return chain, nil
}

func (cm *ChainManager) Chain(id ChainId) *Chain {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	return cm.chains[id]
}

// NewChain creates a new Chain that forks from the primary chain at the specified point. This is useful for managing outbound ChainSync clients.
// The fork publishes no events: only the primary chain is the node's chain.
func (cm *ChainManager) NewChain(
	ctx context.Context,
	point ocommon.Point,
) (*Chain, error) {
	primaryChain, err := cm.primaryChain()
	if err != nil {
		return nil, err
	}
	primaryChain.mutex.Lock()
	defer primaryChain.mutex.Unlock()
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	if cm.primaryChainLocked() != primaryChain {
		return nil, errors.New("primary chain changed during fork creation")
	}
	intersectBlock, err := cm.blockByPoint(ctx, point, nil)
	if err != nil {
		return nil, err
	}
	// Increment current largest chain ID for new ID
	chainIds := slices.Sorted(maps.Keys(cm.chains))
	chainId := chainIds[len(chainIds)-1] + 1
	c := &Chain{
		id:                   chainId,
		manager:              cm,
		persistent:           false,
		lastCommonBlockIndex: intersectBlock.ID,
		tipBlockIndex:        intersectBlock.ID,
		currentTip: ochainsync.Tip{
			Point: ocommon.Point{
				Slot: intersectBlock.Slot,
				Hash: intersectBlock.Hash,
			},
			BlockNumber: intersectBlock.Number,
		},
	}
	cm.chains[chainId] = c
	return c, nil
}

// NewChainFromIntersect creates a new Chain that forks the primary chain at the latest common point.
// The fork publishes no events: only the primary chain is the node's chain.
func (cm *ChainManager) NewChainFromIntersect(
	ctx context.Context,
	points []ocommon.Point,
) (*Chain, error) {
	primaryChain, err := cm.primaryChain()
	if err != nil {
		return nil, err
	}
	primaryChain.mutex.Lock()
	defer primaryChain.mutex.Unlock()
	cm.mutex.Lock()
	defer cm.mutex.Unlock()
	if cm.primaryChainLocked() != primaryChain {
		return nil, errors.New("primary chain changed during fork creation")
	}
	tip := primaryChain.currentTip
	var intersectPoint ocommon.Point
	var intersectBlock models.Block
	foundOrigin := false
	txn := cm.db.BlobTxn(false)
	err = txn.Do(func(txn *database.Txn) error {
		for _, point := range points {
			// Ignore points with a slot later than our current tip
			if point.Slot > tip.Point.Slot {
				continue
			}
			// Ignore points with a slot earlier than an existing match
			if point.Slot < intersectPoint.Slot {
				continue
			}
			// Check for special origin point
			if point.Slot == 0 && len(point.Hash) == 0 {
				foundOrigin = true
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			// Lookup block in database
			intersectBlock, err = cm.blockByPoint(ctx, point, txn)
			if err != nil {
				if errors.Is(err, models.ErrBlockNotFound) {
					continue
				}
				return fmt.Errorf("failed to get block: %w", err)
			}
			// Update return value
			intersectPoint.Slot = intersectBlock.Slot
			intersectPoint.Hash = intersectBlock.Hash
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(intersectPoint.Hash) == 0 && !foundOrigin {
		return nil, ErrIntersectNotFound
	}
	// Increment current largest chain ID for new ID
	chainIds := slices.Sorted(maps.Keys(cm.chains))
	chainId := chainIds[len(chainIds)-1] + 1
	c := &Chain{
		id:                   chainId,
		manager:              cm,
		persistent:           false,
		lastCommonBlockIndex: intersectBlock.ID,
		tipBlockIndex:        intersectBlock.ID,
		currentTip: ochainsync.Tip{
			Point: ocommon.Point{
				Slot: intersectBlock.Slot,
				Hash: intersectBlock.Hash,
			},
			BlockNumber: intersectBlock.Number,
		},
	}
	cm.chains[chainId] = c
	return c, nil
}

func (cm *ChainManager) BlockByPoint(
	ctx context.Context,
	point ocommon.Point,
	txn *database.Txn,
) (models.Block, error) {
	cm.mutex.RLock()
	defer cm.mutex.RUnlock()
	return cm.blockByPoint(ctx, point, txn)
}

func (cm *ChainManager) blockByPoint(
	ctx context.Context,
	point ocommon.Point,
	txn *database.Txn,
) (models.Block, error) {
	// Check in-memory cache
	if blk, ok := cm.blockCache.Get(point.Hash); ok {
		if blk.Slot == point.Slot {
			return blk, nil
		}
	}
	// Query database
	if cm.db != nil {
		var tmpBlock models.Block
		var err error
		if txn == nil {
			tmpBlock, err = database.BlockByPoint(ctx, cm.db, point)
		} else {
			tmpBlock, err = database.BlockByPointTxn(txn, point)
		}
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				return models.Block{}, models.ErrBlockNotFound
			}
			return models.Block{}, err
		}
		return tmpBlock, nil
	}
	return models.Block{}, models.ErrBlockNotFound
}

func (cm *ChainManager) blockByHash(
	ctx context.Context,
	blockHash []byte,
) (models.Block, error) {
	// Check in-memory cache (block cache has its own locking).
	if blk, ok := cm.blockCache.Get(blockHash); ok {
		return blk, nil
	}
	// Fall through to database. Reconcile of a non-primary chain
	// walks back via prev-hash, and the ancestor it lands on may
	// still be present on the primary chain (so not in the cache,
	// which only holds rolled-back primary blocks and ephemeral
	// non-primary blocks).
	if cm.db != nil {
		blk, err := database.BlockByHash(ctx, cm.db, blockHash)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				return models.Block{}, models.ErrBlockNotFound
			}
			return models.Block{}, err
		}
		return blk, nil
	}
	return models.Block{}, models.ErrBlockNotFound
}

// blockByIndexLocked resolves a block by index while preserving the manager's
// lock contract. The caller must hold cm.mutex. In-memory primary-chain
// storage is protected by the manager lock here, and callers that need a
// chain-level read lock acquire it before entering this helper.
func (cm *ChainManager) blockByIndexLocked(
	ctx context.Context,
	blockIndex uint64,
	txn *database.Txn,
) (models.Block, error) {
	// Query database when available.
	if cm.db != nil {
		tmpBlock, err := cm.db.BlockByIndex(blockIndex, txn)
		if err != nil {
			if errors.Is(err, models.ErrBlockNotFound) {
				return models.Block{}, models.ErrBlockNotFound
			}
			return models.Block{}, err
		}
		return tmpBlock, nil
	}
	// An in-memory manager has no index-backed store. Common blocks of an
	// ephemeral chain are still held by the primary chain, whose point buffer
	// resolves them through the manager's block cache. Callers of this helper
	// already hold the manager read/write lock when chain state must be
	// consistent, so use the lock-free primary lookup here just as the other
	// internal chain reconciliation paths do.
	if primaryChain := cm.primaryChainLocked(); primaryChain != nil &&
		!primaryChain.persistent {
		return primaryChain.blockByIndexLocked(ctx, blockIndex)
	}
	return models.Block{}, models.ErrBlockNotFound
}

func (cm *ChainManager) blockAtOrAfterIndex(
	blockIndex uint64,
	txn *database.Txn,
) (models.Block, error) {
	if cm.db == nil {
		return models.Block{}, models.ErrBlockNotFound
	}
	block, err := cm.db.BlockAtOrAfterIndex(blockIndex, txn)
	if errors.Is(err, models.ErrBlockNotFound) {
		return models.Block{}, models.ErrBlockNotFound
	}
	return block, err
}

func (cm *ChainManager) loadPrimaryChain(ctx context.Context) error {
	persistent := (cm.db != nil)
	chain := &Chain{
		id:         primaryChainId,
		manager:    cm,
		eventBus:   cm.eventBus,
		persistent: persistent,
	}
	if persistent {
		recentBlocks, err := database.BlocksRecent(ctx, cm.db, 1)
		if err != nil {
			return err
		}
		if len(recentBlocks) > 0 {
			chain.currentTip = ochainsync.Tip{
				Point: ocommon.Point{
					Slot: recentBlocks[0].Slot,
					Hash: recentBlocks[0].Hash,
				},
				BlockNumber: recentBlocks[0].Number,
			}
			chain.tipBlockIndex = recentBlocks[0].ID
			chain.rollbackAnchorBlockIndex = recentBlocks[0].ID
		}
		raw, err := cm.db.GetChainState(rollbackHighWaterKey, nil)
		if err != nil {
			return fmt.Errorf("load rollback high-water mark: %w", err)
		}
		if raw != "" {
			highWater, err := strconv.ParseUint(raw, 10, 64)
			if err != nil {
				return fmt.Errorf(
					"parse rollback high-water mark %q: %w", raw, err,
				)
			}
			chain.persistedRollbackAnchor = highWater
			chain.rollbackAnchorBlockIndex = max(
				chain.rollbackAnchorBlockIndex, highWater,
			)
		}
	}
	cm.chains[primaryChainId] = chain
	cm.primary = chain
	return nil
}

// RewindPrimaryChainToPoint prunes the persistent primary chain back to the
// specified point. It is used by the live primary-chain/ledger divergence
// reconciler, once ChainManager.SetLedger has configured the security
// parameter K.
//
// It shares its bound and side effects with a live Chain.Rollback rather
// than pruning blocks directly: the rewind is rejected outright, without
// touching any state, when it would exceed K, and a successful rewind
// publishes ChainRollbackEvent (and a ChainForkEvent when it actually
// removed blocks) and wakes/marks any chain iterators exactly once, the
// same signal NtC clients rely on for a live rollback. Previously this
// deleted blocks directly with no depth bound and no rollback/iterator
// signal, silently truncating the chain out from under downstream
// consumers.
//
// Do not call this before SetLedger: it returns ErrSecurityParamNotConfigured
// rather than silently pruning without a bound. RewindPrimaryChainAtStartup
// is for that case.
//
// This rewinds chain state only. A caller that follows it with a ledger
// metadata rollback must bracket both calls with
// database.Database.BeginDestructiveTransition, so a coordinated read snapshot
// cannot open between the two physical transactions and observe metadata that
// still describes blocks the chain has already deleted.
func (cm *ChainManager) RewindPrimaryChainToPoint(
	ctx context.Context,
	point ocommon.Point,
) error {
	primaryChain, err := cm.persistentPrimaryChain()
	if err != nil {
		return err
	}
	return primaryChain.Rollback(ctx, point)
}

// RewindPrimaryChainAtStartup prunes the persistent primary chain back to
// the specified point without requiring the security parameter K to be
// configured, for reconciling the primary chain against the ledger's own
// applied tip during startup -- before SetLedger has run. It still publishes
// ChainRollbackEvent/ChainForkEvent and wakes/marks chain iterators exactly
// once, the same as RewindPrimaryChainToPoint; it only skips the K bound, since
// a startup gap between two already-durable local stores is not the
// untrusted-peer scenario that bound protects against. Never call this for a
// rollback an untrusted peer requested -- use RewindPrimaryChainToPoint (or
// SecurityParamConfigured to check readiness first) for anything reachable from
// chainsync.
func (cm *ChainManager) RewindPrimaryChainAtStartup(
	ctx context.Context,
	point ocommon.Point,
) error {
	primaryChain, err := cm.persistentPrimaryChain()
	if err != nil {
		return err
	}
	return primaryChain.RollbackUnbounded(ctx, point)
}

// SecurityParamConfigured reports whether SetLedger has configured the
// security parameter K yet. A caller reachable both before and after
// startup (e.g. the primary-chain/ledger divergence reconciler) uses this
// to choose between RewindPrimaryChainAtStartup and
// RewindPrimaryChainToPoint.
//
// It takes the manager read lock because SetLedger can run again while the
// node is serving. Callers must not hold cm.mutex.
func (cm *ChainManager) SecurityParamConfigured() bool {
	return cm.SecurityParam() > 0
}

// persistentPrimaryChain resolves the primary chain for
// RewindPrimaryChainToPoint/RewindPrimaryChainAtStartup and confirms it is
// persistent. It does not re-take primaryChain.batchCommitMutex or
// cm.mutex around the caller's rollback: both RewindPrimaryChainToPoint and
// RewindPrimaryChainAtStartup delete blocks by index through
// Chain.Rollback/RollbackUnbounded now, and rollbackLocked already takes
// both of those (chain.go's batchCommitMutex field, added for the same
// in-flight-batch hazard this function's callers used to close
// separately) for the whole removal loop. Duplicating either lock here
// would double-lock the same primary chain rollbackLocked is about to
// lock itself.
func (cm *ChainManager) persistentPrimaryChain() (*Chain, error) {
	primaryChain, err := cm.primaryChain()
	if err != nil {
		return nil, err
	}
	if !primaryChain.persistent {
		return nil, errors.New("primary chain is not persistent")
	}
	return primaryChain, nil
}

func (cm *ChainManager) addBlock(
	block models.Block,
	txn *database.Txn,
	persistent bool,
) error {
	if persistent {
		// Add block to database
		if err := cm.db.BlockCreate(block, txn); err != nil {
			return err
		}
	} else {
		// Add block to LRU cache (evicts oldest if at capacity)
		cm.blockCache.Put(block)
	}
	return nil
}

func (cm *ChainManager) removeBlockByIndex(
	blockIndex uint64,
) (models.Block, error) {
	// This per-block deletion is one step of a logical primary-chain
	// rollback, and deliberately takes no destructive-transition barrier:
	// rollbackLocked calls it once per block, so acquiring the barrier here
	// would release it between blocks. The ledger rollback caller holds it
	// across the whole chain-delete -> metadata-truncate sequence instead.
	// Refuse before any event is recorded: a removal that cannot happen must
	// not tell the other chains it did.
	if err := cm.db.CheckImmutableFloor(blockIndex); err != nil {
		return models.Block{}, err
	}
	// Record removed block event for each non-primary chain
	for chainId := range cm.chains {
		if chainId == primaryChainId {
			continue
		}
		cm.chainRollbackEvents[chainId] = append(
			cm.chainRollbackEvents[chainId],
			blockIndex,
		)
	}
	// Remove from database
	var removedBlock models.Block
	txn := cm.db.BlockBlobTxn()
	err := txn.Do(func(txn *database.Txn) error {
		tmpBlock, err := cm.db.BlockByIndex(blockIndex, txn)
		if err != nil {
			return err
		}
		removedBlock = tmpBlock
		// Add block to LRU cache in case other chains are using it
		cm.blockCache.Put(tmpBlock)
		// The body stays in the block store as a rolled-back block: a
		// rollback intent may still need it to tell subscribers what this
		// removal undid.
		if err := database.BlockRetireTxn(txn, tmpBlock); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return models.Block{}, err
	}
	return removedBlock, nil
}

func (cm *ChainManager) chainNeedsReconcile(
	chainId ChainId,
	lastCommonBlockIndex uint64,
) bool {
	events, ok := cm.chainRollbackEvents[chainId]
	if !ok {
		return false
	}
	ret := false
	for _, evtIndex := range events {
		if evtIndex <= lastCommonBlockIndex {
			ret = true
			break
		}
	}
	// Clear out events
	delete(cm.chainRollbackEvents, chainId)
	return ret
}
