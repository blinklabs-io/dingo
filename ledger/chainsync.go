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

package ledger

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainselection"
	cardano "github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/governance"
	"github.com/blinklabs-io/dingo/ledger/hardfork"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	olocalstatequery "github.com/blinklabs-io/gouroboros/protocol/localstatequery"
)

const (
	// BlockfetchBatchSize is the maximum number of blocks this chainsync
	// client requests in a single BlockFetch range, so as not to exceed the
	// configured recv queue size in the block-fetch protocol. Exported so
	// the server-side floor on how many blocks a single BlockFetch range
	// request is served (ouroboros.blockfetchMaxBlocksFloor) can assert it
	// stays comfortably above this client's own usage.
	BlockfetchBatchSize = 500

	// BlockfetchMaxRangeBytes bounds the estimated wire size of a single
	// BlockFetch range this client requests, so a run of large blocks (15-20
	// MB per 500 blocks on heavy Preview epochs) is split across ranges
	// instead of forming one oversized request. A single block larger than
	// this still forms a range of its own. See
	// chain.Chain.HeaderRangeAfterBytes and the peer connection's in-flight
	// byte budget, which is sized as a multiple of this value.
	BlockfetchMaxRangeBytes = 8 << 20

	// When we're still meaningfully behind tip, wait for a header runway
	// before starting blockfetch so each batch amortises peer round-trip
	// and protocol overhead over many blocks instead of trickling 1-8
	// blocks per request. The cap was 64 historically (a fork-boundary
	// safety value) — too small for catchup, where the chain can fall
	// thousands of blocks behind and we want to fetch hundreds-per-batch.
	// `desiredBlockfetchBatchHeaders` scales up to this cap based on the
	// observed block-gap; near tip it falls back to small batches for
	// low latency.
	blockfetchMinBatchHeadersWhenBehind = 8
	blockfetchMaxBatchHeadersWhenBehind = 500
	blockfetchMinBatchGapSlots          = 64

	// Maximum number of definitive failures to obtain one queued header range
	// before the queue is dropped. Both failure shapes count against the same
	// range, because a peer that rolled the queued block back can produce
	// either one: a NoBlocks reply when its range server rejects the start
	// point, or a StartBatch/BatchDone pair carrying no blocks. Both reach
	// handleEventBlockfetchBatchDone, the first carrying
	// blockfetch.ErrNoBlocks in the event's RangeErr. Transport, shutdown,
	// and wiring errors do not count, whether they fail the dispatch
	// synchronously or resolve the request later through RangeErr: they do
	// not establish that the peer cannot serve the range.
	//
	// The count is keyed to the range start point rather than being a
	// global consecutive streak, and it deliberately survives both
	// deliveries for other ranges and header-queue churn. Failures against
	// one unfetchable range are minutes apart, and in between the node
	// fetches normally from other peers while forks, connection switches
	// and header mismatches repeatedly clear and refill the queue with the
	// same header. A global streak is reset by all of that, so it fires
	// only when failures happen to land back to back: two identical DevNet
	// runs produced 1 firing against 169 wedge events and 9 against 81.
	// Keying by range makes the same bound deterministic. A miss on a
	// different range starts its own count, so a peer that is briefly
	// behind is not punished, and a delivered block for the stuck range
	// discards its record entirely.
	blockfetchMaxSameRangeFailures = 3

	// nonExtendingBlockRejectionThreshold is how many blocks fetched from the
	// same peer connection may fail chain.AddBlockWithPointDeferred with
	// BlockNotFitChainTipError inside nonExtendingBlockRejectionWindow before
	// that connection is recycled.
	//
	// A peer racing a legitimate rollback/reorg can serve a handful of
	// blocks that briefly no longer fit while its own view of the fork
	// catches up to ours (or ours to its); that settles in at most a few
	// exchanges bounded by normal chain-selection convergence, not dozens.
	// A peer that keeps this up well past any plausible race -- hundreds of
	// rejections at multiple per second, as observed live -- crosses this
	// bound almost immediately, while a transient race spread over the
	// window does not come close. noteBlockAcceptedFromConn forgives the
	// count entirely the moment the same connection actually extends the
	// chain, so a peer that only briefly raced is never punished for it.
	nonExtendingBlockRejectionThreshold = 20

	// nonExtendingBlockRejectionWindow bounds how far apart two
	// non-extending-block rejections from the same connection can be and
	// still count toward the same flood. A gap longer than this restarts
	// the count, so sparse, unrelated rejections spread across a long
	// connection lifetime never accumulate into a false recycle.
	nonExtendingBlockRejectionWindow = 30 * time.Second

	// Warn after this many consecutive watchdog expirations while the same
	// protocol request is still blocked outside the ledger mutex. The request
	// remains protected from duplicate retries, but a permanently wedged peer
	// must become visible at normal log level.
	blockfetchInFlightTimeoutWarnThreshold = 3

	// Number of received blockfetch blocks to buffer before committing them.
	// Keep this small so downstream iterators still see fresh blocks promptly.
	blockfetchCommitBatchSize = 8
	maxBufferedHeadersPerConn = 128

	deferredHeaderValidationSyncStateValue = "true"
	// deferredHeaderMarkerSourceSeparator splits the marker from the address
	// of the peer that supplied the block.
	deferredHeaderMarkerSourceSeparator = "@"
	defaultMaxDeferredHeaderMarkers     = 100_000
	defaultMaxAdmissionVerified         = 100_000

	// shadowBlockfetchPrimarySlowThreshold is the fixed-cutoff fallback
	// used to gate shadow blockfetch dispatch when no peer-population
	// median latency is available (e.g. a fresh node with too few
	// samples). It approximates the upper edge of "healthy primary"
	// for typical preview/preprod peers.
	shadowBlockfetchPrimarySlowThreshold = 250 * time.Millisecond

	// shadowBlockfetchMedianMultiplier scales the observed median peer
	// EWMA latency to derive the "primary is in the slow tail" cutoff.
	// Primary with EWMA above (median * multiplier) gets a shadow buddy;
	// primaries closer to the median ride alone. Adapts the gate to the
	// peer population instead of using a fixed value.
	shadowBlockfetchMedianMultiplier = 1.5

	// shadowBlockfetchMedianMinSamples is the minimum number of peers
	// with at least one EWMA sample required to trust the median-based
	// gate. Below this, fall back to shadowBlockfetchPrimarySlowThreshold.
	shadowBlockfetchMedianMinSamples = 3

	// shadowBlockfetchMaxHeaders is the header-queue depth threshold
	// below which a shadow blockfetch is dispatched. Near tip the queue
	// is short (1–4 headers), so shadow dispatch is cheap and the
	// latency win is real. For bulk catch-up batches the extra request
	// adds noise without meaningful benefit.
	shadowBlockfetchMaxHeaders = 4

	// Default/fallback slot threshold for blockfetch batches
	blockfetchBatchSlotThresholdDefault = 2500 * 20

	// blockfetchNearTipTimeout is a deliberately stricter first-block policy
	// than the protocol client's 60-second timeout ceiling. A near-tip range
	// contains at most a few blocks, so waiting longer would spend leader slots
	// on a peer that has not started its response. Once a block arrives, the
	// 30-second streaming watchdog applies.
	blockfetchNearTipTimeout = 5 * time.Second

	// Timeout for updates on a bulk blockfetch operation.
	blockfetchBusyTimeout = 30 * time.Second

	// Interval for rate-limiting non-active connection drop messages
	dropEventLogInterval = 60 * time.Second

	// Interval for periodic sync progress reporting
	syncProgressLogInterval = 30 * time.Second

	// Rollback loop detection thresholds
	rollbackLoopThreshold = 2               // number of rollbacks to same slot before breaking loop
	rollbackLoopWindow    = 5 * time.Minute // time window for rollback loop detection
	maxRollbackHistory    = 64              // cap on retained rollback records
	// Cap on distinct points tracked for loop counting, across all
	// connections. A peer can present unbounded distinct rollback points
	// inside the window, and every new rollback scans this map under
	// rollbackHistoryMu.
	maxRollbackCounts = 4 * maxRollbackHistory

	// chainsyncResyncCoalesceWindow is how long repeated resync requests for
	// one connection are treated as the same divergence episode.
	chainsyncResyncCoalesceWindow = 10 * time.Second

	// Number of consecutive header mismatches before triggering
	// a chainsync re-sync to recover from persistent forks.
	// A higher threshold gives tryResolveFork more chances to
	// find the common ancestor and reduces disruptive resyncs
	// in multi-producer networks where short forks are expected.
	headerMismatchResyncThreshold = 20

	maxPeerHeaderHistoryPerConn = 256
	// Genesis fork resolution can need more than the normal K-sized history to
	// compare a candidate's density, but retaining decoded headers for an
	// entire slot window makes memory proportional to an attacker-controlled
	// number of blocks. Store wire header bytes lazily and bound both each peer
	// and all peers together. The global budget preserves at least the normal
	// K-sized history where possible; when pressure requires retiring a peer,
	// fork recovery falls back to a fresh intersection.
	maxPeerHeaderHistoryBytesPerConn = 8 << 20
	// A connection whose oldest retained header is still ahead of the local
	// tip may exceed the per-connection budget up to this bound, sized to
	// hold a full header queue (chain.DefaultMaxQueuedHeaders records of about
	// 1.5 KiB each with record overhead) so a queue clear never leaves
	// in-flight headers with an ancestry the walk cannot reach.
	maxPeerHeaderHistoryUnappliedBytesPerConn = 24 << 20
	maxPeerHeaderHistoryBytesTotal            = 64 << 20
	minPeerHeaderHistoryRecords               = maxPeerHeaderHistoryPerConn
	peerHeaderHistoryRecordOverhead           = 512

	// Match ouroboros-consensus' default maximum permissible clock skew. A
	// header within this window is held until its slot begins; an earlier
	// resolvable header is dropped and recovered by a peer-local re-intersection
	// without treating ambiguous local clock skew as a peer fault.
	defaultHeaderClockSkew = 2 * time.Second
)

// ErrRollbackLoopDetected is returned by handleEventChainsyncRollback when
// the same peer repeatedly requests a rollback to the same slot within the
// rollback loop detection window. The rollback is skipped to break the loop,
// and the caller should trigger a chainsync re-sync to recover.
var ErrRollbackLoopDetected = errors.New(
	"rollback loop detected: same slot rolled back too many times within window",
)

var ErrRollbackExceedsMithrilBoundary = errors.New(
	"rollback exceeds Mithril trust boundary",
)

// ErrChainTruncatedLedgerRollbackFailed reports the one rollback outcome that
// left the node's two halves disagreeing: the primary chain truncation
// committed and the ledger rollback that follows it did not, so the ledger tip
// names a block the chain has deleted. It is deliberately distinct from the
// refusal errors above, which mean no state changed and a re-intersect is
// enough; recovering from this one the same way resumes from the stale ledger
// tip. See LedgerState.reportFailedLedgerRollbackAfterTruncation.
var ErrChainTruncatedLedgerRollbackFailed = errors.New(
	"primary chain truncated but ledger rollback failed",
)

// ErrRollbackBelowUtxoJournal reports a rollback target older than the oldest
// point the live UTxO set's journal reaches. The set rolls back from its
// journal alone, so it cannot return to the target. The rollback is refused
// with the chain and the ledger untouched.
var ErrRollbackBelowUtxoJournal = errors.New(
	"rollback below the live UTxO set's journal",
)

// ErrNoAppliedAncestorBelowContestedSlot reports that a rollback target shares
// the applied tip's slot with a different hash and no applied ancestor below
// that slot could be found to rewind to. The contested slot's effects cannot be
// truncated in place, so the rollback fails loudly rather than reporting a
// repair that left the UTxO set diverged.
var ErrNoAppliedAncestorBelowContestedSlot = errors.New(
	"no applied ancestor below contested slot",
)

type peerHeaderRecord struct {
	// event carries only the metadata needed to reconstruct a ChainsyncEvent.
	// Production records leave BlockHeader nil and decode headerCbor only when
	// recovery actually needs it. In-package synthetic headers may provide an
	// event with a header and use that fallback when no CBOR is available.
	event      ChainsyncEvent
	headerCbor []byte
	prevHash   []byte
	decodeType uint
	bytes      int
	sequence   uint64
}

type peerHeaderChain struct {
	order         []string
	byHash        map[string]peerHeaderRecord
	retainedBytes int
}

type peerHeaderHistoryCandidate struct {
	historyKey string
	sequence   uint64
	index      int
}

type peerHeaderHistoryCandidateHeap []*peerHeaderHistoryCandidate

func (h *peerHeaderHistoryCandidateHeap) Len() int { return len(*h) }

func (h *peerHeaderHistoryCandidateHeap) Less(i, j int) bool {
	if (*h)[i].sequence != (*h)[j].sequence {
		return (*h)[i].sequence < (*h)[j].sequence
	}
	return (*h)[i].historyKey < (*h)[j].historyKey
}

func (h *peerHeaderHistoryCandidateHeap) Swap(i, j int) {
	(*h)[i], (*h)[j] = (*h)[j], (*h)[i]
	(*h)[i].index = i
	(*h)[j].index = j
}

func (h *peerHeaderHistoryCandidateHeap) Push(value any) {
	candidate := value.(*peerHeaderHistoryCandidate) //nolint:forcetypeassert
	candidate.index = len(*h)
	*h = append(*h, candidate)
}

func (h *peerHeaderHistoryCandidateHeap) Pop() any {
	old := *h
	last := len(old) - 1
	candidate := old[last]
	clear(old[last:])
	candidate.index = -1
	*h = old[:last]
	return candidate
}

// peerHeaderHistoryPathCacheEntry memoizes one retained header's walk toward
// a locally known ancestor while replaying a rollback. The cache is scoped to
// one recovery pass, so decoded headers are released with the pass and cannot
// outlive the peer history budget.
type peerHeaderHistoryPathCacheEntry struct {
	ancestor       ocommon.Point
	distance       int
	hasRecord      bool
	ok             bool
	depthExhausted bool
	event          ChainsyncEvent
	nextHash       string
}

type peerHeaderHistoryPathStep struct {
	event    ChainsyncEvent
	key      string
	nextHash string
}

func (ls *LedgerState) handleEventChainsync(evt event.Event) {
	// Registered before the mutex is taken so defer's LIFO order runs it
	// after the unlock: publishing under ls.chainsyncMutex deadlocks the
	// node. See pendingPublishes.
	var pending pendingPublishes
	defer pending.flush()
	// Every header-queue mutation below (admit, clear, fork replay,
	// rollback) enqueues its chain.header event on the chain-level
	// sequencer under c.mutex, which is what keeps announcements ordered
	// against the invalidations that void them. Registering the drain here
	// -- it is idempotent per chain -- means no individual mutation site
	// has to remember to. See chain.Chain.PublishPendingChainUpdates.
	pending.drainChain(ls.chain)
	e, ok := evt.Data.(ChainsyncEvent)
	if !ok {
		ls.chainsyncMutex.Lock()
		defer ls.chainsyncMutex.Unlock()
		ls.logUnexpectedChainsyncEventData("ChainsyncEvent", evt)
		return
	}
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	if !ls.isConnectionLive(e.ConnectionId) {
		ls.config.Logger.Debug(
			"ignoring chainsync event from closed connection",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"rollback", e.Rollback,
			"slot", e.Point.Slot,
		)
		ls.discardBufferedPeerHeaders(e.ConnectionId, &pending)
		queuePeerTipAdmission(&pending, e, false)
		ls.removePeerHeaderHistory(connIdKey(e.ConnectionId))
		ls.forgetChainsyncSession(connIdKey(e.ConnectionId))
		return
	}
	if e.SessionReopened {
		ls.forgetChainsyncSession(connIdKey(e.ConnectionId))
		// The coalescing window assumes a resync ends the connection ID. A
		// re-intersect keeps it, so a divergence on the new cursor would be
		// suppressed and the peer left delivering headers nothing accepts.
		ls.clearChainsyncResyncCoalesce(e.ConnectionId)
		// The peer replays from the intersection. Headers buffered from the
		// old cursor would sit ahead of that replay, and its mismatch count
		// would be charged to the new cursor.
		ls.rejectBufferedHeaderEvents(
			ls.takeBufferedPeerHeaders(e.ConnectionId),
			&pending,
		)
		ls.resetHeaderMismatches(connIdKey(e.ConnectionId))
		return
	}
	// Also drops an event published before the hold was taken.
	if ls.connectionIngestHeld(e.ConnectionId) {
		queuePeerTipAdmission(&pending, e, false)
		return
	}
	ls.chainsyncBlockfetchMutex.Lock()
	blockfetchPeerFailed := ls.blockfetchPeerFailedLocked(e.ConnectionId)
	ls.chainsyncBlockfetchMutex.Unlock()
	if blockfetchPeerFailed {
		ls.config.Logger.Debug(
			"ignoring chainsync event from failed blockfetch peer",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"rollback", e.Rollback,
			"slot", e.Point.Slot,
		)
		ls.rejectBufferedHeaderEvents(
			ls.takeBufferedPeerHeaders(e.ConnectionId),
			&pending,
		)
		queuePeerTipAdmission(&pending, e, false)
		return
	}
	if e.Rollback {
		// A deferred rollback may be dropped later, but the peer's cursor
		// has moved to its point either way, so what it sent past it is
		// no longer replayable.
		ls.withdrawPeerHeaders(e, &pending)
		if ls.deferOpeningChainsyncRollback(e) {
			return
		}
		ls.processChainsyncRollback(e, &pending)
	} else if e.BlockHeader != nil {
		ls.resolveOpeningChainsyncRollback(e, &pending)
		if err := ls.handleEventChainsyncBlockHeaderWithPending(e, &pending); err != nil {
			// Header queue full is expected during bulk sync when
			// pipelined headers arrive faster than blockfetch can
			// drain them. Log at DEBUG to avoid log spam.
			if errors.Is(err, chain.ErrHeaderQueueFull) {
				ls.config.Logger.Debug(
					"failed to handle block header",
					"component", "ledger",
					"error", err,
					"slot", e.Point.Slot,
					"hash", hex.EncodeToString(e.Point.Hash),
				)
				return
			}
			ls.config.Logger.Error(
				"failed to handle block header",
				"component", "ledger",
				"error", err,
				"slot", e.Point.Slot,
				"hash", hex.EncodeToString(e.Point.Hash),
			)
			pending.add(
				ls.config.EventBus,
				LedgerErrorEventType,
				event.NewEvent(
					LedgerErrorEventType,
					LedgerErrorEvent{
						Error:     err,
						Operation: "block_header",
						Point:     e.Point,
					},
				),
			)
			return
		}
	}
}

func (ls *LedgerState) isConnectionLive(
	connId ouroboros.ConnectionId,
) bool {
	if ls.config.ConnectionLiveFunc == nil {
		return true
	}
	return ls.config.ConnectionLiveFunc(connId)
}

func (ls *LedgerState) setChainsyncState(
	state ChainsyncState,
) ChainsyncState {
	ls.Lock()
	previous := ls.chainsyncState
	ls.chainsyncState = state
	ls.Unlock()
	return previous
}

func (ls *LedgerState) setChainsyncStateIf(
	current ChainsyncState,
	next ChainsyncState,
) bool {
	ls.Lock()
	defer ls.Unlock()
	if ls.chainsyncState != current {
		return false
	}
	ls.chainsyncState = next
	return true
}

func (ls *LedgerState) validationStateSnapshot() (bool, uint64) {
	ls.RLock()
	defer ls.RUnlock()
	return ls.validationEnabled, ls.mithrilLedgerSlot
}

func (ls *LedgerState) mithrilLedgerSlotSnapshot() uint64 {
	ls.RLock()
	defer ls.RUnlock()
	return ls.mithrilLedgerSlot
}

// slotCoveredByMithril reports whether slot falls within an imported
// Mithril snapshot's certified range. It is sound only for a block already
// on the primary chain: once that chain holds the trust boundary block it
// cannot gain a block at or below the boundary, because every add must
// follow its parent's slot and no rollback goes below the boundary. A header
// or block offered by a peer uses pointCoveredByMithril instead.
func (ls *LedgerState) slotCoveredByMithril(slot uint64) bool {
	mithrilLedgerSlot := ls.mithrilLedgerSlotSnapshot()
	return mithrilLedgerSlot != 0 && slot <= mithrilLedgerSlot
}

// pointCoveredByMithril reports whether point names a block the Mithril
// import certified: at or below the trust boundary slot and on the primary
// chain, which also holds the trust boundary block. A peer chooses the slot
// a header carries, so the slot alone does not establish that coverage.
func (ls *LedgerState) pointCoveredByMithril(point ocommon.Point) bool {
	if !ls.slotCoveredByMithril(point.Slot) {
		return false
	}
	ctx := ls.lifecycleContext()
	boundary, ok := ls.mithrilTrustBoundaryPoint(ctx)
	if !ok {
		return false
	}
	for _, p := range []ocommon.Point{point, boundary} {
		onChain, err := ls.primaryChainContainsPoint(ctx, p)
		if err != nil || !onChain {
			return false
		}
	}
	return true
}

func headerValidationPointKey(point ocommon.Point) string {
	return fmt.Sprintf("%d:%s", point.Slot, hex.EncodeToString(point.Hash))
}

// boundDeferredHeaderValidation keeps the deferred-header set, and its
// persisted markers, within maxDeferredHeaderMarkers. The applied-tip eviction
// cannot do this: when the header chain runs far ahead of a stalled applied
// tip, every new entry sits above that cutoff.
//
// Once over the cap it evicts the lowest-slot entries down to three quarters of
// it, so the work is amortised across admissions. A marker is the only thing
// that makes apply run header verification for a block whose admission was
// deferred, so eviction first raises deferredHeaderValidationFloor past every
// evicted slot and persists it: a block below the floor is verified in full at
// apply whether or not it has a marker. The floor is stored before any marker
// is deleted, so a failure leaves the set unbounded rather than unverified.
//
// The caller must not hold deferredHeaderValidationMu, and must not hold the
// blockfetch mutex across the database writes (see deletePersistedDeferredMarkers).
func (ls *LedgerState) boundDeferredHeaderValidation() error {
	// Serialize the snapshot, durable floor write, and marker deletion. The
	// in-memory mutex must be released for the database write to avoid lock
	// inversion with block apply, so it cannot also serialize concurrent bounds.
	ls.deferredHeaderValidationBoundMu.Lock()
	defer ls.deferredHeaderValidationBoundMu.Unlock()

	limit := ls.maxDeferredHeaderMarkers
	if limit <= 0 {
		limit = defaultMaxDeferredHeaderMarkers
	}
	ls.deferredHeaderValidationMu.Lock()
	if len(ls.deferredHeaderValidation) <= limit {
		ls.deferredHeaderValidationMu.Unlock()
		return nil
	}
	type markedPoint struct {
		key  string
		slot uint64
	}
	marked := make([]markedPoint, 0, len(ls.deferredHeaderValidation))
	for key := range ls.deferredHeaderValidation {
		// An unparseable key can never be verified; evicting it at slot 0
		// raises nothing.
		slot, _ := slotFromHeaderValidationKey(key)
		marked = append(marked, markedPoint{key: key, slot: slot})
	}
	floor := ls.deferredHeaderValidationFloor
	ls.deferredHeaderValidationMu.Unlock()

	slices.SortFunc(marked, func(a, b markedPoint) int {
		return cmp.Compare(a.slot, b.slot)
	})
	evictCount := len(marked) - limit*3/4
	evictedKeys := make([]string, 0, evictCount)
	for _, m := range marked[:evictCount] {
		evictedKeys = append(evictedKeys, m.key)
		floor = max(floor, m.slot+1)
	}
	if ls.db != nil {
		if err := ls.ledgerDB().SetDeferredHeaderFloor(floor); err != nil {
			return fmt.Errorf("persist deferred header floor: %w", err)
		}
	}
	ls.deferredHeaderValidationMu.Lock()
	ls.deferredHeaderValidationFloor = max(
		ls.deferredHeaderValidationFloor,
		floor,
	)
	for _, key := range evictedKeys {
		delete(ls.deferredHeaderValidation, key)
	}
	ls.deferredHeaderValidationMu.Unlock()
	return ls.deletePersistedDeferredMarkers(evictedKeys)
}

// markAdmissionVerified records that point's header passed full verification
// at blockfetch admission, so block-pipeline replay need not verify it again.
// The record is only an optimisation: a block without one is verified in full,
// so when the set is at its cap, after dropping records at or below the
// applied tip (replayed or abandoned), a new record is simply not kept.
type admissionVerifiedRecord struct {
	pointKey   string
	generation uint64
}

func (ls *LedgerState) markAdmissionVerified(
	point ocommon.Point,
	generation uint64,
) {
	limit := ls.maxAdmissionVerified
	if limit <= 0 {
		limit = defaultMaxAdmissionVerified
	}
	tipSlot := ls.loadTipSnapshot().currentTip.Point.Slot
	ls.admissionVerifiedMu.Lock()
	defer ls.admissionVerifiedMu.Unlock()
	if len(ls.admissionVerified) >= limit {
		for slot := range ls.admissionVerified {
			if slot <= tipSlot {
				delete(ls.admissionVerified, slot)
			}
		}
		if len(ls.admissionVerified) >= limit {
			return
		}
	}
	if ls.admissionVerified == nil {
		ls.admissionVerified = make(map[uint64]admissionVerifiedRecord)
	}
	ls.admissionVerified[point.Slot] = admissionVerifiedRecord{
		pointKey:   headerValidationPointKey(point),
		generation: generation,
	}
}

// consumeAdmissionVerified removes any record for point's slot and reports
// whether it was for exactly this point. A record for another hash at the same
// slot is dropped without vouching for point.
func (ls *LedgerState) consumeAdmissionVerified(point ocommon.Point) bool {
	ls.admissionVerifiedMu.Lock()
	record, ok := ls.admissionVerified[point.Slot]
	if !ok {
		ls.admissionVerifiedMu.Unlock()
		return false
	}
	delete(ls.admissionVerified, point.Slot)
	ls.admissionVerifiedMu.Unlock()
	return record.pointKey == headerValidationPointKey(point) &&
		ls.headerCryptoVerificationGenerationCurrent(record.generation)
}

type deferredHeaderClaim struct {
	source ouroboros.ConnectionId
}

// deferredHeaderEntry keeps each unadmitted copy's claim separately. An
// admitted or restored marker stays pinned until apply or retention cleanup
// resolves the point.
type deferredHeaderEntry struct {
	claims         []*deferredHeaderClaim
	retainedSource ouroboros.ConnectionId
	retained       bool
}

func (e deferredHeaderEntry) source() ouroboros.ConnectionId {
	if len(e.claims) > 0 {
		return e.claims[len(e.claims)-1].source
	}
	return e.retainedSource
}

// markDeferredHeaderValidationFrom registers one fetched copy's ownership of
// the point's deferred marker.
func (ls *LedgerState) markDeferredHeaderValidationFrom(
	point ocommon.Point,
	source ouroboros.ConnectionId,
) *deferredHeaderClaim {
	claim := &deferredHeaderClaim{source: source}
	key := headerValidationPointKey(point)
	ls.deferredHeaderValidationMu.Lock()
	defer ls.deferredHeaderValidationMu.Unlock()
	if ls.deferredHeaderValidation == nil {
		ls.deferredHeaderValidation = make(map[string]deferredHeaderEntry)
	}
	entry := ls.deferredHeaderValidation[key]
	entry.claims = append(entry.claims, claim)
	ls.deferredHeaderValidation[key] = entry
	return claim
}

// releaseDeferredHeaderClaim reports whether that copy owned the final
// claim. A retry, a fully verified copy, or a copy whose point was already
// resolved must not release another copy's claim.
func (ls *LedgerState) releaseDeferredHeaderClaim(
	point ocommon.Point,
	claim *deferredHeaderClaim,
) bool {
	return ls.finishDeferredHeaderClaim(point, claim, false)
}

// finishDeferredHeaderClaim retires a fetch's claim. An accepted copy
// transfers it to the point, so repeated adoption has only one retained pin.
func (ls *LedgerState) finishDeferredHeaderClaim(
	point ocommon.Point,
	claim *deferredHeaderClaim,
	admitted bool,
) bool {
	if claim == nil {
		return false
	}
	key := headerValidationPointKey(point)
	ls.deferredHeaderValidationMu.Lock()
	defer ls.deferredHeaderValidationMu.Unlock()
	entry := ls.deferredHeaderValidation[key]
	idx := slices.Index(entry.claims, claim)
	if idx < 0 {
		return false
	}
	entry.claims = slices.Delete(entry.claims, idx, idx+1)
	if admitted {
		entry.retained = true
		entry.retainedSource = claim.source
	}
	if len(entry.claims) == 0 && !entry.retained {
		delete(ls.deferredHeaderValidation, key)
		return true
	}
	ls.deferredHeaderValidation[key] = entry
	return false
}

// deferredHeaderSource returns the connection that supplied the deferred
// block at point, or the zero value if it is unknown or not deferred.
func (ls *LedgerState) deferredHeaderSource(
	point ocommon.Point,
) ouroboros.ConnectionId {
	ls.deferredHeaderValidationMu.Lock()
	defer ls.deferredHeaderValidationMu.Unlock()
	return ls.deferredHeaderValidation[headerValidationPointKey(point)].source()
}

// takeDeferredHeaderValidation removes point's deferred marker and returns the
// connection that supplied its block.
func (ls *LedgerState) takeDeferredHeaderValidation(
	point ocommon.Point,
) (ouroboros.ConnectionId, bool) {
	ls.deferredHeaderValidationMu.Lock()
	defer ls.deferredHeaderValidationMu.Unlock()
	key := headerValidationPointKey(point)
	entry, ok := ls.deferredHeaderValidation[key]
	if !ok {
		return ouroboros.ConnectionId{}, false
	}
	delete(ls.deferredHeaderValidation, key)
	return entry.source(), true
}

// evictStaleDeferredHeadersLocked drops deferred-header entries that are
// provably abandoned. A canonical deferred header is consumed by
// takeDeferredHeaderValidation when its block is applied, so an entry still
// present once the cursor has passed its slot is on a fork; keeping it forever
// would pin its epoch's pool_stake_snapshot rows forever.
//
// Eviction is gated on the ROLLBACK HORIZON, not on the bare tip. Eviction
// removes the durable marker as well as the in-memory entry, and
// that marker is the only thing that makes deferredHeaderValidationRequired
// return true at apply. If chain selection later rolls back and re-adopts a
// fork containing an evicted point, its block applies with required == false,
// so verifyDeferredBlockHeaderState returns nil and the block is adopted with
// its stateful leader-eligibility check never run -- a validation bypass that
// does not exist on main, where the entry and marker survive. Evicting only
// below tipSlot-rollbackHorizon (the stability window, 3k/f slots, past which
// chain selection cannot re-adopt a fork) makes "abandoned" mean unreachable
// rather than merely behind the cursor, so no entry that a rollback could
// resurrect is ever dropped: re-adopting an evicted point would skip
// the deferred header check.
//
// Entries with an unparseable key are dropped regardless of the horizon: they
// can never be validated, so no re-adoption can make use of them. Returns the
// evicted map keys so the caller can delete their persisted markers. The caller
// must hold deferredHeaderValidationMu; tipSlot and rollbackHorizon are read by
// the caller BEFORE taking it, because both ls.loadTipSnapshot's era-derived
// window (calculateStabilityWindow) and the tip read take ls.RWMutex, and
// taking that under deferredHeaderValidationMu would invert the order block
// apply uses (ls lock -> deferredHeaderValidationMu).
func (ls *LedgerState) evictStaleDeferredHeadersLocked(
	tipSlot uint64,
	rollbackHorizon uint64,
) []string {
	if len(ls.deferredHeaderValidation) == 0 {
		return nil
	}
	// The whole chain is still inside the horizon, so nothing is unreachable
	// yet. Unparseable keys are still evicted below.
	var cutoff uint64
	if tipSlot > rollbackHorizon {
		cutoff = tipSlot - rollbackHorizon
	}
	var evicted []string
	for key := range ls.deferredHeaderValidation {
		slot, err := slotFromHeaderValidationKey(key)
		// STRICTLY below the cutoff: a block that deep cannot be re-adopted,
		// so an entry still present is abandoned and safe to forget. Anything
		// at or above the cutoff keeps both its entry and its marker so a
		// rollback-then-re-adopt still finds required == true at apply.
		if err != nil || slot < cutoff {
			evicted = append(evicted, key)
			delete(ls.deferredHeaderValidation, key)
		}
	}
	return evicted
}

// deletePersistedDeferredMarkers removes the persisted markers for a set of
// evicted deferred-header map keys. It runs after the in-memory eviction has
// already released the retention pin, so a delete failure only leaves a dead
// marker row to be re-cleaned on a later pass.
//
// It re-checks each key under deferredHeaderValidationMu and skips any that is
// present in the in-memory set again: between eviction (which happens for a key
// whose slot is below the rollback horizon) and this cleanup, that same point
// can be re-deferred and re-persisted -- markDeferredHeaderValidationFrom and
// persistDeferredHeaderValidation run together on the chainsync path. Deleting
// the marker for a currently-live entry would drop the durable pin for an
// active deferred header, so on the next restart repopulate would miss it and
// cleanup could prune the snapshot it needs: an evicted-marker delete can race
// a re-defer.
//
// The membership test alone cannot close that window, because the lock is
// released before the delete (see below): a re-defer landing between the test
// and the delete would have its fresh marker deleted, and a restart would then
// find no marker, so deferredHeaderValidationRequired returns false and
// verifyDeferredBlockHeaderState skips the stateful check for a header that is
// still outstanding. So the delete is made effectively conditional by
// re-testing membership AFTER it and RE-PERSISTING the marker for any key that
// came back, rather than by holding the lock across the delete. Re-persisting
// is idempotent (SetDeferredHeaderMarker of the same key) and runs with no lock
// held, so it closes the window without reintroducing the lock inversion.
func (ls *LedgerState) deletePersistedDeferredMarkers(mapKeys []string) error {
	if len(mapKeys) == 0 || ls.db == nil {
		return nil
	}
	// The membership test is taken under the lock, but the lock is released
	// before the delete, so no durable write is made while holding a mutex
	// block apply takes inside its transaction
	// (takeDeferredHeaderValidation). A point
	// re-deferred (and re-persisted) between the membership test
	// and the delete keeps its live pin in the in-memory set for the running
	// process, so the retention floor still covers it; only its durable marker
	// could be dropped, and solely if the re-defer lands in that narrow window
	// AND the node then restarts before the next cleanup re-persists it. That
	// residual is accepted in exchange for never inverting the lock order.
	var cleanupErr error
	for _, k := range mapKeys {
		ls.deferredHeaderValidationMu.Lock()
		_, live := ls.deferredHeaderValidation[k]
		ls.deferredHeaderValidationMu.Unlock()
		if live {
			// Re-admitted since eviction: its marker is now backing a live pin.
			continue
		}
		// A restore failure inside deleteDeferredMarkerUnlessReadmitted (a point
		// re-admitted during its delete whose marker could not be re-persisted)
		// is a LOST DURABLE PIN and must not be swallowed:
		// it is joined and propagated so the caller
		// (PrunePoolSnapshotsWithRetentionFloor -> the retention guard ->
		// cleanupOldSnapshots) surfaces the failed cleanup instead of continuing
		// with a marker that a restart would miss. Remaining keys are still
		// processed so one failure does not leak the other stale markers.
		if err := ls.deleteDeferredMarkerUnlessReadmitted(k); err != nil {
			cleanupErr = errors.Join(cleanupErr, err)
		}
	}
	return cleanupErr
}

// deferredMarkerRestoreMaxAttempts bounds the retry on re-persisting the marker
// for a point re-admitted during its delete. A handful of attempts rides out a
// transient sqlite-busy without spinning; exhausting them is treated as a lost
// durable pin and propagated.
const deferredMarkerRestoreMaxAttempts = 3

// deleteDeferredMarkerUnlessReadmitted deletes one evicted key's persisted
// marker, then restores it if the key was re-admitted to the in-memory
// deferred set while the delete was in flight.
//
// Neither DB call runs under deferredHeaderValidationMu (that would invert the
// lock order against block apply), so the caller's membership test cannot be
// atomic with the delete. The delete is instead made effectively conditional
// after the fact: re-testing membership and re-persisting is idempotent, and it
// leaves the durable marker present for exactly the keys that are live when
// this returns. Without the restore, a point re-deferred in that window keeps
// its in-memory entry but loses its marker, and after a restart
// repopulateDeferredHeaderValidation misses it — so
// deferredHeaderValidationRequired returns false and
// verifyDeferredBlockHeaderState skips the stateful check for a header that is
// still outstanding.
//
// A failed delete leaves the durable marker in place, so the retention
// pin is NOT lost — the stale row is simply re-cleaned on a later pass — and is
// logged best-effort. A failed RESTORE is different: it drops the durable pin
// for a header that is live again in the in-memory set, so after a restart the
// stateful check would be skipped. It is retried a bounded number of times and,
// if it still fails, PROPAGATED to the caller (a restoration failure must not
// pass silently). The in-memory entry survives regardless, so the running
// process keeps the pin; propagation surfaces the lost DURABLE pin so the node
// fails the cleanup rather than continuing toward a restart that would lose it.
func (ls *LedgerState) deleteDeferredMarkerUnlessReadmitted(k string) error {
	if err := ls.deleteDeferredMarkerByKey(k); err != nil {
		ls.config.Logger.Warn(
			"failed to delete stale deferred-header marker",
			"key", k,
			"error", err,
			"component", "ledger",
		)
		return nil
	}
	ls.deferredHeaderValidationMu.Lock()
	_, readmitted := ls.deferredHeaderValidation[k]
	ls.deferredHeaderValidationMu.Unlock()
	if !readmitted {
		return nil
	}
	var restoreErr error
	for attempt := 1; attempt <= deferredMarkerRestoreMaxAttempts; attempt++ {
		ls.deferredHeaderValidationMu.Lock()
		source := ls.deferredHeaderValidation[k].source()
		ls.deferredHeaderValidationMu.Unlock()
		restoreErr = ls.ledgerDB().SetDeferredHeaderMarkerWithValue(
			k,
			deferredHeaderMarkerBlobValue(source),
		)
		if restoreErr == nil {
			return nil
		}
		ls.config.Logger.Warn(
			"failed to restore re-deferred header marker; retrying",
			"key", k,
			"attempt", attempt,
			"error", restoreErr,
			"component", "ledger",
		)
	}
	return fmt.Errorf(
		"restore re-deferred header marker %q after %d attempts: %w",
		k,
		deferredMarkerRestoreMaxAttempts,
		restoreErr,
	)
}

// deleteDeferredMarkerByKey removes the durable marker for a map key. Any
// error leaves it in place: the caller treats a failed delete as harmless only
// because the durable marker survives it, and skips the readmission re-test on
// that basis.
func (ls *LedgerState) deleteDeferredMarkerByKey(k string) error {
	return ls.ledgerDB().DeleteDeferredHeaderMarker(k)
}

// repopulateDeferredHeaderValidation rebuilds the in-memory deferred-header set
// from the persisted markers at startup, so the
// snapshot retention floor (PrunePoolSnapshotsWithRetentionFloor) covers
// headers still awaiting apply from before the restart -- otherwise the first
// post-restart epoch cleanup could prune a pool-stake snapshot such a header
// needs.
//
// This MUST fail closed. A scan failure that is swallowed leaves the in-memory
// set empty, so the retention floor does not cover pre-restart deferred headers
// and the first post-restart cleanup can prune a snapshot one of them needs.
// Once the apply cursor then passes that header, stateful verification finds
// the snapshot gone and hard-rejects it instead of deferring -- the exact
// misclassification the retention pin exists to prevent. Apply-time
// re-validation from
// the per-point marker cannot save it: the snapshot is already gone. So a load
// failure is surfaced to LedgerState.Start, which aborts startup; the operator
// retries rather than running with an unpinned retention floor; a swallowed
// marker-scan failure would reopen the pruned-snapshot bug.
func (ls *LedgerState) repopulateDeferredHeaderValidation() error {
	if ls.db == nil {
		return nil
	}
	markers, err := ls.ledgerDB().ListDeferredHeaderMarkerValues()
	if err != nil {
		return fmt.Errorf(
			"repopulate deferred-header set from persisted markers: %w",
			err,
		)
	}
	keys := make([]string, 0, len(markers))
	blobValues := make(map[string][]byte, len(markers))
	for _, marker := range markers {
		keys = append(keys, marker.Key)
		blobValues[marker.Key] = marker.Value
	}
	floor, found, err := ls.ledgerDB().DeferredHeaderFloor()
	if err != nil {
		return fmt.Errorf("read deferred header floor: %w", err)
	}
	if found {
		ls.deferredHeaderValidationMu.Lock()
		ls.deferredHeaderValidationFloor = max(
			ls.deferredHeaderValidationFloor,
			floor,
		)
		ls.deferredHeaderValidationMu.Unlock()
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	restoredSources := make(map[string]ouroboros.ConnectionId, len(keys))
	for _, mapKey := range keys {
		if mapKey == "" {
			continue
		}
		payload, persisted := blobValues[mapKey]
		var source ouroboros.ConnectionId
		if persisted {
			source, err = deferredHeaderMarkerBlobSource(payload)
			if err != nil {
				return fmt.Errorf(
					"decode deferred-header marker %q: %w", mapKey, err,
				)
			}
		}
		restoredSources[mapKey] = source
	}
	ls.deferredHeaderValidationMu.Lock()
	if len(restoredSources) > 0 && ls.deferredHeaderValidation == nil {
		ls.deferredHeaderValidation = make(
			map[string]deferredHeaderEntry, len(restoredSources),
		)
	}
	for key, source := range restoredSources {
		entry := ls.deferredHeaderValidation[key]
		entry.retained = true
		entry.retainedSource = source
		ls.deferredHeaderValidation[key] = entry
	}
	ls.deferredHeaderValidationMu.Unlock()
	restored := len(restoredSources)
	if restored > 0 {
		ls.config.Logger.Info(
			"repopulated deferred-header set from persisted markers",
			"count", restored,
			"component", "ledger",
		)
	}
	return ls.boundDeferredHeaderValidation()
}

// persistDeferredHeaderValidation durably records the deferred-header marker
// for point in the blob store.
func (ls *LedgerState) persistDeferredHeaderValidation(
	point ocommon.Point,
) error {
	if ls.db == nil {
		return nil
	}
	ls.deferredHeaderMarkerWriteMu.Lock()
	defer ls.deferredHeaderMarkerWriteMu.Unlock()
	if err := ls.ledgerDB().SetDeferredHeaderMarkerWithValue(
		headerValidationPointKey(point),
		deferredHeaderMarkerBlobValue(ls.deferredHeaderSource(point)),
	); err != nil {
		return fmt.Errorf("set deferred header validation marker: %w", err)
	}
	return nil
}

// deleteUnclaimedDeferredMarker serializes the last claim's cleanup with
// admission's durable write. A new claim arriving after the membership check
// cannot be queued until its own write, which runs after this delete.
func (ls *LedgerState) deleteUnclaimedDeferredMarker(key string) error {
	ls.deferredHeaderMarkerWriteMu.Lock()
	defer ls.deferredHeaderMarkerWriteMu.Unlock()
	ls.deferredHeaderValidationMu.Lock()
	_, claimed := ls.deferredHeaderValidation[key]
	ls.deferredHeaderValidationMu.Unlock()
	if claimed {
		return nil
	}
	return ls.deleteDeferredMarkerByKey(key)
}

// clearPersistentDeferredHeaderValidation removes the durable marker.
//
// With a transaction the blob record is removed only once that transaction
// commits. Deleting it earlier would let a crash between the blob commit and
// the metadata commit leave the block unapplied with no marker, so its
// stateful check would be skipped on replay. A marker that outlives a crash
// is harmless: the retention guard evicts it.
func (ls *LedgerState) clearPersistentDeferredHeaderValidation(
	point ocommon.Point,
	txn ledgerdb.Txn,
) error {
	if ls.db == nil {
		return nil
	}
	key := headerValidationPointKey(point)
	if txn == nil {
		if err := ls.deleteUnclaimedDeferredMarker(key); err != nil {
			return fmt.Errorf(
				"delete deferred header validation marker: %w",
				err,
			)
		}
		return nil
	}
	txn.AfterCommit(func() {
		if err := ls.deleteUnclaimedDeferredMarker(key); err != nil {
			ls.config.Logger.Warn(
				"failed to delete resolved deferred-header marker",
				"key", key,
				"error", err,
				"component", "ledger",
			)
		}
	})
	return nil
}

func (ls *LedgerState) deferredHeaderValidationRequired(
	point ocommon.Point,
) (bool, ouroboros.ConnectionId, error) {
	return ls.deferredHeaderValidationRequiredWithMode(point, true)
}

func (ls *LedgerState) deferredHeaderValidationRequiredWithMode(
	point ocommon.Point,
	consume bool,
) (bool, ouroboros.ConnectionId, error) {
	var source ouroboros.ConnectionId
	var required bool
	if consume {
		source, required = ls.takeDeferredHeaderValidation(point)
	} else {
		ls.deferredHeaderValidationMu.Lock()
		entry, found := ls.deferredHeaderValidation[headerValidationPointKey(point)]
		source, required = entry.source(), found
		ls.deferredHeaderValidationMu.Unlock()
	}
	ls.deferredHeaderValidationMu.Lock()
	belowFloor := point.Slot < ls.deferredHeaderValidationFloor
	ls.deferredHeaderValidationMu.Unlock()
	// Below the floor the marker may have been evicted. Mithril-covered slots
	// were never verified at admission and have no nonce to verify against.
	required = required || (belowFloor && !ls.slotCoveredByMithril(point.Slot))
	if ls.db == nil {
		return required, source, nil
	}
	payload, persisted, err := ls.ledgerDB().GetDeferredHeaderMarkerValue(
		headerValidationPointKey(point),
	)
	if err != nil {
		return false, source, fmt.Errorf(
			"read deferred header validation marker: %w",
			err,
		)
	}
	if persisted {
		persistedSource, err := deferredHeaderMarkerBlobSource(payload)
		if err != nil {
			return false, source, fmt.Errorf(
				"decode deferred header validation marker: %w", err,
			)
		}
		if source.RemoteAddr == nil {
			source = persistedSource
		}
	}
	return required || persisted, source, nil
}

// deferredHeaderMarkerValue encodes a persisted deferred marker. The value is
// the bare marker for an unattributed block, and the marker followed by the
// supplying peer's remote address otherwise.
func deferredHeaderMarkerValue(source ouroboros.ConnectionId) string {
	if source.RemoteAddr == nil {
		return deferredHeaderValidationSyncStateValue
	}
	value := deferredHeaderValidationSyncStateValue +
		deferredHeaderMarkerSourceSeparator +
		source.RemoteAddr.String()
	if _, err := deferredHeaderMarkerSource(value); err != nil {
		return deferredHeaderValidationSyncStateValue
	}
	return value
}

func deferredHeaderMarkerBlobValue(source ouroboros.ConnectionId) []byte {
	value := deferredHeaderMarkerValue(source)
	if value == deferredHeaderValidationSyncStateValue {
		return []byte{1}
	}
	return []byte(value)
}

func deferredHeaderMarkerBlobSource(
	value []byte,
) (ouroboros.ConnectionId, error) {
	if bytes.Equal(value, []byte{1}) {
		return ouroboros.ConnectionId{}, nil
	}
	return deferredHeaderMarkerSource(string(value))
}

// deferredHeaderMarkerSource decodes the peer address stored by
// deferredHeaderMarkerValue. The exact bare value is the unattributed legacy
// encoding; every other value must be a valid attributed marker.
func deferredHeaderMarkerSource(value string) (ouroboros.ConnectionId, error) {
	if value == deferredHeaderValidationSyncStateValue {
		return ouroboros.ConnectionId{}, nil
	}
	prefix := deferredHeaderValidationSyncStateValue +
		deferredHeaderMarkerSourceSeparator
	addr, found := strings.CutPrefix(value, prefix)
	if !found || addr == "" {
		return ouroboros.ConnectionId{}, fmt.Errorf("invalid marker value %q", value)
	}
	addrPort, err := netip.ParseAddrPort(addr)
	if err != nil {
		return ouroboros.ConnectionId{}, fmt.Errorf(
			"parse marker peer address %q: %w",
			addr,
			err,
		)
	}
	return ouroboros.ConnectionId{
		RemoteAddr: net.TCPAddrFromAddrPort(addrPort),
	}, nil
}

// deferredHeaderVerificationFailure classifies a failed deferred header check.
// A transient verification context (a snapshot publication or a rewind in
// flight) says nothing about the header, so it is returned as is for the
// caller to retry. Any other failure is typed so the pipeline can rewind past
// this block instead of restarting onto it forever: the block is already
// persisted, so that failure is deterministic. The block is still rejected,
// see headerValidationError.
func deferredHeaderVerificationFailure(
	point ocommon.Point,
	source ouroboros.ConnectionId,
	err error,
) error {
	if IsHeaderVerificationContextTransient(err) {
		return err
	}
	return &headerValidationError{
		BlockPoint: point,
		Cause: fmt.Errorf(
			"deferred block header verification failed at slot %d: %w",
			point.Slot,
			err,
		),
		Source: source,
	}
}

func (ls *LedgerState) verifyDeferredBlockHeaderState(
	ctx context.Context,
	txn ledgerdb.Txn,
	point ocommon.Point,
	block gledger.Block,
) error {
	var required bool
	var source ouroboros.ConnectionId
	var err error
	if forkCandidateValidationFrom(ctx) {
		required, source, err = ls.deferredHeaderValidationRequiredWithMode(
			point, false,
		)
	} else {
		required, source, err = ls.deferredHeaderValidationRequired(point)
	}
	if err != nil {
		return err
	}
	// A check that only VerifyReplayHeaders forces has no marker to clear,
	// so it skips the per-block blob delete. Blocks below the eviction floor
	// are already required above and still take the clear.
	markerRequired := required
	if !required && ls.config.VerifyReplayHeaders &&
		!ls.slotCoveredByMithril(point.Slot) {
		required = true
	}
	if !required {
		return nil
	}
	// Admission deferred this header, so its VRF, KES and operational
	// certificate signatures were never checked; run the full path before
	// any block mutation. A nonce that is still unavailable fails closed.
	if err := ls.verifyBlockHeaderCryptoWithEpochAdvance(
		ctx, block, true, false,
	); err != nil {
		if errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return deferredHeaderVerificationFailure(point, source, err)
	}
	if !markerRequired {
		return nil
	}
	if err := ls.clearPersistentDeferredHeaderValidation(point, txn); err != nil {
		return err
	}
	return nil
}

func (ls *LedgerState) handleEventBlockfetch(evt event.Event) {
	blockfetchEventID := ls.metrics.beginBlockfetchEvent()
	defer ls.metrics.endBlockfetchEvent(blockfetchEventID)
	// Registered before the mutex is taken so defer's LIFO order runs it
	// after the unlock. RecoverAfterLocalRollback nests this mutex inside
	// chainsyncMutex, so publishing while holding it deadlocks the same
	// way. See pendingPublishes.
	var pending pendingPublishes
	defer pending.flush()
	// Header-queue mutations enqueue their chain.header events on the
	// chain-level sequencer; register the drain so they are published once
	// the mutex is released. Idempotent per chain, and a missed drain only
	// delays delivery -- the sequencer is FIFO, so order is never lost.
	pending.drainChain(ls.chain)
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	e, ok := evt.Data.(BlockfetchEvent)
	if !ok {
		ls.logUnexpectedChainsyncEventData("BlockfetchEvent", evt)
		return
	}
	// The hold discarded the batch these events belong to.
	if ls.NetworkIngestHeld() {
		return
	}
	if ls.handleForkCandidateBlockfetchEventLocked(e) {
		return
	}
	if e.BatchDone {
		if err := ls.handleEventBlockfetchBatchDone(e, &pending); err != nil {
			ls.config.Logger.Error(
				"failed to handle blockfetch batch done",
				"component", "ledger",
				"error", err,
			)
			pending.add(
				ls.config.EventBus,
				LedgerErrorEventType,
				event.NewEvent(
					LedgerErrorEventType,
					LedgerErrorEvent{
						Error:     err,
						Operation: "blockfetch_batch_done",
					},
				),
			)
		}
	} else if e.Block != nil {
		if err := ls.handleEventBlockfetchBlockDeferredWhileLocked(
			e,
			&pending,
		); err != nil {
			if ls.config.RejectBlockDecodeCacheFunc != nil && len(e.RawBlock) > 0 {
				ls.config.RejectBlockDecodeCacheFunc(e.Type, e.RawBlock)
			}
			if strings.Contains(
				err.Error(),
				"block header crypto verification failed",
			) && ls.config.EventBus != nil {
				ls.config.Logger.Warn(
					"recycling connection after header verification failure",
					"component", "ledger",
					"connection_id", e.ConnectionId.String(),
					"slot", e.Point.Slot,
					"hash", hex.EncodeToString(e.Point.Hash),
				)
				pending.add(
					ls.config.EventBus,
					ConnectionRecycleRequestedEventType,
					event.NewEvent(
						ConnectionRecycleRequestedEventType,
						ConnectionRecycleRequestedEvent{
							ConnectionId: e.ConnectionId,
							Reason:       "block_header_verification_failure",
						},
					),
				)
			}
			ls.config.Logger.Error(
				"failed to handle block",
				"component", "ledger",
				"error", err,
				"slot", e.Point.Slot,
				"hash", hex.EncodeToString(e.Point.Hash),
			)
			pending.add(
				ls.config.EventBus,
				LedgerErrorEventType,
				event.NewEvent(
					LedgerErrorEventType,
					LedgerErrorEvent{
						Error:     err,
						Operation: "blockfetch_block",
						Point:     e.Point,
					},
				),
			)
		}
	}
}

func (ls *LedgerState) logUnexpectedChainsyncEventData(
	expectedType string,
	evt event.Event,
) {
	ls.config.Logger.Warn(
		"received unexpected event data type",
		"component", "ledger",
		"expected", expectedType,
		"data_type", fmt.Sprintf("%T", evt.Data),
		"event_type", evt.Type,
		"event_timestamp", evt.Timestamp,
		"event", evt,
	)
}

func (ls *LedgerState) handleChainSwitchEvent(evt event.Event) {
	e, ok := evt.Data.(chainselection.ChainSwitchEvent)
	if !ok {
		return
	}
	// Registered before the mutex is taken so defer's LIFO order runs it
	// after the unlock. See pendingPublishes.
	var pending pendingPublishes
	defer pending.flush()
	// Header-queue mutations enqueue their chain.header events on the
	// chain-level sequencer; register the drain so they are published once
	// the mutex is released. Idempotent per chain, and a missed drain only
	// delays delivery -- the sequencer is FIFO, so order is never lost.
	pending.drainChain(ls.chain)
	var replayConnId ouroboros.ConnectionId
	effectiveConnId := e.NewConnectionId
	var effectiveObservedTip ochainsync.Tip
	var requestFreshCursor bool
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	// A switch would hand the header pipeline to the new peer. While held
	// there is no pipeline, and the release closes every peer. Checked under
	// chainsyncMutex, which the hold's discard takes after setting the flag.
	if ls.NetworkIngestHeld() {
		return
	}
	ls.chainsyncBlockfetchMutex.Lock()
	if ls.config.GetActiveConnectionFunc != nil {
		if !ls.isConnectionLive(effectiveConnId) {
			activeConnId := ls.config.GetActiveConnectionFunc()
			if activeConnId == nil || !ls.isConnectionLive(*activeConnId) {
				ls.chainsyncBlockfetchMutex.Unlock()
				ls.clearActiveUpstream()
				ls.config.Logger.Warn(
					"ignoring chain switch without a live connection",
					"component", "ledger",
					"connection_id", e.NewConnectionId.String(),
				)
				return
			}
			ls.config.Logger.Info(
				"chain switch target is not live, using live active best peer",
				"component", "ledger",
				"requested_connection_id", effectiveConnId.String(),
				"active_connection_id", activeConnId.String(),
			)
			ls.clearQueuedHeaders()
			effectiveConnId = *activeConnId
		}
	}
	replayConnId, err := ls.handoffPipelineOnSwitchLocked(
		effectiveConnId,
		&pending,
	)
	if err != nil {
		// The target connection may have closed between chain selection
		// and event processing. Retry with the current active best peer
		// before giving up.
		if ls.config.GetActiveConnectionFunc != nil {
			if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil &&
				!sameConnectionId(*activeConnId, effectiveConnId) {
				ls.config.Logger.Info(
					"chain switch target unavailable, retrying with active best peer",
					"component",
					"ledger",
					"failed_connection_id",
					effectiveConnId.String(),
					"active_connection_id",
					activeConnId.String(),
					"error",
					err,
				)
				if retryConnId, retryErr := ls.handoffPipelineOnSwitchLocked(*activeConnId, &pending); retryErr == nil {
					replayConnId = retryConnId
					effectiveConnId = *activeConnId
					err = nil
				}
			}
		}
		if err != nil {
			ls.config.Logger.Warn(
				"failed to hand off chainsync pipeline on chain switch, resetting pipeline",
				"component",
				"ledger",
				"connection_id",
				e.NewConnectionId.String(),
				"error",
				err,
			)
			// Clear orphaned headers and stale connection refs so the
			// pipeline can accept headers from reconnected peers instead
			// of stalling permanently.
			ls.clearQueuedHeaders()
			ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
		}
	}
	if err == nil {
		effectiveObservedTip, _ = ls.chainSwitchObservedTipForConnection(
			e,
			effectiveConnId,
		)
		requestFreshCursor = ls.chainSwitchNeedsFreshCursorLocked(
			e,
			effectiveConnId,
		)
	}
	ls.chainsyncBlockfetchMutex.Unlock()
	if err != nil {
		return
	}
	if ls.config.GetActiveConnectionFunc != nil {
		if !ls.isConnectionLive(effectiveConnId) {
			ls.clearActiveUpstream()
			return
		}
	}
	ls.publishActiveUpstream(effectiveConnId)
	if requestFreshCursor {
		ls.config.Logger.Info(
			"chain switch selected peer is ahead without queued headers, requesting fresh chainsync cursor",
			"component",
			"ledger",
			"connection_id",
			effectiveConnId.String(),
			"switch_connection_id",
			e.NewConnectionId.String(),
			"local_tip_slot",
			ls.PrimaryChainTip().Point.Slot,
			"peer_tip_slot",
			effectiveObservedTip.Point.Slot,
		)
		// A request coalesced into a recent one closes nothing, so it
		// must not arm the per-peer record or count toward the stall.
		if ls.requestChainsyncResync(
			effectiveConnId,
			event.ChainsyncResyncReasonChainSwitchCursorAhead,
			&pending,
		) {
			ls.markFreshCursorRequestedLocked(effectiveConnId)
		}
		return
	}
	if connIdKey(replayConnId) != "" {
		ls.replayBufferedHeadersAsync(replayConnId)
	}
}

// HandleConnectionClosed releases the ledger's state for a closed peer
// connection: its blockfetch requests, fork candidate, header history and
// chainsync session. Everything it touches is keyed by ConnectionId, so the
// caller must ensure no other connection with that ConnectionId has started
// feeding the ledger; the node calls it from the connection manager's
// teardown callback, which provides that. It takes chainsyncMutex.
func (ls *LedgerState) HandleConnectionClosed(e ConnectionClosedEvent) {
	ls.handleConnectionClosedEvent(
		event.NewEvent(ConnectionClosedEventType, e),
	)
}

func (ls *LedgerState) handleConnectionClosedEvent(evt event.Event) {
	e, ok := evt.Data.(ConnectionClosedEvent)
	if !ok {
		return
	}
	ls.clearChainsyncResyncCoalesce(e.ConnectionId)
	// This handler discards the header queue when the dead connection owned
	// the header pipeline, which queues a chain.header invalidation on the
	// chain-level sequencer. Register the drain before the mutexes are taken
	// so defer's LIFO order publishes it after they are released. Without
	// it the invalidation waits for an unrelated handler to drain, and a
	// peer stalling is exactly the case where no further event is
	// guaranteed -- the announcement would stay armed past the vote window.
	// See pendingPublishes and chain.Chain.PublishPendingChainUpdates.
	var pending pendingPublishes
	defer pending.flush()
	pending.drainChain(ls.chain)
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	// A close is the terminal ordering barrier for every request on this
	// connection, including one whose BatchDone was never delivered.
	ls.releaseAllBlockfetchRequestsLocked(e.ConnectionId)
	if ls.forkCandidate != nil &&
		sameConnectionId(ls.forkCandidate.connection, e.ConnectionId) {
		ls.discardForkCandidateLocked()
	}
	ls.discardForkCandidateWorkersLocked(&e.ConnectionId)
	if sameConnectionId(ls.selectedBlockfetchConnId, e.ConnectionId) {
		ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
	}
	delete(ls.failedBlockfetchConnIds, connIdKey(e.ConnectionId))
	if sameConnectionId(ls.shadowBlockfetchConnId, e.ConnectionId) {
		ls.shadowBlockfetchConnId = ouroboros.ConnectionId{}
		ls.shadowBlockfetchRequestDone = nil
	}
	for _, bufferedEvent := range ls.takeBufferedPeerHeaders(e.ConnectionId) {
		queuePeerTipAdmission(&pending, bufferedEvent, false)
	}
	ls.removePeerHeaderHistory(connIdKey(e.ConnectionId))
	ls.resetHeaderMismatches(connIdKey(e.ConnectionId))
	ls.forgetChainsyncSession(connIdKey(e.ConnectionId))
	// Cancel in-flight blockfetch if the dead connection owns it.
	// Without this, chainsyncBlockfetchReadyChan stays non-nil and
	// new headers from reconnected peers are queued behind a batch
	// that will never complete, causing a permanent pipeline stall.
	if sameConnectionId(ls.activeBlockfetchConnId, e.ConnectionId) &&
		ls.chainsyncBlockfetchReadyChan != nil {
		ls.config.Logger.Info(
			"canceling blockfetch on closed connection",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
		)
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	}
	if sameConnectionId(ls.headerPipelineConnId, e.ConnectionId) {
		ls.clearQueuedHeaders()
	}
	if ls.config.GetActiveConnectionFunc != nil {
		activeConnId := ls.config.GetActiveConnectionFunc()
		if activeConnId == nil ||
			sameConnectionId(*activeConnId, e.ConnectionId) {
			ls.clearActiveUpstream()
		}
	}
	// Keep the admitted-header frontier as a monotonic high-water mark across
	// disconnects. Consumers hide it while no active connection exists, but a
	// reconnect must not replace it with an older peer's first admitted header
	// and weaken the forging sync gate.
}

func (ls *LedgerState) handleEventChainsyncAwaitReply(evt event.Event) {
	// See pendingPublishes: nothing may be published while
	// ls.chainsyncMutex is held.
	var pending pendingPublishes
	defer pending.flush()
	e, ok := evt.Data.(ChainsyncAwaitReplyEvent)
	if !ok {
		ls.logUnexpectedChainsyncEventData(
			"ChainsyncAwaitReplyEvent",
			evt,
		)
		return
	}
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	if !ls.isConnectionLive(e.ConnectionId) {
		ls.config.Logger.Debug(
			"ignoring await-reply event from closed connection",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
		)
		return
	}
	if ls.chain == nil || ls.chain.HeaderCount() == 0 {
		return
	}
	if ls.config.GetActiveConnectionFunc == nil {
		return
	}
	activeConnId := ls.config.GetActiveConnectionFunc()
	if activeConnId == nil ||
		!sameConnectionId(*activeConnId, e.ConnectionId) {
		return
	}
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	if ls.chainsyncBlockfetchReadyChan != nil ||
		ls.blockfetchContinuationPending ||
		ls.chain.HeaderCount() == 0 {
		return
	}
	ls.setSelectedBlockfetchConnId(e.ConnectionId)
	ls.config.Logger.Debug(
		"selected chainsync peer entered await reply, flushing queued headers to blockfetch",
		"component",
		"ledger",
		"connection_id",
		e.ConnectionId.String(),
		"header_count",
		ls.chain.HeaderCount(),
	)
	if err := ls.startQueuedBlockfetchLocked(e.ConnectionId, &pending); err != nil {
		ls.config.Logger.Error(
			"failed to start blockfetch after await reply",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"error", err,
		)
		pending.add(
			ls.config.EventBus,
			LedgerErrorEventType,
			event.NewEvent(
				LedgerErrorEventType,
				LedgerErrorEvent{
					Error:     err,
					Operation: "await_reply_blockfetch",
				},
			),
		)
	}
}

// detectConnectionSwitch checks for an active connection change and logs a
// summary of dropped rollback events when a switch is detected. It returns the
// current active connection ID and whether connection filtering is configured.
// When configured is false, callers should skip all connection-based filtering.
func (ls *LedgerState) detectConnectionSwitch(
	pending *pendingPublishes,
) (
	activeConnId *ouroboros.ConnectionId,
	configured bool,
) {
	if ls.config.GetActiveConnectionFunc == nil {
		return nil, false
	}
	activeConnId = ls.config.GetActiveConnectionFunc()
	if activeConnId != nil &&
		(ls.lastActiveConnId == nil ||
			!sameConnectionId(*ls.lastActiveConnId, *activeConnId)) {
		if ls.lastActiveConnId != nil {
			ls.config.Logger.Info(
				"active connection changed",
				"component", "ledger",
				"previous_connection_id", ls.lastActiveConnId.String(),
				"new_connection_id", activeConnId.String(),
				"dropped_rollbacks", ls.dropRollbackCount,
			)
			ls.dropRollbackCount = 0
			// Mismatch counts are per connection, so a switch of the active
			// peer leaves every connection's count alone.
			ls.chainsyncBlockfetchMutex.Lock()
			replayConnId, err := ls.handoffPipelineOnSwitchLocked(
				*activeConnId,
				pending,
			)
			if err != nil {
				ls.config.Logger.Warn(
					"failed to hand off chainsync pipeline after active connection change, resetting pipeline",
					"component",
					"ledger",
					"connection_id",
					activeConnId.String(),
					"error",
					err,
				)
				ls.clearQueuedHeaders()
				ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
			}
			ls.chainsyncBlockfetchMutex.Unlock()
			if err == nil && connIdKey(replayConnId) != "" {
				ls.replayBufferedHeadersAsync(replayConnId)
			}
			// Clear per-connection state (e.g., header dedup cache)
			// so the new connection can re-deliver blocks from the
			// intersection without them being filtered as duplicates.
			if ls.config.ConnectionSwitchFunc != nil {
				ls.config.ConnectionSwitchFunc()
			}
		}
		ls.lastActiveConnId = activeConnId
		// Preserve rollbackHistory across connection switches so the
		// loop detector can still catch repeated rollbacks from the
		// same peer/session. The detector keys on exact rollback
		// point + connection, so peer switches do not poison healthy
		// fork convergence.
	}
	// Re-read the authoritative selection after handoff. A close or switch can
	// occur while the handoff is running; never reactivate the retained frontier
	// for the connection that was live only at the start of this function.
	if ls.config.GetActiveConnectionFunc != nil {
		activeConnId = ls.config.GetActiveConnectionFunc()
		if activeConnId != nil && !ls.isConnectionLive(*activeConnId) {
			activeConnId = nil
		}
	}
	if activeConnId != nil {
		// A new selection starts with an unknown target. Only admitted header
		// work may publish a peer-advertised target.
		ls.publishActiveUpstream(*activeConnId)
	} else {
		ls.clearActiveUpstream()
	}
	return activeConnId, true
}

// allowedQueuedHeaders bounds how many headers may accumulate before
// blockfetch: a few batches' worth, never beyond the chain's header queue
// capacity.
func (ls *LedgerState) allowedQueuedHeaders() int {
	return min(
		BlockfetchBatchSize*4,
		ls.chain.MaxQueuedHeaders(),
	)
}

// ValidateChainsyncHeaderCapacity checks that admitted ChainSync work fits
// between the working header target and the chain's minimum queue capacity.
func ValidateChainsyncHeaderCapacity(admittedHeadroom int) error {
	workingHeaders := min(
		BlockfetchBatchSize*4,
		chain.DefaultMaxQueuedHeaders,
	)
	maxHeadroom := chain.DefaultMaxQueuedHeaders - workingHeaders
	if admittedHeadroom < 0 || admittedHeadroom > maxHeadroom {
		return fmt.Errorf(
			"chainsync admitted headroom %d must be between 0 and %d",
			admittedHeadroom,
			maxHeadroom,
		)
	}
	return nil
}

// AwaitChainsyncHeaderCapacity pauses ChainSync before header admission when
// a running BlockFetch leaves too little room for admitted EventBus work. The
// initial fill may reach the working header target so BlockFetch can start.
// Once a fetch is active or pending, the wait resumes after it drains one
// batch, retaining several ready batches without reaching the hard queue cap.
func (ls *LedgerState) AwaitChainsyncHeaderCapacity(
	ctx context.Context,
	admittedHeadroom int,
) error {
	if ls == nil || ls.chain == nil {
		return nil
	}
	if err := ValidateChainsyncHeaderCapacity(admittedHeadroom); err != nil {
		return err
	}
	capacity := ls.allowedQueuedHeaders()
	for {
		ls.chainsyncBlockfetchMutex.Lock()
		started := ls.activeBlockfetchRequestDone != nil || ls.blockfetchContinuationPending
		if ls.chainsyncCapacityChanged == nil {
			ls.chainsyncCapacityChanged = make(chan struct{})
		}
		changed := ls.chainsyncCapacityChanged
		ls.chainsyncBlockfetchMutex.Unlock()
		if !started {
			return nil
		}
		pauseAt := capacity - admittedHeadroom
		if ls.chain.HeaderCount() < pauseAt {
			return nil
		}
		resumeAt := max(pauseAt-BlockfetchBatchSize, 0)
		if err := ls.chain.WaitForHeaderCountBelowOrSignal(ctx, resumeAt+1, changed); err != nil {
			return err
		}
	}
}

// farFromTipHeaderGate returns how many headers must be queued before a
// blockfetch starts while the header is far from the peer tip. With the low
// watermark enabled it is one blockfetch range, so the first range after a
// forecast-horizon release is requested while the ledger is still applying
// the previous backlog. Only this threshold moves; the header queue capacity
// is chain.MaxQueuedHeaders either way.
func (ls *LedgerState) farFromTipHeaderGate(allowedHeaderCount int) int {
	if ls.config.BlockfetchLowWatermarkEnabled {
		return min(BlockfetchBatchSize, allowedHeaderCount)
	}
	return allowedHeaderCount
}

// blockfetchMinBatchHeaders returns how many headers must be queued before a
// blockfetch starts while the local header tip is at least
// blockfetchMinBatchGapSlots behind peerTip. It returns 0 near the peer tip,
// where blockfetch starts without waiting. The header handler and the
// chain-switch handoff share it so they agree on what "far behind" means.
func blockfetchMinBatchHeaders(
	peerTip ochainsync.Tip,
	localHeaderTip ochainsync.Tip,
	allowedHeaderCount int,
) int {
	localSlot := localHeaderTip.Point.Slot
	if peerTip.Point.Slot <= localSlot ||
		peerTip.Point.Slot-localSlot < blockfetchMinBatchGapSlots {
		return 0
	}
	blockGap := uint64(0)
	if peerTip.BlockNumber > localHeaderTip.BlockNumber {
		blockGap = peerTip.BlockNumber - localHeaderTip.BlockNumber
	}
	return desiredBlockfetchBatchHeaders(
		peerTip.Point.Slot-localSlot,
		blockGap,
		allowedHeaderCount,
	)
}

// switchMinBatchHeadersLocked returns the minimum header batch that applies to
// a switch onto connId, or 0 when the peer's sync target is unknown or the
// local header tip is near it.
func (ls *LedgerState) switchMinBatchHeadersLocked(
	connId ouroboros.ConnectionId,
) int {
	if ls.chain == nil || ls.config.GetPeerSyncTargetFunc == nil {
		return 0
	}
	peerTip, ok := ls.config.GetPeerSyncTargetFunc(connId)
	if !ok {
		return 0
	}
	return blockfetchMinBatchHeaders(
		peerTip,
		ls.chain.HeaderTip(),
		ls.allowedQueuedHeaders(),
	)
}

func (ls *LedgerState) handoffPipelineOnSwitchLocked(
	newConnId ouroboros.ConnectionId,
	pending *pendingPublishes,
) (ouroboros.ConnectionId, error) {
	ls.setSelectedBlockfetchConnId(newConnId)
	headerCount := 0
	if ls.chain != nil {
		headerCount = ls.chain.HeaderCount()
	}

	if connIdKey(newConnId) == "" {
		return ouroboros.ConnectionId{}, nil
	}

	ls.bufferedHeaderMutex.Lock()
	hasBufferedHeadersForNewConn := len(
		ls.bufferedHeaderEvents[connIdKey(newConnId)],
	) > 0
	ls.bufferedHeaderMutex.Unlock()

	// When a blockfetch batch is already in progress on a different connection,
	// let it complete rather than canceling it. The fetched blocks are canonical
	// regardless of which peer serves them. Canceling here when peers alternate
	// rapidly (equal-tip switching) prevents blockfetch from ever completing.
	// The selectedBlockfetchConnId update above ensures the NEXT batch uses the
	// new connection after the current one finishes.

	if connIdKey(ls.headerPipelineConnId) != "" &&
		!sameConnectionId(ls.headerPipelineConnId, newConnId) {
		if ls.chainsyncBlockfetchReadyChan == nil &&
			headerCount > 0 &&
			hasBufferedHeadersForNewConn {
			ls.config.Logger.Debug(
				"dropping stale queued header fragment on chain switch",
				"component", "ledger",
				"previous_owner_connection_id",
				ls.headerPipelineConnId.String(),
				"new_connection_id", newConnId.String(),
				"queued_headers", headerCount,
			)
			ls.clearQueuedHeaders()
			return newConnId, nil
		}
		ls.config.Logger.Debug(
			"releasing stale header pipeline owner on chain switch",
			"component", "ledger",
			"previous_owner_connection_id",
			ls.headerPipelineConnId.String(),
			"new_connection_id", newConnId.String(),
			"queued_headers", headerCount,
		)
		ls.headerPipelineConnId = ouroboros.ConnectionId{}
		// Purge the header dedup cache for slots beyond the current
		// block tip. The new connection may have already delivered
		// headers that were deduplicated against the old owner's
		// headers at the ouroboros layer. Without purging, those
		// headers can never be re-delivered, leaving a gap that
		// stalls the pipeline until genuinely new blocks arrive.
		if ls.config.ClearSeenHeadersFromFunc != nil {
			ls.config.ClearSeenHeadersFromFunc(ls.Tip().Point.Slot)
		}
	}

	if ls.chainsyncBlockfetchReadyChan == nil &&
		!ls.blockfetchContinuationPending &&
		headerCount > 0 {
		// While far behind the new peer's tip, keep accumulating toward the
		// minimum batch rather than requesting a tiny range. The selected
		// peer's next header re-evaluates the same predicate in the header
		// handler. An unknown peer target keeps the immediate start.
		if minBatchHeaders := ls.switchMinBatchHeadersLocked(newConnId); headerCount < minBatchHeaders {
			ls.config.Logger.Debug(
				"accumulating minimum header batch after chain switch",
				"component", "ledger",
				"connection_id", newConnId.String(),
				"header_count", headerCount,
				"minimum_header_count", minBatchHeaders,
			)
			ls.armQueuedBlockfetchFlush()
			// No batch is in flight to own the queue, so the selected peer
			// must; otherwise any peer's non-fitting header is processed
			// and clears it instead of being buffered.
			ls.headerPipelineConnId = newConnId
			if hasBufferedHeadersForNewConn {
				return newConnId, nil
			}
			return ouroboros.ConnectionId{}, nil
		}
		ls.config.Logger.Debug(
			"restarting queued blockfetch on selected connection",
			"component", "ledger",
			"connection_id", newConnId.String(),
			"header_count", headerCount,
		)
		if err := ls.startQueuedBlockfetchLocked(newConnId, pending); err != nil {
			return ouroboros.ConnectionId{}, fmt.Errorf(
				"restart queued blockfetch on switch: %w",
				err,
			)
		}
		return ouroboros.ConnectionId{}, nil
	}

	if ls.chainsyncBlockfetchReadyChan == nil &&
		hasBufferedHeadersForNewConn {
		return newConnId, nil
	}

	return ouroboros.ConnectionId{}, nil
}

func (ls *LedgerState) chainSwitchNeedsFreshCursorLocked(
	e chainselection.ChainSwitchEvent,
	connId ouroboros.ConnectionId,
) bool {
	if connIdKey(e.PreviousConnectionId) == "" ||
		connIdKey(connId) == "" {
		return false
	}
	if ls.chainsyncBlockfetchReadyChan != nil {
		return false
	}
	if ls.chain != nil && ls.chain.HeaderCount() > 0 {
		return false
	}
	ls.bufferedHeaderMutex.Lock()
	hasBuffered := len(ls.bufferedHeaderEvents[connIdKey(connId)]) > 0
	ls.bufferedHeaderMutex.Unlock()
	if hasBuffered {
		return false
	}
	newObservedTip, ok := ls.chainSwitchObservedTipForConnection(e, connId)
	if !ok {
		return false
	}
	localTip := ls.PrimaryChainTip()
	if !tipAhead(newObservedTip, localTip) {
		return false
	}
	if ls.chainSwitchPeerStillStreamingLocked(e, connId, newObservedTip) {
		ls.config.Logger.Debug(
			"chain switch selected peer is still streaming headers, leaving cursor recovery to the header path",
			"component",
			"ledger",
			"connection_id",
			connId.String(),
			"local_tip_slot",
			localTip.Point.Slot,
			"peer_observed_tip_slot",
			newObservedTip.Point.Slot,
		)
		return false
	}
	if ls.freshCursorAwaitingHeadersLocked(connId) {
		ls.logFreshCursorNotRepeatedLocked(connId, localTip, newObservedTip)
		return false
	}
	return true
}

// tipAhead reports whether a is past b: a higher block number, or the same
// block number at a later slot.
func tipAhead(a, b ochainsync.Tip) bool {
	return a.BlockNumber > b.BlockNumber ||
		(a.BlockNumber == b.BlockNumber && a.Point.Slot > b.Point.Slot)
}

// chainSwitchPeerStillStreamingLocked reports whether connId's peer has at
// least headerMismatchResyncThreshold blocks left to deliver before its
// target tip. Such a peer keeps sending headers, so a cursor that has moved
// past the local tip shows up in the header handler as consecutive
// mismatches, which request a resync from received headers. Closing it
// speculatively instead is what, far behind the network, closes every
// reconnected peer before it delivers anything. A peer at its tip may send
// nothing for many slots, so only there is the speculative close needed.
//
// For the selected peer the target is the untrusted advertised tip the
// switch event carries. It is used only to withhold a close: overstating it
// routes the peer through the evidence-based path and cannot force one. A
// fallback connection has no advertised tip here, so its target is the chain
// selector's sync target, which is the advertised tip or, when that is
// implausibly far ahead, the delivered frontier. It never exceeds the
// advertised tip, so the fallback withholds a close less often and keeps the
// speculative close, which freshCursorPeers still limits to one per peer.
func (ls *LedgerState) chainSwitchPeerStillStreamingLocked(
	e chainselection.ChainSwitchEvent,
	connId ouroboros.ConnectionId,
	observedTip ochainsync.Tip,
) bool {
	var targetTip ochainsync.Tip
	switch {
	case sameConnectionId(connId, e.NewConnectionId):
		targetTip = e.NewTip
	case ls.config.GetPeerSyncTargetFunc != nil:
		var ok bool
		targetTip, ok = ls.config.GetPeerSyncTargetFunc(connId)
		if !ok {
			return false
		}
	default:
		return false
	}
	return targetTip.BlockNumber > observedTip.BlockNumber &&
		targetTip.BlockNumber-observedTip.BlockNumber >=
			headerMismatchResyncThreshold
}

const (
	// freshCursorPeerRetention bounds how long a peer stays in
	// freshCursorPeers without delivering a header, so a peer that never
	// reconnects does not stay there for the life of the process.
	freshCursorPeerRetention = 30 * time.Minute
	// freshCursorStallWarnRequests is how many chain-switch fresh-cursor
	// requests may pass without the local tip advancing before the ledger
	// warns. Each request closes a connection, so a run of them with no
	// progress is a stall that no other component reports.
	freshCursorStallWarnRequests = 3
)

// freshCursorRequest records a chain-switch fresh-cursor request for a peer.
type freshCursorRequest struct {
	at time.Time
	// repeatLogged is set once a later switch to the same peer has been
	// logged as not repeating the request, so it is reported once per
	// request rather than on every switch.
	repeatLogged bool
}

// freshCursorAwaitingHeadersLocked reports whether a chain switch already
// closed connId's peer for a fresh cursor and no header from that peer has
// reached the ledger since. Requesting another would only close the
// reconnected cursor before it can deliver anything, which while far behind
// cycles through every peer without fetching a block.
func (ls *LedgerState) freshCursorAwaitingHeadersLocked(
	connId ouroboros.ConnectionId,
) bool {
	req, ok := ls.freshCursorPeers[netAddrString(connId.RemoteAddr)]
	return ok && req != nil && time.Since(req.at) < freshCursorPeerRetention
}

func (ls *LedgerState) logFreshCursorNotRepeatedLocked(
	connId ouroboros.ConnectionId,
	localTip ochainsync.Tip,
	observedTip ochainsync.Tip,
) {
	req := ls.freshCursorPeers[netAddrString(connId.RemoteAddr)]
	if req == nil || req.repeatLogged {
		return
	}
	req.repeatLogged = true
	ls.config.Logger.Info(
		"chain switch selected peer has delivered no header since its fresh chainsync cursor, not requesting another",
		"component",
		"ledger",
		"connection_id",
		connId.String(),
		"local_tip_slot",
		localTip.Point.Slot,
		"peer_observed_tip_slot",
		observedTip.Point.Slot,
	)
}

func (ls *LedgerState) markFreshCursorRequestedLocked(
	connId ouroboros.ConnectionId,
) {
	ls.noteFreshCursorProgressLocked()
	key := netAddrString(connId.RemoteAddr)
	if key == "" {
		return
	}
	now := time.Now()
	for k, req := range ls.freshCursorPeers {
		if now.Sub(req.at) >= freshCursorPeerRetention {
			delete(ls.freshCursorPeers, k)
		}
	}
	if ls.freshCursorPeers == nil {
		ls.freshCursorPeers = make(map[string]*freshCursorRequest)
	}
	ls.freshCursorPeers[key] = &freshCursorRequest{at: now}
}

// noteFreshCursorProgressLocked counts fresh-cursor requests made since the
// local tip last moved past the highest tip it had reached, and warns when
// they reach freshCursorStallWarnRequests. Neither a rollback nor a return to
// a tip already reached is progress, so comparing against the previous
// request's tip instead would let a node that rolls back and re-applies the
// same blocks reset the count indefinitely.
func (ls *LedgerState) noteFreshCursorProgressLocked() {
	localTip := ls.PrimaryChainTip()
	if tipAhead(localTip, ls.freshCursorStallTip) {
		ls.freshCursorStallTip = localTip
		ls.freshCursorStallRequests = 0
	}
	ls.freshCursorStallRequests++
	if ls.freshCursorStallRequests == freshCursorStallWarnRequests {
		ls.config.Logger.Warn(
			"chain switch fresh chainsync cursor requests are not advancing the local tip",
			"component",
			"ledger",
			"requests",
			ls.freshCursorStallRequests,
			"local_tip_slot",
			localTip.Point.Slot,
			"local_tip_block",
			localTip.BlockNumber,
		)
	}
}

func (ls *LedgerState) clearFreshCursorRequestedLocked(
	connId ouroboros.ConnectionId,
) {
	delete(ls.freshCursorPeers, netAddrString(connId.RemoteAddr))
}

func (ls *LedgerState) chainSwitchObservedTipForConnection(
	e chainselection.ChainSwitchEvent,
	connId ouroboros.ConnectionId,
) (ochainsync.Tip, bool) {
	if sameConnectionId(connId, e.NewConnectionId) {
		return chainSwitchNewObservedTip(e), true
	}
	if ls.config.GetPeerObservedTipFunc == nil {
		return ochainsync.Tip{}, false
	}
	return ls.config.GetPeerObservedTipFunc(connId)
}

// chainSwitchNewObservedTip returns the peer frontier that chain selection
// actually compared.
//
// The fallback is keyed on NewObservedTipSet, not on the frontier being
// zero-valued. A zero frontier is a real observation meaning the peer delivered
// nothing, which is exactly the advertising-only peer this path must not trust:
// inferring "absent" from it handed such a peer's advertised outlier to ledger
// cursor recovery. Only a producer that never populated the field -- an older
// event, or a direct unit-test or integration constructor -- falls back to the
// advertised tip.
func chainSwitchNewObservedTip(
	e chainselection.ChainSwitchEvent,
) ochainsync.Tip {
	if e.NewObservedTipSet {
		return e.NewObservedTip
	}
	return e.NewTip
}

func (ls *LedgerState) bufferHeaderEvent(
	e ChainsyncEvent,
	pending *pendingPublishes,
) {
	// Reached from the chainsync dispatch goroutine, which holds only
	// chainsyncMutex: claimHeaderPipelineOwnership released
	// chainsyncBlockfetchMutex on return, so this write is otherwise
	// unprotected against nextBufferedHeaderConnId's iteration.
	ls.bufferedHeaderMutex.Lock()
	if ls.bufferedHeaderEvents == nil {
		ls.bufferedHeaderEvents = make(
			map[string][]ChainsyncEvent,
		)
	}
	key := connIdKey(e.ConnectionId)
	events := ls.bufferedHeaderEvents[key]
	if len(events) > 0 {
		last := events[len(events)-1]
		if last.Point.Slot == e.Point.Slot &&
			bytes.Equal(last.Point.Hash, e.Point.Hash) {
			ls.bufferedHeaderMutex.Unlock()
			queuePeerTipAdmission(pending, e, false)
			return
		}
	}
	if len(events) >= maxBufferedHeadersPerConn {
		rejected := append(events, e)
		delete(ls.bufferedHeaderEvents, key)
		ls.rejectBufferedHeaderEvents(rejected, pending)
		ls.bufferedHeaderMutex.Unlock()
		ls.requestChainsyncResync(
			e.ConnectionId,
			event.ChainsyncResyncReasonBufferedHeaderLimitExceeded,
			pending,
		)
		return
	} else {
		events = append(events, e)
	}
	ls.bufferedHeaderEvents[key] = events
	ls.bufferedHeaderMutex.Unlock()
}

// clearQueuedHeaders discards the header queue. Chain.ClearHeaders enqueues a
// chain.header invalidation on the chain-level sequencer for the announcements
// those headers carried, so every caller must ensure that sequencer is drained
// once its own lock is released -- in practice by registering
// pending.drainChain(ls.chain) in the handler that owns the call.
//
// The registration deliberately lives in the handlers rather than here. This
// function has no access to the caller's pendingPublishes, and drainChain's
// nil-receiver behaviour is to publish immediately; at all but two of its call
// sites that would happen while chainsyncMutex or chainsyncBlockfetchMutex is
// held, which is precisely the drain deadlock pendingPublishes exists to
// prevent. Threading a required non-nil queue through all of them and their
// callers would touch the most deadlock-sensitive code in the ledger for no
// behavioural gain at the sites that already register it.
func (ls *LedgerState) clearQueuedHeaders() {
	ls.stopQueuedBlockfetchFlush()
	ls.chain.ClearHeaders()
	// The blockfetch range-failure record is deliberately NOT cleared here.
	// Fork resolution, connection switches and header mismatches clear the
	// queue constantly, and the peer then re-offers the same unfetchable
	// header; forgetting the record on every clear is what stopped the
	// bound from ever being reached.
	ls.headerPipelineConnId = ouroboros.ConnectionId{}
	// Purge the header dedup cache for slots beyond the current
	// block tip. Queued headers that were recorded in the dedup
	// cache but just discarded would otherwise block re-delivery
	// on subsequent connections, causing a permanent pipeline stall.
	if ls.config.ClearSeenHeadersFromFunc != nil {
		ls.config.ClearSeenHeadersFromFunc(ls.Tip().Point.Slot)
	}
}

func (ls *LedgerState) recordPeerHeaderHistory(e ChainsyncEvent) {
	if e.BlockHeader == nil || len(e.Point.Hash) == 0 {
		return
	}
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	if ls.peerHeaderHistory == nil {
		ls.peerHeaderHistory = make(map[string]*peerHeaderChain)
	}
	key := connIdKey(e.ConnectionId)
	history := ls.peerHeaderHistory[key]
	if history == nil {
		history = &peerHeaderChain{
			order: make([]string, 0, maxPeerHeaderHistoryPerConn),
			byHash: make(map[string]peerHeaderRecord,
				maxPeerHeaderHistoryPerConn),
		}
		ls.peerHeaderHistory[key] = history
	}
	hashKey := hex.EncodeToString(e.Point.Hash)
	if existing, ok := history.byHash[hashKey]; ok {
		if e.HeaderCryptoVerificationGeneration != 0 {
			existing.event.HeaderCryptoVerificationGeneration = e.HeaderCryptoVerificationGeneration
			history.byHash[hashKey] = existing
		}
		return
	}
	headerCbor := append([]byte(nil), e.BlockHeader.Cbor()...)
	prevHash := append([]byte(nil), e.BlockHeader.PrevHash().Bytes()...)
	decodeType := e.Type
	// Musashi carries the Dijkstra header extension under the Conway wire
	// block type. Preserve the decoder selected by the protocol callback when
	// the compact record is rehydrated after a fork.
	if e.BlockHeader.Era().Id == gledger.EraIdDijkstra {
		decodeType = gledger.BlockTypeDijkstra
	}
	recordBytes := peerHeaderHistoryRecordOverhead +
		len(headerCbor) + len(prevHash) + len(e.Point.Hash)
	if recordBytes > maxPeerHeaderHistoryBytesPerConn {
		return
	}
	for len(history.order) > 0 &&
		(history.retainedBytes+recordBytes > ls.peerHeaderHistoryByteBudget(history) ||
			(len(history.order) >= ls.peerHeaderHistoryLimit() &&
				!ls.oldestPeerHeaderUnapplied(history))) {
		if !ls.evictOldestPeerHeaderRecord(key) {
			return
		}
	}
	if !ls.makePeerHeaderHistoryRoom(recordBytes, key) {
		if len(history.order) == 0 {
			delete(ls.peerHeaderHistory, key)
		}
		return
	}
	metadata := ChainsyncEvent{
		ConnectionId: e.ConnectionId,
		Point: ocommon.Point{
			Slot: e.Point.Slot,
			Hash: append([]byte(nil), e.Point.Hash...),
		},
		HeaderCryptoVerificationGeneration: e.HeaderCryptoVerificationGeneration,
		BlockNumber:                        e.BlockNumber,
		Type:                               e.Type,
	}
	if len(headerCbor) == 0 {
		// Synthetic headers used by some in-package callers do not expose CBOR.
		// Keep their decoded value, but charge the same conservative record
		// overhead so this compatibility path cannot bypass the bound.
		metadata.BlockHeader = e.BlockHeader
	}
	ls.peerHeaderHistorySequence++
	record := peerHeaderRecord{
		event:      metadata,
		headerCbor: headerCbor,
		prevHash:   prevHash,
		decodeType: decodeType,
		bytes:      recordBytes,
		sequence:   ls.peerHeaderHistorySequence,
	}
	history.order = append(history.order, hashKey)
	history.byHash[hashKey] = record
	history.retainedBytes += recordBytes
	ls.peerHeaderHistoryBytes += recordBytes
}

// oldestPeerHeaderUnapplied reports whether the connection's oldest retained
// header is still ahead of the local chain tip and the history is within the
// header queue's own capacity. A header queue can be deeper than the count
// limit; if the oldest of those headers were evicted, clearing the queue would
// leave in-flight headers whose ancestry walk can no longer reach the local
// tip, and the honest connection would be resynced. The byte budgets still
// bound the total retained, and MaxQueuedHeaders bounds the count: fork
// recovery re-queues the whole path from the local tip, so while a peer
// extends one chain, a header older than its newest MaxQueuedHeaders records
// lies only on paths the queue cannot hold. That includes the header a full
// queue rejects after it was recorded here.
func (ls *LedgerState) oldestPeerHeaderUnapplied(
	history *peerHeaderChain,
) bool {
	return ls.chain != nil &&
		len(history.order) < ls.chain.MaxQueuedHeaders() &&
		ls.oldestPeerHeaderAheadOfTip(history)
}

// oldestPeerHeaderAheadOfTip reports whether the oldest retained header is
// still ahead of the local chain tip.
func (ls *LedgerState) oldestPeerHeaderAheadOfTip(
	history *peerHeaderChain,
) bool {
	if ls.chain == nil || len(history.order) == 0 {
		return false
	}
	oldest, ok := history.byHash[history.order[0]]
	return ok && oldest.event.Point.Slot > ls.chain.Tip().Point.Slot
}

// peerHeaderHistoryByteBudget returns the byte budget for one connection's
// history: the larger unapplied budget only while the history still holds
// headers ahead of the local tip.
func (ls *LedgerState) peerHeaderHistoryByteBudget(
	history *peerHeaderChain,
) int {
	if ls.oldestPeerHeaderAheadOfTip(history) {
		return maxPeerHeaderHistoryUnappliedBytesPerConn
	}
	return maxPeerHeaderHistoryBytesPerConn
}

// evictOldestPeerHeaderRecord drops historyKey's oldest record. The caller
// holds peerHeaderHistoryMu.
func (ls *LedgerState) evictOldestPeerHeaderRecord(historyKey string) bool {
	history := ls.peerHeaderHistory[historyKey]
	if history == nil || len(history.order) == 0 {
		return false
	}
	key := history.order[0]
	history.order = history.order[1:]
	record, ok := history.byHash[key]
	if !ok {
		return true
	}
	history.retainedBytes -= record.bytes
	ls.peerHeaderHistoryBytes -= record.bytes
	delete(history.byHash, key)
	return true
}

func (ls *LedgerState) removePeerHeaderHistory(historyKey string) {
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	ls.removePeerHeaderHistoryLocked(historyKey)
}

// removePeerHeaderHistoryLocked is removePeerHeaderHistory for a caller that
// holds peerHeaderHistoryMu.
func (ls *LedgerState) removePeerHeaderHistoryLocked(historyKey string) {
	ls.removePeerForkNoncePrefix(historyKey)
	history := ls.peerHeaderHistory[historyKey]
	if history == nil {
		return
	}
	ls.peerHeaderHistoryBytes -= history.retainedBytes
	delete(ls.peerHeaderHistory, historyKey)
}

func (ls *LedgerState) removePeerHeaderHistoryFrom(
	historyKey string,
	point ocommon.Point,
) {
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	history := ls.peerHeaderHistory[historyKey]
	if history == nil {
		return
	}
	pointKey := hex.EncodeToString(point.Hash)
	removeFrom := -1
	for i, key := range history.order {
		if key == pointKey {
			removeFrom = i
			break
		}
	}
	if removeFrom < 0 {
		return
	}
	for _, key := range history.order[removeFrom:] {
		record, ok := history.byHash[key]
		if !ok {
			continue
		}
		history.retainedBytes -= record.bytes
		ls.peerHeaderHistoryBytes -= record.bytes
		delete(history.byHash, key)
	}
	history.order = history.order[:removeFrom]
	if len(history.order) == 0 {
		delete(ls.peerHeaderHistory, historyKey)
	}
}

// headerPastRollbackPoint reports whether a header at slot built on prevHash
// belongs to the chain a peer left by rolling back to point. A header sharing
// point's slot counts only when it builds on point, as the block after a Byron
// epoch-boundary block does.
func headerPastRollbackPoint(
	slot uint64,
	prevHash []byte,
	point ocommon.Point,
) bool {
	if point.Slot == 0 && len(point.Hash) == 0 {
		return true
	}
	if slot < point.Slot {
		return false
	}
	return slot > point.Slot || bytes.Equal(prevHash, point.Hash)
}

// withdrawPeerHeaders drops the headers a peer's rollback to e.Point took off
// its chain, from both the retained history and the events buffered for
// replay. Every header held when the rollback arrives was sent before it, so
// one past the point belongs to the chain the peer has left, and replaying it
// after the local rollback would rebuild that chain. Whatever the peer still
// holds past the point, it sends again. It runs wherever a rollback is
// received, including paths that apply none: a no-op rollback and one deferred
// to the peer's next header. The headers are reported withdrawn, not rejected.
func (ls *LedgerState) withdrawPeerHeaders(
	e ChainsyncEvent,
	pending *pendingPublishes,
) {
	connKey := connIdKey(e.ConnectionId)
	ls.withdrawPeerHeaderHistory(connKey, e.Point)
	ls.bufferedHeaderMutex.Lock()
	events := ls.bufferedHeaderEvents[connKey]
	var kept, withdrawn []ChainsyncEvent
	for _, buffered := range events {
		var prevHash []byte
		if buffered.BlockHeader != nil {
			prevHash = buffered.BlockHeader.PrevHash().Bytes()
		}
		if headerPastRollbackPoint(buffered.Point.Slot, prevHash, e.Point) {
			withdrawn = append(withdrawn, buffered)
		} else {
			kept = append(kept, buffered)
		}
	}
	if len(withdrawn) > 0 {
		if len(kept) == 0 {
			delete(ls.bufferedHeaderEvents, connKey)
		} else {
			ls.bufferedHeaderEvents[connKey] = kept
		}
	}
	ls.bufferedHeaderMutex.Unlock()
	// The peer's cursor is already past these headers, so the ingress owner
	// is told they are withdrawn: rejecting them would park a recovery that
	// re-intersects a healthy peer, and invalidating their history would erase
	// what a header rebuilt at the same point has recorded since.
	for _, e := range withdrawn {
		if e.PeerHeaderWithdrawn != nil {
			pending.addAfterUnlock(e.PeerHeaderWithdrawn)
		}
	}
}

// withdrawPeerHeaderHistory drops the retained headers past a peer's rollback
// point; see withdrawPeerHeaders.
func (ls *LedgerState) withdrawPeerHeaderHistory(
	historyKey string,
	point ocommon.Point,
) {
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	history := ls.peerHeaderHistory[historyKey]
	if history == nil {
		return
	}
	history.order = slices.DeleteFunc(history.order, func(key string) bool {
		record, ok := history.byHash[key]
		if !ok {
			return true
		}
		if !headerPastRollbackPoint(
			record.event.Point.Slot, record.prevHash, point,
		) {
			return false
		}
		history.retainedBytes -= record.bytes
		ls.peerHeaderHistoryBytes -= record.bytes
		delete(history.byHash, key)
		return true
	})
	if len(history.order) == 0 {
		delete(ls.peerHeaderHistory, historyKey)
	}
}

// peerHeaderHistorySnapshot returns a copy of historyKey's chain, or nil. A
// reader that walks a chain across storage lookups works on the copy, so it
// neither holds peerHeaderHistoryMu that long nor sees a concurrent removal
// half done. Records are shared: they are not modified once stored.
func (ls *LedgerState) peerHeaderHistorySnapshot(
	historyKey string,
) *peerHeaderChain {
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	history := ls.peerHeaderHistory[historyKey]
	if history == nil {
		return nil
	}
	return &peerHeaderChain{
		order:         slices.Clone(history.order),
		byHash:        maps.Clone(history.byHash),
		retainedBytes: history.retainedBytes,
	}
}

// makePeerHeaderHistoryRoom evicts until recordBytes fits the total budget.
// The caller holds peerHeaderHistoryMu.
func (ls *LedgerState) makePeerHeaderHistoryRoom(
	recordBytes int,
	protectedKey string,
) bool {
	evictable := make(peerHeaderHistoryCandidateHeap, 0)
	retirable := make(peerHeaderHistoryCandidateHeap, 0)
	retirableByKey := make(
		map[string]*peerHeaderHistoryCandidate,
		len(ls.peerHeaderHistory),
	)
	for key, history := range ls.peerHeaderHistory {
		if len(history.order) == 0 {
			continue
		}
		oldest := history.byHash[history.order[0]].sequence
		if len(history.order) > minPeerHeaderHistoryRecords {
			evictable = append(evictable, &peerHeaderHistoryCandidate{
				historyKey: key,
				sequence:   oldest,
			})
		}
		if key != protectedKey {
			candidate := &peerHeaderHistoryCandidate{
				historyKey: key,
				sequence:   oldest,
			}
			retirable = append(retirable, candidate)
			retirableByKey[key] = candidate
		}
	}
	heap.Init(&evictable)
	heap.Init(&retirable)

	for ls.peerHeaderHistoryBytes+recordBytes > maxPeerHeaderHistoryBytesTotal {
		if evictable.Len() > 0 {
			candidate := heap.Pop(&evictable).(*peerHeaderHistoryCandidate) //nolint:forcetypeassert
			if !ls.evictOldestPeerHeaderRecord(candidate.historyKey) {
				continue
			}
			history := ls.peerHeaderHistory[candidate.historyKey]
			if history == nil || len(history.order) == 0 {
				continue
			}
			oldestSequence := history.byHash[history.order[0]].sequence
			if retirableCandidate := retirableByKey[candidate.historyKey]; retirableCandidate != nil {
				retirableCandidate.sequence = oldestSequence
				heap.Fix(&retirable, retirableCandidate.index)
			}
			if len(history.order) > minPeerHeaderHistoryRecords {
				candidate.sequence = oldestSequence
				heap.Push(&evictable, candidate)
			}
			continue
		}

		// Each heap is built once for this admission. Prefer evicting records
		// above the per-peer ancestry floor; once none remain, retire the
		// oldest other peer's full history so the active peer can keep making
		// progress without a map walk for every evicted record.
		if retirable.Len() == 0 {
			return false
		}
		candidate := heap.Pop(&retirable).(*peerHeaderHistoryCandidate) //nolint:forcetypeassert
		delete(retirableByKey, candidate.historyKey)
		ls.removePeerHeaderHistoryLocked(candidate.historyKey)
	}
	return true
}

func (r peerHeaderRecord) chainsyncEvent() (ChainsyncEvent, bool) {
	if r.event.BlockHeader != nil {
		return r.event, true
	}
	decodeType := r.decodeType
	if decodeType == 0 {
		decodeType = r.event.Type
	}
	header, err := gledger.NewBlockHeaderFromCbor(decodeType, r.headerCbor)
	if err != nil {
		return ChainsyncEvent{}, false
	}
	r.event.BlockHeader = header
	return r.event, true
}

func (ls *LedgerState) genesisSelectionState() (bool, uint64) {
	if ls.config.GenesisSelectionStateFunc == nil {
		return false, 0
	}
	active, window := ls.config.GenesisSelectionStateFunc()
	return active && window > 0, window
}

// peerHeaderHistoryLimit bounds, in headers, both how many already-passed
// headers each connection retains and how deep a fork-path walk follows that
// history. While Genesis selection is active it rises to the candidate-fragment
// bound derived from the Genesis window, which is measured in slots and must
// be converted before it can bound a header count.
func (ls *LedgerState) peerHeaderHistoryLimit() int {
	limit := maxPeerHeaderHistoryPerConn
	if ls.chain != nil {
		limit = max(limit, ls.allowedQueuedHeaders())
	}
	active, window := ls.genesisSelectionState()
	if !active {
		return limit
	}
	return max(
		limit,
		chainselection.GenesisCandidateHeaderLimit(
			window,
			ls.shelleySecurityParam(),
		),
	)
}

// shelleySecurityParam returns the Shelley genesis security parameter the
// Genesis window is derived from, or zero when it is unknown.
func (ls *LedgerState) shelleySecurityParam() uint64 {
	if ls.config.CardanoNodeConfig == nil {
		return 0
	}
	sg := ls.config.CardanoNodeConfig.ShelleyGenesis()
	if sg == nil || sg.SecurityParam <= 0 {
		return 0
	}
	return uint64(sg.SecurityParam) //nolint:gosec // checked positive above
}

// headerAtOrImmediatelyBeforeTip recognizes only points already accepted into
// the current queued chain: its exact tip or the tip's direct observed parent.
// Other earlier headers may be genuine competing candidates and must continue
// through fork resolution.
func (ls *LedgerState) headerAtOrImmediatelyBeforeTip(
	e ChainsyncEvent,
) bool {
	headerTip := ls.chain.HeaderTip()
	if pointMatches(e.Point, headerTip.Point) {
		return true
	}
	if len(e.Point.Hash) == 0 || len(headerTip.Point.Hash) == 0 {
		return false
	}
	tipHashKey := hex.EncodeToString(headerTip.Point.Hash)
	ls.peerHeaderHistoryMu.Lock()
	defer ls.peerHeaderHistoryMu.Unlock()
	for _, history := range ls.peerHeaderHistory {
		tipRecord, ok := history.byHash[tipHashKey]
		if ok && bytes.Equal(tipRecord.prevHash, e.Point.Hash) {
			return true
		}
	}
	return false
}

// headerAlreadyOnPrimaryChain identifies a replayed header that is already
// present on the authoritative primary chain but is behind its current tip.
// This shape is normal while a from-genesis ledger catches up after restart:
// the block store can be far ahead of the applied ledger, and a peer may
// replay a historical header while the local chain tip has already advanced.
// It is not a fork and must not contribute to headerMismatchCounts.
//
// Only a point confirmed present in the primary-chain index suppresses fork
// handling. A lookup failure is not evidence of a duplicate, so it is logged
// and reported as a non-match.
//
// The caller holds chainsyncMutex, so the guards below keep storage reads off
// paths that cannot need them. The origin point carries no hash, and a header
// beyond the localTip snapshot is not observed in the primary-chain index at
// handler entry. The exact local point key then answers the question without
// falling through to a configured Bark archive, and its block ID is checked
// through the point-only primary-chain index path, avoiding a second
// block-CBOR read.
func (ls *LedgerState) headerAlreadyOnPrimaryChain(
	e ChainsyncEvent,
	localTip ochainsync.Tip,
) bool {
	contains, err := ls.historicalPointOnPrimaryChain(e.Point, localTip)
	if err != nil {
		ls.config.Logger.Debug(
			"could not check historical header against primary chain",
			"component", "ledger",
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
			"error", err,
		)
	}
	return contains
}

// rollbackTargetOnLocalChain reports whether a peer-requested rollback target
// is origin or a block on the local primary chain. It shares the membership
// result cached in the point's unrecoverableRollbacks record for the unchanged
// local tip with reportUnrecoverableRollbackIfStuck, reading it when present
// and filling it otherwise, so a repeated rejection costs one storage read. A
// lookup error reports false so the caller keeps the more severe
// classification.
//
// Callers must hold chainsyncMutex.
func (ls *LedgerState) rollbackTargetOnLocalChain(
	point ocommon.Point,
) bool {
	if len(point.Hash) == 0 {
		return point.Slot == 0
	}
	if ls.chain == nil {
		return false
	}
	localTip := ls.chain.HeaderTip()
	key := unrecoverableRollbackKey(point)
	rec, ok := ls.unrecoverableRollbacks[key]
	cacheable := ok && pointMatches(rec.localTip, localTip.Point)
	if cacheable && rec.primaryChainChecked {
		return rec.onPrimaryChain
	}
	onPrimary, err := ls.historicalPointOnPrimaryChain(point, localTip)
	if err != nil {
		ls.config.Logger.Debug(
			"could not classify rollback target against primary chain",
			"component", "ledger",
			"slot", point.Slot,
			"hash", hex.EncodeToString(point.Hash),
			"error", err,
		)
		return false
	}
	if cacheable {
		rec.primaryChainChecked = true
		rec.onPrimaryChain = onPrimary
		ls.unrecoverableRollbacks[key] = rec
	}
	return onPrimary
}

// historicalPointOnPrimaryChain performs the bounded local membership check
// shared by historical-header filtering and rollback diagnosis. It never
// treats append-only blob presence as primary-chain membership and never
// falls through to a configured archive.
func (ls *LedgerState) historicalPointOnPrimaryChain(
	point ocommon.Point,
	localTip ochainsync.Tip,
) (bool, error) {
	if ls.db == nil || len(point.Hash) == 0 ||
		point.Slot > localTip.Point.Slot {
		return false, nil
	}
	// Only the local point key can answer this. A block read through the hash
	// index lets Bark turn expired CBOR into an archive fetch, while expiry
	// keeps the metadata and block index that record membership.
	blockID, err := database.BlockIDByPointLocal(ls.db, point)
	if errors.Is(err, models.ErrBlockNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return ls.primaryChainContainsBlockID(blockID, point)
}

var errPeerForkAuthorizationChanged = errors.New(
	"retained peer header authorization generation changed",
)

func (ls *LedgerState) findPeerForkPath(
	e ChainsyncEvent,
	initialPrevHash []byte,
	localTipSlot uint64,
) (*ocommon.Point, []ChainsyncEvent, error) {
	prevHash := append([]byte(nil), initialPrevHash...)
	history := ls.peerHeaderHistorySnapshot(connIdKey(e.ConnectionId))
	pathReversed := []ChainsyncEvent{e}
	visited := map[string]struct{}{
		hex.EncodeToString(e.Point.Hash): {},
	}
	limit := ls.peerHeaderHistoryLimit()
	if history != nil {
		limit = max(limit, len(history.order))
	}
	currentGeneration, contextGeneration := ls.currentHeaderVerificationContext()
	for depth := 0; depth < limit &&
		len(prevHash) > 0; depth++ {
		// Origin is every chain's ancestor and has no stored block.
		if isOriginHash(prevHash) {
			point := ocommon.NewPointOrigin()
			slices.Reverse(pathReversed)
			return &point, pathReversed, nil
		}
		// Resolve the ancestor by O(1) hash index only: database.BlockByHash
		// no longer falls back to a sequential blob scan on a miss, so this
		// lock-held walk over mostly-unpersisted peer-header hashes stays cheap
		// for current stores. Blocks persisted before the hash index was added
		// may still miss until the operator backfills the index.
		ancestorBlock, err := ls.blockByHash(ls.lifecycleContext(), prevHash)
		switch {
		case err == nil && ancestorBlock.Slot <= localTipSlot:
			point := ocommon.NewPoint(
				ancestorBlock.Slot,
				ancestorBlock.Hash,
			)
			slices.Reverse(pathReversed)
			return &point, pathReversed, nil
		case err == nil:
			// An ancestor of two chains is at or before both tips, so a
			// hash-index hit past the local tip is not reachable and must be
			// treated as unresolved.
		case !errors.Is(err, models.ErrBlockNotFound):
			return nil, nil, fmt.Errorf(
				"lookup ancestor hash %x: %w",
				prevHash,
				err,
			)
		}
		hashKey := hex.EncodeToString(prevHash)
		var (
			record peerHeaderRecord
			ok     bool
		)
		if history != nil {
			record, ok = history.byHash[hashKey]
		}
		if !ok && ls.config.PeerHeaderLookupFunc != nil {
			lookupEvent, lookupPrevHash, found := ls.config.PeerHeaderLookupFunc(
				e.ConnectionId,
				prevHash,
			)
			if found {
				record = peerHeaderRecord{
					event:    lookupEvent,
					prevHash: lookupPrevHash,
				}
				ok = true
			}
		}
		if !ok {
			return nil, nil, nil
		}
		recordEvent, ok := record.chainsyncEvent()
		if !ok {
			// A retained header that cannot be reconstructed is treated like a
			// missing history entry. Re-intersection is safer than comparing or
			// replaying an incomplete candidate path.
			return nil, nil, nil
		}
		// A verdict made earlier in the current consensus context is still
		// valid: every rollback and applied block publishes a new generation,
		// including the rollback that this resolution itself performs, so
		// requiring the exact generation expires the replayed ancestry before
		// it can be used and re-intersects the peer forever.
		if !headerVerdictInContext(
			recordEvent.HeaderCryptoVerificationGeneration,
			contextGeneration,
			currentGeneration,
		) {
			// A nonzero stamp was issued locally. Its expiration requires
			// replay, without attributing our snapshot change to the peer.
			if recordEvent.HeaderCryptoVerificationGeneration != 0 {
				return nil, nil, errPeerForkAuthorizationChanged
			}
			return nil, nil, nil
		}
		if _, seen := visited[hashKey]; seen {
			return nil, nil, nil
		}
		visited[hashKey] = struct{}{}
		pathReversed = append(pathReversed, recordEvent)
		prevHash = append(prevHash[:0], record.prevHash...)
	}
	return nil, nil, nil
}

func (ls *LedgerState) localGenesisDensity(
	ancestorPoint ocommon.Point,
	window uint64,
) (uint64, error) {
	iter, err := ls.chain.FromPoint(ancestorPoint, false)
	if err != nil {
		return 0, fmt.Errorf(
			"iterate local candidate after intersection %d: %w",
			ancestorPoint.Slot,
			err,
		)
	}
	defer iter.Cancel()

	windowEnd := ancestorPoint.Slot + window
	if windowEnd < ancestorPoint.Slot {
		windowEnd = math.MaxUint64
	}
	slots := make([]uint64, 0)
	for {
		result, nextErr := iter.Next(false)
		if errors.Is(nextErr, chain.ErrIteratorChainTip) {
			break
		}
		if nextErr != nil {
			return 0, fmt.Errorf(
				"iterate local candidate after intersection %d: %w",
				ancestorPoint.Slot,
				nextErr,
			)
		}
		if result.Rollback {
			return 0, errors.New(
				"local candidate changed while computing Genesis density",
			)
		}
		if result.Point.Slot > windowEnd {
			break
		}
		slots = append(slots, result.Point.Slot)
	}
	return chainselection.DensityFromIntersection(
		ancestorPoint.Slot,
		window,
		slots,
	), nil
}

func genesisForkPathDensity(
	ancestorPoint ocommon.Point,
	window uint64,
	forkPath []ChainsyncEvent,
) uint64 {
	slots := make([]uint64, 0, len(forkPath))
	for _, forkEvent := range forkPath {
		slots = append(slots, forkEvent.Point.Slot)
	}
	return chainselection.DensityFromIntersection(
		ancestorPoint.Slot,
		window,
		slots,
	)
}

func (ls *LedgerState) blockByHash(
	ctx context.Context,
	hash []byte,
) (models.Block, error) {
	return database.BlockByHash(ctx, ls.db, hash)
}

func netAddrString(addr net.Addr) string {
	if addr == nil {
		return ""
	}
	return addr.String()
}

// connIdKey builds the key from nil-safe per-address strings because
// ConnectionId.String() panics when either net.Addr field is nil.
func connIdKey(connId ouroboros.ConnectionId) string {
	if connId.LocalAddr == nil && connId.RemoteAddr == nil {
		return ""
	}
	return netAddrString(connId.LocalAddr) +
		"<->" +
		netAddrString(connId.RemoteAddr)
}

func sameConnectionId(a, b ouroboros.ConnectionId) bool {
	return connIdKey(a) == connIdKey(b)
}

func desiredBlockfetchBatchHeaders(
	gapSlots uint64,
	gapBlocks uint64,
	maxHeaders int,
) int {
	if maxHeaders <= 0 {
		return 0
	}
	if gapBlocks == 0 {
		if gapSlots == 0 {
			return 0
		}
		return min(1, maxHeaders)
	}
	// Scale the header runway with the size of the catchup gap. A node
	// that's hundreds of blocks behind benefits from batching close to
	// the blockfetch protocol limit (500), while near-tip cases keep
	// small batches for low latency. The previous values (max 8 when
	// gapBlocks > 64) starved the blockfetch pipeline during catchup —
	// every blockfetch round-trip carried only a handful of blocks even
	// though `chain.HeaderRange(BlockfetchBatchSize)` is willing to span
	// up to 500.
	var minHeaders int
	switch {
	case gapBlocks > 1000:
		minHeaders = 256
	case gapBlocks > 256:
		minHeaders = 128
	case gapBlocks > 64:
		minHeaders = 32
	case gapBlocks > 16:
		minHeaders = 8
	case gapBlocks > 4:
		minHeaders = 2
	default:
		minHeaders = int(gapBlocks)
	}
	minHeaders = min(minHeaders, blockfetchMaxBatchHeadersWhenBehind)
	return min(minHeaders, maxHeaders)
}

// addHeaderMismatch counts one more consecutive mismatch for the connection
// key and returns its new count.
func (ls *LedgerState) addHeaderMismatch(key string) int {
	ls.headerMismatchMu.Lock()
	defer ls.headerMismatchMu.Unlock()
	if ls.headerMismatchCounts == nil {
		ls.headerMismatchCounts = make(map[string]int)
	}
	ls.headerMismatchCounts[key]++
	return ls.headerMismatchCounts[key]
}

// headerMismatchCount returns the connection key's consecutive mismatches.
func (ls *LedgerState) headerMismatchCount(key string) uint64 {
	ls.headerMismatchMu.Lock()
	defer ls.headerMismatchMu.Unlock()
	return uint64(max(ls.headerMismatchCounts[key], 0))
}

// undoHeaderMismatch reverts one addHeaderMismatch for the connection key.
func (ls *LedgerState) undoHeaderMismatch(key string) {
	ls.headerMismatchMu.Lock()
	defer ls.headerMismatchMu.Unlock()
	if ls.headerMismatchCounts[key] > 1 {
		ls.headerMismatchCounts[key]--
	} else {
		delete(ls.headerMismatchCounts, key)
	}
}

// resetHeaderMismatches drops the connection key's mismatch count.
func (ls *LedgerState) resetHeaderMismatches(key string) {
	ls.headerMismatchMu.Lock()
	defer ls.headerMismatchMu.Unlock()
	delete(ls.headerMismatchCounts, key)
}

// clearHeaderMismatches drops every connection's mismatch count.
func (ls *LedgerState) clearHeaderMismatches() {
	ls.headerMismatchMu.Lock()
	defer ls.headerMismatchMu.Unlock()
	clear(ls.headerMismatchCounts)
}

// requestChainsyncResync asks the chainsync layer to renegotiate an
// intersection with a peer.
//
// pending must be the caller's queue when ls.chainsyncMutex is held, and
// may be nil otherwise. This event's subscriber calls
// RecoverAfterLocalRollback, which takes that mutex, so publishing inline
// from under the lock is the deadlock pendingPublishes exists to break.
//
// It reports whether the request was queued for publication, which is false
// when it was coalesced into one made within chainsyncResyncCoalesceWindow.
func (ls *LedgerState) requestChainsyncResync(
	connId ouroboros.ConnectionId,
	reason string,
	pending *pendingPublishes,
) bool {
	ls.resetHeaderMismatches(connIdKey(connId))
	ls.clearRollbackHistory()
	ls.rejectBufferedHeaderEvents(ls.takeBufferedPeerHeaders(connId), pending)
	if ls.coalesceChainsyncResync(connId, reason) {
		return false
	}
	pending.add(
		ls.config.EventBus,
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				ConnectionId: connId,
				Reason:       reason,
			},
		),
	)
	return true
}

// coalesceChainsyncResync reports whether a resync request for connId repeats
// one already published within chainsyncResyncCoalesceWindow. A single
// divergence delivers many headers that each fail the same way, and the
// subscriber acts on the connection once per request, so only the first
// request of an episode is published. An episode ends when the connection
// closes or re-intersects.
func (ls *LedgerState) coalesceChainsyncResync(
	connId ouroboros.ConnectionId,
	reason string,
) bool {
	key := connIdKey(connId)
	if key == "" {
		return false
	}
	now := time.Now()
	ls.resyncCoalesceMutex.Lock()
	defer ls.resyncCoalesceMutex.Unlock()
	if rec, ok := ls.resyncCoalesce[key]; ok &&
		now.Sub(rec.at) < chainsyncResyncCoalesceWindow {
		rec.suppressed++
		if rec.suppressed == 1 {
			ls.config.Logger.Info(
				"coalescing repeated chainsync resync requests",
				"component", "ledger",
				"connection_id", key,
				"reason", reason,
			)
		}
		return true
	}
	for k, rec := range ls.resyncCoalesce {
		if now.Sub(rec.at) < chainsyncResyncCoalesceWindow {
			continue
		}
		if rec.suppressed > 0 {
			ls.config.Logger.Info(
				"coalesced repeated chainsync resync requests",
				"component", "ledger",
				"connection_id", k,
				"coalesced", rec.suppressed,
			)
		}
		delete(ls.resyncCoalesce, k)
	}
	if ls.resyncCoalesce == nil {
		ls.resyncCoalesce = make(map[string]*resyncCoalesceRecord)
	}
	ls.resyncCoalesce[key] = &resyncCoalesceRecord{at: now}
	return false
}

func (ls *LedgerState) clearChainsyncResyncCoalesce(
	connId ouroboros.ConnectionId,
) {
	key := connIdKey(connId)
	if key == "" {
		return
	}
	ls.resyncCoalesceMutex.Lock()
	delete(ls.resyncCoalesce, key)
	ls.resyncCoalesceMutex.Unlock()
}

func (ls *LedgerState) staleSelectedOwnerWouldBufferHeader(
	e ChainsyncEvent,
) bool {
	return connIdKey(ls.selectedBlockfetchConnId) != "" &&
		ls.chainsyncBlockfetchReadyChan == nil &&
		(ls.chain == nil || ls.chain.HeaderCount() == 0) &&
		!sameConnectionId(ls.selectedBlockfetchConnId, e.ConnectionId)
}

func (ls *LedgerState) logIdleSelectedOwnerRelease(e ChainsyncEvent) {
	ls.config.Logger.Debug(
		"releasing idle selected blockfetch owner before header admission",
		"component", "ledger",
		"selected_connection_id", ls.selectedBlockfetchConnId.String(),
		"event_connection_id", e.ConnectionId.String(),
		"slot", e.Point.Slot,
	)
}

func (ls *LedgerState) clearIdleSelectedOwner() {
	if ls.chainsyncBlockfetchReadyChan == nil &&
		(ls.chain == nil || ls.chain.HeaderCount() == 0) {
		ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
	}
}

// claimHeaderPipelineOwnership atomically determines the current header
// pipeline owner for e and, for every outcome that changes
// headerPipelineConnId (and selectedBlockfetchConnId, for the
// compatible-fork case), writes it under the same chainsyncBlockfetchMutex
// hold as the read that decided it. Every other mutator of
// headerPipelineConnId (discardBufferedPeerHeaders, clearQueuedHeaders,
// handleEventBlockfetch's batch-done path, etc.) already holds this same
// mutex around its own reads/writes; splitting "decide the owner" from
// "write the decision" into two separate lock/unlock cycles (as this used
// to do, via the now-inlined currentHeaderPipelineOwner) left a window
// where one of those other mutators could run in between and have its
// change silently overwritten by this function's own, now-stale decision.
func (ls *LedgerState) claimHeaderPipelineOwnership(
	e ChainsyncEvent,
) (ownerConnId ouroboros.ConnectionId, shouldBuffer bool, acceptedDifferentConnection bool) {
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()

	if ls.staleSelectedOwnerWouldBufferHeader(e) {
		ls.logIdleSelectedOwnerRelease(e)
		ls.clearIdleSelectedOwner()
	}

	var owner ouroboros.ConnectionId
	switch {
	case ls.chainsyncBlockfetchReadyChan != nil:
		if connIdKey(ls.headerPipelineConnId) != "" {
			owner = ls.headerPipelineConnId
		} else if connIdKey(ls.activeBlockfetchConnId) != "" {
			owner = ls.activeBlockfetchConnId
		} else {
			owner = ouroboros.ConnectionId{}
		}
	case ls.chain != nil && ls.chain.HeaderCount() > 0:
		owner = ls.headerPipelineConnId
	default:
		// Once the shared header queue drains, there is no live pipeline
		// owner. A stale selected blockfetch peer must not monopolize
		// future headers while the pipeline is idle; whichever peer
		// delivers the next usable header gets to seed the next batch.
		ls.headerPipelineConnId = ouroboros.ConnectionId{}
		owner = ouroboros.ConnectionId{}
	}

	if owner == (ouroboros.ConnectionId{}) {
		ls.headerPipelineConnId = e.ConnectionId
		return owner, false, false
	}
	if sameConnectionId(owner, e.ConnectionId) {
		ls.headerPipelineConnId = e.ConnectionId
		return owner, false, false
	}
	if ls.headerFitsCurrentPipeline(e) {
		ls.headerPipelineConnId = e.ConnectionId
		ls.setSelectedBlockfetchConnId(e.ConnectionId)
		return owner, false, true
	}
	ls.headerPipelineConnId = owner
	return owner, true, false
}

func (ls *LedgerState) shouldBufferHeaderEvent(
	e ChainsyncEvent,
	pending *pendingPublishes,
) bool {
	ownerConnId, shouldBuffer, acceptedDifferentConnection := ls.claimHeaderPipelineOwnership(
		e,
	)
	if acceptedDifferentConnection {
		ls.config.Logger.Debug(
			"accepting compatible header from different connection",
			"component", "ledger",
			"event_connection_id", e.ConnectionId.String(),
			"previous_owner_connection_id", ownerConnId.String(),
			"slot", e.Point.Slot,
		)
	}
	if !shouldBuffer {
		return false
	}
	ls.startStalledHeaderQueueBlockfetch(e, ownerConnId, pending)

	ls.bufferHeaderEvent(e, pending)
	ls.config.Logger.Debug(
		"buffering header from non-owner connection",
		"component", "ledger",
		"event_connection_id", e.ConnectionId.String(),
		"owner_connection_id", ownerConnId.String(),
		"slot", e.Point.Slot,
	)
	return true
}

// startStalledHeaderQueueBlockfetch fetches the queued headers when e is the
// header that would overflow its connection's buffer while the queue owner
// has nothing in flight.
//
// Far from the peer tip, blockfetch normally waits for the queue to reach
// farFromTipHeaderGate, and only the owner's own headers grow the queue. An
// owner whose next header is withheld (an uncorroborated Genesis source) never
// adds another, while every other connection delivers headers that do not
// extend the queue and is closed at the buffer limit. Nothing then leaves the
// state: the queue stays below the gate and no batch is requested. A full
// buffer is the signal that the queue has stopped growing, so the headers
// already queued are fetched even though the gate is not reached; the batch's
// completion clears the owner and replays buffered headers.
func (ls *LedgerState) startStalledHeaderQueueBlockfetch(
	e ChainsyncEvent,
	ownerConnId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	ls.bufferedHeaderMutex.Lock()
	full := len(ls.bufferedHeaderEvents[connIdKey(e.ConnectionId)]) >=
		maxBufferedHeadersPerConn
	ls.bufferedHeaderMutex.Unlock()
	if !full || ls.chain == nil {
		return
	}
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	if ls.chainsyncBlockfetchReadyChan != nil ||
		ls.blockfetchContinuationPending ||
		ls.chain.HeaderCount() == 0 {
		return
	}
	ls.config.Logger.Info(
		"starting blockfetch for stalled header queue",
		"component", "ledger",
		"owner_connection_id", ownerConnId.String(),
		"event_connection_id", e.ConnectionId.String(),
		"header_count", ls.chain.HeaderCount(),
	)
	ls.setSelectedBlockfetchConnId(ownerConnId)
	initialConnId := ls.selectInitialBlockfetchConn(ownerConnId)
	ls.startQueuedBlockfetchWithFallbackLocked(
		initialConnId,
		ownerConnId,
		pending,
	)
}

func (ls *LedgerState) headerFitsCurrentPipeline(e ChainsyncEvent) bool {
	if ls.chain == nil || e.BlockHeader == nil {
		return false
	}
	prevHash := e.BlockHeader.PrevHash().Bytes()
	headerTip := ls.chain.HeaderTip()
	if len(headerTip.Point.Hash) == 0 {
		return len(prevHash) == 0
	}
	return bytes.Equal(prevHash, headerTip.Point.Hash)
}

func (ls *LedgerState) nextBufferedHeaderConnId() (
	ouroboros.ConnectionId,
	bool,
) {
	ls.bufferedHeaderMutex.Lock()
	defer ls.bufferedHeaderMutex.Unlock()
	if key := connIdKey(ls.selectedBlockfetchConnId); key != "" {
		if events := ls.bufferedHeaderEvents[key]; len(events) > 0 {
			return events[len(events)-1].ConnectionId, true
		}
	}
	var (
		bestConn ouroboros.ConnectionId
		bestTip  uint64
		found    bool
	)
	for _, events := range ls.bufferedHeaderEvents {
		if len(events) == 0 {
			continue
		}
		tipSlot := events[len(events)-1].Tip.Point.Slot
		if !found || tipSlot > bestTip {
			bestConn = events[len(events)-1].ConnectionId
			bestTip = tipSlot
			found = true
		}
	}
	return bestConn, found
}

func (ls *LedgerState) replayBufferedHeadersAsync(
	connId ouroboros.ConnectionId,
) {
	// Hold replayMu so Close cannot start Wait between our closed check
	// and Add(1); otherwise Wait could observe a zero counter and the
	// subsequent Add(1) would panic with "WaitGroup misuse: Add called
	// concurrently with Wait".
	ls.replayMu.Lock()
	if ls.closed.Load() {
		ls.replayMu.Unlock()
		return
	}
	ls.replayWG.Add(1)
	ls.replayMu.Unlock()
	go func() {
		defer ls.replayWG.Done()
		var pending pendingPublishes
		defer pending.flush()
		// Header-queue mutations enqueue their chain.header events on the
		// chain-level sequencer; register the drain so they are published once
		// the mutex is released. Idempotent per chain, and a missed drain only
		// delays delivery -- the sequencer is FIFO, so order is never lost.
		pending.drainChain(ls.chain)
		ls.chainsyncMutex.Lock()
		defer ls.chainsyncMutex.Unlock()
		// Re-check after acquiring the mutex in case Close started
		// while we were waiting for the lock; the DB reads inside
		// handleEventChainsyncBlockHeader (BlockByHash etc.) will
		// panic with "DB Closed" once the owner closes the DB.
		if ls.closed.Load() {
			return
		}
		if ls.headerPipelineConnId != (ouroboros.ConnectionId{}) ||
			ls.chain.HeaderCount() > 0 {
			return
		}
		if err := ls.replayBufferedHeaderEvents(connId, &pending); err != nil {
			ls.config.Logger.Warn(
				"failed to replay buffered header events",
				"component", "ledger",
				"connection_id", connId.String(),
				"error", err,
			)
		}
	}()
}

func (ls *LedgerState) replayBufferedHeaderEvents(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) error {
	key := connIdKey(connId)
	// Take the events and clear the entry under the lock, then replay
	// outside it: the replay calls back into
	// handleEventChainsyncBlockHeaderWithPending, which can buffer more
	// headers and would deadlock on a lock still held here.
	ls.bufferedHeaderMutex.Lock()
	if len(ls.bufferedHeaderEvents[key]) == 0 {
		ls.bufferedHeaderMutex.Unlock()
		return nil
	}
	events := append(
		[]ChainsyncEvent(nil),
		ls.bufferedHeaderEvents[key]...,
	)
	delete(ls.bufferedHeaderEvents, key)
	ls.bufferedHeaderMutex.Unlock()
	for i, evt := range events {
		// Failure marking runs under the blockfetch mutex without the
		// chainsync mutex held here, so a peer can be fenced between taking
		// the events and replaying them.
		ls.chainsyncBlockfetchMutex.Lock()
		failed := ls.blockfetchPeerFailedLocked(evt.ConnectionId)
		ls.chainsyncBlockfetchMutex.Unlock()
		if failed {
			ls.rejectBufferedHeaderEvents(events[i:], pending)
			return nil
		}
		evt.peerHeaderHistoryReplay = true
		if err := ls.handleEventChainsyncBlockHeaderWithPending(evt, pending); err != nil {
			ls.rejectBufferedHeaderEvents(events[i+1:], pending)
			return err
		}
	}
	return nil
}

// discardBufferedPeerHeaders is called from handleEventChainsync's dispatch
// goroutine, which holds only chainsyncMutex -- clearQueuedHeaders mutates
// headerPipelineConnId, which every other mutator (handleChainSwitchEvent,
// handleEventBlockfetch's batch-done path, etc.) guards with
// chainsyncBlockfetchMutex. Taking it here too, self-contained, closes that
// gap without widening handleEventBlockfetch's own critical section to
// cover chainsyncMutex as well.
//
// The bufferedHeaderEvents delete belongs inside that lock for the same
// reason: handleEventBlockfetch holds chainsyncBlockfetchMutex while
// nextBufferedHeaderConnId ranges over the map, so deleting from this
// goroutine under a different mutex is a concurrent iteration and write.
func (ls *LedgerState) discardBufferedPeerHeaders(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	ls.chainsyncBlockfetchMutex.Lock()
	buffered := ls.takeBufferedPeerHeaders(connId)
	if sameConnectionId(ls.headerPipelineConnId, connId) {
		ls.clearQueuedHeaders()
	}
	ls.chainsyncBlockfetchMutex.Unlock()
	ls.rejectBufferedHeaderEvents(buffered, pending)
}

func (ls *LedgerState) takeBufferedPeerHeaders(
	connId ouroboros.ConnectionId,
) []ChainsyncEvent {
	ls.bufferedHeaderMutex.Lock()
	defer ls.bufferedHeaderMutex.Unlock()
	key := connIdKey(connId)
	buffered := append([]ChainsyncEvent(nil), ls.bufferedHeaderEvents[key]...)
	delete(ls.bufferedHeaderEvents, key)
	return buffered
}

func (ls *LedgerState) rejectBufferedHeaderEvents(
	buffered []ChainsyncEvent,
	pending *pendingPublishes,
) {
	for _, e := range buffered {
		ls.removePeerHeaderHistoryFrom(connIdKey(e.ConnectionId), e.Point)
		queuePeerHeaderHistoryInvalidation(pending, e)
		queuePeerTipAdmission(pending, e, false)
	}
}

// handleMithrilBoundaryRollback rejects a rollback at or below the local
// Mithril trust boundary and requests a fresh chainsync intersection.
//
// The Mithril snapshot is the local trust anchor. Blocks at or below its
// boundary were certified as a single ledger state, so we cannot
// reconstruct intermediate UTxO states for a replacement fork below that
// point. Refuse the rollback and force a fresh intersection instead.
//
// The peer's reported tip (e.Tip.Point.Slot) distinguishes two situations
// that both surface here as a rollback below the boundary:
//   - tip below the boundary: the peer is simply behind (still syncing or
//     stuck) and its FindIntersect matched an old rung of our intersect
//     ladder — stale, not a competing fork;
//   - tip at/above the boundary: the peer's chain does not contain our
//     certified boundary block (always offered as an intersect point), so
//     it genuinely diverges below the trust anchor.
//
// A zero tip means the peer's tip is unknown; treat it as divergent to
// fail safe.
//
// Shared by handleEventChainsyncRollback's own direct rollback failure and
// its over-K-then-reconcile path: reconcilePrimaryChainTipWithLedgerTip's
// own Mithril pre-check can return
// ErrRollbackExceedsMithrilBoundary from reconcileLivePrimaryChainLedgerDivergence
// just as directly as an ordinary chain.Rollback call can, and both must
// resolve to the same classified resync, not a generic propagated error
func (ls *LedgerState) handleMithrilBoundaryRollback(
	e ChainsyncEvent,
	pending *pendingPublishes,
) error {
	mithrilLedgerSlot := ls.mithrilLedgerSlotSnapshot()
	reason := event.ChainsyncResyncReasonRollbackExceedsMithril
	peerTipSlot := e.Tip.Point.Slot
	if peerTipSlot > 0 && peerTipSlot < mithrilLedgerSlot {
		reason = event.ChainsyncResyncReasonPeerTipBehindMithril
		ls.config.Logger.Warn(
			"chainsync peer tip behind Mithril trust boundary, treating peer chain as stale",
			"component",
			"ledger",
			"slot",
			e.Point.Slot,
			"hash",
			hex.EncodeToString(e.Point.Hash),
			"peer_tip_slot",
			peerTipSlot,
			"mithril_ledger_slot",
			mithrilLedgerSlot,
			"connection_id",
			e.ConnectionId.String(),
		)
	} else {
		ls.config.Logger.Error(
			"chainsync rollback exceeds Mithril trust boundary, rejecting peer chain",
			"component", "ledger",
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
			"peer_tip_slot", peerTipSlot,
			"mithril_ledger_slot", mithrilLedgerSlot,
			"connection_id", e.ConnectionId.String(),
		)
	}
	ls.reportUnrecoverableRollbackIfStuck(
		e.Point,
		reason,
		e.ConnectionId,
	)
	ls.resetChainsyncResyncState(pending)
	ls.setChainsyncState(SyncingChainsyncState)
	pending.add(
		ls.config.EventBus,
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				ConnectionId: e.ConnectionId,
				Reason:       reason,
			},
		),
	)
	return nil
}

// recordRollback appends a rollback to the loop-detection history, prunes
// entries older than rollbackLoopWindow, and returns how many records in the
// window name this exact point from connKey. Different peers can legitimately
// converge on the same rollback point during chain selection, so only repeats
// from the same connection count.
func (ls *LedgerState) recordRollback(
	connKey string,
	point ocommon.Point,
	now time.Time,
) int {
	ls.rollbackHistoryMu.Lock()
	defer ls.rollbackHistoryMu.Unlock()
	if ls.rollbackCounts == nil && len(ls.rollbackHistory) > 0 {
		ls.rollbackCounts = make(map[rollbackCountKey]rollbackCountRecord)
		for _, r := range ls.rollbackHistory {
			key := rollbackCountKey{
				connKey: r.connKey,
				slot:    r.point.Slot,
				hash:    string(r.point.Hash),
			}
			ls.rollbackCounts[key] = addRollbackOccurrence(
				ls.rollbackCounts[key],
				r.timestamp,
			)
		}
	}
	ls.rollbackHistory = append(ls.rollbackHistory, rollbackRecord{
		point: ocommon.Point{
			Slot: point.Slot,
			Hash: append([]byte(nil), point.Hash...),
		},
		connKey:   connKey,
		timestamp: now,
	})
	cutoff := now.Add(-rollbackLoopWindow)
	pruned := ls.rollbackHistory[:0]
	for _, r := range ls.rollbackHistory {
		if !r.timestamp.Before(cutoff) {
			pruned = append(pruned, r)
		}
	}
	if len(pruned) > maxRollbackHistory {
		pruned = pruned[len(pruned)-maxRollbackHistory:]
	}
	ls.rollbackHistory = pruned
	for key, record := range ls.rollbackCounts {
		if !record.second.IsZero() && record.second.Before(cutoff) {
			record = rollbackCountRecord{}
		} else if !record.first.IsZero() && record.first.Before(cutoff) {
			record.first = record.second
			record.second = time.Time{}
		}
		if record.first.IsZero() {
			delete(ls.rollbackCounts, key)
		} else {
			ls.rollbackCounts[key] = record
		}
	}
	if ls.rollbackCounts == nil {
		ls.rollbackCounts = make(map[rollbackCountKey]rollbackCountRecord)
	}
	key := rollbackCountKey{
		connKey: connKey,
		slot:    point.Slot,
		hash:    string(point.Hash),
	}
	record := addRollbackOccurrence(ls.rollbackCounts[key], now)
	ls.rollbackCounts[key] = record
	for len(ls.rollbackCounts) > maxRollbackCounts {
		evictOldestRollbackCount(ls.rollbackCounts, key)
	}
	if record.second.IsZero() {
		return 1
	}
	return 2
}

// evictOldestRollbackCount deletes the oldest entry, by latest occurrence,
// of the connection holding the most entries, never the entry named by keep.
// Choosing the victim from the largest connection stops one peer that
// presents many distinct points from flushing other peers' loop counts.
// Single-occurrence entries go first: evicting an entry that has reached
// the loop threshold would let a peer reset its own loop count by
// presenting other distinct points. When every candidate has reached the
// threshold the oldest still goes, so the map stays bounded.
func evictOldestRollbackCount(
	counts map[rollbackCountKey]rollbackCountRecord,
	keep rollbackCountKey,
) {
	perConn := make(map[string]int)
	for key := range counts {
		if key != keep {
			perConn[key.connKey]++
		}
	}
	victimConn := keep.connKey
	for connKey, n := range perConn {
		if n > perConn[victimConn] {
			victimConn = connKey
		}
	}
	var oldestKey rollbackCountKey
	var oldest time.Time
	found, foundSingle := false, false
	for key, record := range counts {
		if key == keep || key.connKey != victimConn {
			continue
		}
		single := record.second.IsZero()
		latest := record.first
		if !single {
			latest = record.second
		}
		if foundSingle && !single {
			continue
		}
		if !found || (single && !foundSingle) || latest.Before(oldest) {
			oldestKey, oldest = key, latest
			found, foundSingle = true, single
		}
	}
	if found {
		delete(counts, oldestKey)
	}
}

func addRollbackOccurrence(
	record rollbackCountRecord,
	now time.Time,
) rollbackCountRecord {
	switch {
	case record.first.IsZero():
		record.first = now
	case record.second.IsZero():
		record.second = now
	default:
		record.first = record.second
		record.second = now
	}
	return record
}

func (ls *LedgerState) clearRollbackHistory() {
	ls.rollbackHistoryMu.Lock()
	defer ls.rollbackHistoryMu.Unlock()
	ls.rollbackHistory = nil
	ls.rollbackCounts = nil
}

// rollbackDeferredToForkResolution reports whether a peer's rollback must not
// truncate the selected chain when it arrives: the target is a block on our
// primary chain below the header tip, and either the peer advertises a tip no
// higher than ours, or the node can apply the rollback within the security
// parameter and the rollback is shallow enough for the peer's suffix to
// overtake our tip before the header mismatch limit resyncs the connection.
//
// A rollback only says where the peer's cursor moved. Truncating on it would
// expose the primary chain and the applied ledger to a suffix that has not
// been fetched, let alone validated, and a peer advertising no longer a chain
// offers nothing to switch to at all. The chain stays; headers the peer sends
// that beat our tip resolve as forks through tryResolveFork, which switches
// only after the candidate validates and enforces the security parameter. The
// advertised block number is trusted only to keep our chain; a peer
// understating it stays on our own chain. A no-longer peer's rollback past the
// security parameter is also deferred; other refusals keep their own handling.
func (ls *LedgerState) rollbackDeferredToForkResolution(
	e ChainsyncEvent,
	localTip ochainsync.Tip,
) bool {
	peerTip := e.Tip
	if peerTip.Point.Slot == 0 && len(peerTip.Point.Hash) == 0 {
		return false
	}
	if len(e.Point.Hash) == 0 || e.Point.Slot >= localTip.Point.Slot {
		return false
	}
	onChain, err := ls.historicalPointOnPrimaryChain(e.Point, localTip)
	if err != nil || !onChain {
		return false
	}
	peerNoLonger := peerTip.BlockNumber <= localTip.BlockNumber
	if !ls.rollbackIsAppliable(e.Point) {
		return peerNoLonger && ls.competingRollbackTooDeep(e, localTip)
	}
	if peerNoLonger {
		return true
	}
	// A longer peer needs one header per block it forks below our applied
	// tip, plus one, to overtake it, and each header that does not yet beat
	// our tip counts as a mismatch. A mismatch clears the queued headers and
	// resolves against the applied tip, so queued headers add no depth.
	// Deferring leaves the connection's held mismatches in place, and they
	// count toward the same resync limit.
	appliedTip := ls.chain.Tip()
	target, err := ls.blockByHash(ls.lifecycleContext(), e.Point.Hash)
	if err != nil || target.Number > appliedTip.BlockNumber {
		return false
	}
	return appliedTip.BlockNumber-target.Number+1+
		ls.headerMismatchCount(connIdKey(e.ConnectionId)) <
		headerMismatchResyncThreshold
}

// competingRollbackTooDeep reports whether e asks us to cross more than the
// security parameter toward a competing chain. A peer advertising our own tip
// is not competing, one behind on our own chain is classified by
// chainsyncPeerBehindOnOurChain, and a point below the Mithril boundary is
// classified by handleMithrilBoundaryRollback.
func (ls *LedgerState) competingRollbackTooDeep(
	e ChainsyncEvent,
	localTip ochainsync.Tip,
) bool {
	if pointMatches(e.Tip.Point, localTip.Point) ||
		e.Point.Slot < ls.mithrilLedgerSlotSnapshot() {
		return false
	}
	if _, behind := ls.chainsyncPeerBehindOnOurChain(e); behind {
		return false
	}
	return rollbackRefusedAsTooDeep(
		ls.chain.ValidateRollback(ls.lifecycleContext(), e.Point),
	)
}

func (ls *LedgerState) handleEventChainsyncRollback(
	e ChainsyncEvent,
	pending *pendingPublishes,
) error {
	connKey := connIdKey(e.ConnectionId)
	ls.removePeerForkNoncePrefix(connKey)
	ls.withdrawPeerHeaders(e, pending)

	// Filter events from non-active connections when chain selection is enabled
	if activeConnId, configured := ls.detectConnectionSwitch(pending); configured {
		if activeConnId == nil {
			// No active connection selected yet. Allow the rollback
			// to proceed — the downstream security-parameter-K check
			// and rollback-loop detector still guard against deep or
			// repeated rollbacks. Blanket-dropping here caused
			// pipeline stalls after Mithril bootstrap when chain
			// selection had not yet promoted a peer.
			ls.config.Logger.Debug(
				"no active connection, processing rollback event",
				"connection_id", e.ConnectionId.String(),
				"slot", e.Point.Slot,
				"local_tip_slot", ls.chain.Tip().Point.Slot,
			)
		} else if !sameConnectionId(*activeConnId, e.ConnectionId) {
			ls.discardBufferedPeerHeaders(e.ConnectionId, pending)
			// Event is from non-active connection, skip
			// Rate-limit this message to once per dropEventLogInterval
			now := time.Now()
			if now.Sub(ls.dropRollbackLastLog) >= dropEventLogInterval {
				suppressed := ls.dropRollbackCount
				ls.dropRollbackCount = 0
				ls.dropRollbackLastLog = now
				ls.config.Logger.Debug(
					"dropping rollback from non-active connection and clearing buffered peer headers",
					"component", "ledger",
					"event_connection_id", e.ConnectionId.String(),
					"active_connection_id", activeConnId.String(),
					"slot", e.Point.Slot,
					"cleared_buffered_headers", true,
					"suppressed_since_last_log", suppressed,
				)
			} else {
				ls.dropRollbackCount++
			}
			return nil
		}
	}

	// A rollback to the current tip is a no-op — the peer's
	// FindIntersect resolved to the same point we already sit at.
	// Skip the rollback entirely to avoid publishing a spurious
	// "local ledger rollback" resync event that would close all
	// connections and create a reconnect loop. This runs before the
	// loop-detection history is touched so a peer repeating it costs
	// constant work and leaves no record behind.
	localTip := ls.chain.HeaderTip()
	if e.Point.Slot == localTip.Point.Slot &&
		bytes.Equal(e.Point.Hash, localTip.Point.Hash) {
		ls.config.Logger.Debug(
			"rollback to current tip is no-op, skipping",
			"component", "ledger",
			"slot", e.Point.Slot,
			"connection_id", e.ConnectionId.String(),
		)
		return nil
	}

	// Praos never shrinks the selected chain because a peer rolled back. A
	// peer that rolls back to an ancestor on our chain offers a chain only
	// once its headers beat our tip, and applying its rollback first would
	// drop a preferred block (a slot-battle winner), let a header replayed
	// for the losing block extend the shortened chain, and leave the primary
	// chain and applied ledger on a suffix that never validated. Keep the
	// chain, even past the security parameter when the peer's tip is no
	// longer than ours: the rollback only moves that peer's candidate, which
	// is no reason to reject the peer. Headers it sends afterwards that do
	// beat our tip are resolved as forks by tryResolveFork, which validates
	// the candidate and enforces the security parameter before it replaces
	// anything.
	if ls.rollbackDeferredToForkResolution(e, localTip) {
		ls.config.Logger.Debug(
			"deferring peer rollback to fork resolution, keeping local chain",
			"component", "ledger",
			"slot", e.Point.Slot,
			"local_tip_slot", localTip.Point.Slot,
			"peer_tip_slot", e.Tip.Point.Slot,
			"connection_id", e.ConnectionId.String(),
		)
		return nil
	}

	// Rollback loop detection: track recent rollbacks and skip if
	// the same peer repeats the same rollback point too frequently
	// within the detection window.
	slotCount := ls.recordRollback(connKey, e.Point, time.Now())
	if slotCount >= rollbackLoopThreshold {
		// Exempt rollbacks to slots where we forged a block — fork
		// resolution on our own block is normal Ouroboros behavior
		// (slot battles), not a pathological loop.
		skipRollback := true
		if checker := ls.loadForgedBlockChecker(); checker != nil {
			if len(checker.ForgedBlockHashes(e.Point.Slot)) > 0 {
				ls.config.Logger.Info(
					"allowing rollback on forged slot (slot battle resolution)",
					"component", "ledger",
					"slot", e.Point.Slot,
					"count", slotCount,
				)
				skipRollback = false
			}
		}
		// A rollback the node can actually apply (target block present,
		// within the security parameter K, at/above the Mithril anchor)
		// must be crossed even when the same point repeats. Suppressing a
		// crossable rollback wedges the node behind a legitimately advancing
		// peer and turns a transient fork into an unrecoverable reconnect
		// loop. Only a rollback the node genuinely cannot
		// cross is a true loop to break; those fall through to the skip +
		// unrecoverable-rollback escalation below.
		if skipRollback && ls.rollbackIsAppliable(e.Point) {
			ls.config.Logger.Info(
				"allowing repeated crossable rollback to converge to peer",
				"component", "ledger",
				"slot", e.Point.Slot,
				"count", slotCount,
			)
			skipRollback = false
		}
		if skipRollback {
			// A peer that is merely behind on our own chain repeats
			// the same intersect on every reconnect by construction,
			// so it reaches this threshold without anything having
			// diverged. Skipping its rollback is right; reporting it
			// as unrecoverable divergence (which advises the operator
			// to re-bootstrap from a Mithril snapshot) and forcing a
			// fresh connection are not.
			if depth, behind := ls.chainsyncPeerBehindOnOurChain(
				e,
			); behind {
				ls.noteChainsyncPeerBehind(
					e,
					depth,
					"rollback loop detected",
				)
				return nil
			}
			// Surface the stuck condition through the point-keyed tracker
			// that survives the resync reset+reconnect cycle. Without this
			// the skip silently breaks the loop and the unrecoverable-rollback
			// escalation
			// (operator error + metric) never fires, hiding a node that
			// cannot self-recover.
			ls.reportUnrecoverableRollbackIfStuck(
				e.Point,
				event.ChainsyncResyncReasonRollbackLoop,
				e.ConnectionId,
			)
			ls.config.Logger.Warn(
				"rollback loop detected, skipping rollback to break loop",
				"component", "ledger",
				"slot", e.Point.Slot,
				"count", slotCount,
				"window", rollbackLoopWindow,
			)
			return ErrRollbackLoopDetected
		}
	}

	// A rollback point ahead of our committed tip is invalid unless it names
	// a queued header, which Chain.Rollback trims without touching ledger
	// state. Any other point in that gap indicates intersect drift.
	// Check the queue first so a header committed between the two reads is
	// compared against the newer block tip.
	// Trigger a chainsync re-sync instead of failing hard.
	queuedRollback := ls.chain.HoldsQueuedHeader(e.Point)
	committedTip := ls.chain.Tip()
	if !queuedRollback && e.Point.Slot > committedTip.Point.Slot {
		ls.config.Logger.Warn(
			"received rollback point ahead of local tip, triggering chainsync re-sync",
			"component",
			"ledger",
			"rollback_slot",
			e.Point.Slot,
			"local_tip_slot",
			committedTip.Point.Slot,
			"connection_id",
			e.ConnectionId.String(),
		)
		ls.resetChainsyncResyncState(pending)
		ls.setChainsyncState(SyncingChainsyncState)
		pending.add(
			ls.config.EventBus,
			event.ChainsyncResyncEventType,
			event.NewEvent(
				event.ChainsyncResyncEventType,
				event.ChainsyncResyncEvent{
					ConnectionId: e.ConnectionId,
					Reason:       event.ChainsyncResyncReasonRollbackAhead,
				},
			),
		)
		return nil
	}

	if ls.setChainsyncStateIf(
		SyncingChainsyncState,
		RollbackChainsyncState,
	) {
		ls.config.Logger.Info(
			fmt.Sprintf(
				"ledger: rolling back to %d.%s",
				e.Point.Slot,
				hex.EncodeToString(e.Point.Hash),
			),
		)
	}
	depth, err := ls.rollbackChainAndStateDeferredDepth(
		ls.lifecycleContext(),
		e.Point,
		pending,
	)
	if err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			// Missing rollback point can happen when local state and peer
			// chainsync cursor drift. Recover by forcing re-intersect.
			ls.config.Logger.Warn(
				"rollback point not found locally, triggering chainsync re-sync",
				"component",
				"ledger",
				"slot",
				e.Point.Slot,
				"hash",
				hex.EncodeToString(e.Point.Hash),
				"connection_id",
				e.ConnectionId.String(),
			)
			// The per-connection loop detector cannot catch this: the
			// reset below wipes rollbackHistory and the resync forces a
			// fresh connection, so its counter never accumulates. Track
			// the point itself so a persistently un-crossable rollback
			// surfaces as an operator error + metric.
			ls.reportUnrecoverableRollbackIfStuck(
				e.Point,
				event.ChainsyncResyncReasonRollbackNotFound,
				e.ConnectionId,
			)
			ls.resetChainsyncResyncState(pending)
			ls.setChainsyncState(SyncingChainsyncState)
			pending.add(
				ls.config.EventBus,
				event.ChainsyncResyncEventType,
				event.NewEvent(
					event.ChainsyncResyncEventType,
					event.ChainsyncResyncEvent{
						ConnectionId: e.ConnectionId,
						Reason:       event.ChainsyncResyncReasonRollbackNotFound,
					},
				),
			)
			return nil
		}
		if rollbackRefusedAsTooDeep(err) {
			reconciled, reconcileErr := ls.reconcileLivePrimaryChainLedgerDivergence(
				"chainsync rollback exceeds security parameter K",
				e.ConnectionId,
			)
			if reconcileErr != nil {
				if errors.Is(reconcileErr, ErrRollbackExceedsMithrilBoundary) {
					// The common ancestor reconciliation found sits at
					// or below the Mithril boundary: the same
					// rejection a direct rollback attempt hits above,
					// just discovered one level deeper. Route it
					// through the identical classified resync instead
					// of propagating a generic reconciliation error
					// the caller's over-K fallthrough below is not
					// equipped to interpret.
					return ls.handleMithrilBoundaryRollback(e, pending)
				}

				// If reconciliation failed for another reason, then reset
				// the resync state, so that the selected connection, queued
				// headers and fork candidates do not outlive a primary
				// chain the reconciliation may already have truncated.
				ls.resetChainsyncResyncState(pending)

				return fmt.Errorf(
					"reconcile primary chain and ledger after over-K rollback: %w",
					reconcileErr,
				)
			}
			if reconciled {
				ls.resetChainsyncResyncState(pending)
				ls.setChainsyncState(SyncingChainsyncState)
				return nil
			}
			// A peer whose advertised tip is a strict ancestor of
			// ours holds a prefix of our chain: it is behind, not
			// forked, and the over-K depth is only our intersect
			// ladder's granularity (see
			// chainsyncPeerBehindOnOurChain). Keep it attached and
			// unselected until it catches up instead of rejecting,
			// denying and escalating it — with a single configured
			// upstream, evicting it is a self-inflicted outage.
			if depth, behind := ls.chainsyncPeerBehindOnOurChain(
				e,
			); behind {
				ls.noteChainsyncPeerBehind(
					e,
					depth,
					"rollback exceeds security parameter K",
				)
				// No rollback occurred, so we are still syncing.
				ls.setChainsyncState(SyncingChainsyncState)
				return nil
			}
			// The peer's chain has diverged beyond K blocks from
			// ours. This is a security violation — we must not
			// follow a chain that requires rolling back more than
			// K blocks. Trigger a chainsync re-sync so the peer
			// governance can reconnect and negotiate a fresh
			// intersection rather than waiting for a protocol
			// timeout.
			ls.config.Logger.Error(
				"chainsync rollback exceeds security "+
					"parameter K, rejecting peer chain",
				"component", "ledger",
				"slot", e.Point.Slot,
				"hash", hex.EncodeToString(e.Point.Hash),
				"connection_id", e.ConnectionId.String(),
			)
			ls.reportUnrecoverableRollbackIfStuck(
				e.Point,
				event.ChainsyncResyncReasonRollbackExceedsK,
				e.ConnectionId,
			)
			// Restore state: no rollback actually occurred, so
			// we are still syncing. Leaving RollbackChainsyncState
			// would cause a spurious "switched to fork" log and
			// fork metric increment on the next block header.
			ls.setChainsyncState(SyncingChainsyncState)
			pending.add(
				ls.config.EventBus,
				event.ChainsyncResyncEventType,
				event.NewEvent(
					event.ChainsyncResyncEventType,
					event.ChainsyncResyncEvent{
						ConnectionId: e.ConnectionId,
						Reason:       event.ChainsyncResyncReasonRollbackExceedsK,
					},
				),
			)
			return nil
		}
		if errors.Is(err, ErrRollbackExceedsMithrilBoundary) {
			return ls.handleMithrilBoundaryRollback(e, pending)
		}
		if errors.Is(err, ErrRollbackBelowUtxoJournal) {
			// A peer whose tip is a strict ancestor of our primary chain is
			// merely behind. Keep it attached and unselected rather than
			// forcing a fresh intersection for a rollback we cannot cross.
			if depth, behind := ls.chainsyncPeerBehindOnOurChain(e); behind {
				ls.noteChainsyncPeerBehind(
					e,
					depth,
					"rollback below the live UTxO set journal",
				)
				ls.setChainsyncState(SyncingChainsyncState)
				return nil
			}
			// The live UTxO set's journal does not reach the target, so it
			// is not crossable. That is a peer
			// divergence this node cannot follow, not a local fault: refuse it
			// and ask for a fresh intersection, exactly as the Mithril
			// boundary does. Returning the error instead would reach
			// handleEventChainsync's fatal path and terminate the node on a
			// rollback a peer chose.
			// The tracker runs first so the log level below reuses its cached
			// membership result. A target on our own chain (origin included)
			// means the peer is behind or forked, so it is not a local fault
			// worth ERROR.
			ls.reportUnrecoverableRollbackIfStuck(
				e.Point,
				event.ChainsyncResyncReasonRollbackBelowUtxoSetJournal,
				e.ConnectionId,
			)
			logRejection := ls.config.Logger.Error
			if ls.rollbackTargetOnLocalChain(e.Point) {
				logRejection = ls.config.Logger.Warn
			}
			logRejection(
				"chainsync rollback is below the live UTxO set journal, rejecting peer chain",
				"component",
				"ledger",
				"slot",
				e.Point.Slot,
				"hash",
				hex.EncodeToString(e.Point.Hash),
				"connection_id",
				e.ConnectionId.String(),
				"error",
				err,
			)
			ls.resetChainsyncResyncState(pending)
			ls.setChainsyncState(SyncingChainsyncState)
			pending.add(
				ls.config.EventBus,
				event.ChainsyncResyncEventType,
				event.NewEvent(
					event.ChainsyncResyncEventType,
					event.ChainsyncResyncEvent{
						ConnectionId: e.ConnectionId,
						Reason: event.
							ChainsyncResyncReasonRollbackBelowUtxoSetJournal,
					},
				),
			)
			return nil
		}
		return fmt.Errorf("chain rollback failed: %w", err)
	}
	// The rollback applied: we crossed to the peer's point, so any prior
	// un-crossable-rollback tracking is stale. Clear it so a later,
	// unrelated divergence starts counting from zero.
	ls.clearUnrecoverableRollbacks()
	// Counted here, after the apply succeeded, so refused, deferred and
	// no-op rollbacks never inflate it. The handler compares no candidate
	// chain, so this is the only signal that a peer moved our chain. The
	// depth is the block count the chain removed under its own lock; tip
	// samples taken around the rollback would race concurrent blockfetch adds.
	ls.metrics.observePeerRollbackApplied(depth)
	// Crossing to the point is forward progress toward the peer's chain, so
	// drop this point's per-connection loop-detector records too. A rollback
	// we actually applied must not count toward the repeat-loop threshold on
	// a later, legitimate rollback to the same fork point; leaving the
	// records accumulates crossable rollbacks until the loop detector
	// suppresses one, wedging the node in a reconnect loop behind a
	// legitimately advancing peer.
	ls.clearRollbackHistoryForPoint(e.Point)
	return nil
}

// rollbackIsAppliable reports whether rollbackChainAndStateDeferredDepthIf(point) would
// succeed right now, without mutating any state. It mirrors the pre-checks
// rollbackChainAndStateDeferredDepthIf relies on for its block-not-found / exceeds-K /
// exceeds-Mithril / below-journal failures: the point must sit at or above
// the Mithril trust anchor and at or above the live UTxO set's journal floor, and
// the chain must be able to roll back to it (target block present and within
// the security parameter K, verified via chain.ValidateRollback).
//
// The loop detector uses this to decide whether a repeated rollback is a
// crossable point that must be applied rather than a genuinely
// un-crossable loop to break.
//
// Callers must hold chainsyncMutex.
func (ls *LedgerState) rollbackIsAppliable(point ocommon.Point) bool {
	if ls.chain == nil {
		return false
	}
	ls.RLock()
	currentTip := ls.currentTip
	ls.RUnlock()
	resolved, err := ls.resolveRollbackTarget(
		ls.lifecycleContext(),
		point,
		currentTip,
	)
	if err != nil {
		return false
	}
	mithrilLedgerSlot := ls.mithrilLedgerSlotSnapshot()
	if mithrilLedgerSlot > 0 && resolved.Slot < mithrilLedgerSlot {
		return false
	}
	// A target below the live UTxO set's journal is not crossable either:
	// rollbackChainAndStateDeferredDepthIf refuses it, as it does when the journal
	// floor cannot be read.
	belowJournal, err := ls.rollbackBelowUtxoSetJournal(resolved)
	if err != nil || belowJournal {
		return false
	}
	return ls.chain.ValidateRollback(ls.lifecycleContext(), point) == nil
}

// clearRollbackHistoryForPoint removes per-connection loop-detector records
// for a rollback point the node has successfully applied. A crossable rollback
// we actually crossed made forward progress toward the peer's chain, so it
// must not count toward the repeat-loop threshold that breaks pathological
// loops. Rollbacks the node genuinely cannot cross never reach this path and
// are tracked separately by the survives-reset unrecoverableRollbacks map.
//
// Callers must hold chainsyncMutex.
func (ls *LedgerState) clearRollbackHistoryForPoint(point ocommon.Point) {
	ls.rollbackHistoryMu.Lock()
	defer ls.rollbackHistoryMu.Unlock()
	filtered := ls.rollbackHistory[:0]
	for _, r := range ls.rollbackHistory {
		if pointMatches(r.point, point) {
			continue
		}
		filtered = append(filtered, r)
	}
	ls.rollbackHistory = filtered
	for key := range ls.rollbackCounts {
		if key.slot == point.Slot && key.hash == string(point.Hash) {
			delete(ls.rollbackCounts, key)
		}
	}
}

// resetChainsyncResyncState clears chainsync-local recovery state before a
// re-sync. It mutates rollbackHistory, headerMismatchCounts, and queued
// chain/blockfetch state by calling chain.ClearHeaders and
// blockfetchRequestRangeCleanup (while holding chainsyncBlockfetchMutex).
// Callers must hold chainsyncMutex before invoking this method to avoid races
// with other chainsync operations.
func (ls *LedgerState) resetChainsyncResyncState(
	pending *pendingPublishes,
) {
	ls.clearRollbackHistory()
	ls.clearHeaderMismatches()
	ls.chainsyncBlockfetchMutex.Lock()
	// The selection is guarded by chainsyncBlockfetchMutex like every other
	// field cleared here: startQueuedBlockfetchOnLocked compares it across
	// the request it sends outside the lock.
	ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
	// clearQueuedHeaders mutates headerPipelineConnId, which every other
	// mutator guards with chainsyncBlockfetchMutex -- moved inside this
	// lock (rather than called before it, as this used to) to close that
	// gap. bufferedHeaderEvents has its own lock; see bufferedHeaderMutex.
	ls.bufferedHeaderMutex.Lock()
	var buffered []ChainsyncEvent
	for _, events := range ls.bufferedHeaderEvents {
		buffered = append(buffered, events...)
	}
	ls.bufferedHeaderEvents = nil
	ls.bufferedHeaderMutex.Unlock()
	ls.clearQueuedHeaders()
	ls.discardForkCandidateLocked()
	ls.discardForkCandidateWorkersLocked(nil)
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.chainsyncBlockfetchMutex.Unlock()
	ls.rejectBufferedHeaderEvents(buffered, pending)
}

func pointMatches(a, b ocommon.Point) bool {
	return a.Slot == b.Slot && bytes.Equal(a.Hash, b.Hash)
}

func observedHeaderTip(e ChainsyncEvent) ochainsync.Tip {
	if e.BlockHeader == nil {
		return e.Tip
	}
	return ochainsync.Tip{
		Point:       e.Point,
		BlockNumber: e.BlockHeader.BlockNumber(),
	}
}

// LocalTipPraosView returns the Praos tiebreaker view of the header of the
// block at tip, and false when the ledger is nil or the block cannot be read
// or decoded. A Byron block yields true with a view carrying only its block
// kind.
func (ls *LedgerState) LocalTipPraosView(
	tip ochainsync.Tip,
) (praos.PraosTiebreakerView, bool) {
	if ls == nil {
		return praos.PraosTiebreakerView{}, false
	}
	return ls.localTipPraosViewOK(ls.lifecycleContext(), tip)
}

func (ls *LedgerState) localTipPraosView(ctx context.Context,
	localTip ochainsync.Tip,
) praos.PraosTiebreakerView {
	view, _ := ls.localTipPraosViewOK(ctx, localTip)
	return view
}

func (ls *LedgerState) localTipPraosViewOK(ctx context.Context,
	localTip ochainsync.Tip,
) (praos.PraosTiebreakerView, bool) {
	if ls == nil || ls.db == nil || len(localTip.Point.Hash) == 0 {
		return praos.PraosTiebreakerView{}, false
	}
	if ctx != nil && ctx.Err() != nil {
		return praos.PraosTiebreakerView{}, false
	}
	snapshot := ls.tip.Load()
	withdrawals := ls.chain.BlockWithdrawalGeneration()
	if cached := ls.localTipPraosViewCache.Load(); cached != nil {
		if cached.newest.matches(snapshot, withdrawals, localTip.Point.Hash) {
			return cloneLocalTipPraosView(cached.newest.view), true
		}
		if cached.previous.matches(snapshot, withdrawals, localTip.Point.Hash) {
			return cloneLocalTipPraosView(cached.previous.view), true
		}
	}
	block, err := database.BlockByHash(
		ctx,
		ls.db,
		localTip.Point.Hash,
	)
	if err != nil {
		if ls.config.Logger != nil {
			ls.config.Logger.Debug(
				"local tip Praos view unavailable: block lookup failed",
				"component", "ledger",
				"slot", localTip.Point.Slot,
				"hash", hex.EncodeToString(localTip.Point.Hash),
				"error", err,
			)
		}
		return praos.PraosTiebreakerView{}, false
	}
	decoded, err := block.Decode()
	if err != nil {
		if ls.config.Logger != nil {
			ls.config.Logger.Debug(
				"local tip Praos view unavailable: block decode failed",
				"component", "ledger",
				"slot", localTip.Point.Slot,
				"hash", hex.EncodeToString(localTip.Point.Hash),
				"error", err,
			)
		}
		return praos.PraosTiebreakerView{}, false
	}
	if decoded == nil {
		return praos.PraosTiebreakerView{}, false
	}
	view, _ := praos.GetPraosTiebreakerView(decoded.Header())
	entry := localTipPraosViewCacheEntry{
		snapshot:    snapshot,
		withdrawals: withdrawals,
		hash:        bytes.Clone(localTip.Point.Hash),
		view:        cloneLocalTipPraosView(view),
	}
	next := &localTipPraosViewCache{newest: entry}
	if cached := ls.localTipPraosViewCache.Load(); cached != nil &&
		cached.newest.snapshot == snapshot &&
		cached.newest.withdrawals == withdrawals {
		next.previous = cached.newest
	}
	ls.localTipPraosViewCache.Store(next)
	return view, true
}

func (entry localTipPraosViewCacheEntry) matches(
	snapshot *tipSnapshot,
	withdrawals uint64,
	hash []byte,
) bool {
	return len(entry.hash) != 0 && entry.snapshot == snapshot &&
		entry.withdrawals == withdrawals &&
		bytes.Equal(entry.hash, hash)
}

func cloneLocalTipPraosView(
	view praos.PraosTiebreakerView,
) praos.PraosTiebreakerView {
	view.Issuer = bytes.Clone(view.Issuer)
	view.TieBreakVRF = bytes.Clone(view.TieBreakVRF)
	return view
}

func (ls *LedgerState) incomingHeaderTipComparison(
	e ChainsyncEvent,
	localTip ochainsync.Tip,
) (
	praos.ChainComparisonResult,
	praos.PraosTiebreakerView,
	praos.PraosTiebreakerView,
) {
	observedTip := observedHeaderTip(e)
	incomingView, _ := praos.GetPraosTiebreakerView(e.BlockHeader)
	localView := ls.localTipPraosView(ls.lifecycleContext(), localTip)
	return ls.compareConsensusTips(
		observedTip,
		localTip,
		incomingView,
		localView,
	), incomingView, localView
}

func (ls *LedgerState) earlierHeaderCanBeatLocalTip(
	e ChainsyncEvent,
	localTip ochainsync.Tip,
) bool {
	observedTip := observedHeaderTip(e)
	incomingView, _ := praos.GetPraosTiebreakerView(e.BlockHeader)
	return ls.compareConsensusTips(
		observedTip,
		localTip,
		incomingView,
		ls.localTipPraosView(ls.lifecycleContext(), localTip),
	) == praos.ChainABetter
}

type LocalRollbackRecoveryResult struct {
	Recovered           bool
	SkipConnectionClose bool
	PrimaryChainTipSlot uint64
}

func peerHeaderHistoryPathFromCache(
	steps []peerHeaderHistoryPathStep,
	cache map[string]peerHeaderHistoryPathCacheEntry,
	cachedKey string,
	cachedDistance int,
) ([]ChainsyncEvent, bool) {
	pathReversed := make(
		[]ChainsyncEvent,
		0,
		len(steps)+cachedDistance,
	)
	for _, step := range steps {
		pathReversed = append(pathReversed, step.event)
	}
	key := cachedKey
	for remaining := cachedDistance; remaining > 0; remaining-- {
		entry, ok := cache[key]
		if !ok || !entry.ok || !entry.hasRecord ||
			entry.distance != remaining {
			return nil, false
		}
		pathReversed = append(pathReversed, entry.event)
		key = entry.nextHash
	}
	slices.Reverse(pathReversed)
	return pathReversed, true
}

func cachePeerHeaderHistoryPath(
	steps []peerHeaderHistoryPathStep,
	cache map[string]peerHeaderHistoryPathCacheEntry,
	ancestor ocommon.Point,
	suffixDistance int,
) {
	for i, step := range steps {
		cache[step.key] = peerHeaderHistoryPathCacheEntry{
			ancestor:  ancestor,
			distance:  len(steps) - i + suffixDistance,
			hasRecord: true,
			ok:        true,
			event:     step.event,
			nextHash:  step.nextHash,
		}
	}
}

// cachePeerHeaderHistoryDepthExhausted retains links from a walk that reached
// the depth bound without treating them as unavailable. A later, shorter
// suffix can reuse the links while the loop still charges each one against its
// own depth bound.
func cachePeerHeaderHistoryDepthExhausted(
	steps []peerHeaderHistoryPathStep,
	cache map[string]peerHeaderHistoryPathCacheEntry,
) {
	for _, step := range steps {
		cache[step.key] = peerHeaderHistoryPathCacheEntry{
			hasRecord:      true,
			ok:             true,
			depthExhausted: true,
			event:          step.event,
			nextHash:       step.nextHash,
		}
	}
}

func markPeerHeaderHistoryPathUnavailable(
	steps []peerHeaderHistoryPathStep,
	cache map[string]peerHeaderHistoryPathCacheEntry,
	key string,
) {
	cache[key] = peerHeaderHistoryPathCacheEntry{}
	for _, step := range steps {
		cache[step.key] = peerHeaderHistoryPathCacheEntry{}
	}
}

// findPeerForkPathCached resolves one retained history walk and memoizes each
// visited link. Rollback recovery may try every retained suffix head when the
// requested point is absent; sharing these links keeps that fallback linear in
// the retained history instead of repeatedly walking the same suffix while
// chainsyncMutex is held.
func (ls *LedgerState) findPeerForkPathCached(
	ctx context.Context,
	e ChainsyncEvent,
	initialPrevHash []byte,
	expectedAncestor ocommon.Point,
	history *peerHeaderChain,
	cache map[string]peerHeaderHistoryPathCacheEntry,
) (*ocommon.Point, []ChainsyncEvent, error) {
	if len(initialPrevHash) == 0 {
		return nil, nil, nil
	}
	prevHash := append([]byte(nil), initialPrevHash...)
	steps := make([]peerHeaderHistoryPathStep, 0)
	visited := make(map[string]struct{})
	limit := ls.peerHeaderHistoryLimit()
	if history != nil {
		limit = max(limit, len(history.order))
	}
	for depth := 0; depth < limit && len(prevHash) > 0; depth++ {
		key := hex.EncodeToString(prevHash)
		if _, seen := visited[key]; seen {
			markPeerHeaderHistoryPathUnavailable(steps, cache, key)
			return nil, nil, nil
		}
		visited[key] = struct{}{}
		if entry, ok := cache[key]; ok {
			if entry.depthExhausted {
				if !entry.ok || !entry.hasRecord {
					markPeerHeaderHistoryPathUnavailable(steps, cache, key)
					return nil, nil, nil
				}
				nextHash, err := hex.DecodeString(entry.nextHash)
				if err != nil {
					markPeerHeaderHistoryPathUnavailable(steps, cache, key)
					return nil, nil, fmt.Errorf(
						"decode cached peer header hash %q: %w",
						entry.nextHash,
						err,
					)
				}
				steps = append(steps, peerHeaderHistoryPathStep{
					event:    entry.event,
					key:      key,
					nextHash: entry.nextHash,
				})
				prevHash = nextHash
				continue
			}
			if !entry.ok || !entry.hasRecord || entry.distance <= 0 {
				markPeerHeaderHistoryPathUnavailable(steps, cache, key)
				return nil, nil, nil
			}
			cachePeerHeaderHistoryPath(
				steps,
				cache,
				entry.ancestor,
				entry.distance,
			)
			if len(steps)+entry.distance >= limit {
				return nil, nil, nil
			}
			if !pointMatches(entry.ancestor, expectedAncestor) {
				return &entry.ancestor, nil, nil
			}
			path, ok := peerHeaderHistoryPathFromCache(
				steps,
				cache,
				key,
				entry.distance,
			)
			if !ok {
				markPeerHeaderHistoryPathUnavailable(steps, cache, key)
				return nil, nil, nil
			}
			return &entry.ancestor, path, nil
		}

		var (
			ancestorBlock models.Block
			err           error
		)
		atOrigin := isOriginHash(prevHash)
		if !atOrigin {
			ancestorBlock, err = ls.blockByHash(ctx, prevHash)
		}
		switch {
		case atOrigin ||
			(err == nil && ancestorBlock.Slot <= expectedAncestor.Slot):
			// Origin leaves ancestorBlock zero, which is the origin point.
			ancestor := ocommon.NewPoint(ancestorBlock.Slot, ancestorBlock.Hash)
			cachePeerHeaderHistoryPath(steps, cache, ancestor, 0)
			if !pointMatches(ancestor, expectedAncestor) {
				return &ancestor, nil, nil
			}
			pathReversed := make([]ChainsyncEvent, 0, len(steps))
			for _, step := range steps {
				pathReversed = append(pathReversed, step.event)
			}
			slices.Reverse(pathReversed)
			return &ancestor, pathReversed, nil
		case err == nil:
			// An ancestor of two chains is at or before both tips, so a
			// hash-index hit past the local tip is not reachable and must be
			// treated as unresolved -- and never cached, or every hop that
			// led here would be memoized as resolving to it.
		case !errors.Is(err, models.ErrBlockNotFound):
			return nil, nil, fmt.Errorf(
				"lookup ancestor hash %x: %w",
				prevHash,
				err,
			)
		}

		var (
			record peerHeaderRecord
			found  bool
		)
		if history != nil {
			record, found = history.byHash[key]
		}
		if !found && ls.config.PeerHeaderLookupFunc != nil {
			lookupEvent, lookupPrevHash, ok := ls.config.PeerHeaderLookupFunc(
				e.ConnectionId,
				prevHash,
			)
			if ok {
				record = peerHeaderRecord{
					event:    lookupEvent,
					prevHash: lookupPrevHash,
				}
				found = true
			}
		}
		if !found {
			markPeerHeaderHistoryPathUnavailable(steps, cache, key)
			return nil, nil, nil
		}
		recordEvent, ok := record.chainsyncEvent()
		if !ok {
			markPeerHeaderHistoryPathUnavailable(steps, cache, key)
			return nil, nil, nil
		}
		recordPrev := append([]byte(nil), record.prevHash...)
		steps = append(steps, peerHeaderHistoryPathStep{
			event:    recordEvent,
			key:      key,
			nextHash: hex.EncodeToString(recordPrev),
		})
		prevHash = recordPrev
	}
	cachePeerHeaderHistoryDepthExhausted(steps, cache)
	return nil, nil, nil
}

func (ls *LedgerState) recoverPeerHeaderHistoryFromPointLocked(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) (int, error) {
	history := ls.peerHeaderHistorySnapshot(connIdKey(connId))
	if history == nil || len(history.order) == 0 {
		return 0, nil
	}
	pathCache := make(map[string]peerHeaderHistoryPathCacheEntry,
		len(history.order))
	// Origin shares slot 0 with a chain's first block, which is above it.
	fromOrigin := point.Slot == 0 && len(point.Hash) == 0
	for _, v := range slices.Backward(history.order) {
		record, ok := history.byHash[v]
		if !ok {
			continue
		}
		recordEvent, ok := record.chainsyncEvent()
		if !ok || (!fromOrigin && recordEvent.Point.Slot <= point.Slot) {
			continue
		}
		ancestorPoint, forkPath, err := ls.findPeerForkPathCached(
			ctx,
			recordEvent,
			record.prevHash,
			point,
			history,
			pathCache,
		)
		if err != nil {
			return 0, err
		}
		if ancestorPoint == nil || !pointMatches(*ancestorPoint, point) {
			continue
		}
		forkPath = append(forkPath, recordEvent)
		// Anything at or below the chain's current header tip is already
		// applied. Without this guard, a forkPath entry whose hash equals
		// the header tip causes AddBlockHeader to fail the prev-hash
		// check (header tip's prev != header tip), which aborts recovery
		// and breaks the chainsync session permanently. Use the larger
		// of the rollback point and the live header tip so concurrent
		// progress past `point` does not regress recovery.
		headerTip := ls.chain.HeaderTip().Point
		cutoffSlot := max(point.Slot, headerTip.Slot)
		// A header tip still at origin holds no slot-0 block.
		tipAtOrigin := headerTip.Slot == 0 && len(headerTip.Hash) == 0
		added := 0
		for _, evt := range forkPath {
			if !tipAtOrigin && evt.Point.Slot <= cutoffSlot {
				continue
			}
			release, current := ls.PinHeaderCryptoVerificationGeneration(
				evt.HeaderCryptoVerificationGeneration,
			)
			if !current {
				// A rollback invalidates the proof's generation even when the
				// retained header remains valid against the restored state.
				generation, err := ls.validatePeerChainSelectionHeaderCryptoWithGeneration(
					ctx,
					connId,
					evt.BlockHeader,
				)
				if err != nil {
					ls.chainsyncBlockfetchMutex.Lock()
					ls.clearQueuedHeaders()
					ls.chainsyncBlockfetchMutex.Unlock()
					return 0, err
				}
				evt.HeaderCryptoVerificationGeneration = generation
				release, current = ls.PinHeaderCryptoVerificationGeneration(
					generation,
				)
			}
			if !current {
				ls.chainsyncBlockfetchMutex.Lock()
				ls.clearQueuedHeaders()
				ls.chainsyncBlockfetchMutex.Unlock()
				return 0, nil
			}
			err := ls.chain.AddBlockHeaderWithCryptoVerificationGeneration(
				ctx,
				evt.BlockHeader,
				evt.HeaderCryptoVerificationGeneration,
			)
			release()
			if err != nil {
				// clearQueuedHeaders (and the headerPipelineConnId write
				// below) mutate a field every other mutator guards with
				// chainsyncBlockfetchMutex -- take it here too, scoped
				// tightly around just these writes.
				ls.chainsyncBlockfetchMutex.Lock()
				ls.clearQueuedHeaders()
				ls.chainsyncBlockfetchMutex.Unlock()
				return 0, err
			}
			added++
		}
		if added == 0 {
			continue
		}
		ls.chainsyncBlockfetchMutex.Lock()
		ls.headerPipelineConnId = connId
		ls.setSelectedBlockfetchConnId(connId)
		ls.chainsyncBlockfetchMutex.Unlock()
		return ls.chain.HeaderCount(), nil
	}
	return 0, nil
}

// RecoverAfterLocalRollback resets chainsync-local queued state after a ledger
// rollback, then replays any peer-local header history that still fits the new
// tip. This keeps rollback recovery local to the node instead of re-entering
// FindIntersect on live ChainSync sessions. The result reports whether peer
// history was replayed and whether to keep connections open because ingest is
// held or the primary chain tip has moved past the completed rollback point.
func (ls *LedgerState) RecoverAfterLocalRollback(
	ctx context.Context,
	connIds []ouroboros.ConnectionId,
	point ocommon.Point,
) LocalRollbackRecoveryResult {
	var pending pendingPublishes
	defer pending.flush()
	// Header-queue mutations enqueue their chain.header events on the
	// chain-level sequencer; register the drain so they are published once
	// the mutex is released. Idempotent per chain, and a missed drain only
	// delays delivery -- the sequencer is FIFO, so order is never lost.
	pending.drainChain(ls.chain)
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()

	// The hold sets its flag before taking chainsyncMutex to discard the
	// pipeline. The resync subscriber may already have passed its own check.
	if ls.NetworkIngestHeld() {
		return LocalRollbackRecoveryResult{SkipConnectionClose: true}
	}
	if ls.chain == nil {
		return LocalRollbackRecoveryResult{}
	}
	ls.RLock()
	lastLocalRollbackSeq := ls.lastLocalRollbackSeq.Load()
	lastLocalRollbackPoint := ls.lastLocalRollbackPoint
	ls.RUnlock()
	if lastLocalRollbackSeq > 0 &&
		pointMatches(lastLocalRollbackPoint, point) {
		if chainTipSlot := ls.PrimaryChainTipSlot(); chainTipSlot > point.Slot {
			return LocalRollbackRecoveryResult{
				SkipConnectionClose: true,
				PrimaryChainTipSlot: chainTipSlot,
			}
		}
	}
	ls.resetChainsyncResyncState(&pending)

	preferredConnIds := make([]ouroboros.ConnectionId, 0, len(connIds)+1)
	seenConnIds := make(map[string]struct{}, len(connIds)+1)
	if ls.config.GetActiveConnectionFunc != nil {
		if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil {
			key := connIdKey(*activeConnId)
			if key != "" {
				preferredConnIds = append(preferredConnIds, *activeConnId)
				seenConnIds[key] = struct{}{}
			}
		}
	}
	for _, connId := range connIds {
		key := connIdKey(connId)
		if key == "" {
			continue
		}
		if _, ok := seenConnIds[key]; ok {
			continue
		}
		preferredConnIds = append(preferredConnIds, connId)
		seenConnIds[key] = struct{}{}
	}

	for _, connId := range preferredConnIds {
		if ls.connectionIngestHeld(connId) {
			continue
		}
		headerCount, err := ls.recoverPeerHeaderHistoryFromPointLocked(
			ctx,
			connId,
			point,
		)
		if err != nil {
			ls.config.Logger.Warn(
				"failed to recover peer header history after local rollback",
				"component", "ledger",
				"connection_id", connId.String(),
				"slot", point.Slot,
				"error", err,
			)
			continue
		}
		if headerCount == 0 {
			continue
		}
		ls.config.Logger.Info(
			"replayed peer header history after local rollback",
			"component", "ledger",
			"connection_id", connId.String(),
			"rollback_slot", point.Slot,
			"header_count", headerCount,
		)
		ls.chainsyncBlockfetchMutex.Lock()
		var startErr error
		if ls.chainsyncBlockfetchReadyChan == nil &&
			!ls.blockfetchContinuationPending {
			startErr = ls.startQueuedBlockfetchLocked(connId, &pending)
			if startErr != nil {
				// Recovery connection may have closed. Retry with
				// the current active best peer before giving up,
				// otherwise the pipeline stalls until restart.
				if ls.config.GetActiveConnectionFunc != nil {
					if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil &&
						!ls.connectionIngestHeld(*activeConnId) &&
						!sameConnectionId(*activeConnId, connId) {
						ls.config.Logger.Info(
							"local rollback recovery connection unavailable, retrying with active best peer",
							"component",
							"ledger",
							"failed_connection_id",
							connId.String(),
							"active_connection_id",
							activeConnId.String(),
							"error",
							startErr,
						)
						// Retarget the selection too, not just this
						// request: nextBlockfetchConnId prefers
						// selectedBlockfetchConnId, so leaving it on the
						// failed recovery connection sends the next batch
						// of a multi-batch replay straight back to it.
						// Matches the fallback in handleEventChainsync.
						ls.setSelectedBlockfetchConnId(*activeConnId)
						startErr = ls.startQueuedBlockfetchLocked(
							*activeConnId,
							&pending,
						)
					}
				}
				if startErr != nil {
					ls.config.Logger.Warn(
						"failed to start blockfetch after local rollback recovery",
						"component",
						"ledger",
						"connection_id",
						connId.String(),
						"error",
						startErr,
					)
				}
			}
		}
		ls.chainsyncBlockfetchMutex.Unlock()
		if startErr != nil {
			// Do not report recovery when the replayed headers could not
			// be fetched. The caller must close these sessions so peer
			// governance can establish a fresh chainsync intersection.
			continue
		}
		return LocalRollbackRecoveryResult{Recovered: true}
	}
	// Every preferred connection failed. Clear the selection rather than
	// leaving it on a connection known not to serve this range, matching what
	// handleEventChainsync does when its own fallbacks are exhausted. Each
	// successful replay reassigns this field before its blockfetch attempt, so
	// nothing downstream currently reads a stale value -- but that makes the
	// invariant depend on every future writer reassigning first, which is not a
	// property worth relying on. The loop above has released
	// chainsyncBlockfetchMutex, which guards the selection.
	ls.chainsyncBlockfetchMutex.Lock()
	ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
	ls.chainsyncBlockfetchMutex.Unlock()
	return LocalRollbackRecoveryResult{}
}

func (ls *LedgerState) completeChainsyncHeaderAdmission(
	e ChainsyncEvent,
	pending *pendingPublishes,
	admitted bool,
) {
	queuePeerTipAdmission(pending, e, admitted)
	if !admitted || e.PeerTipUpdate == nil || ls.config.EventBus == nil {
		return
	}
	update := *e.PeerTipUpdate
	update.Admitted = true
	pending.add(
		ls.config.EventBus,
		chainselection.PeerTipUpdateEventType,
		event.NewEvent(chainselection.PeerTipUpdateEventType, update),
	)
}

func (ls *LedgerState) invalidateChainsyncHeaderAdmission(
	e ChainsyncEvent,
) pendingPublishes {
	var pending pendingPublishes
	pending.drainChain(ls.chain)
	ls.chainsyncMutex.Lock()
	ls.removePeerHeaderHistoryFrom(connIdKey(e.ConnectionId), e.Point)
	ls.bufferedHeaderMutex.Lock()
	for _, events := range ls.bufferedHeaderEvents {
		for _, buffered := range events {
			ls.removePeerHeaderHistoryFrom(
				connIdKey(buffered.ConnectionId),
				buffered.Point,
			)
		}
	}
	ls.bufferedHeaderMutex.Unlock()
	ls.resetChainsyncResyncState(&pending)
	ls.requestChainsyncResync(
		e.ConnectionId,
		event.ChainsyncResyncReasonHeaderAuthorizationChanged,
		&pending,
	)
	queuePeerHeaderHistoryInvalidation(&pending, e)
	ls.chainsyncMutex.Unlock()
	return pending
}

func queuePeerTipAdmission(
	pending *pendingPublishes,
	e ChainsyncEvent,
	admitted bool,
) {
	if e.PeerTipAdmission == nil {
		return
	}
	pending.addAfterUnlock(func() {
		e.PeerTipAdmission(admitted)
	})
}

// clearChainsyncHeaderAuthorization queues a header whose producer
// authorization cannot be confirmed now, as pre-authorization ledger admission
// did: block-fetch verifies its body before application, and an unauthorized
// header that does not fit the queue still cannot clear it or roll back
// canonical state. Withholding it instead deadlocks sync whenever only applying
// queued blocks can make its authorization verifiable, as at the Byron->Shelley
// boundary.
//
// The update is cleared in place, never replaced by a copy: the ingress
// owner's PeerTipAdmission callback commits the update it shares with this
// event, and a copy would leave it committing the stale generation as if the
// ledger still held that generation's pin.
func clearChainsyncHeaderAuthorization(e *ChainsyncEvent) {
	e.HeaderCryptoVerificationGeneration = 0
	if e.PeerTipUpdate != nil {
		e.PeerTipUpdate.HeaderCryptoVerificationGeneration = 0
	}
}

func queuePeerHeaderHistoryInvalidation(
	pending *pendingPublishes,
	e ChainsyncEvent,
) {
	if e.InvalidatePeerHeaderHistory == nil {
		return
	}
	pending.addAfterUnlock(e.InvalidatePeerHeaderHistory)
}

// pinChainsyncHeaderVerdict pins generation for admitting e, verifying the
// header again when the verdict expired first. It returns a nil release and a
// nil error when no verdict could be pinned, and an error, after queueing the
// connection for recycling, when the header fails verification again: a
// verdict that expired says nothing about the header, but a fresh failure is
// the same rejection as the first verification's.
//
// With no verdict pinned, the header is queued without producer authorization
// and zero is returned, as for a verdict that had expired before admission
// began: a block publication waiting on the pin's lock expires the verdict
// between the currency check and the pin, and one under way defers the second
// verification. Withholding the header would leave a hole in the connection's
// headers: the next one does not fit the queue, which is then discarded and
// the peer re-intersected. Only a header that mustAuthorize and cannot be
// verified again is withheld, and the expired generation is returned.
func (ls *LedgerState) pinChainsyncHeaderVerdict(
	e ChainsyncEvent,
	pending *pendingPublishes,
	generation uint64,
	reverify func() (uint64, error),
	mustAuthorize bool,
) (uint64, func(), error) {
	pinned, release, err := ls.pinHeaderVerdict(generation, reverify)
	if err != nil && !IsHeaderVerificationDeferred(err) {
		return 0, nil, ls.rejectChainsyncHeaderVerification(e, pending, err)
	}
	if release == nil && (!mustAuthorize || reverify != nil) {
		ls.config.Logger.Debug(
			"queueing chainsync header without producer authorization after it expired before admission",
			"component", "ledger",
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
		)
		return 0, nil, nil
	}
	if release == nil {
		ls.config.Logger.Debug(
			"withholding chainsync header after producer authorization changed before admission",
			"component", "ledger",
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
		)
		return generation, nil, nil
	}
	return pinned, release, nil
}

// rejectChainsyncHeaderVerification queues a recycle of the connection that
// sent a header failing crypto verification and returns the failure.
func (ls *LedgerState) rejectChainsyncHeaderVerification(
	e ChainsyncEvent,
	pending *pendingPublishes,
	err error,
) error {
	if ls.config.EventBus != nil {
		ls.config.Logger.Warn(
			"recycling connection after header verification failure",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
		)
		pending.add(
			ls.config.EventBus,
			ConnectionRecycleRequestedEventType,
			event.NewEvent(
				ConnectionRecycleRequestedEventType,
				ConnectionRecycleRequestedEvent{
					ConnectionId: e.ConnectionId,
					Reason:       "header_verification_failure",
				},
			),
		)
	}
	return fmt.Errorf("block header crypto verification failed: %w", err)
}

func (ls *LedgerState) handleEventChainsyncBlockHeaderWithPending(
	e ChainsyncEvent,
	pending *pendingPublishes,
) error {
	admissionResolved := false
	// A fork header that is not admitted to our queue can still be the parent
	// of headers that make its chain the better one. Those are verified
	// against it, so it stays in the peer's history.
	keepPeerHeaderHistory := false
	defer func() {
		if !admissionResolved {
			if !keepPeerHeaderHistory {
				if e.peerHeaderHistoryReplay {
					ls.removePeerHeaderHistoryFrom(
						connIdKey(e.ConnectionId),
						e.Point,
					)
				}
				queuePeerHeaderHistoryInvalidation(pending, e)
			}
			ls.completeChainsyncHeaderAdmission(e, pending, false)
		}
	}()
	// Admitting, discarding or fork-replaying a header enqueues the
	// matching chain.header event on the chain-level sequencer under
	// c.mutex; register the drain so it is published once chainsyncMutex is
	// released. Idempotent per chain. See
	// chain.Chain.PublishPendingChainUpdates.
	pending.drainChain(ls.chain)
	// Verify header crypto before accepting it into the header queue.
	// Skip only headers covered by a Mithril snapshot: those slots were
	// verified by the certificate chain during import, and the restored
	// database intentionally does not keep every historical epoch nonce.
	// A missing epoch nonce for any other slot (e.g. Byron->Shelley, where
	// it may not be fully computed yet) defers producer authorization. The
	// header may still be queued for block-fetch, whose body path retries
	// verification before applying it.
	headerCryptoVerificationGeneration := e.HeaderCryptoVerificationGeneration
	producerAuthorizationGeneration := e.HeaderCryptoVerificationGeneration
	headerCryptoVerified := e.BlockHeader != nil &&
		pointMatches(e.Point, ocommon.NewPoint(
			e.BlockHeader.SlotNumber(),
			e.BlockHeader.Hash().Bytes(),
		)) &&
		ls.headerCryptoVerificationGenerationCurrent(
			headerCryptoVerificationGeneration,
		)
	headerValidationRequired, headerTrusted := ls.chainsyncHeaderCryptoPolicy(
		e.Point,
	)
	if headerCryptoVerificationGeneration != 0 &&
		!headerCryptoVerified && !headerTrusted && !headerValidationRequired {
		ls.config.Logger.Debug(
			"queueing chainsync header without producer authorization after it became stale",
			"component", "ledger",
			"slot", e.Point.Slot,
			"hash", hex.EncodeToString(e.Point.Hash),
		)
		headerCryptoVerificationGeneration = 0
		producerAuthorizationGeneration = 0
		clearChainsyncHeaderAuthorization(&e)
	}
	if headerValidationRequired && !headerCryptoVerified {
		var err error
		headerCryptoVerificationGeneration, err = ls.
			ValidateChainSelectionHeaderCryptoWithGeneration(e.BlockHeader)
		switch {
		case err == nil:
			headerCryptoVerified = true
			e.HeaderCryptoVerificationGeneration = headerCryptoVerificationGeneration
			if e.PeerTipUpdate != nil {
				e.PeerTipUpdate.HeaderCryptoVerificationGeneration = headerCryptoVerificationGeneration
			}
			producerAuthorizationGeneration = headerCryptoVerificationGeneration
		case IsHeaderVerificationDeferred(err):
			ls.config.Logger.Debug(
				"queueing chainsync header until producer authorization can be verified",
				"component", "ledger",
				"slot", e.Point.Slot,
				"hash", hex.EncodeToString(e.Point.Hash),
				"error", err,
			)
			headerCryptoVerificationGeneration = 0
			producerAuthorizationGeneration = 0
			clearChainsyncHeaderAuthorization(&e)
		default:
			return ls.rejectChainsyncHeaderVerification(e, pending, err)
		}
	}
	var releaseVerificationGeneration func()
	verificationGenerationReleased := false
	if headerCryptoVerificationGeneration != 0 {
		var reverify func() (uint64, error)
		if headerValidationRequired {
			reverify = func() (uint64, error) {
				return ls.ValidateChainSelectionHeaderCryptoWithGeneration(
					e.BlockHeader,
				)
			}
		}
		pinnedGeneration, release, err := ls.pinChainsyncHeaderVerdict(
			e,
			pending,
			headerCryptoVerificationGeneration,
			reverify,
			headerValidationRequired || headerTrusted,
		)
		if err != nil {
			return err
		}
		if release == nil && pinnedGeneration != 0 {
			return nil
		}
		if release == nil {
			headerCryptoVerified = false
		}
		releaseVerificationGeneration = release
		if pinnedGeneration != headerCryptoVerificationGeneration {
			headerCryptoVerificationGeneration = pinnedGeneration
			producerAuthorizationGeneration = pinnedGeneration
			e.HeaderCryptoVerificationGeneration = pinnedGeneration
			if e.PeerTipUpdate != nil {
				e.PeerTipUpdate.HeaderCryptoVerificationGeneration = pinnedGeneration
			}
		}
		defer func() {
			if releaseVerificationGeneration != nil {
				releaseVerificationGeneration()
			}
		}()
	}
	// The strict verification above may defer while the local applied tip is
	// behind this header. Do not mutate ledger-owned cursor, fork history, or
	// queue state in that case; the ingress owner will re-intersect after a
	// later applied-chain update.
	ls.clearFreshCursorRequestedLocked(e.ConnectionId)
	// Detect connection switch only after strict producer authorization has
	// succeeded, so a deferred candidate cannot mutate pipeline ownership.
	ls.detectConnectionSwitch(pending)

	// A header past the forecast horizon cannot be validated until the
	// applied ledger advances, so it must not join the queue blockfetch
	// drains. Admission holds such headers back; one that still arrives (the
	// horizon moved back after admission, or an event that bypassed it) is
	// re-delivered from a fresh intersection instead. Passing crypto against
	// the local epoch data does not exempt it: a fork is forecast from its
	// intersection, which can end before the tip's horizon does.
	if ls.headerBeyondForecastHorizon(ls.lifecycleContext(), e) {
		ls.config.Logger.Debug(
			"not queueing chainsync header past the forecast horizon",
			"component", "ledger",
			"slot", e.Point.Slot,
			"connection_id", e.ConnectionId.String(),
		)
		ls.requestChainsyncResync(
			e.ConnectionId,
			event.ChainsyncResyncReasonHeaderPastForecastHorizon,
			pending,
		)
		return nil
	}
	ls.recordPeerHeaderHistory(e)
	if ls.shouldBufferHeaderEvent(e, pending) {
		admissionResolved = true
		return nil
	}
	// Allow us to build up a few blockfetch batches worth of headers,
	// but never exceed the chain's actual header queue capacity.
	allowedHeaderCount := ls.allowedQueuedHeaders()
	headerCount := ls.chain.HeaderCount()

	// Add header to chain
	ls.config.Logger.Debug(
		"chainsync header handler entered",
		"component", "ledger",
		"slot", e.Point.Slot,
		"tip_slot", e.Tip.Point.Slot,
		"header_count", headerCount,
		"connection_id", e.ConnectionId.String(),
	)
	err := ls.chainsyncHeaderOriginError(e.BlockHeader)
	if err == nil {
		if headerCryptoVerified {
			err = ls.chain.AddBlockHeaderWithCryptoVerificationGeneration(
				ls.lifecycleContext(),
				e.BlockHeader,
				headerCryptoVerificationGeneration,
			)
		} else {
			err = ls.chain.AddBlockHeader(ls.lifecycleContext(), e.BlockHeader)
		}
	}
	completeAdmitted := func() {
		if releaseVerificationGeneration != nil {
			if verificationGenerationReleased {
				release, current := ls.
					PinHeaderCryptoVerificationGeneration(
						headerCryptoVerificationGeneration,
					)
				if current {
					ls.recordAdmittedHeaderFrontier(e, headerTrusted)
					release()
				}
			} else {
				ls.recordAdmittedHeaderFrontier(e, headerTrusted)
			}
			// The queue mutation is complete. Release before later ledger reads so
			// a snapshot publisher holding the ledger write lock cannot form a
			// lock cycle with this generation pin. The deferred selector callback
			// waits out a local transition and can recover an expired verdict only
			// when the exact header has already been applied.
			releaseVerificationGeneration()
			releaseVerificationGeneration = nil
			if e.PeerTipAdmission != nil {
				admit := e.PeerTipAdmission
				e.PeerTipAdmission = func(admitted bool) {
					if !admitted {
						admit(false)
						return
					}
					release, current := ls.pinSettledHeaderAdmission(
						ls.lifecycleContext(),
						&e,
						headerCryptoVerificationGeneration,
						func() (uint64, error) {
							return ls.ValidatePeerChainSelectionHeaderCryptoWithGeneration(
								e.ConnectionId,
								e.BlockHeader,
							)
						},
					)
					if !current {
						cleanup := ls.invalidateChainsyncHeaderAdmission(e)
						admit(false)
						cleanup.flush()
						return
					}
					defer release()
					admit(true)
				}
			}
		} else {
			ls.recordAdmittedHeaderFrontier(e, headerTrusted)
		}
		if ls.setChainsyncState(SyncingChainsyncState) == RollbackChainsyncState {
			ls.config.Logger.Info(
				fmt.Sprintf(
					"ledger: switched to fork at %d.%s",
					e.Point.Slot,
					hex.EncodeToString(e.Point.Hash),
				),
			)
			ls.metrics.forks.Add(1)
		}
		ls.completeChainsyncHeaderAdmission(e, pending, true)
		admissionResolved = true
	}
	producerAuthorized := headerTrusted || (producerAuthorizationGeneration != 0 &&
		headerCryptoVerified &&
		producerAuthorizationGeneration == headerCryptoVerificationGeneration)
	if headerCryptoVerified {
		headerTrusted = true
	}
	if err != nil {
		if notFitErr, ok := errors.AsType[chain.BlockNotFitChainTipError](err); ok {
			if ls.headerAtOrImmediatelyBeforeTip(e) {
				ls.config.Logger.Debug(
					"ignoring duplicate or reordered roll forward",
					"component", "ledger",
					"slot", e.Point.Slot,
					"connection_id", e.ConnectionId.String(),
				)
				completeAdmitted()
				return nil
			}
			localTip := ls.chain.Tip()
			genesisActive, _ := ls.genesisSelectionState()
			// A header behind the local tip is stale only if the
			// Praos comparison also says it cannot beat the local
			// tip. At equal block number, cardano-node resolves the
			// fork by Praos select view, even when the winning
			// header is at an earlier slot. Without both select
			// views, keep the old stale behavior for earlier-slot
			// headers and let a future observed header prove the
			// advertised tip.
			if e.Point.Slot < localTip.Point.Slot &&
				!genesisActive &&
				!ls.earlierHeaderCanBeatLocalTip(
					e,
					localTip,
				) {
				ls.config.Logger.Debug(
					"ignoring stale roll forward behind local tip",
					"component", "ledger",
					"slot", e.Point.Slot,
					"local_tip_slot", localTip.Point.Slot,
					"block_prev_hash", notFitErr.BlockPrevHash(),
					"chain_tip_hash", notFitErr.TipHash(),
					"connection_id", e.ConnectionId.String(),
				)
				keepPeerHeaderHistory = producerAuthorized
				return nil
			}
			// A header still on the authoritative primary chain is a
			// historical replay, not a competing candidate. Checked after
			// the in-memory discards above because it reads the block
			// store while chainsyncMutex is held.
			if ls.headerAlreadyOnPrimaryChain(e, localTip) {
				ls.config.Logger.Debug(
					"ignoring historical primary-chain roll forward",
					"component", "ledger",
					"slot", e.Point.Slot,
					"local_tip_slot", localTip.Point.Slot,
					"connection_id", e.ConnectionId.String(),
				)
				completeAdmitted()
				return nil
			}
			if !producerAuthorized {
				ls.config.Logger.Debug(
					"retaining deferred fork header without canonical rollback",
					"component", "ledger",
					"slot", e.Point.Slot,
					"connection_id", e.ConnectionId.String(),
				)
				return nil
			}
			// Header doesn't fit current chain tip. Clear stale queued
			// headers so subsequent headers are evaluated against the
			// block tip rather than perpetuating the mismatch.
			//
			// clearQueuedHeaders mutates headerPipelineConnId, which
			// every other mutator guards with chainsyncBlockfetchMutex
			// -- take it here too, scoped tightly around just this call.
			ls.chainsyncBlockfetchMutex.Lock()
			ls.clearQueuedHeaders()
			ls.chainsyncBlockfetchMutex.Unlock()
			// The persistent-fork threshold is per connection: another
			// connection's mismatches must not count toward this one.
			mismatchKey := connIdKey(e.ConnectionId)
			mismatchCount := ls.addHeaderMismatch(mismatchKey)
			ls.config.Logger.Debug(
				"block header does not fit chain tip",
				"component", "ledger",
				"slot", e.Point.Slot,
				"block_prev_hash", notFitErr.BlockPrevHash(),
				"chain_tip_hash", notFitErr.TipHash(),
				"consecutive_mismatches", mismatchCount,
			)
			// The incoming header's prevHash is the block it extends
			// from — the common ancestor. If that block exists on our
			// chain and the peer's chain is ahead, we roll back to
			// the common ancestor so chainsync can continue.
			forkRelease := releaseVerificationGeneration
			if forkRelease != nil {
				forkRelease = func() {
					releaseVerificationGeneration()
					verificationGenerationReleased = true
				}
			}
			var resolved bool
			var resolveErr error
			if forkRelease == nil {
				resolved, resolveErr = ls.tryResolveFork(
					e,
					notFitErr,
					pending,
					headerCryptoVerificationGeneration,
				)
			} else {
				resolved, resolveErr = ls.tryResolveForkPinned(
					e,
					notFitErr,
					pending,
					headerCryptoVerificationGeneration,
					forkRelease,
				)
			}
			if resolveErr != nil {
				ls.undoHeaderMismatch(mismatchKey)
				return fmt.Errorf(
					"failed resolving fork after header mismatch: %w",
					resolveErr,
				)
			}
			if resolved {
				if generation := ls.chain.QueuedHeaderCryptoVerificationGeneration(e.Point); generation != 0 {
					headerCryptoVerificationGeneration = generation
					e.HeaderCryptoVerificationGeneration = generation
					if e.PeerTipUpdate != nil {
						e.PeerTipUpdate.HeaderCryptoVerificationGeneration = generation
					}
				}
				if headerValidationRequired {
					headerTrusted = ls.queuedHeaderCryptoVerdictCurrent(e.Point)
				}
				if pointMatches(ls.chain.HeaderTip().Point, e.Point) {
					completeAdmitted()
				} else {
					keepPeerHeaderHistory = ls.forkCandidateHolds(e.Point)
				}
				return nil
			}
			// Fallback: after several consecutive mismatches where
			// we couldn't find the common ancestor, trigger a
			// chainsync re-sync by closing the connection so the
			// peer governance reconnects and negotiates a fresh
			// intersection.
			if mismatchCount >= headerMismatchResyncThreshold &&
				ls.config.EventBus != nil {
				ls.config.Logger.Info(
					"persistent chain fork detected, triggering chainsync re-sync",
					"component",
					"ledger",
					"connection_id",
					e.ConnectionId.String(),
					"consecutive_mismatches",
					mismatchCount,
				)
				ls.requestChainsyncResync(
					e.ConnectionId,
					event.ChainsyncResyncReasonPersistentFork,
					pending,
				)
				return nil
			}
			keepPeerHeaderHistory = true
			return nil
		}
		if errors.Is(err, chain.ErrHeaderQueueFull) {
			// A full queue rejects every header before the fetch decision
			// below, so if nothing is fetching the queued headers nothing
			// ever will.
			ls.ensureBlockfetchDrainingQueuedHeaders(
				e.ConnectionId,
				event.ChainsyncResyncReasonHeaderQueueFullRestartFailed,
				pending,
			)
		}
		return fmt.Errorf("failed adding chain block header: %w", err)
	}
	// A successful header resets only the connection that delivered it.
	ls.resetHeaderMismatches(connIdKey(e.ConnectionId))
	completeAdmitted()
	// Wait for additional block headers before fetching block bodies if we're
	// far enough out from upstream tip
	// Use security window as slot threshold if available
	headersReady := headerCount + 1
	// Use the primary chain header tip so the slot and block-number gaps reflect
	// fetched-but-unprocessed blocks that are already queued in ls.chain.
	localChainTip := ochainsync.Tip{}
	if ls.chain != nil {
		localChainTip = ls.chain.HeaderTip()
	}
	localTipSlot := localChainTip.Point.Slot
	if minBatchHeaders := blockfetchMinBatchHeaders(
		e.Tip,
		localChainTip,
		allowedHeaderCount,
	); headersReady < minBatchHeaders {
		ls.config.Logger.Debug(
			"accumulating minimum header batch before blockfetch",
			"component", "ledger",
			"slot", e.Point.Slot,
			"tip_slot", e.Tip.Point.Slot,
			"local_tip_slot", localTipSlot,
			"header_count", headersReady,
			"minimum_header_count", minBatchHeaders,
		)
		ls.armQueuedBlockfetchFlush()
		return nil
	}
	slotThreshold := ls.calculateStabilityWindow()
	if e.Point.Slot < e.Tip.Point.Slot &&
		(e.Tip.Point.Slot-e.Point.Slot > slotThreshold) &&
		headersReady < ls.farFromTipHeaderGate(allowedHeaderCount) {
		ls.config.Logger.Debug(
			"accumulating headers (far from tip)",
			"component", "ledger",
			"slot", e.Point.Slot,
			"tip_slot", e.Tip.Point.Slot,
			"threshold", slotThreshold,
			"header_count", headersReady,
		)
		ls.armQueuedBlockfetchFlush()
		return nil
	}
	// We use the blockfetch lock to ensure we aren't starting a batch at the same
	// time as blockfetch starts a new one to avoid deadlocks
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	// Don't start fetch if there's already one in progress
	if ls.chainsyncBlockfetchReadyChan != nil ||
		ls.blockfetchContinuationPending {
		ls.config.Logger.Debug(
			"blockfetch in progress, queuing header",
			"component", "ledger",
			"slot", e.Point.Slot,
			"header_count", ls.chain.HeaderCount(),
		)
		return nil
	}
	// Mark blockfetch as in progress
	ls.setSelectedBlockfetchConnId(e.ConnectionId)
	initialConnId := ls.selectInitialBlockfetchConn(e.ConnectionId)
	ls.config.Logger.Debug(
		"starting blockfetch",
		"component", "ledger",
		"connection_id", initialConnId.String(),
		"header_count", ls.chain.HeaderCount(),
	)
	ls.startQueuedBlockfetchWithFallbackLocked(
		initialConnId,
		e.ConnectionId,
		pending,
	)
	return nil
}

// startQueuedBlockfetchWithFallbackLocked starts blockfetch for the queued
// headers on initialConnId. If that fails it retries on sourceConnId, the
// connection that delivered the headers, and then on the active best peer.
// When every attempt fails it clears the queue and requests a re-sync, since
// leaving the headers queued with nothing fetching them strands them: each
// later header repeats the same failed lookup, and a header held at the
// forecast horizon waits for blocks only this fetch can apply. The caller
// holds chainsyncMutex and chainsyncBlockfetchMutex, and has set
// selectedBlockfetchConnId.
func (ls *LedgerState) startQueuedBlockfetchWithFallbackLocked(
	initialConnId ouroboros.ConnectionId,
	sourceConnId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	err := errors.New("blockfetch connection is awaiting recycle")
	if !ls.blockfetchPeerFailedLocked(initialConnId) {
		err = ls.startQueuedBlockfetchLocked(initialConnId, pending)
	}
	if err == nil {
		return
	}
	// The chosen connection's blockfetch protocol may have shut
	// down. Try the header source connection if it's different;
	// otherwise try the active best peer before giving up.
	if !sameConnectionId(sourceConnId, initialConnId) &&
		!ls.blockfetchPeerFailedLocked(sourceConnId) {
		ls.config.Logger.Warn(
			"blockfetch start failed, retrying on header source connection",
			"component", "ledger",
			"failed_connection_id", initialConnId.String(),
			"retry_connection_id", sourceConnId.String(),
			"error", err,
		)
		if retryErr := ls.startQueuedBlockfetchLocked(sourceConnId, pending); retryErr == nil {
			return
		}
	}
	// Header source also failed (or was the same connection).
	// Try the current active best peer as a last resort before
	// clearing state — otherwise every subsequent header will
	// fail the same stale lookup.
	if ls.config.GetActiveConnectionFunc != nil {
		if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil &&
			!sameConnectionId(*activeConnId, initialConnId) &&
			!sameConnectionId(*activeConnId, sourceConnId) &&
			!ls.blockfetchPeerFailedLocked(*activeConnId) {
			ls.config.Logger.Info(
				"blockfetch connections unavailable, retrying with active best peer",
				"component",
				"ledger",
				"failed_connection_id",
				initialConnId.String(),
				"active_connection_id",
				activeConnId.String(),
				"error",
				err,
			)
			ls.setSelectedBlockfetchConnId(*activeConnId)
			if retryErr := ls.startQueuedBlockfetchLocked(*activeConnId, pending); retryErr == nil {
				return
			}
		}
	}
	// All fallbacks exhausted. Clear stale state so the next
	// header can start a fresh blockfetch attempt.
	ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
	ls.clearQueuedHeaders()
	ls.requestChainsyncResync(
		initialConnId,
		fmt.Sprintf("blockfetch start failed: %v", err),
		pending,
	)
}

// ErrChainsyncHeaderDisconnected is returned by AwaitChainsyncHeaderAdmission
// for a header past the forecast horizon whose predecessor remains neither the
// chain tip, the header tip, nor any header or block the local chain holds
// after queued and in-flight local work has had a chance to advance the chain.
// The connection must then re-intersect from the local chain instead of
// waiting.
var ErrChainsyncHeaderDisconnected = errors.New(
	"chainsync header does not connect to the local chain",
)

// ErrChainsyncHeaderNeedsResync is returned when a forecast-held header
// connects to the local chain but no queued or in-flight blockfetch, and no
// stored block the ledger has yet to apply, can publish state that advances
// the forecast horizon. Re-intersection makes the peer replay from the local
// chain; this is not a peer fault.
var ErrChainsyncHeaderNeedsResync = errors.New(
	"chainsync header forecast has no local block work to advance it",
)

// ErrChainsyncHeaderExceedsClockSkew is returned when a header arrived more
// than the permitted clock skew before its slot onset. The ChainSync client
// must terminate the peer connection rather than retrying the header.
var ErrChainsyncHeaderExceedsClockSkew = errors.New(
	"chainsync header exceeds permitted clock skew",
)

func headerClockSkewError(slot uint64, earlyBy time.Duration) error {
	return fmt.Errorf(
		"%w: slot %d arrived %s before onset (maximum %s)",
		ErrChainsyncHeaderExceedsClockSkew,
		slot,
		earlyBy,
		defaultHeaderClockSkew,
	)
}

// CheckChainsyncHeaderClockSkew returns ErrChainsyncHeaderExceedsClockSkew
// when e's header arrived more than the permitted clock skew before its slot
// onset. It only reads: it waits for nothing and changes no state, so the
// ChainSync client can run it before recording the header anywhere. Whenever
// the slot clock resolves the slot onset the bound applies, including to a
// header whose peer chain forks before the local tip and is forecast from
// there.
//
// The result reports whether the skew question is settled. It is false only
// for a header whose slot the ledger cannot place yet: AwaitChainsyncHeaderAdmission
// and AwaitObserverHeaderHorizon apply the same bound once the horizon allows,
// so the caller must not record the header until one of them has cleared it.
// An event without an arrival time or slot clock is not subject to the bound
// and is settled.
func (ls *LedgerState) CheckChainsyncHeaderClockSkew(
	_ context.Context,
	e ChainsyncEvent,
) (bool, error) {
	if e.ArrivalTime.IsZero() || ls.slotClock == nil || e.BlockHeader == nil {
		return true, nil
	}
	headerSlot := e.BlockHeader.SlotNumber()
	slotTime, err := ls.slotClock.SlotToTime(headerSlot)
	if err != nil {
		//nolint:nilerr // Admission resolves or rejects an unplaceable slot.
		return false, nil
	}
	earlyBy := slotTime.Sub(e.ArrivalTime)
	if earlyBy <= defaultHeaderClockSkew {
		return true, nil
	}
	return true, headerClockSkewError(headerSlot, earlyBy)
}

// AwaitChainsyncHeaderAdmission enforces the Ouroboros ChainSync future-header
// rule against the timestamp recorded at network ingress. It must run from the
// per-peer ChainSync callback before the header updates observed-tip, dedup, or
// ledger state; callers must not invoke it while holding the node-wide
// chainsync dispatch mutex.
//
// A header received no more than defaultHeaderClockSkew before its slot waits
// for slot onset and is accepted. A header received earlier returns
// ErrChainsyncHeaderExceedsClockSkew so the ChainSync client terminates the
// peer connection. A header past the ledger's forecast horizon cannot be
// validated, so it waits until the applied ledger advances far enough to
// forecast its slot before the onset check runs, as the reference ChainSync
// client does for OutsideForecastRange; until then it must not influence chain
// selection or reach blockfetch. A header whose predecessor does not connect
// to the local chain waits while queued or in-flight local work may connect it;
// otherwise it returns an error wrapping ErrChainsyncHeaderDisconnected. A
// connected header also returns
// ErrChainsyncHeaderNeedsResync when no queued or in-flight blockfetch, and no
// stored block the ledger has yet to apply, can publish state to advance the
// forecast. Other conversion failures fail
// closed. A zero timestamp is retained for compatibility with
// synthetic/internal events that never crossed the network ingress path. As
// with other Go APIs that accept a context, ctx must not be nil.
func (ls *LedgerState) AwaitChainsyncHeaderAdmission(
	ctx context.Context,
	e ChainsyncEvent,
) (bool, error) {
	if e.BlockHeader != nil {
		if err := ls.validateSupportedHeaderProtocolVersion(e.BlockHeader); err != nil {
			return false, fmt.Errorf(
				"validate chainsync header protocol version: %w",
				err,
			)
		}
	}
	if e.ArrivalTime.IsZero() || ls.slotClock == nil || e.BlockHeader == nil {
		return true, nil
	}
	headerSlot := e.BlockHeader.SlotNumber()
	slotTime, err := ls.slotClock.SlotToTime(headerSlot)
	if errors.Is(err, hardfork.ErrPastHorizon) {
		if ctx == nil {
			return false, errors.New(
				"chainsync header admission context is nil",
			)
		}
		if err := ls.awaitForecastHorizon(ctx, e); err != nil {
			return false, fmt.Errorf("wait for forecast horizon: %w", err)
		}
		slotTime, err = ls.slotClock.SlotToTime(headerSlot)
	} else if err == nil {
		beyond := ls.headerBeyondForecastHorizon(ctx, e)
		// A context that ended during the anchor walk reads every membership
		// as absent, which looks like a header inside the horizon.
		if ctx != nil {
			if cerr := ctx.Err(); cerr != nil {
				return false, fmt.Errorf("wait for forecast horizon: %w", cerr)
			}
		}
		if beyond {
			// The slot is in range from the local tip, but the peer's chain
			// leaves the local chain earlier, and is forecast from there. The
			// onset is already known, so a header beyond the permitted skew
			// is refused rather than held.
			if early := slotTime.Sub(e.ArrivalTime); early > defaultHeaderClockSkew {
				return false, headerClockSkewError(headerSlot, early)
			}
			if err := ls.awaitForecastHorizon(ctx, e); err != nil {
				return false, fmt.Errorf("wait for forecast horizon: %w", err)
			}
			slotTime, err = ls.slotClock.SlotToTime(headerSlot)
		}
	}
	if err != nil {
		return false, fmt.Errorf("resolve header slot onset: %w", err)
	}
	earlyBy := slotTime.Sub(e.ArrivalTime)
	if earlyBy <= 0 {
		return true, nil
	}
	if earlyBy > defaultHeaderClockSkew {
		return false, headerClockSkewError(headerSlot, earlyBy)
	}
	if ctx == nil {
		return false, errors.New("chainsync header admission context is nil")
	}
	if err := ls.slotClock.waitUntil(ctx, slotTime); err != nil {
		return false, fmt.Errorf("wait for header slot onset: %w", err)
	}
	return true, nil
}

// AwaitObserverHeaderHorizon blocks until the published ledger state can
// forecast e's slot, or ctx ends. It serves observer connections, whose
// headers are never fetched: unlike AwaitChainsyncHeaderAdmission it starts no
// blockfetch and requests no re-intersection, because the ingress connections
// advance the horizon and an observer only has to stop reading ahead of it.
//
// Every held observer wakes on every publication, so a wake must not walk the
// peer's ancestry again: the fork anchor is resolved once and reused until the
// local chain withdraws a block or the ledger tip falls to it.
func (ls *LedgerState) AwaitObserverHeaderHorizon(
	ctx context.Context,
	e ChainsyncEvent,
) error {
	if e.BlockHeader != nil {
		if err := ls.validateSupportedHeaderProtocolVersion(e.BlockHeader); err != nil {
			return fmt.Errorf(
				"validate observer header protocol version: %w",
				err,
			)
		}
	}
	var anchor heldForkAnchor
	parked := false
	defer func() {
		if parked {
			ls.metrics.observerHorizonParkEnd()
		}
	}()
	for {
		published := ls.snapshotPublishedChan()
		// The read-ahead cap is measured from the header tip, which ingress
		// headers move without publishing a snapshot.
		var headerTipChanged <-chan struct{}
		if ls.chain != nil {
			headerTipChanged = ls.chain.HeaderTipChanged()
		}
		// An unsettled walk releases the header, as the wait's bound would:
		// an observer only streams, and holding it on an unknown anchor
		// could park it until that bound.
		//
		// A header whose ancestry reaches no local block is held as well: its
		// peer's chain leaves the local chain at an unknown point, so the
		// ledger tip's horizon does not show it forecastable.
		ahead := ls.observerAheadOfHeaderTip(e)
		if beyond, _ := ls.headerBeyondForecastHorizonFrom(
			ctx, e, &anchor,
		); !beyond && !anchor.disconnected && !ahead {
			if err := ctx.Err(); err != nil {
				return err
			}
			// The onset may only have become known during the wait, after
			// the ingress precheck deferred the header.
			_, err := ls.CheckChainsyncHeaderClockSkew(ctx, e)
			return err
		}
		if !parked {
			parked = true
			if ahead {
				ls.metrics.incObserverReadAheadPark()
			}
			ls.metrics.observerHorizonParkStart(
				ls.observerHorizonOvershoot(e, &anchor),
			)
		}
		select {
		case <-published:
		case <-headerTipChanged:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// flushQueuedHeadersForHorizonWait starts blockfetch for headers already
// queued while admission holds the next header past the forecast horizon, and
// reports whether a queued or in-flight fetch can publish a newer snapshot.
// Far from the peer tip the header handler waits for a full batch before
// fetching, but the held header is the one that would complete it, and only
// applying the queued blocks moves the horizon that releases it. It is a no-op
// when no fetch is running and nothing is queued.
//
// The fetch origin is the header pipeline owner, which delivered the queued
// headers, rather than waitingConnId: peer selection treats the origin as a
// holder of the range, and the waiting peer may be on a fork that leaves the
// local chain below the queued headers. waitingConnId is the origin only when
// no owner is recorded. A closed origin starts nothing, since its close may
// already have been processed and must not be undone here.
func (ls *LedgerState) flushQueuedHeadersForHorizonWait(
	waitingConnId ouroboros.ConnectionId,
) bool {
	var pending pendingPublishes
	defer pending.flush()
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	if ls.chainsyncBlockfetchReadyChan != nil ||
		ls.activeBlockfetchRequestDone != nil ||
		ls.blockfetchContinuationPending {
		return true
	}
	if ls.chain == nil {
		return false
	}
	pending.drainChain(ls.chain)
	if ls.chain.HeaderCount() == 0 {
		return false
	}
	connId := ls.headerPipelineConnId
	if connIdKey(connId) == "" {
		connId = waitingConnId
	}
	if !ls.isConnectionLive(connId) {
		return false
	}
	ls.setSelectedBlockfetchConnId(connId)
	initialConnId := ls.selectInitialBlockfetchConn(connId)
	ls.config.Logger.Debug(
		"starting blockfetch for queued headers while a header awaits the forecast horizon",
		"component", "ledger",
		"connection_id", initialConnId.String(),
		"header_count", ls.chain.HeaderCount(),
	)
	ls.startQueuedBlockfetchWithFallbackLocked(initialConnId, connId, &pending)
	return ls.chainsyncBlockfetchReadyChan != nil ||
		ls.activeBlockfetchRequestDone != nil ||
		ls.blockfetchContinuationPending
}

// chainAheadOfAppliedTip reports whether the primary chain holds blocks the
// ledger has not applied yet. Applying them publishes the snapshots that move
// the forecast horizon, so they are local work even when no header is queued
// and no blockfetch is running, as while a block waits on data fetched by
// another protocol. Re-intersecting instead closes the connections that work
// may need, without advancing the horizon.
//
// A chain tip in the applied tip's slot under another hash is such a block. A
// chain tip in an earlier slot is a rollback the ledger has yet to follow, and
// nothing at or below the applied slot can move the horizon past where it is.
func (ls *LedgerState) chainAheadOfAppliedTip() bool {
	if ls.chain == nil {
		return false
	}
	tip := ls.loadTipSnapshot()
	if tip == nil {
		return false
	}
	chainTip := ls.chain.Tip().Point
	applied := tip.currentTip.Point
	if chainTip.Slot != applied.Slot {
		return chainTip.Slot > applied.Slot
	}
	return !pointMatches(chainTip, applied)
}

// awaitForecastHorizon blocks until the published ledger state can forecast
// e's slot, or ctx ends. The horizon only moves when a snapshot is published,
// so it waits for publication, or for blockfetch capacity to change, rather
// than polling.
func (ls *LedgerState) awaitForecastHorizon(
	ctx context.Context,
	e ChainsyncEvent,
) error {
	logged := false
	witnessPublished := false
	for {
		published := ls.snapshotPublishedChan()
		// Captured before the fetch state is read so a request that ends
		// without publishing a snapshot, such as a zero-block batch, still
		// wakes this loop.
		ls.chainsyncBlockfetchMutex.Lock()
		if ls.chainsyncCapacityChanged == nil {
			ls.chainsyncCapacityChanged = make(chan struct{})
		}
		capacityChanged := ls.chainsyncCapacityChanged
		ls.chainsyncBlockfetchMutex.Unlock()
		if !ls.headerBeyondForecastHorizon(ctx, e) {
			// A context that ended during the anchor walk reads every
			// membership as absent, which looks like a header that is not
			// past the horizon.
			return ctx.Err()
		}
		if ls.chainsyncHeaderDisconnected(ctx, e) {
			// Cancellation during the ancestry walk reads every block as
			// absent, which is indistinguishable from a real disconnect.
			if err := ctx.Err(); err != nil {
				return err
			}
			if !ls.flushQueuedHeadersForHorizonWait(e.ConnectionId) &&
				!ls.chainAheadOfAppliedTip() {
				return ErrChainsyncHeaderDisconnected
			}
			select {
			case <-published:
			case <-capacityChanged:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		if !witnessPublished && e.ForecastHorizonWait != nil {
			e.ForecastHorizonWait()
			witnessPublished = true
		}
		if !logged && ls.config.Logger != nil {
			ls.config.Logger.Debug(
				"holding chainsync header past the forecast horizon",
				"component", "ledger",
				"slot", e.Point.Slot,
			)
			logged = true
		}
		if !ls.flushQueuedHeadersForHorizonWait(e.ConnectionId) &&
			!ls.chainAheadOfAppliedTip() {
			if err := ctx.Err(); err != nil {
				return err
			}
			beyond := ls.headerBeyondForecastHorizon(ctx, e)
			// A context that ended during the recheck reads every membership
			// as absent: the header may look inside the horizon or past it,
			// and neither admits it nor owes it a resync.
			if err := ctx.Err(); err != nil {
				return err
			}
			if !beyond {
				return nil
			}
			select {
			case <-published:
				continue
			default:
			}
			return ErrChainsyncHeaderNeedsResync
		}
		select {
		case <-published:
		case <-capacityChanged:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// headerBeyondForecastHorizon reports whether e's header lies past the
// horizon its chain can be forecast to. Like the reference ChainSync client,
// the forecast is measured from the peer chain's intersection with the local
// chain, so a fork that left the local chain before the ledger tip has a
// shorter horizon than the tip's. A header whose fork anchor could not be
// settled is reported past the horizon: admission and the header queue must
// not take a header they cannot show is forecastable.
func (ls *LedgerState) headerBeyondForecastHorizon(
	ctx context.Context,
	e ChainsyncEvent,
) bool {
	beyond, settled := ls.headerBeyondForecastHorizonFrom(
		ctx, e, &heldForkAnchor{},
	)
	return beyond || !settled
}

// heldForkAnchor is one held header's chainsyncForkAnchor result, kept across
// wakes. A fork anchor sits below the ledger tip on a block the local chain
// holds and the peer's chain shares, with the local chain's next block off the
// peer's chain. Only a withdrawal from the local chain can move that
// intersection, and only a ledger tip at or below it can turn it into the tip
// anchor, so the result stands until one of the two is observed.
//
// A disconnected result is never kept: the ancestry it could not trace can be
// completed by a block the local chain adds, which is not a withdrawal, so the
// walk repeats on every wake until it connects.
type heldForkAnchor struct {
	resolved     bool
	forked       bool
	disconnected bool
	slot         uint64
	generation   uint64
}

// headerBeyondForecastHorizonFrom reports whether e's header lies past its
// forecast horizon, reusing anchor's resolution while it stands. settled is
// false when chain mutations overlapped the fork-anchor walk on every attempt;
// beyond is then false and the caller decides what an unknown anchor means.
func (ls *LedgerState) headerBeyondForecastHorizonFrom(
	ctx context.Context,
	e ChainsyncEvent,
	anchor *heldForkAnchor,
) (beyond bool, settled bool) {
	if ls.slotClock == nil || e.BlockHeader == nil {
		return false, true
	}
	slot := e.BlockHeader.SlotNumber()
	if _, err := ls.slotClock.SlotToTime(slot); err != nil {
		return errors.Is(err, hardfork.ErrPastHorizon), true
	}
	// Read before resolving, so a withdrawal that overlaps the walk is seen
	// on the next wake.
	generation := ls.chain.WithdrawalGeneration()
	if !anchor.resolved || anchor.disconnected ||
		anchor.generation != generation ||
		!anchor.belowLedgerTip(ls.loadTipSnapshot()) {
		anchor.slot, anchor.forked, anchor.disconnected, settled = ls.chainsyncForkAnchor(ctx, e)
		// A walk that read a chain mutation in flight may have taken a held
		// block for absent and stopped at an older ancestor, so its anchor is
		// neither used nor kept, and the next call resolves again.
		if !settled {
			anchor.resolved = false
			return false, false
		}
		anchor.resolved = true
		anchor.generation = generation
	}
	if !anchor.forked {
		return false, true
	}
	summary, err := ls.forecastSummaryFrom(anchor.slot)
	if err != nil {
		return false, true
	}
	_, err = summary.SlotToEpoch(slot)
	return errors.Is(err, hardfork.ErrPastHorizon), true
}

// belowLedgerTip reports whether a resolved fork anchor still lies below the
// ledger tip, as chainsyncForkAnchor requires of one.
func (a *heldForkAnchor) belowLedgerTip(tip *tipSnapshot) bool {
	if !a.forked {
		return true
	}
	return tip != nil && a.slot < tip.currentTip.Point.Slot
}

// chainsyncForkAnchor returns the slot at which the peer chain delivering e
// leaves the local chain, when that is below the ledger tip. forked is false
// when the peer's chain contains the ledger tip, which is then the forecast
// anchor, and when the intersection cannot be resolved from recorded peer
// headers. disconnected is true when the walk ended at a parent that is
// neither recorded, queued, nor held, as resolveForkAnchor defines it.
// settled is false when a chain mutation overlapped a membership read the walk
// depended on, in which case the other results mean nothing.
func (ls *LedgerState) chainsyncForkAnchor(
	ctx context.Context,
	e ChainsyncEvent,
) (slot uint64, forked bool, disconnected bool, settled bool) {
	if ls.chain == nil {
		return 0, false, false, true
	}
	tip := ls.loadTipSnapshot()
	if tip == nil {
		return 0, false, false, true
	}
	prevHash := e.BlockHeader.PrevHash().Bytes()
	if bytes.Equal(prevHash, ls.chain.HeaderTip().Point.Hash) ||
		bytes.Equal(prevHash, ls.chain.Tip().Point.Hash) {
		return 0, false, false, true
	}
	lookups := ls.forkAnchorLookups(ctx, e)
	unsettled := false
	lookups.heldBlock = func(point ocommon.Point) bool {
		held, ok := ls.holdsPointSettled(ctx, point)
		if !ok {
			unsettled = true
		}
		return held
	}
	slot, forked, disconnected = resolveForkAnchor(
		prevHash,
		tip.currentTip.Point.Slot,
		ls.peerHeaderHistoryLimit(),
		lookups,
	)
	if unsettled {
		return 0, false, false, false
	}
	return slot, forked, disconnected, true
}

// holdsPointSettledAttempts bounds how many times a membership read that a
// chain mutation overlapped is repeated before the point's membership is
// reported unknown.
const holdsPointSettledAttempts = 3

// holdsPointSettled is Chain.HoldsPointSettled, repeating a read that a chain
// mutation overlapped. Blocks are added continuously while the node syncs, so
// the overlap is routine rather than exceptional.
func (ls *LedgerState) holdsPointSettled(
	ctx context.Context,
	point ocommon.Point,
) (held bool, settled bool) {
	for attempt := range holdsPointSettledAttempts {
		if attempt > 0 {
			ls.metrics.incHoldsPointRetry()
		}
		held, settled = ls.chain.HoldsPointSettled(ctx, point)
		if settled {
			return held, true
		}
		if ctx.Err() != nil {
			return false, false
		}
	}
	return false, false
}

// observerAheadOfHeaderTip reports whether e's header is more than the
// security parameter's blocks above the header tip. An observer is read only
// to corroborate the ingress candidate, which extends the header tip, and a
// witness within k blocks of it supports its suffix. Reading on to the
// forecast horizon fetches about 3k headers per observer that the observed
// header history cannot retain once several observers share its budget, so
// they are evicted unused, and every re-intersection or promotion from the
// local tip fetches them again.
func (ls *LedgerState) observerAheadOfHeaderTip(e ChainsyncEvent) bool {
	if ls.chain == nil || e.BlockHeader == nil {
		return false
	}
	k := ls.shelleySecurityParam()
	if k == 0 {
		return false
	}
	blockNumber := e.BlockHeader.BlockNumber()
	headerTip := ls.chain.HeaderTip().BlockNumber
	return blockNumber > headerTip && blockNumber-headerTip > k
}

// observerHorizonOvershoot returns how many slots e's header lies past the
// end of the forecast it is held on, when that end is known.
func (ls *LedgerState) observerHorizonOvershoot(
	e ChainsyncEvent,
	anchor *heldForkAnchor,
) (uint64, bool) {
	forecastSlot := anchor.slot
	if !anchor.forked {
		tip := ls.loadTipSnapshot()
		if tip == nil {
			return 0, false
		}
		forecastSlot = tip.currentTip.Point.Slot
	}
	summary, err := ls.forecastSummaryFrom(forecastSlot)
	if err != nil {
		return 0, false
	}
	era := summary.CurrentEra()
	if era == nil || era.End == nil {
		return 0, false
	}
	slot := e.BlockHeader.SlotNumber()
	if slot < era.End.Slot {
		return 0, true
	}
	return slot - era.End.Slot, true
}

// chainsyncHeaderDisconnected reports whether e's predecessor is neither the
// chain tip, the header tip, nor reachable through the peer's delivered
// headers to a header or block the local chain holds. Waiting for the
// forecast horizon cannot release such a header, because only blocks the
// node does not have could connect it. It reports false whenever the local
// chain cannot be consulted.
func (ls *LedgerState) chainsyncHeaderDisconnected(
	ctx context.Context,
	e ChainsyncEvent,
) bool {
	if ls.chain == nil || e.BlockHeader == nil {
		return false
	}
	prevHash := e.BlockHeader.PrevHash().Bytes()
	if bytes.Equal(prevHash, ls.chain.HeaderTip().Point.Hash) ||
		bytes.Equal(prevHash, ls.chain.Tip().Point.Hash) {
		return false
	}
	return !connectsToLocalChain(
		prevHash,
		ls.peerHeaderHistoryLimit(),
		ls.forkAnchorLookups(ctx, e),
	)
}

func (ls *LedgerState) forkAnchorLookups(
	ctx context.Context,
	e ChainsyncEvent,
) forkAnchorLookups {
	return forkAnchorLookups{
		peerHeader: func(hash []byte) (ocommon.Point, []byte, bool) {
			if ls.config.PeerHeaderLookupFunc == nil {
				return ocommon.Point{}, nil, false
			}
			ancestor, parentHash, found := ls.config.PeerHeaderLookupFunc(
				e.ConnectionId,
				hash,
			)
			return ancestor.Point, parentHash, found
		},
		queuedHeader:     ls.chain.HoldsQueuedHeader,
		queuedHeaderHash: ls.chain.HoldsQueuedHeaderHash,
		heldBlock: func(point ocommon.Point) bool {
			return ls.chain.HoldsPoint(ctx, point)
		},
		blockByHash: func(hash []byte) (ocommon.Point, bool) {
			if ls.db == nil {
				return ocommon.Point{}, false
			}
			block, err := ls.blockByHash(ctx, hash)
			if err != nil {
				return ocommon.Point{}, false
			}
			return ocommon.NewPoint(block.Slot, block.Hash), true
		},
	}
}

// connectsToLocalChain walks a peer's delivered headers back from prevHash and
// reports whether it reaches origin, a queued header, or a block the local
// chain holds within limit headers.
func connectsToLocalChain(
	prevHash []byte,
	limit int,
	lookups forkAnchorLookups,
) bool {
	for range limit {
		if isOriginHash(prevHash) {
			return true
		}
		point, parentHash, found := lookups.peerHeader(prevHash)
		if !found {
			if lookups.queuedHeaderHash != nil && lookups.queuedHeaderHash(prevHash) {
				return true
			}
			point, found = lookups.blockByHash(prevHash)
			return found && lookups.heldBlock(point)
		}
		if lookups.queuedHeader(point) || lookups.heldBlock(point) {
			return true
		}
		prevHash = parentHash
	}
	// The last permitted hop advanced prevHash without examining it. Check it
	// here without traversing another peer header, so an ancestry that ends at
	// origin or a held block exactly at the limit is still connected.
	if isOriginHash(prevHash) {
		return true
	}
	if point, _, found := lookups.peerHeader(prevHash); found {
		return lookups.queuedHeader(point) || lookups.heldBlock(point)
	}
	if lookups.queuedHeaderHash != nil && lookups.queuedHeaderHash(prevHash) {
		return true
	}
	point, found := lookups.blockByHash(prevHash)
	return found && lookups.heldBlock(point)
}

type forkAnchorLookups struct {
	// queuedHeaderHash resolves queued ancestry without requiring the source
	// peer to have delivered that header. Nil means no hash lookup is supplied.
	queuedHeaderHash func([]byte) bool
	// peerHeader resolves a header the peer delivered, with its parent hash.
	peerHeader func(hash []byte) (ocommon.Point, []byte, bool)
	// queuedHeader and heldBlock report membership of the local chain.
	queuedHeader func(point ocommon.Point) bool
	heldBlock    func(point ocommon.Point) bool
	// blockByHash resolves a stored block the peer did not deliver, such as
	// the point its chainsync session intersected at.
	blockByHash func(hash []byte) (ocommon.Point, bool)
}

// resolveForkAnchor walks a peer's delivered headers back from prevHash to
// the first point the local chain holds. A queued header or a block above the
// ledger tip means the peer's chain contains the tip. A header built on origin
// carries the zero hash as its parent, which no stored block has: that
// intersection is slot 0.
//
// disconnected is true when the walk ended at a parent that is not recorded,
// not queued, and not a block the local chain holds, so the peer's chain is
// known to leave the local chain at a point that could not be found. A walk
// that ran out of limit hops proves nothing either way: an observer reading
// ahead of the ledger legitimately has more unapplied headers than the limit.
func resolveForkAnchor(
	prevHash []byte,
	tipSlot uint64,
	limit int,
	lookups forkAnchorLookups,
) (slot uint64, forked bool, disconnected bool) {
	// absent classifies a parent that no peer record explains.
	absent := func(hash []byte) (uint64, bool, bool) {
		if lookups.queuedHeaderHash != nil && lookups.queuedHeaderHash(hash) {
			return 0, false, false
		}
		point, found := lookups.blockByHash(hash)
		if !found || !lookups.heldBlock(point) {
			return 0, false, true
		}
		slot, forked := localForkAnchor(point.Slot, tipSlot)
		return slot, forked, false
	}
	for range limit {
		if isOriginHash(prevHash) {
			slot, forked := localForkAnchor(0, tipSlot)
			return slot, forked, false
		}
		point, parentHash, found := lookups.peerHeader(prevHash)
		if !found {
			return absent(prevHash)
		}
		if lookups.queuedHeader(point) {
			return 0, false, false
		}
		if lookups.heldBlock(point) {
			slot, forked := localForkAnchor(point.Slot, tipSlot)
			return slot, forked, false
		}
		prevHash = parentHash
	}
	// As in connectsToLocalChain, the parent reached by the last permitted
	// hop is examined without traversing another peer header.
	if isOriginHash(prevHash) {
		slot, forked := localForkAnchor(0, tipSlot)
		return slot, forked, false
	}
	if point, _, found := lookups.peerHeader(prevHash); found {
		if lookups.queuedHeader(point) {
			return 0, false, false
		}
		if lookups.heldBlock(point) {
			slot, forked := localForkAnchor(point.Slot, tipSlot)
			return slot, forked, false
		}
		return 0, false, false
	}
	return absent(prevHash)
}

func isOriginHash(hash []byte) bool {
	return !slices.ContainsFunc(hash, func(b byte) bool { return b != 0 })
}

func localForkAnchor(intersectionSlot, tipSlot uint64) (uint64, bool) {
	if intersectionSlot >= tipSlot {
		return 0, false
	}
	return intersectionSlot, true
}

// chainsyncHeaderCryptoPolicy distinguishes headers trusted by Mithril
// coverage from headers whose producer authorization can be checked now.
// Headers with unavailable epoch state may enter the block-fetch queue, but
// cannot advance the admitted frontier or cause a competing-fork rollback.
//
// Header VRF/KES/OpCert crypto is the check that makes sync trustless in the
// first place, so unlike per-tx ledger validation
// (historicalBlockValidationDecision), which may legitimately skip
// re-deriving the UTxO set for blocks the network already delivered, this is
// not gated on ValidateHistorical/validationEnabled: a coarse
// historical-sync toggle must not disable this entire group of checks.
// A header the Mithril import certified is trusted because its certificate
// chain was verified during import; the restored database intentionally does
// not retain every historical epoch nonce needed to re-verify it. Coverage is
// decided by point, not slot (see pointCoveredByMithril). Other missing
// nonces defer authorization to block-fetch, which verifies the body before
// applying it.
func (ls *LedgerState) chainsyncHeaderCryptoPolicy(
	point ocommon.Point,
) (verifyNow bool, trustedWithoutVerification bool) {
	if ls.pointCoveredByMithril(point) {
		return false, true
	}
	// Queue admission can safely defer producer authorization to block-fetch,
	// which verifies the body before application. Chain selection has a
	// separate strict gate and must not treat a deferred header as eligible.
	if !ls.hasCachedEpochNonceForSlot(point.Slot) {
		return false, false
	}
	return true, false
}

// recordAdmittedHeaderFrontier advances shared sync state only when the
// delivered header is now the locally admitted queue frontier. The peer's
// advertised tip is a separate, untrusted field in the ChainSync message;
// validating this header does not authenticate that claim.
func (ls *LedgerState) recordAdmittedHeaderFrontier(
	e ChainsyncEvent,
	headerTrusted bool,
) {
	if ls.chain == nil || !headerTrusted {
		return
	}
	admittedPoint := ls.chain.HeaderTip().Point
	if !pointMatches(admittedPoint, e.Point) {
		return
	}
	ls.advanceUpstreamTipSlot(admittedPoint.Slot)
	ls.publishAdmittedUpstreamTarget(e)
}

// shouldEnforceBlockPipelineCrypto mirrors the serial header path's
// validation-state gates for blocks read back from the primary chain. The
// pipeline workers still run for every submitted block, but their result must
// not reject trusted Mithril data or a block whose epoch nonce is
// intentionally unavailable until ledger apply catches up. See
// chainsyncHeaderCryptoPolicy for why this is not gated on
// ValidateHistorical/validationEnabled.
func (ls *LedgerState) shouldEnforceBlockPipelineCrypto(slot uint64) bool {
	if ls.slotCoveredByMithril(slot) {
		return false
	}
	return ls.hasCachedEpochNonceForSlot(slot)
}

func (ls *LedgerState) hasCachedEpochNonceForSlot(slot uint64) bool {
	epoch, err := ls.headerEpochForSlot(slot)
	return err == nil && len(epoch.Nonce) > 0
}

func (ls *LedgerState) headerCryptoVerificationGenerationCurrent(
	generation uint64,
) bool {
	if generation == 0 || ls.txValidationTransitions.Load() != 0 {
		return false
	}
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	return ls.txValidationTransitions.Load() == 0 &&
		consensus != nil && tip != nil &&
		consensus.generation == generation &&
		tip.generation == generation
}

// HeaderCryptoVerificationGenerationCurrent reports whether a producer
// authorization verdict still matches the live ledger snapshots.
func (ls *LedgerState) HeaderCryptoVerificationGenerationCurrent(
	generation uint64,
) bool {
	return ls.headerCryptoVerificationGenerationCurrent(generation)
}

// CurrentHeaderCryptoVerificationGeneration returns the current generation,
// or zero while the consensus and tip snapshots are not jointly stable.
func (ls *LedgerState) CurrentHeaderCryptoVerificationGeneration() uint64 {
	if ls.txValidationTransitions.Load() != 0 {
		return 0
	}
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	if consensus == nil || tip == nil || consensus.generation != tip.generation ||
		ls.txValidationTransitions.Load() != 0 {
		return 0
	}
	return consensus.generation
}

// currentHeaderVerificationContext returns the current generation and the
// generation at which its consensus context began, or zeros while the
// consensus and tip snapshots are not jointly stable.
func (ls *LedgerState) currentHeaderVerificationContext() (uint64, uint64) {
	if ls.txValidationTransitions.Load() != 0 {
		return 0, 0
	}
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	if consensus == nil || tip == nil || consensus.generation != tip.generation ||
		ls.txValidationTransitions.Load() != 0 {
		return 0, 0
	}
	return consensus.generation, consensus.contextGeneration
}

// headerVerdictInContext reports whether a verdict stamped with generation
// was made within the consensus context that began at contextGeneration and
// is current at generation current.
func headerVerdictInContext(stamp, contextGeneration, current uint64) bool {
	return stamp != 0 && contextGeneration != 0 &&
		stamp >= contextGeneration && stamp <= current
}

// PinHeaderCryptoVerificationGeneration keeps a current producer-
// authorization generation stable until the returned release function runs.
func (ls *LedgerState) PinHeaderCryptoVerificationGeneration(
	generation uint64,
) (func(), bool) {
	if generation == 0 {
		return nil, false
	}
	ls.txValidationCommitMutex.RLock()
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	current := ls.txValidationTransitions.Load() == 0 &&
		consensus != nil && tip != nil &&
		consensus.generation == generation &&
		tip.generation == generation
	if !current {
		ls.txValidationCommitMutex.RUnlock()
		return nil, false
	}
	var once sync.Once
	return func() {
		once.Do(ls.txValidationCommitMutex.RUnlock)
	}, true
}

func (ls *LedgerState) addChainsyncHeader(
	header gledger.BlockHeader,
	verificationGeneration uint64,
) (bool, error) {
	verified, release, err := ls.addChainsyncHeaderPinned(
		header,
		verificationGeneration,
	)
	if release != nil {
		release()
	}
	return verified, err
}

func (ls *LedgerState) chainsyncHeaderOriginError(header gledger.BlockHeader) error {
	// Fresh chains support arbitrary anchors for offline imports. Network
	// serving is identified by the active-connection callback wired by the
	// node. Inspect only its presence: calling it here would take networking
	// locks under the header handler. Rollbacks to origin are also guarded
	// atomically inside the chain.
	if ls.config.GetActiveConnectionFunc != nil &&
		header.BlockNumber() != 0 && len(ls.chain.HeaderTip().Point.Hash) == 0 {
		return chain.NewBlockNotFitChainTipError(
			header.Hash().String(),
			header.PrevHash().String(),
			"origin",
		)
	}
	return nil
}

func (ls *LedgerState) addChainsyncHeaderPinned(
	header gledger.BlockHeader,
	verificationGeneration uint64,
) (bool, func(), error) {
	if err := ls.chainsyncHeaderOriginError(header); err != nil {
		return false, nil, err
	}
	ls.txValidationCommitMutex.RLock()
	consensus := ls.loadConsensusSnapshot()
	tip := ls.loadTipSnapshot()
	verified := verificationGeneration != 0 &&
		ls.txValidationTransitions.Load() == 0 &&
		consensus != nil && tip != nil &&
		consensus.generation == verificationGeneration &&
		tip.generation == verificationGeneration
	if !verified {
		ls.txValidationCommitMutex.RUnlock()
		return false, nil, ls.chain.AddBlockHeader(ls.lifecycleContext(), header)
	}
	err := ls.chain.AddBlockHeaderWithCryptoVerificationGeneration(
		ls.lifecycleContext(),
		header,
		verificationGeneration,
	)
	if err != nil {
		return true, ls.txValidationCommitMutex.RUnlock, err
	}
	return true, ls.txValidationCommitMutex.RUnlock, nil
}

func (ls *LedgerState) queuedHeaderCryptoVerdictCurrent(
	point ocommon.Point,
) bool {
	generation := ls.chain.QueuedHeaderCryptoVerificationGeneration(point)
	return ls.headerCryptoVerificationGenerationCurrent(generation)
}

// refreshHeaderVerdictStamp returns the current verification generation for a
// verdict stamped earlier in the current consensus context, and stamp
// otherwise. Tip-only snapshot changes do not alter what header verification
// checks, so such a verdict is still current.
func (ls *LedgerState) refreshHeaderVerdictStamp(stamp uint64) uint64 {
	current, contextGeneration := ls.currentHeaderVerificationContext()
	if headerVerdictInContext(stamp, contextGeneration, current) {
		return current
	}
	return stamp
}

// addForkPathHeader re-queues one header of a resolved fork path with its
// retained producer-authorization generation.
func (ls *LedgerState) addForkPathHeader(
	forkEvent ChainsyncEvent,
	incomingPoint ocommon.Point,
	incomingCryptoVerificationGeneration uint64,
) error {
	return ls.addForkPathHeaderPinned(
		forkEvent,
		incomingPoint,
		incomingCryptoVerificationGeneration,
		false,
	)
}

func (ls *LedgerState) addForkPathHeaderPinned(
	forkEvent ChainsyncEvent,
	incomingPoint ocommon.Point,
	incomingCryptoVerificationGeneration uint64,
	incomingGenerationPinned bool,
) error {
	verificationGeneration := ls.refreshHeaderVerdictStamp(
		forkEvent.HeaderCryptoVerificationGeneration,
	)
	if pointMatches(forkEvent.Point, incomingPoint) {
		verificationGeneration = incomingCryptoVerificationGeneration
	}
	if incomingGenerationPinned && verificationGeneration != 0 {
		if verificationGeneration != incomingCryptoVerificationGeneration {
			return errors.New("fork path header authorization generation changed")
		}
		return ls.chain.AddBlockHeaderWithCryptoVerificationGeneration(
			ls.lifecycleContext(),
			forkEvent.BlockHeader,
			verificationGeneration,
		)
	}
	if verificationGeneration != 0 {
		_, err := ls.addChainsyncHeader(
			forkEvent.BlockHeader,
			verificationGeneration,
		)
		return err
	}
	return ls.chain.AddBlockHeader(
		ls.lifecycleContext(),
		forkEvent.BlockHeader,
	)
}

// tryResolveFork attempts to resolve a chain fork when an incoming header
// doesn't fit the local chain tip. The incoming header's prevHash identifies
// a block that exists on our local chain. If the peer's immediate prevHash
// is already unknown to us, the connection's chainsync cursor has drifted
// out of continuity with the local header queue and the correct recovery is
// a fresh FindIntersect on that connection rather than repeated mismatch
// counting.
//
// Returns true if the fork was handled (headers extended the local tip,
// fetching and validating a candidate below it started, or a re-sync was
// requested), false if the common ancestor was not found yet. Unexpected
// internal failures are returned as errors so callers do not treat them as
// ordinary header mismatches.
func (ls *LedgerState) tryResolveFork(
	e ChainsyncEvent,
	notFitErr chain.BlockNotFitChainTipError,
	pending *pendingPublishes,
	incomingCryptoVerificationGeneration uint64,
) (bool, error) {
	return ls.tryResolveForkPinned(
		e,
		notFitErr,
		pending,
		incomingCryptoVerificationGeneration,
		nil,
	)
}

func (ls *LedgerState) tryResolveForkPinned(
	e ChainsyncEvent,
	notFitErr chain.BlockNotFitChainTipError,
	pending *pendingPublishes,
	incomingCryptoVerificationGeneration uint64,
	releaseIncomingGeneration func(),
) (bool, error) {
	incomingGenerationPinned := releaseIncomingGeneration != nil
	localTip := ls.chain.Tip()
	praosComparison, incomingView, localView := ls.incomingHeaderTipComparison(
		e,
		localTip,
	)
	genesisActive, genesisWindow := ls.genesisSelectionState()
	if !genesisActive {
		ls.checkComparedTipSlotBattle(
			observedHeaderTip(e),
			localTip,
			praosComparison,
			incomingView,
			localView,
		)
	}
	// Once the selector has converged back to Praos, preserve the normal
	// length-first decision and avoid the more expensive fork-path density
	// walk for a candidate that cannot win.
	if !genesisActive && praosComparison != praos.ChainABetter {
		return false, nil
	}

	// Walk backward through the peer's recently seen header chain until
	// we find a hash that exists locally. The current header's prevHash is
	// only the common ancestor when the peer is handing us the first header
	// after the fork point; once the winning fork is several headers ahead,
	// we need the peer's recent ancestry to locate the real rollback point.
	prevHashBytes, err := hex.DecodeString(notFitErr.BlockPrevHash())
	if err != nil {
		ls.config.Logger.Warn(
			"failed to decode block prev hash for fork resolution",
			"component", "ledger",
			"error", err,
			"block_prev_hash", notFitErr.BlockPrevHash(),
		)
		return false, nil
	}
	ancestorPoint, forkPath, err := ls.findPeerForkPath(
		e,
		prevHashBytes,
		localTip.Point.Slot,
	)
	if errors.Is(err, errPeerForkAuthorizationChanged) {
		ls.config.Logger.Info(
			"retained fork header authorization changed, triggering chainsync re-sync",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
		)
		ls.requestChainsyncResync(
			e.ConnectionId,
			event.ChainsyncResyncReasonHeaderAuthorizationChanged,
			pending,
		)
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf(
			"unexpected error looking up common ancestor for prev hash %s: %w",
			notFitErr.BlockPrevHash(),
			err,
		)
	}
	if ancestorPoint == nil {
		// The peer's header stream is not continuous with our local chain
		// view or we have not yet seen enough of its ancestry to resolve
		// the fork locally. Request a chainsync re-sync so the intersect
		// protocol finds the common point with the peer.
		// Keep the candidate rollback point across the reset/reconnect
		// cycle; otherwise repeated stale-ancestor resyncs lose the only
		// point-keyed evidence that the same divergence is recurring.
		ls.reportUnrecoverableRollbackIfStuck(
			e.Point,
			event.ChainsyncResyncReasonRollbackNotFound,
			e.ConnectionId,
		)
		ls.config.Logger.Debug(
			"common ancestor not found locally, triggering chainsync re-sync",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"block_prev_hash", notFitErr.BlockPrevHash(),
		)
		ls.requestChainsyncResync(
			e.ConnectionId,
			event.ChainsyncResyncReasonRollbackNotFound,
			pending,
		)
		return true, nil
	}
	if genesisActive {
		peerDensity := genesisForkPathDensity(
			*ancestorPoint,
			genesisWindow,
			forkPath,
		)
		localDensity, densityErr := ls.localGenesisDensity(
			*ancestorPoint,
			genesisWindow,
		)
		if densityErr != nil {
			return false, densityErr
		}
		ls.config.Logger.Debug(
			"compared fork density from common intersection",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"intersection_slot", ancestorPoint.Slot,
			"genesis_window_slots", genesisWindow,
			"peer_density", peerDensity,
			"local_density", localDensity,
		)
		switch {
		case peerDensity < localDensity:
			return false, nil
		case peerDensity == localDensity:
			ls.checkComparedTipSlotBattle(
				observedHeaderTip(e),
				localTip,
				praosComparison,
				incomingView,
				localView,
			)
			if praosComparison == praos.ChainABetter {
				break
			}
			// Equal density converges on the usual Praos length/VRF
			// comparison, matching selector peer-ranking behavior.
			return false, nil
		}
	}
	rollbackPoint := *ancestorPoint

	// If the ancestor IS the local tip, the peer's fork segment extends
	// our chain directly — no rollback is needed. Skip the rollback to
	// avoid publishing a "local ledger rollback" event that would
	// trigger recovery and close all connections unnecessarily.
	if rollbackPoint.Slot == localTip.Point.Slot &&
		bytes.Equal(rollbackPoint.Hash, localTip.Point.Hash) {
		ls.config.Logger.Info(
			"fork extends from current tip, adding headers without rollback",
			"component", "ledger",
			"local_tip_slot", localTip.Point.Slot,
			"peer_tip_slot", e.Tip.Point.Slot,
			"fork_path_headers", len(forkPath),
			"connection_id", e.ConnectionId.String(),
		)
		for _, forkEvent := range forkPath {
			if err := ls.addForkPathHeaderPinned(
				forkEvent,
				e.Point,
				incomingCryptoVerificationGeneration,
				incomingGenerationPinned,
			); err != nil {
				ls.config.Logger.Warn(
					"failed to queue header from fork extension",
					"component", "ledger",
					"error", err,
					"slot", forkEvent.Point.Slot,
					"connection_id", forkEvent.ConnectionId.String(),
				)
				// The failure (typically ErrHeaderQueueFull) leaves
				// whatever was already queued -- from this loop's earlier
				// iterations or from prior events -- exactly where it was.
				// If nothing is currently fetching it, kick a fetch so the
				// backlog still drains instead of stalling forever; see
				// ensureBlockfetchDrainingAfterForkQueueFailure.
				ls.ensureBlockfetchDrainingAfterForkQueueFailure(
					e.ConnectionId,
					pending,
				)
				return false, nil
			}
		}
		ls.clearHeaderMismatches()
		ls.clearRollbackHistory()
		if ls.config.BlockfetchRequestRangeFunc != nil &&
			ls.chain.HeaderCount() > 0 {
			// The queued headers retain their verification generation. Release
			// its admission pin before draining an old request: its blockfetch
			// callback may need the generation lock before it can deliver the
			// terminal event that ends the drain.
			if releaseIncomingGeneration != nil {
				releaseIncomingGeneration()
			}
			ls.chainsyncBlockfetchMutex.Lock()
			if err := ls.restartQueuedBlockfetchAfterForkLocked(e.ConnectionId, pending); err != nil {
				ls.recoverBlockfetchRestartFailureLocked(
					e.ConnectionId,
					err,
					pending,
				)
			}
			ls.chainsyncBlockfetchMutex.Unlock()
		}
		return true, nil
	}
	if incomingGenerationPinned {
		// Candidate fetching and validation outlive this admission call. Retain
		// the stamped verdict on the copied path, but do not hold the generation
		// lock across network or database work.
		releaseIncomingGeneration()
	}
	if err := ls.chain.ValidateRollback(ls.lifecycleContext(), rollbackPoint); err != nil {
		if errors.Is(err, models.ErrBlockNotFound) {
			ls.config.Logger.Warn(
				"fork ancestor is no longer on the local chain, triggering chainsync re-sync",
				"component", "ledger",
				"error", err,
				"ancestor_slot", rollbackPoint.Slot,
				"ancestor_hash", hex.EncodeToString(rollbackPoint.Hash),
				"local_tip_slot", ls.chain.Tip().Point.Slot,
				"connection_id", e.ConnectionId.String(),
			)
			ls.requestChainsyncResync(
				e.ConnectionId,
				event.ChainsyncResyncReasonRollbackNotFound,
				pending,
			)
			return true, nil
		}
		if rollbackRefusedAsTooDeep(err) {
			reconciled, reconcileErr := ls.reconcileLivePrimaryChainLedgerDivergence(
				"fork resolution exceeds security parameter K",
				e.ConnectionId,
			)
			if reconcileErr != nil {
				if errors.Is(reconcileErr, ErrRollbackExceedsMithrilBoundary) {
					return true, ls.handleMithrilBoundaryRollback(e, pending)
				}

				// If reconciliation failed for another reason, then reset
				// the resync state, so that the selected connection, queued
				// headers and fork candidates do not outlive a primary
				// chain the reconciliation may already have truncated.
				ls.resetChainsyncResyncState(pending)

				return false, fmt.Errorf(
					"reconcile primary chain and ledger after over-K fork resolution: %w",
					reconcileErr,
				)
			}
			if reconciled {
				ls.resetChainsyncResyncState(pending)
				ls.setChainsyncState(SyncingChainsyncState)
				return true, nil
			}
			ls.config.Logger.Error(
				"fork exceeds security parameter K, rejecting fork resolution",
				"component", "ledger",
				"ancestor_slot", rollbackPoint.Slot,
				"local_tip_slot", ls.chain.Tip().Point.Slot,
				"peer_tip_slot", e.Tip.Point.Slot,
			)
			ls.resetHeaderMismatches(connIdKey(e.ConnectionId))
			ls.clearRollbackHistory()
			pending.add(
				ls.config.EventBus,
				event.ChainsyncResyncEventType,
				event.NewEvent(
					event.ChainsyncResyncEventType,
					event.ChainsyncResyncEvent{
						ConnectionId: e.ConnectionId,
						Reason:       event.ChainsyncResyncReasonForkResolutionExceedsK,
					},
				),
			)
			return true, nil
		}
		return false, fmt.Errorf("validate candidate rollback point: %w", err)
	}
	ls.config.Logger.Info(
		"preferred fork detected: fetching candidate bodies before rollback",
		"component", "ledger",
		"local_tip_slot", localTip.Point.Slot,
		"peer_tip_slot", e.Tip.Point.Slot,
		"ancestor_slot", rollbackPoint.Slot,
		"ancestor_hash", hex.EncodeToString(rollbackPoint.Hash),
		"connection_id", e.ConnectionId.String(),
	)
	if err := ls.startForkCandidateValidation(
		e.ConnectionId, rollbackPoint, localTip, forkPath,
	); err != nil {
		ls.requestChainsyncResync(
			e.ConnectionId,
			event.ChainsyncResyncReasonPersistentFork,
			pending,
		)
		return true, nil //nolint:nilerr // re-intersection is the recovery
	}
	return true, nil
}

// resetBatchDeliveryLocked clears the per-batch delivery measurements for a
// new batch.
func (ls *LedgerState) resetBatchDeliveryLocked() {
	ls.batchBlocksReceived = 0
	ls.batchFirstBlockAt = time.Time{}
	ls.batchLastBlockAt = time.Time{}
	ls.batchStreamBytes = 0
	ls.batchDeliveryConnId = ouroboros.ConnectionId{}
	ls.batchDeliveryMixed = false
}

// noteBatchBlockArrivalLocked counts an accepted block of the given size
// toward the current batch. The first block only starts the clock: its
// arrival time is the batch's latency, not its transfer rate.
func (ls *LedgerState) noteBatchBlockArrivalLocked(
	connId ouroboros.ConnectionId,
	size int,
) {
	now := time.Now()
	if ls.batchBlocksReceived == 0 {
		ls.batchFirstBlockAt = now
		ls.batchDeliveryConnId = connId
	} else {
		if !sameConnectionId(ls.batchDeliveryConnId, connId) {
			ls.batchDeliveryMixed = true
		}
		ls.batchStreamBytes += uint64(size) //nolint:gosec // len is non-negative
		ls.batchLastBlockAt = now
	}
	ls.batchBlocksReceived++
}

// recordBatchDeliveryLocked reports the finished batch's delivery rate for
// peer selection. A batch of one block has no stream to measure.
func (ls *LedgerState) recordBatchDeliveryLocked(connId ouroboros.ConnectionId) {
	if ls.config.RecordBlockfetchThroughputFunc == nil ||
		ls.batchBlocksReceived < 2 ||
		ls.batchDeliveryMixed ||
		!sameConnectionId(ls.batchDeliveryConnId, connId) {
		return
	}
	ls.config.RecordBlockfetchThroughputFunc(
		connId,
		ls.batchStreamBytes,
		ls.batchLastBlockAt.Sub(ls.batchFirstBlockAt),
	)
}

func (ls *LedgerState) handleEventBlockfetchBlockDeferredWhileLocked(
	e BlockfetchEvent,
	pubs *pendingPublishes,
) error {
	return ls.handleEventBlockfetchBlockDeferredInternal(e, pubs, true)
}

type pendingBlockfetchEvent struct {
	BlockfetchEvent
	deferredClaim *deferredHeaderClaim
}

func (ls *LedgerState) handleEventBlockfetchBlockDeferredInternal(
	e BlockfetchEvent,
	pubs *pendingPublishes,
	blockfetchMutexHeld bool,
) error {
	// Process blocks in small commit batches so they appear on the
	// chain promptly without paying a full blob transaction cost for
	// every single block. We still flush well before BatchDone to
	// avoid downstream ChainSync idle timeouts.
	if ls.chainsyncBlockfetchReadyChan == nil {
		return nil
	}
	if !ls.blockfetchEventCurrent(e) {
		return nil
	}
	var deferredClaim *deferredHeaderClaim
	appliedBefore := ls.batchBlocksApplied
	// Deduplicate: if the other peer already delivered this block,
	// discard silently. The winner records their latency sample.
	blockHashKey := hex.EncodeToString(e.Point.Hash)
	if ls.shadowBlockReceivedHashes != nil {
		if _, seen := ls.shadowBlockReceivedHashes[blockHashKey]; seen {
			return nil
		}
	} else {
		ls.shadowBlockReceivedHashes = make(map[string]struct{})
	}
	ls.shadowBlockReceivedHashes[blockHashKey] = struct{}{}
	ls.noteBlockfetchProgressContributorLocked(e.ConnectionId)
	// Record first-block latency for the winning peer. Replace the near-tip
	// first-block watchdog before verification releases the mutex: its expired
	// callback must not classify local verification time as peer inactivity.
	if !ls.firstBlockReceived {
		ls.firstBlockReceived = true
		if !ls.activeBlockfetchStart.IsZero() &&
			ls.config.RecordBlockfetchLatencyFunc != nil {
			ls.config.RecordBlockfetchLatencyFunc(
				e.ConnectionId,
				time.Since(ls.activeBlockfetchStart),
			)
		}
		// The armed timer is the near-tip first-block watchdog whatever its
		// escalated duration: after repeated misses that duration equals
		// blockfetchBusyTimeout, and the first block must still start a fresh
		// streaming window rather than leave only the remainder.
		if ls.chainsyncBlockfetchTimeoutTimer != nil &&
			ls.activeNearTipFirstBlockWatchdog {
			ls.armBlockfetchTimeoutForLocked(
				ls.activeBlockfetchConnId,
				blockfetchBusyTimeout,
			)
		}
	}

	// Verify block header cryptographic proofs (VRF, KES). Required for
	// every block except one the Mithril import certified -- see
	// chainsyncHeaderCryptoPolicy's doc comment. A coarse
	// ValidateHistorical=false historical-sync toggle must not disable
	// this entire group of checks.
	if !ls.pointCoveredByMithril(e.Point) {
		// Chainsync may already have verified this block's queued header.
		// Fetched blocks wait in pendingBlockfetchEvents before insertion, so
		// that header is usually behind the queue head; match it by point
		// anywhere in the queue. The block hash is the hash of the header
		// bytes, so a match means the same header, and chain insertion still
		// checks the block against the queue head before accepting it.
		queuedVerificationGeneration := ls.chain.QueuedHeaderCryptoVerificationGeneration(e.Point)
		if !ls.headerCryptoVerificationGenerationCurrent(
			queuedVerificationGeneration,
		) &&
			!ls.hasCachedEpochNonceForSlot(e.Point.Slot) {
			if err := ls.flushPendingBlockfetchBlocksDeferred(pubs); err != nil {
				return err
			}
			queuedVerificationGeneration = ls.chain.QueuedHeaderCryptoVerificationGeneration(e.Point)
		}
		headerVerifyStart := time.Now()
		verifyCtx, cancelVerify := context.WithTimeout(
			ls.lifecycleContext(),
			blockfetchBusyTimeout,
		)
		verificationGeneration, verifyErr := ls.
			withStableBlockfetchHeaderVerification(
				blockfetchMutexHeld,
				func() error {
					if !ls.headerCryptoVerificationGenerationCurrent(
						queuedVerificationGeneration,
					) {
						return ls.verifyBlockHeaderCryptoWithEpochAdvance(
							verifyCtx,
							e.Block,
							true,
							true,
						)
					}
					return ls.verifyBlockHeaderStateWithEpochAdvance(
						verifyCtx,
						e.Block,
						true,
						true,
					)
				},
			)
		cancelVerify()
		if blockfetchMutexHeld {
			if !ls.blockfetchEventCurrent(e) ||
				!ls.blockfetchBatchStillCurrent() {
				return nil
			}
		}
		ls.metrics.observeBlockStage(
			blockStageHeaderVerify,
			time.Since(headerVerifyStart),
		)
		if errors.Is(verifyErr, context.Canceled) &&
			ls.lifecycleContext().Err() != nil {
			return nil //nolint:nilerr // Ledger shutdown cancels in-flight admission.
		}
		if errors.Is(verifyErr, context.DeadlineExceeded) {
			verifyErr = fmt.Errorf(
				"%w: header verification exceeded %s",
				errHeaderVerificationDeferred,
				blockfetchBusyTimeout,
			)
		}
		if verifyErr == nil && ls.config.BlockPipelineValidateEnabled {
			ls.markAdmissionVerified(e.Point, verificationGeneration)
		}
		if verifyErr != nil {
			if IsHeaderVerificationDeferred(verifyErr) {
				deferredClaim = ls.markDeferredHeaderValidationFrom(e.Point, e.ConnectionId)
				persist := func() error {
					if err := ls.persistDeferredHeaderValidation(
						e.Point,
					); err != nil {
						return err
					}
					// Bounding is housekeeping: a failure leaves the set
					// larger than the cap, never a block unverified.
					if err := ls.boundDeferredHeaderValidation(); err != nil {
						ls.config.Logger.Warn(
							"failed to bound deferred header markers",
							"component", "ledger",
							"error", err,
						)
					}
					return nil
				}
				var persistErr error
				if blockfetchMutexHeld {
					persistErr = ls.withBlockfetchMutexReleased(persist)
				} else {
					persistErr = persist()
				}
				if persistErr != nil {
					ls.releaseDeferredHeaderClaim(e.Point, deferredClaim)
					return persistErr
				}
				if blockfetchMutexHeld && (!ls.blockfetchEventCurrent(e) ||
					!ls.blockfetchBatchStillCurrent()) {
					if err := ls.withBlockfetchMutexReleased(func() error {
						return ls.discardBlockfetchCopy(e.Point, deferredClaim)
					}); err != nil {
						ls.config.Logger.Warn(
							"failed to delete stale deferred-header marker",
							"slot", e.Point.Slot,
							"error", err,
							"component", "ledger",
						)
					}
					return nil
				}
				ls.metrics.incHeaderVerificationDeferred()
				ls.config.Logger.Debug(
					"deferring stateful block header verification until ledger apply",
					"component",
					"ledger",
					"slot",
					e.Point.Slot,
					"hash",
					hex.EncodeToString(e.Point.Hash),
					"error",
					verifyErr,
				)
			} else {
				return fmt.Errorf(
					"block header crypto verification failed: %w",
					verifyErr,
				)
			}
		}
	}
	ls.pendingBlockfetchEvents = append(ls.pendingBlockfetchEvents, pendingBlockfetchEvent{
		BlockfetchEvent: e,
		deferredClaim:   deferredClaim,
	})
	ls.noteBatchBlockArrivalLocked(e.ConnectionId, len(e.RawBlock))
	// Range progress is noted where the block actually extends the chain,
	// not here. Arrival alone is not progress: a block from a batch a
	// rollback or a block withdrawal has superseded is discarded unapplied,
	// and one that no longer fits the tip is declined, yet either would
	// clear the failure record for the range that is stuck. See
	// flushPendingBlockfetchBlocksDeferred.
	if len(ls.pendingBlockfetchEvents) >= blockfetchCommitBatchSize {
		if err := ls.flushPendingBlockfetchBlocksDeferred(pubs); err != nil {
			return err
		}
	}
	// The short near-tip bound applies only while the peer has sent no block.
	// A bulk peer earns another streaming window only by extending the chain;
	// resetting the watchdog for buffered arrivals would let one block sent
	// just before every deadline retain a large range indefinitely.
	if ls.chainsyncBlockfetchTimeoutTimer != nil &&
		ls.batchBlocksApplied > appliedBefore {
		ls.armBlockfetchTimeoutForLocked(
			ls.activeBlockfetchConnId,
			blockfetchBusyTimeout,
		)
	}
	return nil
}

func (ls *LedgerState) blockfetchEventCurrent(e BlockfetchEvent) bool {
	if connIdKey(ls.blockfetchDiscardConnId) != "" &&
		sameConnectionId(e.ConnectionId, ls.blockfetchDiscardConnId) {
		return false
	}
	// A request released while still outstanding keeps streaming until its
	// terminal event. The connection can be the active one again by then, so
	// the connection alone does not say which request an event belongs to.
	if e.RequestId != 0 {
		released := ls.blockfetchReleasedRequestIds[connIdKey(e.ConnectionId)]
		if _, ok := released[e.RequestId]; ok {
			return false
		}
	}
	return sameConnectionId(e.ConnectionId, ls.activeBlockfetchConnId) ||
		(connIdKey(ls.shadowBlockfetchConnId) != "" &&
			sameConnectionId(e.ConnectionId, ls.shadowBlockfetchConnId))
}

func (ls *LedgerState) markBlockfetchPeerFailedLocked(
	connId ouroboros.ConnectionId,
) {
	if ls.failedBlockfetchConnIds == nil {
		ls.failedBlockfetchConnIds = make(map[string]ouroboros.ConnectionId)
	}
	ls.failedBlockfetchConnIds[connIdKey(connId)] = connId
}

func (ls *LedgerState) noteBlockfetchProgressContributorLocked(
	connId ouroboros.ConnectionId,
) {
	for _, contributor := range ls.blockfetchProgressContributors {
		if sameConnectionId(contributor, connId) {
			return
		}
	}
	ls.blockfetchProgressContributors = append(
		ls.blockfetchProgressContributors,
		connId,
	)
}

func (ls *LedgerState) blockfetchProgressContributorLocked(
	connId ouroboros.ConnectionId,
) bool {
	for _, contributor := range ls.blockfetchProgressContributors {
		if sameConnectionId(contributor, connId) {
			return true
		}
	}
	return false
}

func (ls *LedgerState) blockfetchPeerFailedLocked(
	connId ouroboros.ConnectionId,
) bool {
	failed, ok := ls.failedBlockfetchConnIds[connIdKey(connId)]
	return ok && sameConnectionId(failed, connId)
}

// withBlockfetchMutexReleased runs a metadata operation without holding the
// lock shared with chainsync handlers. Its caller must hold the mutex, and it
// always returns with the mutex held again.
func (ls *LedgerState) withBlockfetchMutexReleased(
	fn func() error,
) error {
	ls.chainsyncBlockfetchMutex.Unlock()
	defer ls.chainsyncBlockfetchMutex.Lock()
	return fn()
}

// withStableBlockfetchHeaderVerification keeps the blockfetch mutex out of
// the generation-lock order. ChainSync admission pins a generation before it
// takes the blockfetch mutex, so verification must release the mutex before
// the stable-context check takes the generation read lock.
func (ls *LedgerState) withStableBlockfetchHeaderVerification(
	blockfetchMutexHeld bool,
	verify func() error,
) (uint64, error) {
	if !blockfetchMutexHeld {
		return ls.withStableHeaderVerificationContext(verify)
	}
	var (
		generation uint64
		verifyErr  error
	)
	if err := ls.withBlockfetchMutexReleased(func() error {
		generation, verifyErr = ls.withStableHeaderVerificationContext(verify)
		return nil
	}); err != nil {
		return 0, err
	}
	return generation, verifyErr
}

func (ls *LedgerState) nextBlockfetchConnId() (ouroboros.ConnectionId, bool) {
	if connIdKey(ls.selectedBlockfetchConnId) != "" {
		return ls.selectedBlockfetchConnId, true
	}
	if connIdKey(ls.activeBlockfetchConnId) == "" {
		return ouroboros.ConnectionId{}, false
	}
	return ls.activeBlockfetchConnId, true
}

func (ls *LedgerState) restartQueuedBlockfetchAfterForkLocked(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) error {
	// When a batch is already in progress on a DIFFERENT connection, let it
	// complete rather than canceling it, exactly like
	// handoffPipelineOnSwitchLocked already does for a plain chain-selection
	// switch: the fetched blocks are canonical regardless of which peer
	// serves them, so tearing down a healthy in-flight batch buys nothing
	// and only wastes it. selectedBlockfetchConnId is retargeted below
	// regardless, so the NEXT batch uses connId once the current one
	// finishes (or times out / fails, which retries on the then-current
	// selection).
	//
	// This caller (tryResolveFork's "fork extends from current tip" branch)
	// runs on essentially every active-connection switch: the newly active
	// connection's next header almost never fits a header queue built by the
	// connection it replaced, so it resolves here as a from-current-tip
	// "fork". Before this fix, that unconditionally interrupted whatever
	// batch was in flight -- bypassing handoffPipelineOnSwitchLocked's
	// protection entirely via this side channel -- and
	// handleEventBlockfetchBlockDeferred only accepts blocks whose
	// connection matches the CURRENT activeBlockfetchConnId, silently
	// discarding every block already in flight from the batch just torn
	// down. If the active connection changes faster than one batch's
	// round-trip, every fetched block is discarded on arrival and the ledger
	// can never apply anything: observed live as a chain-switch storm with
	// confirmed zero block-apply progress even after the switch RATE was
	// bounded (see the chainselection anti-flap pin's SwitchBackCooldown).
	//
	// A restart requested for the SAME connection that is already fetching
	// still tears down and restarts unconditionally (below): the fork just
	// resolved may have extended the header queue with a wider or different
	// range than the in-flight request covers, and there is no "different
	// peer" to protect against here -- see
	// TestStartQueuedBlockfetchAfterForkRestartClearsShadowState, which
	// depends on this path resetting per-batch shadow state even when connId
	// is already the active connection.
	if ls.chainsyncBlockfetchReadyChan != nil &&
		!sameConnectionId(ls.activeBlockfetchConnId, connId) {
		ls.setSelectedBlockfetchConnId(connId)
		return nil
	}
	if ls.chainsyncBlockfetchReadyChan != nil {
		// The old protocol request cannot be cancelled. Keep late events from
		// being admitted after the replacement generation is installed when
		// the restart uses the same connection. A pre-queued "next" request
		// (see nextBlockfetchRequest) shares this same connection and is
		// equally abandoned by this restart, so it adds a second outstanding
		// request the discard latch must absorb before accepting the
		// replacement batch's events.
		ls.markBlockfetchRequestForDiscardLocked(ls.activeBlockfetchConnId)
		ls.discardNextBlockfetchRequestLocked()
		if ls.chainsyncBlockfetchTimeoutTimer != nil {
			ls.chainsyncBlockfetchTimeoutTimer.Stop()
			ls.chainsyncBlockfetchTimeoutTimer = nil
		}
		ls.activeBlockfetchTimeout = 0
		ls.chainsyncBlockfetchTimerGeneration++
		ls.chainsyncBlockfetchReadyMutex.Lock()
		if ls.chainsyncBlockfetchReadyChan != nil {
			close(ls.chainsyncBlockfetchReadyChan)
			ls.chainsyncBlockfetchReadyChan = nil
			ls.metrics.setBatchInFlight(false)
		}
		ls.chainsyncBlockfetchReadyMutex.Unlock()
		if err := ls.flushPendingBlockfetchBlocksDeferred(pending); err != nil {
			ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
			ls.setSelectedBlockfetchConnId(ouroboros.ConnectionId{})
			return fmt.Errorf(
				"failed to flush stale blockfetch batch before restart: %w",
				err,
			)
		}
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	}
	ls.setSelectedBlockfetchConnId(connId)
	return ls.startQueuedBlockfetchLocked(connId, pending)
}

// recoverBlockfetchRestartFailureLocked handles a failed
// restartQueuedBlockfetchAfterForkLocked call for the "fork extends from
// current tip" path. failedConnId's connection can die between the
// fork-resolution decision (made against the connection the fork-extending
// headers arrived on) and this dispatch -- notably via
// ConnectionRecycleRequestedEvent, which a rapid string of chain-selection
// reversals can itself trigger: a peer that loses the active connection
// mid-batch has its still-in-flight or queued blocks rejected as not
// extending the (now different) chain tip, and enough of those in a short
// window recycle it (see noteNonExtendingBlockRejection). Left unhandled
// here, the fork-extension headers just queued above stay queued with
// nothing ever scheduled to fetch their bodies -- observed live as
// continuous reselection with no block-apply progress at all, logged as
// "failed to start blockfetch after fork extension" / "failed to lookup
// connection ID".
//
// First retry against whatever connection chain selection currently has
// active, mirroring the fallback handleChainSwitchEvent already uses when
// its own handoff target is unavailable. If no live alternative exists (or
// it also fails), fall back to the same recovery
// ensureBlockfetchDrainingAfterForkQueueFailure uses for the sibling "queued
// headers with no active fetcher" failure: drop the stranded queue and
// request a fresh chainsync intersect, so the pipeline resumes on
// reconnect instead of idling forever.
//
// Must be called with ls.chainsyncBlockfetchMutex held.
func (ls *LedgerState) recoverBlockfetchRestartFailureLocked(
	failedConnId ouroboros.ConnectionId,
	restartErr error,
	pending *pendingPublishes,
) {
	if ls.config.GetActiveConnectionFunc != nil {
		if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil &&
			!sameConnectionId(*activeConnId, failedConnId) &&
			ls.isConnectionLive(*activeConnId) {
			if retryErr := ls.restartQueuedBlockfetchAfterForkLocked(*activeConnId, pending); retryErr == nil {
				ls.config.Logger.Info(
					"retried blockfetch restart after fork extension on the current active connection",
					"component",
					"ledger",
					"failed_connection_id",
					failedConnId.String(),
					"active_connection_id",
					activeConnId.String(),
					"error",
					restartErr,
				)
				return
			}
		}
	}
	ls.config.Logger.Warn(
		"failed to start blockfetch after fork extension, dropping queued headers and requesting chainsync re-sync",
		"component",
		"ledger",
		"error",
		restartErr,
		"connection_id",
		failedConnId.String(),
	)
	ls.clearQueuedHeaders()
	ls.requestChainsyncResync(
		failedConnId,
		event.ChainsyncResyncReasonForkExtensionRestartFailed,
		pending,
	)
}

// ensureBlockfetchDrainingAfterForkQueueFailure restarts blockfetch for
// already-queued headers when nothing is currently fetching them. The main
// header path does the same through ensureBlockfetchDrainingQueuedHeaders
// when it rejects a header with ErrHeaderQueueFull. This entry point is
// called after tryResolveFork's fork-extension branch fails to append a
// header path onto the chain's header queue (most commonly because the queue
// is already at ErrHeaderQueueFull capacity): its success path restarts
// blockfetch via restartQueuedBlockfetchAfterForkLocked, but a
// partial failure previously just returned without doing so. Once the queue
// is completely full and no blockfetch is in flight, every later header --
// from any peer, fork or not -- fails chain.AddBlockHeader's capacity check
// before it can ever reach the "should I start a fetch" logic, so nothing
// would ever schedule a new blockfetch again and the backlog would never
// drain (found in live-sync testing: the block-pipeline
// validate stage's extra CPU cost makes the header queue reachable at
// capacity more easily in practice, but this is a general, pre-existing gap
// in tryResolveFork, not specific to that flag -- reproduced live under
// BlockPipelineValidateEnabled, decode-only phase 1, and the pre-pipeline
// baseline alike).
//
// Unlike restartQueuedBlockfetchAfterForkLocked, this must not unconditionally
// interrupt an already-running batch: the same "queue full" outcome fires
// repeatedly, once per rejected header, while a healthy batch is still
// draining the existing backlog, and tearing that batch down every time
// would thrash forever instead of ever completing one.
func (ls *LedgerState) ensureBlockfetchDrainingAfterForkQueueFailure(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	ls.ensureBlockfetchDrainingQueuedHeaders(
		connId,
		event.ChainsyncResyncReasonForkQueueOverflowRestartFailed,
		pending,
	)
}

// ensureBlockfetchDrainingQueuedHeaders is
// ensureBlockfetchDrainingAfterForkQueueFailure with the re-sync reason
// supplied by the caller, so a failed restart names the path that hit the
// full queue.
func (ls *LedgerState) ensureBlockfetchDrainingQueuedHeaders(
	connId ouroboros.ConnectionId,
	resyncReason string,
	pending *pendingPublishes,
) {
	if ls.config.BlockfetchRequestRangeFunc == nil ||
		ls.chain.HeaderCount() == 0 {
		return
	}
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	if ls.chainsyncBlockfetchReadyChan != nil ||
		ls.blockfetchContinuationPending {
		return
	}
	// Go through startQueuedBlockfetchOnLocked, not startQueuedBlockfetchLocked
	// directly, so a successful start here retargets selectedBlockfetchConnId
	// the same guarded way every other connection-switching path does: capture
	// the selection before the call (which releases chainsyncBlockfetchMutex
	// around the network request), and only move it to connId afterward if no
	// concurrent path already moved it elsewhere. Calling
	// startQueuedBlockfetchLocked directly here left selectedBlockfetchConnId
	// unretargeted after a successful start, so the next batch's connection
	// pick (nextBlockfetchConnId, which prefers selectedBlockfetchConnId) could
	// still land on a stale peer instead of the one actually now fetching.
	if err := ls.startQueuedBlockfetchOnLocked(connId, pending); err != nil {
		ls.config.Logger.Warn(
			"failed to start blockfetch for queued headers after header-queue "+
				"rejection, dropping queued headers and requesting chainsync re-sync",
			"component", "ledger",
			"error", err,
			"connection_id", connId.String(),
			"reason", resyncReason,
		)
		// Nothing else schedules a fetch for these headers once the queue
		// is full and no blockfetch is in flight (see doc comment above):
		// leaving them queued after this failure would strand them
		// permanently. Clear them and ask for a fresh intersect instead,
		// matching noteBlockfetchRangeUnavailable's equivalent recovery.
		ls.clearQueuedHeaders()
		ls.requestChainsyncResync(connId, resyncReason, pending)
		return
	}
	// Logged once per episode: the in-flight guard above suppresses repeat
	// calls until this batch completes, so a recovered stall stays visible
	// without flooding the log.
	ls.config.Logger.Info(
		"started blockfetch for queued headers after header-queue rejection",
		"component", "ledger",
		"connection_id", connId.String(),
		"reason", resyncReason,
		"queued_headers", ls.chain.HeaderCount(),
	)
}

// blockfetchRangeFailureState counts definitive failures to obtain one
// specific queued range, identified by its start point. Keying by point is
// what lets the count survive the unrelated traffic that separates real
// failures.
type blockfetchRangeFailureState struct {
	slot  uint64
	hash  string
	count int
}

func (s blockfetchRangeFailureState) matches(point ocommon.Point) bool {
	return s.count > 0 &&
		s.slot == point.Slot &&
		s.hash == string(point.Hash)
}

// noteBlockfetchRangeProgress discards the failure record when the range it
// was tracking has now been delivered. Earlier misses against a range that
// turned out to be fetchable must not combine with a later unrelated miss, so
// a peer that was only briefly behind is never punished. Deliveries for any
// other range leave the record alone: they say nothing about whether the stuck
// range can be obtained.
func (ls *LedgerState) noteBlockfetchRangeProgress(point ocommon.Point) {
	if ls.blockfetchRangeFailure.matches(point) {
		ls.blockfetchRangeFailure = blockfetchRangeFailureState{}
	}
	if ls.nearTipTimeoutEscalation.matches(point) {
		ls.nearTipTimeoutEscalation = nearTipTimeoutEscalationState{}
	}
}

// noteBlockfetchRangeUnavailable records one definitive failed attempt to
// obtain the queued header range starting at start and, once that same range
// has failed blockfetchMaxSameRangeFailures times, drops the queue and asks
// for a fresh intersect. It reports whether it dropped the queue.
//
// Dropping the headers is the purpose rather than a side effect: while a
// header sits at the head of the queue, Chain.AddBlock rejects every locally
// forged block as not matching the first pending header, so a header whose
// body no peer can serve halts block production until it is cleared. This
// happens routinely after a tip slot battle, where two producers each roll
// their own block back in favour of the other's and neither can then serve
// the body the other queued.
func (ls *LedgerState) noteBlockfetchRangeUnavailable(
	connId ouroboros.ConnectionId,
	start ocommon.Point,
	reason string,
	pending *pendingPublishes,
) bool {
	if ls.chain == nil || ls.chain.HeaderCount() == 0 {
		return false
	}
	if start.Slot == 0 && len(start.Hash) == 0 {
		start, _ = ls.chain.HeaderRange(BlockfetchBatchSize)
	}
	if ls.blockfetchRangeFailure.matches(start) {
		ls.blockfetchRangeFailure.count++
	} else {
		ls.blockfetchRangeFailure = blockfetchRangeFailureState{
			slot:  start.Slot,
			hash:  string(start.Hash),
			count: 1,
		}
	}
	if ls.blockfetchRangeFailure.count < blockfetchMaxSameRangeFailures {
		return false
	}
	ls.config.Logger.Warn(
		"blockfetch could not obtain queued range, dropping queued headers and requesting chainsync re-sync",
		"component",
		"ledger",
		"connection_id",
		connId.String(),
		"remaining_headers",
		ls.chain.HeaderCount(),
		"range_start_slot",
		start.Slot,
		"range_start_hash",
		hex.EncodeToString(start.Hash),
		"range_failures",
		ls.blockfetchRangeFailure.count,
		"reason",
		reason,
	)
	// Start a fresh count: the peer may re-offer the same header, and it
	// must earn another full set of failures before the queue is dropped
	// again rather than being dropped on every later miss.
	ls.blockfetchRangeFailure = blockfetchRangeFailureState{}
	ls.blockfetchRequestRangeCleanup()
	ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	ls.clearQueuedHeaders()
	ls.requestChainsyncResync(
		connId,
		event.ChainsyncResyncReasonBlockfetchRangeUnavailable,
		pending,
	)
	return true
}

// nonExtendingBlockRejectionState counts recent "block does not fit chain
// tip" rejections (chain.BlockNotFitChainTipError) from one connection,
// bounded to nonExtendingBlockRejectionWindow. See
// nonExtendingBlockRejectionThreshold for why this is windowed rather than a
// simple consecutive streak.
type nonExtendingBlockRejectionState struct {
	windowStart time.Time
	count       int
}

// evaluateNonExtendingBlockRejection folds one more non-extending-block
// rejection into state at time now and reports whether the connection has
// now crossed nonExtendingBlockRejectionThreshold rejections inside
// nonExtendingBlockRejectionWindow. A gap since the window started that
// exceeds the window restarts the count at 1 instead of accumulating, so
// rejections spread thinly over a long connection lifetime never combine
// into a false flood. Pure and deterministic so it can be tested directly
// against synthetic timestamps, matching
// chainsyncrecycler.shouldRecycleLocalTipPlateau.
func evaluateNonExtendingBlockRejection(
	state nonExtendingBlockRejectionState,
	now time.Time,
) (nonExtendingBlockRejectionState, bool) {
	if state.count == 0 ||
		now.Sub(state.windowStart) > nonExtendingBlockRejectionWindow {
		state = nonExtendingBlockRejectionState{windowStart: now, count: 1}
	} else {
		state.count++
	}
	if state.count >= nonExtendingBlockRejectionThreshold {
		return nonExtendingBlockRejectionState{}, true
	}
	return state, false
}

// noteNonExtendingBlockRejection records one non-extending-block rejection
// from connId and, once evaluateNonExtendingBlockRejection reports the
// connection has crossed the bounded flood threshold, logs and queues a
// ConnectionRecycleRequestedEvent for it -- the same recycle mechanism
// header/crypto verification failures already use just above, applied to a
// peer that keeps serving blocks that do not extend the chain
// instead of the "ignore and keep retrying it as best peer" behavior that
// let one peer flood ~300k rejected blocks across four reconnects live.
//
// The caller must hold ls.chainsyncBlockfetchMutex, which guards
// ls.nonExtendingBlockRejections along with the rest of the blockfetch drain
// state.
func (ls *LedgerState) noteNonExtendingBlockRejection(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	pending *pendingPublishes,
) {
	key := connIdKey(connId)
	if key == "" {
		return
	}
	if ls.nonExtendingBlockRejections == nil {
		ls.nonExtendingBlockRejections = make(
			map[string]nonExtendingBlockRejectionState,
		)
	}
	next, shouldRecycle := evaluateNonExtendingBlockRejection(
		ls.nonExtendingBlockRejections[key],
		time.Now(),
	)
	if !shouldRecycle {
		ls.nonExtendingBlockRejections[key] = next
		return
	}
	delete(ls.nonExtendingBlockRejections, key)
	// Tests construct LedgerState without metrics; guard against a nil
	// Counter so the production codepath stays simple.
	if ls.metrics.nonExtendingBlockFloodRecycles != nil {
		ls.metrics.nonExtendingBlockFloodRecycles.Inc()
	}
	ls.config.Logger.Warn(
		"recycling connection after repeated non-extending block rejections",
		"component", "ledger",
		"connection_id", connId.String(),
		"slot", point.Slot,
		"hash", hex.EncodeToString(point.Hash),
		"threshold", nonExtendingBlockRejectionThreshold,
		"window", nonExtendingBlockRejectionWindow.String(),
	)
	if ls.config.EventBus == nil {
		return
	}
	pending.add(
		ls.config.EventBus,
		ConnectionRecycleRequestedEventType,
		event.NewEvent(
			ConnectionRecycleRequestedEventType,
			ConnectionRecycleRequestedEvent{
				ConnectionId: connId,
				Reason:       "non_extending_block_flood",
			},
		),
	)
}

// noteBlockAcceptedFromConn clears any non-extending-block rejection count
// tracked for connId. A connection that just extended the chain has proven
// it is not stuck replaying an abandoned fork, so rejections from before
// that success (a brief rollback race, a stale queued header) must not
// accumulate toward a later, unrelated flood.
func (ls *LedgerState) noteBlockAcceptedFromConn(
	connId ouroboros.ConnectionId,
) {
	key := connIdKey(connId)
	if key == "" {
		return
	}
	delete(ls.nonExtendingBlockRejections, key)
}

// startQueuedBlockfetchOnLocked starts the queued range on connId and, if that
// succeeds, retargets the blockfetch selection to it.
//
// Every path that moves the fetch to a different connection has to go through
// this rather than calling startQueuedBlockfetchLocked directly:
// nextBlockfetchConnId prefers selectedBlockfetchConnId over
// activeBlockfetchConnId, and the batch-completion continuation uses it to pick
// the connection for the next batch. Starting on one connection while the
// selection still names another therefore recovers a single batch from the
// working peer and sends the next one back to the peer that just failed.
//
// Callers that already own the selection (handoffPipelineOnSwitchLocked,
// handleEventChainsyncBlockHeaderWithPending, and the recovery replay, each of
// which assigns it first) may call startQueuedBlockfetchLocked directly. The
// header-driven start may begin on a connection other than the selected one;
// the selection is deliberately left on the header peer there, because the
// next batch asks selectInitialBlockfetchConn again.
func (ls *LedgerState) startQueuedBlockfetchOnLocked(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) error {
	// Retarget only once the start has actually succeeded. A failed attempt
	// leaves the model's selection available to the caller's fallback.
	//
	// Captured first because startQueuedBlockfetchLocked releases
	// chainsyncBlockfetchMutex around the network request: a connection switch
	// or close can install a newer selection while we are outside it, and this
	// retarget must not overwrite that. If the selection moved, the concurrent
	// writer's choice is the current one and wins.
	before := ls.selectedBlockfetchConnId
	if err := ls.startQueuedBlockfetchLocked(connId, pending); err != nil {
		return err
	}
	if sameConnectionId(ls.selectedBlockfetchConnId, before) {
		ls.setSelectedBlockfetchConnId(connId)
	}
	return nil
}

func (ls *LedgerState) startQueuedBlockfetchLocked(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) error {
	return ls.startQueuedBlockfetchLockedWithWaitSignal(connId, pending, nil)
}

// startQueuedBlockfetchLockedWithWaitSignal is the same scheduling path with
// an optional test synchronization signal for the prior-request drain.
func (ls *LedgerState) startQueuedBlockfetchLockedWithWaitSignal(
	connId ouroboros.ConnectionId,
	_ *pendingPublishes,
	waitStarted chan<- struct{},
) error {
	// The caller owns chainsyncBlockfetchMutex. Keep the reservation and
	// timeout state under that lock, but never hold it across the network
	// request below. BlockFetch delivers blocks from its protocol receive
	// goroutine, and that delivery waits for this same mutex in
	// handleEventBlockfetch. RequestRange parks until the client's in-flight
	// byte budget admits the range, and that budget is only released as the
	// previous request's blocks are delivered, so dispatching while holding
	// the mutex creates a lock cycle:
	//
	//   chainsync -> RequestRange in-flight wait -> blockfetch event ->
	//   ledger blockfetch mutex
	//
	// The lock is temporarily released around each external request and is
	// reacquired before any state is inspected or changed. Callers still own
	// the lock when this function returns.
	ls.stopQueuedBlockfetchFlush()
	if err := ls.waitForBlockfetchRequestLockedWithSignal(connId, waitStarted); err != nil {
		return err
	}
	if ls.ctx != nil {
		if err := ls.ctx.Err(); err != nil {
			return fmt.Errorf("blockfetch request canceled: %w", err)
		}
	}
	if ls.chain.HeaderCount() == 0 {
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		return nil
	}
	ls.chainsyncBlockfetchReadyChan = make(chan struct{})
	ls.metrics.setBatchInFlight(true)
	ls.activeBlockfetchConnId = connId
	// Reset per-batch shadow state. The normal batch-completion path
	// goes through blockfetchRequestRangeCleanup, which clears these,
	// but restartQueuedBlockfetchAfterForkLocked re-enters this
	// function without that helper, so resetting unconditionally here
	// prevents stale shadow IDs and dedup hashes from leaking across a
	// fork-restart.
	ls.shadowBlockfetchRequestDone = nil
	ls.shadowBlockfetchConnId = ouroboros.ConnectionId{}
	ls.shadowBlockReceivedHashes = nil
	ls.blockfetchProgressContributors = nil
	ls.resetBatchDeliveryLocked()
	ls.batchBlocksApplied = 0
	ls.blockfetchBatchChainGeneration = ls.chainRollbackGeneration.Load()
	ls.blockfetchBatchChainWithdrawals = ls.chain.BlockWithdrawalGeneration()
	ls.activeBlockfetchStart = time.Now()
	ls.firstBlockReceived = false
	// claimedHeaders is how many queued headers this dispatch covers: the
	// window is cut by count and by BlockfetchMaxRangeBytes, and the
	// pipelining prefetch below needs the count to skip past this batch's own
	// claimed range.
	headerStart, headerEnd, claimedHeaders := ls.chain.HeaderRangeAfterBytes(
		0,
		BlockfetchBatchSize,
		BlockfetchMaxRangeBytes,
	)
	ls.blockfetchRequestGeneration++
	primaryRequestGeneration := ls.blockfetchRequestGeneration
	ls.blockfetchPrimaryRequestGeneration = primaryRequestGeneration
	primaryRequestDone := ls.beginBlockfetchRequestLocked(connId)
	ls.activeBlockfetchRequestDone = primaryRequestDone
	ls.armBlockfetchTimeoutLocked(connId)
	batchReadyChan := ls.chainsyncBlockfetchReadyChan
	ls.chainsyncBlockfetchMutex.Unlock()
	primaryRequestId, err := ls.blockfetchRequestRangeStart(
		connId,
		headerStart,
		headerEnd,
	)
	if err != nil {
		ls.chainsyncBlockfetchMutex.Lock()
		// If a restart latched this unsent request, then drain its one count
		// here, so that the replacement batch is not dropped waiting for a
		// terminal event that never comes. Any other count belongs to an
		// earlier abandoned request whose late events must still be dropped.
		if ls.failedSendLatchedLocked(connId, primaryRequestDone, batchReadyChan) {
			ls.blockfetchDiscardBatchesRemaining--
			if ls.blockfetchDiscardBatchesRemaining <= 0 {
				ls.blockfetchDiscardConnId = ouroboros.ConnectionId{}
				ls.blockfetchDiscardBatchesRemaining = 0
			}
		}
		ls.endBlockfetchRequestLocked(connId, primaryRequestDone)
		if ls.blockfetchPrimaryRequestGeneration == primaryRequestGeneration {
			ls.blockfetchPrimaryRequestGeneration = 0
			ls.resetBlockfetchInFlightTimeoutsLocked()
		}
		// A blockfetch callback may have completed this batch, or a
		// callback may have started its continuation, while the request
		// was outside the lock. In either case the request error is stale
		// and must not tear down the newer batch.
		if ls.chainsyncBlockfetchReadyChan != batchReadyChan {
			return nil
		}
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		// A synchronous error here can no longer be NoBlocks: RequestRange
		// (unlike GetBlockRange, which this replaced) reports NoBlocks only
		// through RangeDoneFunc, delivered asynchronously as a BlockfetchEvent
		// and handled in handleEventBlockfetchBatchDone instead. What remains
		// here is a request that failed before ever being queued or sent --
		// connection lookup, context cancellation, or a protocol-shutdown
		// race -- none of which say anything about whether this range is
		// obtainable, so it must not poison noteBlockfetchRangeUnavailable's
		// count the way a genuine NoBlocks does.
		return err
	}
	ls.chainsyncBlockfetchMutex.Lock()
	ls.bindBlockfetchRequestIdLocked(
		connId,
		primaryRequestDone,
		primaryRequestId,
	)
	if ls.blockfetchPrimaryRequestGeneration == primaryRequestGeneration {
		ls.blockfetchPrimaryRequestGeneration = 0
		ls.resetBlockfetchInFlightTimeoutsLocked()
	}
	// The request can synchronously release a completed batch before it
	// returns (for example when a peer answers with an immediate empty
	// response). Do not dispatch shadow work for a batch that no longer
	// exists.
	if ls.chainsyncBlockfetchReadyChan != batchReadyChan {
		return nil
	}
	// Near tip: dispatch the same range to one shadow peer if any
	// tracked peer has already seen the first block header. Whichever
	// peer responds first wins; duplicates are dropped by hash. Skip
	// when the primary peer is already fast — the duplicate decode
	// cost on the loser path isn't worth the marginal latency win.
	//
	// Threshold: prefer median-based when enough peers have samples
	// (only shadow when the primary is in the slow tail of the
	// observed population). Fall back to the fixed 250ms cutoff when
	// the population is too small to trust a median.
	primaryFastEnough := false
	cutoffLabel := "fallback"
	hasPrimarySample := false
	if ls.config.BlockfetchLatencyFunc != nil {
		if primaryLatency, ok := ls.config.BlockfetchLatencyFunc(
			connId,
		); ok && primaryLatency > 0 {
			hasPrimarySample = true
			cutoff := shadowBlockfetchPrimarySlowThreshold
			if ls.config.BlockfetchLatencyMedianFunc != nil {
				if median, samples := ls.config.BlockfetchLatencyMedianFunc(); samples >= shadowBlockfetchMedianMinSamples &&
					median > 0 {
					cutoff = time.Duration(
						float64(median) *
							shadowBlockfetchMedianMultiplier,
					)
					cutoffLabel = "median"
				}
			}
			if primaryLatency < cutoff {
				primaryFastEnough = true
			}
		}
	}
	nearTip := ls.chain.HeaderCount() <= shadowBlockfetchMaxHeaders
	if !nearTip {
		// Deep catch-up: pre-queue a second range request on the same
		// connection for the headers immediately after this batch's own
		// claimed range, so the peer always has a next request in hand and
		// the pipeline never idles for a full round-trip at a batch
		// boundary. Mutually exclusive with the near-tip
		// shadow-peer dispatch below by construction, both gated on the same
		// nearTip value: shadow racing helps at tip, where the queue is too
		// short to have a "next" range to pre-fetch at all; pipelining helps
		// during bulk catch-up, where a shadow peer's duplicate-decode cost
		// buys nothing.
		ls.startQueuedBlockfetchPrefetchLocked(
			connId,
			claimedHeaders,
			batchReadyChan,
		)
	}
	if nearTip {
		gatePath := ""
		gateCutoff := cutoffLabel
		if !hasPrimarySample {
			gateCutoff = "no_sample"
		}
		switch {
		case primaryFastEnough:
			gatePath = "skipped_fast"
		case ls.config.PeersWithBlockFunc == nil ||
			ls.config.BlockfetchRequestRangeFunc == nil:
			// Wiring not present — count as skip but separate label.
			gatePath = "skipped_unwired"
		default:
			dispatched := false
			for _, shadowConn := range ls.config.PeersWithBlockFunc(
				connId,
				headerStart,
			) {
				if connIdKey(shadowConn) == "" ||
					sameConnectionId(shadowConn, connId) {
					continue
				}
				if ls.blockfetchShadowRequestsInFlight != nil {
					if _, inFlight := ls.blockfetchShadowRequestsInFlight[connIdKey(shadowConn)]; inFlight {
						continue
					}
				}
				// Publish the shadow owner before releasing the mutex so an
				// immediately returned block is accepted by the blockfetch
				// handler. Restore it if the request itself fails.
				ls.shadowBlockfetchConnId = shadowConn
				if ls.blockfetchShadowRequestsInFlight == nil {
					ls.blockfetchShadowRequestsInFlight = make(
						map[string]struct{},
					)
				}
				shadowConnKey := connIdKey(shadowConn)
				ls.blockfetchShadowRequestsInFlight[shadowConnKey] = struct{}{}
				shadowRequestDone := ls.beginBlockfetchRequestLocked(shadowConn)
				ls.shadowBlockfetchRequestDone = shadowRequestDone
				ls.chainsyncBlockfetchMutex.Unlock()
				shadowRequestId, err := ls.config.BlockfetchRequestRangeFunc(
					shadowConn,
					headerStart,
					headerEnd,
				)
				ls.chainsyncBlockfetchMutex.Lock()
				if err != nil {
					ls.endBlockfetchRequestLocked(shadowConn, shadowRequestDone)
				} else {
					ls.bindBlockfetchRequestIdLocked(
						shadowConn,
						shadowRequestDone,
						shadowRequestId,
					)
				}
				delete(ls.blockfetchShadowRequestsInFlight, shadowConnKey)
				if ls.chainsyncBlockfetchReadyChan != batchReadyChan {
					return nil
				}
				if err != nil {
					ls.shadowBlockfetchConnId = ouroboros.ConnectionId{}
					ls.shadowBlockfetchRequestDone = nil
					ls.config.Logger.Debug(
						"shadow blockfetch dispatch failed, trying next candidate",
						"component",
						"ledger",
						"shadow_connection_id",
						shadowConn.String(),
						"error",
						err,
					)
					continue
				}
				ls.config.Logger.Debug(
					"dispatched shadow blockfetch",
					"component", "ledger",
					"primary_connection_id", connId.String(),
					"shadow_connection_id", shadowConn.String(),
					"header_start_slot", headerStart.Slot,
				)
				dispatched = true
				break // one shadow is enough
			}
			if dispatched {
				gatePath = "dispatched"
			} else {
				gatePath = "skipped_no_peer"
			}
		}
		// Tests construct LedgerState without metrics; guard against
		// a nil CounterVec so the production codepath stays simple.
		if gatePath != "" && ls.metrics.shadowGateDecisions != nil {
			ls.metrics.shadowGateDecisions.WithLabelValues(
				gatePath,
				gateCutoff,
			).Inc()
		}
	}
	return nil
}

// startQueuedBlockfetchFromEventLocked schedules a continuation without
// running the blockfetch dispatch on the ledger.blockfetch subscriber. That
// dispatch blocks: it waits for the previous request's events to drain
// (waitForBlockfetchRequestLocked), and RequestRange itself parks until the
// client's in-flight byte budget admits the range. Both are released by
// events this same subscriber delivers, so dispatching from
// handleEventBlockfetchBatchDone would stall the only goroutine that can
// consume the following block and BatchDone events.
//
// The caller owns chainsyncBlockfetchMutex. The continuation worker acquires
// it before entering startQueuedBlockfetchLocked, so the pending flag closes
// the small gap where a chainsync handler could otherwise start a competing
// batch after the current handler releases the lock.
func (ls *LedgerState) startQueuedBlockfetchFromEventLocked(
	connId ouroboros.ConnectionId,
	resyncConnId ouroboros.ConnectionId,
	reason string,
) {
	if ls.closed.Load() || ls.blockfetchContinuationPending {
		return
	}
	ls.blockfetchContinuationPending = true
	ls.metrics.setContinuationPending(true)
	ls.blockfetchContinuationMu.Lock()
	if ls.closed.Load() {
		ls.signalChainsyncCapacityChangedLocked()
		ls.blockfetchContinuationPending = false
		ls.metrics.setContinuationPending(false)
		ls.blockfetchContinuationMu.Unlock()
		return
	}
	ls.blockfetchContinuationWG.Add(1)
	ls.blockfetchContinuationMu.Unlock()
	go func() {
		defer ls.blockfetchContinuationWG.Done()
		var pending pendingPublishes
		// This worker owns its pendingPublishes, so the drain registered
		// by the handler that scheduled it does not cover anything this
		// worker clears. Several paths below discard the header queue --
		// the explicit failure branch, and noteBlockfetchRangeUnavailable
		// reached through startQueuedBlockfetchOnLocked -- and
		// Chain.ClearHeaders enqueues the announcements' invalidation on
		// the chain-level sequencer. Undrained, those invalidations never
		// reach the vote manager, which goes on holding votes armed for
		// announcements whose ranking blocks were discarded. Registered
		// here rather than beside each clear, as handleEventChainsync
		// does, because the registration is idempotent per chain and the
		// flush below already runs outside chainsyncBlockfetchMutex.
		pending.drainChain(ls.chain)
		ls.chainsyncBlockfetchMutex.Lock()
		if ls.closed.Load() {
			ls.signalChainsyncCapacityChangedLocked()
			ls.blockfetchContinuationPending = false
			ls.metrics.setContinuationPending(false)
			ls.chainsyncBlockfetchMutex.Unlock()
			return
		}
		ls.signalChainsyncCapacityChangedLocked()
		ls.blockfetchContinuationPending = false
		ls.metrics.setContinuationPending(false)
		err := ls.startQueuedBlockfetchOnLocked(connId, &pending)
		if err != nil {
			// A continuation can race a peer disconnect just as the previous
			// batch completes. Try the next tracked peer before abandoning the
			// queued headers, matching the synchronous continuation path.
			retryConnId := ls.selectRetryBlockfetchConn(connId)
			if connIdKey(retryConnId) != "" &&
				!sameConnectionId(retryConnId, connId) {
				err = ls.startQueuedBlockfetchOnLocked(
					retryConnId,
					&pending,
				)
			}
			if err != nil {
				ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
				ls.clearQueuedHeaders()
				ls.requestChainsyncResync(
					resyncConnId,
					fmt.Sprintf("%s: %v", reason, err),
					&pending,
				)
			}
		}
		ls.chainsyncBlockfetchMutex.Unlock()
		pending.flush()
	}()
}

// blockfetchBatchStillCurrent reports whether the batch the pending blockfetch
// events belong to was requested against the chain segment and header queue the
// chain still holds. Two counters must both be unchanged since the request:
//   - the chain rollback generation, which a rollback holding
//     chainsyncBlockfetchMutex advances before it changes the chain and
//     restores if its preflight refuses;
//   - the chain's block-withdrawal generation, which every truncation advances
//     under the chain mutex, including rewinds that cannot hold
//     chainsyncBlockfetchMutex across the truncation because they publish
//     chain.update inline.
//
// It is passed to the chain as an admission predicate so the comparison and
// the tip mutation it guards happen under one lock; it is also used directly
// as a fast path, to drop a whole superseded batch without offering any of it
// to the chain. Callers must hold chainsyncBlockfetchMutex, which is what
// guards the batch's stamps; the chain calls it while holding its own mutex,
// and takes neither of the ledger's.
func (ls *LedgerState) blockfetchBatchStillCurrent() bool {
	return ls.blockfetchBatchChainGeneration ==
		ls.chainRollbackGeneration.Load() &&
		ls.blockfetchBatchChainWithdrawals ==
			ls.chain.BlockWithdrawalGeneration()
}

// discardStaleBlockfetchBatch drops blocks delivered for a batch that
// blockfetchBatchStillCurrent no longer accepts, releasing the
// deferred-header-validation bookkeeping each of them registered on arrival.
// It performs the same cleanup the flush does for a block the chain declines,
// minus the add.
//
// The batch is stale when either stamp moved since it was requested:
//   - the rollback generation: a rollback cleared the queued headers these
//     blocks were fetched against, so the chain would reject every one of them
//     anyway (their parent is no longer on the chain);
//   - the chain's block-withdrawal generation: a block the request was built
//     on was removed, by a rewind that may have left the queued headers in
//     place, so a block admitted now could land on a parent the chain no
//     longer holds.
//
// Nothing is lost by dropping them: any block still wanted is re-offered by
// chainsync and re-fetched by the next batch.
//
// The blockfetch range-failure record is deliberately left alone. These blocks
// never reached the chain, so they are not evidence that the range which is
// currently stuck can be obtained; clearing it here would reset the count that
// eventually drops an unservable queued header -- the header that blocks local
// forging, and the routine aftermath of the slot battle this path resolves.
func (ls *LedgerState) discardStaleBlockfetchBatch(
	pending []pendingBlockfetchEvent,
) error {
	err := ls.discardBlockfetchCopies(pending)
	ls.config.Logger.Warn(
		"discarding blockfetch blocks fetched before a chain rollback or block withdrawal",
		"component", "ledger",
		"block_count", len(pending),
		"batch_generation", ls.blockfetchBatchChainGeneration,
		"rollback_generation", ls.chainRollbackGeneration.Load(),
		"batch_withdrawals", ls.blockfetchBatchChainWithdrawals,
		"chain_withdrawals", ls.chain.BlockWithdrawalGeneration(),
	)
	return err
}

func (ls *LedgerState) discardBlockfetchCopy(
	point ocommon.Point, claim *deferredHeaderClaim,
) error {
	if !ls.releaseDeferredHeaderClaim(point, claim) {
		return nil
	}
	return ls.clearPersistentDeferredHeaderValidation(point, nil)
}

func (ls *LedgerState) discardBlockfetchCopies(pending []pendingBlockfetchEvent) error {
	var cleanupErr error
	for _, e := range pending {
		if err := ls.discardBlockfetchCopy(e.Point, e.deferredClaim); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("slot %d: %w", e.Point.Slot, err))
		}
	}
	return cleanupErr
}

// resetPendingBlockfetchEvents drops the unadmitted copies abandoned by a
// request cleanup or promotion. A failed delete can leave a conservative
// durable marker, but the abandoned copy no longer owns an in-memory claim.
func (ls *LedgerState) resetPendingBlockfetchEvents() {
	if err := ls.discardBlockfetchCopies(ls.pendingBlockfetchEvents); err != nil {
		ls.config.Logger.Warn(
			"failed to delete discarded deferred-header markers",
			"error", err,
			"component", "ledger",
		)
	}
	clear(ls.pendingBlockfetchEvents)
	ls.pendingBlockfetchEvents = ls.pendingBlockfetchEvents[:0]
}

// flushPendingBlockfetchBlocksDeferred is flushPendingBlockfetchBlocks that
// queues each committed block's chain.update onto pubs instead of letting the
// chain publish it inline. The blockfetch drain runs under
// chainsyncBlockfetchMutex; an inline, back-pressured chain.update publish
// there can park the drain with the mutex held, which then blocks
// handleEventChainsync on the same mutex and fills the ledger.chainsync buffer
// -- the preview drain deadlock. Queueing on the caller's pendingPublishes
// moves publication to after the mutex is released. A nil pubs publishes
// immediately (the unlocked / test path), per pendingPublishes' nil-receiver
// contract.
func (ls *LedgerState) flushPendingBlockfetchBlocksDeferred(
	pubs *pendingPublishes,
) error {
	if len(ls.pendingBlockfetchEvents) == 0 {
		return nil
	}
	pending := ls.pendingBlockfetchEvents
	ls.pendingBlockfetchEvents = ls.pendingBlockfetchEvents[:0]
	// If a rollback or a block withdrawal moved either of the batch's stamps
	// since it was requested, then discard its blocks rather than offer them
	// to the chain, so that none lands on a chain segment the batch was not
	// requested against. See blockfetchBatchStillCurrent.
	if !ls.blockfetchBatchStillCurrent() {
		if err := ls.discardStaleBlockfetchBatch(pending); err != nil {
			return err
		}
		return nil
	}
	// Commit each block before exposing it on the primary chain. The chain tip
	// is used immediately by fork detection, so batching blob writes behind an
	// already-advanced in-memory tip can strand the node on a fork when ancestor
	// lookups hit uncommitted state.
	for i, pendingEvent := range pending {
		// Recheck admission at the point where the chain serializes tip
		// mutations rather than relying on the batch-level fast path.
		evt, addBlockErr := ls.chain.AddBlockWithPointDeferredIf(
			ls.lifecycleContext(),
			pendingEvent.Block,
			pendingEvent.Point,
			nil,
			ls.blockfetchBatchStillCurrent,
		)
		if errors.Is(addBlockErr, chain.ErrBlockAddNotAdmitted) {
			// A rollback or a block withdrawal superseded this batch after
			// the fast path let it through: a reconcile or recovery rewind
			// runs without chainsyncBlockfetchMutex, so it can move the
			// withdrawal generation at any point. Every event still
			// unprocessed belongs to that same batch, so drop the remainder
			// in one go instead of offering each one to a chain that will
			// decline it for the same reason.
			return ls.discardStaleBlockfetchBatch(pending[i:])
		}
		if addBlockErr == nil {
			ls.finishDeferredHeaderClaim(pendingEvent.Point, pendingEvent.deferredClaim, true)
			ls.batchBlocksApplied++
			ls.metrics.markBlockAdded()
			// Only a body accepted by chain insertion proves that the tracked
			// range made progress. Received but rejected bodies retain the
			// failure record so the retry guard can act on them.
			ls.noteBlockfetchRangeProgress(pendingEvent.Point)
			// Defer this block's chain.update past chainsyncBlockfetchMutex
			// rather than publishing inline. AddBlockWithPointDeferred has
			// already enqueued evt on the chain's shared sequencer under
			// c.mutex (so it is ordered against a concurrent rollback in true
			// mutation order); register the chain so the caller drains that
			// sequencer once the mutex is released. See
			// flushPendingBlockfetchBlocksDeferred, pendingPublishes and
			// chain.Chain.PublishPendingChainUpdates.
			if evt.Type != "" {
				pubs.drainChain(ls.chain)
			}
			// Audit only after the body has extended the queued chain. A body
			// from an abandoned fetch may still be delivered after a fork
			// restart; auditing it here would poison producedTxs with stale
			// fork transactions.
			validationEnabled, _ := ls.validationStateSnapshot()
			ls.auditContinuationBlock(pendingEvent.BlockfetchEvent, validationEnabled)
			ls.checkSlotBattle(pendingEvent.BlockfetchEvent)
			// The block extended the chain, so the range it belongs to
			// is fetchable after all and any failure record for it is
			// stale. Noting it here rather than on arrival is what keeps
			// the count meaningful: the record exists to unstick a
			// queued header whose body cannot be applied, which is
			// exactly the state a delivered-but-never-applied block
			// leaves the queue in -- and, per
			// noteBlockfetchRangeUnavailable, the routine aftermath of a
			// tip slot battle, which is the case this path creates.
			ls.noteBlockfetchRangeProgress(pendingEvent.Point)
			// This connection just extended the chain, so it is not stuck
			// replaying an abandoned fork; forgive any earlier non-extending
			// rejections instead of letting them combine with a later,
			// unrelated flood.
			ls.noteBlockAcceptedFromConn(pendingEvent.ConnectionId)
			continue
		}
		if err := ls.discardBlockfetchCopy(pendingEvent.Point, pendingEvent.deferredClaim); err != nil {
			return errors.Join(err, ls.discardBlockfetchCopies(pending[i+1:]))
		}
		var notFitErr chain.BlockNotFitChainTipError
		var notMatchErr chain.BlockNotMatchHeaderError
		ignored := errors.As(addBlockErr, &notFitErr) ||
			errors.As(addBlockErr, &notMatchErr)
		if !ignored {
			return errors.Join(
				fmt.Errorf("failed processing block event: add chain block: %w", addBlockErr),
				ls.discardBlockfetchCopies(pending[i+1:]),
			)
		}
		ls.config.Logger.Warn(
			fmt.Sprintf(
				"ignoring blockfetch block: %s",
				addBlockErr,
			),
		)
		if errors.As(addBlockErr, &notMatchErr) {
			// Dropping the queue is only right when the queue this batch
			// was fetching is still the one in place: clearing a
			// replacement queue fork resolution has just filled is the
			// wedge itself. The rollback paths publish the new
			// generation before they touch the chain, so any mismatch a
			// rollback caused is observed here as a generation that has
			// already moved.
			if ls.blockfetchBatchStillCurrent() {
				ls.clearQueuedHeaders()
			}
		}
		if errors.As(addBlockErr, &notFitErr) {
			// A peer that keeps serving blocks that do not extend the chain
			// is never otherwise demoted: this error is deliberately
			// swallowed as "ignored" above rather than returned, so it never
			// reaches handleEventBlockfetch's recycle-on-error check. Track
			// it here instead.
			// Tests construct LedgerState without metrics; guard against a
			// nil Counter so the production codepath stays simple.
			if ls.metrics.nonExtendingBlockRejections != nil {
				ls.metrics.nonExtendingBlockRejections.Inc()
			}
			ls.noteNonExtendingBlockRejection(
				pendingEvent.ConnectionId,
				pendingEvent.Point,
				pubs,
			)
		}
		ls.checkSlotBattle(pendingEvent.BlockfetchEvent)
	}
	ls.chain.NotifyIterators()
	return nil
}

// GenesisBlockHash returns the Byron genesis hash from config, which is used
// as the block hash for the synthetic genesis block that holds genesis UTxO data.
// This mirrors how the Shelley epoch nonce uses the Shelley genesis hash.
func GenesisBlockHash(cfg *cardano.CardanoNodeConfig) ([32]byte, error) {
	if cfg == nil || cfg.ByronGenesisHash == "" {
		return [32]byte{}, errors.New(
			"byron genesis hash not available in config",
		)
	}
	hashBytes, err := hex.DecodeString(cfg.ByronGenesisHash)
	if err != nil {
		return [32]byte{}, fmt.Errorf("decode Byron genesis hash: %w", err)
	}
	if len(hashBytes) != 32 {
		return [32]byte{}, fmt.Errorf(
			"invalid Byron genesis hash length: expected 32 bytes, got %d",
			len(hashBytes),
		)
	}
	var hash [32]byte
	copy(hash[:], hashBytes)
	return hash, nil
}

// genesisStakeDelegations converts the delegators returned by the Shelley
// genesis parser into the metadata representation used by SetGenesisStaking.
// InitialPools includes both the legacy staking fields and the Musashi
// extraConfig fields, so using its result keeps those bootstrap formats in
// sync.
func genesisStakeDelegations(
	poolDelegators map[string][]lcommon.Address,
) (map[string]string, error) {
	ret := make(map[string]string)
	poolIDs := make([]string, 0, len(poolDelegators))
	for poolID := range poolDelegators {
		poolIDs = append(poolIDs, poolID)
	}
	slices.Sort(poolIDs)
	for _, poolID := range poolIDs {
		delegators := poolDelegators[poolID]
		for _, delegator := range delegators {
			stakeKeyHash := (&delegator).StakeKeyHash()
			stakeKeyHex := hex.EncodeToString(stakeKeyHash[:])
			if existingPoolID, ok := ret[stakeKeyHex]; ok {
				if existingPoolID == poolID {
					continue
				}
				return nil, fmt.Errorf(
					"stake key hash %s delegated to multiple genesis pools %s and %s",
					stakeKeyHex,
					existingPoolID,
					poolID,
				)
			}
			ret[stakeKeyHex] = poolID
		}
	}
	return ret, nil
}

func (ls *LedgerState) createGenesisBlock(ctx context.Context) error {
	// Get the Byron genesis hash to use as the synthetic block hash.
	// This mirrors how the Shelley epoch nonce uses the Shelley genesis hash.
	genesisHash, err := GenesisBlockHash(ls.config.CardanoNodeConfig)
	if err != nil {
		return fmt.Errorf("get genesis block hash: %w", err)
	}
	hasGenesis, err := ls.ledgerDB().HasGenesisCbor(0, genesisHash[:])
	if err != nil {
		return fmt.Errorf("checking genesis CBOR: %w", err)
	}
	if !hasGenesis {
		hasAnyGenesis, err := ls.ledgerDB().HasAnyGenesisCbor(0)
		if err != nil {
			return fmt.Errorf("checking existing genesis CBOR: %w", err)
		}
		if hasAnyGenesis {
			return fmt.Errorf(
				"stored synthetic genesis does not match configured genesis hash %s",
				hex.EncodeToString(genesisHash[:]),
			)
		}
	}

	// bootstrappedFromMithril is true only on the fall-through path below:
	// a chain already past origin whose genesis CBOR was never created,
	// which happens specifically when a Mithril bootstrap imported ledger
	// state and ImmutableDB blocks without going through this function
	// first. Captured once, here, rather than re-read inline further
	// down: this function's only caller runs it once at startup before
	// any concurrent chain-extension could move currentTip, so a single
	// snapshot is representative for the whole call.
	bootstrappedFromMithril := ls.currentTip.Point.Slot > 0 ||
		len(ls.currentTip.Point.Hash) > 0
	if bootstrappedFromMithril {
		// Validate existing chain data matches the current genesis config.
		// If genesis CBOR exists in the blob store with the expected hash,
		// the database was created with a matching genesis. Older databases
		// may still be missing the slot-0 network-state baseline.
		if hasGenesis {
			if err := ls.ensureGenesisConstitution(nil); err != nil {
				return err
			}
			// Databases created before the committee was seeded reach
			// only this branch, so the backfill has to run here too --
			// a node already synced from genesis is exactly the one
			// missing its committee rows.
			if err := ls.ensureGenesisCommittee(ctx, nil); err != nil {
				return err
			}
			return ls.ensureGenesisNetworkState()
		}
		// Genesis CBOR missing (e.g., after Mithril bootstrap which
		// imports ledger state and ImmutableDB blocks but does not
		// create the synthetic genesis block). Fall through to
		// create it now. All storage operations are idempotent.
		ls.config.Logger.Info(
			"genesis block CBOR missing, creating it now",
			"component", "ledger",
		)
	}

	txn, err := ls.ledgerDB().BlockBatchTransactionContext(ctx)
	if err != nil {
		return err
	}
	err = ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		utxoSet, err := buildGenesisUtxoSet(
			ls.config.CardanoNodeConfig, genesisHash, ls.config.Logger,
		)
		if err != nil {
			return err
		}
		shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
		txUtxos := utxoSet.txUtxos
		utxoOffsets := utxoSet.offsets
		blockCbor := utxoSet.blockCbor
		genesisReserves := utxoSet.reserves
		genesisUtxos := utxoSet.utxos

		// Store synthetic genesis block CBOR.
		// We use SetGenesisCbor to avoid creating a block index entry that
		// would cause the chain iterator to include it (genesis is already
		// handled separately during initialization).
		if err := ls.ledgerDB().SetGenesisCbor(0, genesisHash[:], blockCbor, txn); err != nil {
			return fmt.Errorf("store genesis cbor: %w", err)
		}

		// Store each genesis transaction with its UTxOs -- but only for a
		// from-genesis sync. A Mithril-bootstrapped node's imported ledger
		// snapshot already reflects the *current*, correct live/spent
		// status of every genesis output as of the bootstrap point: a
		// genesis UTxO still unspent there is already present in that
		// import, and one spent at any point before it is correctly
		// absent. This function has no way to tell those two cases apart
		// from genesis data alone (it never replayed the history between
		// slot 0 and the bootstrap point), so inserting these rows here
		// would either duplicate an already-imported live UTxO or
		// resurrect one genuinely spent long ago as live again --
		// exactly the divergence found via
		// node-parity against a real cardano-node. The synthetic
		// genesis block CBOR above is still stored unconditionally: other
		// code depends on it existing structurally (e.g. this function's
		// own HasGenesisCbor short-circuit above, and the Shelley genesis
		// hash used elsewhere), independent of whether its per-output
		// UTxOs are (re-)inserted into the live UTxO store.
		if !bootstrappedFromMithril {
			genesisEvt := UtxoEvent{
				Point: ocommon.Point{Slot: 0, Hash: genesisHash[:]},
				Cause: UtxoChangeGenesis,
			}
			for _, utxos := range txUtxos {
				for _, u := range utxos {
					id := u.Id.Id()
					c, err := outputCbor(u.Output)
					if err != nil {
						return fmt.Errorf(
							"encode genesis output %x#%d: %w",
							id[:], u.Id.Index(), err,
						)
					}
					genesisEvt.Added = append(genesisEvt.Added, UtxoOutput{
						Ref: models.UtxoId{
							Hash: append([]byte(nil), id[:]...),
							Idx:  u.Id.Index(),
						},
						Cbor: c,
					})
				}
			}
			// Staged before the genesis transactions are written: their
			// stake refresh reads the live UTxO set when it is the only
			// copy, and must see these outputs as the metadata rows would
			// be. Genesis leaves the ledger at origin, which resume cannot
			// roll back to, so it records no tip.
			// Cut so each live-set write stays inside the transaction limits
			// however many genesis outputs there are.
			for _, part := range splitUtxoEvent(genesisEvt) {
				ls.publishUtxoEventAfterCommit(ctx, txn, part, nil)
			}
			// Sorted, so every store assigns the same surrogate ids.
			for _, txHashArray := range slices.SortedFunc(
				maps.Keys(txUtxos),
				func(a, b [32]byte) int { return bytes.Compare(a[:], b[:]) },
			) {
				utxos := txUtxos[txHashArray]
				if err := ls.ledgerDB().SetGenesisTransaction(
					ctx,
					txHashArray[:],
					genesisHash[:],
					utxos,
					utxoOffsets,
					txn,
				); err != nil {
					return fmt.Errorf(
						"set genesis transaction %x: %w",
						txHashArray[:8],
						err,
					)
				}
			}
		}

		// The initial reserves are the maximum supply that was not placed in
		// circulation by either genesis configuration. All later epoch, MIR,
		// governance, and donation updates build from this slot-0 baseline.
		if err := ls.ledgerDB().SetNetworkState(
			0,
			genesisReserves,
			0,
			txn,
		); err != nil {
			return fmt.Errorf("set genesis network state: %w", err)
		}

		// The delayed reward calculation reads the ADA pots row for epoch
		// newEpoch-1, so the boundary into epoch 1 reads epoch 0's. Every
		// later epoch's row is written by SaveRewardAdaPotsForEpoch at its
		// own rollover; epoch 0 has no rollover, so its row is the same
		// slot-0 baseline written above. Fees are 0 because no epoch
		// precedes epoch 0.
		if err := ls.saveGenesisRewardAdaPots(
			genesisReserves,
			txn,
		); err != nil {
			return err
		}

		if bootstrappedFromMithril {
			ls.config.Logger.Info(
				"stored synthetic genesis block CBOR; skipped inserting "+
					"genesis UTxOs (already reflected by the Mithril-"+
					"imported ledger snapshot)",
				"component", "ledger",
				"genesis_transactions", len(txUtxos),
				"genesis_utxos", len(genesisUtxos),
				"treasury", 0,
				"reserves", genesisReserves,
			)
		} else {
			ls.config.Logger.Info(
				fmt.Sprintf("stored %d genesis transactions with %d total UTxOs",
					len(txUtxos),
					len(genesisUtxos),
				),
				"component", "ledger",
				"treasury", 0,
				"reserves", genesisReserves,
			)
		}

		// Load genesis staking data (pool registrations + delegations) --
		// but only for a from-genesis sync, for the same reason genesis
		// UTxO insertion is skipped above.
		// SetGenesisStaking upserts current-state pool/delegation rows
		// (ON CONFLICT ... DO UPDATE), and a Mithril-bootstrapped node's
		// imported ledger snapshot (ledgerstate/import.go's
		// importCertState) already reflects the correct *current*
		// pool/delegation state as of the bootstrap point -- reapplying
		// stale genesis-config values here would resurrect a pool or
		// delegation genuinely retired/changed long before the bootstrap
		// point, the same resurrection bug Mithril bootstrap had for UTxOs.
		genesisPools, poolDelegators, err := initialPools(shelleyGenesis)
		if err != nil {
			return fmt.Errorf("parse genesis staking: %w", err)
		}
		genesisStake, err := genesisStakeDelegations(poolDelegators)
		if err != nil {
			return fmt.Errorf("parse genesis stake delegations: %w", err)
		}
		if !bootstrappedFromMithril &&
			(len(genesisPools) > 0 || len(genesisStake) > 0) {
			ls.config.Logger.Info(
				fmt.Sprintf(
					"loading genesis staking: %d pools, %d delegations",
					len(genesisPools),
					len(genesisStake),
				),
				"component", "ledger",
			)
			if err := ls.ledgerDB().SetGenesisStakingWithDeposits(
				genesisPools,
				genesisStake,
				uint64(shelleyGenesis.ProtocolParameters.KeyDeposit),
				uint64(shelleyGenesis.ProtocolParameters.PoolDeposit),
				genesisHash[:],
				txn,
			); err != nil {
				return fmt.Errorf("set genesis staking: %w", err)
			}
		}

		// Load Conway genesis bootstrap data (initial DReps and
		// stake/vote delegations). The conway-genesis.json may declare
		// pre-existing DReps and delegations for test networks; mainnet
		// has none. Same bootstrappedFromMithril guard as genesis
		// staking above, for the same reason: SetGenesisGovernance
		// upserts current-state DRep/delegation rows that a Mithril
		// import has already populated correctly.
		conwayGenesis := ls.config.CardanoNodeConfig.ConwayGenesis()
		if !bootstrappedFromMithril && conwayGenesis != nil &&
			(len(conwayGenesis.InitialDReps) > 0 ||
				len(conwayGenesis.Delegs) > 0) {
			ls.config.Logger.Info(
				fmt.Sprintf(
					"loading genesis governance: %d initial dreps, %d delegations",
					len(conwayGenesis.InitialDReps),
					len(conwayGenesis.Delegs),
				),
				"component", "ledger",
			)
			if err := ls.ledgerDB().SetGenesisGovernance(
				conwayGenesis.InitialDReps,
				conwayGenesis.Delegs,
				genesisHash[:],
				txn,
			); err != nil {
				return fmt.Errorf("set genesis governance: %w", err)
			}
		}

		// The Conway genesis constitution is the chain's enacted
		// constitution until a NewConstitution action replaces it, and
		// guardrails validation needs it from the first block.
		if err := ls.ensureGenesisConstitution(txn); err != nil {
			return err
		}

		// The Conway genesis committee is seated from the Chang hard fork
		// and any of its members not yet touched by a later UpdateCommittee
		// action must be recognized for hot-key authorization/resignation.
		if err := ls.ensureGenesisCommittee(ctx, txn); err != nil {
			return err
		}

		return nil
	})
	return err
}

// ensureGenesisConstitution records the Conway genesis constitution as the
// chain's slot-0 constitution when the ledger holds no constitution yet, and
// replaces a current slot-0 row whose anchor URL, anchor hash or guardrails
// hash differs from the genesis values, which repairs a store seeded from a
// since-corrected genesis.
//
// The lookup returns the highest non-deleted added_slot, so a constitution
// enacted by a later NewConstitution action, or imported from a ledger-state
// snapshot, is always preferred over the slot-0 row and is never touched. A
// slot-0 row already equal to genesis writes nothing, which keeps restart and
// genesis replay idempotent.
func (ls *LedgerState) ensureGenesisConstitution(txn ledgerdb.Txn) error {
	genesisConstitution, err := governance.ConstitutionFromGenesis(
		ls.config.CardanoNodeConfig.ConwayGenesis(),
	)
	if err != nil {
		return fmt.Errorf("parse genesis constitution: %w", err)
	}
	if genesisConstitution == nil {
		return nil
	}
	existing, err := ls.ledgerDB().GetConstitution(txn)
	if err != nil {
		return fmt.Errorf("get existing constitution: %w", err)
	}
	if existing != nil {
		if existing.AddedSlot != 0 ||
			(existing.AnchorURL == genesisConstitution.AnchorURL &&
				bytes.Equal(existing.AnchorHash, genesisConstitution.AnchorHash) &&
				bytes.Equal(existing.PolicyHash, genesisConstitution.PolicyHash)) {
			return nil
		}
	}
	if err := ls.ledgerDB().SetConstitution(genesisConstitution, txn); err != nil {
		return fmt.Errorf("set genesis constitution: %w", err)
	}
	ls.config.Logger.Info(
		"recorded Conway genesis constitution",
		"component", "ledger",
		"anchor_url", genesisConstitution.AnchorURL,
		"guardrails_script_hash",
		hex.EncodeToString(genesisConstitution.PolicyHash),
	)
	return nil
}

// ensureGenesisCommittee seeds the Conway genesis Constitutional Committee
// members from conway-genesis.json's committee section for any cold
// credential that has no committee_member row yet.
//
// Only two paths ever write committee_member: UpdateCommittee enactment
// (ledger/governance/enact.go) and Mithril snapshot import
// (ledgerstate/import.go). Neither seeds the committee actually seated at the
// Chang hard fork, so an original genesis member
// that no later UpdateCommittee has ever touched has no row at all, and any
// operation on its cold credential -- hot-key authorization, resignation --
// is rejected as "not a CC member" even though the real chain has recognized
// it since genesis.
//
// Checking each credential against the existing (including soft-deleted) set
// before inserting makes this safe for a chain replayed from genesis: a
// credential a later UpdateCommittee has since re-elected or removed already
// has a row, so its real history is left alone instead of being reverted to
// genesis state. A Mithril import whose snapshot slot is in Conway or later
// is different. Its committee is an authoritative current-state snapshot, so an
// absent genesis credential means it is not seated and must not be inferred
// from missing local history: it is recorded as removed (soft-deleted at slot
// 0) rather than seated, and a live slot-0 seat an earlier startup inferred
// for it is recorded the same way. A pre-Conway import has no committee state
// yet, so it retains the genesis members for the later hard fork.
func (ls *LedgerState) ensureGenesisCommittee(
	ctx context.Context,
	txn ledgerdb.Txn,
) error {
	conwayGenesis := ls.config.CardanoNodeConfig.ConwayGenesis()
	if conwayGenesis == nil {
		// Without the genesis the committee is seeded from nothing, so
		// committee-dependent rules reject every credential until a
		// snapshot or an enacted action supplies members.
		ls.config.Logger.Warn(
			"conway genesis not configured, genesis committee not seeded",
			"component", "ledger",
		)
		return nil
	}
	if len(conwayGenesis.Committee.Members) == 0 {
		return nil
	}
	genesisMembers := make(
		[]*models.CommitteeMember,
		0,
		len(conwayGenesis.Committee.Members),
	)
	for raw, expiry := range conwayGenesis.Committee.Members {
		tag, hash, err := parseGenesisCommitteeCredential(raw)
		if err != nil {
			return fmt.Errorf("genesis committee credential %q: %w", raw, err)
		}
		expiresEpoch, err := genesisCommitteeExpiryEpoch(expiry)
		if err != nil {
			return fmt.Errorf("genesis committee credential %q: %w", raw, err)
		}
		genesisMembers = append(genesisMembers, &models.CommitteeMember{
			ColdCredentialTag: tag,
			ColdCredHash:      hash,
			ExpiresEpoch:      expiresEpoch,
			TermStartSlot:     0,
			TermStartSlotSet:  true,
			AddedSlot:         0,
		})
	}
	var removedSlot *uint64
	var unseatSeeded bool
	mithrilBoundary, err := ls.ledgerDB().ImportedLedgerStateBoundarySlotStrict(txn)
	if err != nil {
		return fmt.Errorf(
			"read Mithril boundary before seeding genesis committee: %w",
			err,
		)
	}
	if mithrilBoundary > 0 {
		// The era is the snapshot's, not the tip's: a node that imported a
		// pre-Conway snapshot and has since synced into Conway holds no
		// imported committee to treat as authoritative.
		boundaryEpoch, err := ls.ledgerDB().GetEpochBySlot(mithrilBoundary, txn)
		if err != nil {
			return fmt.Errorf(
				"read snapshot epoch before seeding genesis committee: %w",
				err,
			)
		}
		if boundaryEpoch == nil {
			return fmt.Errorf(
				"snapshot boundary slot %d has no persisted epoch",
				mithrilBoundary,
			)
		}
		// A Conway-or-later snapshot's committee is authoritative, so a
		// genesis member without a row was removed before it. Recording
		// that removal at slot 0 keeps include-deleted history non-empty
		// (a NoConfidence snapshot has no committee rows at all) and
		// survives any rollback, which only restores rows deleted after
		// the rollback slot.
		if boundaryEpoch.EraId >= eras.ConwayEraDesc.Id {
			removedSlot = new(uint64)
			// The import writes its committee at the snapshot epoch's start
			// slot, so only a snapshot epoch starting after slot 0 separates
			// an imported seat from a genesis seed.
			unseatSeeded = boundaryEpoch.StartSlot > 0
		}
	}
	existing, err := ls.ledgerDB().GetCommitteeMembersIncludeDeleted(ctx, txn)
	if err != nil {
		return fmt.Errorf("get existing committee members: %w", err)
	}
	genesisKeys := make(map[string]struct{}, len(genesisMembers))
	for _, member := range genesisMembers {
		genesisKeys[(models.CommitteeCredential{
			CredentialTag: member.ColdCredentialTag,
			Credential:    member.ColdCredHash,
		}).Key()] = struct{}{}
	}
	seen := make(map[string]struct{}, len(existing))
	var unseat []models.CommitteeCredential
	for _, member := range existing {
		credential := models.CommitteeCredential{
			CredentialTag: member.ColdCredentialTag,
			Credential:    member.ColdCredHash,
		}
		key := credential.Key()
		seen[key] = struct{}{}
		// A live slot-0 genesis row over such a snapshot was seated by an
		// earlier startup that seeded absent genesis members; enactment
		// writes at its own slot. Record that seat as the removal it
		// stands for.
		if _, genesis := genesisKeys[key]; genesis && unseatSeeded &&
			member.AddedSlot == 0 && member.DeletedSlot == nil {
			unseat = append(unseat, credential)
		}
	}
	if len(unseat) > 0 {
		if err := ls.ledgerDB().SoftDeleteCommitteeMembers(
			ctx, unseat, 0, txn,
		); err != nil {
			return fmt.Errorf("unseat genesis committee members: %w", err)
		}
		ls.config.Logger.Info(
			fmt.Sprintf(
				"unseated %d genesis committee member(s) absent from the Mithril snapshot",
				len(unseat),
			),
			"component", "ledger",
		)
	}
	newMembers := make(
		[]*models.CommitteeMember,
		0,
		len(genesisMembers),
	)
	for _, member := range genesisMembers {
		key := (models.CommitteeCredential{
			CredentialTag: member.ColdCredentialTag,
			Credential:    member.ColdCredHash,
		}).Key()
		if _, ok := seen[key]; ok {
			continue
		}
		member.DeletedSlot = removedSlot
		newMembers = append(newMembers, member)
	}
	if len(newMembers) == 0 {
		return nil
	}
	// Sort by full cold credential identity so the auto-increment ID assigned
	// by the DB is stable across nodes (Go map iteration is random).
	slices.SortFunc(newMembers, func(a, b *models.CommitteeMember) int {
		if cmp := bytes.Compare(a.ColdCredHash, b.ColdCredHash); cmp != 0 {
			return cmp
		}
		return int(a.ColdCredentialTag) - int(b.ColdCredentialTag)
	})
	if err := ls.ledgerDB().SetCommitteeMembers(ctx, newMembers, txn); err != nil {
		return fmt.Errorf("set genesis committee members: %w", err)
	}
	ls.config.Logger.Info(
		fmt.Sprintf(
			"recorded %d Conway genesis committee member(s)",
			len(newMembers),
		),
		"removed", removedSlot != nil,
		"component", "ledger",
	)
	return nil
}

// genesisCommitteeExpiryEpoch converts a conway-genesis.json committee member
// expiry epoch to the unsigned epoch the store records.
//
// The genesis committee section models the expiry as a bare JSON number, so
// gouroboros decodes it into a signed int (conway.ConwayGenesisCommittee's
// Members map is map[string]int). A negative value is malformed genesis: a
// straight conversion would wrap it to a near-maximum uint64 and silently seat
// the member with an effectively unbounded term, which no later epoch boundary
// would ever expire. Refuse it the same way an unparseable credential is
// refused rather than committing a term the real chain never granted.
func genesisCommitteeExpiryEpoch(expiry int) (uint64, error) {
	if expiry < 0 {
		return 0, fmt.Errorf("negative expiry epoch %d", expiry)
	}
	return uint64(expiry), nil
}

// parseGenesisCommitteeCredential decodes a conway-genesis.json committee
// member map key, formatted as "keyHash-<hex>" or "scriptHash-<hex>" (see
// gouroboros's common.Credential.UnmarshalJSON, which this mirrors for the
// bare map-key string rather than a quoted JSON value).
func parseGenesisCommitteeCredential(raw string) (uint8, []byte, error) {
	var tag uint8
	var hexPart string
	switch {
	case strings.HasPrefix(raw, "keyHash-"):
		tag = lcommon.CredentialTypeAddrKeyHash
		hexPart = raw[len("keyHash-"):]
	case strings.HasPrefix(raw, "scriptHash-"):
		tag = lcommon.CredentialTypeScriptHash
		hexPart = raw[len("scriptHash-"):]
	default:
		return 0, nil, errors.New("unknown credential prefix")
	}
	hash, err := hex.DecodeString(hexPart)
	if err != nil {
		return 0, nil, fmt.Errorf("decode credential hash: %w", err)
	}
	if len(hash) != 28 {
		return 0, nil, errors.New("credential hash is wrong length")
	}
	return tag, hash, nil
}

// ensureGenesisNetworkState initializes the slot-0 treasury/reserves baseline
// for a matching pre-existing genesis database that has no network-state rows.
func (ls *LedgerState) ensureGenesisNetworkState() error {
	state, err := ls.ledgerDB().GetNetworkState(nil)
	if err != nil {
		return fmt.Errorf("get existing network state: %w", err)
	}
	pots, err := ls.ledgerDB().GetRewardAdaPots(0, nil)
	if err != nil {
		return fmt.Errorf("get existing epoch 0 reward ADA pots: %w", err)
	}
	if state != nil && pots != nil {
		return nil
	}

	byronUtxos, err := ls.config.CardanoNodeConfig.ByronGenesis().GenesisUtxos()
	if err != nil {
		return fmt.Errorf("generate Byron genesis UTxOs: %w", err)
	}
	shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis()
	shelleyUtxos, err := shelleyGenesis.GenesisUtxos()
	if err != nil {
		return fmt.Errorf("generate Shelley genesis UTxOs: %w", err)
	}
	reserves, err := epochengine.GenesisReserveBalance(
		shelleyGenesis.MaxLovelaceSupply,
		slices.Concat(byronUtxos, shelleyUtxos),
	)
	if err != nil {
		return fmt.Errorf("calculate genesis reserves: %w", err)
	}
	if state == nil {
		if err := ls.ledgerDB().SetNetworkState(
			0, reserves, 0, nil,
		); err != nil {
			return fmt.Errorf("set missing genesis network state: %w", err)
		}
		ls.config.Logger.Info(
			"initialized missing genesis network state",
			"component", "ledger",
			"treasury", 0,
			"reserves", reserves,
		)
	}
	// Both rows describe the same slot-0 baseline, but they are written by
	// different code paths and a database created before the epoch 0 ADA pots
	// row existed can carry one without the other. Seeding it is not a repair
	// of a mis-synced chain: the row is derived entirely from genesis
	// configuration, and after the 0->1 boundary has passed nothing reads it.
	if pots == nil {
		if err := ls.saveGenesisRewardAdaPots(reserves, nil); err != nil {
			return err
		}
		ls.config.Logger.Info(
			"initialized missing genesis reward ADA pots",
			"component", "ledger",
			"epoch", 0,
			"treasury", 0,
			"reserves", reserves,
		)
	}
	return nil
}

// saveGenesisRewardAdaPots writes the epoch 0 reward ADA pots row: the slot-0
// treasury/reserves baseline with an empty fee pot. It is the pot input the
// boundary into epoch 1 reads, so a network whose epoch 0 is already
// Shelley-era applies that boundary's monetary expansion and treasury tax
// instead of skipping it.
func (ls *LedgerState) saveGenesisRewardAdaPots(
	reserves uint64,
	txn ledgerdb.Txn,
) error {
	if err := ls.ledgerDB().SaveRewardAdaPots(&models.RewardAdaPots{
		Epoch:        0,
		Treasury:     0,
		Reserves:     types.Uint64(reserves),
		Fees:         0,
		CapturedSlot: 0,
	}, txn); err != nil {
		return fmt.Errorf("save genesis reward ADA pots: %w", err)
	}
	return nil
}

// buildGenesisBlockCbor creates a CBOR structure representing a synthetic
// genesis block containing transactions with outputs. The structure is:
//
//	[                                    // block: array of transactions
//	  {0: tx_hash, 1: [output, ...]},    // transaction 1
//	  {0: tx_hash, 1: [output, ...]},    // transaction 2
//	  ...
//	]
//
// It populates utxoOffsets with the byte offset of each output within the block.
// Unlike a search-based approach, this function tracks exact byte positions during
// CBOR construction to avoid any possibility of false matches.
// The blockHash parameter is the Byron genesis hash used as the synthetic block hash.
func buildGenesisBlockCbor(
	txHashes [][32]byte,
	txUtxos map[[32]byte][]lcommon.Utxo,
	utxoOffsets map[database.UtxoRef]database.CborOffset,
	blockHash [32]byte,
) ([]byte, error) {
	var buf bytes.Buffer

	// Write outer array header for transactions
	writeCborArrayHeader(&buf, len(txHashes))

	for _, txHash := range txHashes {
		utxos := txUtxos[txHash]

		// Sort outputs by index for deterministic ordering
		slices.SortFunc(utxos, func(a, b lcommon.Utxo) int {
			ai, bi := uint64(a.Id.Index()), uint64(b.Id.Index())
			if ai < bi {
				return -1
			} else if ai > bi {
				return 1
			}
			return 0
		})

		// Write map header with 2 entries: {0: txhash, 1: outputs}
		writeCborMapHeader(&buf, 2)

		// Key 0: tx hash
		writeCborUint(&buf, 0)
		writeCborBytes(&buf, txHash[:])

		// Key 1: outputs array
		writeCborUint(&buf, 1)
		writeCborArrayHeader(&buf, len(utxos))

		// Write each output, tracking offsets
		for _, utxo := range utxos {
			outputCbor := utxo.Output.Cbor()
			if len(outputCbor) == 0 {
				var err error
				outputCbor, err = cbor.Encode(utxo.Output)
				if err != nil {
					return nil, fmt.Errorf("encode output: %w", err)
				}
			}

			// Record offset BEFORE writing the output
			offset := buf.Len()
			outputLen := len(outputCbor)

			// Validate sizes fit in uint32 (fail fast instead of silent truncation)
			if !fitsUint32(offset) {
				return nil, fmt.Errorf(
					"genesis CBOR offset %d exceeds uint32 max",
					offset,
				)
			}
			if !fitsUint32(outputLen) {
				return nil, fmt.Errorf(
					"genesis output CBOR length %d exceeds uint32 max",
					outputLen,
				)
			}

			buf.Write(outputCbor)

			ref := database.UtxoRef{
				TxId:      txHash,
				OutputIdx: utxo.Id.Index(),
			}
			//nolint:gosec // uint32 bounds checked above
			utxoOffsets[ref] = database.CborOffset{
				BlockSlot:  0,
				BlockHash:  blockHash,
				ByteOffset: uint32(offset),
				ByteLength: uint32(outputLen),
			}
		}
	}

	return buf.Bytes(), nil
}

// writeCborArrayHeader writes a CBOR array header for n elements.
func writeCborArrayHeader(buf *bytes.Buffer, n int) {
	writeCborMajorType(buf, 4, n) // Major type 4 = array
}

// writeCborMapHeader writes a CBOR map header for n pairs.
func writeCborMapHeader(buf *bytes.Buffer, n int) {
	writeCborMajorType(buf, 5, n) // Major type 5 = map
}

// writeCborBytes writes a CBOR byte string.
func writeCborBytes(buf *bytes.Buffer, data []byte) {
	writeCborMajorType(buf, 2, len(data)) // Major type 2 = byte string
	buf.Write(data)
}

// writeCborUint writes a CBOR unsigned integer.
func writeCborUint(buf *bytes.Buffer, n int) {
	writeCborMajorType(buf, 0, n) // Major type 0 = unsigned int
}

// writeCborMajorType writes a CBOR header with the given major type and value.
//
//nolint:gosec // Intentional byte truncation for CBOR encoding of individual octets.
func writeCborMajorType(buf *bytes.Buffer, majorType, n int) {
	header := byte(majorType << 5)
	switch {
	case n < 24:
		buf.WriteByte(header | byte(n))
	case n < 256:
		buf.WriteByte(header | 24)
		buf.WriteByte(byte(n))
	case n < 65536:
		buf.WriteByte(header | 25)
		buf.WriteByte(byte(n >> 8))
		buf.WriteByte(byte(n))
	case int64(n) < 4294967296:
		buf.WriteByte(header | 26)
		buf.WriteByte(byte(n >> 24))
		buf.WriteByte(byte(n >> 16))
		buf.WriteByte(byte(n >> 8))
		buf.WriteByte(byte(n))
	default:
		// 8-byte encoding for values >= 2^32
		buf.WriteByte(header | 27)
		val := uint64(n)
		buf.WriteByte(byte(val >> 56))
		buf.WriteByte(byte(val >> 48))
		buf.WriteByte(byte(val >> 40))
		buf.WriteByte(byte(val >> 32))
		buf.WriteByte(byte(val >> 24))
		buf.WriteByte(byte(val >> 16))
		buf.WriteByte(byte(val >> 8))
		buf.WriteByte(byte(val))
	}
}

// processEpochRollover processes an epoch rollover and returns the result without
// mutating LedgerState. This allows callers to capture the computed state in a
// transaction and apply it to in-memory state after the transaction commits.
// Parameters:
//   - txn: database transaction
//   - currentEpoch: current epoch (read-only input)
//   - currentEra: current era descriptor (read-only input)
//   - currentPParams: current protocol parameters (read-only input)
//
// cloneProtocolParametersForEra returns an independently owned protocol-
// parameter value using the active era's CBOR decoder.
func cloneProtocolParametersForEra(
	era eras.EraDesc,
	pparams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, error) {
	if pparams == nil {
		return nil, nil
	}
	// Byron does not persist or decode protocol parameters. A Shelley-shaped
	// fallback can still be present during startup/recovery, but it must not be
	// carried through a Byron rollover or treated as a Byron-owned snapshot.
	if era.Id == eras.ByronEraDesc.Id {
		return nil, nil
	}
	if era.Id == eras.ConwayEraDesc.Id {
		if _, ok := pparams.(*conway.ConwayProtocolParameters); !ok {
			return nil, fmt.Errorf(
				"conway era has protocol parameters type %T",
				pparams,
			)
		}
		ret, err := eras.CloneGovernanceProtocolParameters(pparams)
		if err != nil {
			return nil, fmt.Errorf(
				"clone governance protocol parameters: %w",
				err,
			)
		}
		return ret, nil
	}
	if era.Id == eras.DijkstraEraDesc.Id {
		if _, ok := pparams.(*dijkstra.DijkstraProtocolParameters); !ok {
			return nil, fmt.Errorf(
				"dijkstra era has protocol parameters type %T",
				pparams,
			)
		}
		ret, err := eras.CloneGovernanceProtocolParameters(pparams)
		if err != nil {
			return nil, fmt.Errorf(
				"clone governance protocol parameters: %w",
				err,
			)
		}
		return ret, nil
	}
	if era.DecodePParamsFunc == nil {
		return nil, fmt.Errorf(
			"era %d has no protocol parameter decoder",
			era.Id,
		)
	}
	data, err := cbor.Encode(pparams)
	if err != nil {
		return nil, fmt.Errorf("encode protocol parameters: %w", err)
	}
	ret, err := era.DecodePParamsFunc(data)
	if err != nil {
		return nil, fmt.Errorf("decode protocol parameters: %w", err)
	}
	return ret, nil
}

func (ls *LedgerState) computeClassicPParamUpdates(
	ctx context.Context,
	txn ledgerdb.Txn,
	slot uint64,
	epoch uint64,
	era eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
) (lcommon.ProtocolParameters, bool, error) {
	if ls.config.CardanoNodeConfig == nil {
		return nil, false, errors.New(
			"compute classic protocol parameter updates: CardanoNodeConfig is nil",
		)
	}
	updateQuorum := 0
	if shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis(); shelleyGenesis != nil {
		updateQuorum = shelleyGenesis.UpdateQuorum
	}
	return ls.ledgerDB().ComputeAndApplyPParamUpdates(
		ctx,
		slot,
		epoch,
		era.Id,
		updateQuorum,
		currentPParams,
		era.DecodePParamsUpdateFunc,
		era.PParamsUpdateFunc,
		era.ParamUpdateHasPlutusV2CostModelFunc,
		txn,
	)
}

// processEpochRollover returns all computed state without applying it. The
// caller is responsible for:
//   - Applying the result to in-memory state after successful commit
//   - Starting background cleanup goroutines
//   - Calling Scheduler.ChangeInterval if SchedulerIntervalMs > 0
func (ls *LedgerState) processEpochRollover(
	ctx context.Context,
	txn ledgerdb.Txn,
	currentEpoch models.Epoch,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
) (*EpochRolloverResult, error) {
	return ls.processEpochRolloverWithClassicPParamsContext(
		ctx,
		txn,
		currentEpoch,
		currentEra,
		currentPParams,
		false,
		false,
		nil,
	)
}

func (ls *LedgerState) applyTransitionHardForkRules(
	ctx context.Context,
	txn ledgerdb.Txn,
	majors []uint,
	boundarySlot uint64,
	newEpoch uint64,
) error {
	for _, major := range majors {
		if err := ls.applyIntraEraHardForkRule(
			ctx,
			txn,
			major,
			boundarySlot,
			newEpoch,
		); err != nil {
			return fmt.Errorf(
				"apply transition major-version HARDFORK %d: %w",
				major,
				err,
			)
		}
	}
	return nil
}

func (ls *LedgerState) processEpochRolloverWithClassicPParamsContext(
	ctx context.Context,
	txn ledgerdb.Txn,
	currentEpoch models.Epoch,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
	classicPParamsApplied bool,
	plutusV2CostModelWritten bool,
	transitionHardForkMajors []uint,
) (*EpochRolloverResult, error) {
	return ls.processEpochRolloverWithOptions(
		ctx,
		txn,
		currentEpoch,
		currentEra,
		currentPParams,
		classicPParamsApplied,
		plutusV2CostModelWritten,
		transitionHardForkMajors,
		false,
		nil,
	)
}

func (ls *LedgerState) processEpochRolloverForTargetWithClassicPParamsContext(
	ctx context.Context,
	txn ledgerdb.Txn,
	currentEpoch models.Epoch,
	targetEpoch models.Epoch,
	transitionEpoch models.Epoch,
	ledgerEpoch uint64,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
	classicPParamsApplied bool,
	plutusV2CostModelWritten bool,
	transitionHardForkMajors []uint,
) (*EpochRolloverResult, error) {
	return ls.processEpochRolloverForTargetWithOptions(
		ctx,
		txn,
		currentEpoch,
		targetEpoch,
		transitionEpoch,
		ledgerEpoch,
		currentEra,
		currentPParams,
		classicPParamsApplied,
		plutusV2CostModelWritten,
		transitionHardForkMajors,
		false,
		nil,
	)
}

// boundaryReplay marks a rollover that rebuilds a past boundary's governance
// outcome inside a transaction its caller discards. It behaves as a
// validation-only rollover that also runs RATIFY at once, against the mark
// distribution a retained snapshot holds for the boundary's epoch.
type boundaryReplay struct {
	spoState *governance.SPOVotingState
	// snapshot is the boundary snapshot the replay's RATIFY produced, kept
	// here because nothing the replay stages outlives its transaction.
	snapshot *models.GovernanceBoundarySnapshot
}

// saveBoundarySnapshot hands the boundary snapshot RATIFY produced to the
// live UTxO set, or to replay when the rollover is a boundary replay. dreps
// are the DRep registrations the boundary's pulser captured and votes the
// votes on each pending proposal, both read before the boundary changed
// anything; nil records none.
func (ls *LedgerState) saveBoundarySnapshot(
	replay *boundaryReplay,
	validationOnly bool,
	dreps olocalstatequery.DRepStateResult,
	votes []models.GovernanceBoundaryProposalVotes,
) func(context.Context, *models.GovernanceBoundarySnapshot, ledgerdb.Txn) error {
	return func(
		_ context.Context,
		snapshot *models.GovernanceBoundarySnapshot,
		txn ledgerdb.Txn,
	) error {
		if validationOnly && replay == nil {
			// Validation discards its transaction, so the row is never
			// retained.
			return nil
		}
		if snapshot != nil && dreps != nil &&
			snapshot.DormantDRepEpochs != nil {
			enc, ok, err := encodePulserDRepState(
				dreps, *snapshot.DormantDRepEpochs,
			)
			if err != nil {
				return fmt.Errorf("encode boundary DRep state: %w", err)
			}
			if ok {
				recorded := *snapshot
				recorded.DRepState = enc
				snapshot = &recorded
			}
		}
		if snapshot != nil && votes != nil {
			recorded := *snapshot
			recorded.ProposalVotes = votes
			snapshot = &recorded
		}
		if replay != nil {
			replay.snapshot = snapshot
			return nil
		}
		// The row reaches the set after the commit, under the ledger
		// lifecycle, which takes no context.
		return ls.saveGovernanceBoundarySnapshot(snapshot, txn) //nolint:contextcheck
	}
}

// processEpochRolloverWithOptions is the epoch rollover. validationOnly marks
// a rollover that only derives the next epoch's state inside a transaction the
// caller rolls back, to validate against it. It must leave no trace outside
// that transaction, so it skips every rule that calls into the snapshot
// manager (its shared pending SNAP distribution, deferred captures and staged
// reward inputs), schedules no background boundary job, and records no phase
// metrics. Under fork candidate validation it runs RATIFY at once in the
// transaction, so the candidate's next boundary enacts what the candidate
// ratified, reading the boundary's mark distribution through the validation
// stake hook rather than the snapshot manager's shared pending one. At a
// Dijkstra boundary that read follows enactment, as SNAP does. Any other
// validation rollover skips RATIFY.
func (ls *LedgerState) processEpochRolloverWithOptions(
	ctx context.Context,
	txn ledgerdb.Txn,
	currentEpoch models.Epoch,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
	classicPParamsApplied bool,
	plutusV2CostModelWritten bool,
	transitionHardForkMajors []uint,
	validationOnly bool,
	replay *boundaryReplay,
) (*EpochRolloverResult, error) {
	targetEpoch, err := epochAtSlot(
		currentEpoch,
		currentEpoch.StartSlot+uint64(currentEpoch.LengthInSlots),
	)
	if err != nil {
		return nil, err
	}
	return ls.processEpochRolloverForTargetWithOptions(
		ctx,
		txn,
		currentEpoch,
		targetEpoch,
		targetEpoch,
		currentEpoch.EpochId,
		currentEra,
		currentPParams,
		classicPParamsApplied,
		plutusV2CostModelWritten,
		transitionHardForkMajors,
		validationOnly,
		replay,
	)
}

// processEpochRolloverForTargetWithOptions rolls currentEpoch forward to
// targetEpoch, which may lie beyond the next epoch for a sparse empty-epoch
// jump. validationOnly has the meaning documented on
// processEpochRolloverWithOptions.
func (ls *LedgerState) processEpochRolloverForTargetWithOptions(
	ctx context.Context,
	txn ledgerdb.Txn,
	currentEpoch models.Epoch,
	targetEpoch models.Epoch,
	transitionEpoch models.Epoch,
	ledgerEpoch uint64,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
	classicPParamsApplied bool,
	plutusV2CostModelWritten bool,
	transitionHardForkMajors []uint,
	validationOnly bool,
	replay *boundaryReplay,
) (result *EpochRolloverResult, err error) {
	timePhase := ls.timeRolloverPhase
	if validationOnly {
		timePhase = func(_ uint64, _ string, fn func() error) error {
			return fn()
		}
	}
	if !validationOnly {
		_, span := tracing.Start(
			ls.catchupContext(ctx),
			"ledger.epoch_transition",
			tracing.Uint64("epoch", currentEpoch.EpochId),
		)
		defer func() { tracing.End(span, err) }()
	}
	// Fail closed at the top of the production rollover path rather than
	// letting a nil config reach one of the several unchecked
	// ls.config.CardanoNodeConfig dereferences below (e.g. the
	// ShelleyGenesis() read further down) -- any of which would panic instead of
	// returning an error. NewLedgerState does not itself require a non-nil
	// CardanoNodeConfig, so this is the boundary that must catch it.
	if ls.config.CardanoNodeConfig == nil {
		return nil, errors.New(
			"process epoch rollover: CardanoNodeConfig is nil",
		)
	}
	epochStartSlot := targetEpoch.StartSlot
	// Era update functions mutate their concrete protocol-parameter pointer.
	// Give the transaction an independently owned value so a failed or
	// in-flight rollover cannot modify parameters retained by an older snapshot.
	ownedPParams, err := cloneProtocolParametersForEra(
		currentEra,
		currentPParams,
	)
	if err != nil {
		return nil, fmt.Errorf("clone current protocol parameters: %w", err)
	}
	result = &EpochRolloverResult{
		CheckpointWrittenForEpoch: false,
		NewCurrentEra:             currentEra,
		NewCurrentPParams:         ownedPParams,
		RealV2CostModelObserved:   plutusV2CostModelWritten,
		newLedgerEpoch:            ledgerEpoch,
	}

	// Create initial epoch
	if currentEpoch.SlotLength == 0 {
		// Create initial epoch record
		epochSlotLength, epochLength, err := currentEra.EpochLengthFunc(
			ls.config.CardanoNodeConfig,
		)
		if err != nil {
			return nil, fmt.Errorf("calculate epoch length: %w", err)
		}
		tmpNonce, tmpEvolvingNonce, tmpCandidateNonce, tmpLabNonce, err := ls.engine().CalculateEpochNonce(ctx,
			txn,
			0,
			currentEra,
			currentEpoch,
			ownedPParams,
		)
		if err != nil {
			return nil, fmt.Errorf("calculate epoch nonce: %w", err)
		}
		err = ls.ledgerDB().SetEpoch(
			epochStartSlot,
			0, // epoch
			tmpNonce,
			tmpEvolvingNonce,
			tmpCandidateNonce,
			tmpLabNonce,
			currentEra.Id,
			epochSlotLength,
			epochLength,
			txn,
		)
		if err != nil {
			return nil, fmt.Errorf("set epoch: %w", err)
		}
		// Load epoch info from DB to populate result
		epochs, err := ls.ledgerDB().GetEpochs(txn)
		if err != nil {
			return nil, fmt.Errorf("load epochs: %w", err)
		}
		result.NewEpochCache = epochs
		if len(epochs) > 0 {
			result.NewCurrentEpoch = epochs[len(epochs)-1]
			result.newLedgerEpoch = result.NewCurrentEpoch.EpochId
			eraDesc, ok := ls.eraById(result.NewCurrentEpoch.EraId)
			if !ok || eraDesc == nil {
				return nil, fmt.Errorf(
					"unknown era ID %d",
					result.NewCurrentEpoch.EraId,
				)
			}
			result.NewCurrentEra = *eraDesc
			result.NewEpochNum = float64(result.NewCurrentEpoch.EpochId)
		}
		ls.config.Logger.Debug(
			"added initial epoch to DB",
			"epoch", fmt.Sprintf("%+v", result.NewCurrentEpoch),
			"component", "ledger",
		)
		return result, nil
	}

	byronTranslated := currentEpoch.EraId == eras.ByronEraDesc.Id &&
		currentEra.Id != eras.ByronEraDesc.Id
	if byronTranslated {
		if err := timePhase(
			transitionEpoch.EpochId, "byron_translation", func() error {
				return ls.applyByronTranslationReserves(
					txn,
					transitionEpoch.EpochId,
					transitionEpoch.StartSlot,
				)
			},
		); err != nil {
			return nil, fmt.Errorf(
				"apply Byron-to-Shelley reserves: %w", err,
			)
		}
		result.newLedgerEpoch = transitionEpoch.EpochId
		if targetEpoch.EpochId > transitionEpoch.EpochId {
			transitionEpoch.Nonce = cloneNonce(currentEpoch.Nonce)
			transitionEpoch.EvolvingNonce = cloneNonce(currentEpoch.EvolvingNonce)
			transitionEpoch.CandidateNonce = cloneNonce(currentEpoch.CandidateNonce)
			transitionEpoch.LastEpochBlockNonce = cloneNonce(
				currentEpoch.LastEpochBlockNonce,
			)
			currentEpoch = transitionEpoch
			ledgerEpoch = transitionEpoch.EpochId
			// The transition epoch is crossed without a block, so no epoch
			// write opens it: open it here, or the boundary that closes it
			// finds its block counts and fees unknown rather than zero.
			ls.stageEpochOpened(txn, transitionEpoch) //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
		}
	}

	// cardano-ledger's NEWEPOCH rule runs its boundary effects only when the
	// signalled epoch is exactly the successor of the ledger state's epoch
	// label. A later signal leaves that label and all EPOCH effects unchanged.
	// Consensus still ticks once to the target epoch, so persist one sparse
	// target row with nonce state computed from the last applied epoch.
	if targetEpoch.EpochId != ledgerEpoch+1 {
		epochSlotLength, epochLength, err := currentEra.EpochLengthFunc(
			ls.config.CardanoNodeConfig,
		)
		if err != nil {
			return nil, fmt.Errorf("calculate jumped epoch length: %w", err)
		}
		nonce, evolvingNonce, candidateNonce, labNonce, err := ls.engine().CalculateEpochNonce(
			ctx,
			txn,
			epochStartSlot,
			currentEra,
			currentEpoch,
			ownedPParams,
		)
		if err != nil {
			return nil, fmt.Errorf("calculate jumped epoch nonce: %w", err)
		}
		if err := ls.ledgerDB().SetEpoch(
			epochStartSlot,
			targetEpoch.EpochId,
			nonce,
			evolvingNonce,
			candidateNonce,
			labNonce,
			currentEra.Id,
			epochSlotLength,
			epochLength,
			txn,
		); err != nil {
			return nil, fmt.Errorf("set jumped epoch: %w", err)
		}
		if byronTranslated && targetEpoch.EpochId > transitionEpoch.EpochId+1 {
			if err := ls.ledgerDB().SetEpoch(
				transitionEpoch.StartSlot,
				transitionEpoch.EpochId,
				nonce,
				evolvingNonce,
				candidateNonce,
				labNonce,
				currentEra.Id,
				transitionEpoch.SlotLength,
				transitionEpoch.LengthInSlots,
				txn,
			); err != nil {
				return nil, fmt.Errorf("set translated epoch: %w", err)
			}
		}
		epochs, err := ls.ledgerDB().GetEpochs(txn)
		if err != nil {
			return nil, fmt.Errorf("load jumped epochs: %w", err)
		}
		result.NewEpochCache = epochs
		result.NewCurrentEpoch = epochs[len(epochs)-1]
		result.NewCurrentEra = currentEra
		result.NewEpochNum = float64(targetEpoch.EpochId)
		result.SchedulerIntervalMs = epochSlotLength
		return result, nil
	}
	// EPOCH→HARDFORK ordering invariant.
	//
	// The reward prefix mirrors cardano-ledger's NEWEPOCH sequence: the delayed
	// reward update is applied first so reward-driven reserves/treasury movement
	// is visible to governance withdrawals and to the end-of-boundary ADA-pot
	// capture. Through Conway, the remainder mirrors Conway/Rules/Epoch.hs:
	// 374-379 (EPOCH STS), which dispatches HARDFORK only after enactment +
	// pparams write. The relative order matters because the HARDFORK rule branch
	// is selected from the new pparams' major version — a HARDFORK rule that ran
	// before enactment would observe stale pparams and pick the wrong branch.
	//
	// The order, asserted by TestProcessEpochRollover_OrderingInvariant,
	// TestProcessEpochRollover_RewardOrdering and
	// TestProcessEpochRollover_SnapStakeReadOrdering in
	// chainsync_test.go, is (Dijkstra moves step 3 after step 10):
	//
	//   0. applyByronTranslationReserves — Byron-to-Shelley boundary only:
	//      reset reserves from the translated UTxO. The hard-fork combinator
	//      translates the Byron ledger before the first Shelley TICK, so this
	//      precedes every Shelley rule, and a later rule that moves reserves
	//      at the same boundary (a two-era boundary's pv3 AVVM return) builds
	//      on the translated value instead of being overwritten by it.
	//   1. ApplyStakeRewards             — apply the delayed reward update
	//      (rewards from the snapshot three epochs back): credit spendable
	//      rewards and move undistributed→reserves, unspendable→treasury
	//      before governance reads the treasury. Reference: applyRUpd, the
	//      first step of NEWEPOCH.
	//   2. ApplyMIRCerts                 — Shelley-era INSTANT rule: apply
	//      Move Instantaneous Rewards certificates accumulated during the
	//      ended epoch. No-op for Conway+ epochs (no MIR certs exist).
	//      Reference: the MIR rule, which Shelley's NEWEPOCH embeds between
	//      applyRUpd and EPOCH — so before SNAP, and before POOLREAP.
	//   3. captureEpochBoundarySnapshotStake — SNAP: read the mark snapshot's
	//      stake. Reference: the first sub-rule of EPOCH.
	//   4. ComputeAndApplyPParamUpdates  — Shelley-style ppuProtocolVersion
	//      voting path; produces newPParams from on-chain pparam-update
	//      proposals.
	//   5. ApplyPoolRetirements          — embedded Shelley POOLREAP: refund
	//      deposits of pools whose retirement epoch is the new epoch. Runs
	//      after SNAP and before enactment, so its deposits are outside the
	//      mark snapshot but any deposit landing in the treasury is visible
	//      to the treasury withdrawals checked in governance.ProcessEpoch.
	//   6. activateDelegatorInactivityIfNeeded — one-time CIP-0163 activation
	//      before any inactivity-gated boundary calculation.
	//   7. governance.ProcessEpoch       — Conway-style HardForkInitiation /
	//      ParameterChange enactment; may further mutate pparams.
	//   8. SetPParams                    — persist the enacted pparams.
	//   9. IsHardForkTransition check    — detect inter-era boundary from
	//      the now-final pparams.
	//  10. applyIntraEraHardForkRule     — dispatch the per-major-version
	//      HARDFORK STS rule (e.g. pv3 AVVM removal, pv10 DRep clear).
	//  11. SaveRewardAdaPotsForEpoch     — capture the new epoch's ADA pots
	//      (reserves/treasury/fees) after all boundary pot mutations so the
	//      next delayed reward calculation has its pot inputs.
	//
	// The mark snapshot ROW is written separately at the end of the rollover
	// (captureEpochBoundarySnapshot), after the new epoch record and its nonce
	// exist; step 3 is only the stake read. Splitting them is what lets the read
	// sit at the reference SNAP point while the write still sees the new epoch.
	//
	// Steps 7 and 8 must observe the post-enactment major version. Step 9 must
	// observe the persisted pparams (not just the in-memory ones) because its
	// body issues SQL within `txn` that may join against `pparams` rows.
	if err := timePhase(
		currentEpoch.EpochId+1, "ratify_consume", func() error {
			return ls.consumePendingRatificationWithOptions(
				ctx, txn, validationOnly,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("apply pending ratification: %w", err)
	}

	if err := timePhase(
		currentEpoch.EpochId+1, "reward_apply", func() error {
			applyUpdate, err := ls.engine().ShouldApplyStakeRewardUpdate(
				txn, currentEpoch,
			)
			if err != nil || !applyUpdate {
				return err
			}
			return ls.engine().ApplyStakeRewards(ctx,
				txn, currentEpoch.EpochId+1, epochStartSlot,
				validationOnly,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("apply stake rewards: %w", err)
	}

	// Apply the Shelley-era INSTANT rule: credit MIR certificate rewards
	// accumulated during the ended epoch to registered reward accounts, and
	// apply pot-to-pot transfers between treasury and reserves. This is a
	// no-op for Conway+ epochs because MIR certs are not valid there and no
	// DB rows exist for those slots.
	//
	// Shelley's NEWEPOCH rule embeds MIR between applyRUpd and EPOCH, so MIR
	// precedes both SNAP and POOLREAP: its credits are part of the mark snapshot
	// and its pot movements are visible to POOLREAP, governance and the ADA-pot
	// capture below.
	if err := timePhase(
		currentEpoch.EpochId+1, "mir", func() error {
			return ls.engine().ApplyMIRCerts(ctx,
				txn, currentEpoch.StartSlot, epochStartSlot, currentEpoch.EraId,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("apply MIR certs: %w", err)
	}

	// Conway SNAP read point. Everything below this line is a rule Conway runs
	// after SNAP, and several of them credit reward accounts at epochStartSlot
	// (POOLREAP deposit refunds, enacted treasury withdrawals,
	// proposal-deposit refunds). The mark snapshot's stake is therefore read
	// here — after the delayed reward update and MIR, which precede SNAP, and
	// before any of them. Dijkstra takes its stake read after enactment below.
	// The snapshot row is written at the end of the
	// rollover where the new epoch record and the post-enactment protocol
	// version exist.
	// A Conway boundary with the deferred-snapshot hooks and no usable
	// previous capture leaves mark[new epoch] to its background job, which
	// repeats the live SNAP-point read on the committed boundary and corrects
	// it for what followed SNAP. With a usable capture the boundary reads the
	// changed credentials at SNAP and captures the mark itself. Without
	// the live read's hook the boundary keeps its own capture. HARDFORK and era transitions rewrite state the
	// reconstruction reads, and CIP-0163 activation restamps expiries after
	// SNAP, so those boundaries capture it here.
	snapDeferred := !validationOnly &&
		ls.deferredBoundarySnapshotHook.Load() != nil &&
		ls.epochBoundarySnapshotStakeHook() != nil &&
		ls.epochBoundarySnapshotHook() != nil &&
		currentEra.Id == eras.ConwayEraDesc.Id &&
		!ls.config.DelegatorInactivityEnabled
	if validationOnly {
		// No SNAP read: it only feeds the mark snapshot a validation-only
		// rollover never writes.
	} else if currentEra.Id >= eras.DijkstraEraDesc.Id {
		// Dijkstra captures SNAP after enactment below.
	} else if snapDeferred {
		if err := timePhase(
			currentEpoch.EpochId+1, "snap_capture", func() error {
				var err error
				snapDeferred, err = ls.captureDeferredBoundarySnapshot(
					txn, currentEpoch.EpochId, epochStartSlot,
				)
				return err
			},
		); err != nil {
			return nil, fmt.Errorf("capture SNAP-point pool retirements: %w", err)
		}
	} else if err := timePhase(
		currentEpoch.EpochId+1, "snap", func() error {
			return ls.captureEpochBoundarySnapshotStake(
				txn, currentEpoch, epochStartSlot, 0, currentEra.Id,
			)
		},
	); err != nil {
		return nil, err
	}

	// governance.ProcessEpoch's RATIFY phase tallies every SPO-gated action
	// against mark[currentEpoch.EpochId+1] -- this same boundary's own mark
	// snapshot (see governance.stakeEpochFor's doc comment) -- but that row
	// is not written to pool_stake_snapshot until captureEpochBoundarySnapshot
	// runs, near the end of this same rollover, well after governance runs.
	// Resolve it now from the same SNAP-point read captureEpochBoundary
	// SnapshotStake just took (or, if that hook is unset or its fast path
	// failed, the same historical reconstruction the persisted write itself
	// falls back to), unconsumed so the later authoritative write still finds
	// it. A hard failure here aborts the rollover rather than letting
	// governance silently fall back to reading the not-yet-written row and
	// see zero SPO stake for every gated action at every boundary.
	var currentBoundarySPOState *governance.SPOVotingState
	if replay != nil {
		currentBoundarySPOState = replay.spoState
	}
	if !validationOnly && !snapDeferred &&
		currentEra.Id < eras.DijkstraEraDesc.Id {
		if err := timePhase(
			currentEpoch.EpochId+1, "spo_state_resolve", func() error {
				var err error
				currentBoundarySPOState, err = ls.currentBoundarySPOStakeState(
					txn, currentEpoch, epochStartSlot, currentEra.Id, false,
				)
				return err
			},
		); err != nil {
			return nil, fmt.Errorf(
				"resolve current-boundary SPO stake: %w", err,
			)
		}
	}

	newPParams := ownedPParams
	if !classicPParamsApplied {
		updateQuorum := 0
		if shelleyGenesis := ls.config.CardanoNodeConfig.ShelleyGenesis(); shelleyGenesis != nil {
			updateQuorum = shelleyGenesis.UpdateQuorum
		}
		if err := timePhase(
			currentEpoch.EpochId+1, "pparam_updates", func() error {
				var err error
				newPParams, plutusV2CostModelWritten, err = ls.ledgerDB().ComputeAndApplyPParamUpdates(
					ctx,
					epochStartSlot,
					currentEpoch.EpochId+1, // Target epoch for updates
					currentEra.Id,
					updateQuorum,
					ownedPParams,
					currentEra.DecodePParamsUpdateFunc,
					currentEra.PParamsUpdateFunc,
					currentEra.ParamUpdateHasPlutusV2CostModelFunc,
					txn,
				)
				return err
			},
		); err != nil {
			return nil, fmt.Errorf("apply pparam updates: %w", err)
		}
	}
	if plutusV2CostModelWritten {
		// The classic Shelley-style update system, not CIP-1694 governance,
		// carried a real PlutusV2 cost model this epoch -- the same real-data
		// confirmation the governance-enactment branch below records, just
		// from the pre-Conway path (this is how real mainnet actually
		// received its PlutusV2 cost model, well before Conway governance
		// existed).
		if err := ls.markRealV2CostModelObserved(
			currentEpoch.EpochId+1, txn,
		); err != nil {
			return nil, err
		}
		result.RealV2CostModelObserved = true
	}

	// Apply the embedded Shelley POOLREAP transition: refund the deposits of
	// pools whose retirement epoch is the new epoch. The EPOCH rule runs it
	// after SNAP, so these deposits are deliberately outside the mark snapshot
	// read above, and before governance enactment and treasury accounting, so
	// any deposit that lands in the treasury (unregistered/inactive reward
	// account) is visible to the withdrawals checked in
	// governance.ProcessEpoch below.
	if err := timePhase(
		currentEpoch.EpochId+1, "pool_reap", func() error {
			return ls.engine().ApplyPoolRetirements(ctx,
				txn, currentEpoch.EpochId+1, epochStartSlot, currentEra.Id,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("apply pool retirements: %w", err)
	}

	// CIP-0163: one-time activation stamp. It must precede governance's
	// inactivity-gated DRep voting-power calculation so every active account
	// receives the same full window starting at the activation boundary. The
	// new epoch row is persisted later in this transaction; the stamp and
	// durable marker still commit or roll back atomically with it.
	if err := timePhase(
		currentEpoch.EpochId+1, "inactivity_activation", func() error { //nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
			return ls.activateDelegatorInactivityIfNeeded(
				txn, currentEpoch.EpochId+1, epochStartSlot,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("activate delegator inactivity: %w", err)
	}

	// Run the CIP-1694 governance tick: enact proposals ratified in the
	// previous epoch (possibly mutating pparams), expire stale proposals,
	// and ratify active proposals whose tallies meet threshold. Any
	// pparams change from enactment is persisted via SetPParams so the
	// next epoch's pparams reflect the enacted state.
	var conwayGenesis *conway.ConwayGenesis
	if ls.config.CardanoNodeConfig != nil {
		conwayGenesis = ls.config.CardanoNodeConfig.ConwayGenesis()
	}
	// GetGovState answers with the DRep registrations and the votes the
	// pulser captured for the whole epoch, but the UTxO set's journal stops
	// reaching the slot before the boundary k blocks in, so they are read
	// now, before governance extends the dormant expiries or removes a
	// vote.
	var (
		pendingDonations uint64
		pulserDReps      olocalstatequery.DRepStateResult
		pulserVotes      []models.GovernanceBoundaryProposalVotes
	)
	if err := timePhase(
		currentEpoch.EpochId+1, "boundary_state_read", func() error {
			var err error
			// ApplyEpochDonations credits these after governance; RATIFY
			// still counts them, as Conway's EPOCH rule does before
			// seeding RATIFY.
			pendingDonations, err = ls.ledgerDB().SumNetworkDonationsForEpoch(
				currentEpoch.EpochId, txn,
			)
			if err != nil {
				return fmt.Errorf(
					"sum donations for epoch %d: %w",
					currentEpoch.EpochId, err,
				)
			}
			if (!validationOnly || replay != nil) &&
				currentEra.Id >= eras.ConwayEraDesc.Id {
				reply, err := ls.queryShelleyDRepState(
					ctx, nil, QueryPoint{}, txn,
				)
				if err == nil {
					pulserDReps, err = drepStateFromReply(reply)
				}
				if err != nil {
					return fmt.Errorf("read boundary DRep state: %w", err)
				}
				pulserVotes, err = ls.boundaryProposalVotes(ctx, txn)
				if err != nil {
					return fmt.Errorf("read boundary votes: %w", err)
				}
			}
			return nil
		},
	); err != nil {
		return nil, err
	}
	var govOut *governance.EpochOutput
	if err := timePhase(
		currentEpoch.EpochId+1, "governance", func() error {
			var err error
			govOut, err = governance.ProcessEpoch(ctx, &governance.EpochInput{
				DB:                      ls.ledgerDB(),
				Txn:                     txn,
				Logger:                  ls.config.Logger,
				PrevEpoch:               currentEpoch.EpochId,
				NewEpoch:                currentEpoch.EpochId + 1,
				BoundarySlot:            epochStartSlot,
				PrevEpochStartSlot:      currentEpoch.StartSlot,
				PParams:                 newPParams,
				UpdateFn:                currentEra.PParamsUpdateFunc,
				ConwayGenesis:           conwayGenesis,
				DelegatorInactivityOn:   ls.config.DelegatorInactivityEnabled,
				CurrentBoundarySPOState: currentBoundarySPOState,
				DeferRatification:       true,
				BoundarySPOStateDeferred: snapDeferred || validationOnly ||
					currentEra.Id >= eras.DijkstraEraDesc.Id,
				PendingTreasuryDonations: pendingDonations,
				SaveBoundarySnapshot: ls.saveBoundarySnapshot(
					replay, validationOnly, pulserDReps, pulserVotes,
				),
			})
			return err
		},
	); err != nil {
		return nil, fmt.Errorf("process governance epoch: %w", err)
	}
	if govOut == nil {
		// governance.ProcessEpoch never returns (nil, nil); this is
		// unreachable in practice, but timeRolloverPhase's closure
		// indirection loses that invariant for static analysis, so check it
		// explicitly rather than dereference below.
		return nil, errors.New("process governance epoch: nil output")
	}
	hardForkHere := majorVersionChanges(currentPParams, govOut.UpdatedPParams)
	snapshotAfterEnactment := currentEra.Id >= eras.DijkstraEraDesc.Id
	if version, err := GetProtocolVersion(govOut.UpdatedPParams); err == nil &&
		version.Major >= lcommon.ProtocolVersionDijkstra {
		snapshotAfterEnactment = true
	}
	if hardForkHere && snapDeferred {
		// This boundary captures its mark snapshot itself. A fork into
		// Dijkstra reads it after enactment below, so the SNAP-point capture
		// registered above is not used. Otherwise the mark is the stake the
		// SNAP point saw, which POOLREAP has since changed: the capture still
		// holds the stake of the pools it retired, so it is resolved into
		// the SNAP-point read that RATIFY tallies and the boundary persists.
		if snapshotAfterEnactment {
			ls.discardDeferredBoundarySnapshot(currentEpoch.EpochId + 1)
		} else if err := timePhase(
			currentEpoch.EpochId+1, "snap_resolve", func() error {
				return ls.resolveDeferredBoundarySnapshot(
					txn, currentEpoch.EpochId, epochStartSlot, currentEra.Id,
				)
			},
		); err != nil {
			return nil, fmt.Errorf("resolve SNAP-point stake: %w", err)
		}
		snapDeferred = false
	}
	var deferredPlan *governance.RatificationPlan
	applyRatification := func() error {
		// Only fork candidate validation can reach the boundary that enacts
		// what this one ratifies; a transaction validation session ticks a
		// single boundary. Without a validation stake hook there is no
		// distribution to tally.
		if validationOnly && replay == nil &&
			(!forkCandidateValidationFrom(ctx) ||
				ls.validationBoundarySPOStakeHookFn() == nil) {
			return nil
		}
		if plan := govOut.Ratification; plan != nil {
			if err := timePhase(
				currentEpoch.EpochId+1, "ratify", func() error {
					// A validation rollover decides at once: the background
					// job that would decide a deferred plan outlives the
					// transaction the candidate validates in.
					if hardForkHere || replay != nil || validationOnly {
						if currentBoundarySPOState == nil {
							state, err := ls.currentBoundarySPOStakeState(
								txn, currentEpoch, epochStartSlot,
								currentEra.Id, validationOnly,
							)
							if err != nil {
								return fmt.Errorf(
									"resolve current-boundary SPO stake: %w",
									err,
								)
							}
							plan.SetBoundarySPOState(state)
						}
						decision, err := plan.Decide(ctx, txn)
						if err != nil {
							return err
						}
						_, err = plan.Apply(ctx, decision, txn)
						return err
					}
					deferredPlan = plan
					return nil
				},
			); err != nil {
				return fmt.Errorf("ratify governance: %w", err)
			}
		}
		return nil
	}
	if !snapshotAfterEnactment {
		if err := applyRatification(); err != nil {
			return nil, err
		}
	}

	// Move the ending epoch's accumulated treasury donations into the
	// treasury. Per the Conway EPOCH rule, donations are added after enacted
	// treasury withdrawals (handled in governance.ProcessEpoch above), so an
	// enacted withdrawal is checked against the pre-donation treasury, while
	// the RATIFY pass already counted them through PendingTreasuryDonations.
	if err := timePhase(
		currentEpoch.EpochId+1, "donations", func() error {
			return ls.engine().ApplyEpochDonations(
				txn, currentEpoch.EpochId, epochStartSlot,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("apply epoch donations: %w", err)
	}
	if govOut.PParamsChanged {
		newPParams = govOut.UpdatedPParams
		pparamsCbor, encErr := cbor.Encode(&newPParams)
		if encErr != nil {
			return nil, fmt.Errorf(
				"encode post-enactment pparams: %w", encErr,
			)
		}
		if err := ls.ledgerDB().SetPParams(
			pparamsCbor,
			epochStartSlot,
			currentEpoch.EpochId+1,
			currentEra.Id,
			txn,
		); err != nil {
			return nil, fmt.Errorf(
				"persist post-enactment pparams: %w", err,
			)
		}
		if govOut.PlutusV2CostModelWritten {
			if err := ls.markRealV2CostModelObserved(
				currentEpoch.EpochId+1, txn,
			); err != nil {
				return nil, err
			}
			result.RealV2CostModelObserved = true
		}
	}
	result.NewCurrentPParams = newPParams

	// Check if the protocol version changed in a way that
	// triggers a hard fork (era transition)
	oldVer, oldErr := GetProtocolVersion(currentPParams)
	newVer, newErr := GetProtocolVersion(newPParams)
	// Only warn when parameters are present but yield no version. Byron holds
	// nil parameters by design, so a nil value is the expected shape for every
	// rollover in the prefix rather than a fault: warning on it emitted both
	// lines below on each one, 416 of them on a mainnet sync from genesis. A
	// non-nil value that still yields no version is a real anomaly and keeps
	// its warning. Hard-fork detection is skipped either way by the error
	// check below, so nothing here changes which rollovers are examined.
	if oldErr != nil && currentPParams != nil {
		ls.config.Logger.Warn(
			"could not extract protocol version from "+
				"current pparams, skipping hard fork "+
				"detection",
			"error", oldErr,
			"pparams_type",
			fmt.Sprintf("%T", currentPParams),
			"component", "ledger",
		)
	}
	if newErr != nil && newPParams != nil {
		ls.config.Logger.Warn(
			"could not extract protocol version from "+
				"new pparams, skipping hard fork "+
				"detection",
			"error", newErr,
			"pparams_type",
			fmt.Sprintf("%T", newPParams),
			"component", "ledger",
		)
	}
	if oldErr == nil && newErr == nil {
		if ls.isHardForkTransition(oldVer, newVer) {
			fromEra, _ := ls.eraForVersion(oldVer.Major)
			toEra, _ := ls.eraForVersion(newVer.Major)
			result.HardFork = &HardForkInfo{
				OldVersion: oldVer,
				NewVersion: newVer,
				FromEra:    fromEra,
				ToEra:      toEra,
			}
			ls.config.Logger.Info(
				"hard fork detected via protocol "+
					"parameter update",
				"from_era", fromEra,
				"to_era", toEra,
				"old_version",
				fmt.Sprintf(
					"%d.%d",
					oldVer.Major,
					oldVer.Minor,
				),
				"new_version",
				fmt.Sprintf(
					"%d.%d",
					newVer.Major,
					newVer.Minor,
				),
				"epoch",
				currentEpoch.EpochId+1,
				"component", "ledger",
			)
		}
	}
	// Inter-era transitions were prepared before this rollover so the new
	// era's epoch rules run with its parameters. Apply their state rewrite at
	// the HARDFORK point, after reward and governance pot changes, so a later
	// rule cannot overwrite the transition's reserve or treasury updates.
	if len(transitionHardForkMajors) > 0 {
		if err := timePhase(
			currentEpoch.EpochId+1,
			"hardfork",
			func() error {
				return ls.applyTransitionHardForkRules(
					ctx,
					txn,
					transitionHardForkMajors,
					epochStartSlot,
					currentEpoch.EpochId+1,
				)
			},
		); err != nil {
			return nil, err
		}
	}
	// Apply cardano-ledger's per-major-version HARDFORK rule for any pparam
	// bump enacted by this rollover, including intra-era bumps such as
	// Conway pv9→pv10. Inter-era transition rules above use the same HARDFORK
	// point in the EPOCH sequence.
	if oldErr == nil && newErr == nil && oldVer.Major != newVer.Major {
		if err := timePhase(
			currentEpoch.EpochId+1, "hardfork", func() error {
				return ls.applyIntraEraHardForkRule(
					ctx,
					txn,
					newVer.Major,
					epochStartSlot,
					currentEpoch.EpochId+1,
				)
			},
		); err != nil {
			return nil, fmt.Errorf("apply major-version HARDFORK: %w", err)
		}
	}

	// Capture the new epoch's ADA pots (reserves/treasury/fees) after every
	// boundary treasury/reserves mutation above (Byron translation, stake
	// rewards, POOLREAP, governance withdrawals, donations, and any
	// AVVM-removal reserves top-up).
	// This row seeds the delayed reward calculation for a later epoch, so it
	// must observe the fully settled pots for the ended epoch.
	if err := timePhase(
		currentEpoch.EpochId+1, "save_pots", func() error {
			return ls.engine().SaveRewardAdaPotsForEpoch(txn,
				currentEpoch.EpochId+1,
				currentEpoch,
				epochStartSlot,
			)
		},
	); err != nil {
		return nil, fmt.Errorf("save reward ADA pots: %w", err)
	}

	epochRecordStart := time.Now()
	epochSlotLength, epochLength, err := currentEra.EpochLengthFunc(
		ls.config.CardanoNodeConfig,
	)
	if err != nil {
		return nil, fmt.Errorf("calculate epoch length: %w", err)
	}
	// newPParams is this boundary's enacted result, already carrying any
	// governance or update-system change for the new epoch: it is written to
	// result.NewCurrentPParams above and persisted by the enactment steps that
	// precede this point. That is the set whose extraEntropy the new epoch's
	// nonce mixes.
	tmpNonce, tmpEvolvingNonce, tmpCandidateNonce, tmpLabNonce, err := ls.engine().CalculateEpochNonce(ctx,
		txn,
		epochStartSlot,
		currentEra,
		currentEpoch,
		newPParams,
	)
	if err != nil {
		return nil, fmt.Errorf("calculate epoch nonce: %w", err)
	}
	err = ls.ledgerDB().SetEpoch(
		epochStartSlot,
		currentEpoch.EpochId+1,
		tmpNonce,
		tmpEvolvingNonce,
		tmpCandidateNonce,
		tmpLabNonce,
		currentEra.Id,
		epochSlotLength,
		epochLength,
		txn,
	)
	if err != nil {
		return nil, fmt.Errorf("set epoch: %w", err)
	}
	// Load epoch info from DB to populate result
	epochs, err := ls.ledgerDB().GetEpochs(txn)
	if err != nil {
		return nil, fmt.Errorf("load epochs: %w", err)
	}
	result.NewEpochCache = epochs
	if len(epochs) > 0 {
		result.NewCurrentEpoch = epochs[len(epochs)-1]
		result.newLedgerEpoch = result.NewCurrentEpoch.EpochId
		eraDesc, ok := ls.eraById(result.NewCurrentEpoch.EraId)
		if !ok || eraDesc == nil {
			return nil, fmt.Errorf(
				"unknown era ID %d",
				result.NewCurrentEpoch.EraId,
			)
		}
		result.NewCurrentEra = *eraDesc
		result.NewEpochNum = float64(result.NewCurrentEpoch.EpochId)
		result.SchedulerIntervalMs = result.NewCurrentEpoch.SlotLength
	}

	ls.config.Logger.Debug(
		"added next epoch to DB",
		"epoch", fmt.Sprintf("%+v", result.NewCurrentEpoch),
		"component", "ledger",
	)
	if !validationOnly {
		ls.observeRolloverPhase(
			currentEpoch.EpochId+1, "epoch_record",
			time.Since(epochRecordStart), nil,
		)
	}

	if snapshotAfterEnactment && replay != nil {
		// The retained mark distribution is the one Dijkstra's post-enactment
		// SNAP produced, so RATIFY runs against it directly.
		if plan := govOut.Ratification; plan != nil {
			plan.SetBoundarySPOState(currentBoundarySPOState)
		}
		if err := applyRatification(); err != nil {
			return nil, err
		}
	} else if snapshotAfterEnactment && !validationOnly {
		// Dijkstra EPOCH moves SNAP after POOLREAP, enactment and HARDFORK.
		// RATIFY must use this same mark distribution for its next pulser.
		if err := ls.captureEpochBoundarySnapshotStake(
			txn, currentEpoch, epochStartSlot, lcommon.ProtocolVersionDijkstra, result.NewCurrentEpoch.EraId,
		); err != nil {
			return nil, err
		}
		currentBoundarySPOState, err = ls.currentBoundarySPOStakeState(
			txn,
			currentEpoch,
			epochStartSlot,
			result.NewCurrentEpoch.EraId,
			false,
		)
		if err != nil {
			return nil, fmt.Errorf("resolve post-enactment SPO stake: %w", err)
		}
		if plan := govOut.Ratification; plan != nil {
			plan.SetBoundarySPOState(currentBoundarySPOState)
		}
		if err := applyRatification(); err != nil {
			return nil, err
		}
	} else if snapshotAfterEnactment {
		// The same post-enactment, post-HARDFORK point as the live rollover.
		// No SNAP is captured: the validation stake hook reconstructs the
		// distribution from this transaction.
		if err := applyRatification(); err != nil {
			return nil, err
		}
	}

	// SNAP point: capture the authoritative mark snapshot inside this rollover
	// transaction, now that the new epoch record (and its nonce/boundary slot)
	// exist. Runs only for the normal N->N+1 rollover; epoch 0 is seeded by
	// CaptureGenesisSnapshot at startup.
	var snapshotEvt *event.EpochTransitionEvent
	switch {
	case validationOnly:
	case snapDeferred:
		evt := ls.boundarySnapshotEvent(currentEpoch, result)
		snapshotEvt = &evt
	default:
		if err := timePhase(
			currentEpoch.EpochId+1, "snap_persist", func() error {
				return ls.captureEpochBoundarySnapshot(txn, currentEpoch, result)
			},
		); err != nil {
			return nil, err
		}
	}
	if deferredPlan != nil || snapshotEvt != nil {
		if err := timePhase(
			currentEpoch.EpochId+1, "defer", func() error {
				return ls.deferBoundaryJob(ctx,
					txn, currentEpoch.EpochId+1, epochStartSlot,
					deferredPlan, snapshotEvt,
				)
			},
		); err != nil {
			return nil, fmt.Errorf("defer boundary work: %w", err)
		}
	}

	return result, nil
}

func majorVersionChanges(before, after lcommon.ProtocolParameters) bool {
	oldVer, oldErr := GetProtocolVersion(before)
	newVer, newErr := GetProtocolVersion(after)
	return oldErr == nil && newErr == nil && oldVer.Major != newVer.Major
}

// epochBoundarySnapshotSlot is the slot a mark snapshot describes: the last slot
// of the ended epoch, i.e. one before the boundary.
func epochBoundarySnapshotSlot(boundarySlot uint64) uint64 {
	if boundarySlot == 0 {
		return 0
	}
	return boundarySlot - 1
}

// captureEpochBoundarySnapshotStake invokes the optional SNAP-point stake hook
// at the correct place in the boundary sequence: after the two boundary rules
// cardano-ledger applies before SNAP (the delayed reward update and MIR) and
// before POOLREAP and governance enactment through Conway. Dijkstra calls it
// after those rules and HARDFORK, passing its protocol version to prevent an
// earlier Conway-point capture from being reused at the era transition.
//
// It only reads, so it needs nothing from the not-yet-written new epoch record;
// the boundary identity is fully determined here (the new epoch is
// prevEpoch.EpochId+1 starting at boundarySlot) and matches the event the
// persist half builds from that record.
//
// A failed read fails the rollover: the mark distribution has no other
// source, so the boundary transaction is abandoned and the pipeline retries
// it.
func (ls *LedgerState) captureEpochBoundarySnapshotStake(
	txn ledgerdb.Txn,
	prevEpoch models.Epoch,
	boundarySlot uint64,
	protocolVersion uint,
	incomingEraID uint,
) error {
	hook := ls.epochBoundarySnapshotStakeHook()
	if hook == nil {
		return nil
	}
	evt := event.EpochTransitionEvent{
		PreviousEpoch: prevEpoch.EpochId,
		NewEpoch:      prevEpoch.EpochId + 1,
		BoundarySlot:  boundarySlot,
		SnapshotSlot:  epochBoundarySnapshotSlot(boundarySlot),
	}
	evt.ProtocolVersion = protocolVersion
	evt.IncomingEraID = &incomingEraID

	dropStaged := ls.markUtxoSetBatch(txn)
	if err := hook(txn, evt); err != nil {
		dropStaged()
		return fmt.Errorf(
			"read epoch %d snap-point stake: %w", evt.NewEpoch, err,
		)
	}
	return nil
}

// currentBoundarySPOStakeState resolves the SPO pool-stake voting state
// governance.ProcessEpoch's RATIFY phase must use for this boundary
// (mark[prevEpoch.EpochId+1] -- see governance.stakeEpochFor's doc comment),
// via the optional hook wired to the snapshot manager's
// CurrentBoundarySPOStakeRows. A nil hook returns a nil state (no override;
// governance falls back to its own DB read, correct only for a standalone
// caller that seeded that row directly, never for a real rollover -- see
// SetCurrentBoundarySPOStakeHook's doc comment for why a production node
// must always have this wired). An un-wired rollover does not silently
// tally zero stake: governance.ProcessEpoch fails the boundary with
// governance.ErrMissingCurrentBoundarySPOState once the fallback read comes
// back empty while the previous boundary's mark holds stake. incomingEraID is
// already chosen by the hard-fork transition, before its epoch row is stored.
func (ls *LedgerState) currentBoundarySPOStakeState(
	txn ledgerdb.Txn,
	prevEpoch models.Epoch,
	boundarySlot uint64,
	incomingEraID uint,
	validationOnly bool,
) (*governance.SPOVotingState, error) {
	hook := ls.currentBoundarySPOStakeHookFn()
	if validationOnly {
		hook = ls.validationBoundarySPOStakeHookFn()
	}
	if hook == nil {
		return nil, nil
	}
	evt := event.EpochTransitionEvent{
		PreviousEpoch: prevEpoch.EpochId,
		NewEpoch:      prevEpoch.EpochId + 1,
		BoundarySlot:  boundarySlot,
		SnapshotSlot:  epochBoundarySnapshotSlot(boundarySlot),
	}
	rows, err := hook(txn, evt, incomingEraID)
	if err != nil {
		return nil, err
	}
	// Bounded by the total ADA supply (<< math.MaxUint64); no overflow guard
	// needed, matching every other pool-stake summation in this rollover.
	var total uint64
	for _, r := range rows {
		total += uint64(r.TotalStake)
	}
	return &governance.SPOVotingState{Dist: rows, TotalStake: total}, nil
}

func (ls *LedgerState) boundarySnapshotEvent(
	prevEpoch models.Epoch,
	result *EpochRolloverResult,
) event.EpochTransitionEvent {
	newEpoch := result.NewCurrentEpoch
	return event.EpochTransitionEvent{
		PreviousEpoch: prevEpoch.EpochId,
		NewEpoch:      newEpoch.EpochId,
		BoundarySlot:  newEpoch.StartSlot,
		EpochNonce:    newEpoch.Nonce,
		ProtocolVersion: ls.protocolMajorForEvent(
			result.NewCurrentPParams, result.NewCurrentEra,
		),
		SnapshotSlot: epochBoundarySnapshotSlot(newEpoch.StartSlot),
	}
}

// captureEpochBoundarySnapshot invokes the snapshot hook inside the
// epoch-rollover write transaction, so the mark snapshot commits atomically
// with the epoch it describes. It is the only capture of that snapshot: a
// failure fails the rollover, because an epoch committed without its mark
// snapshot has no stake distribution to elect leaders or pay rewards from.
func (ls *LedgerState) captureEpochBoundarySnapshot(
	txn ledgerdb.Txn,
	prevEpoch models.Epoch,
	result *EpochRolloverResult,
) error {
	hook := ls.epochBoundarySnapshotHook()
	if hook == nil {
		return nil
	}
	evt := ls.boundarySnapshotEvent(prevEpoch, result)
	err := hook(txn, evt)
	if err == nil {
		err = ls.takeDeferredRewardStakeInputs(txn)
	}
	if err != nil {
		ls.discardDeferredRewardStakeInputs(txn)
		return fmt.Errorf(
			"capture epoch %d boundary snapshot: %w",
			result.NewCurrentEpoch.EpochId, err,
		)
	}
	return nil
}

// cleanupBlockNoncesBefore prunes non-checkpoint block nonces older than
// startSlot. Nonce computation needs only the recent window and the
// checkpoints.
func (ls *LedgerState) cleanupBlockNoncesBefore(
	ctx context.Context,
	startSlot uint64,
) {
	if startSlot == 0 {
		return
	}
	ls.config.Logger.Debug(
		fmt.Sprintf(
			"cleaning up non-checkpoint block nonces before slot %d",
			startSlot,
		),
		"component",
		"ledger",
	)
	ls.Lock()
	defer ls.Unlock()
	txn := ls.ledgerDB().Begin(ctx, true)
	//nolint:contextcheck // the set applies after commit, under the ledger lifecycle context
	if err := ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		ls.stageBlockNonces(txn, nil, startSlot)
		return ls.ledgerDB().DeleteBlockNoncesBeforeSlotWithoutCheckpoints(startSlot, txn)
	}); err != nil {
		ls.config.Logger.Error(
			fmt.Sprintf("failed to clean up old block nonces: %s", err),
			"component", "ledger",
		)
	}
}

// checkSlotBattle preserves body-stage detection for an incoming peer block
// that occupies a slot the local node forged. Header-stage chain selection
// detects equal-height battles across the active restricted Praos window in
// checkComparedTipSlotBattle. Both paths converge on recordSlotBattle so one
// comparison delivered through both stages is counted once.
//
// The winner cannot be read when the rival arrives. chain.AddBlock only
// accepts a block that extends the tip, so an accepted rival means the forged
// block is off the chain at that moment, and a refused one leaves ours at the
// tip; either can still reverse when chain selection switches branches (see
// AdoptLocalForgedSibling). resolveSlotBattles reports the winner from the
// chain once the tip is a security parameter of blocks past the arrival.
//
// It takes no ledger lock, so it is safe whichever one the caller holds.
func (ls *LedgerState) checkSlotBattle(e BlockfetchEvent) {
	checker := ls.loadForgedBlockChecker()
	if checker == nil {
		return
	}

	incomingSlot := e.Point.Slot
	localHashes := checker.ForgedBlockHashes(incomingSlot)
	if len(localHashes) == 0 {
		return
	}

	remoteHash := e.Point.Hash

	// A hash of our own means our own block -- not a battle. With several
	// pools, two of them can forge the slot, and either block is ours.
	if forgedByUs(checker, incomingSlot, remoteHash) {
		return
	}

	ls.recordSlotBattle(incomingSlot, localHashes[0], incomingSlot, remoteHash)
}

func (ls *LedgerState) checkComparedTipSlotBattle(
	incomingTip, localTip ochainsync.Tip,
	comparison praos.ChainComparisonResult,
	incomingView, localView praos.PraosTiebreakerView,
) {
	if comparison == praos.ChainEqual ||
		incomingTip.BlockNumber != localTip.BlockNumber {
		return
	}

	if praos.ActiveVRFTiebreakerFlavor(
		incomingTip.Point.Slot, localTip.Point.Slot,
		incomingView.TiebreakerConfig, localView.TiebreakerConfig,
	) != praos.PraosTiebreakerRestricted {
		return
	}

	checker := ls.loadForgedBlockChecker()
	if checker == nil {
		return
	}
	// Both tips ours is not a battle: with several pools, two of them can
	// forge blocks the restricted window compares.
	if !forgedByUs(checker, localTip.Point.Slot, localTip.Point.Hash) ||
		bytes.Equal(localTip.Point.Hash, incomingTip.Point.Hash) ||
		forgedByUs(checker, incomingTip.Point.Slot, incomingTip.Point.Hash) {
		return
	}

	ls.recordSlotBattle(
		localTip.Point.Slot,
		localTip.Point.Hash,
		incomingTip.Point.Slot,
		incomingTip.Point.Hash,
	)
}

func (ls *LedgerState) recordSlotBattle(
	localSlot uint64,
	localHash []byte,
	remoteSlot uint64,
	remoteHash []byte,
) {
	if ls.chain == nil {
		return
	}
	recorder := ls.loadSlotBattleRecorder()
	battle := slotBattle{
		slot:       localSlot,
		localHash:  bytes.Clone(localHash),
		remoteSlot: remoteSlot,
		remoteHash: bytes.Clone(remoteHash),
		settleAt:   ls.chain.Tip().BlockNumber + ls.slotBattleSettleDepth(),
	}
	if owner, ok := recorder.(SlotBattleOutcomeRecorder); ok {
		battle.settle = owner.SlotBattleOutcome(localSlot, battle.localHash)
	}
	if !ls.slotBattles.add(battle) {
		return
	}

	ls.config.Logger.Warn(
		"slot battle detected",
		"component", "ledger",
		"slot", localSlot,
		"remote_slot", remoteSlot,
		"local_block_hash", hex.EncodeToString(localHash),
		"remote_block_hash", hex.EncodeToString(remoteHash),
	)
	if recorder != nil {
		recorder.RecordSlotBattle()
	}
}

// selectInitialBlockfetchConn picks the connection to fetch the queued range
// from. The connection that delivered the header says only where the peer sits
// in the diffusion graph, so the selection policy, when wired, chooses among
// the peers that announced the range by measured delivery. Without a policy,
// or when none of those peers has anything to recommend, the header peer is
// used. It runs for every batch, so a better peer takes over at the next batch
// boundary while the batch in flight finishes where it started.
func (ls *LedgerState) selectInitialBlockfetchConn(
	headerConnId ouroboros.ConnectionId,
) ouroboros.ConnectionId {
	return ls.selectBlockfetchConnForWindow(headerConnId, 0)
}

// selectBlockfetchConnForWindow asks the selection policy for the queued
// window that starts skip headers past the queue head, cut exactly as a
// dispatch cuts it. The policy is asked about the window's last header, since
// a peer that announced it holds every block before it on the same chain while
// a peer that announced only the first may have forked away after it.
func (ls *LedgerState) selectBlockfetchConnForWindow(
	current ouroboros.ConnectionId,
	skip int,
) ouroboros.ConnectionId {
	if ls.blockfetchPeerFailedLocked(current) {
		selected, found, available := ls.selectTimeoutRetryBlockfetchConn(
			0,
			current,
		)
		if available && found {
			return selected
		}
		return current
	}
	if ls.config.SelectBlockfetchPeerFunc == nil {
		return current
	}
	_, end, available := ls.chain.HeaderRangeAfterBytes(
		skip,
		BlockfetchBatchSize,
		BlockfetchMaxRangeBytes,
	)
	if available == 0 || len(end.Hash) == 0 {
		return current
	}
	return ls.config.SelectBlockfetchPeerFunc(current, end)
}

func (ls *LedgerState) selectRetryBlockfetchConn(
	currentConnId ouroboros.ConnectionId,
) ouroboros.ConnectionId {
	if ls.config.GetActiveConnectionFunc != nil {
		if activeConnId := ls.config.GetActiveConnectionFunc(); activeConnId != nil {
			return *activeConnId
		}
	}
	return currentConnId
}

func (ls *LedgerState) selectTimeoutRetryBlockfetchConn(
	timeoutPenalty time.Duration,
	excluded ...ouroboros.ConnectionId,
) (ouroboros.ConnectionId, bool, bool) {
	if ls.config.SelectBlockfetchRetryPeerFunc == nil || len(excluded) == 0 {
		return ouroboros.ConnectionId{}, false, true
	}
	_, end, available := ls.chain.HeaderRangeAfterBytes(
		0,
		BlockfetchBatchSize,
		BlockfetchMaxRangeBytes,
	)
	if available == 0 || len(end.Hash) == 0 {
		// With no window there is nothing to retry, but the stall still
		// costs the peer its place in the order, so the penalty is charged
		// and any selection the callback returns is discarded.
		if timeoutPenalty > 0 {
			_, _, penaltyAvailable := ls.config.SelectBlockfetchRetryPeerFunc(
				excluded,
				ocommon.Point{},
				timeoutPenalty,
			)
			return ouroboros.ConnectionId{}, false, penaltyAvailable
		}
		return ouroboros.ConnectionId{}, false, true
	}
	selected, ok, selectionAvailable := ls.config.SelectBlockfetchRetryPeerFunc(
		excluded,
		end,
		timeoutPenalty,
	)
	if !selectionAvailable {
		return ouroboros.ConnectionId{}, false, false
	}
	if !ok || connIdKey(selected) == "" {
		return ouroboros.ConnectionId{}, false, true
	}
	for _, connId := range excluded {
		if sameConnectionId(selected, connId) {
			return ouroboros.ConnectionId{}, false, true
		}
	}
	return selected, true, true
}

func (ls *LedgerState) requestBlockfetchConnectionRecycle(
	connId ouroboros.ConnectionId,
	reason string,
	pending *pendingPublishes,
) {
	if ls.config.EventBus == nil {
		return
	}
	pending.add(
		ls.config.EventBus,
		ConnectionRecycleRequestedEventType,
		event.NewEvent(
			ConnectionRecycleRequestedEventType,
			ConnectionRecycleRequestedEvent{
				ConnectionId: connId,
				Reason:       reason,
			},
		),
	)
}

func blockfetchTimeout(headerCount int) time.Duration {
	if headerCount > 0 && headerCount <= shadowBlockfetchMaxHeaders {
		return blockfetchNearTipTimeout
	}
	return blockfetchBusyTimeout
}

// nearTipTimeoutEscalationState counts first-block timeouts of one near-tip
// range, identified by its start point. Each miss doubles that range's
// first-block bound, capped at blockfetchBusyTimeout, so a link whose latency
// exceeds the base bound is eventually given time to answer instead of being
// recycled at the same bound forever. Unlike blockfetchRangeFailureState this
// counts timeouts, and it never drops the queue or forces a re-sync: it only
// lengthens the wait.
type nearTipTimeoutEscalationState struct {
	slot   uint64
	hash   string
	misses int
}

func (s nearTipTimeoutEscalationState) matches(point ocommon.Point) bool {
	return s.misses > 0 &&
		s.slot == point.Slot &&
		s.hash == string(point.Hash)
}

// nearTipFirstBlockTimeout returns the first-block bound after the given
// number of timeouts of the same range: the base bound doubled per miss,
// never above blockfetchBusyTimeout.
func nearTipFirstBlockTimeout(misses int) time.Duration {
	timeout := blockfetchNearTipTimeout
	for i := 0; i < misses && timeout < blockfetchBusyTimeout; i++ {
		timeout *= 2
	}
	return min(timeout, blockfetchBusyTimeout)
}

// blockfetchTimeoutLocked is blockfetchTimeout for the queued header range,
// applying the escalation recorded for that range.
//
// The caller must hold chainsyncBlockfetchMutex.
func (ls *LedgerState) blockfetchTimeoutLocked() time.Duration {
	timeout, _, _ := ls.blockfetchDispatchPolicyLocked()
	return timeout
}

// blockfetchDispatchPolicyLocked returns the first watchdog bound for the
// queued header range, whether that range takes the near-tip first-block
// policy, and the range's start point.
//
// The caller must hold chainsyncBlockfetchMutex.
func (ls *LedgerState) blockfetchDispatchPolicyLocked() (
	time.Duration,
	bool,
	ocommon.Point,
) {
	timeout := blockfetchTimeout(ls.chain.HeaderCount())
	if timeout != blockfetchNearTipTimeout {
		return timeout, false, ocommon.Point{}
	}
	start, _ := ls.chain.HeaderRange(BlockfetchBatchSize)
	if ls.nearTipTimeoutEscalation.matches(start) {
		timeout = nearTipFirstBlockTimeout(
			ls.nearTipTimeoutEscalation.misses,
		)
	}
	return timeout, true, start
}

// noteNearTipFirstBlockTimeoutLocked records a first-block timeout of the
// near-tip range starting at start.
//
// The caller must hold chainsyncBlockfetchMutex.
func (ls *LedgerState) noteNearTipFirstBlockTimeoutLocked(
	start ocommon.Point,
) {
	if ls.nearTipTimeoutEscalation.matches(start) {
		ls.nearTipTimeoutEscalation.misses++
		return
	}
	ls.nearTipTimeoutEscalation = nearTipTimeoutEscalationState{
		slot:   start.Slot,
		hash:   string(start.Hash),
		misses: 1,
	}
}

// armBlockfetchTimeoutLocked arms the timeout before the request leaves the
// blockfetch mutex. A peer can send StartBatch and blocks immediately, so the
// timer must exist before the external request is allowed to run.
//
// The caller must hold chainsyncBlockfetchMutex.
func (ls *LedgerState) armBlockfetchTimeoutLocked(
	connId ouroboros.ConnectionId,
) {
	timeout, nearTip, start := ls.blockfetchDispatchPolicyLocked()
	ls.armBlockfetchTimeoutForLocked(connId, timeout)
	ls.activeNearTipFirstBlockWatchdog = nearTip
	ls.activeNearTipStart = start
}

// armBlockfetchTimeoutForLocked replaces the active watchdog. Replacing the
// timer and advancing its generation prevents a callback that already fired
// from timing out a batch after a block extended its streaming allowance.
//
// The caller must hold chainsyncBlockfetchMutex.
func (ls *LedgerState) armBlockfetchTimeoutForLocked(
	connId ouroboros.ConnectionId,
	timeout time.Duration,
) {
	// Stop any existing timer before creating a new one
	if ls.chainsyncBlockfetchTimeoutTimer != nil {
		ls.chainsyncBlockfetchTimeoutTimer.Stop()
		ls.chainsyncBlockfetchTimeoutTimer = nil
	}

	// Increment generation counter to invalidate any pending timer callbacks
	ls.chainsyncBlockfetchTimerGeneration++
	currentGeneration := ls.chainsyncBlockfetchTimerGeneration
	ls.activeBlockfetchTimeout = timeout
	ls.activeNearTipFirstBlockWatchdog = false

	// Start timeout timer for blockfetch operation. Near-tip windows use the
	// stricter first-block policy; bulk windows keep the catch-up bound. The
	// first near-tip block or applied bulk progress rearms the timer in
	// handleEventBlockfetchBlockDeferredInternal.
	ls.chainsyncBlockfetchTimeoutTimer = time.AfterFunc(
		timeout,
		func() {
			var pending pendingPublishes
			defer pending.flush()
			ls.chainsyncBlockfetchMutex.Lock()
			defer ls.chainsyncBlockfetchMutex.Unlock()
			ls.handleBlockfetchTimeoutGenerationLocked(
				connId,
				currentGeneration,
				&pending,
			)
		},
	)
}

func (ls *LedgerState) handleBlockfetchTimeoutGenerationLocked(
	connId ouroboros.ConnectionId,
	generation uint64,
	pending *pendingPublishes,
) {
	if ls.chainsyncBlockfetchTimerGeneration != generation {
		return
	}
	ls.handleBlockfetchTimeoutLocked(connId, pending)
}

func (ls *LedgerState) activeBlockfetchWatchdog() time.Duration {
	if ls.activeBlockfetchTimeout > 0 {
		return ls.activeBlockfetchTimeout
	}
	return ls.blockfetchTimeoutLocked()
}

// waitForBlockfetchRequestLocked drains a previous request before allowing
// the connection to be reused. Blockfetch callbacks identify only their
// connection, so accepting a late block or BatchDone after the same peer has
// been assigned to a new batch would apply the old response to new state.
//
// The caller owns chainsyncBlockfetchMutex. This function returns with it
// locked, including after the bounded wait expires.
func (ls *LedgerState) waitForBlockfetchRequestLockedWithSignal(
	connId ouroboros.ConnectionId,
	waitStarted chan<- struct{},
) error {
	key := connIdKey(connId)
	if key == "" {
		return nil
	}
	var shutdownDone <-chan struct{}
	if ls.ctx != nil {
		if err := ls.ctx.Err(); err != nil {
			return fmt.Errorf("blockfetch request canceled: %w", err)
		}
		shutdownDone = ls.ctx.Done()
	}
	for {
		if ls.ctx != nil {
			if err := ls.ctx.Err(); err != nil {
				return fmt.Errorf("blockfetch request canceled: %w", err)
			}
		}
		entries, ok := ls.blockfetchRequestsInFlight[key]
		if !ok || len(entries) == 0 {
			return nil
		}
		// Wait for the oldest outstanding request first; the loop re-checks
		// after it drains, so a second request pipelined onto the same
		// connection (see nextBlockfetchRequest) is waited for in turn
		// before the connection is considered free.
		requestDone := entries[0]
		ls.chainsyncBlockfetchMutex.Unlock()
		if waitStarted != nil {
			close(waitStarted)
			waitStarted = nil
		}
		timer := time.NewTimer(blockfetchBusyTimeout)
		select {
		case <-requestDone:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-shutdownDone:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			ls.chainsyncBlockfetchMutex.Lock()
			return fmt.Errorf("blockfetch request canceled: %w", ls.ctx.Err())
		case <-timer.C:
			ls.chainsyncBlockfetchMutex.Lock()
			return fmt.Errorf(
				"blockfetch connection %s remains busy after %s",
				connId.String(),
				blockfetchBusyTimeout,
			)
		}
		ls.chainsyncBlockfetchMutex.Lock()
	}
}

// beginBlockfetchRequestLocked records a request whose callbacks are still
// allowed to arrive, appending it to any other request already outstanding on
// the same connection. Pipelining can leave two requests outstanding on one
// connection at once (the active batch and one pre-queued "next" request --
// see nextBlockfetchRequest), and gouroboros delivers responses for a
// connection strictly FIFO, so appending here keeps the slice in send order.
// The entry is bound to its request ID once the dispatch returns (see
// bindBlockfetchRequestIdLocked). The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) beginBlockfetchRequestLocked(
	connId ouroboros.ConnectionId,
) chan struct{} {
	if ls.blockfetchRequestsInFlight == nil {
		ls.blockfetchRequestsInFlight = make(map[string][]chan struct{})
	}
	done := make(chan struct{})
	key := connIdKey(connId)
	ls.blockfetchRequestsInFlight[key] = append(
		ls.blockfetchRequestsInFlight[key],
		done,
	)
	return done
}

// endBlockfetchRequestLocked releases a request that never actually reached
// the peer (a synchronous dispatch failure). It removes done by identity
// rather than assuming it is at the front of connId's queue: with pipelining,
// a second request can already be outstanding on the same connection when
// this one's own dispatch fails. The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) endBlockfetchRequestLocked(
	connId ouroboros.ConnectionId,
	done chan struct{},
) {
	delete(ls.blockfetchUnboundReleases, done)
	key := connIdKey(connId)
	if i := slices.Index(ls.blockfetchRequestsInFlight[key], done); i >= 0 {
		ls.removeBlockfetchRequestAtLocked(key, i)
	}
}

// removeBlockfetchRequestAtLocked closes and removes entry i of key's
// in-flight slice. The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) removeBlockfetchRequestAtLocked(key string, i int) {
	entries := ls.blockfetchRequestsInFlight[key]
	if i < 0 || i >= len(entries) {
		return
	}
	done := entries[i]
	close(done)
	delete(ls.blockfetchRequestIds, done)
	entries = slices.Delete(entries, i, i+1)
	if len(entries) == 0 {
		delete(ls.blockfetchRequestsInFlight, key)
		return
	}
	ls.blockfetchRequestsInFlight[key] = entries
}

// completeBlockfetchRequestLocked releases the oldest outstanding request on
// connId. It is the fallback for a terminal event carrying no request ID and
// for teardown of a batch whose entry is not tracked by identity; production
// dispatches track both, so their events and teardown go through
// completeBlockfetchRequestForEventLocked and releaseBlockfetchRequestLocked.
// The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) completeBlockfetchRequestLocked(
	connId ouroboros.ConnectionId,
) {
	key := connIdKey(connId)
	if len(ls.blockfetchRequestsInFlight[key]) == 0 {
		return
	}
	ls.removeBlockfetchRequestAtLocked(key, 0)
}

// bindBlockfetchRequestIdLocked records the request ID RequestRange returned
// for done. The request was sent with the mutex released, so its terminal
// event or a teardown may already have removed done; blockfetchUnboundReleases
// says which, and a teardown's release is carried forward by ID so the
// request's own terminal event is still recognized when it arrives. The
// caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) bindBlockfetchRequestIdLocked(
	connId ouroboros.ConnectionId,
	done chan struct{},
	requestId uint64,
) {
	if done == nil {
		return
	}
	if requestId == 0 {
		delete(ls.blockfetchUnboundReleases, done)
		return
	}
	key := connIdKey(connId)
	if slices.Contains(ls.blockfetchRequestsInFlight[key], done) {
		if ls.blockfetchRequestIds == nil {
			ls.blockfetchRequestIds = make(map[chan struct{}]uint64)
		}
		ls.blockfetchRequestIds[done] = requestId
		return
	}
	terminalSeen, ok := ls.blockfetchUnboundReleases[done]
	if !ok {
		return
	}
	delete(ls.blockfetchUnboundReleases, done)
	if !terminalSeen {
		ls.noteReleasedBlockfetchRequestLocked(key, requestId, false)
	}
}

func (ls *LedgerState) noteReleasedBlockfetchRequestLocked(
	key string,
	requestId uint64,
	latched bool,
) {
	if ls.blockfetchReleasedRequestIds == nil {
		ls.blockfetchReleasedRequestIds = make(map[string]map[uint64]bool)
	}
	released := ls.blockfetchReleasedRequestIds[key]
	if released == nil {
		released = make(map[uint64]bool)
		ls.blockfetchReleasedRequestIds[key] = released
	}
	released[requestId] = latched
}

func (ls *LedgerState) markUnboundBlockfetchReleaseLocked(
	done chan struct{},
	terminalSeen bool,
) {
	if ls.blockfetchUnboundReleases == nil {
		ls.blockfetchUnboundReleases = make(map[chan struct{}]bool)
	}
	ls.blockfetchUnboundReleases[done] = terminalSeen
}

// completeBlockfetchRequestForEventLocked releases the request a terminal
// event belongs to, after that event has been handled. The dispatch returns
// long before the EventBus subscriber drains the event; keeping the request
// in flight until then prevents a same-connection restart from admitting old
// queued events.
//
// The entry is selected by request ID, not queue position. Pipelining keeps
// up to two requests outstanding per connection, and teardown releases
// entries whose requests are still outstanding with the peer, so the front
// entry is not necessarily this event's. A released request's terminal event
// releases nothing and is reported as stale, with whether the discard latch
// was armed for it, so the caller drops it instead of attributing it to the
// batch that replaced it. An ID with no bound entry belongs to a dispatch
// that has not yet returned its ID, which releases the oldest unbound entry:
// IDs are assigned in send order, and a dispatch returns before the next one
// on its connection is issued. The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) completeBlockfetchRequestForEventLocked(
	connId ouroboros.ConnectionId,
	requestId uint64,
) (stale bool, latched bool) {
	if requestId == 0 {
		ls.completeBlockfetchRequestLocked(connId)
		return false, false
	}
	key := connIdKey(connId)
	if released := ls.blockfetchReleasedRequestIds[key]; released != nil {
		if latched, ok := released[requestId]; ok {
			delete(released, requestId)
			if len(released) == 0 {
				delete(ls.blockfetchReleasedRequestIds, key)
			}
			return true, latched
		}
	}
	entries := ls.blockfetchRequestsInFlight[key]
	for i, done := range entries {
		if id, ok := ls.blockfetchRequestIds[done]; ok && id == requestId {
			ls.removeBlockfetchRequestAtLocked(key, i)
			return false, false
		}
	}
	for i, done := range entries {
		if _, bound := ls.blockfetchRequestIds[done]; !bound {
			ls.removeBlockfetchRequestAtLocked(key, i)
			ls.markUnboundBlockfetchReleaseLocked(done, true)
			return false, false
		}
	}
	return false, false
}

// releaseBlockfetchRequestLocked releases done ahead of its terminal event,
// for teardown paths that abandon a request still outstanding with the peer.
// The request is remembered by ID so its own terminal event, when it arrives,
// releases nothing else; latched says the caller also armed the discard latch
// for it, which that event then consumes. A request whose ID is not yet bound
// is remembered as unlatched, which holds for every caller: only the active
// batch's dispatch can still be outstanding unbound. A nil done is an
// untracked batch and falls back to the connection's oldest entry, unless
// that entry is a pre-queued request whose dispatch is still outside the
// mutex. No teardown has seen that request and removing it would record
// nothing, so its late events would be taken for whatever batch next runs on
// the connection. It stays tracked, holding the connection, until its
// dispatch binds it and finds its batch gone, or its terminal event releases
// it. A bound entry is released and remembered by ID as latched. The caller
// owns chainsyncBlockfetchMutex.
func (ls *LedgerState) releaseBlockfetchRequestLocked(
	connId ouroboros.ConnectionId,
	done chan struct{},
	latched bool,
) {
	if done == nil {
		entries := ls.blockfetchRequestsInFlight[connIdKey(connId)]
		if len(entries) > 0 {
			_, dispatching := ls.blockfetchPrefetchDispatching[entries[0]]
			if dispatching {
				return
			}
			// A request with a bound ID and no owner is an abandoned one the
			// discard latch counts. Its late terminal event must find it
			// released and latched; an unrecorded removal lets that event
			// release the entry of whichever dispatch has no ID yet.
			if id, bound := ls.blockfetchRequestIds[entries[0]]; bound {
				ls.removeBlockfetchRequestAtLocked(connIdKey(connId), 0)
				ls.noteReleasedBlockfetchRequestLocked(
					connIdKey(connId),
					id,
					true,
				)
				return
			}
		}
		ls.completeBlockfetchRequestLocked(connId)
		return
	}
	key := connIdKey(connId)
	i := slices.Index(ls.blockfetchRequestsInFlight[key], done)
	if i < 0 {
		return
	}
	requestId, bound := ls.blockfetchRequestIds[done]
	ls.removeBlockfetchRequestAtLocked(key, i)
	if bound {
		ls.noteReleasedBlockfetchRequestLocked(key, requestId, latched)
		return
	}
	ls.markUnboundBlockfetchReleaseLocked(done, false)
}

// releaseAllBlockfetchRequestsLocked releases every request on a closed
// connection. No terminal event that arrives afterwards needs recognizing,
// so the connection's released-ID set is dropped and an unbound entry is
// treated as already terminated. The caller owns chainsyncBlockfetchMutex.
func (ls *LedgerState) releaseAllBlockfetchRequestsLocked(
	connId ouroboros.ConnectionId,
) {
	key := connIdKey(connId)
	for len(ls.blockfetchRequestsInFlight[key]) > 0 {
		done := ls.blockfetchRequestsInFlight[key][0]
		if _, bound := ls.blockfetchRequestIds[done]; !bound {
			ls.markUnboundBlockfetchReleaseLocked(done, true)
		}
		ls.removeBlockfetchRequestAtLocked(key, 0)
	}
	delete(ls.blockfetchReleasedRequestIds, key)
}

func (ls *LedgerState) resetBlockfetchInFlightTimeoutsLocked() {
	ls.blockfetchInFlightTimeoutGeneration = 0
	ls.blockfetchInFlightTimeoutCount = 0
}

// blockfetchRequestRangeStart starts the external request. It must be called
// without chainsyncBlockfetchMutex held; the blockfetch protocol may wait for
// a previous request whose receive callback needs that mutex to publish its
// final block.
func (ls *LedgerState) blockfetchRequestRangeStart(
	connId ouroboros.ConnectionId,
	start ocommon.Point,
	end ocommon.Point,
) (uint64, error) {
	if ls.config.BlockfetchRequestRangeFunc == nil {
		return 0, errors.New("blockfetch request range func not configured")
	}
	requestId, err := ls.config.BlockfetchRequestRangeFunc(
		connId,
		start,
		end,
	)
	if err != nil {
		return 0, fmt.Errorf("request block range: %w", err)
	}
	return requestId, nil
}

func (ls *LedgerState) signalChainsyncCapacityChangedLocked() {
	if ls.chainsyncCapacityChanged != nil {
		close(ls.chainsyncCapacityChanged)
		ls.chainsyncCapacityChanged = nil
	}
}

func (ls *LedgerState) blockfetchRequestRangeCleanup() {
	ls.signalChainsyncCapacityChangedLocked()
	// A normal BatchDone releases its own request before reaching cleanup,
	// which makes the release of that same entry here a no-op. Timeout,
	// disconnect, and winner-takes-batch cleanup paths have no later
	// completion event to release the other reservations, so release both
	// here, by identity: the front entry on the connection may be a
	// different, still-outstanding request.
	ls.releaseBlockfetchRequestLocked(
		ls.activeBlockfetchConnId,
		ls.activeBlockfetchRequestDone,
		false,
	)
	ls.releaseBlockfetchRequestLocked(
		ls.shadowBlockfetchConnId,
		ls.shadowBlockfetchRequestDone,
		false,
	)
	ls.activeBlockfetchRequestDone = nil
	ls.shadowBlockfetchRequestDone = nil
	// A pre-queued "next" request (see nextBlockfetchRequest) is abandoned by
	// every path that reaches this cleanup, the same as the active and
	// shadow requests above: there is no batch left for it to be promoted
	// into. It is still outstanding with the peer, so releasing its
	// bookkeeping is not enough: arm the discard latch too, or its own later
	// terminal event is accepted as the replacement batch's completion on a
	// same-connection redispatch and completes that batch with nothing
	// applied.
	if next := ls.nextBlockfetchRequest; next != nil {
		ls.releaseBlockfetchRequestLocked(next.connId, next.done, true)
		ls.discardNextBlockfetchRequestLocked()
	}
	// Stop the timeout timer if running and invalidate any pending callbacks
	if ls.chainsyncBlockfetchTimeoutTimer != nil {
		ls.chainsyncBlockfetchTimeoutTimer.Stop()
		ls.chainsyncBlockfetchTimeoutTimer = nil
	}
	ls.activeBlockfetchTimeout = 0
	// Increment generation to ensure any pending timer callbacks are ignored
	ls.chainsyncBlockfetchTimerGeneration++
	// Clear shadow blockfetch state for the completed batch
	ls.shadowBlockfetchConnId = ouroboros.ConnectionId{}
	ls.shadowBlockReceivedHashes = nil
	ls.blockfetchProgressContributors = nil
	ls.firstBlockReceived = false
	ls.resetPendingBlockfetchEvents()
	// Close our blockfetch done signal channel
	ls.chainsyncBlockfetchReadyMutex.Lock()
	defer ls.chainsyncBlockfetchReadyMutex.Unlock()
	if ls.chainsyncBlockfetchReadyChan != nil {
		close(ls.chainsyncBlockfetchReadyChan)
		ls.chainsyncBlockfetchReadyChan = nil
		ls.metrics.setBatchInFlight(false)
	}
}

func (ls *LedgerState) handleBlockfetchTimeoutLocked(
	currentConnId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	// This path discards the header queue and restarts blockfetch, both of
	// which enqueue chain.header events on the chain-level sequencer. A
	// blockfetch timeout means the peer stopped sending, so no later handler
	// is guaranteed to drain it and an announcement would stay armed past
	// the vote window. Registered here rather than in the timer callback so
	// every caller of this function is covered. See
	// chain.Chain.PublishPendingChainUpdates.
	pending.drainChain(ls.chain)
	if ls.blockfetchPrimaryRequestGeneration != 0 {
		// The protocol request is still blocked outside the ledger mutex, so it
		// has not returned a request ID that can be safely superseded. Penalize
		// and recycle the connection: protocol shutdown interrupts RequestRange,
		// and the connection-close path releases its reservation. Issuing a
		// duplicate here would let the late request's unbound callbacks be
		// mistaken for the replacement batch.
		if ls.blockfetchInFlightTimeoutGeneration !=
			ls.blockfetchPrimaryRequestGeneration {
			ls.blockfetchInFlightTimeoutGeneration = ls.blockfetchPrimaryRequestGeneration
			ls.blockfetchInFlightTimeoutCount = 0
		}
		timeout := ls.activeBlockfetchWatchdog()
		firstTimeout := ls.blockfetchInFlightTimeoutCount == 0
		if firstTimeout && !ls.firstBlockReceived &&
			ls.config.RecordBlockfetchLatencyFunc != nil {
			ls.config.RecordBlockfetchLatencyFunc(currentConnId, timeout)
		}
		if ls.blockfetchInFlightTimeoutCount <
			blockfetchInFlightTimeoutWarnThreshold {
			ls.blockfetchInFlightTimeoutCount++
		}
		if firstTimeout {
			ls.requestBlockfetchConnectionRecycle(
				currentConnId,
				"blockfetch_dispatch_timeout",
				pending,
			)
		}
		logFn := ls.config.Logger.Debug
		if ls.blockfetchInFlightTimeoutCount >=
			blockfetchInFlightTimeoutWarnThreshold {
			logFn = ls.config.Logger.Warn
		}
		logFn(
			"blockfetch request still in flight at timeout; waiting for it to return",
			"component",
			"ledger",
			"connection_id",
			currentConnId.String(),
			"request_generation",
			ls.blockfetchPrimaryRequestGeneration,
			"in_flight_timeout_count",
			ls.blockfetchInFlightTimeoutCount,
			"in_flight_elapsed",
			time.Since(ls.activeBlockfetchStart),
		)
		if ls.config.EventBus == nil {
			ls.armBlockfetchTimeoutLocked(currentConnId)
		}
		return
	}
	headerCount := ls.chain.HeaderCount()
	timeout := ls.activeBlockfetchWatchdog()
	if headerCount == 0 {
		if !ls.firstBlockReceived && ls.config.RecordBlockfetchLatencyFunc != nil {
			ls.config.RecordBlockfetchLatencyFunc(currentConnId, timeout)
		}
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		ls.clearQueuedHeaders()
		ls.config.Logger.Info(
			fmt.Sprintf(
				"blockfetch operation timed out after %s",
				timeout,
			),
			"component",
			"ledger",
			"connection_id",
			currentConnId.String(),
		)
		return
	}

	headerStart, headerEnd, _ := ls.chain.HeaderRangeAfterBytes(
		0,
		BlockfetchBatchSize,
		BlockfetchMaxRangeBytes,
	)
	// Classify from the range as dispatched: headers queued while the request
	// was in flight must not hide a genuine first-block miss.
	if !ls.firstBlockReceived && ls.activeNearTipFirstBlockWatchdog {
		ls.noteNearTipFirstBlockTimeoutLocked(ls.activeNearTipStart)
	}
	excluded := []ouroboros.ConnectionId{currentConnId}
	shadowConnId := ls.shadowBlockfetchConnId
	if connIdKey(shadowConnId) != "" &&
		!sameConnectionId(shadowConnId, currentConnId) {
		excluded = append(excluded, shadowConnId)
		if _, blocked := ls.blockfetchShadowRequestsInFlight[connIdKey(shadowConnId)]; blocked {
			ls.requestBlockfetchConnectionRecycle(
				shadowConnId,
				"blockfetch_shadow_dispatch_timeout",
				pending,
			)
		}
	}
	timeoutPenalty := time.Duration(0)
	if !ls.firstBlockReceived {
		timeoutPenalty = timeout
	}
	partialResponderFailed := false
	if ls.firstBlockReceived &&
		ls.config.MarkBlockfetchPeersFailedFunc != nil {
		responders := ls.blockfetchProgressContributors
		if len(responders) == 0 {
			responders = []ouroboros.ConnectionId{currentConnId}
		}
		if !ls.config.MarkBlockfetchPeersFailedFunc(responders) {
			ls.armBlockfetchTimeoutLocked(currentConnId)
			return
		}
		partialResponderFailed = true
		for _, responder := range responders {
			ls.markBlockfetchPeerFailedLocked(responder)
			// Headers already buffered from the responder would otherwise
			// be replayed into header admission, which only fences live
			// events.
			ls.rejectBufferedHeaderEvents(
				ls.takeBufferedPeerHeaders(responder),
				pending,
			)
			ls.requestBlockfetchConnectionRecycle(
				responder,
				"blockfetch_progress_timeout",
				pending,
			)
		}
	}
	if ls.config.SelectBlockfetchRetryPeerFunc == nil &&
		timeoutPenalty > 0 && ls.config.RecordBlockfetchLatencyFunc != nil {
		ls.config.RecordBlockfetchLatencyFunc(currentConnId, timeoutPenalty)
		timeoutPenalty = 0
	}
	retryConnId, retryAvailable, selectionAvailable := ls.selectTimeoutRetryBlockfetchConn(
		timeoutPenalty,
		excluded...,
	)
	if !selectionAvailable {
		ls.armBlockfetchTimeoutLocked(currentConnId)
		return
	}
	if !retryAvailable {
		recycleReason := "blockfetch_response_timeout"
		if ls.firstBlockReceived &&
			(len(ls.blockfetchProgressContributors) == 0 ||
				ls.blockfetchProgressContributorLocked(currentConnId)) {
			recycleReason = "blockfetch_progress_timeout"
		}
		ls.config.Logger.Warn(
			"blockfetch operation timed out without another range holder; recycling connection",
			"component", "ledger",
			"connection_id", currentConnId.String(),
			"header_start_slot", headerStart.Slot,
			"header_end_slot", headerEnd.Slot,
			"header_count", headerCount,
		)
		if !ls.blockfetchPeerFailedLocked(currentConnId) {
			ls.requestBlockfetchConnectionRecycle(
				currentConnId,
				recycleReason,
				pending,
			)
		}
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		for _, connId := range excluded {
			if sameConnectionId(ls.selectedBlockfetchConnId, connId) {
				ls.selectedBlockfetchConnId = ouroboros.ConnectionId{}
				break
			}
		}
		return
	}
	if ls.firstBlockReceived && !partialResponderFailed {
		// A partial responder has already consumed the entire progress window.
		// Retrying this range elsewhere is not enough: without removing the
		// connection it can win a later range again on its favorable first-block
		// latency despite never having completed a throughput sample.
		ls.requestBlockfetchConnectionRecycle(
			currentConnId,
			"blockfetch_progress_timeout",
			pending,
		)
	}
	ls.blockfetchRequestRangeCleanup()
	ls.config.Logger.Warn(
		"blockfetch operation timed out, retrying queued range",
		"component", "ledger",
		"previous_connection_id", currentConnId.String(),
		"retry_connection_id", retryConnId.String(),
		"header_start_slot", headerStart.Slot,
		"header_end_slot", headerEnd.Slot,
		"header_count", headerCount,
	)
	if err := ls.startQueuedBlockfetchOnLocked(
		retryConnId,
		pending,
	); err != nil {
		ls.config.Logger.Error(
			"failed to retry blockfetch range after timeout",
			"component", "ledger",
			"connection_id", retryConnId.String(),
			"error", err,
		)
		fallbackExcluded := append(excluded, retryConnId)
		nextConnId, ok, fallbackSelectionAvailable := ls.selectTimeoutRetryBlockfetchConn(
			0,
			fallbackExcluded...,
		)
		if !fallbackSelectionAvailable {
			ls.armBlockfetchTimeoutLocked(retryConnId)
			return
		}
		if ok {
			ls.config.Logger.Warn(
				"retrying queued range on alternate blockfetch connection",
				"component", "ledger",
				"failed_connection_id", retryConnId.String(),
				"retry_connection_id", nextConnId.String(),
				"header_count", ls.chain.HeaderCount(),
			)
			if retryErr := ls.startQueuedBlockfetchOnLocked(
				nextConnId,
				pending,
			); retryErr != nil {
				ls.config.Logger.Error(
					"failed to restart queued blockfetch after timeout retry failure",
					"component",
					"ledger",
					"connection_id",
					nextConnId.String(),
					"error",
					retryErr,
				)
				ls.requestBlockfetchTimeoutRetryResync(retryConnId, pending)
			}
		} else {
			ls.requestBlockfetchTimeoutRetryResync(retryConnId, pending)
		}
	}
}

func (ls *LedgerState) requestBlockfetchTimeoutRetryResync(
	connId ouroboros.ConnectionId,
	pending *pendingPublishes,
) {
	if ls.chain.HeaderCount() == 0 || ls.config.EventBus == nil || pending == nil {
		return
	}
	pending.add(
		ls.config.EventBus,
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				ConnectionId: connId,
				Reason:       event.ChainsyncResyncReasonBlockfetchTimeoutRetryFailed,
			},
		),
	)
}

func (ls *LedgerState) handleEventBlockfetchBatchDone(
	e BlockfetchEvent,
	pending *pendingPublishes,
) error {
	// The dispatch returned before this event reached the ledger
	// subscriber. Complete the request here so a same-connection restart waits
	// for the old protocol request's events to drain.
	stale, latched := ls.completeBlockfetchRequestForEventLocked(
		e.ConnectionId,
		e.RequestId,
	)
	// A request a teardown already abandoned belongs to no batch, whatever
	// now runs on its connection. It consumes the discard latch only if the
	// latch was armed for it; otherwise it would open the latch early for a
	// request that still needs it.
	if stale && !latched {
		return nil
	}
	// Drop batch-done from a stale connection (e.g., after connection switch).
	// Accept it from either the primary or the shadow peer: in the near-tip
	// shadow path the shadow can win the race and emit BatchDone before the
	// slow primary, and waiting for the primary's BatchDone defeats the
	// purpose of dispatching a shadow at all.
	if stale ||
		(connIdKey(ls.blockfetchDiscardConnId) != "" &&
			sameConnectionId(e.ConnectionId, ls.blockfetchDiscardConnId)) {
		if !sameConnectionId(e.ConnectionId, ls.blockfetchDiscardConnId) {
			return nil
		}
		// BatchDone is the ordering barrier for the abandoned request. Up to
		// two requests (the active batch plus one pre-queued "next" request)
		// can be abandoned on the same connection at once, so this only
		// resumes normal acceptance once every one of them has been drained.
		ls.blockfetchDiscardBatchesRemaining--
		if ls.blockfetchDiscardBatchesRemaining <= 0 {
			ls.blockfetchDiscardConnId = ouroboros.ConnectionId{}
			ls.blockfetchDiscardBatchesRemaining = 0
		}
		return nil
	}
	if ls.chainsyncBlockfetchReadyChan == nil {
		return nil
	}
	fromActive := sameConnectionId(e.ConnectionId, ls.activeBlockfetchConnId)
	fromShadow := connIdKey(ls.shadowBlockfetchConnId) != "" &&
		sameConnectionId(e.ConnectionId, ls.shadowBlockfetchConnId)
	if !fromActive && !fromShadow {
		return nil
	}
	// If the shadow wins the race, treat it as the active connection for
	// the rest of this completion path so retry/resync decisions are made
	// against the peer that actually drove the batch to completion.
	if fromShadow && !fromActive {
		ls.activeBlockfetchConnId = ls.shadowBlockfetchConnId
		// The losing primary's request stays reserved until its own terminal
		// event or connection close releases it.
		ls.activeBlockfetchRequestDone = ls.shadowBlockfetchRequestDone
		ls.config.Logger.Debug(
			"shadow blockfetch peer completed batch ahead of primary",
			"component", "ledger",
			"shadow_connection_id", e.ConnectionId.String(),
		)
	}
	if e.RangeErr == nil {
		ls.recordBatchDeliveryLocked(e.ConnectionId)
	}
	// Stop the blockfetch timeout timer and invalidate any pending callbacks
	if ls.chainsyncBlockfetchTimeoutTimer != nil {
		ls.chainsyncBlockfetchTimeoutTimer.Stop()
		ls.chainsyncBlockfetchTimeoutTimer = nil
	}
	ls.activeBlockfetchTimeout = 0
	ls.chainsyncBlockfetchTimerGeneration++
	// e.RangeErr carries a pipelined request's terminal outcome (see
	// RangeDoneFunc), which BatchDone never previously communicated at all.
	// A NoBlocks-shaped error needs no distinct handling here: gouroboros
	// only resolves NoBlocks before MsgStartBatch is ever sent, so it always
	// leaves batchBlocksApplied at 0 with the queued headers untouched --
	// exactly the shape the appliedBlockCount==0 branch below already routes
	// through noteBlockfetchRangeUnavailable.
	//
	// Anything else non-nil is a transport, protocol, or decode failure.
	// Those used to resolve the request before MsgStartBatch and so returned
	// synchronously from GetBlockRange, where they were deliberately not
	// counted against the range (see blockfetchMaxSameRangeFailures); under
	// RequestRange they arrive here instead, wearing the same
	// no-block-applied shape as a genuine NoBlocks. Counting them would drop
	// a queued range that is still obtainable and force a chainsync
	// re-intersect, so the unavailable-count branch below is suppressed for
	// them and the failure is logged rather than silently dropped.
	transportRangeErr := e.RangeErr != nil &&
		!errors.Is(e.RangeErr, blockfetch.ErrNoBlocks)
	if transportRangeErr {
		ls.config.Logger.Warn(
			"blockfetch range request resolved with an error",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"applied_block_count", ls.batchBlocksApplied,
			"error", e.RangeErr,
		)
	}
	if err := ls.flushPendingBlockfetchBlocksDeferred(pending); err != nil {
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}

		// If the range end's insert failed, then the batch ends with no
		// continuation, and the flush is armed again for the headers it left
		// queued, so that a batch starts for them without waiting for a new
		// header: the flush armed at their admission was spent while the
		// batch ran.
		ls.armQueuedBlockfetchFlush()
		return err
	}
	// The count that matters is blocks *applied*, not blocks received. A batch
	// whose blocks all arrive and are then discarded or rejected leaves the
	// header queue exactly where it was, so gating the recovery on delivery
	// alone let the same range be re-requested without bound while every reply
	// was thrown away.
	appliedBlockCount := ls.batchBlocksApplied
	// Continue fetching as long as there are queued headers
	remainingHeaders := ls.chain.HeaderCount()
	if remainingHeaders > 0 {
		ls.config.Logger.Debug(
			"batch done, checking for more headers",
			"component", "ledger",
			"remaining_headers", remainingHeaders,
		)
	}
	// A batch that completed without delivering a block while headers stayed
	// queued is one of the two shapes of "could not obtain the queued range";
	// the other is a NoBlocks reply, which reaches this same branch carrying
	// blockfetch.ErrNoBlocks in e.RangeErr. Both feed the same streak. A
	// transport-shaped RangeErr wears the same shape but establishes nothing
	// about the range, so it is excluded.
	if appliedBlockCount == 0 && remainingHeaders > 0 && !transportRangeErr {
		batchStart, _ := ls.chain.HeaderRange(BlockfetchBatchSize)
		if ls.noteBlockfetchRangeUnavailable(
			e.ConnectionId,
			batchStart,
			"batch completed without extending the chain",
			pending,
		) {
			return nil
		}
	}
	upstreamTipSlot := ls.UpstreamTipSlot()
	// Excluded for the same reason as the unavailable-count branch above: a
	// transport-shaped RangeErr says nothing about whether the queued range
	// is obtainable, and this branch's no-alternate-connection leg clears
	// the header queue and forces a chainsync re-intersect. Falling through
	// instead re-dispatches the queued headers on the next blockfetch
	// connection, which is the recovery a failed transport actually wants.
	if appliedBlockCount == 0 &&
		!transportRangeErr &&
		remainingHeaders > 0 &&
		upstreamTipSlot > ls.Tip().Point.Slot &&
		upstreamTipSlot-ls.Tip().Point.Slot >= blockfetchMinBatchGapSlots {
		retryConnId := ls.selectRetryBlockfetchConn(e.ConnectionId)
		ls.blockfetchRequestRangeCleanup()
		if connIdKey(retryConnId) != "" &&
			!sameConnectionId(retryConnId, e.ConnectionId) {
			ls.config.Logger.Warn(
				"blockfetch batch returned no blocks, retrying queued range on alternate connection",
				"component",
				"ledger",
				"previous_connection_id",
				e.ConnectionId.String(),
				"retry_connection_id",
				retryConnId.String(),
				"remaining_headers",
				remainingHeaders,
			)
			ls.startQueuedBlockfetchFromEventLocked(
				retryConnId,
				e.ConnectionId,
				"empty blockfetch batch alternate retry failed",
			)
			return nil
		}
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		ls.clearQueuedHeaders()
		ls.config.Logger.Warn(
			"blockfetch batch returned no blocks, requesting chainsync re-sync",
			"component", "ledger",
			"connection_id", e.ConnectionId.String(),
			"remaining_headers", remainingHeaders,
		)
		ls.requestChainsyncResync(
			e.ConnectionId,
			"empty blockfetch batch",
			pending,
		)
		return nil
	}
	if remainingHeaders == 0 {
		// No more headers to fetch, allow chainsync to collect more
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		ls.clearQueuedHeaders()
		if nextConnId, ok := ls.nextBufferedHeaderConnId(); ok {
			ls.replayBufferedHeadersAsync(nextConnId)
		}
		return nil
	}
	// A pre-queued "next" request (see nextBlockfetchRequest) can only be
	// promoted once the batch that just completed actually advanced the
	// chain: appliedBlockCount == 0 here means the active batch's own
	// headers are still queued ahead of whatever "next" claims, and
	// promoting it would strand the chain on a gap it can never fill, since
	// chain insertion requires blocks in queued order.
	if appliedBlockCount > 0 && ls.tryPromoteQueuedBlockfetchLocked() {
		return nil
	}
	// Clean up from blockfetch batch
	ls.blockfetchRequestRangeCleanup()
	nextConnId, ok := ls.nextBlockfetchConnId()
	if !ok {
		ls.config.Logger.Debug(
			"headers pending but no next blockfetch connection is available",
			"component", "ledger",
			"remaining_headers", remainingHeaders,
			"active_blockfetch_connection_id",
			ls.activeBlockfetchConnId.String(),
		)
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
		return nil
	}
	// The dispatch blocks on drains this subscriber feeds (see
	// startQueuedBlockfetchFromEventLocked). Continue on a worker so this
	// subscriber remains available for the next batch's block and BatchDone
	// events.
	ls.startQueuedBlockfetchFromEventLocked(
		ls.selectInitialBlockfetchConn(nextConnId),
		nextConnId,
		"blockfetch continuation failed",
	)
	return nil
}

// logSyncProgress logs periodic sync progress at INFO level.
// It reports the current slot, admitted upstream header frontier, percentage
// complete, and sync rate in slots per second. syncUpstreamTipSlot is read
// atomically since it is written by the chainsync handler goroutine.
func (ls *LedgerState) logSyncProgress(currentSlot uint64) {
	now := time.Now()
	if now.Sub(ls.syncProgressLastLog) < syncProgressLogInterval {
		return
	}
	upstreamTip := ls.UpstreamTipSlot()
	if upstreamTip == 0 {
		// No upstream tip known yet, skip
		return
	}
	elapsed := now.Sub(ls.syncProgressLastLog).Seconds()
	var slotsPerSec float64
	if elapsed > 0 && ls.syncProgressLastSlot > 0 &&
		currentSlot >= ls.syncProgressLastSlot {
		slotsDelta := currentSlot - ls.syncProgressLastSlot
		slotsPerSec = float64(slotsDelta) / elapsed
	}
	var pct float64
	if upstreamTip > 0 {
		pct = float64(currentSlot) / float64(upstreamTip) * 100
		if pct > 100 {
			pct = 100
		}
	}
	// Suppress progress logging when we're near the tip
	if pct >= 99.9 {
		ls.syncProgressLastLog = now
		ls.syncProgressLastSlot = currentSlot
		return
	}
	ls.config.Logger.Info(
		fmt.Sprintf(
			"sync progress: slot %d/%d (%.1f%%), %.0f slots/sec",
			currentSlot,
			upstreamTip,
			pct,
			slotsPerSec,
		),
		"component", "ledger",
	)
	ls.syncProgressLastLog = now
	ls.syncProgressLastSlot = currentSlot
}

// SyncProgress returns the current sync progress as a value between
// 0.0 (unknown/just started) and 1.0 (fully synced), allowing the peer
// governor to exit bootstrap mode once sync reaches its threshold.
func (ls *LedgerState) SyncProgress() float64 {
	upstreamTip := ls.UpstreamTipSlot()
	if upstreamTip == 0 {
		return 0
	}
	ls.RLock()
	currentSlot := ls.currentTip.Point.Slot
	ls.RUnlock()
	progress := float64(currentSlot) / float64(upstreamTip)
	if progress > 1.0 {
		progress = 1.0
	}
	return progress
}

// rollbackRefusedAsTooDeep reports a rollback the chain refuses to cross: past
// the security parameter K, or below the immutable tip. A peer can name either
// target, so both resync the connection. A target below the immutable tip can
// lie within K of the rollback anchor, where the chain reports only the
// immutable-floor error.
func rollbackRefusedAsTooDeep(err error) bool {
	return errors.Is(err, chain.ErrRollbackExceedsSecurityParam) ||
		errors.Is(err, database.ErrRollbackBelowImmutableTip)
}
