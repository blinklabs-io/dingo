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
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// forkCandidate is a preferred peer suffix whose bodies are fetched while the
// selected primary chain remains untouched. chainsyncBlockfetchMutex guards
// the candidate until its completed fetch is handed to the worker.
type forkCandidate struct {
	connection ouroboros.ConnectionId
	ancestor   ocommon.Point
	localTip   ochainsync.Tip
	generation uint64
	path       []ChainsyncEvent
	// tail holds headers the peer sent after path while its bodies were in
	// flight; they are queued once the validated path is installed.
	tail      []ChainsyncEvent
	blocks    []BlockfetchEvent
	request   chan struct{}
	requestID uint64
	timer     *time.Timer
	err       error
	discarded atomic.Bool
}

type forkCandidateValidationContextKey struct{}

func forkCandidateValidationFrom(ctx context.Context) bool {
	validation, _ := ctx.Value(forkCandidateValidationContextKey{}).(bool)
	return validation
}

type forkCandidateAnnouncementsContextKey struct{}

// forkCandidateAnnouncement is the endorser block a block of the candidate
// announced; announced is false when it announced none.
type forkCandidateAnnouncement struct {
	eb        leiosEbRef
	announced bool
}

// withForkCandidateAnnouncements returns ctx carrying what each candidate block
// announced, by block hash. The candidate's blocks are not stored while it is
// validated, so a certifying block whose parent is on the fork cannot resolve
// the announcement from the block store.
func withForkCandidateAnnouncements(
	ctx context.Context,
	blocks []gledger.Block,
) context.Context {
	announcements := make(map[string]forkCandidateAnnouncement, len(blocks))
	for _, block := range blocks {
		info := leiosBlockInfoFrom(block)
		announcements[info.hash] = forkCandidateAnnouncement{
			eb:        leiosEbRef{slot: info.slot, hash: info.ebHash},
			announced: info.announces,
		}
	}
	return context.WithValue(
		ctx, forkCandidateAnnouncementsContextKey{}, announcements,
	)
}

// forkCandidateAnnouncementFrom returns what the candidate block with hash
// announced, and false when ctx carries no such block.
func forkCandidateAnnouncementFrom(
	ctx context.Context,
	hash []byte,
) (forkCandidateAnnouncement, bool) {
	announcements, _ := ctx.Value(
		forkCandidateAnnouncementsContextKey{},
	).(map[string]forkCandidateAnnouncement)
	announcement, ok := announcements[string(hash)]
	return announcement, ok
}

// pathExtends reports whether path starts with every point of prefix.
func pathExtends(path, prefix []ChainsyncEvent) bool {
	if len(path) < len(prefix) {
		return false
	}
	for i := range prefix {
		if !pointMatches(path[i].Point, prefix[i].Point) {
			return false
		}
	}
	return true
}

func (c *forkCandidate) matchesEvent(e BlockfetchEvent) bool {
	if c == nil || !sameConnectionId(c.connection, e.ConnectionId) {
		return false
	}
	return c.requestID == 0 || e.RequestId == 0 || c.requestID == e.RequestId
}

func (c *forkCandidate) acceptBlock(e BlockfetchEvent) {
	if c.err != nil {
		return
	}
	index := len(c.blocks)
	if index >= len(c.path) || !pointMatches(c.path[index].Point, e.Point) {
		c.err = fmt.Errorf(
			"fork candidate returned unexpected block at slot %d",
			e.Point.Slot,
		)
		return
	}
	if e.Block == nil || !pointMatches(e.Point, ocommon.NewPoint(
		e.Block.SlotNumber(), e.Block.Hash().Bytes(),
	)) {
		c.err = fmt.Errorf(
			"fork candidate block does not match requested point at slot %d",
			e.Point.Slot,
		)
		return
	}
	c.blocks = append(c.blocks, e)
}

// startForkCandidateValidation fetches a preferred suffix before permitting
// its rollback point to affect the primary chain. The caller owns
// chainsyncMutex; this method temporarily owns chainsyncBlockfetchMutex around
// the request bookkeeping but never across RequestRange.
func (ls *LedgerState) startForkCandidateValidation(
	connection ouroboros.ConnectionId,
	ancestor ocommon.Point,
	localTip ochainsync.Tip,
	path []ChainsyncEvent,
) error {
	if len(path) == 0 || ls.config.BlockfetchRequestRangeFunc == nil {
		return errors.New("fork candidate blockfetch is unavailable")
	}
	candidate := &forkCandidate{
		connection: connection,
		ancestor: ocommon.Point{
			Slot: ancestor.Slot,
			Hash: bytes.Clone(ancestor.Hash),
		},
		localTip:   cloneTip(localTip),
		generation: ls.loadConsensusSnapshot().generation,
		path:       append([]ChainsyncEvent(nil), path...),
		blocks:     make([]BlockfetchEvent, 0, len(path)),
	}

	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	if current := ls.forkCandidate; current != nil {
		if pointMatches(current.path[len(current.path)-1].Point,
			path[len(path)-1].Point) {
			return nil
		}
		// A peer that keeps sending headers while its bodies are fetched
		// would otherwise discard every in-flight candidate before it
		// completes. A path that extends the in-flight one leaves it running;
		// the extra headers queue behind it once it is installed.
		if sameConnectionId(current.connection, connection) &&
			pathExtends(path, current.path) {
			current.tail = append(
				[]ChainsyncEvent(nil), path[len(current.path):]...,
			)
			return nil
		}
		ls.discardForkCandidateLocked()
	}
	// Requests on the candidate connection cannot overlap because callbacks
	// may arrive before RequestRange returns its ID. A batch on another peer
	// keeps running; request IDs and connection identity keep its events apart.
	usesCandidateConnection := sameConnectionId(
		ls.activeBlockfetchConnId, connection,
	) || sameConnectionId(ls.shadowBlockfetchConnId, connection)
	if next := ls.nextBlockfetchRequest; next != nil {
		usesCandidateConnection = usesCandidateConnection ||
			sameConnectionId(next.connId, connection)
	}
	if usesCandidateConnection {
		ls.blockfetchRequestRangeCleanup()
		ls.activeBlockfetchConnId = ouroboros.ConnectionId{}
	}
	ls.forkCandidate = candidate
	ls.recordForkCandidateBodySizes(path)
	if err := ls.waitForBlockfetchRequestLockedWithSignal(connection, nil); err != nil {
		ls.forkCandidate = nil
		return err
	}
	candidate.request = ls.beginBlockfetchRequestLocked(connection)
	ls.chainsyncBlockfetchMutex.Unlock()
	requestID, err := ls.blockfetchRequestRangeStart(
		connection,
		path[0].Point,
		path[len(path)-1].Point,
	)
	ls.chainsyncBlockfetchMutex.Lock()
	if err != nil {
		ls.endBlockfetchRequestLocked(connection, candidate.request)
		if ls.forkCandidate == candidate {
			ls.forkCandidate = nil
		}
		return err
	}
	candidate.requestID = requestID
	ls.bindBlockfetchRequestIdLocked(connection, candidate.request, requestID)
	if ls.forkCandidate != candidate {
		return nil
	}
	candidate.timer = time.AfterFunc(blockfetchBusyTimeout, func() {
		ls.chainsyncBlockfetchMutex.Lock()
		defer ls.chainsyncBlockfetchMutex.Unlock()
		if ls.forkCandidate != candidate {
			return
		}
		ls.config.Logger.Warn(
			"fork candidate blockfetch timed out without changing the selected chain",
			"component",
			"ledger",
			"connection_id",
			connection.String(),
			"candidate_tip_slot",
			path[len(path)-1].Point.Slot,
		)
		ls.discardForkCandidateLocked()
	})
	return nil
}

func (ls *LedgerState) discardForkCandidateLocked() {
	candidate := ls.forkCandidate
	if candidate == nil {
		return
	}
	if candidate.timer != nil {
		candidate.timer.Stop()
	}
	ls.releaseBlockfetchRequestLocked(
		candidate.connection,
		candidate.request,
		false,
	)
	ls.forkCandidate = nil
}

// discardForkCandidateWorkersLocked invalidates completed fetches that are
// still being validated. A nil connection discards every worker. The caller
// holds chainsyncMutex and chainsyncBlockfetchMutex.
func (ls *LedgerState) discardForkCandidateWorkersLocked(
	connection *ouroboros.ConnectionId,
) {
	for candidate := range ls.forkCandidateWorkers {
		if connection == nil || sameConnectionId(candidate.connection, *connection) {
			candidate.discarded.Store(true)
			delete(ls.forkCandidateWorkers, candidate)
		}
	}
}

// handleForkCandidateBlockfetchEventLocked consumes events for the isolated
// candidate request. A completed suffix is handed to a worker because full
// ledger validation owns a database writer and must not block the blockfetch
// subscriber.
func (ls *LedgerState) handleForkCandidateBlockfetchEventLocked(
	e BlockfetchEvent,
) bool {
	candidate := ls.forkCandidate
	if candidate == nil || !candidate.matchesEvent(e) {
		return false
	}
	if released := ls.blockfetchReleasedRequestIds[connIdKey(e.ConnectionId)]; e.RequestId != 0 &&
		released != nil {
		if _, stale := released[e.RequestId]; stale {
			return false
		}
	}
	if !e.BatchDone {
		candidate.acceptBlock(e)
		return true
	}
	ls.completeBlockfetchRequestForEventLocked(e.ConnectionId, e.RequestId)
	if candidate.timer != nil {
		candidate.timer.Stop()
	}
	ls.forkCandidate = nil
	if e.RangeErr != nil && candidate.err == nil {
		candidate.err = fmt.Errorf("fetch fork candidate: %w", e.RangeErr)
	}
	if len(candidate.blocks) != len(candidate.path) && candidate.err == nil {
		candidate.err = fmt.Errorf(
			"fork candidate returned %d of %d requested blocks",
			len(candidate.blocks), len(candidate.path),
		)
	}
	if candidate.err != nil {
		ls.config.Logger.Warn(
			"discarding incomplete fork candidate without changing the selected chain",
			"component",
			"ledger",
			"connection_id",
			candidate.connection.String(),
			"error",
			candidate.err,
		)
		return true
	}
	ls.startForkCandidateWorkerLocked(candidate)
	return true
}

// startForkCandidateWorkerLocked hands the completed fetch to validation.
// The caller holds chainsyncBlockfetchMutex.
func (ls *LedgerState) startForkCandidateWorkerLocked(
	candidate *forkCandidate,
) {
	if ls.closed.Load() {
		return
	}
	ls.blockfetchContinuationMu.Lock()
	if ls.closed.Load() {
		ls.blockfetchContinuationMu.Unlock()
		return
	}
	ls.blockfetchContinuationWG.Add(1)
	ls.blockfetchContinuationMu.Unlock()
	if ls.forkCandidateWorkers == nil {
		ls.forkCandidateWorkers = make(map[*forkCandidate]struct{})
	}
	ls.forkCandidateWorkers[candidate] = struct{}{}
	go func() {
		defer ls.blockfetchContinuationWG.Done()
		ls.finishForkCandidate(candidate)
		ls.chainsyncBlockfetchMutex.Lock()
		delete(ls.forkCandidateWorkers, candidate)
		ls.chainsyncBlockfetchMutex.Unlock()
	}()
}

func (ls *LedgerState) forkCandidateUnavailable(candidate *forkCandidate) bool {
	return candidate.discarded.Load() ||
		ls.connectionIngestHeld(candidate.connection) ||
		!ls.isConnectionLive(candidate.connection)
}

// forkCandidateContextCurrent reports whether header verification still has
// the inputs it had when the candidate's fetch began. Applying a block while
// the bodies are in flight publishes a new generation without changing them,
// and that is the normal case in a slot battle: the losing block is applied
// while the preferred one is fetched.
func (ls *LedgerState) forkCandidateContextCurrent(
	candidate *forkCandidate,
) bool {
	consensus := ls.loadConsensusSnapshot()
	return consensus != nil && headerVerdictInContext(
		candidate.generation,
		consensus.contextGeneration,
		consensus.generation,
	)
}

// forkCandidateHolds reports whether point is on a fork candidate that is
// being fetched or validated. The caller holds chainsyncMutex.
func (ls *LedgerState) forkCandidateHolds(point ocommon.Point) bool {
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	holds := func(candidate *forkCandidate) bool {
		onPoint := func(e ChainsyncEvent) bool {
			return pointMatches(e.Point, point)
		}
		return candidate != nil &&
			(slices.ContainsFunc(candidate.path, onPoint) ||
				slices.ContainsFunc(candidate.tail, onPoint))
	}
	if holds(ls.forkCandidate) {
		return true
	}
	for candidate := range ls.forkCandidateWorkers {
		if holds(candidate) {
			return true
		}
	}
	return false
}

func (ls *LedgerState) finishForkCandidate(candidate *forkCandidate) {
	observation := ls.beginForkObservation(candidate)
	outcome := "stale"
	var observationErr error
	if observation != nil {
		defer func() {
			observation.SetAttributes(attribute.String("fork.outcome", outcome))
			tracing.End(observation, observationErr)
		}()
	}
	if candidate.discarded.Load() ||
		!ls.forkCandidateContextCurrent(candidate) {
		return
	}
	blocks := make([]gledger.Block, len(candidate.blocks))
	for i := range candidate.blocks {
		blocks[i] = candidate.blocks[i].Block
	}
	if err := ls.validateForkCandidate(
		ls.lifecycleContext(), candidate.ancestor, candidate.localTip, blocks,
		candidate.path,
	); err != nil {
		if errors.Is(err, errForkAncestorNotApplied) {
			// No verdict on the candidate. The peer's next header proposes
			// the fork again.
			outcome = "deferred"
			ls.config.Logger.Info(
				"deferring fork candidate until the ledger applies its ancestor",
				"component",
				"ledger",
				"connection_id",
				candidate.connection.String(),
				"candidate_tip_slot",
				candidate.path[len(candidate.path)-1].Point.Slot,
				"reason",
				err,
			)
			return
		}
		outcome, observationErr = "validation_error", err
		ls.config.Logger.Warn(
			"rejecting fork candidate before rollback",
			"component",
			"ledger",
			"connection_id",
			candidate.connection.String(),
			"candidate_tip_slot",
			candidate.path[len(candidate.path)-1].Point.Slot,
			"error",
			err,
		)
		return
	}
	if observation != nil {
		at := time.Now()
		observation.AddEvent("fork.validated", trace.WithTimestamp(at))
		for _, block := range blocks {
			tracing.ObserveHeader(
				ls.lifecycleContext(),
				"block.fork_validated",
				block,
				at,
				attribute.String(
					"fork.id",
					observation.SpanContext().SpanID().String(),
				),
			)
		}
	}
	if !ls.forkCandidateContextCurrent(candidate) {
		return
	}

	var pending pendingPublishes
	pending.drainChain(ls.chain)
	defer pending.flush()
	ls.chainsyncMutex.Lock()
	defer ls.chainsyncMutex.Unlock()
	if ls.forkCandidateUnavailable(candidate) ||
		!pointMatches(ls.chain.Tip().Point, candidate.localTip.Point) {
		return
	}
	// Readers are held from before the rewind commits until the ledger
	// applies the fork's last block, so none sees the ancestor between the
	// two commits. Every way out that leaves the fork unapplied ends the hold.
	// The chain switch spans the chain's rewind and the fork joining it.
	var (
		hold *forkSwitchHold
		sw   *chainSwitch
	)
	if err := ls.rollbackChainAndStateForSwitch(
		ls.lifecycleContext(),
		candidate.ancestor,
		&pending,
		func() error {
			if ls.forkCandidateUnavailable(candidate) ||
				!pointMatches(ls.chain.Tip().Point, candidate.localTip.Point) ||
				!ls.forkCandidateContextCurrent(candidate) {
				return errors.New("validated fork candidate is stale")
			}
			sw = ls.beginChainSwitch()
			return nil
		},
		func() {
			hold = ls.beginForkSwitchHold(
				candidate.ancestor.Slot,
				candidate.path[len(candidate.path)-1].Point.Slot,
			)
		},
	); err != nil {
		ls.endForkSwitchHold(hold)
		ls.endChainSwitch(sw)
		outcome, observationErr = "rollback_failed", err
		ls.config.Logger.Warn(
			"validated fork candidate became unavailable before switch",
			"component", "ledger",
			"error", err,
		)
		return
	}
	ls.forkSwitchRewound(hold)
	tail, err := ls.installForkCandidate(candidate, &pending)
	ls.endChainSwitch(sw)
	if err != nil {
		ls.endForkSwitchHold(hold)
		outcome, observationErr = "install_failed", err
		// The chain now sits at the ancestor with the suffix dropped, and the
		// peer will not resend it on its own: drop what was queued and
		// re-intersect so the pipeline resumes from the ancestor.
		ls.config.Logger.Error(
			"failed to install validated fork candidate",
			"component", "ledger",
			"error", err,
		)
		ls.chainsyncBlockfetchMutex.Lock()
		ls.clearQueuedHeaders()
		ls.chainsyncBlockfetchMutex.Unlock()
		ls.requestChainsyncResync(
			candidate.connection,
			event.ChainsyncResyncReasonPersistentFork,
			&pending,
		)
		return
	}
	outcome = "installed"
	if observation != nil {
		ls.traceForkInstalled(candidate, blocks, observation)
	}
	ls.clearHeaderMismatches()
	ls.clearRollbackHistory()
	ls.clearUnrecoverableRollbacks()
	ls.setChainsyncState(RollbackChainsyncState)
	if len(tail) == 0 {
		return
	}
	tipPoint := tail[len(tail)-1].Point
	for _, header := range tail {
		header = ls.restampForkHeaderAfterRollback(header)
		if err := ls.addForkPathHeader(
			header, tipPoint, header.HeaderCryptoVerificationGeneration,
		); err != nil {
			ls.config.Logger.Warn(
				"failed to queue header received during fork candidate fetch",
				"component", "ledger",
				"slot", header.Point.Slot,
				"error", err,
			)
			break
		}
	}
	ls.ensureBlockfetchDrainingQueuedHeaders(
		candidate.connection,
		event.ChainsyncResyncReasonForkExtensionRestartFailed,
		&pending,
	)
}

// installForkCandidate queues the validated headers and blocks onto the chain
// after the rollback to the candidate's ancestor. It returns the headers the
// peer sent past the candidate while its bodies were fetched. The caller owns
// chainsyncMutex and holds neither chainsyncBlockfetchMutex nor anything
// else this function takes.
func (ls *LedgerState) installForkCandidate(
	candidate *forkCandidate,
	pending *pendingPublishes,
) ([]ChainsyncEvent, error) {
	var tipPoint ocommon.Point
	if len(candidate.path) > 0 {
		tipPoint = candidate.path[len(candidate.path)-1].Point
	}
	for i, forkEvent := range candidate.path {
		forkEvent = ls.restampForkHeaderAfterRollback(forkEvent)
		if err := ls.addForkPathHeader(
			forkEvent,
			tipPoint,
			forkEvent.HeaderCryptoVerificationGeneration,
		); err != nil {
			return nil, fmt.Errorf(
				"queue validated fork header at slot %d: %w",
				forkEvent.Point.Slot, err,
			)
		}
		candidate.blocks[i].ConnectionId = candidate.connection
	}
	ls.chainsyncBlockfetchMutex.Lock()
	defer ls.chainsyncBlockfetchMutex.Unlock()
	// Blocks still pending from the batch the rollback superseded were
	// fetched for the abandoned segment. Resetting the batch generations
	// below would make them current, so they are discarded first, and the
	// generations are restored afterwards so blocks that batch delivers
	// later stay stale.
	if stale := ls.pendingBlockfetchEvents; len(stale) > 0 {
		ls.pendingBlockfetchEvents = nil
		if err := ls.discardStaleBlockfetchBatch(stale); err != nil {
			return nil, err
		}
	}
	supersededChain := ls.blockfetchBatchChainGeneration
	supersededWithdrawals := ls.blockfetchBatchChainWithdrawals
	defer func() {
		ls.blockfetchBatchChainGeneration = supersededChain
		ls.blockfetchBatchChainWithdrawals = supersededWithdrawals
	}()
	ls.blockfetchBatchChainGeneration = ls.chainRollbackGeneration.Load()
	ls.blockfetchBatchChainWithdrawals = ls.chain.BlockWithdrawalGeneration()
	ls.pendingBlockfetchEvents = slices.Grow(ls.pendingBlockfetchEvents, len(candidate.blocks))
	for _, block := range candidate.blocks {
		ls.pendingBlockfetchEvents = append(ls.pendingBlockfetchEvents, pendingBlockfetchEvent{
			BlockfetchEvent: block,
		})
	}
	if err := ls.flushPendingBlockfetchBlocksDeferred(pending); err != nil {
		return nil, fmt.Errorf("flush validated fork blocks: %w", err)
	}
	return candidate.tail, nil
}

var errForkCandidateValidationComplete = errors.New(
	"fork candidate validation complete",
)

// errForkAncestorNotApplied reports a fork candidate whose ancestor is on the
// selected chain but ahead of the ledger, so there is no ledger state yet to
// validate the candidate against.
var errForkAncestorNotApplied = errors.New(
	"the ledger has not applied the fork ancestor",
)

// validateForkCandidate validates a suffix against a rollback-only database
// view rooted at ancestor. Returning the sentinel from the transaction keeps
// both the honest suffix and the candidate effects out of durable state.
// path holds the chainsync events of blocks, index for index.
func (ls *LedgerState) validateForkCandidate(
	ctx context.Context,
	ancestor ocommon.Point,
	localTip ochainsync.Tip,
	blocks []gledger.Block,
	path []ChainsyncEvent,
) error {
	if len(blocks) == 0 {
		return errors.New("fork candidate has no blocks")
	}
	if !pointMatches(ls.chain.Tip().Point, localTip.Point) {
		return errors.New("selected chain changed during fork candidate fetch")
	}
	// Installing an origin-rooted candidate first rewinds the selected chain
	// to origin, so a first header the chain would refuse there must be
	// refused here. validateBlockOrder has no parent to check it against.
	if ancestor.Slot == 0 && len(ancestor.Hash) == 0 {
		if err := ls.chain.CheckOriginHeader(blocks[0].Header()); err != nil {
			return fmt.Errorf("fork candidate cannot start at origin: %w", err)
		}
	}
	ctx = context.WithValue(ctx, forkCandidateValidationContextKey{}, true)
	// The floor is read before the transaction opens: a writer holding the
	// ledger lock may wait for a database connection this transaction holds.
	ls.RLock()
	mithrilFloor := ls.mithrilLedgerSlot
	appliedSlot := ls.currentTip.Point.Slot
	ls.RUnlock()
	// Blocks join the selected chain before the ledger applies them, so the
	// ancestor can be ahead of the ledger while it catches up or is stopped.
	// The blocks still to apply are then common to both forks.
	if ancestor.Slot > appliedSlot {
		return fmt.Errorf(
			"%w: ancestor slot %d, applied ledger slot %d",
			errForkAncestorNotApplied, ancestor.Slot, appliedSlot,
		)
	}
	// Validation applies the closures the candidate certifies. Fetch the ones
	// this node lacks before the transaction opens, as block application does.
	ctx = withForkCandidateAnnouncements(ctx, blocks)
	if err := ls.ensureReferencedEndorserBlocks(ctx, blocks); err != nil {
		return fmt.Errorf("prepare fork candidate endorser blocks: %w", err)
	}
	txn := ls.ledgerDB().Begin(ctx, true)
	defer txn.Release()
	err := ls.ledgerDB().Run(txn, func(txn ledgerdb.Txn) error {
		_, runningNonce, err := ls.ledgerDB().TruncateAfterSlot(
			ctx,
			ancestor,
			mithrilFloor,
			dbadapter.Unwrap(txn),
		)
		if err != nil {
			return fmt.Errorf("prepare fork validation state: %w", err)
		}
		if err := ls.stageUtxoSetRollbackForValidation(txn, ancestor); err != nil { //nolint:contextcheck // rollback-only transaction never runs its after-commit callback
			return fmt.Errorf("prepare fork validation UTxO set: %w", err)
		}
		epochs, err := ls.ledgerDB().GetEpochs(txn)
		if err != nil {
			return fmt.Errorf("load fork validation epochs: %w", err)
		}
		if len(epochs) == 0 {
			return errors.New("fork validation ancestor has no epoch state")
		}
		currentEpoch := epochs[len(epochs)-1]
		currentEraPtr, ok := ls.eraById(currentEpoch.EraId)
		if !ok || currentEraPtr == nil {
			return fmt.Errorf(
				"unknown fork validation era %d",
				currentEpoch.EraId,
			)
		}
		currentEra := *currentEraPtr
		pparams, prevPParams, err := ls.computePParamsIn(
			ctx,
			currentEpoch, currentEra, epochs, txn,
		)
		if err != nil {
			return err
		}
		syntheticValue, err := ls.ledgerDB().GetSyncState(
			database.SyntheticV2CostModelSyncKey, txn,
		)
		if err != nil {
			return err
		}
		synthetic := resolveSyntheticV2CostModel(syntheticValue, pparams)
		// The zero block describes an origin ancestor, which is not stored.
		var parentBlock models.Block
		if ancestor.Slot > 0 || len(ancestor.Hash) > 0 {
			parentBlock, err = database.BlockByPointTxn(
				dbadapter.Unwrap(txn), ancestor,
			)
			if err != nil {
				return fmt.Errorf("load fork validation ancestor: %w", err)
			}
		}
		parent := envelopeParentFromTip(
			parentBlock.Slot,
			parentBlock.Number,
			parentBlock.Hash,
			parentBlock.Type,
			true,
		)
		parent, err = parent.withStoredByronPosition(parentBlock)
		if err != nil {
			return fmt.Errorf("position fork validation ancestor: %w", err)
		}
		expectedPrevHash := bytes.Clone(ancestor.Hash)
		runningTip := ochainsync.Tip{
			Point:       ancestor,
			BlockNumber: parentBlock.Number,
		}
		live := ls.loadConsensusSnapshot()
		if live == nil {
			return errors.New("fork validation consensus snapshot unavailable")
		}
		epochCache := slices.Clone(epochs)
		// Every rule that reads the consensus view while this transaction
		// validates reads the candidate's, never the selected chain's.
		stageConsensus := func() { //nolint:contextcheck // rollback-only transaction never runs its after-commit callback
			candidate := *live
			candidate.currentEpoch = currentEpoch
			candidate.currentEra = currentEra
			candidate.currentPParams = pparams
			candidate.prevEraPParams = prevPParams
			candidate.syntheticV2CostModelInEffect = synthetic
			candidate.epochCache = slices.Clone(epochCache)
			ls.setValidationConsensus(txn, &candidate)
		}
		stageConsensus()
		// Block application rejects a Byron block whose issuer or update
		// rules fail against the PBFT state, which the rollback would leave
		// the node holding: check the suffix against the state at the
		// intersection first.
		// The state is also needed when the suffix leaves Byron directly
		// after the intersection, for the Byron-to-Shelley gate. An
		// intersection past Byron holds no Byron state to read: a Byron
		// block extending it fails the era order check in block validation.
		trackByronPBFT := currentEra.Id == byron.EraIdByron
		var byronPBFT byronPBFTState
		if trackByronPBFT {
			byronPBFT, err = ls.byronPBFTStateAtTip(ctx, runningTip)
			if err != nil {
				return fmt.Errorf(
					"load fork validation Byron PBFT state: %w",
					err,
				)
			}
		}
		for i, block := range blocks {
			if block.SlotNumber() >= currentEpoch.StartSlot+
				uint64(currentEpoch.LengthInSlots) {
				var transitionErr error
				currentEpoch, currentEra, pparams, prevPParams, synthetic,
					transitionErr = ls.tickForkCandidateEpoch(
					ctx, txn, runningTip, block, currentEpoch, currentEra,
					pparams, prevPParams, synthetic, byronPBFT,
				)
				if transitionErr != nil {
					return transitionErr
				}
				epochCache = append(epochCache, currentEpoch)
				stageConsensus()
			}
			// Installing the candidate keeps every admission verdict its
			// headers carry, and a verdict may have been formed against state
			// the selected chain added after the fork diverged. Check each such
			// header again against the ledger view of the intersection.
			if i < len(path) &&
				path[i].HeaderCryptoVerificationGeneration != 0 &&
				block.Era().Id != byron.EraIdByron {
				if err := ls.verifySelectedBlockHeaderStateWithCache(
					ctx,
					block,
					currentEpoch.EpochId,
					epochCache,
					currentEpoch.Nonce,
					ancestor,
				); err != nil {
					return fmt.Errorf(
						"verify candidate header at slot %d "+
							"against its intersection: %w",
						block.SlotNumber(),
						err,
					)
				}
			}
			point := ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
			if trackByronPBFT && block.Era().Id == byron.EraIdByron {
				byronPBFT, err = ls.advanceByronPBFTState(
					ctx, byronPBFT, block, true,
				)
				if err != nil {
					return classifyByronPBFTApplyError(point, err, true)
				}
			}
			var offsets *database.BlockIngestionResult
			if len(block.Transactions()) > 0 {
				indexer := database.NewBlockIndexer(point.Slot, point.Hash)
				offsets, err = indexer.ComputeOffsets(block.Cbor(), block)
				if err != nil {
					return fmt.Errorf(
						"index candidate block at slot %d: %w",
						point.Slot,
						err,
					)
				}
			}
			// A Byron block validates against the parameters its update
			// state adopted for its epoch, as block application does.
			blockPParams := pparams
			if trackByronPBFT {
				blockPParams = byronBlockPParams(block, byronPBFT, pparams)
			}
			delta, err := ls.ledgerProcessBlock(
				ctx, txn, point, block, true, true, false,
				expectedPrevHash, parent, offsets, currentEra, blockPParams,
				prevPParams, currentEpoch.EpochId, currentEpoch.StartSlot,
				synthetic,
			)
			if err != nil {
				return fmt.Errorf(
					"validate candidate block at slot %d: %w",
					point.Slot,
					err,
				)
			}
			if delta != nil {
				if err := delta.apply(ctx, ls, txn); err != nil {
					delta.Release()
					return fmt.Errorf(
						"stage candidate block at slot %d: %w",
						point.Slot,
						err,
					)
				}
				delta.Release()
			}
			if err := ls.utxoSetValidationError(txn); err != nil {
				return fmt.Errorf(
					"stage candidate block at slot %d: %w",
					point.Slot,
					err,
				)
			}
			runningTip = ochainsync.Tip{
				Point:       point,
				BlockNumber: block.BlockNumber(),
			}
			if err := ls.ledgerDB().SetTip(runningTip, txn); err != nil {
				return err
			}
			expectedPrevHash = bytes.Clone(point.Hash)
			parent = envelopeParentFromBlock(block)
			if currentEra.CalculateEtaVFunc != nil {
				runningNonce, err = currentEra.CalculateEtaVFunc(
					ls.config.CardanoNodeConfig, runningNonce, block,
				)
				if err != nil {
					return fmt.Errorf(
						"calculate candidate nonce at slot %d: %w",
						point.Slot,
						err,
					)
				}
			}
		}
		return errForkCandidateValidationComplete
	})
	if errors.Is(err, errForkCandidateValidationComplete) {
		return nil
	}
	return err
}

func (ls *LedgerState) tickForkCandidateEpoch(
	ctx context.Context,
	txn ledgerdb.Txn,
	tip ochainsync.Tip,
	block gledger.Block,
	currentEpoch models.Epoch,
	currentEra eras.EraDesc,
	currentPParams lcommon.ProtocolParameters,
	prevPParams lcommon.ProtocolParameters,
	synthetic bool,
	byronPBFT byronPBFTState,
) (
	models.Epoch,
	eras.EraDesc,
	lcommon.ProtocolParameters,
	lcommon.ProtocolParameters,
	bool,
	error,
) {
	targetEpoch, err := epochAtSlot(currentEpoch, block.SlotNumber())
	if err != nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, err
	}
	if targetEpoch.EpochId == currentEpoch.EpochId {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, errors.New("candidate epoch tick made no progress")
	}
	enacted := currentPParams
	forecast, err := ls.forecastPendingPParamUpdateIn(
		currentEra,
		currentEpoch.EpochId+1,
		currentPParams,
		txn,
	)
	if err != nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, fmt.Errorf("forecast candidate pparams: %w", err)
	}
	if forecast != nil {
		enacted = forecast
	}
	bodyEraID := uint(block.Era().Id)
	headerMajor, headerMajorKnown := HeaderProtocolMajor(block.Header())
	targetEraID, allowTwo := ls.boundaryEraForBlock(
		currentEra.Id,
		bodyEraID,
		headerMajor,
		headerMajorKnown,
		targetEpoch.EpochId,
	)
	// Block application refuses a boundary that leaves Byron before its
	// update state has a stable candidate for the next era, so the candidate
	// must too, against the state advanced along the candidate.
	if currentEra.Id == byron.EraIdByron {
		if entry, ok := ls.byronVersionTriggerEntry(); ok {
			if _, _, err := ls.checkByronShelleyTransition(
				byronPBFT, entry, targetEpoch.EpochId, targetEraID,
			); err != nil {
				return currentEpoch, currentEra, currentPParams,
					prevPParams, synthetic, fmt.Errorf(
						"candidate byron transition: %w", err,
					)
			}
		}
	}
	targetEraID, err = ls.authorizeBoundaryEra(
		ctx,
		boundaryEraInputs{
			sourceEra:  currentEra,
			epoch:      currentEpoch,
			tip:        tip,
			pparams:    enacted,
			newEpochID: targetEpoch.EpochId,
			txn:        txn,
		},
		bodyEraID,
		targetEraID,
	)
	if err != nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, err
	}
	transitionPath, ok := ls.eraTransitionPath(
		currentEra.Id,
		targetEraID,
		allowTwo,
	)
	if !ok {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, fmt.Errorf(
				"invalid candidate era transition from %d to %d",
				currentEra.Id, targetEraID,
			)
	}
	workingPParams, workingEraID, transitionResults,
		transitionMajors, realV2Written, err := ls.prepareEraTransitionsForEpochWithOptions(
		ctx,
		txn,
		targetEpoch,
		currentEra,
		currentPParams,
		transitionPath,
		true,
		true,
	)
	if err != nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, err
	}
	workingEra, ok := ls.eraById(workingEraID)
	if !ok || workingEra == nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, fmt.Errorf("unknown candidate era %d", workingEraID)
	}
	result, err := ls.processEpochRolloverForTargetWithOptions(
		ctx,
		txn,
		currentEpoch,
		targetEpoch,
		targetEpoch,
		currentEpoch.EpochId,
		*workingEra,
		workingPParams,
		len(transitionPath) > 0,
		realV2Written,
		transitionMajors,
		true,
		nil,
	)
	if err != nil {
		return currentEpoch, currentEra, currentPParams, prevPParams,
			synthetic, err
	}
	if len(transitionResults) > 0 {
		prevPParams = currentPParams
	}
	for _, transition := range transitionResults {
		if transition.InjectedSyntheticV2CostModel {
			synthetic = true
		}
	}
	if result.RealV2CostModelObserved {
		synthetic = false
	}
	return result.NewCurrentEpoch, result.NewCurrentEra,
		result.NewCurrentPParams, prevPParams, synthetic, nil
}

// restampForkHeaderAfterRollback gives a fork header the authorization
// generation the rollback published. A fork header's verdict was formed
// against its fork-relative nonce and operational-certificate counters and
// against the ledger view of its intersection with the selected chain, and
// candidate validation repeats the ledger-view check for every fetched header
// that carries one. The rollback restores that intersection, so the stale
// verdict is replaced rather than recomputed. A header that carries no verdict
// stays unstamped and is verified when its block is applied.
func (ls *LedgerState) restampForkHeaderAfterRollback(
	forkEvent ChainsyncEvent,
) ChainsyncEvent {
	if forkEvent.HeaderCryptoVerificationGeneration == 0 {
		return forkEvent
	}
	forkEvent.HeaderCryptoVerificationGeneration = ls.CurrentHeaderCryptoVerificationGeneration()
	return forkEvent
}

// recordForkCandidateBodySizes publishes the body size each header on path
// declares, for DeclaredBodySize. A previous candidate's sizes are replaced,
// not merged: a size keyed by a header hash stays correct for that hash, so a
// stale entry would never refuse a valid block, but nothing fetches it again.
func (ls *LedgerState) recordForkCandidateBodySizes(path []ChainsyncEvent) {
	sizes := make(map[string]uint64, len(path))
	for _, event := range path {
		header := event.BlockHeader
		if header == nil || header.Era().Id == byron.EraIdByron {
			continue
		}
		sizes[string(event.Point.Hash)] = header.BlockBodySize()
	}
	ls.forkCandidateBodySizes.Store(&sizes)
}

// DeclaredBodySize returns the body size declared by a header whose block
// this ledger fetches: one queued on the primary chain, or one on the fork
// candidate whose bodies are being fetched. The header hash commits to that
// size, so a block under hash with a body of any other size is invalid. It
// reports false for any other hash and a Byron header, which declares none.
func (ls *LedgerState) DeclaredBodySize(hash []byte) (uint64, bool) {
	if size, ok := ls.chain.QueuedHeaderBodySize(hash); ok {
		return size, true
	}
	if sizes := ls.forkCandidateBodySizes.Load(); sizes != nil {
		size, ok := (*sizes)[string(hash)]
		return size, ok
	}
	return 0, false
}
