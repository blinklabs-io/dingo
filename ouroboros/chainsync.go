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

package ouroboros

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	rtrace "runtime/trace"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/chainselection"
	"github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/consensus/praos"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	// chainsyncBehindTipRecycleCooldown spaces behind-local-tip recycles
	// across all connections. With no best peer every lagging honest peer
	// matches the stale-cursor shape at once; recycling them together leaves
	// only a peer whose cursor sits at the local tip, which may be a frozen
	// dead-fork peer. Peers still behind retry on their next header.
	chainsyncBehindTipRecycleCooldown = 30 * time.Second

	// chainsyncPromotedAheadRecycleCooldown spaces the re-syncs of promoted
	// observers above the local tip across all connections. A lagging node's
	// observers all stream above its applied tip, so re-syncing every one a
	// freed ingress slot promotes closes a connection per promotion and
	// hands the slot to the next observer, which is closed in turn. One
	// re-sync leaves the slot free for the reconnecting peer to take from its
	// fresh intersection; the other observers stay observers meanwhile.
	chainsyncPromotedAheadRecycleCooldown = 10 * time.Second

	// chainsyncDeferredRecoveryRepeatCooldown spaces the deferred-header
	// recoveries of one remote address. A peer whose headers stay deferred
	// after a fresh intersection delivers them again on every reconnect, and
	// while the ledger lags each applied block would recycle it again without
	// being able to change the verdict. The withheld header stays parked and
	// the next applied block after the cooldown retries it. It is the upper
	// bound; see deferredRecoveryCooldownFor.
	chainsyncDeferredRecoveryRepeatCooldown = 30 * time.Second

	chainsyncIntersectPointCount = 100

	// chainsyncMaxFindIntersectPoints bounds how many points a node-to-node
	// peer may send in a single FindIntersect request. Node-to-client
	// connections have no such cap. Honest peers send a small,
	// bounded bisection list (our own client sends at most
	// chainsyncIntersectPointCount). This generous cap protects against a
	// malicious or buggy peer forcing avoidable intersection lookups against
	// the ledger until the protocol timeout fires, while leaving ample
	// headroom so legitimate sync is never rejected.
	chainsyncMaxFindIntersectPoints = 1000

	// chainsyncFindIntersectBudgetRate bounds the sustained rate (points per
	// second) of database lookup work a single node-to-node ChainSync
	// connection may trigger via repeated FindIntersect requests. Cost is charged per point
	// actually looked up, after deduplication, so this bounds cumulative
	// work across many requests, not just the size of one request. Honest
	// clients issue FindIntersect rarely — on connect, and on resync after a
	// rollback we cannot follow — so this is far above legitimate use.
	chainsyncFindIntersectBudgetRate = 200

	// chainsyncFindIntersectBudgetBurst allows a peer to spend its entire
	// FindIntersect work budget on one immediate request up to
	// chainsyncMaxFindIntersectPoints, matching the point-count cap above so
	// a single in-bounds request is never rejected by the budget alone.
	chainsyncFindIntersectBudgetBurst = float64(chainsyncMaxFindIntersectPoints)

	// chainsyncDivergentPeerCooldown slows peers that repeatedly offer a
	// rollback we cannot safely follow. This prevents full-duplex reconnects
	// from immediately re-entering the same rollback loop.
	chainsyncDivergentPeerCooldown = 2 * time.Minute

	// chainsyncForecastNoWorkMaxRepeats is how many forecast-horizon resyncs
	// in a row may stop at the same header as the previous one before the peer
	// is denied. An honest peer's replay moves the stopping header, so this
	// only bounds a replay that cannot.
	chainsyncForecastNoWorkMaxRepeats = 3
)

type chainsyncHeaderAdmissionFunc func(
	context.Context,
	ledger.ChainsyncEvent,
) (bool, error)

type chainsyncScheduleAtFunc func(time.Time, func()) func()

type scheduledChainsyncResync struct {
	onset  time.Time
	reason string
	cancel func()
	fired  bool
}

type deferredHeaderRecoveryState struct {
	baseline ochainsync.Tip
	// point and tip are the newest withheld header and the tip the peer sent
	// with it, which is where the peer's protocol cursor sits. delivered
	// records whether RecordClientDelivery already counted that header.
	point     ocommon.Point
	tip       ochainsync.Tip
	delivered bool
	// resolvable is cleared when the peer rolls back: its protocol cursor no
	// longer sits at point, so applying point must not become its cursor.
	resolvable bool
	// refused marks a re-intersection the cooldown turned down.
	refused bool
}

// chainsyncAdmissionContext ends when the peer's chainsync client is asked to
// stop or its connection begins shutdown. It must not use the client's
// DoneChan: that closes only after the protocol loop running this callback
// returns, so a wait in the callback could never observe it.
func chainsyncAdmissionContext(
	cb ochainsync.CallbackContext,
) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	var stop <-chan struct{}
	if cb.Client != nil {
		if proto := cb.Client.ProtocolInstance(); proto != nil {
			stop = proto.StopChan()
		}
	}
	connDone := cb.ConnectionDoneChan
	if stop == nil && connDone == nil {
		return ctx, cancel
	}
	go func() {
		select {
		case <-stop:
		case <-connDone:
		case <-ctx.Done():
		}
		cancel()
	}()
	return ctx, cancel
}

func defaultChainsyncScheduleAt(onset time.Time, fn func()) func() {
	timer := time.AfterFunc(time.Until(onset), fn)
	return func() {
		timer.Stop()
	}
}

// scheduleFutureHeaderResync re-intersects after a header was withheld for a
// local validation or forecast condition. Far-future admission errors bypass
// this recovery path and terminate the peer connection.
func (o *Ouroboros) scheduleFutureHeaderResync(
	connId ouroboros.ConnectionId,
	onset time.Time,
) {
	o.scheduleHeaderResync(
		connId,
		onset,
		event.ChainsyncResyncReasonFutureHeaderAdmissionRecovery,
	)
}

// scheduleHeaderResync arms a recovery event for the connection. The winning
// schedule's reason is the one published. It reports whether this call armed a
// timer.
func (o *Ouroboros) scheduleHeaderResync(
	connId ouroboros.ConnectionId,
	onset time.Time,
	reason string,
) bool {
	return o.scheduleHeaderResyncChoosing(
		connId,
		onset,
		func() string { return reason },
	)
}

// scheduleHeaderResyncChoosing arms a recovery timer like scheduleHeaderResync,
// but takes the reason from chooseReason, which runs only when this call arms
// the timer and while the schedule is still protected by futureHeaderResyncMu.
// A caller whose reason depends on state it advances per resync therefore
// advances it exactly once per resync that is armed, never for a call that a
// pending or fired marker or a closed connection turns away. chooseReason must
// not call back into the schedule.
func (o *Ouroboros) scheduleHeaderResyncChoosing(
	connId ouroboros.ConnectionId,
	onset time.Time,
	chooseReason func() string,
) bool {
	if o.chainsyncScheduleAt == nil || o.eventBus == nil || onset.IsZero() {
		return false
	}
	if o.connManager != nil && o.connManager.GetConnectionById(connId) == nil {
		return false
	}
	o.futureHeaderResyncMu.Lock()
	// Deferred, as is every release of this lock: a panic in a chain-sync
	// callback is recovered by the protocol, and the lock guards all
	// connections.
	defer o.futureHeaderResyncMu.Unlock()
	if o.futureHeaderResyncClosed {
		return false
	}
	if current := o.futureHeaderResyncs[connId]; current != nil {
		if current.fired || !onset.Before(current.onset) {
			return false
		}
		delete(o.futureHeaderResyncs, connId)
		current.cancel()
	}
	scheduled := &scheduledChainsyncResync{onset: onset}
	// A timer whose onset is already due may invoke its callback before the
	// scheduler returns. Arm publication only after the marker and cancel
	// function are installed, or that callback can observe no current timer and
	// strand the connection in the withheld state without a recovery event.
	armed := make(chan struct{})
	// Closed on every exit, or a fired timer's goroutine waits forever.
	defer close(armed)
	scheduled.cancel = o.chainsyncScheduleAt(onset, func() {
		go func() {
			<-armed
			o.futureHeaderResyncMu.Lock()
			if o.futureHeaderResyncs[connId] != scheduled || scheduled.fired {
				o.futureHeaderResyncMu.Unlock()
				return
			}
			// Retain the marker until the resync handler stops the old
			// protocol. Headers received between timer onset and Stop must
			// stay withheld or they can advance the remote cursor across the
			// gap being recovered.
			scheduled.fired = true
			o.futureHeaderResyncMu.Unlock()

			ctx := o.futureHeaderResyncCtx
			if ctx == nil {
				return
			}
			o.eventBus.PublishOrderedContext(
				ctx,
				event.ChainsyncResyncEventType,
				event.NewEvent(
					event.ChainsyncResyncEventType,
					event.ChainsyncResyncEvent{
						ConnectionId: connId,
						Reason:       scheduled.reason,
					},
				),
			)
		}()
	})
	o.futureHeaderResyncs[connId] = scheduled
	// A marker left without a reason would withhold the connection's headers,
	// so drop it unless this call finishes arming it.
	kept := false
	defer func() {
		if !kept {
			delete(o.futureHeaderResyncs, connId)
			scheduled.cancel()
		}
	}()
	// Connection removal publishes its close event only after removing the
	// connection from connManager. Re-check that authoritative state while the
	// timer marker is installed and still protected: the close handler may have
	// run between the optimistic lookup above and this insertion, when there was
	// not yet a marker for it to cancel.
	if o.connManager != nil && o.connManager.GetConnectionById(connId) == nil {
		return false
	}
	// The timer callback reads the reason only after armed closes, and
	// cancelPendingIngressPromotionResync reads it under the same lock.
	scheduled.reason = chooseReason()
	kept = true
	return true
}

func (o *Ouroboros) futureHeaderResyncPending(
	connId ouroboros.ConnectionId,
) bool {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	return o.futureHeaderResyncs[connId] != nil
}

// headerWithheldForResync reports whether a pending re-intersection withholds
// an admitted header. Headers received after it was scheduled would advance
// the peer's cursor across the gap being recovered. A header-validation
// recovery does not: it may wait for the peer's next block, and the replies
// already requested are still validated meanwhile (see
// chainsyncReintersectPreservesReplies), each against its complete ancestry.
func (o *Ouroboros) headerWithheldForResync(
	connId ouroboros.ConnectionId,
) bool {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	scheduled := o.futureHeaderResyncs[connId]
	return scheduled != nil &&
		scheduled.reason != event.ChainsyncResyncReasonHeaderValidationRecovery
}

// headerResyncDueOrFired reports whether connId has a re-intersection that
// has fired or whose onset is not after now. A timer with a later onset is not
// reported: scheduling an earlier onset replaces it.
func (o *Ouroboros) headerResyncDueOrFired(
	connId ouroboros.ConnectionId,
	now time.Time,
) bool {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	scheduled := o.futureHeaderResyncs[connId]
	return scheduled != nil &&
		(scheduled.fired || !now.Before(scheduled.onset))
}

func (o *Ouroboros) cancelFutureHeaderResync(
	connId ouroboros.ConnectionId,
) {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	if scheduled := o.futureHeaderResyncs[connId]; scheduled != nil {
		delete(o.futureHeaderResyncs, connId)
		scheduled.cancel()
	}
}

// cancelPendingIngressPromotionResync drops connId's promotion fallback timer
// when it has not fired. It leaves any other pending recovery untouched, since
// that one was scheduled for a reason the promoting header did not resolve.
func (o *Ouroboros) cancelPendingIngressPromotionResync(
	connId ouroboros.ConnectionId,
) {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	scheduled := o.futureHeaderResyncs[connId]
	if scheduled == nil || scheduled.fired ||
		scheduled.reason != event.ChainsyncResyncReasonIngressPromotion {
		return
	}
	delete(o.futureHeaderResyncs, connId)
	scheduled.cancel()
}

func (o *Ouroboros) markDeferredHeaderRecovery(
	connId ouroboros.ConnectionId,
	baseline ochainsync.Tip,
	point ocommon.Point,
	tip ochainsync.Tip,
	delivered bool,
) {
	o.parkDeferredHeader(connId, baseline, point, tip, delivered, nil)
}

// parkDeferredHeader is markDeferredHeaderRecovery for a header that may be
// redelivered from withheld.
func (o *Ouroboros) parkDeferredHeader(
	connId ouroboros.ConnectionId,
	baseline ochainsync.Tip,
	point ocommon.Point,
	tip ochainsync.Tip,
	delivered bool,
	withheld *withheldHeader,
) {
	if o.ledgerState == nil {
		return
	}
	baseline.Point.Hash = append([]byte(nil), baseline.Point.Hash...)
	point.Hash = append([]byte(nil), point.Hash...)
	tip.Point.Hash = append([]byte(nil), tip.Point.Hash...)
	// Recovery normally waits for the next applied block. With no queued
	// header there is none to apply, so that wait never ends (for example
	// once the queue owner disconnects and its headers are cleared). Re-intersect
	// at once instead, but only once per connection and applied tip, so a
	// peer serving a competing fork cannot turn this into a reconnect loop.
	tipHash, headerTipHash := o.localChainTipHashes()
	// The chain already stores this header's block, delivered by a faster
	// peer, while the ledger is still applying it; that transition is what
	// deferred verification. Its chain update was published when the block
	// was stored, before this header arrived, so waiting for one cannot
	// resolve it, and re-intersecting would replay a block the node holds.
	// The ledger validates the block on the body path and re-syncs every
	// peer itself if that fails, so resolve it now as an applied deferral.
	// Only an undelivered header is resolved here: it is withheld as the
	// peer rolls forward to it, so the peer's cursor is at point. A late
	// ledger rejection of a delivered header can arrive after the peer
	// rolled back or withheld a newer or same-slot fork header, so it
	// keeps the ordinary recovery below.
	if !delivered && len(tipHash) > 0 &&
		bytes.Equal(tipHash, point.Hash) {
		o.resolveDeferredHeaderRecovery(connId, point, tip, delivered)
		return
	}
	idle := len(tipHash) > 0 && bytes.Equal(tipHash, headerTipHash)
	// A peer whose tip is below the applied tip serves a chain that cannot be
	// selected, so verifying its headers later cannot change anything, and a
	// re-intersection only replays them on a new connection that this bound
	// does not cover. Withhold the header and park nothing. A recovery already
	// parked is left alone: a late rejection of an older header carries that
	// header's tip, and the next applied block drops the recovery if the peer
	// has really fallen behind.
	if o.peerTipBelowLocalTip(tip) {
		o.config.Logger.Debug(
			"chainsync: withholding deferred header from peer behind the local tip",
			"component",
			"ouroboros",
			"slot",
			point.Slot,
			"peer_tip_block_number",
			tip.BlockNumber,
			"connection_id",
			connId.String(),
		)
		return
	}
	// Reaching here means the header is parked, not resolved as an applied
	// deferral above. A redelivered header was counted when first parked.
	if withheld == nil || withheld.redeliveries == 0 {
		o.recordDeferredHeaderParked()
	}
	o.deferredHeaderRecoveryMu.Lock()
	if o.deferredHeaderRecovery == nil {
		o.deferredHeaderRecovery = make(
			map[ouroboros.ConnectionId]deferredHeaderRecoveryState,
		)
	}
	recovery := deferredHeaderRecoveryState{
		baseline:   baseline,
		point:      point,
		tip:        tip,
		delivered:  delivered,
		resolvable: true,
	}
	if existing, alreadyDeferred := o.deferredHeaderRecovery[connId]; !alreadyDeferred {
		o.deferredHeaderRecovery[connId] = recovery
	} else {
		// Keep the first baseline, which still triggers recovery, but follow
		// the peer's cursor to its newest withheld header: applying it covers
		// every earlier one. A ledger rejection callback can report an older
		// header after a newer one was withheld, so never move point back
		// unless a rollback already moved the peer's cursor.
		baseline = existing.baseline
		if !existing.resolvable || point.Slot > existing.point.Slot {
			recovery.baseline = existing.baseline
			o.deferredHeaderRecovery[connId] = recovery
		}
	}
	redeliver := false
	if withheld != nil {
		withheld.point, withheld.tip = point, tip
		if o.withheldHeaders == nil {
			o.withheldHeaders = make(
				map[ouroboros.ConnectionId]*withheldHeader,
			)
		}
		o.withheldHeaders[connId] = withheld
		redeliver = withheld.redeliveries < maxWithheldHeaderRedeliveries
	}
	o.deferredHeaderRecoveryMu.Unlock()
	if redeliver {
		o.armDeferredHeaderRetry(connId)
	}
	current := o.ledgerTip().Point
	if current.Slot != baseline.Point.Slot ||
		!bytes.Equal(current.Hash, baseline.Point.Hash) {
		// The ledger may have advanced during ancestry lookup, before this
		// connection was registered for the corresponding ChainUpdate event.
		o.retryDeferredHeadersAfterLedgerAdvance(event.NewEvent(
			chain.ChainUpdateEventType,
			chain.ChainBlockEvent{Point: current},
		))
		return
	}
	retryNow := false
	refused := false
	retryAt := time.Now()
	if idle {
		o.deferredHeaderRecoveryMu.Lock()
		retried, seen := o.deferredHeaderIdleRetry[connId]
		if !seen || !bytes.Equal(retried, baseline.Point.Hash) {
			if o.claimDeferredRecoveryRecycle(connId, retryAt) {
				if o.deferredHeaderIdleRetry == nil {
					o.deferredHeaderIdleRetry = make(
						map[ouroboros.ConnectionId][]byte,
					)
				}
				o.deferredHeaderIdleRetry[connId] = baseline.Point.Hash
				retryNow = true
			} else if state, ok := o.deferredHeaderRecovery[connId]; ok {
				state.refused = true
				o.deferredHeaderRecovery[connId] = state
				refused = true
			}
		}
		o.deferredHeaderRecoveryMu.Unlock()
	}
	if refused {
		o.armDeferredHeaderRetry(connId)
	}
	if retryNow &&
		!o.scheduleHeaderResync(
			connId,
			retryAt,
			event.ChainsyncResyncReasonHeaderValidationRecovery,
		) {
		o.releaseDeferredRecoveryRecycle(connId, retryAt)
	}
}

// recoverWithheldHeaderAncestry re-intersects a connection that delivered a
// header above the applied tip whose ancestry reaches neither the peer's
// retained history nor the local chain. The peer's cursor is already past
// that header, so every descendant is withheld the same way and no header
// ever reaches the queue; a fresh intersection from the local chain
// redelivers the linking headers. It acts only for a connection that may feed
// the ledger, once per connection and applied tip, and spaces repeats per
// remote address with the deferred-recovery window, so a peer whose chain
// really does not link cannot turn this into a reconnect loop.
func (o *Ouroboros) recoverWithheldHeaderAncestry(
	connId ouroboros.ConnectionId,
	header gledger.BlockHeader,
) {
	if o.headerAtOrBelowLocalTip(header) {
		return
	}
	if !o.shouldApplyChainsyncToLedger(connId) {
		return
	}
	tipHash, _ := o.localChainTipHashes()
	if len(tipHash) == 0 {
		return
	}
	// Claim the marker before scheduling: a close that lands after scheduling
	// must find it to delete, or a replacement connection reusing this
	// ConnectionId inherits a suppressor for the same applied tip.
	now := time.Now()
	o.deferredHeaderRecoveryMu.Lock()
	retried, seen := o.withheldAncestryRetry[connId]
	if seen && bytes.Equal(retried, tipHash) {
		o.deferredHeaderRecoveryMu.Unlock()
		return
	}
	if !o.claimDeferredRecoveryRecycle(connId, now) {
		o.deferredHeaderRecoveryMu.Unlock()
		o.armHeaderRetry(
			headerRetryKey{conn: connId, ancestry: true},
			func() { o.recoverWithheldHeaderAncestry(connId, header) },
		)
		return
	}
	if o.withheldAncestryRetry == nil {
		o.withheldAncestryRetry = make(map[ouroboros.ConnectionId][]byte)
	}
	claimed := append([]byte(nil), tipHash...)
	o.withheldAncestryRetry[connId] = claimed
	o.deferredHeaderRecoveryMu.Unlock()
	if !o.scheduleHeaderResync(
		connId,
		now,
		event.ChainsyncResyncReasonWithheldCandidateAncestry,
	) {
		o.releaseDeferredRecoveryRecycle(connId, now)
		o.deferredHeaderRecoveryMu.Lock()
		if current, ok := o.withheldAncestryRetry[connId]; ok &&
			bytes.Equal(current, claimed) {
			if seen {
				o.withheldAncestryRetry[connId] = retried
			} else {
				delete(o.withheldAncestryRetry, connId)
			}
		}
		o.deferredHeaderRecoveryMu.Unlock()
		return
	}
	o.config.Logger.Info(
		"chainsync: re-intersecting after header with unavailable ancestry",
		"component", "ouroboros",
		"reason", event.ChainsyncResyncReasonWithheldCandidateAncestry,
		"slot", header.SlotNumber(),
		"block_number", header.BlockNumber(),
		"connection_id", connId.String(),
	)
}

// invalidateDeferredHeaderResolution keeps a connection's deferred-header
// recovery but stops a later application of its withheld header from becoming
// the connection's cursor, since a rollback moved the peer's protocol cursor
// off it. Ledger advance then re-intersects the peer as before.
// resolveDeferredHeaderRecovery keeps a peer whose withheld header the chain
// already holds and aligns the tracked cursor with the peer's, as when the
// deferred header is applied. The peer has just rolled forward to the held
// header, so any recovery pending for headers it delivered earlier no longer
// describes its chain and is dropped.
func (o *Ouroboros) resolveDeferredHeaderRecovery(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	tip ochainsync.Tip,
	delivered bool,
) {
	o.deferredHeaderRecoveryMu.Lock()
	delete(o.deferredHeaderRecovery, connId)
	delete(o.deferredHeaderIdleRetry, connId)
	delete(o.withheldHeaders, connId)
	o.deferredHeaderRecoveryMu.Unlock()
	if o.chainsyncState != nil {
		o.chainsyncState.AdmitDeferredClientTip(connId, point, tip, !delivered)
	}
}

func (o *Ouroboros) invalidateDeferredHeaderResolution(
	connId ouroboros.ConnectionId,
) {
	o.deferredHeaderRecoveryMu.Lock()
	if state, ok := o.deferredHeaderRecovery[connId]; ok {
		state.resolvable = false
		o.deferredHeaderRecovery[connId] = state
	}
	delete(o.withheldHeaders, connId)
	o.deferredHeaderRecoveryMu.Unlock()
}

func (o *Ouroboros) clearDeferredHeaderRecovery(
	connId ouroboros.ConnectionId,
) {
	o.deferredHeaderRecoveryMu.Lock()
	delete(o.deferredHeaderRecovery, connId)
	delete(o.deferredHeaderIdleRetry, connId)
	delete(o.withheldHeaders, connId)
	o.deferredHeaderRecoveryMu.Unlock()
	o.cancelHeaderRetries(connId)
}

func (o *Ouroboros) recordAcceptedHeaderTip(
	connId ouroboros.ConnectionId,
	hash []byte,
) {
	o.acceptedHeaderMu.Lock()
	if o.acceptedHeaderTips == nil {
		o.acceptedHeaderTips = make(map[ouroboros.ConnectionId][]byte)
	}
	o.acceptedHeaderTips[connId] = hash
	o.acceptedHeaderMu.Unlock()
}

func (o *Ouroboros) forgetAcceptedHeaderTip(connId ouroboros.ConnectionId) {
	o.acceptedHeaderMu.Lock()
	delete(o.acceptedHeaderTips, connId)
	o.acceptedHeaderMu.Unlock()
}

// deferredHeaderExtendsLocalChain reports whether a header whose producer
// authorization is deferred builds directly on the local chain: on the block
// tip, the header-queue tip, or this connection's accepted header tip, the
// last header that itself extended the local chain and that chain selection
// accepted. Such a header cannot be a competing fork, so it may reach the
// block-fetch queue, where the body path verifies it before application.
// Withholding it instead deadlocks whenever the deferral clears only by
// applying the header's own block, as at the Byron->Shelley boundary, where
// the first Shelley epoch's state does not exist until a Shelley block is
// applied. The ledger remains the authority: a header that no longer fits
// its queue there cannot clear the queue or roll back canonical state.
func (o *Ouroboros) deferredHeaderExtendsLocalChain(
	connId ouroboros.ConnectionId,
	header gledger.BlockHeader,
) bool {
	prevHash := header.PrevHash().Bytes()
	tipHash, headerTipHash := o.localChainTipHashes()
	if (len(tipHash) > 0 && bytes.Equal(prevHash, tipHash)) ||
		(len(headerTipHash) > 0 && bytes.Equal(prevHash, headerTipHash)) {
		return true
	}
	o.acceptedHeaderMu.Lock()
	accepted := o.acceptedHeaderTips[connId]
	o.acceptedHeaderMu.Unlock()
	return len(accepted) > 0 && bytes.Equal(prevHash, accepted)
}

func (o *Ouroboros) subscribeDeferredHeaderRecovery() {
	if o.eventBus == nil || o.ledgerState == nil {
		return
	}
	o.subscribeTracked(
		chain.ChainUpdateEventType,
		o.retryDeferredHeadersAfterLedgerAdvance,
	)
}

// retryDeferredHeadersAfterLedgerAdvance re-intersects peers whose headers
// could not be verified against the previous applied tip. The peer protocol
// replays the retained chain suffix in parent-first order; each redelivered
// header must pass the ordinary verifier before it reaches the selector or
// ledger. No deferred header itself is admitted to the ledger to make this
// progress.
func (o *Ouroboros) retryDeferredHeadersAfterLedgerAdvance(evt event.Event) {
	applied, ok := evt.Data.(chain.ChainBlockEvent)
	if !ok {
		return
	}
	o.deferredHeaderRecoveryMu.Lock()
	type recovery struct {
		conn  ouroboros.ConnectionId
		state deferredHeaderRecoveryState
	}
	pending := make([]recovery, 0, len(o.deferredHeaderRecovery))
	resolved := make([]recovery, 0, len(o.deferredHeaderRecovery))
	for conn, state := range o.deferredHeaderRecovery {
		if applied.Point.Slot == state.baseline.Point.Slot &&
			bytes.Equal(applied.Point.Hash, state.baseline.Point.Hash) {
			continue
		}
		candidate := recovery{conn: conn, state: state}
		if state.resolvable &&
			applied.Point.Slot == state.point.Slot &&
			bytes.Equal(applied.Point.Hash, state.point.Hash) {
			resolved = append(resolved, candidate)
			delete(o.deferredHeaderRecovery, conn)
			delete(o.deferredHeaderIdleRetry, conn)
			delete(o.withheldHeaders, conn)
			continue
		}
		pending = append(pending, candidate)
		delete(o.deferredHeaderRecovery, conn)
	}
	o.deferredHeaderRecoveryMu.Unlock()

	// Another peer can deliver and apply the same header while this peer's
	// producer authorization is waiting on ledger state. Application is the
	// authoritative validation result, so align the local cursor with the
	// peer's already-advanced protocol cursor instead of reconnecting it to
	// replay a block the node has just accepted. A header withheld before
	// verification never reached delivery accounting, so count it now.
	for _, candidate := range resolved {
		if o.chainsyncState != nil {
			o.chainsyncState.AdmitDeferredClientTip(
				candidate.conn,
				candidate.state.point,
				candidate.state.tip,
				!candidate.state.delivered,
			)
		}
	}

	for _, candidate := range pending {
		// The applied tip has moved past this peer's tip since it was
		// parked; see markDeferredHeaderRecovery.
		if o.peerTipBelowLocalTip(candidate.state.tip) {
			o.deferredHeaderRecoveryMu.Lock()
			delete(o.deferredHeaderIdleRetry, candidate.conn)
			o.deferredHeaderRecoveryMu.Unlock()
			continue
		}
		now := time.Now()
		refused := true
		if o.claimDeferredRecoveryRecycle(candidate.conn, now) {
			refused = false
			if o.scheduleHeaderResync(
				candidate.conn,
				now,
				event.ChainsyncResyncReasonHeaderValidationRecovery,
			) {
				// The re-intersection waits for the peer's next block, so
				// the header is still redelivered meanwhile.
				o.armWithheldHeaderRetry(candidate.conn)
				continue
			}
			o.releaseDeferredRecoveryRecycle(candidate.conn, now)
		}
		if o.futureHeaderResyncPending(candidate.conn) {
			continue
		}
		candidate.state.refused = refused
		o.deferredHeaderRecoveryMu.Lock()
		connectionClosed := o.connManager != nil &&
			o.connManager.GetConnectionById(candidate.conn) == nil
		if !connectionClosed {
			if _, alreadyDeferred := o.deferredHeaderRecovery[candidate.conn]; !alreadyDeferred {
				o.deferredHeaderRecovery[candidate.conn] = candidate.state
			}
		}
		o.deferredHeaderRecoveryMu.Unlock()
		if !connectionClosed && refused {
			o.armDeferredHeaderRetry(candidate.conn)
		}
	}
}

// claimDeferredRecoveryRecycle reports whether a deferred-header recovery
// may re-intersect a connection at now, and records it when so. It admits one
// per deferredRecoveryCooldown for each remote address, so a
// peer that reconnects into the same deferral is not recycled again at once.
// A connection with no remote address is never limited.
func (o *Ouroboros) claimDeferredRecoveryRecycle(
	connId ouroboros.ConnectionId,
	now time.Time,
) bool {
	if connId.RemoteAddr == nil {
		return true
	}
	key := connId.RemoteAddr.String()
	cooldown := o.deferredRecoveryWindow()
	o.deferredRecoveryRecycleMu.Lock()
	defer o.deferredRecoveryRecycleMu.Unlock()
	if at, ok := o.deferredRecoveryRecycleAt[key]; ok &&
		now.Sub(at) < cooldown {
		return false
	}
	if o.deferredRecoveryRecycleAt == nil {
		o.deferredRecoveryRecycleAt = make(map[string]time.Time)
	}
	for addr, at := range o.deferredRecoveryRecycleAt {
		if now.Sub(at) >= cooldown {
			delete(o.deferredRecoveryRecycleAt, addr)
		}
	}
	o.deferredRecoveryRecycleAt[key] = now
	return true
}

// deferredRecoveryWindow is the per-address spacing of deferred recoveries.
func (o *Ouroboros) deferredRecoveryWindow() time.Duration {
	if o.deferredRecoveryCooldown <= 0 {
		return chainsyncDeferredRecoveryRepeatCooldown
	}
	return o.deferredRecoveryCooldown
}

// deferredRecoveryCooldownFor returns the recovery window for a network with
// security parameter k, active slot coefficient f and the given slot length.
// A recovery is what re-fetches the withheld ancestor of a peer's fork that
// overtook ours, and the peer's fork keeps growing while it waits. A window
// longer than the time the network takes to produce k blocks lets that fork
// pass k first, after which it can never be adopted, so the window is held to
// a quarter of that time and never above
// chainsyncDeferredRecoveryRepeatCooldown.
func deferredRecoveryCooldownFor(
	k int,
	f float64,
	slotLength time.Duration,
) time.Duration {
	if k <= 0 || f <= 0 || slotLength <= 0 {
		return chainsyncDeferredRecoveryRepeatCooldown
	}
	kBlocks := time.Duration(float64(k) / f * float64(slotLength))
	return min(chainsyncDeferredRecoveryRepeatCooldown, kBlocks/4)
}

// releaseDeferredRecoveryRecycle returns the window taken by
// claimDeferredRecoveryRecycle at now when no re-sync was scheduled for it.
func (o *Ouroboros) releaseDeferredRecoveryRecycle(
	connId ouroboros.ConnectionId,
	now time.Time,
) {
	if connId.RemoteAddr == nil {
		return
	}
	key := connId.RemoteAddr.String()
	o.deferredRecoveryRecycleMu.Lock()
	defer o.deferredRecoveryRecycleMu.Unlock()
	if at, ok := o.deferredRecoveryRecycleAt[key]; ok && at.Equal(now) {
		delete(o.deferredRecoveryRecycleAt, key)
	}
}

func (o *Ouroboros) stopFutureHeaderResyncs() {
	if o.futureHeaderResyncCancel != nil {
		o.futureHeaderResyncCancel()
	}
	o.closeFutureHeaderResyncs()
	o.stopHeaderRetries()
}

func (o *Ouroboros) closeFutureHeaderResyncs() {
	o.futureHeaderResyncMu.Lock()
	defer o.futureHeaderResyncMu.Unlock()
	o.futureHeaderResyncClosed = true
	for connId, scheduled := range o.futureHeaderResyncs {
		delete(o.futureHeaderResyncs, connId)
		scheduled.cancel()
	}
}

func effectiveChainsyncBlockTimeout(timeout time.Duration) time.Duration {
	if timeout < ochainsync.MustReplyTimeoutMax {
		return ochainsync.MustReplyTimeoutMax
	}
	return timeout
}

// includeClient is true for node-to-node connections, which run a chainsync
// client as well as the server; node-to-client connections run only the
// server and get its local-client behaviour (see chainsyncServerConnOpts).
//
// Only node-to-node connections get a FindIntersect limiter. Node-to-client
// FindIntersect has no point cap or work budget: client-facing APIs carry no
// default-on limits, and the protocol's message size limit already bounds a
// single request.
func (o *Ouroboros) chainsyncConnectionConfigOption(
	ctx context.Context,
	includeClient bool,
	trackActivity ...bool,
) ouroboros.ConnectionOptionFunc {
	return func(c *ouroboros.Connection) {
		var limiter *chainsyncFindIntersectRateLimiter
		if includeClient {
			limiter = newChainsyncFindIntersectRateLimiter(
				chainsyncFindIntersectBudgetRate,
				chainsyncFindIntersectBudgetBurst,
			)
		}
		opts := o.chainsyncServerConnOpts(
			ctx,
			limiter,
			!includeClient,
			activityTrackingEnabled(trackActivity),
		)
		if includeClient {
			opts = slices.Concat(o.chainsyncClientConnOpts(), opts)
		}
		ouroboros.WithChainSyncConfig(
			chainsyncConfig(opts...),
		)(c)
	}
}

// waitForLedger selects the local-client wrapper. Both local clients and peers
// wait for ledger application before a roll-forward is served, apart from the
// tentative header a node-to-node peer is sent early; the wrappers differ only
// in whether trusted local activity is tracked.
func (o *Ouroboros) chainsyncServerConnOpts(
	ctx context.Context,
	limiter *chainsyncFindIntersectRateLimiter,
	waitForLedger bool,
	trackActivity ...bool,
) []ochainsync.ChainSyncOptionFunc {
	activityEnabled := activityTrackingEnabled(trackActivity)
	requestNext := o.chainsyncServerRequestNextPeer
	if waitForLedger {
		requestNext = o.chainsyncServerRequestNextLocal
	}
	if activityEnabled {
		requestNext = o.chainsyncServerRequestNextTrustedLocal
	}
	return []ochainsync.ChainSyncOptionFunc{
		ochainsync.WithFindIntersectFunc(
			o.instrumentChainsyncFindIntersect(
				func(
					cbCtx ochainsync.CallbackContext,
					points []ocommon.Point,
				) (ocommon.Point, ochainsync.Tip, error) {
					return o.chainsyncServerFindIntersect(
						ctx,
						limiter,
						cbCtx,
						points,
					)
				},
				activityEnabled,
			),
		),
		ochainsync.WithRequestNextFunc(
			o.instrumentChainsyncRequestNext(requestNext),
		),
		// Increase intersect timeout from the 10s default. Downstream
		// peers may send FindIntersect with many points during initial
		// sync, and processing can be slow under load.
		ochainsync.WithIntersectTimeout(30 * time.Second),
		// Set idle timeout to 1 hour. The spec default (3673s per
		// Table 3.8) is similar, but we set it explicitly to keep
		// server connections alive during periods of low block
		// production (e.g. DevNets with low activeSlotsCoeff).
		ochainsync.WithIdleTimeout(1 * time.Hour),
		ochainsync.WithBlockTimeout(o.config.ChainsyncBlockTimeout),
	}
}

func (o *Ouroboros) chainsyncClientConnOpts() []ochainsync.ChainSyncOptionFunc {
	return []ochainsync.ChainSyncOptionFunc{
		ochainsync.WithAwaitReplyFunc(o.chainsyncClientAwaitReply),
		ochainsync.WithRollForwardRawFunc(
			o.instrumentChainsyncRollForwardRaw(
				o.chainsyncClientRollForwardRaw,
			),
		),
		ochainsync.WithRollBackwardFunc(
			o.instrumentChainsyncRollBackward(o.chainsyncClientRollBackward),
		),
		ochainsync.WithIntersectFoundFunc(o.chainsyncClientIntersectFound),
		// Keep the request window large enough to cover network latency. The
		// ledger's header-capacity gate bounds admission and verification work.
		ochainsync.WithPipelineLimit(ochainsync.DefaultPipelineLimit),
		ochainsync.WithRecvQueueSize(ochainsync.DefaultRecvQueueSize),
		// Increase the intersect timeout from the 5s default. The
		// upstream peer may need time to process FindIntersect when
		// under load (e.g. fast DevNet block production or initial
		// sync from genesis).
		ochainsync.WithIntersectTimeout(30 * time.Second),
		ochainsync.WithBlockTimeout(o.config.ChainsyncBlockTimeout),
	}
}

// chainsyncClientIntersectFound settles the state of an in-place
// re-intersect at the new intersection. It runs on the protocol goroutine
// before Reintersect sends the first MsgRequestNext of the new cursor, so no
// header of that cursor can be trimmed from the peer's observed history or
// withheld by the old cursor's resync marker, and the ledger learns of the new
// session before the rollback that opens it. An initial intersect is left
// alone.
func (o *Ouroboros) chainsyncClientIntersectFound(
	ctx ochainsync.CallbackContext,
	point ocommon.Point,
	_ ochainsync.Tip,
) error {
	lock := o.chainsyncCallbackLock(ctx.ConnectionId)
	lock.RLock()
	defer lock.RUnlock()
	o.chainsyncReintersectMu.Lock()
	run := o.chainsyncReintersecting[ctx.ConnectionId]
	reintersecting := run != nil && run.client == ctx.Client && !run.settled
	stale := reintersecting && run.absorbed
	switch {
	case stale:
		// A resync arrived after the points this intersection answers may
		// have been built, so the point may no longer be on the local chain.
		// The run stays unsettled, which drops this session's replies as
		// the old cursor's are, and re-intersects with fresh points. A
		// verification recovery keeps only the replies requested before
		// this FindIntersect: the opening rollback that follows it can be
		// older than headers drained since, and arrives with no reopen
		// marker to defer it.
		run.absorbed = false
		run.again = true
		run.preserveReplies = false
	case reintersecting:
		run.settled = true
	}
	o.chainsyncReintersectMu.Unlock()
	if !reintersecting || stale {
		return nil
	}
	o.settleReintersectedCursor(ctx.ConnectionId, point)
	// The peer's next message is MsgRollBackward to point. On this connection
	// the ledger has already seen headers, so it would apply that rollback and
	// undo blocks it holds; the marker makes it treat the rollback as a new
	// session's opening one, as for a fresh connection. It shares the ordered
	// stream with the rollback, so it is handled after every header of the old
	// cursor and before the rollback.
	if o.eventBus != nil {
		if err := o.eventBus.PublishBlocking(
			ledger.ChainsyncEventType,
			event.NewEvent(
				ledger.ChainsyncEventType,
				ledger.ChainsyncEvent{
					ConnectionId:    ctx.ConnectionId,
					SessionReopened: true,
				},
			),
		); err != nil {
			return fmt.Errorf("chainsync: publish session reopen: %w", err)
		}
	}
	return nil
}

// chainsyncClientAwaitReply publishes the protocol's explicit idle proof after
// gouroboros has fenced every preceding pipelined chain update. Every
// connection's proof reaches chain selection; only an ingress connection's
// reaches the ledger.
func (o *Ouroboros) chainsyncClientAwaitReply(
	ctx ochainsync.CallbackContext,
) error {
	lock := o.chainsyncCallbackLock(ctx.ConnectionId)
	lock.RLock()
	defer lock.RUnlock()
	if o.chainsyncState == nil {
		return nil
	}
	client := o.chainsyncState.GetTrackedClient(ctx.ConnectionId)
	if client == nil {
		return nil
	}
	o.chainsyncState.MarkClientSynced(ctx.ConnectionId)
	// While held the cursor is not the point the peer awaits at, so it must
	// not reach chain selection or the ledger.
	// A failed connection is being recycled and its cursor is not a delivered
	// frontier, so its await proves nothing.
	if o.networkIngestHeld() || client.Status == chainsync.ClientStatusFailed {
		return nil
	}
	// An observer's idle proof counts toward the Genesis exit, which needs
	// every ChainSync connection idle, but it feeds no ledger ingress.
	observer := client.ObservabilityOnly ||
		!o.shouldPublishChainsyncToLedger(ctx.ConnectionId)
	if o.config.ChainsyncObserveAwaitReply != nil {
		// The cursor moves only when the ledger admits a header, and never
		// for an observer, so it can still name the header before the one the
		// peer sent; the proof names the last point the peer sent instead.
		point := client.Cursor
		if sent, ok := o.chainsyncState.ClientProtocolPoint(
			ctx.ConnectionId,
		); ok {
			point = sent
		}
		o.config.ChainsyncObserveAwaitReply(ctx.ConnectionId, point)
	}
	o.csjOnAwaitReply(ctx.ConnectionId)
	if observer {
		return nil
	}
	if o.eventBus == nil {
		return nil
	}
	o.eventBus.Publish(
		ledger.ChainsyncAwaitReplyEventType,
		event.NewEvent(
			ledger.ChainsyncAwaitReplyEventType,
			ledger.ChainsyncAwaitReplyEvent{
				ConnectionId: ctx.ConnectionId,
			},
		),
	)
	return nil
}

func normalizeIntersectPoints(points []ocommon.Point) []ocommon.Point {
	if len(points) == 0 {
		return nil
	}
	result := make([]ocommon.Point, 0, len(points))
	seen := make(map[string]struct{}, len(points))
	for _, point := range points {
		key := fmt.Sprintf("%d:%x", point.Slot, point.Hash)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, point)
	}
	return result
}

func isOriginPoint(point ocommon.Point) bool {
	return point.Slot == 0 && len(point.Hash) == 0
}

// originOnlyIntersectWarnInterval throttles the "intersect points collapsed to
// origin" warning. The condition that produces it (an in-flight ledger
// rollback) is re-evaluated on every reconnect, and peer governance reconnects
// every second or so, so an unthrottled warning would emit hundreds of lines
// for a single incident.
const originOnlyIntersectWarnInterval = 30 * time.Second

// intersectPointsHaveRealPoint reports whether points contains a point other
// than origin.
//
// It is the sole definition of the condition the rollback anchor exists to
// rescue, shared by finalizeChainsyncIntersectPoints and by the gate on the
// anchor lookup in buildDefaultChainsyncIntersectPoints. Those two must agree:
// if the gate were ever narrower than the rescue, the lookup would be skipped
// for a list the rescue would have acted on, and the node would send the
// origin-only request this whole path exists to prevent.
func intersectPointsHaveRealPoint(points []ocommon.Point) bool {
	for _, point := range points {
		if !isOriginPoint(point) {
			return true
		}
	}
	return false
}

// finalizeChainsyncIntersectPoints appends origin as the last-resort intersect
// point and refuses to offer origin *alone* while the local chain holds a
// non-origin tip.
//
// Origin is always appended so FindIntersect still succeeds against a peer that
// follows a divergent fork (e.g. a multi-producer DevNet) -- without it such
// peers have no common point at all. But an origin-ONLY list is a different
// request: it asks the peer to replay the chain from genesis. A synced node
// cannot accept that reply. Genesis-era headers fail leader-eligibility
// verification (the genesis-era producer has no entry in the epoch-0 stake
// snapshot), which publishes ConnectionRecycleRequestedEvent and tears the
// connection down milliseconds after it opened, so the node makes no chainsync
// progress with any peer for as long as the condition lasts.
//
// The condition does occur on a healthy node: while a rollback's metadata
// truncation is in flight the ledger tip names a block the chain rewind has
// already deleted, and the ledger can return no points. In that case the
// ledger can still name a point it has applied, so seed the list with it and
// let origin stay the fallback it was meant to be.
//
// rollbackAnchor MUST come from LedgerState.RollbackWindowIntersectAnchor,
// never from the primary chain tip directly. An empty point list can also mean
// the primary chain is ahead of the ledger on a fork that does not descend
// from the applied ledger tip; seeding from that raw chain tip would advertise
// unapplied fork state and break the primary-chain ancestor invariant.
// The ledger returns hasRollbackAnchor=false for that case, so it stays
// origin-only exactly as before.
//
// Returns the finalized points and whether an origin-only list had to be
// rescued, which the caller logs (throttled).
func finalizeChainsyncIntersectPoints(
	intersectPoints []ocommon.Point,
	rollbackAnchor ocommon.Point,
	hasRollbackAnchor bool,
) ([]ocommon.Point, bool) {
	rescued := false
	if !intersectPointsHaveRealPoint(intersectPoints) &&
		hasRollbackAnchor && !isOriginPoint(rollbackAnchor) {
		intersectPoints = normalizeIntersectPoints(
			append(
				[]ocommon.Point{rollbackAnchor},
				intersectPoints...,
			),
		)
		rescued = true
	}
	// Always include origin as the last intersect point. This
	// ensures FindIntersect succeeds even when the peer follows
	// a different fork (e.g. multi-producer DevNet). Without
	// origin, peers on divergent chains have no common point.
	if len(intersectPoints) == 0 ||
		!isOriginPoint(intersectPoints[len(intersectPoints)-1]) {
		intersectPoints = append(intersectPoints, ocommon.NewPointOrigin())
	}
	return intersectPoints, rescued
}

// warnOriginOnlyIntersectRescued reports, at most once per
// originOnlyIntersectWarnInterval, that we were about to ask a peer to replay
// from genesis on a node that is not at genesis.
func (o *Ouroboros) warnOriginOnlyIntersectRescued(
	connId ouroboros.ConnectionId,
	rollbackAnchor ocommon.Point,
) {
	now := time.Now()
	last := o.lastOriginOnlyIntersectWarn.Load()
	if last != 0 &&
		now.Sub(time.Unix(0, last)) < originOnlyIntersectWarnInterval {
		return
	}
	if !o.lastOriginOnlyIntersectWarn.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	o.config.Logger.Warn(
		"chainsync intersect points collapsed to origin on a non-origin chain, using rollback anchor instead",
		"component",
		"ouroboros",
		"connection_id",
		connId.String(),
		"anchor_slot",
		rollbackAnchor.Slot,
		"anchor_hash",
		hex.EncodeToString(rollbackAnchor.Hash),
		"reason",
		"ledger returned no intersect points (rollback truncation in flight)",
	)
}

// chainsyncResyncDeniesPeer lists the re-sync reasons that also put the peer
// in peer governance's deny list for chainsyncDivergentPeerCooldown.
//
// A peer that is merely behind on our own chain is deliberately absent: the
// ledger now classifies it before any of these reasons is published (see
// LedgerState.chainsyncPeerBehindOnOurChain) and publishes no re-sync at all,
// so the connection is kept and the peer resumes on its own once it catches
// up. Denying such a peer is what turns a lagging upstream into an outage on a
// node whose valency is one. Do not add a behind-peer reason here.
//
// ChainsyncResyncReasonPeerTipBehindMithril stays, even though that peer is
// also just behind: unlike the case above we still close its connection,
// because we cannot follow it below the trust anchor, and without the cooldown
// it is redialed and rejected again within a second, forever.
func chainsyncResyncDeniesPeer(reason string) bool {
	switch reason {
	case event.ChainsyncResyncReasonRollbackExceedsK,
		event.ChainsyncResyncReasonForkResolutionExceedsK,
		event.ChainsyncResyncReasonRollbackExceedsMithril,
		event.ChainsyncResyncReasonDeferredHeaderValidationFailure,
		event.ChainsyncResyncReasonForecastHorizonNoProgress,
		event.ChainsyncResyncReasonPeerTipBehindMithril:
		return true
	default:
		return false
	}
}

func (o *Ouroboros) denyDivergentChainsyncPeer(
	connId ouroboros.ConnectionId,
	reason string,
) {
	if o.peerGov == nil ||
		connId.RemoteAddr == nil ||
		!chainsyncResyncDeniesPeer(reason) {
		return
	}
	address := connId.RemoteAddr.String()
	o.peerGov.DenyPeer(address, chainsyncDivergentPeerCooldown)
	o.config.Logger.Warn(
		"temporarily denying chainsync peer whose chain we cannot follow",
		"connection_id", connId.String(),
		"address", address,
		"reason", reason,
		"duration", chainsyncDivergentPeerCooldown,
	)
}

// denyForeignGenesisPeer holds a peer out of peer governance's dialing once
// header verification proved its chain starts from a Byron genesis other than
// ours. Only that verdict qualifies: any other verification failure, which a
// local validation fault can also produce, leaves peer governance untouched
// so such a fault cannot isolate the node. It must run before the connection's
// recycle is requested, which is when peer governance decides on a redial.
func (o *Ouroboros) denyForeignGenesisPeer(
	connId ouroboros.ConnectionId,
	err error,
) {
	if o.peerGov == nil || !errors.Is(err, ledger.ErrByronGenesisMismatch) {
		return
	}
	if o.peerGov.DenyDifferentChainPeer(connId) {
		o.config.Logger.Warn(
			"denying chainsync peer on a different Byron genesis",
			"connection_id", connId.String(),
		)
	}
}

func (o *Ouroboros) buildDefaultChainsyncIntersectPoints(
	ctx context.Context,
	connId ouroboros.ConnectionId,
) ([]ocommon.Point, error) {
	if o.ledgerState == nil {
		return nil, errors.New("ledger state not available")
	}
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return nil, fmt.Errorf(
			"failed to lookup connection ID: %s",
			connId.String(),
		)
	}
	if conn.ChainSync() == nil || conn.ChainSync().Client == nil {
		return nil, fmt.Errorf(
			"ChainSync client not available on connection: %s",
			connId.String(),
		)
	}
	var intersectPoints []ocommon.Point
	var err error
	if o.config.ChainsyncIntersectAtLedgerTip != nil &&
		o.config.ChainsyncIntersectAtLedgerTip() {
		intersectPoints, err = o.ledgerState.LedgerTipIntersectPoints(
			ctx,
			chainsyncIntersectPointCount,
		)
	} else {
		intersectPoints, err = o.ledgerState.IntersectPoints(
			ctx,
			chainsyncIntersectPointCount,
		)
	}
	if err != nil {
		return nil, fmt.Errorf(
			"LedgerState.IntersectPoints failed: %w",
			err,
		)
	}
	// Determine start point if we have no stored chain points
	if len(intersectPoints) == 0 {
		if o.config.IntersectTip {
			// Start initial chainsync from current chain tip
			tip, err := conn.ChainSync().Client.GetCurrentTip()
			if err != nil {
				return nil, fmt.Errorf(
					"ChainSync.Client.GetCurrentTip failed: %w",
					err,
				)
			}
			intersectPoints = append(intersectPoints, tip.Point)
		} else if len(o.config.IntersectPoints) > 0 {
			// Start initial chainsync at specific point(s)
			intersectPoints = append(
				intersectPoints,
				o.config.IntersectPoints...,
			)
		}
	}
	intersectPoints = normalizeIntersectPoints(intersectPoints)
	// The anchor is consulted only to rescue a list with no real point, so
	// look it up only in that case. Unconditionally is both wasted work on
	// every chainsync client start and a way to lose a healthy peer: the
	// common path is served from the in-memory chain without touching the
	// database, while the anchor lookup always reads it, so a transient
	// storage fault there would fail a start that had good points to offer
	// and close the connection under it.
	var (
		rollbackAnchor    ocommon.Point
		hasRollbackAnchor bool
	)
	if !intersectPointsHaveRealPoint(intersectPoints) {
		rollbackAnchor, hasRollbackAnchor, err = o.ledgerState.RollbackWindowIntersectAnchor(
			ctx,
		)
		if err != nil {
			// Surfaced like any other intersect-point failure above: a
			// storage fault must fail the chainsync start so the caller
			// retries, not be downgraded into "no anchor" and sent to the
			// peer as origin-only. Reached only when the list is already
			// origin-only, which is exactly when the answer decides what
			// goes on the wire.
			return nil, fmt.Errorf(
				"LedgerState.RollbackWindowIntersectAnchor failed: %w",
				err,
			)
		}
	}
	intersectPoints, rescued := finalizeChainsyncIntersectPoints(
		intersectPoints,
		rollbackAnchor,
		hasRollbackAnchor,
	)
	if rescued {
		o.warnOriginOnlyIntersectRescued(connId, rollbackAnchor)
	}
	return intersectPoints, nil
}

func (o *Ouroboros) syncChainsyncClient(
	connId ouroboros.ConnectionId,
	intersectPoints []ocommon.Point,
) error {
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return fmt.Errorf("failed to lookup connection ID: %s", connId.String())
	}
	if conn.ChainSync() == nil || conn.ChainSync().Client == nil {
		return fmt.Errorf(
			"ChainSync client not available on connection: %s",
			connId.String(),
		)
	}
	intersectPoints = normalizeIntersectPoints(intersectPoints)
	if len(intersectPoints) == 0 {
		intersectPoints = []ocommon.Point{ocommon.NewPointOrigin()}
	}
	if o.peerGov != nil {
		o.peerGov.SetPeerHotByConnId(connId)
	}
	return conn.ChainSync().Client.Sync(intersectPoints)
}

func (o *Ouroboros) chainsyncClientStart(connId ouroboros.ConnectionId) error {
	intersectPoints, err := o.buildDefaultChainsyncIntersectPoints(
		context.Background(),
		connId,
	)
	if err != nil {
		return fmt.Errorf(
			"build default chainsync intersect points for start: %w",
			err,
		)
	}
	if err := o.syncChainsyncClient(connId, intersectPoints); err != nil {
		return fmt.Errorf("sync chainsync client: %w", err)
	}
	return nil
}

func (o *Ouroboros) chainsyncServerFindIntersect(
	ctx context.Context,
	limiter *chainsyncFindIntersectRateLimiter,
	cbCtx ochainsync.CallbackContext,
	points []ocommon.Point,
) (ocommon.Point, ochainsync.Tip, error) {
	var retPoint ocommon.Point
	o.config.Logger.Debug(
		"chainsync server: FindIntersect callback entered",
		"component", "ouroboros",
		"connection_id", cbCtx.ConnectionId.String(),
		"num_points", len(points),
	)
	tip := o.ledgerTip()
	o.config.Logger.Debug(
		"chainsync server: got tip",
		"component", "ouroboros",
		"tip_slot", tip.Point.Slot,
	)
	// A nil limiter (node-to-client) applies neither the point cap nor the
	// work budget. For a node-to-node peer, reject oversized point lists
	// before performing any intersection lookup. Without this cap a peer
	// could send an arbitrarily large list and force avoidable CPU/database
	// work until the protocol timeout. We respond with IntersectNotFound (via
	// ErrIntersectNotFound) rather than tearing down the connection, which
	// keeps the failure cheap and avoids reconnect churn.
	if limiter != nil && len(points) > chainsyncMaxFindIntersectPoints {
		o.config.Logger.Warn(
			"chainsync server: rejecting FindIntersect with too many points",
			"component", "ouroboros",
			"connection_id", cbCtx.ConnectionId.String(),
			"num_points", len(points),
			"max_points", chainsyncMaxFindIntersectPoints,
		)
		return retPoint, tip, ochainsync.ErrIntersectNotFound
	}
	// Deduplicate before charging the work budget or performing any lookup:
	// a peer resending the same unknown point many times would otherwise
	// force one redundant database lookup per repeat. Deduplication keeps
	// the first occurrence of each point in order, so the first point on
	// the chain, which FindIntersect answers with, is unchanged.
	points = normalizeIntersectPoints(points)
	if limiter != nil && !limiter.Allow(len(points)) {
		o.config.Logger.Warn(
			"chainsync server: rejecting FindIntersect over per-connection work budget",
			"component",
			"ouroboros",
			"connection_id",
			cbCtx.ConnectionId.String(),
			"num_points",
			len(points),
		)
		return retPoint, tip, ochainsync.ErrIntersectNotFound
	}
	intersectPoint, err := o.ledgerState.GetFirstIntersectPoint(ctx, points)
	if err != nil {
		o.config.Logger.Error(
			"chainsync server: GetFirstIntersectPoint error",
			"component", "ouroboros",
			"error", err,
		)
		return retPoint, tip, fmt.Errorf("get intersect point: %w", err)
	}
	o.config.Logger.Debug(
		"chainsync server: GetFirstIntersectPoint done",
		"component", "ouroboros",
		"found", intersectPoint != nil,
	)
	if intersectPoint == nil {
		return retPoint, tip, ochainsync.ErrIntersectNotFound
	}
	// IntersectFound moves the client's read pointer even when the
	// connection was already being served, so the next RequestNext rolls back
	// to this point rather than continuing from the old position.
	_, err = o.chainsyncState.ResetClient(
		cbCtx.ConnectionId,
		*intersectPoint,
		cbCtx.Server,
	)
	if err != nil {
		return retPoint, tip, fmt.Errorf(
			"add chainsync client for connection %s: %w",
			cbCtx.ConnectionId.String(),
			err,
		)
	}
	retPoint = *intersectPoint
	// Count only an intersection actually served: rejected or unmatched
	// requests must not keep an otherwise idle inbound peer from pruning.
	o.recordServedActivity(cbCtx.ConnectionId)
	return retPoint, tip, nil
}

// refreshTip returns the current ledger tip, ensuring it is never behind
// the block being sent. The chain iterator delivers blocks before the
// ledger processes them, so the tip can be stale. A tip slot behind the
// block slot is a protocol violation that causes peers to disconnect.
func (o *Ouroboros) refreshTip(next *chain.ChainIteratorResult) ochainsync.Tip {
	tip := o.ledgerTip()
	if !next.Rollback && next.Point.Slot > tip.Point.Slot {
		tip = ochainsync.Tip{
			Point:       next.Point,
			BlockNumber: next.Block.Number,
		}
	}
	return tip
}

// chainsyncServerAheadOfLedger reports whether next rolls forward to a block
// the ledger has not applied yet. The chain iterator runs ahead of the ledger
// during sync, by seconds and more across an epoch boundary.
func (o *Ouroboros) chainsyncServerAheadOfLedger(
	next *chain.ChainIteratorResult,
) bool {
	if next == nil || next.Rollback {
		return false
	}
	appliedTip := o.ledgerTip().Point
	if next.Point.Slot != appliedTip.Slot {
		if next.Point.Slot > appliedTip.Slot {
			return true
		}
		return o.chainsyncServerAppliedTipRolledBack(appliedTip)
	}
	if bytes.Equal(next.Point.Hash, appliedTip.Hash) {
		return false
	}
	isParent, err := o.chainsyncServerAppliedParent(appliedTip, next.Point)
	return err != nil || !isParent
}

func (o *Ouroboros) chainsyncServerAppliedTipRolledBack(
	appliedTip ocommon.Point,
) bool {
	if len(appliedTip.Hash) == 0 {
		return false
	}
	held, settled := o.ledgerState.Chain().HoldsPointSettled(
		context.Background(),
		appliedTip,
	)
	if !settled {
		return true
	}
	if held {
		return false
	}
	_, err := o.ledgerState.Chain().BlockByPoint(
		context.Background(),
		appliedTip,
		nil,
	)
	return err == nil
}

func (o *Ouroboros) chainsyncServerRequestNextPeer(
	ctx ochainsync.CallbackContext,
) error {
	err := o.chainsyncServerRequestNext(ctx, true, false)
	if err == nil && ctx.Server != nil {
		o.recordChainsyncServerSession(
			ctx.ConnectionId,
			ctx.Server.StopChan(),
			ctx.ConnectionDoneChan,
		)
	}
	return err
}

func (o *Ouroboros) chainsyncServerRequestNextLocal(
	ctx ochainsync.CallbackContext,
) error {
	return o.chainsyncServerRequestNext(ctx, true, false)
}

func (o *Ouroboros) chainsyncServerRequestNextTrustedLocal(
	ctx ochainsync.CallbackContext,
) error {
	return o.chainsyncServerRequestNext(ctx, true, true)
}

// chainsyncServerRequestNext serves the next chain event to a downstream
// client.
//
// With waitForLedger set a roll-forward is held
// until the ledger has applied the block, except that a node-to-node peer is
// sent the tentative header early (see chainsync_pipelining.go). A local client follows chainsync to
// read ledger state at the points it receives, and cardano-node serves its
// local clients only blocks on its selected chain, which it adopts after
// validating them against the ledger, so every point it delivers can be
// acquired by LocalStateQuery. Serving a block the ledger has not reached yet
// makes Acquire of that point fail with AcquireFailurePointNotOnChain.
func (o *Ouroboros) chainsyncServerRequestNext(
	ctx ochainsync.CallbackContext,
	waitForLedger bool,
	trackActivity ...bool,
) error {
	endActivity := o.beginTrustedNtCActivity(
		activityTrackingEnabled(trackActivity),
		ctx.ConnectionId,
		ochainsync.ProtocolIdNtC,
	)
	activityContinues := false
	defer func() {
		if !activityContinues {
			endActivity()
		}
	}()
	o.recordServedActivity(ctx.ConnectionId)
	tip := o.ledgerTip()
	// A client that has not intersected yet starts at origin, as the ChainSync
	// protocol initialises a new consumer's read pointer at genesis. Starting
	// it at the tip would skip the whole chain for a client that asks for the
	// next update before choosing an intersection.
	clientState, err := o.chainsyncState.AddClient(
		ctx.ConnectionId,
		ocommon.NewPointOrigin(),
		ctx.Server,
	)
	if err != nil {
		return fmt.Errorf(
			"add chainsync client for connection %s: %w",
			ctx.ConnectionId.String(),
			err,
		)
	}
	// LookupClient snapshots this same field under clientState's own lock,
	// scoped to this one connection rather than the whole chainsync State,
	// so a slow RollBackward send here cannot stall AddClient/LookupClient/
	// RemoveClient for other connections. Held through the send and state
	// transition so observers cannot read the pending flag after
	// RollBackward is visible but before it is cleared.
	clientState.LockRollbackState()
	if clientState.NeedsInitialRollback {
		o.config.Logger.Debug(
			"chainsync server: initial rollback",
			"connection_id", ctx.ConnectionId.String(),
			"cursor_slot", clientState.Cursor.Slot,
		)
		sendSpan := startChainsyncSend(
			o.tracingContext(), ctx, clientState.Cursor, nil, tip, false,
		)
		err := ctx.Server.RollBackward(
			clientState.Cursor,
			tip,
		)
		endSend(sendSpan, err)
		if err != nil {
			clientState.UnlockRollbackState()
			return fmt.Errorf("chainsync server: initial rollback: %w", err)
		}
		clientState.NeedsInitialRollback = false
		clientState.UnlockRollbackState()
		return nil
	}
	clientState.UnlockRollbackState()
	// Check for available block
	next, err := clientState.ChainIter.Next(false)
	if err != nil {
		if !errors.Is(err, chain.ErrIteratorChainTip) {
			return fmt.Errorf("chainsync server: next chain event: %w", err)
		}
	}
	// A roll-forward the ledger has not reached is held behind AwaitReply
	// rather than waited for here: the client's CanAwait timeout is 10s and
	// the ledger can lag longer than that.
	var pending *chain.ChainIteratorResult
	if waitForLedger && o.chainsyncServerAheadOfLedger(next) &&
		!o.chainsyncServerMayPipeline(ctx, next) {
		pending = next
		next = nil
	}
	if next != nil {
		tip = o.refreshTip(next)
		var sendSpan trace.Span
		if next.Rollback {
			o.settleTentative()
			sendSpan = startChainsyncSend(
				o.tracingContext(), ctx, next.Point, nil, tip, false,
			)
			err = ctx.Server.RollBackward(
				next.Point,
				tip,
			)
		} else {
			blockCbor, blockErr := o.chainsyncServerBlockCbor(ctx, next.Block)
			if blockErr != nil {
				// Do not RollForward an incomplete CertRB; return the error so
				// the connection is torn down and the client retries from its
				// last point once the endorser closure is available.
				return blockErr
			}
			sendSpan = startChainsyncSend(
				o.tracingContext(), ctx, next.Point, &next.Block, tip, false,
			)
			err = ctx.Server.RollForward(
				next.Block.Type,
				blockCbor,
				tip,
			)
		}
		endSend(sendSpan, err)
		if err != nil {
			return fmt.Errorf("chainsync server: send chain event: %w", err)
		}
		return nil
	}
	// Send AwaitReply
	o.config.Logger.Debug(
		"chainsync server: sending AwaitReply",
		"connection_id", ctx.ConnectionId.String(),
		"tip_slot", tip.Point.Slot,
	)
	if err := ctx.Server.AwaitReply(); err != nil {
		return fmt.Errorf("chainsync server: send AwaitReply: %w", err)
	}
	// Wait for next block and send
	rawConn, connDone, closeErr := o.connManager.GetConnectionWithDoneAndError(
		ctx.ConnectionId,
	)
	if rawConn == nil {
		return fmt.Errorf("connection %s not found", ctx.ConnectionId.String())
	}
	activityContinues = true
	go func() {
		defer endActivity()
		o.chainsyncServerAwaitNext(
			ctx,
			connWithDone{conn: rawConn, done: connDone, closeErr: closeErr},
			clientState,
			pending,
			waitForLedger,
		)
	}()
	return nil
}

// chainsyncServerAwaitNext is the post-AwaitReply waiter. It runs as its own
// goroutine once the server has parked the peer in MustReply, and either serves
// the block the iterator eventually yields or drops the transport. pending is
// a result already taken from the iterator and held for the ledger; when it is
// nil the waiter reads the iterator. With waitForLedger set a roll-forward is
// served only once the ledger has applied it (see chainsyncServerRequestNext).
func (o *Ouroboros) chainsyncServerAwaitNext(
	ctx ochainsync.CallbackContext,
	conn managedConnection,
	clientState *chainsync.ChainsyncClientState,
	pending *chain.ChainIteratorResult,
	waitForLedger bool,
) {
	next := pending
	var nextErr error
	if next == nil {
		// Wait for next block in a separate goroutine so we can
		// also monitor the connection for errors. This avoids
		// leaking the monitor goroutine when Next returns first.
		done := make(chan struct{})
		go func() {
			defer close(done)
			next, nextErr = clientState.ChainIter.Next(true)
		}()
		select {
		case <-done:
			// Iterator returned
		case <-conn.Done():
			clientState.ChainIter.Cancel()
			o.closeAbandonedChainsyncServerConn(ctx, conn)
			return
		}
	}
	if nextErr == nil && next != nil && waitForLedger &&
		o.chainsyncServerAheadOfLedger(next) &&
		!o.chainsyncServerMayPipeline(ctx, next) {
		waitCtx, cancel := context.WithCancel(context.Background())
		applied := make(chan error, 1)
		go func() {
			applied <- o.ledgerState.AwaitAppliedSlot(waitCtx, next.Point.Slot)
		}()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-conn.Done():
				cancel()
				o.closeAbandonedChainsyncServerConn(ctx, conn)
				return
			case <-ticker.C:
				if clientState.ChainIter.HasPendingRollback() {
					cancel()
					next, nextErr = clientState.ChainIter.Next(false)
					o.chainsyncServerServeAwaited(ctx, conn, next, nextErr)
					return
				}
				if !o.chainsyncServerAheadOfLedger(next) ||
					o.chainsyncServerMayPipeline(ctx, next) {
					cancel()
					o.chainsyncServerServeAwaited(ctx, conn, next, nextErr)
					return
				}
			case err := <-applied:
				if err != nil {
					cancel()
					o.closeAbandonedChainsyncServerConn(ctx, conn)
					return
				}
				if clientState.ChainIter.HasPendingRollback() {
					cancel()
					next, nextErr = clientState.ChainIter.Next(false)
					o.chainsyncServerServeAwaited(ctx, conn, next, nextErr)
					return
				}
				appliedTip := o.ledgerTip().Point
				if appliedTip.Slot > next.Point.Slot &&
					o.chainsyncServerAppliedTipRolledBack(appliedTip) {
					continue
				}
				if appliedTip.Slot == next.Point.Slot &&
					!bytes.Equal(appliedTip.Hash, next.Point.Hash) {
					isParent, err := o.chainsyncServerAppliedParent(
						appliedTip,
						next.Point,
					)
					if err != nil {
						// applied has fired and will not fire again, so
						// retrying here would park the peer until a rollback
						// that a same-chain tip never produces.
						cancel()
						o.closeChainsyncServerConn(
							conn,
							ctx.ConnectionId.String(),
							fmt.Errorf("resolve applied tip parent: %w", err),
						)
						return
					}
					if !isParent {
						// A different block reached the same slot. Wait for
						// the iterator's rollback event and serve that instead.
						continue
					}
				}
				cancel()
				o.chainsyncServerServeAwaited(ctx, conn, next, nextErr)
				return
			}
		}
	}
	o.chainsyncServerServeAwaited(ctx, conn, next, nextErr)
}

// chainsyncServerAppliedParent reports whether next is the parent of the
// applied tip. A Byron epoch-boundary block shares its slot with the block
// after it, so the ledger can apply both before the waiter wakes and leave a
// tip at next's slot with a different hash. That is not a fork: no rollback
// will follow, and treating it as one parks the client indefinitely.
func (o *Ouroboros) chainsyncServerAppliedParent(
	appliedTip ocommon.Point,
	next ocommon.Point,
) (bool, error) {
	// Origin has no stored block or parent. A slot-zero block can already
	// be in the iterator while the ledger still publishes origin.
	if appliedTip.Slot == 0 && len(appliedTip.Hash) == 0 {
		return false, nil
	}
	block, err := o.ledgerState.Chain().BlockByPoint(
		context.Background(),
		appliedTip,
		nil,
	)
	if err != nil {
		return false, err
	}
	return bytes.Equal(block.PrevHash, next.Hash), nil
}

// closeAbandonedChainsyncServerConn drops the transport when the connection is
// torn down while the waiter holds the peer in MustReply. Abandoning the wait
// leaves the peer parked with the server holding agency, so the transport has
// to be dropped: nothing else unparks it. See closeChainsyncServerConn. The
// connection manager has already consumed the connection's error, so the
// close is idempotent.
func (o *Ouroboros) closeAbandonedChainsyncServerConn(
	ctx ochainsync.CallbackContext,
	conn managedConnection,
) {
	closeReason := error(errChainsyncAwaitConnectionClosed)
	if closeErr, ok := conn.(interface{ CloseError() error }); ok {
		if actualErr := closeErr.CloseError(); actualErr != nil {
			closeReason = fmt.Errorf(
				"%w: %w",
				errChainsyncAwaitConnectionClosed,
				actualErr,
			)
		}
	}
	o.closeChainsyncServerConn(
		conn,
		ctx.ConnectionId.String(),
		fmt.Errorf(
			"connection torn down while peer awaited a reply: %w",
			closeReason,
		),
	)
}

// errChainsyncAwaitConnectionClosed is the reason logged when the connection
// is torn down while the waiter is parked.
var errChainsyncAwaitConnectionClosed = errors.New("connection closed")

var errChainsyncCandidateRejected = errors.New(
	"chain selection rejected peer tip",
)

// chainsyncServerServeAwaited delivers the chain iterator result that resolved
// a post-AwaitReply wait, or drops the transport when there is nothing to
// deliver.
//
// Once MsgAwaitReply is on the wire the server holds agency in MustReply. A
// peer parked there cannot make progress and cannot detect abandonment except
// through gouroboros' randomized MustReply timer (135-269s), after which it
// tears the connection down, reconnects, re-intersects, receives one
// MsgRollBackward and parks again -- a stable loop that keeps a node pinned
// behind a healthy upstream with no ERROR logged on either side. So every path
// out of here either sends a reply or closes the connection; returning
// silently is not a third option.
func (o *Ouroboros) chainsyncServerServeAwaited(
	ctx ochainsync.CallbackContext,
	conn io.Closer,
	next *chain.ChainIteratorResult,
	nextErr error,
) {
	if nextErr == nil {
		o.recordServedActivity(ctx.ConnectionId)
	}
	if nextErr != nil {
		if errors.Is(nextErr, context.Canceled) {
			// The only cancellations of a server client's iterator come from
			// chainsync.State.RemoveClient (driven by connection-closed
			// handling) and from the error-channel exit above, both of which
			// have already dropped the transport. There is no parked peer left
			// to unpark, so this stays a quiet, expected unwind.
			o.config.Logger.Debug(
				"chainsync server: await unwound by connection teardown",
				"connection_id", ctx.ConnectionId.String(),
			)
			return
		}
		o.closeChainsyncServerConn(
			conn,
			ctx.ConnectionId.String(),
			fmt.Errorf(
				"chain iterator failed while peer awaited a reply: %w",
				nextErr,
			),
		)
		return
	}
	if next == nil {
		// Defensive: ChainIterator.Next maps an empty non-error result to
		// ErrIteratorChainTip, so this is not reachable through the real
		// iterator. Should it ever become reachable, dropping the transport is
		// still the only way to release the parked peer.
		o.closeChainsyncServerConn(
			conn,
			ctx.ConnectionId.String(),
			errors.New(
				"chain iterator returned no block while peer awaited a reply",
			),
		)
		return
	}
	tip := o.refreshTip(next)
	if next.Rollback {
		o.settleTentative()
		sendSpan := startChainsyncSend(
			o.tracingContext(), ctx, next.Point, nil, tip, true,
		)
		err := ctx.Server.RollBackward(
			next.Point,
			tip,
		)
		endSend(sendSpan, err)
		if err != nil {
			o.reportChainsyncServerAsyncError(
				conn,
				ctx.ConnectionId.String(),
				"RollBackward",
				err,
			)
		}
		return
	}
	blockCbor, blockErr := o.chainsyncServerBlockCbor(ctx, next.Block)
	if blockErr != nil {
		// Do not RollForward an incomplete CertRB. This runs after the
		// callback returned AwaitReply, so actively close the transport
		// (an error-channel send alone does not) to unpark the client
		// from AwaitReply so it reconnects and retries the point once
		// the endorser closure is available.
		o.closeChainsyncServerConn(
			conn,
			ctx.ConnectionId.String(),
			blockErr,
		)
		return
	}
	sendSpan := startChainsyncSend(
		o.tracingContext(), ctx, next.Point, &next.Block, tip, true,
	)
	err := ctx.Server.RollForward(
		next.Block.Type,
		blockCbor,
		tip,
	)
	endSend(sendSpan, err)
	if err != nil {
		o.reportChainsyncServerAsyncError(
			conn,
			ctx.ConnectionId.String(),
			"RollForward",
			err,
		)
	}
}

func (o *Ouroboros) reportChainsyncServerAsyncError(
	conn io.Closer,
	connectionID string,
	operation string,
	err error,
) {
	if errors.Is(err, context.Canceled) {
		return
	}
	o.config.Logger.Error(
		"chainsync server: async send failed",
		"connection_id", connectionID,
		"operation", operation,
		"error", err,
	)
	if closeErr := conn.Close(); closeErr != nil {
		o.config.Logger.Debug(
			"chainsync server: failed to close connection after async send error",
			"connection_id",
			connectionID,
			"operation",
			operation,
			"error",
			closeErr,
		)
	}
}

// closeChainsyncServerConn tears down the connection after the async serving
// goroutine declines to serve a block (e.g. a certifying ranking block whose
// endorser closure did not resolve). This runs after the RequestNext callback
// has already returned AwaitReply, so gouroboros cannot propagate the error
// through the callback-owned teardown path the synchronous path relies on. A
// direct Close tears down the bearer so the client reconnects and retries the
// point. It also closes the gouroboros-owned error channel, which wakes the
// connmanager watcher without racing a Dingo send against channel closure.
func (o *Ouroboros) closeChainsyncServerConn(
	conn io.Closer,
	connectionID string,
	err error,
) {
	o.config.Logger.Warn(
		"chainsync server: closing connection to force client retry",
		"connection_id", connectionID,
		"error", err,
	)
	if closeErr := conn.Close(); closeErr != nil {
		o.config.Logger.Debug(
			"chainsync server: connection close failed",
			"connection_id", connectionID,
			"error", closeErr,
		)
	}
}

func (o *Ouroboros) chainsyncClientRollBackward(
	ctx ochainsync.CallbackContext,
	point ocommon.Point,
	tip ochainsync.Tip,
) (err error) {
	lock := o.chainsyncCallbackLock(ctx.ConnectionId)
	lock.RLock()
	defer lock.RUnlock()
	if o.chainsyncCursorCondemned(ctx) {
		return nil
	}
	var clientSession chainsync.ClientSessionToken
	if o.chainsyncState != nil {
		clientSession = o.chainsyncState.ClientSession(ctx.ConnectionId)
	}
	// The peer's protocol cursor moves whether or not the rollback is tracked
	// below, so a withheld header can no longer stand in for it.
	o.invalidateDeferredHeaderResolution(ctx.ConnectionId)
	// The delivered history outlives admission, so an observer that is not
	// ingress-eligible must still lose the frontier the rollback abandoned
	// before promotion can let it corroborate a candidate.
	if o.config.ChainsyncRecordDeliveredPeerRollback != nil {
		o.config.ChainsyncRecordDeliveredPeerRollback(
			chainselection.PeerRollbackEvent{
				ConnectionId: ctx.ConnectionId,
				Point:        point,
				Tip:          tip,
			},
		)
	}
	if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
		return ochainsync.ErrStopSyncProcess
	}
	if o.chainsyncState != nil {
		o.chainsyncState.RecordClientProtocolPoint(
			ctx.ConnectionId, clientSession, point,
		)
		o.maybeRecordVerifiedClientPoint(
			ctx.ConnectionId, clientSession, point,
		)
	}
	o.clearObserverHeaderGapAtRollback(ctx.ConnectionId, clientSession, point)
	if !o.reconcileChainsyncIngressAdmission(
		ctx.ConnectionId,
		o.chainsyncIngressDesired(ctx.ConnectionId, tip),
	) {
		return nil
	}
	if o.chainsyncState != nil && !o.chainsyncState.UpdateClientRollback(
		ctx.ConnectionId, point, tip,
	) {
		return nil
	}
	// Observe the rollback for chain selection FIRST — it trims the peer's
	// observed frontier (ApplyRollback), which can change its corroboration
	// status and registers an untracked peer's tip, so the apply gate below
	// must reflect it. If the hook handles it synchronously (Genesis selection
	// mode), skip the async publish to avoid a double update; otherwise publish
	// for the async subscriber. This mirrors the roll-forward
	// ChainsyncObservePeerTip ordering.
	rollbackEvent := chainselection.PeerRollbackEvent{
		ConnectionId: ctx.ConnectionId,
		Point:        point,
		Tip:          tip,
	}
	observedSync := false
	if o.config.ChainsyncObservePeerRollback != nil {
		observedSync = o.config.ChainsyncObservePeerRollback(rollbackEvent)
	}
	if !observedSync {
		o.eventBus.Publish(
			chainselection.PeerRollbackEventType,
			event.NewEvent(
				chainselection.PeerRollbackEventType,
				rollbackEvent,
			),
		)
	}
	// Apply gate: withhold an uncorroborated peer's rollback from the ledger,
	// mirroring the roll-forward apply gate. The observation above ran first, so
	// this reflects the post-rollback corroboration state.
	if !o.shouldApplyChainsyncToLedger(ctx.ConnectionId) {
		o.config.Logger.Debug(
			"chainsync: rollback withheld (not apply eligible)",
			"component", "ouroboros",
			"slot", point.Slot,
			"connection_id", ctx.ConnectionId.String(),
		)
		return nil
	}
	// Generate event. This stream is ordering-critical: dropping a
	// rollback/header event can strand the ledger pipeline, so use blocking
	// delivery to apply backpressure instead of lossy buffer overflow.
	if err := o.eventBus.PublishBlocking(
		ledger.ChainsyncEventType,
		event.NewEvent(
			ledger.ChainsyncEventType,
			ledger.ChainsyncEvent{
				ConnectionId: ctx.ConnectionId,
				Rollback:     true,
				Point:        point,
				Tip:          tip,
			},
		),
	); err != nil {
		return fmt.Errorf("chainsync: publish rollback event: %w", err)
	}
	return nil
}

// maybeRecordVerifiedClientPoint records point, which session has just
// delivered or rolled back to, as shared with the local chain when that chain
// holds it. The retained delivered history is bounded, so once a peer has sent
// enough headers of a fork this node has not adopted, the record is all that
// still shows where the peer's chain meets the local one.
func (o *Ouroboros) maybeRecordVerifiedClientPoint(
	connId ouroboros.ConnectionId,
	session chainsync.ClientSessionToken,
	point ocommon.Point,
) {
	if o.chainsyncState == nil || o.ledgerState == nil ||
		len(point.Hash) == 0 {
		return
	}
	local := o.ledgerState.Chain()
	if local == nil {
		return
	}
	// A point above the local tip has no block to find, which spares a header
	// that extends the chain or a fork a storage read.
	if local.HoldsQueuedHeader(point) ||
		(point.Slot <= local.Tip().Point.Slot &&
			local.HoldsPoint(context.Background(), point)) {
		o.chainsyncState.RecordClientVerifiedPoint(connId, session, point)
	}
}

// clearObserverHeaderGapAtRollback only trusts origin or the exact applied
// tip. A slot-only comparison could clear a gap on a competing fork.
func (o *Ouroboros) clearObserverHeaderGapAtRollback(
	connId ouroboros.ConnectionId,
	session chainsync.ClientSessionToken,
	point ocommon.Point,
) {
	if o.chainsyncState == nil ||
		!o.chainsyncState.ClientObserverHeaderGap(connId) {
		return
	}
	safe := point.Slot == 0 && len(point.Hash) == 0
	if !safe && o.ledgerState != nil {
		applied := o.ledgerTip().Point
		safe = point.Slot == applied.Slot &&
			bytes.Equal(point.Hash, applied.Hash)
	}
	if !safe ||
		!o.chainsyncState.ClearClientObserverHeaderGap(connId, session) {
		return
	}
	o.cancelPendingIngressPromotionResync(connId)
}

// clearObserverHeaderGapAtAppliedExtension clears connId's observer gap when
// header is the direct child of the exact applied tip. The skipped observer
// headers are then ancestors already on the local chain, and the peer's cursor
// is anchored on it as after a rollback to that tip, so no fresh intersection
// is needed. The peer's delivered history is trimmed to the applied tip first,
// as a rollback there would. It reports whether a gap was cleared.
func (o *Ouroboros) clearObserverHeaderGapAtAppliedExtension(
	connId ouroboros.ConnectionId,
	session chainsync.ClientSessionToken,
	header gledger.BlockHeader,
	tip ochainsync.Tip,
) bool {
	if o.chainsyncState == nil || o.ledgerState == nil ||
		!o.chainsyncState.ClientObserverHeaderGap(connId) {
		return false
	}
	applied := o.ledgerTip()
	if len(applied.Point.Hash) == 0 ||
		header.BlockNumber() != applied.BlockNumber+1 ||
		header.SlotNumber() <= applied.Point.Slot {
		return false
	}
	prevHash := header.PrevHash()
	if !bytes.Equal(prevHash[:], applied.Point.Hash) {
		return false
	}
	if o.config.ChainsyncRecordDeliveredPeerRollback != nil {
		o.config.ChainsyncRecordDeliveredPeerRollback(
			chainselection.PeerRollbackEvent{
				ConnectionId: connId,
				Point:        applied.Point,
				Tip:          tip,
			},
		)
	}
	return o.chainsyncState.ClearClientObserverHeaderGap(connId, session)
}

func (o *Ouroboros) chainsyncLocalTipBlock() (uint64, uint64) {
	k := max(o.ledgerSecurityParam(), 0)
	return o.ledgerTip().BlockNumber, uint64(k)
}

// chainsyncCursorFarBehindLocalTip reports whether a header with the given
// block number trails the local tip by more than the security parameter while
// the peer's advertised tip does not. Only that shape is a stale cursor that
// re-intersecting can repair. A rollback or fork within k is ordinary, and a
// peer whose own tip is that far behind is merely lagging on the chain: it is
// kept attached and left unselected until it catches up. Without a ledger the
// answer is false.
//
// The rule only applies while chain selection has no best peer. During bulk
// sync a peer slower than the one feeding the ledger trails the applied tip
// by more than k while its advertised tip is ahead; it is merely lagging, and
// closing it would only churn connections. With no best peer there is no
// feeder to lag behind and nothing else advances the tip, so a stale cursor
// is the stall.
func (o *Ouroboros) chainsyncCursorFarBehindLocalTip(
	headerBlockNumber uint64,
	peerTipBlockNumber uint64,
) bool {
	if o.chainLedger == nil {
		return false
	}
	if hasBestPeer := o.config.ChainsyncHasBestPeer; hasBestPeer != nil &&
		hasBestPeer() {
		return false
	}
	tipBlock, k := o.chainsyncLocalTipBlock()
	farBehind := func(blockNumber uint64) bool {
		return tipBlock > blockNumber && tipBlock-blockNumber > k
	}
	return farBehind(headerBlockNumber) && !farBehind(peerTipBlockNumber)
}

// headerAtOrBelowLocalTip reports whether a header with the given block number
// is not above the applied local tip. A Byron epoch boundary block carries its
// predecessor's block number, so one numbered as the tip follows it and is
// above it. Without a ledger the answer is false.
func (o *Ouroboros) headerAtOrBelowLocalTip(header gledger.BlockHeader) bool {
	if o.chainLedger == nil {
		return false
	}
	tipBlock, _ := o.chainsyncLocalTipBlock()
	// Origin and the first applied block both have block number zero. Only
	// a nonempty applied point can make the first header historical.
	if tipBlock == 0 && (o.ledgerState == nil ||
		len(o.ledgerTip().Point.Hash) == 0) {
		return false
	}
	if _, boundary := header.(*byron.ByronEpochBoundaryBlockHeader); boundary {
		return header.BlockNumber() < tipBlock
	}
	return header.BlockNumber() <= tipBlock
}

// peerTipBelowLocalTip reports whether a peer's reported tip is below the
// applied local tip, so its chain is shorter than one already applied and can
// never be selected. A tip equal to the local tip may still win the tiebreak.
// Without a ledger the answer is false.
func (o *Ouroboros) peerTipBelowLocalTip(tip ochainsync.Tip) bool {
	if o.chainLedger == nil {
		return false
	}
	tipBlock, _ := o.chainsyncLocalTipBlock()
	return tip.BlockNumber < tipBlock
}

// promotedObserverAboveLocalTip reports whether a header delivered to a
// just-promoted observer is more than one block above the applied local tip,
// so the connection's frontier would start above the block after the tip.
func (o *Ouroboros) promotedObserverAboveLocalTip(
	headerBlockNumber uint64,
) bool {
	if o.chainLedger == nil {
		return false
	}
	tipBlock, _ := o.chainsyncLocalTipBlock()
	return headerBlockNumber > tipBlock &&
		headerBlockNumber-tipBlock > 1
}

// claimBehindTipRecycle reports whether a behind-local-tip recycle may be
// requested at now, and records it when so. It admits one recycle per
// chainsyncBehindTipRecycleCooldown across all connections.
func (o *Ouroboros) claimBehindTipRecycle(now time.Time) bool {
	o.behindTipRecycleMu.Lock()
	defer o.behindTipRecycleMu.Unlock()
	if !o.behindTipRecycleAt.IsZero() &&
		now.Sub(o.behindTipRecycleAt) < chainsyncBehindTipRecycleCooldown {
		return false
	}
	o.behindTipRecycleAt = now
	return true
}

// releaseBehindTipRecycle returns the window taken by claimBehindTipRecycle at
// now when no recycle was scheduled for it. No other claim can land inside an
// open window, so the previous claim had already lapsed and clearing is exact.
func (o *Ouroboros) releaseBehindTipRecycle(now time.Time) {
	o.behindTipRecycleMu.Lock()
	defer o.behindTipRecycleMu.Unlock()
	if o.behindTipRecycleAt.Equal(now) {
		o.behindTipRecycleAt = time.Time{}
	}
}

// claimPromotedAheadRecycle reports whether a promoted-observer re-sync may be
// requested at now, and records it when so. It admits one per
// chainsyncPromotedAheadRecycleCooldown across all connections.
func (o *Ouroboros) claimPromotedAheadRecycle(now time.Time) bool {
	o.promotedAheadRecycleMu.Lock()
	defer o.promotedAheadRecycleMu.Unlock()
	if !o.promotedAheadRecycleAt.IsZero() &&
		now.Sub(o.promotedAheadRecycleAt) <
			chainsyncPromotedAheadRecycleCooldown {
		return false
	}
	o.promotedAheadRecycleAt = now
	return true
}

// releasePromotedAheadRecycle returns the window taken by
// claimPromotedAheadRecycle at now when no re-sync was scheduled for it.
func (o *Ouroboros) releasePromotedAheadRecycle(now time.Time) {
	o.promotedAheadRecycleMu.Lock()
	defer o.promotedAheadRecycleMu.Unlock()
	if o.promotedAheadRecycleAt.Equal(now) {
		o.promotedAheadRecycleAt = time.Time{}
	}
}

// chainsyncHeaderSlotOrderError returns a chain.SlotNotAfterParentError when
// header names the point session stands at, its previous roll-forward header
// or the point it rolled back to, as its parent without following it in slot
// order. Checking after a rollback as well matters: a peer may roll back to
// the point it already stands at before every header.
func (o *Ouroboros) chainsyncHeaderSlotOrderError(
	connId ouroboros.ConnectionId,
	session chainsync.ClientSessionToken,
	header gledger.BlockHeader,
) error {
	parentHash, parent, ok := o.chainsyncState.ClientRollForwardParent(
		connId,
		session,
	)
	if !ok {
		return nil
	}
	prevHash := header.PrevHash()
	if !bytes.Equal(prevHash.Bytes(), parentHash) {
		return nil
	}
	slot := header.SlotNumber()
	if chain.SlotFollowsParent(
		header.Era().Id,
		chain.IsByronBoundaryHeader(header),
		slot,
		parent,
	) {
		return nil
	}
	return chain.NewSlotNotAfterParentError(
		header.Hash().String(),
		slot,
		parent.Slot,
	)
}

// rejectChainsyncHeader recycles the connection that delivered an invalid
// header and fails its chainsync client.
func (o *Ouroboros) rejectChainsyncHeader(
	connId ouroboros.ConnectionId,
	slot uint64,
	msg string,
	err error,
) {
	o.config.Logger.Warn(
		msg,
		"component", "ouroboros",
		"slot", slot,
		"connection_id", connId.String(),
		"error", err,
	)
	if o.eventBus != nil {
		o.eventBus.Publish(
			ledger.ConnectionRecycleRequestedEventType,
			event.NewEvent(
				ledger.ConnectionRecycleRequestedEventType,
				ledger.ConnectionRecycleRequestedEvent{
					ConnectionId: connId,
					Reason:       "header_verification_failure",
				},
			),
		)
	}
	if o.chainsyncState != nil {
		o.chainsyncState.MarkClientFailed(connId)
	}
}

func (o *Ouroboros) chainsyncClientRollForwardAt(
	ctx ochainsync.CallbackContext,
	blockType uint,
	blockData any,
	tip ochainsync.Tip,
	arrivalTime time.Time,
) error {
	lock := o.chainsyncCallbackLock(ctx.ConnectionId)
	lock.RLock()
	defer lock.RUnlock()
	return o.chainsyncClientRollForwardLocked(
		ctx, blockType, blockData, tip, arrivalTime, nil,
	)
}

// chainsyncClientRollForwardLocked admits one roll-forward header. The caller
// holds the connection's callback lock. redelivery is the parked header being
// admitted again, and nil for a header the peer has just sent.
func (o *Ouroboros) chainsyncClientRollForwardLocked(
	ctx ochainsync.CallbackContext,
	blockType uint,
	blockData any,
	tip ochainsync.Tip,
	arrivalTime time.Time,
	redelivery *withheldHeader,
) (err error) {
	switch v := blockData.(type) {
	case gledger.BlockHeader:
		if tracing.Complete() {
			tracing.ObserveHeader(o.tracingContext(), "block.header.decoded", v, time.Now(),
				attribute.String("peer.connection_id", ctx.ConnectionId.String()),
				tracing.Unsigned("protocol.session", tracing.ProtocolSession(ctx.Context())),
			)
		}
		if o.chainsyncCursorCondemned(ctx) {
			return nil
		}
		var clientSession chainsync.ClientSessionToken
		if o.chainsyncState != nil {
			clientSession = o.chainsyncState.ClientSession(ctx.ConnectionId)
		}
		cursorEpoch := o.chainsyncCursorEpoch(ctx.ConnectionId)
		if o.config.ChainsyncRecoverDeliveredPeerTip != nil && o.chainsyncState != nil {
			refreshCtx, cancelRefresh := chainsyncAdmissionContext(ctx)
			stopRefresh := o.startChainsyncEagernessRecovery(refreshCtx, ctx, clientSession)
			defer func() {
				cancelRefresh()
				stopRefresh()
			}()
		}
		// Every path that does not accept this header clears the
		// connection's accepted tip, so a later deferred header cannot count
		// as a linear extension of one that never reached the ledger queue.
		tipAccepted := false
		defer func() {
			if !tipAccepted {
				o.forgetAcceptedHeaderTip(ctx.ConnectionId)
			}
		}()
		if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
			return ochainsync.ErrStopSyncProcess
		}
		blockSlot := v.SlotNumber()
		blockHash := v.Hash().Bytes()
		// A header beyond the permitted clock skew ends the connection, so it
		// is refused before the session history, the idle-proof observer, or
		// anything else records it.
		skewSettled := true
		if o.chainsyncHeaderClockSkew != nil {
			skewCtx, cancelSkew := chainsyncAdmissionContext(ctx)
			var skewErr error
			skewSettled, skewErr = o.chainsyncHeaderClockSkew(skewCtx, ledger.ChainsyncEvent{
				ConnectionId: ctx.ConnectionId,
				ArrivalTime:  arrivalTime,
				Point:        ocommon.NewPoint(blockSlot, blockHash),
				Type:         blockType,
				BlockHeader:  v,
				Tip:          tip,
			})
			cancelSkew()
			if skewErr != nil {
				o.config.Logger.Warn(
					"chainsync: header exceeds permitted clock skew",
					"component", "ouroboros",
					"slot", blockSlot,
					"connection_id", ctx.ConnectionId.String(),
					"error", skewErr,
				)
				return fmt.Errorf("chainsync: future-header admission: %w", skewErr)
			}
		}
		if o.chainsyncState != nil {
			// Chain selection compares candidates by the block numbers their
			// delivered headers claim, so a header continuing the session
			// must also follow its parent's slot: otherwise one leader slot
			// signs a candidate of any length. Refused before any per-session
			// state records it.
			if slotErr := o.chainsyncHeaderSlotOrderError(
				ctx.ConnectionId,
				clientSession,
				v,
			); slotErr != nil {
				o.rejectChainsyncHeader(
					ctx.ConnectionId,
					blockSlot,
					"chainsync: recycling connection after header did not follow its parent's slot",
					slotErr,
				)
				return fmt.Errorf("chainsync: %w", slotErr)
			}
		}
		// A header whose slot the ledger cannot place yet may still turn out to
		// exceed the permitted skew once admission or the observer horizon wait
		// learns its onset, so it is recorded only after one of them clears it.
		// A redelivered header was recorded when the peer sent it.
		recordPending := redelivery == nil
		recordHeader := func() {
			if !recordPending {
				return
			}
			recordPending = false
			if o.chainsyncState != nil {
				o.chainsyncState.RecordClientRollForward(
					ctx.ConnectionId,
					clientSession,
					ocommon.NewPoint(blockSlot, blockHash),
					v.Era().Id,
					chain.IsByronBoundaryHeader(v),
					o.chainsyncHeaderHistoryLimit,
				)
				o.maybeRecordVerifiedClientPoint(
					ctx.ConnectionId,
					clientSession,
					ocommon.NewPoint(blockSlot, blockHash),
				)
			}
			if o.config.ChainsyncObserveRollForward != nil {
				o.config.ChainsyncObserveRollForward(
					ctx.ConnectionId,
					ocommon.NewPoint(blockSlot, blockHash),
				)
			}
		}
		if skewSettled {
			recordHeader()
		}
		defer o.csjObserveHeaderSent(ctx.ConnectionId)()
		_, span := tracing.StartHeader(
			o.tracingContext(),
			tracing.StageHeaderReceived,
			"block.header_received",
			v,
		)
		if span.IsRecording() {
			span.SetAttributes(
				attribute.String(
					"peer.connection_id",
					ctx.ConnectionId.String(),
				),
				tracing.Uint64("block.slot", blockSlot),
				tracing.Uint64("block.number", v.BlockNumber()),
				attribute.String("block.hash", hex.EncodeToString(blockHash)),
			)
		}
		defer func() { tracing.End(span, err) }()
		point := ocommon.NewPoint(blockSlot, blockHash)
		// Every peer header, ingress or observer, enters through this
		// callback, and everything downstream (observed history, candidate
		// chains, the chain selector, the ledger header queue) is fed from
		// it. A checkpoint mismatch is therefore refused here, before any
		// of that state is touched and independent of validation mode or
		// Mithril coverage.
		if o.chainsyncHeaderCheckpoint != nil {
			if cpErr := o.chainsyncHeaderCheckpoint(v); cpErr != nil {
				o.rejectChainsyncHeader(
					ctx.ConnectionId,
					blockSlot,
					"chainsync: recycling connection after header failed checkpoint",
					cpErr,
				)
				return fmt.Errorf(
					"chainsync: header failed checkpoint validation: %w",
					cpErr,
				)
			}
		}
		// Genesis Limit on Patience: the peer is charged up to the header's
		// network arrival, not for this node's decoding, admission waits,
		// verification, or ledger backpressure below. A header that clears
		// verification resumes the leak when the callback returns.
		patienceGrant := false
		patienceResume := false
		if o.chainsyncState != nil && redelivery == nil {
			o.chainsyncState.PatienceMessageArrived(
				ctx.ConnectionId,
				arrivalTime,
			)
			defer func() {
				if patienceGrant {
					o.chainsyncState.PatienceHeaderAccepted(
						ctx.ConnectionId,
						v.BlockNumber(),
						point.Slot == tip.Point.Slot &&
							bytes.Equal(point.Hash, tip.Point.Hash),
					)
				} else if patienceResume {
					o.chainsyncState.PatienceMessageProcessed(ctx.ConnectionId)
				}
			}()
		}
		// Extract VRF output from block header once for chain
		// selection tie-breaking (used in both dedup and normal
		// paths below).
		vrfOutput := praos.GetVRFOutput(v)
		praosView, _ := praos.GetPraosTiebreakerView(v)
		// Ingress eligibility is the sole gate for feeding the ledger
		// and chain selection. reconcileChainsyncIngressAdmission
		// defers to ChainsyncIngressEligible (peergov), which already
		// filters random inbound peers via chainSelectionEligible.
		// A full-duplex inbound from a configured upstream remains
		// eligible here, so the node doesn't stall when the relay
		// dials us first after a crash.
		wasObserver := false
		if o.chainsyncState != nil {
			wasObserver, _ = o.chainsyncState.ClientObservabilityOnly(
				ctx.ConnectionId,
			)
		}
		desiredEligible := o.chainsyncIngressDesired(ctx.ConnectionId, tip)
		// A promoted observer above the local tip is re-synced below, at most
		// one per window. While another one holds the window, promoting this
		// observer would only be undone, so it stays an observer; promoting
		// and demoting it on every header would publish an event pair each.
		var promotedAheadClaim time.Time
		defer func() {
			// A claim no re-sync consumed, because a wait below failed or
			// the connection stopped first, must not hold the window.
			if !promotedAheadClaim.IsZero() {
				o.releasePromotedAheadRecycle(promotedAheadClaim)
			}
		}()
		if desiredEligible && wasObserver &&
			o.promotedObserverAboveLocalTip(v.BlockNumber()) {
			if now := time.Now(); o.claimPromotedAheadRecycle(now) {
				promotedAheadClaim = now
			} else {
				desiredEligible = false
			}
		}
		ingressEligible := o.reconcileChainsyncIngressAdmission(
			ctx.ConnectionId,
			desiredEligible,
		)
		if !promotedAheadClaim.IsZero() && !ingressEligible {
			// Promotion failed, so no re-sync is due.
			o.releasePromotedAheadRecycle(promotedAheadClaim)
			promotedAheadClaim = time.Time{}
		}
		if !ingressEligible && o.observerDeliveriesUnused(tip) {
			return o.holdUnreadObserver(ctx, clientSession, tip)
		}
		observerDelivery := !ingressEligible
		patienceResume = ingressEligible
		// A promoting header that continues the local chain needs no fresh
		// intersection: the observer contributes from the tip. A header whose
		// parent is the exact applied tip resolves an observer gap the same
		// way a rollback to that tip does, so the connection is not closed
		// under the header (e.g. a local block producer's new block).
		// This runs before the header backpressure wait below, which can
		// outlast the promotion fallback timer armed just above.
		if ingressEligible && o.chainsyncState != nil {
			extendsApplied := o.clearObserverHeaderGapAtAppliedExtension(
				ctx.ConnectionId, clientSession, v, tip,
			)
			if (wasObserver || extendsApplied) &&
				!o.chainsyncState.ClientObserverHeaderGap(ctx.ConnectionId) {
				o.cancelPendingIngressPromotionResync(ctx.ConnectionId)
			}
		}
		if ingressEligible && o.chainsyncHeaderBackpressure != nil {
			admissionCtx, cancelAdmission := chainsyncAdmissionContext(ctx)
			defer cancelAdmission()
			admittedHeadroom := ledger.ChainsyncEventBufferSize + 1 +
				o.maxTrackedChainsyncClients()
			if err := o.chainsyncHeaderBackpressure(
				admissionCtx,
				admittedHeadroom,
			); err != nil {
				return fmt.Errorf("chainsync: await header capacity: %w", err)
			}
		}
		// Each wait below can span the start of a hold; re-check after it.
		if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
			return ochainsync.ErrStopSyncProcess
		}
		o.config.Logger.Debug(
			"chainsync: header received",
			"component", "ouroboros",
			"slot", blockSlot,
			"tip_slot", tip.Point.Slot,
			"connection_id", ctx.ConnectionId.String(),
			"ingress_eligible", ingressEligible,
		)
		chainsyncEvent := ledger.ChainsyncEvent{
			ConnectionId: ctx.ConnectionId,
			ArrivalTime:  arrivalTime,
			Point:        point,
			Type:         blockType,
			BlockHeader:  v,
			Tip:          tip,
		}
		// An ingress-eligible connection whose cursor trails the local tip by
		// more than k while its peer is near the tip can never contribute: the
		// ledger drops its headers as stale and chain selection skips the
		// peer, while the connection holds an eligible slot. This also covers
		// an observer promoted just above with a cursor left far behind.
		if ingressEligible && o.chainsyncCursorFarBehindLocalTip(
			v.BlockNumber(),
			tip.BlockNumber,
		) {
			// A connection with a due or fired re-intersection is already
			// being recycled, so its in-flight headers stay withheld. A
			// later-onset future-header timer is replaced by this immediate
			// recovery. When another connection owns the shared recycle
			// window, however, this header continues through verification and
			// observation: the cooldown limits re-intersections, not candidate
			// progress, and this may be a competing chain streaming forward
			// from its negotiated intersection.
			now := time.Now()
			if o.headerResyncDueOrFired(ctx.ConnectionId, now) {
				return nil
			}
			if o.claimBehindTipRecycle(now) {
				// The connection may already have left the connection manager,
				// or another schedule may have won. In either case no recovery
				// owns this header, so it continues through normal admission.
				if !o.scheduleHeaderResync(
					ctx.ConnectionId,
					now,
					event.ChainsyncResyncReasonBehindLocalTip,
				) {
					o.releaseBehindTipRecycle(now)
				} else {
					o.config.Logger.Debug(
						"chainsync: cursor far behind the local tip",
						"component", "ouroboros",
						"slot", blockSlot,
						"block_number", v.BlockNumber(),
						"peer_tip_block_number", tip.BlockNumber,
						"connection_id", ctx.ConnectionId.String(),
					)
					return nil
				}
			}
		}
		// Raw observer history does not seed an admitted candidate frontier.
		// Starting above the applied suffix would leave a gap that cannot
		// corroborate or deliver the next block, so replay from a safe local
		// intersection before admitting this promoted cursor.
		if !promotedAheadClaim.IsZero() {
			claimedAt := promotedAheadClaim
			promotedAheadClaim = time.Time{}
			if o.scheduleHeaderResync(
				ctx.ConnectionId,
				claimedAt,
				event.ChainsyncResyncReasonPromotedObserverAhead,
			) {
				return nil
			}
			o.releasePromotedAheadRecycle(claimedAt)
		}
		// A header past the peer-relative bound or the applied catch-up
		// ceiling only because the ledger lags is not a peer fault, and
		// rejecting it closes the connection while staging it pending would
		// drop it from the connection's observed ancestry.
		// Wait on this connection's callback, before anything is recorded or
		// published, so the header is then processed in full.
		if ingressEligible && o.config.ChainsyncAwaitCatchUpBand != nil {
			if err := o.awaitCatchUpBand(ctx, v, point); err != nil {
				return err
			}
			if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
				return ochainsync.ErrStopSyncProcess
			}
		}
		// Enforce the future-header boundary on this peer's protocol callback,
		// before any observed-tip, cursor, dedup, or ledger mutation. A
		// permitted wait therefore blocks only this peer and never the shared
		// ledger ChainSync dispatch mutex/goroutine.
		if ingressEligible && o.chainsyncHeaderAdmission != nil {
			admitted, err := o.admitChainsyncHeader(ctx, chainsyncEvent)
			if err != nil || !admitted {
				return err
			}
			recordHeader()
			if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
				return ochainsync.ErrStopSyncProcess
			}
		}
		// An observer is not held by the waits above, so without this it
		// would read headers to the peer tip while the ledger cannot forecast
		// them, authenticating and retaining each one. Park it at the horizon
		// like an ingress connection; its delivered history is kept.
		if !ingressEligible && o.chainsyncObserverHorizonWait != nil {
			if err := o.awaitObserverHorizon(ctx, chainsyncEvent); err != nil {
				if errors.Is(err, errObserverPromoted) {
					return o.dropPromotedObserverHeader(ctx, clientSession, tip)
				}
				return err
			}
			recordHeader()
			if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
				return ochainsync.ErrStopSyncProcess
			}
		}
		// Neither wait ran for this connection, so nothing has cleared the
		// header yet.
		recordHeader()
		// Verify header crypto (VRF/KES and, once local state has caught up,
		// leader eligibility) before this header is allowed to influence
		// Genesis chain-selection density or corroboration. Without this
		// gate, an untrusted peer-reported header could steer fork selection
		// using data that has not passed the same checks as the applied
		// chain. This runs for every ingress-eligible peer, not
		// only the one currently apply-eligible: a competing candidate's
		// headers never reach the ledger's own chainsync header-queue
		// verification, since that only runs for headers actually applied.
		//
		// Verification is skipped only for a block an imported Mithril
		// snapshot certified, identified by point; a coarse bulk
		// historical/catch-up loading toggle no longer exempts it, so a
		// Mithril-restored bootstrap is unaffected but ordinary fast sync is
		// not. A deferred result (local state has not caught up to this
		// header's slot yet) does not penalize the peer and keeps the header out
		// of observed history. A deferred header that extends the local chain
		// still reaches the selector and the ledger queue (see
		// deferredHeaderExtendsLocalChain); any other is withheld from both,
		// and once an applied ledger update makes its validation context
		// advance, a fresh intersection replays the peer's linked suffix
		// through this verifier. A header past the forecast horizon cannot
		// reach blockfetch yet and is re-intersected separately. A header whose
		// fork ancestry cannot be authenticated is also excluded from
		// observation; a header above the applied tip re-intersects the
		// connection from the local chain once per connection and applied tip
		// (recoverWithheldHeaderAncestry).
		// A definite crypto/eligibility failure excludes the header and
		// recycles the connection.
		selectionEligible := ingressEligible
		withheldAncestry := false
		deferredVerification := false
		transientVerification := false
		withheld := redelivery
		if withheld == nil {
			withheld = &withheldHeader{
				ctx:       ctx,
				blockType: blockType,
				header:    v,
				arrival:   arrivalTime,
			}
		}
		shouldVerifyHeader := o.ledgerState != nil &&
			o.ledgerState.ShouldVerifyChainSelectionHeaderCrypto(point)
		deliveryVerified := !shouldVerifyHeader
		verificationAttempted := false
		var verificationTipBaseline ochainsync.Tip
		if ingressEligible && shouldVerifyHeader {
			verificationAttempted = true
			// One wait budget covers both verifications below, so a header
			// re-admitted past the forecast horizon cannot double it.
			// The wait holds a goroutine watching the connection until
			// released; the defer covers re-admission returning early.
			var deferredWait deferredVerificationWait
			defer deferredWait.close()
			verificationGeneration, verifyErr := o.verifyHeaderAwaitingLedger(
				ctx,
				v,
				&verificationTipBaseline,
				&deferredWait,
			)
			if errors.Is(verifyErr, ledger.ErrHeaderBeyondForecastHorizon) &&
				o.chainsyncHeaderAdmission != nil {
				// Admission waited for the horizon, so it has since moved
				// back (a ledger rollback). Wait for it once more.
				admitted, err := o.admitChainsyncHeader(ctx, chainsyncEvent)
				if err != nil || !admitted {
					return err
				}
				if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
					return ochainsync.ErrStopSyncProcess
				}
				verificationGeneration, verifyErr = o.verifyHeaderAwaitingLedger(
					ctx,
					v,
					&verificationTipBaseline,
					&deferredWait,
				)
			}
			deferredWait.close()
			if verifyErr == nil {
				chainsyncEvent.HeaderCryptoVerificationGeneration = verificationGeneration
				deliveryVerified = true
			}
			if errors.Is(verifyErr, ledger.ErrHeaderBeyondForecastHorizon) {
				// The header cannot be validated yet, so it must not extend
				// this peer's candidate or reach blockfetch. Withhold it
				// without penalty and re-intersect, which re-delivers it
				// through admission.
				o.config.Logger.Debug(
					"chainsync: header past the forecast horizon withheld from chain selection",
					"component", "ouroboros",
					"slot", blockSlot,
					"connection_id", ctx.ConnectionId.String(),
				)
				o.scheduleFutureHeaderResync(ctx.ConnectionId, time.Now())
				return nil
			}
			if verifyErr != nil {
				if ledger.IsHeaderVerificationWithheld(verifyErr) {
					selectionEligible = false
					withheldAncestry = true
				} else if ledger.IsHeaderVerificationDeferred(verifyErr) {
					selectionEligible = false
					deferredVerification = true
					transientVerification = ledger.IsHeaderVerificationContextTransient(verifyErr)
					o.config.Logger.Debug(
						"chainsync: header producer authorization deferred",
						"component", "ouroboros",
						"slot", blockSlot,
						"connection_id", ctx.ConnectionId.String(),
						"error", verifyErr,
					)
				} else {
					selectionEligible = false
					patienceResume = false
					o.config.Logger.Warn(
						"chainsync: excluding header from chain selection after verification failure",
						"component", "ouroboros",
						"slot", blockSlot,
						"connection_id", ctx.ConnectionId.String(),
						"error", verifyErr,
					)
					o.denyForeignGenesisPeer(ctx.ConnectionId, verifyErr)
					o.eventBus.Publish(
						ledger.ConnectionRecycleRequestedEventType,
						event.NewEvent(
							ledger.ConnectionRecycleRequestedEventType,
							ledger.ConnectionRecycleRequestedEvent{
								ConnectionId: ctx.ConnectionId,
								Reason:       "header_verification_failure",
							},
						),
					)
					if o.chainsyncState != nil {
						o.chainsyncState.MarkClientFailed(ctx.ConnectionId)
					}
					ingressEligible = false
				}
			}
		}
		// Observer deliveries may become corroboration evidence after promotion,
		// so they need the same producer authentication as ingress candidates.
		if !verificationAttempted && !deliveryVerified &&
			(o.config.ChainsyncRecordDeliveredPeerTip != nil || o.config.ChainsyncRecoverDeliveredPeerTip != nil) {
			if o.chainsyncState != nil {
				client := o.chainsyncState.GetTrackedClient(ctx.ConnectionId)
				if client != nil && client.Status == chainsync.ClientStatusFailed {
					patienceResume = false
					return nil
				}
			}
			verificationGeneration, verifyErr := o.ledgerState.ValidatePeerChainSelectionHeaderCryptoWithGeneration(
				ctx.ConnectionId,
				v,
			)
			if verifyErr == nil {
				chainsyncEvent.HeaderCryptoVerificationGeneration = verificationGeneration
				deliveryVerified = true
			}
			if verifyErr != nil &&
				!ledger.IsHeaderVerificationDeferred(verifyErr) &&
				!ledger.IsHeaderVerificationWithheld(verifyErr) &&
				!errors.Is(verifyErr, ledger.ErrHeaderBeyondForecastHorizon) {
				patienceResume = false
				o.config.Logger.Warn(
					"chainsync: recycling connection after observer header verification failure",
					"component", "ouroboros",
					"slot", blockSlot,
					"connection_id", ctx.ConnectionId.String(),
					"error", verifyErr,
				)
				o.denyForeignGenesisPeer(ctx.ConnectionId, verifyErr)
				o.eventBus.Publish(
					ledger.ConnectionRecycleRequestedEventType,
					event.NewEvent(
						ledger.ConnectionRecycleRequestedEventType,
						ledger.ConnectionRecycleRequestedEvent{
							ConnectionId: ctx.ConnectionId,
							Reason:       "header_verification_failure",
						},
					),
				)
				if o.chainsyncState != nil {
					o.chainsyncState.MarkClientFailed(ctx.ConnectionId)
				}
				return nil
			}
			if o.chainsyncState != nil && (verifyErr == nil ||
				ledger.IsHeaderVerificationDeferred(verifyErr) ||
				ledger.IsHeaderVerificationWithheld(verifyErr)) {
				// Delivery authentication does not admit an observer header.
				// Keep its raw ancestry unstamped so a linked child can be
				// authenticated without trusting this header on promotion.
				o.chainsyncState.RecordObservedHeaderForSession(
					clientSession,
					chainsync.ObservedHeader{
						ConnectionId: ctx.ConnectionId,
						Point:        point,
						BlockHeader:  v,
						ArrivalTime:  arrivalTime,
						Tip:          tip,
						BlockNumber:  v.BlockNumber(),
						Type:         blockType,
					},
				)
			}
		}
		extendsLocalChain := ingressEligible &&
			o.deferredHeaderExtendsLocalChain(ctx.ConnectionId, v)
		if deferredVerification {
			if ingressEligible && o.chainsyncState != nil {
				// Keep bounded raw ancestry only; ledger validation checks the
				// complete linked path before it can affect candidate selection.
				o.chainsyncState.RecordObservedHeader(
					chainsync.ObservedHeader{
						ConnectionId: ctx.ConnectionId,
						Point:        point,
						BlockHeader:  v,
						ArrivalTime:  arrivalTime,
						Tip:          tip,
						BlockNumber:  v.BlockNumber(),
						Type:         blockType,
					},
				)
			}
			if !extendsLocalChain || transientVerification {
				// Do not advance peer cursors, dedup state, or publish to
				// selector/ledger until this header passes strict verification.
				o.parkDeferredHeader(
					ctx.ConnectionId,
					verificationTipBaseline,
					point,
					tip,
					false,
					withheld,
				)
				o.updateChainsyncMetrics(ctx.ConnectionId, tip)
				return nil
			}
			// A linear extension cannot steer selection toward a competing
			// fork, and the selector must keep following the peer that is
			// feeding the queue or apply eligibility stalls for as long as
			// the ledger is behind the header's epoch.
			selectionEligible = true
		}
		// Observe the tip for chain selection FIRST, so the apply-eligibility
		// decision below reflects this header. Only ingress-eligible peers are
		// observed; random inbound peers reporting ephemeral tips are filtered
		// by peergov and skipped here.
		observedTip := ochainsync.Tip{
			Point:       point,
			BlockNumber: v.BlockNumber(),
		}
		update := chainselection.PeerTipUpdateEvent{
			ConnectionId: ctx.ConnectionId,
			Tip:          tip,
			ObservedTip:  observedTip,
			HeaderCryptoVerificationGeneration: chainsyncEvent.
				HeaderCryptoVerificationGeneration,
			ObservedPrevHash: v.PrevHash().Bytes(),
			ObservedBoundary: blockType == gledger.BlockTypeByronEbb,
		}
		if deliveryVerified && o.config.ChainsyncRecordDeliveredPeerTip != nil {
			o.config.ChainsyncRecordDeliveredPeerTip(update)
		}
		if deliveryVerified && o.chainsyncState != nil {
			o.chainsyncState.RecordAuthenticatedDeliveryForSession(clientSession, chainsync.ObservedHeader{
				ConnectionId: ctx.ConnectionId, BlockHeader: v, ArrivalTime: arrivalTime,
				Point: point, Tip: tip, BlockNumber: v.BlockNumber(), Type: blockType,
				HeaderCryptoVerificationGeneration: chainsyncEvent.HeaderCryptoVerificationGeneration,
			})
		}
		sessionCurrent := func() bool {
			return o.chainsyncState == nil ||
				o.chainsyncState.ClientSession(ctx.ConnectionId) == clientSession
		}
		if deliveryVerified && o.config.ChainsyncRecoverDeliveredPeerTip != nil {
			recoveryCtx, cancelRecovery := chainsyncAdmissionContext(ctx)
			o.config.ChainsyncRecoverDeliveredPeerTip(recoveryCtx, ctx, update, v, sessionCurrent)
			cancelRecovery()
		}
		var peerTipUpdate *chainselection.PeerTipUpdateEvent
		if selectionEligible {
			update.AdmissionID = o.chainsyncAdmissionSequence.Add(1)
			update.VRFOutput = vrfOutput
			update.PraosView = praosView
			disposition := chainselection.PeerTipUpdateUnhandled
			if o.config.ChainsyncObservePeerTip != nil {
				var observeErr error
				disposition, observeErr = o.observeChainsyncPeerTip(ctx, &chainsyncEvent, &update, clientSession, &verificationTipBaseline)
				if observeErr != nil {
					return observeErr
				}
			}
			switch disposition {
			case chainselection.PeerTipUpdateUnhandled:
				if o.config.ChainsyncResolvePeerTip != nil {
					ingressEligible = false
					break
				}
				peerTipUpdate = &update
				o.eventBus.Publish(
					chainselection.PeerTipUpdateEventType,
					event.NewEvent(chainselection.PeerTipUpdateEventType, update),
				)
			case chainselection.PeerTipUpdatePending:
				ingressEligible = false
			case chainselection.PeerTipUpdateAccepted:
				peerTipUpdate = &update
			case chainselection.PeerTipUpdateRejected:
				return errChainsyncCandidateRejected
			case chainselection.PeerTipUpdateDeferred:
				o.parkDeferredHeader(ctx.ConnectionId, verificationTipBaseline, point, tip, false, withheld)
				o.updateChainsyncMetrics(ctx.ConnectionId, tip)
				return nil
			default:
				return fmt.Errorf("invalid peer tip disposition: %d", disposition)
			}
		}
		// Limit on Eagerness: the tip was observed above, so the limit already
		// accounts for this header. Wait before the apply gate, which admits a
		// header the limit vouches for, and before recording cross-peer dedup
		// state: if the connection closes while held, another peer must still
		// be able to deliver the same header to the ledger. Ingress that is
		// not corroborated in lockstep also advances observed history, so it
		// must not run past the shared overlap.
		if selectionEligible && ingressEligible && o.config.ChainsyncAwaitEagerness != nil {
			var appliedTip func() ochainsync.Tip
			if o.ledgerState != nil {
				appliedTip = o.ledgerTip
			}
			admissionCtx, cancelAdmission := chainsyncAdmissionContext(ctx)
			waitCtx, cancelWait := context.WithTimeout(
				admissionCtx,
				o.eagernessWaitTimeout,
			)
			err := o.config.ChainsyncAwaitEagerness(
				waitCtx,
				ctx.ConnectionId,
				v.BlockNumber(),
				appliedTip,
			)
			waitExpired := errors.Is(err, context.DeadlineExceeded) &&
				admissionCtx.Err() == nil
			cancelWait()
			cancelAdmission()
			if waitExpired {
				// A callback parked past the protocol's reply timers would
				// tear the connection down. The header is still past the
				// limit, so it is not queued; re-intersecting from the local
				// chain redelivers it and keeps this peer's observed history
				// from advancing beyond the limit meanwhile.
				tipAccepted = false
				o.config.Logger.Debug(
					"chainsync: eagerness wait expired",
					"component", "ouroboros",
					"slot", blockSlot,
					"block_number", v.BlockNumber(),
					"connection_id", ctx.ConnectionId.String(),
				)
				o.scheduleHeaderResync(
					ctx.ConnectionId,
					time.Now(),
					event.ChainsyncResyncReasonEagernessWaitExpired,
				)
				return nil
			}
			if err != nil {
				// The header never reaches the ledger queue.
				tipAccepted = false
				return fmt.Errorf("wait for eagerness limit: %w", err)
			}
			if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
				// Dropped by the held-ingress check, so never queued.
				tipAccepted = false
				return ochainsync.ErrStopSyncProcess
			}
		}
		// Apply-eligibility, evaluated after observation and after the Limit
		// on Eagerness wait, so it reflects this header and sees it within
		// the limit: a peer that is not corroborated in lockstep is still
		// apply-eligible while its header is at most k past a prefix other
		// identities retain, as the reference node's LoE admits candidates.
		// A peer can be ingress-eligible yet not apply-eligible (a lone or
		// Sybil Genesis fast source): its tips are observed but its blocks
		// are withheld from the ledger.
		applyEligible := selectionEligible &&
			o.shouldApplyChainsyncToLedger(ctx.ConnectionId)
		// A header withheld here is lost to the ledger: the peer's cursor moves
		// past it. Hold only a selection-eligible header denied by Genesis
		// corroboration; corroboration cannot override failed authentication.
		// A header at or below the applied tip cannot reach the ledger, so
		// waiting for witnesses only stalls the peer.
		if selectionEligible && ingressEligible && !applyEligible &&
			o.config.ChainsyncAwaitCorroboration != nil &&
			!o.headerAtOrBelowLocalTip(v) {
			admissionCtx, cancelAdmission := chainsyncAdmissionContext(ctx)
			holdStart := time.Now()
			var eligible, holdExpired bool
			var err error
			for {
				holdCtx, cancelHold := context.WithTimeout(
					admissionCtx,
					o.corroborationHoldTimeout,
				)
				eligible, err = o.config.ChainsyncAwaitCorroboration(
					holdCtx,
					ctx.ConnectionId,
				)
				holdExpired = errors.Is(err, context.DeadlineExceeded) &&
					admissionCtx.Err() == nil
				cancelHold()
				// The dynamo is the only identified peer streaming, so its
				// header is held again rather than withheld; a connection
				// rotated away from the role falls back to the single hold.
				if !holdExpired || !o.csjIsDynamo(ctx.ConnectionId) ||
					time.Since(holdStart) >= o.dynamoCorroborationHoldBudget {
					break
				}
			}
			cancelAdmission()
			switch {
			case holdExpired && o.csjIsDynamo(ctx.ConnectionId):
				// Re-intersect in place from the local chain rather than move
				// the dynamo's cursor past a header the ledger never receives.
				tipAccepted = false
				o.scheduleHeaderResync(
					ctx.ConnectionId,
					time.Now(),
					event.ChainsyncResyncReasonGenesisCorroborationHoldExpired,
				)
				return nil
			case holdExpired:
				// Keep the chainsync cursor. Re-intersecting immediately from
				// the applied tip discards this peer's candidate history and
				// repeats the same hold; another peer needs that history to
				// corroborate the withheld header when it catches up.
			case err != nil:
				return fmt.Errorf("wait for genesis corroboration: %w", err)
			}
			if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
				return ochainsync.ErrStopSyncProcess
			}
			applyEligible = eligible
		}
		patienceGrant = selectionEligible && ingressEligible
		// Header arrival against slot time, for headers that passed (or
		// only deferred) verification from an eligible peer, so a bad peer
		// cannot fill the ring.
		if ingressEligible && (selectionEligible || deferredVerification) &&
			o.headerArrivalMetrics != nil {
			if slotTime, atTip, ok := o.headerArrivalClock(blockSlot); ok {
				o.headerArrivalMetrics.observeHeaderArrival(
					atTip,
					v.BlockNumber(),
					blockSlot,
					v.Hash(),
					slotTime,
					arrivalTime,
				)
			}
		}
		// Record the cross-peer dedup entry only for headers we will actually
		// apply. A header withheld from an uncorroborated peer must not suppress
		// a later delivery from a corroborated, apply-eligible peer.
		isNew := true
		if o.chainsyncState != nil {
			if applyEligible {
				isNew = o.chainsyncState.RecordHeader(ctx.ConnectionId, point)
			}
		}
		if ingressEligible && !deferredVerification && o.chainsyncState != nil {
			o.chainsyncState.RecordObservedHeader(
				chainsync.ObservedHeader{
					ConnectionId: ctx.ConnectionId,
					HeaderCryptoVerificationGeneration: chainsyncEvent.
						HeaderCryptoVerificationGeneration,
					Point:       point,
					Type:        blockType,
					BlockHeader: v,
					ArrivalTime: arrivalTime,
					Tip:         tip,
				},
			)
		}
		if !ingressEligible {
			if observerDelivery && o.chainsyncState != nil &&
				o.chainsyncState.RecordClientObserverHeaderGap(ctx.ConnectionId, clientSession) {
				// Promotion may have raced the observer decision. Marking and
				// reading the current role atomically closes that recovery gap.
				o.reconcileChainsyncIngressAdmission(
					ctx.ConnectionId, o.shouldPublishChainsyncToLedger(ctx.ConnectionId),
				)
			}
			o.config.Logger.Debug(
				"chainsync: header dropped (not ingress eligible)",
				"component", "ouroboros",
				"slot", blockSlot,
				"connection_id", ctx.ConnectionId.String(),
			)
			o.updateChainsyncMetrics(ctx.ConnectionId, tip)
			return nil
		}
		if withheldAncestry {
			// A header that cannot be linked is not progress: counting it
			// would keep a peer that streams only unlinkable headers out of
			// the stall recycler indefinitely.
			o.recoverWithheldHeaderAncestry(ctx.ConnectionId, v)
		} else if o.chainsyncState != nil {
			o.chainsyncState.RecordClientDelivery(ctx.ConnectionId, point)
		}
		if !selectionEligible {
			o.updateChainsyncMetrics(ctx.ConnectionId, tip)
			return nil
		}
		// Header-sync strategy gate: cross-peer deduplication (isNew) has run
		// above; the configured strategy now decides whether this eligible
		// peer is permitted to drive ledger ingress. Primary lets any eligible
		// peer publish new headers and the active peer replay duplicates first
		// seen elsewhere (prior behavior); parallel lets every eligible peer
		// publish new headers but never replays duplicates; round-robin admits
		// only the current rotation driver.
		if o.chainsyncState != nil &&
			!o.chainsyncState.ShouldPublishHeader(
				ctx.ConnectionId,
				point,
				isNew,
			) {
			// The staged candidate for this point is not resolved here: it
			// follows the connection whose copy reaches the ledger.
			dropReason := "duplicate"
			if isNew {
				dropReason = "not ingress driver"
			}
			o.config.Logger.Debug(
				"chainsync: header dropped",
				"component", "ouroboros",
				"reason", dropReason,
				"strategy", o.chainsyncState.HeaderSyncStrategy().String(),
				"slot", blockSlot,
				"connection_id", ctx.ConnectionId.String(),
			)
			o.forgetAcceptedHeaderTip(ctx.ConnectionId)
			o.updateChainsyncMetrics(ctx.ConnectionId, tip)
			return nil
		}
		// Apply gate: a peer's tips have already been observed for chain
		// selection above, but its headers are applied to the ledger only when
		// apply-eligible (computed above, after observation). This withholds
		// blocks from an uncorroborated Genesis fast source (it is observed but
		// cannot steer the ledger) while letting corroboration still form from
		// the observed tips. The header was recorded WITHOUT dedup above, so a
		// later corroborated peer can still publish this point.
		if !applyEligible {
			o.config.Logger.Debug(
				"chainsync: header withheld (not apply eligible)",
				"component", "ouroboros",
				"slot", blockSlot,
				"connection_id", ctx.ConnectionId.String(),
			)
			o.forgetAcceptedHeaderTip(ctx.ConnectionId)
			o.updateChainsyncMetrics(ctx.ConnectionId, tip)
			return nil
		}
		// The only target ledger may later publish is paired with this exact
		// delivered header and its apply-eligibility decision. Do not make
		// ledger recover it from mutable selector state.
		chainsyncEvent.SyncTarget = observedTip
		if o.config.ChainsyncSyncTarget != nil {
			if target, ok := o.config.ChainsyncSyncTarget(
				chainselection.PeerTipUpdateEvent{
					ConnectionId: ctx.ConnectionId,
					Tip:          tip,
					ObservedTip:  observedTip,
					VRFOutput:    vrfOutput,
					PraosView:    praosView,
				},
			); ok {
				chainsyncEvent.SyncTarget = target
			}
		}
		chainsyncEvent.SyncTargetTrusted = true
		chainsyncEvent.PeerTipUpdate = peerTipUpdate
		if o.chainsyncState != nil {
			chainsyncEvent.InvalidatePeerHeaderHistory = func() {
				o.chainsyncState.ClearObservedHeaderHistoryFrom(
					ctx.ConnectionId,
					point,
				)
			}
		}
		if peerTipUpdate != nil {
			resolvePeerTip := func(admitted bool) {
				update := *peerTipUpdate
				if o.config.ChainsyncResolvePeerTip != nil {
					o.config.ChainsyncResolvePeerTip(update, admitted)
					return
				}
				if !admitted && o.eventBus != nil {
					update.Rejected = true
					o.eventBus.Publish(
						chainselection.PeerTipUpdateEventType,
						event.NewEvent(
							chainselection.PeerTipUpdateEventType,
							update,
						),
					)
				}
			}
			reject := func(recover bool) {
				o.acceptedHeaderMu.Lock()
				if bytes.Equal(o.acceptedHeaderTips[ctx.ConnectionId], blockHash) {
					delete(o.acceptedHeaderTips, ctx.ConnectionId)
				}
				o.acceptedHeaderMu.Unlock()
				// A re-intersect has replaced this header's cursor and
				// replays it, so there is nothing left to recover.
				if recover && o.ledgerState != nil &&
					o.chainsyncCursorEpoch(ctx.ConnectionId) == cursorEpoch {
					o.markDeferredHeaderRecovery(
						ctx.ConnectionId,
						o.ledgerTip(),
						point,
						tip,
						true,
					)
				}
				resolvePeerTip(false)
			}
			chainsyncEvent.PeerTipAdmission = func(admitted bool) {
				if admitted {
					if o.chainsyncState != nil {
						o.chainsyncState.AdmitClientTip(
							ctx.ConnectionId,
							point,
							tip,
						)
					}
					resolvePeerTip(true)
					return
				}
				reject(true)
			}
			// A rollback moved the peer's cursor past this header, which the
			// peer no longer owes, so nothing is recovered for it.
			chainsyncEvent.PeerHeaderWithdrawn = func() {
				reject(false)
			}
		}
		if ingressEligible && extendsLocalChain {
			o.recordAcceptedHeaderTip(ctx.ConnectionId, blockHash)
			tipAccepted = true
		}
		if err := o.eventBus.PublishBlocking(
			ledger.ChainsyncEventType,
			event.NewEvent(
				ledger.ChainsyncEventType,
				chainsyncEvent,
			),
		); err != nil {
			if chainsyncEvent.InvalidatePeerHeaderHistory != nil {
				chainsyncEvent.InvalidatePeerHeaderHistory()
			}
			if chainsyncEvent.PeerTipAdmission != nil {
				chainsyncEvent.PeerTipAdmission(false)
			}
			return fmt.Errorf("chainsync: publish roll-forward event: %w", err)
		}
		// Update ChainSync performance metrics for peer scoring
		o.updateChainsyncMetrics(ctx.ConnectionId, tip)
	default:
		return fmt.Errorf("unexpected block data type: %T", v)
	}
	return nil
}

// networkIngestHeld reports whether the ledger holds network ingest.
func (o *Ouroboros) networkIngestHeld() bool {
	return o.ledgerState != nil && o.ledgerState.NetworkIngestHeld()
}

// recordHeldChainsyncTip reports whether connId's chainsync messages are
// dropped: network ingest is held, or the connection existed during a hold
// and has not closed yet. A dropped message skips every admission wait,
// verification, chain selection and the ledger publish -- each of which would
// otherwise wait on, or act on, a ledger that is not following the peer --
// and only the tip the peer reported is kept, for PeerTipSlot and peer
// scoring. The caller returns ochainsync.ErrStopSyncProcess, which stops the
// client requesting further headers; the tip is then refreshed by
// heldTipRefresher.
func (o *Ouroboros) recordHeldChainsyncTip(
	connId ouroboros.ConnectionId,
	tip ochainsync.Tip,
) bool {
	held := o.networkIngestHeld()
	if !held && (o.chainsyncState == nil ||
		!o.chainsyncState.ConnectionIngestHeld(connId)) {
		return false
	}
	if o.chainsyncState != nil {
		o.chainsyncState.RecordHeldClientTip(connId, tip)
	}
	o.updateChainsyncMetrics(connId, tip)
	if held {
		o.ensureHeldTipRefresher()
	}
	return true
}

// maxDeferredVerificationWaits bounds how many ledger settle signals one
// roll-forward waits out before a deferral that those signals do not resolve
// is parked for recovery.
const maxDeferredVerificationWaits = 4

// verifyHeaderAwaitingLedger verifies header for chain selection. A deferred
// result means local state was not ready (a block-apply commit or snapshot
// publication in progress, or the published epoch data not yet covering the
// header's slot), which says nothing about the header. A header that does not
// extend the local chain would be parked for a re-intersection, which closes
// the connection, so the callback instead waits for the ledger's next settle
// signal and verifies the same header again, as the reference ChainSync
// client blocks until the ledger view can validate a header. A local extension
// also waits when a validation transition or snapshot publication invalidated
// its verification context. Other local-extension deferrals are returned at
// once: missing epoch data may need its own block applied to settle. wait bounds
// every wait of one roll-forward to catchUpBandWaitTimeout, which stays under
// the protocol state timers, and ends at connection close. Waits for a deferral
// that is not transient are also bounded to maxDeferredVerificationWaits. A
// transient deferral does not use that budget: the ledger publishes every few
// milliseconds while it catches up, so any number of checks in a row can
// overlap a publication, and parking the header for it would discard the
// headers queued before it. A header beyond the forecast horizon has its own
// admission wait and is returned immediately. When a bound is reached the
// last result is returned unchanged. baseline receives the applied tip
// observed before the last attempt.
// Missing retained ancestry returns immediately so the recovery path can
// re-deliver predecessors instead of awaiting an unrelated publication.
func (o *Ouroboros) verifyHeaderAwaitingLedger(
	ctx ochainsync.CallbackContext,
	header gledger.BlockHeader,
	baseline *ochainsync.Tip,
	wait *deferredVerificationWait,
) (uint64, error) {
	for {
		// The channel is taken before the attempt so a publication that lands
		// during it still wakes the wait.
		var settled <-chan struct{}
		if o.config.ChainsyncHeaderVerificationSettled != nil {
			settled = o.config.ChainsyncHeaderVerificationSettled()
		}
		if o.ledgerState != nil {
			*baseline = o.ledgerTip()
		}
		generation, err := o.ledgerState.ValidatePeerChainSelectionHeaderCryptoWithGeneration(
			ctx.ConnectionId,
			header,
		)
		if err == nil || settled == nil ||
			!ledger.IsHeaderVerificationDeferred(err) ||
			errors.Is(err, ledger.ErrHeaderAncestryUnavailable) ||
			errors.Is(err, ledger.ErrHeaderBeyondForecastHorizon) {
			return generation, err
		}
		if !ledger.IsHeaderVerificationContextTransient(err) {
			if wait.waits >= maxDeferredVerificationWaits ||
				o.deferredHeaderExtendsLocalChain(ctx.ConnectionId, header) ||
				o.chainsyncLedgerIdleAt(*baseline) {
				return generation, err
			}
			wait.waits++
		}
		region := rtrace.StartRegion(
			context.Background(), tracing.RegionChainsyncHeaderSettleWait,
		)
		awaited := wait.await(ctx, o.catchUpBandWaitTimeout, settled)
		region.End()
		if !awaited {
			return generation, err
		}
	}
}

func (o *Ouroboros) localChainTipHashes() (tipHash, headerTipHash []byte) {
	if o.ledgerState == nil {
		return nil, nil
	}
	c := o.ledgerState.Chain()
	return c.Tip().Point.Hash, c.HeaderTip().Point.Hash
}

// chainsyncLedgerIdleAt requires no queued header and no fetched block ahead
// of the applied tip. A non-transient deferral cannot be resolved by local
// application in this state; returning it lets cursor recovery obtain work.
func (o *Ouroboros) chainsyncLedgerIdleAt(applied ochainsync.Tip) bool {
	tip, headerTip := o.localChainTipHashes()
	return len(tip) > 0 && bytes.Equal(tip, applied.Point.Hash) &&
		bytes.Equal(tip, headerTip)
}

// deferredVerificationWait is the bounded context shared by every wait of one
// roll-forward, created on the first wait so a header that verifies pays
// nothing. waits counts the waits for deferrals that are not transient.
type deferredVerificationWait struct {
	ctx    context.Context
	cancel func()
	waits  int
}

func (w *deferredVerificationWait) close() {
	if w.cancel != nil {
		w.cancel()
	}
}

// await blocks until settled closes and reports true, or reports false once
// the shared bound or the connection ends.
func (w *deferredVerificationWait) await(
	cb ochainsync.CallbackContext,
	bound time.Duration,
	settled <-chan struct{},
) bool {
	if w.ctx == nil {
		admissionCtx, cancelAdmission := chainsyncAdmissionContext(cb)
		waitCtx, cancelWait := context.WithTimeout(admissionCtx, bound)
		w.ctx = waitCtx
		w.cancel = func() {
			cancelWait()
			cancelAdmission()
		}
	}
	select {
	case <-settled:
		return true
	case <-w.ctx.Done():
		return false
	}
}

// awaitCatchUpBand parks the callback while the header overshoots the
// catch-up band. A wait that reaches its bound is not an error: the header
// then meets the ordinary plausibility verdict, so the bound only limits how
// long this connection stays quiet. Cancellation (connection close, protocol
// stop) is returned and the header never reaches the ledger queue.
func (o *Ouroboros) awaitCatchUpBand(
	ctx ochainsync.CallbackContext,
	header gledger.BlockHeader,
	point ocommon.Point,
) error {
	admissionCtx, cancelAdmission := chainsyncAdmissionContext(ctx)
	defer cancelAdmission()
	waitCtx, cancelWait := context.WithTimeout(
		admissionCtx,
		o.catchUpBandWaitTimeout,
	)
	defer cancelWait()
	err := o.config.ChainsyncAwaitCatchUpBand(
		waitCtx,
		ctx.ConnectionId,
		ochainsync.Tip{Point: point, BlockNumber: header.BlockNumber()},
	)
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) && admissionCtx.Err() == nil {
		o.config.Logger.Debug(
			"chainsync: catch-up band wait expired",
			"component", "ouroboros",
			"slot", point.Slot,
			"connection_id", ctx.ConnectionId.String(),
		)
		return nil
	}
	return fmt.Errorf("chainsync: await catch-up band: %w", err)
}

// awaitObserverHorizon parks an observer's callback while its header lies past
// the ledger's forecast horizon. Like awaitCatchUpBand, a wait that reaches
// its bound is not an error: the header then takes the ordinary observer path,
// so the bound limits how long a promotion can go unnoticed. Cancellation is
// returned. A promotion of the connection to ingress ends the wait with
// errObserverPromoted: the ledger's wait ends only when a snapshot is
// published, and a promoted connection may be the only one that can feed it.
func (o *Ouroboros) awaitObserverHorizon(
	ctx ochainsync.CallbackContext,
	e ledger.ChainsyncEvent,
) error {
	admissionCtx, cancelAdmission := chainsyncAdmissionContext(ctx)
	defer cancelAdmission()
	var wake <-chan struct{}
	if o.chainsyncState != nil {
		var unregister func()
		wake, unregister = o.chainsyncState.AwaitClientPromotion(
			ctx.ConnectionId,
		)
		defer unregister()
		// A promotion between the callback's role decision and the
		// registration has nothing to wake.
		if observer, tracked := o.chainsyncState.ClientObservabilityOnly(
			ctx.ConnectionId,
		); tracked && !observer {
			return errObserverPromoted
		}
	}
	waitCtx, cancelWait := context.WithTimeout(
		admissionCtx,
		o.catchUpBandWaitTimeout,
	)
	defer cancelWait()
	waitCtx, cancelCause := context.WithCancelCause(waitCtx)
	defer cancelCause(nil)
	go func() {
		select {
		case <-wake:
			cancelCause(errObserverPromoted)
		case <-waitCtx.Done():
		}
	}()
	err := o.chainsyncObserverHorizonWait(waitCtx, e)
	if errors.Is(context.Cause(waitCtx), errObserverPromoted) {
		return errObserverPromoted
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) && admissionCtx.Err() == nil {
		return nil
	}
	return fmt.Errorf("chainsync: await observer forecast horizon: %w", err)
}

// errObserverPromoted ends a wait a connection's callback entered as an
// observer once the connection holds an ingress slot.
var errObserverPromoted = errors.New("observer promoted to ingress")

// dropPromotedObserverHeader drops a header whose callback was parked as an
// observer's and whose connection has since been promoted. The header was never
// authenticated or retained, and the connection's cursor stands at it while the
// local chain moved on, so the observer header gap makes the promotion
// re-intersect and deliver it again as an ingress header.
func (o *Ouroboros) dropPromotedObserverHeader(
	ctx ochainsync.CallbackContext,
	session chainsync.ClientSessionToken,
	tip ochainsync.Tip,
) error {
	if o.chainsyncState != nil &&
		o.chainsyncState.RecordClientObserverHeaderGap(
			ctx.ConnectionId,
			session,
		) {
		o.reconcileChainsyncIngressAdmission(
			ctx.ConnectionId,
			o.shouldPublishChainsyncToLedger(ctx.ConnectionId),
		)
	}
	o.config.Logger.Debug(
		"chainsync: observer header dropped, connection promoted while it waited",
		"component",
		"ouroboros",
		"connection_id",
		ctx.ConnectionId.String(),
	)
	o.updateChainsyncMetrics(ctx.ConnectionId, tip)
	return nil
}

// admitChainsyncHeader runs the future-header admission for one delivered
// header and reports whether it may proceed. A header it withholds is not a
// peer fault; the connection re-intersects so it is delivered again.
func (o *Ouroboros) admitChainsyncHeader(
	ctx ochainsync.CallbackContext,
	e ledger.ChainsyncEvent,
) (bool, error) {
	blockSlot := e.Point.Slot
	var forecastWitness *chainselection.PeerTipUpdateEvent
	if o.config.ChainsyncPrepareForecastWitness != nil {
		e.ForecastHorizonWait = func() {
			praosView, _ := praos.GetPraosTiebreakerView(e.BlockHeader)
			update := chainselection.PeerTipUpdateEvent{
				ConnectionId: e.ConnectionId,
				Tip:          e.Tip,
				ObservedTip: ochainsync.Tip{
					Point:       e.Point,
					BlockNumber: e.BlockHeader.BlockNumber(),
				},
				VRFOutput:        praos.GetVRFOutput(e.BlockHeader),
				PraosView:        praosView,
				AdmissionID:      o.chainsyncAdmissionSequence.Add(1),
				ObservedPrevHash: e.BlockHeader.PrevHash().Bytes(),
				ObservedBoundary: e.Type == gledger.BlockTypeByronEbb,
			}
			forecastWitness = &update
			for _, connId := range o.config.ChainsyncPrepareForecastWitness(update) {
				o.scheduleHeaderResync(
					connId,
					time.Now(),
					event.ChainsyncResyncReasonForecastCorroborationRecovery,
				)
			}
		}
	}
	admissionCtx, cancel := chainsyncAdmissionContext(ctx)
	defer cancel()
	accepted, err := o.chainsyncHeaderAdmission(admissionCtx, e)
	if forecastWitness != nil &&
		o.config.ChainsyncRemoveForecastWitness != nil {
		o.config.ChainsyncRemoveForecastWitness(*forecastWitness)
	}
	if errors.Is(err, ledger.ErrChainsyncHeaderNeedsResync) {
		// No queued or in-flight blockfetch can publish state that advances
		// the forecast, so replaying from the local chain is the only way to
		// deliver this header after the node has made progress. This is not a
		// peer fault.
		o.config.Logger.Debug(
			"chainsync: no local block work can advance the forecast horizon",
			"component", "ouroboros",
			"slot", blockSlot,
			"connection_id", ctx.ConnectionId.String(),
		)
		blockNumber := e.BlockHeader.BlockNumber()
		o.scheduleHeaderResyncChoosing(
			ctx.ConnectionId,
			time.Now(),
			func() string {
				if o.forecastNoWorkStalled(ctx.ConnectionId, blockNumber) {
					return event.ChainsyncResyncReasonForecastHorizonNoProgress
				}
				return event.ChainsyncResyncReasonForecastHorizonNoWork
			},
		)
		return false, nil
	}
	if errors.Is(err, ledger.ErrChainsyncHeaderDisconnected) {
		// Blocks the node already has cannot connect this header, so no wait
		// can release it. Return rather than hold the protocol until its state
		// timer closes the connection, and restart from the local chain.
		o.config.Logger.Debug(
			"chainsync: header does not connect to the local chain",
			"component", "ouroboros",
			"slot", blockSlot,
			"connection_id", ctx.ConnectionId.String(),
		)
		o.scheduleHeaderResync(
			ctx.ConnectionId,
			time.Now(),
			event.ChainsyncResyncReasonDisconnectedHeaderAdmission,
		)
		return false, nil
	}
	if err != nil {
		o.config.Logger.Warn(
			"chainsync: future-header admission failed closed",
			"component", "ouroboros",
			"slot", blockSlot,
			"connection_id", ctx.ConnectionId.String(),
			"error", err,
		)
		return false, fmt.Errorf("chainsync: future-header admission: %w", err)
	}
	if !accepted {
		// Admission implementations may withhold a header without an error for
		// local reasons. Far-future headers are errors and returned above so the
		// protocol terminates the peer connection.
		return false, nil
	}
	if o.headerWithheldForResync(ctx.ConnectionId) {
		o.config.Logger.Debug(
			"chainsync: header withheld pending future-header re-intersection",
			"component", "ouroboros",
			"slot", blockSlot,
			"connection_id", ctx.ConnectionId.String(),
		)
		return false, nil
	}
	return true, nil
}

// forecastNoWorkStalled records one armed forecast-horizon resync for connId
// whose header at blockNumber hit the horizon with no local work to advance
// it, and reports whether the resyncs form a replay loop. Each such resync
// re-intersects the peer at a local point and replays its headers, so the
// stopping header is the same block again unless the replay made progress. A
// peer whose chain forks from ours deeper than k can never be adopted, so no
// number of replays moves that header.
//
// Two stops belong to the same stalled run only when they stop at the same
// block number as the immediately preceding stop. Any other number, higher or
// lower, starts a new run: a peer that rolls back below an earlier stop and
// then serves ascending headers is advancing, not replaying one header.
func (o *Ouroboros) forecastNoWorkStalled(
	connId ouroboros.ConnectionId,
	blockNumber uint64,
) bool {
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	run, ok := o.chainsyncForecastNoWork[connId]
	if !ok || blockNumber != run.blockNumber {
		o.chainsyncForecastNoWork[connId] = forecastNoWorkRun{
			blockNumber: blockNumber,
		}
		return false
	}
	run.repeats++
	if run.repeats > chainsyncForecastNoWorkMaxRepeats {
		delete(o.chainsyncForecastNoWork, connId)
		return true
	}
	o.chainsyncForecastNoWork[connId] = run
	return false
}

// forecastNoWorkRun is a connection's forecast-horizon resync history: the
// block of the latest armed stop and how many armed resyncs in a row have
// stopped at that same block.
type forecastNoWorkRun struct {
	blockNumber uint64
	repeats     int
}

// shouldPublishChainsyncToLedger reports whether headers from connId should
// feed the ledger / chain selector. When ChainsyncIngressEligible is wired,
// it is always authoritative. When no policy is wired we fall back to the
// tracked client's recorded direction: outbound-started chainsync defaults
// to eligible (legacy behaviour) while inbound-started chainsync defaults
// to observability-only. The inbound default is intentionally fail-closed
// so a misconfigured node cannot accept chain headers from random inbound
// peers that happen to negotiate full-duplex.
func (o *Ouroboros) shouldPublishChainsyncToLedger(
	connId ouroboros.ConnectionId,
) bool {
	if o.config.ChainsyncIngressEligible != nil {
		return o.config.ChainsyncIngressEligible(connId)
	}
	if o.chainsyncState == nil {
		return false
	}
	outbound, exists := o.chainsyncState.ClientStartedAsOutbound(connId)
	return exists && outbound
}

// chainsyncIngressDesired decides whether a peer that just advertised tip
// should hold an ingress slot. A tip chain selection will never select cannot
// feed the ledger, so its peer must not hold one of the few slots while
// selectable peers wait as observers.
func (o *Ouroboros) chainsyncIngressDesired(
	connId ouroboros.ConnectionId,
	tip ochainsync.Tip,
) bool {
	if o.chainsyncState != nil &&
		o.chainsyncState.RecordClientAdvertisedTip(connId, tip) {
		return false
	}
	return o.shouldPublishChainsyncToLedger(connId)
}

// shouldApplyChainsyncToLedger reports whether an ingress-eligible peer's
// headers/rollbacks may be APPLIED to the ledger. It is the second, stricter
// gate (see ChainsyncApplyEligible): it runs after the peer's tips have already
// been observed for chain selection, so an uncorroborated Genesis fast source is
// observed but its blocks are withheld. When no policy is wired, every ingress-
// eligible peer is apply-eligible.
func (o *Ouroboros) shouldApplyChainsyncToLedger(
	connId ouroboros.ConnectionId,
) bool {
	if o.config.ChainsyncApplyEligible == nil {
		return true
	}
	return o.config.ChainsyncApplyEligible(connId)
}

func (o *Ouroboros) maxTrackedChainsyncClients() int {
	maxClients := defaultMaxChainsyncClients
	if o.chainsyncState != nil && o.chainsyncState.MaxClients() > 0 {
		maxClients = o.chainsyncState.MaxClients()
	}
	return maxClients
}

func (o *Ouroboros) registerTrackedChainsyncClient(
	connId ouroboros.ConnectionId,
	ingressEligible bool,
	startedAsOutbound bool,
) bool {
	if o.chainsyncState == nil {
		return false
	}
	if ingressEligible {
		if o.chainsyncState.TryAddClientConnIdWithDirection(
			connId,
			o.maxTrackedChainsyncClients(),
			startedAsOutbound,
		) {
			return true
		}
		if o.chainsyncState.HasClientConnId(connId) {
			o.chainsyncState.SetClientStartedAsOutbound(
				connId,
				startedAsOutbound,
			)
			observabilityOnly, exists := o.chainsyncState.ClientObservabilityOnly(
				connId,
			)
			if !exists {
				return false
			}
			if observabilityOnly {
				return o.reconcileChainsyncIngressAdmission(connId, true)
			}
			return true
		}
		// Every slot is taken. Track the peer as an observer rather than
		// leaving it without a client: the next admission reconcile promotes
		// it as soon as a slot frees, with no reconnect.
		return o.chainsyncState.TryAddObservedClientConnIdWithDirection(
			connId,
			startedAsOutbound,
		)
	}
	if o.chainsyncState.TryAddObservedClientConnIdWithDirection(
		connId,
		startedAsOutbound,
	) {
		return true
	}
	return o.reconcileChainsyncIngressAdmission(connId, false)
}

func (o *Ouroboros) reconcileChainsyncIngressAdmission(
	connId ouroboros.ConnectionId,
	desiredEligible bool,
) bool {
	if o.chainsyncState == nil {
		return desiredEligible
	}
	observabilityOnly, exists := o.chainsyncState.ClientObservabilityOnly(
		connId,
	)
	if !exists {
		return false
	}
	// A jumper streams nothing, so an ingress slot would only expose it to
	// the stall recycler.
	if desiredEligible && o.csjIsJumper(connId) {
		desiredEligible = false
	}
	if desiredEligible {
		if observabilityOnly {
			if !o.chainsyncState.SetClientObservabilityOnly(connId, false) {
				return false
			}
			observabilityOnly, exists = o.chainsyncState.ClientObservabilityOnly(
				connId,
			)
			if !exists || observabilityOnly {
				return false
			}
		}
		if o.chainsyncState.ClientObserverHeaderGap(connId) {
			// Let the promoting header's stale-cursor check install its more
			// specific recovery reason before the fallback timer can fire.
			o.scheduleHeaderResync(
				connId,
				time.Now().Add(100*time.Millisecond),
				event.ChainsyncResyncReasonIngressPromotion,
			)
		}
		return true
	}
	if !observabilityOnly {
		_ = o.chainsyncState.SetClientObservabilityOnly(connId, true)
	}
	return false
}

// updateChainsyncMetrics calculates and updates ChainSync performance metrics
// for the given peer connection. This is called on each RollForward event.
func (o *Ouroboros) updateChainsyncMetrics(
	connId ouroboros.ConnectionId,
	peerTip ochainsync.Tip,
) {
	if o.peerGov == nil || o.ledgerState == nil {
		return
	}

	now := time.Now()

	// Get or create stats for this connection
	o.chainsyncMutex.Lock()
	stats, exists := o.chainsyncStats[connId]
	if !exists {
		stats = &chainsyncPeerStats{
			lastObservationTime: now,
			headerCount:         0,
		}
		o.chainsyncStats[connId] = stats
	}

	// Increment header count
	stats.headerCount++

	// Calculate header rate over the observation period
	// We update the peer score periodically (at least 1 second between updates)
	// to avoid excessive computation on every header
	elapsed := now.Sub(stats.lastObservationTime)
	if elapsed < time.Second {
		o.chainsyncMutex.Unlock()
		return
	}

	// Calculate headers per second
	headerRate := float64(stats.headerCount) / elapsed.Seconds()

	// Reset counters for next observation period
	stats.headerCount = 0
	stats.lastObservationTime = now
	o.chainsyncMutex.Unlock()

	// Calculate tip delta (our tip slot - peer's tip slot)
	// Positive means peer is behind us, negative means peer is ahead
	ourTip := o.ledgerTip()
	// Use signed subtraction to handle the delta correctly
	// Slots are uint64, but the difference fits in int64 for reasonable cases
	// Cap at math.MaxInt64 to avoid overflow
	var tipDelta int64
	if ourTip.Point.Slot >= peerTip.Point.Slot {
		diff := ourTip.Point.Slot - peerTip.Point.Slot
		if diff > math.MaxInt64 {
			tipDelta = math.MaxInt64
		} else {
			tipDelta = int64(diff) //nolint:gosec // overflow handled above
		}
	} else {
		diff := peerTip.Point.Slot - ourTip.Point.Slot
		if diff > math.MaxInt64 {
			tipDelta = math.MinInt64
		} else {
			tipDelta = -int64(diff) //nolint:gosec // overflow handled above
		}
	}

	// Update peer scoring
	o.peerGov.UpdatePeerChainSyncObservation(connId, headerRate, tipDelta)
}

// defaultObserverParkPoll bounds how long a freed ingress slot waits for a
// held observer to notice it.
const defaultObserverParkPoll = time.Second

// observerDeliveriesUnused reports whether an observer whose peer advertises
// peerTip may stop reading. Genesis selection is left only when every
// ChainSync connection, observers included, has sent MsgAwaitReply, so an
// observer must be able to reach its peer's tip before the exit rule can be
// met. Near the local tip that is a short read, and the hold ends. Farther
// away the local chain is behind that peer and the exit rule fails anyway, so
// the hold saves the bandwidth. Without a local tip the observer is held, as
// before.
func (o *Ouroboros) observerDeliveriesUnused(peerTip ochainsync.Tip) bool {
	if o.config.ChainsyncObserverDeliveriesUnused == nil ||
		!o.config.ChainsyncObserverDeliveriesUnused() {
		return false
	}
	if o.chainLedger == nil {
		return true
	}
	localBlock, k := o.chainsyncLocalTipBlock()
	return peerTip.BlockNumber > localBlock &&
		peerTip.BlockNumber-localBlock > k
}

// holdUnreadObserver holds an observer's roll-forward callback while its
// headers would be dropped uncounted. Every connected peer otherwise streams
// the whole chain to a syncing node, of which only the ingress connections'
// copies are used. Holding the callback stops the client from requesting more
// once its pipelined replies are in, so the peer sends nothing further.
//
// The hold ends when the connection takes an ingress slot, when observer
// deliveries are counted again, when the local tip comes within the security
// parameter of the peer's tip (see observerDeliveriesUnused), when the
// connection stops, or at
// catchUpBandWaitTimeout, after which the next header is held: a held
// observer reads one header per bound. The held header is dropped as any
// observer header is. The connection's cursor stopped at it
// while the local chain moved on, so it replays from a fresh intersection:
// the observer header gap makes a promotion re-intersect, and a connection
// that resumes as an observer is re-intersected here.
func (o *Ouroboros) holdUnreadObserver(
	ctx ochainsync.CallbackContext,
	session chainsync.ClientSessionToken,
	tip ochainsync.Tip,
) error {
	if o.chainsyncState != nil {
		o.chainsyncState.RecordClientObserverHeaderGap(
			ctx.ConnectionId,
			session,
		)
	}
	holdCtx, cancel := chainsyncAdmissionContext(ctx)
	defer cancel()
	// A held callback stops the protocol's receive loop, so the hold stays
	// under the protocol state timers like the other roll-forward waits. At
	// the bound this header is dropped and the next one is held.
	bound := time.NewTimer(o.catchUpBandWaitTimeout)
	defer bound.Stop()
	ticker := time.NewTicker(defaultObserverParkPoll)
	defer ticker.Stop()
	for {
		select {
		case <-holdCtx.Done():
			return fmt.Errorf(
				"chainsync: observer hold: %w",
				holdCtx.Err(),
			)
		case <-bound.C:
			return nil
		case <-ticker.C:
		}
		if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
			return ochainsync.ErrStopSyncProcess
		}
		if o.chainsyncIngressDesired(ctx.ConnectionId, tip) &&
			o.reconcileChainsyncIngressAdmission(ctx.ConnectionId, true) {
			return nil
		}
		if !o.observerDeliveriesUnused(tip) {
			o.scheduleHeaderResync(
				ctx.ConnectionId,
				time.Now(),
				event.ChainsyncResyncReasonObserverResumed,
			)
			return nil
		}
	}
}

// settleReintersectedCursor ends what was recorded against connId's previous
// cursor once the peer has agreed to the new intersection at point. Closing
// the connection used to end all of it, because the reconnect came back under
// a new connection ID; a re-intersect keeps the ID.
func (o *Ouroboros) settleReintersectedCursor(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) {
	// A header the ledger still holds from the old cursor may be rejected
	// after this point; the epoch tells its callback the cursor is gone.
	o.chainsyncReintersectMu.Lock()
	o.chainsyncCursorEpochs[connId]++
	o.chainsyncReintersectMu.Unlock()
	if o.chainsyncState != nil {
		o.chainsyncState.ClearObservedHeaderHistoryAfter(connId, point)
		// The intersection is on the local chain and the peer replays from
		// it, which is the replay an observer header gap waits for. Left set,
		// the gap arms an ingress-promotion resync on every later header.
		o.chainsyncState.ClearClientObserverHeaderGap(
			connId,
			o.chainsyncState.ClientSession(connId),
		)
	}
	// The marker withholds the old cursor's headers until it is replaced.
	o.cancelFutureHeaderResync(connId)
	// A recovery parked for a header of the old cursor would re-intersect the
	// peer again on the next applied block, and the new cursor replays that
	// header anyway. The once-per-applied-tip retry record is kept, so a peer
	// that defers again at the same tip is not recycled in a loop.
	o.deferredHeaderRecoveryMu.Lock()
	delete(o.deferredHeaderRecovery, connId)
	delete(o.withheldHeaders, connId)
	o.deferredHeaderRecoveryMu.Unlock()
	o.cancelHeaderRetries(connId)
	o.forgetAcceptedHeaderTip(connId)
}

// chainsyncCursorCondemned reports whether the client that delivered a reply
// is being re-intersected and has not yet agreed to the new intersection. Its
// replies until then answer requests pipelined on the cursor the resync gave
// up. Closing the connection used to discard them; they are dropped here
// before any verification or ledger work, and a rollback among them is not
// applied.
func (o *Ouroboros) chainsyncCursorCondemned(
	ctx ochainsync.CallbackContext,
) bool {
	if ctx.Client == nil {
		return false
	}
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	run := o.chainsyncReintersecting[ctx.ConnectionId]
	return run != nil && run.client == ctx.Client && !run.settled &&
		!run.preserveReplies
}

// chainsyncCursorEpoch counts connId's in-place re-intersects. A callback
// created for a header compares it to learn whether the header's cursor has
// since been replaced.
func (o *Ouroboros) chainsyncCursorEpoch(
	connId ouroboros.ConnectionId,
) uint64 {
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	return o.chainsyncCursorEpochs[connId]
}

// defaultChainsyncReintersectTimeout bounds an in-place re-intersect. A client
// parked at the peer's tip drains only when the next block arrives, so the
// bound must stay well below the MustReply timer the protocol enforces. On a
// connection the peer dialed, or for a header recovery, it bounds only
// building the intersect points; see
// reintersectWithWatchdog.
const defaultChainsyncReintersectTimeout = 5 * time.Second

// SubscribeChainsyncResync registers an EventBus subscriber that
// handles chainsync re-sync events. Local cursor recoveries re-intersect the
// affected clients in place; every other resync closes the connection after
// resetting local dedup state so peer governance reconnects with fresh
// intersect points. Local authoritative
// rollbacks additionally rewind tracked client cursors and attempt
// ledger-side recovery before recycling affected connections as a
// fallback; an inbound connection is re-intersected in place instead.
func (o *Ouroboros) SubscribeChainsyncResync(ctx context.Context) {
	if o.eventBus == nil {
		return
	}
	o.subscribeTracked(
		event.ChainsyncResyncEventType,
		func(evt event.Event) {
			e, ok := evt.Data.(event.ChainsyncResyncEvent)
			if !ok {
				return
			}
			select {
			case <-ctx.Done():
				return
			default:
			}
			o.recordChainsyncResync(e.Reason)
			released := e.Reason == event.ChainsyncResyncReasonNetworkIngestReleased
			// The release re-intersects every client, so a resync requested
			// while held -- by a timer armed before the hold, say -- would
			// only close a peer the hold means to keep.
			if !released && o.networkIngestHeld() {
				o.config.Logger.Debug(
					"ignoring chainsync resync while network ingest is held",
					"component", "ouroboros",
					"connection_id", e.ConnectionId.String(),
					"reason", e.Reason,
				)
				return
			}
			var connIds []ouroboros.ConnectionId
			if e.ConnectionId != (ouroboros.ConnectionId{}) {
				connIds = append(connIds, e.ConnectionId)
			} else if o.chainsyncState != nil {
				connIds = o.chainsyncState.RewindTrackedClientsTo(e.Point)
				if e.Reason == event.ChainsyncResyncReasonLocalLedgerRollback &&
					len(connIds) == 0 {
					connIds = o.chainsyncState.GetClientConnIds()
				}
				if released {
					// Observers too: their cursor and chain-selection view
					// froze with the hold, and one may be promoted later.
					connIds = o.chainsyncState.GetClientConnIds()
				}
			}
			if o.chainsyncState != nil {
				if e.Point.Slot > 0 || len(e.Point.Hash) > 0 {
					o.chainsyncState.ClearSeenHeadersFrom(e.Point.Slot)
				} else {
					o.chainsyncState.ClearSeenHeaders()
				}
			}
			if e.Reason == event.ChainsyncResyncReasonLocalLedgerRollback {
				if o.ledgerState == nil {
					return
				}
				recovery := o.ledgerState.RecoverAfterLocalRollback(
					ctx,
					connIds,
					e.Point,
				)
				if recovery.Recovered || len(connIds) == 0 {
					return
				}
				if recovery.SkipConnectionClose {
					if recovery.PrimaryChainTipSlot > e.Point.Slot {
						o.config.Logger.Info(
							"skipping connection closure: chain already past rollback point",
							"component",
							"ouroboros",
							"rollback_slot",
							e.Point.Slot,
							"chain_tip_slot",
							recovery.PrimaryChainTipSlot,
						)
					}
					return
				}
				// No recoverable peer history — close the affected
				// connections so peer governance reconnects and starts
				// fresh chainsync from the updated intersect points.
				// Previous approach tried Stop→Start→Sync on each
				// connection, but Stop() blocks for up to 30s when the
				// protocol is in MustReply state (waiting for a server
				// response). All connections would timeout and be closed
				// anyway, wasting 30s during which stale events
				// accumulated and prevented recovery after reconnect.
				// RecoverAfterLocalRollback already cleaned up blockfetch
				// state, so there are no in-flight lookups to break.
				//
				// Closing an inbound connection also ends the session our
				// server runs for the peer that dialed us, so a downstream
				// follower loses us until it redials, and peer governance
				// does not redial a peer it knows only from that connection.
				// An inbound client is re-intersected in place instead, as
				// the local cursor resyncs are, keeping the connection while
				// its client waits for the peer's next block; a re-intersect
				// that fails closes it as before.
				o.config.Logger.Info(
					"local rollback had no recoverable peer history, resyncing chainsync clients",
					"component",
					"ouroboros",
					"rollback_slot",
					e.Point.Slot,
					"connection_count",
					len(connIds),
				)
				for _, connId := range connIds {
					// The peer may already have rolled its live protocol cursor
					// back to the same point and started streaming the competing
					// branch while ledger recovery was running. Re-intersecting
					// that cursor condemns its pipelined descendants until the
					// drain completes, which can take one block per outstanding
					// AwaitReply. Keep the ordered stream that already continues
					// from the authoritative rollback point instead.
					if o.chainsyncState != nil &&
						o.chainsyncState.ClientProtocolChainContains(
							connId,
							e.Point,
						) {
						continue
					}
					if o.localRollbackReintersectsInbound(
						ctx,
						connId,
						e.Reason,
					) {
						continue
					}
					if o.chainsyncState != nil {
						o.chainsyncState.ClearObservedHeaderHistory(connId)
					}
					if o.connManager == nil {
						continue
					}
					conn := o.connManager.GetConnectionById(connId)
					if conn == nil {
						continue
					}
					o.config.Logger.Info(
						"closing connection for fresh chainsync after local rollback",
						"component",
						"ouroboros",
						"connection_id",
						connId.String(),
					)
					_ = o.connManager.CloseConnectionWithReason(
						context.WithoutCancel(ctx),
						conn,
						e.Reason,
					)
				}
				return
			}
			if len(connIds) == 0 {
				return
			}
			for _, connId := range connIds {
				if chainsyncResyncReintersects(e.Reason) &&
					o.claimLostCursorReintersect(connId, e.Reason) &&
					o.startChainsyncReintersect(ctx, connId, e.Reason) {
					continue
				}
				//nolint:contextcheck // address normalization bounds its own DNS lookup
				o.closeConnectionForChainsyncResync(connId, e.Reason)
			}
		},
	)
}

// localRollbackReintersectsInbound re-intersects connId's chainsync client in
// place when the connection was dialed by the peer, and reports whether it did
// so. A local rollback with no recoverable peer history otherwise closes the
// connection so peer governance redials it from the new intersect points. On
// an inbound connection the close also ends the session our server runs for
// the peer that dialed us, and governance does not redial a peer it knows only
// from that connection.
func (o *Ouroboros) localRollbackReintersectsInbound(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	reason string,
) bool {
	if o.chainsyncState == nil {
		return false
	}
	outbound, tracked := o.chainsyncState.ClientStartedAsOutbound(connId)
	if !tracked || outbound {
		return false
	}
	return o.startChainsyncReintersect(ctx, connId, reason)
}

// chainsyncResyncReintersects reports whether a re-sync reason is recovered by
// re-intersecting the live client in place. Local cursor recoveries qualify.
// A reason that blames the peer closes the connection and denies the peer, and
// the ingest release closes every tracked client because their cursors froze
// with the hold.
func chainsyncResyncReintersects(reason string) bool {
	switch reason {
	case event.ChainsyncResyncReasonNetworkIngestReleased,
		event.ChainsyncResyncReasonLocalLedgerRollback:
		return false
	}
	// A cursor that lost its place is recovered by a fresh intersection too,
	// but unlike the local reasons it can also mean a peer the node cannot
	// follow; see claimLostCursorReintersect.
	if reason == event.ChainsyncResyncReasonRollbackNotFound {
		return true
	}
	return event.IsLocalChainsyncResyncReason(reason) &&
		!chainsyncResyncDeniesPeer(reason)
}

// chainsyncLostCursorReintersectCooldown is how long after re-intersecting a
// connection for a lost cursor the next such resync closes it instead.
const chainsyncLostCursorReintersectCooldown = 30 * time.Second

// claimLostCursorReintersect reports whether a resync for reason may
// re-intersect connId in place. Every reason but "rollback point not found"
// may. That one is raised when a header does not fit and its ancestry is
// unknown, or a rollback names a point the node does not hold. While syncing
// it is nearly always the local view of an honest peer's cursor gone stale,
// which a fresh intersection repairs. A peer on a chain the node cannot follow
// raises it again from every intersection, so a repeat within
// chainsyncLostCursorReintersectCooldown closes the connection, as every such
// resync used to, and the peer governor's reconnect backoff applies.
func (o *Ouroboros) claimLostCursorReintersect(
	connId ouroboros.ConnectionId,
	reason string,
) bool {
	if reason != event.ChainsyncResyncReasonRollbackNotFound {
		return true
	}
	now := time.Now()
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	if run := o.chainsyncReintersecting[connId]; run != nil && !run.settled {
		// The run in progress absorbs this resync.
		return true
	}
	if last, ok := o.chainsyncLostCursorReintersects[connId]; ok &&
		now.Sub(last) < chainsyncLostCursorReintersectCooldown {
		return false
	}
	o.chainsyncLostCursorReintersects[connId] = now
	return true
}

// closeConnectionForChainsyncResync drops connId's observed header history and
// closes the connection so peer governance reconnects with fresh intersect
// points. It is the outcome of every re-sync that is not recovered in place.
func (o *Ouroboros) closeConnectionForChainsyncResync(
	connId ouroboros.ConnectionId,
	reason string,
) {
	o.denyDivergentChainsyncPeer(connId, reason)
	if o.chainsyncState != nil {
		o.chainsyncState.ClearObservedHeaderHistory(connId)
	}
	if o.connManager == nil {
		return
	}
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil {
		return
	}
	o.config.Logger.Info(
		"closing connection for fresh chainsync",
		"connection_id", connId.String(),
		"reason", reason,
	)
	_ = o.connManager.CloseConnectionWithReason(
		context.Background(),
		conn,
		reason,
	)
}

// chainsyncReintersectRun is one in-place re-intersect of a chainsync client.
type chainsyncReintersectRun struct {
	// client is the client being re-intersected. A connection that replaces
	// it under the same ID has a different client.
	client *ochainsync.Client
	// settled is set once the client found the new intersection. A resync
	// that arrives later is not absorbed by the run: the run has already
	// trimmed the history and dropped the resync marker.
	settled bool
	// absorbed is set when a resync arrives while the run is unsettled. The
	// run may already have built its intersect points, and a local rollback
	// can remove a block among them, so the intersection the peer then picks
	// is not settled: the run re-intersects again with fresh points.
	absorbed bool
	// again is set when the client found an intersection that was not
	// settled because a resync had been absorbed; the run re-intersects.
	again bool
	// preserveReplies keeps validating the ordered replies already requested
	// when a local verification-context change caused the re-intersection.
	// Those descendants can resolve the deferred competing chain while the
	// request window drains. Cursor-gap and rollback recoveries leave this
	// false because their old replies no longer describe a usable cursor.
	preserveReplies bool
	// awaitsPeer leaves the drain of an outbound connection to the
	// protocol's own timers: the recovery comes from a healthy peer, which
	// may have nothing new to send for longer than the watchdog.
	awaitsPeer bool
}

// chainsyncReintersectAwaitsPeer reports whether a re-intersect for reason
// must not be timed out while it waits for the peer's next block.
func chainsyncReintersectAwaitsPeer(reason string) bool {
	return chainsyncReintersectPreservesReplies(reason) ||
		reason == event.ChainsyncResyncReasonWithheldCandidateAncestry
}

func chainsyncReintersectPreservesReplies(reason string) bool {
	switch reason {
	case event.ChainsyncResyncReasonHeaderValidationRecovery,
		event.ChainsyncResyncReasonHeaderAuthorizationChanged,
		event.ChainsyncResyncReasonForecastCorroborationRecovery:
		return true
	default:
		return false
	}
}

// startChainsyncReintersect re-intersects connId's chainsync client in the
// background and reports whether it took ownership of the resync. It returns
// false when the connection has no running client to re-intersect, so the
// caller closes instead. A resync that arrives while a run for the same client
// has not yet found its intersection is absorbed by that run.
//
// Reintersect drains every reply already requested before it sends
// FindIntersect, and callbacks keep running meanwhile, so it must not run on
// the event bus goroutine or a chainsync callback.
func (o *Ouroboros) startChainsyncReintersect(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	reason string,
) bool {
	if o.connManager == nil {
		return false
	}
	conn := o.connManager.GetConnectionById(connId)
	if conn == nil || conn.ChainSync() == nil ||
		conn.ChainSync().Client == nil {
		return false
	}
	client := conn.ChainSync().Client
	o.chainsyncReintersectMu.Lock()
	if prev := o.chainsyncReintersecting[connId]; prev != nil &&
		prev.client == client && !prev.settled {
		prev.absorbed = true
		prev.preserveReplies = prev.preserveReplies &&
			chainsyncReintersectPreservesReplies(reason)
		prev.awaitsPeer = prev.awaitsPeer &&
			chainsyncReintersectAwaitsPeer(reason)
		o.chainsyncReintersectMu.Unlock()
		o.config.Logger.Debug(
			"chainsync re-intersect already running",
			"connection_id", connId.String(),
			"reason", reason,
		)
		return true
	}
	run := &chainsyncReintersectRun{
		client:          client,
		preserveReplies: chainsyncReintersectPreservesReplies(reason),
		awaitsPeer:      chainsyncReintersectAwaitsPeer(reason),
	}
	o.chainsyncReintersecting[connId] = run
	o.chainsyncReintersectMu.Unlock()
	go func() {
		defer func() {
			o.chainsyncReintersectMu.Lock()
			if o.chainsyncReintersecting[connId] == run {
				delete(o.chainsyncReintersecting, connId)
			}
			o.chainsyncReintersectMu.Unlock()
		}()
		o.reintersectChainsyncClient(ctx, connId, client, reason)
	}()
	return true
}

// reintersectChainsyncClient moves client, connId's running client, to the
// ledger's current intersect points, keeping the connection and the evidence
// the peer delivered at or below the new intersection. Any failure, including
// the watchdog expiring, falls back to closing the connection, unless another
// connection has replaced it under connId.
func (o *Ouroboros) reintersectChainsyncClient(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	client *ochainsync.Client,
	reason string,
) {
	point, err := o.reintersectWithWatchdog(ctx, connId, client)
	for err == nil && o.takeChainsyncReintersectAgain(connId, client) {
		o.config.Logger.Debug(
			"chainsync re-intersect absorbed a resync, re-intersecting with fresh points",
			"connection_id",
			connId.String(),
			"reason",
			reason,
		)
		point, err = o.reintersectWithWatchdog(ctx, connId, client)
	}
	if err == nil {
		// chainsyncClientIntersectFound has already trimmed the history and
		// dropped the resync marker.
		o.config.Logger.Info(
			"re-intersected chainsync in place",
			"connection_id", connId.String(),
			"reason", reason,
			"slot", point.Slot,
		)
		return
	}
	if errors.Is(err, ochainsync.ErrStopSyncProcess) {
		// A callback stopped the sync on purpose, as a network ingest hold
		// does; the owner of that decision restarts it.
		return
	}
	if conn := o.connManager.GetConnectionById(connId); conn == nil ||
		conn.ChainSync() == nil || conn.ChainSync().Client != client {
		// The history and connection under connId now belong to its
		// replacement.
		o.config.Logger.Debug(
			"chainsync re-intersect failed on a closed connection",
			"connection_id", connId.String(),
			"reason", reason,
			"error", err,
		)
		return
	}
	o.config.Logger.Warn(
		"chainsync re-intersect failed, closing connection",
		"connection_id", connId.String(),
		"reason", reason,
		"error", err,
	)
	//nolint:contextcheck // address normalization bounds its own DNS lookup
	o.closeConnectionForChainsyncResync(connId, reason)
}

// takeChainsyncReintersectAgain reports whether connId's running re-intersect
// of client found an intersection it left unsettled because a resync was
// absorbed meanwhile, and clears that mark: the caller re-intersects again.
func (o *Ouroboros) takeChainsyncReintersectAgain(
	connId ouroboros.ConnectionId,
	client *ochainsync.Client,
) bool {
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	run := o.chainsyncReintersecting[connId]
	if run == nil || run.client != client || !run.again {
		return false
	}
	run.again = false
	return true
}

// reintersectWithWatchdog builds connId's intersect points and runs
// Reintersect on client, returning its intersection point. Building the points
// is bounded by chainsyncReintersectTimeout, since the ledger read behind them
// can block. Reintersect is bounded by it too, unless the peer dialed the
// connection or the run still awaits the peer (see
// chainsyncReintersectAwaitsPeer).
//
// Reintersect first drains every request already sent, and a client parked
// at the peer's tip drains only when the peer sends its next block, which can
// be minutes away. Closing an inbound connection also ends the session our
// server runs for the peer, and peer governance does not redial it, so an
// inbound re-intersect is left to the chainsync protocol's own state timers:
// MustReply bounds a peer that never sends the block, and the intersect
// timeout bounds its answer to FindIntersect. Either expiring closes the
// connection. A header recovery is not a peer fault, so an outbound
// connection is left to the same timers rather than closed for a block gap
// longer than the watchdog. The watchdog re-arms while the run awaits the
// peer: a resync absorbed meanwhile for another reason restores the bound,
// and once the peer has answered FindIntersect the local handoff of the new
// cursor gets one more period. On a watchdog expiry the abandoned call returns
// once the caller closes the connection.
func (o *Ouroboros) reintersectWithWatchdog(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	client *ochainsync.Client,
) (ocommon.Point, error) {
	boundReintersect := o.chainsyncReintersectBoundsDrain(connId)
	opCtx, cancel := context.WithTimeout(ctx, o.chainsyncReintersectTimeout)
	defer cancel()
	type result struct {
		point ocommon.Point
		err   error
	}
	done := make(chan result, 1)
	pointsBuilt := make(chan struct{})
	go func() {
		points, err := o.buildDefaultChainsyncIntersectPoints(opCtx, connId)
		if err != nil {
			done <- result{err: err}
			return
		}
		if opCtx.Err() != nil {
			// The caller has given up and may already be closing.
			done <- result{err: opCtx.Err()}
			return
		}
		close(pointsBuilt)
		point, _, err := client.Reintersect(points)
		done <- result{point: point, err: err}
	}()
	watchdog := opCtx.Done()
	// recheck re-arms the watchdog while the run awaits the peer.
	var recheck <-chan time.Time
	handoffArmed := false
	for {
		select {
		case r := <-done:
			return r.point, r.err
		case <-ctx.Done():
			return ocommon.Point{}, ctx.Err()
		case <-watchdog:
		case <-recheck:
		}
		if ctx.Err() != nil {
			return ocommon.Point{}, ctx.Err()
		}
		select {
		case <-pointsBuilt:
			// Only the drain or the peer's answer is pending.
			watchdog = nil
			if !boundReintersect {
				recheck = nil
				continue
			}
			waits, settled := o.chainsyncReintersectAwaitingPeer(
				connId,
				client,
			)
			if waits && (!settled || !handoffArmed) {
				handoffArmed = settled
				recheck = time.After(o.chainsyncReintersectTimeout)
				continue
			}
		default:
		}
		return ocommon.Point{}, errors.New("re-intersect timed out")
	}
}

// chainsyncReintersectAwaitingPeer reports whether connId's running
// re-intersect of client still awaits the peer without a bound, and whether
// the run has settled at the peer's intersection. A resync absorbed by the run
// clears waits unless its reason awaits the peer too.
func (o *Ouroboros) chainsyncReintersectAwaitingPeer(
	connId ouroboros.ConnectionId,
	client *ochainsync.Client,
) (waits, settled bool) {
	o.chainsyncReintersectMu.Lock()
	defer o.chainsyncReintersectMu.Unlock()
	run := o.chainsyncReintersecting[connId]
	if run == nil || run.client != client {
		return false, false
	}
	return run.awaitsPeer, run.settled
}

// chainsyncReintersectBoundsDrain reports whether the watchdog bounds connId's
// Reintersect call as well as building its points. It does unless the chainsync
// state tracks connId's client as started on a connection the peer dialed.
func (o *Ouroboros) chainsyncReintersectBoundsDrain(
	connId ouroboros.ConnectionId,
) bool {
	if o.chainsyncState == nil {
		return true
	}
	outbound, tracked := o.chainsyncState.ClientStartedAsOutbound(connId)
	return !tracked || outbound
}

func (o *Ouroboros) instrumentChainsyncFindIntersect(
	fn func(ochainsync.CallbackContext, []ocommon.Point) (ocommon.Point, ochainsync.Tip, error),
	trackActivity bool,
) func(ochainsync.CallbackContext, []ocommon.Point) (ocommon.Point, ochainsync.Tip, error) {
	return func(
		ctx ochainsync.CallbackContext,
		points []ocommon.Point,
	) (ocommon.Point, ochainsync.Tip, error) {
		endActivity := o.beginTrustedNtCActivity(
			trackActivity,
			ctx.ConnectionId,
			ochainsync.ProtocolIdNtC,
		)
		defer endActivity()
		start := time.Now()
		p, t, err := fn(ctx, points)
		o.recordProtocolMessage("chainsync", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return p, t, err
	}
}

// instrumentChainsyncRequestNext wraps the RequestNext callback. Note
// that chainsyncServerRequestNext does some synchronous work (initial
// rollback, AddClient bookkeeping) then dispatches the Next-block fetch
// to a goroutine. The metric outcome reflects only the synchronous path;
// errors during async block delivery are logged but not surfaced here.
func (o *Ouroboros) instrumentChainsyncRequestNext(
	fn func(ochainsync.CallbackContext) error,
) func(ochainsync.CallbackContext) error {
	return func(ctx ochainsync.CallbackContext) error {
		start := time.Now()
		err := fn(ctx)
		o.recordProtocolMessage("chainsync", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}

func (o *Ouroboros) instrumentChainsyncRollBackward(
	fn func(ochainsync.CallbackContext, ocommon.Point, ochainsync.Tip) error,
) func(ochainsync.CallbackContext, ocommon.Point, ochainsync.Tip) error {
	return func(
		ctx ochainsync.CallbackContext,
		point ocommon.Point,
		tip ochainsync.Tip,
	) error {
		start := time.Now()
		err := fn(ctx, point, tip)
		o.recordProtocolMessage("chainsync", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}

// decodeChainsyncHeader decodes a chain-sync block header, choosing the decoder
// by block type. On the Musashi prototype network, a block tagged Conway (block
// type 7) is either a standard ten-field Conway header, which the relays send
// for the early chain, or one with the Leios header extension
// (leios_certified/leios_announcement) in place, which gouroboros' strict
// Conway header decoder rejects. The strict decoder runs first and only a
// twelve-field body falls back to the Dijkstra header path, which handles the
// trailing extension. All other networks and block types decode exactly as
// before.
func (o *Ouroboros) decodeChainsyncHeader(
	blockType uint,
	raw []byte,
) (header gledger.BlockHeader, err error) {
	defer func() {
		if err == nil && header != nil {
			header.Hash()
		}
	}()
	if o.config.NetworkMagic == ouroboros.NetworkCardanoMusashi.NetworkMagic &&
		blockType == gledger.BlockTypeConway {
		header, err = gledger.NewBlockHeaderFromCbor(blockType, raw)
		if err == nil {
			return header, nil
		}
		// Only the earlier prototype layout, a Conway-tagged header with the
		// two Leios fields, reaches the Dijkstra decoder; a ten-field Conway
		// header is decoded above.
		if !hasLeiosExtendedConwayHeaderBody(raw) {
			return nil, err
		}
		dijkstraHeader, dErr := gdijkstra.NewDijkstraBlockHeaderFromCbor(raw)
		if dErr != nil {
			return nil, fmt.Errorf("%w; Leios extension decode: %w", err, dErr)
		}
		if err := requireLeiosHeaderExtension(dijkstraHeader); err != nil {
			return nil, err
		}
		return dijkstraHeaderWithHashEncoding(
			dijkstraHeader,
			o.dijkstraHeaderHashEncoding(),
		), nil
	}
	header, err = gledger.NewBlockHeaderFromCbor(blockType, raw)
	if err == nil && blockType == gledger.BlockTypeDijkstra &&
		o.requiresLeiosDijkstraHeader() {
		if err := requireLeiosHeaderExtension(header); err != nil {
			return nil, err
		}
	}
	if err == nil || blockType != gledger.BlockTypeByronEbb {
		// The caller wraps decode errors with the block type.
		return header, err
	}
	// Some dingo peers have sent a complete Byron EBB in the NtN header
	// payload. A complete EBB is an array of its header, body, and extra data,
	// so the header decoder rejects it at ConsensusData. Decode that one legacy
	// representation as a block and return its header; the regular path above
	// remains the only path for all other block types and correctly encoded EBB
	// headers.
	block, blockErr := gledger.NewBlockFromCbor(blockType, raw)
	if blockErr != nil {
		// Report the header decode error; the EBB fallback is only a retry.
		return nil, err
	}
	return block.Header(), nil
}

// chainsyncClientRollForwardRaw decodes the raw header itself (via
// decodeChainsyncHeader, through the shared decode cache) and forwards the
// decoded header to the shared RollForward handler. dingo takes the raw
// callback so it can apply the Musashi-scoped Conway-with-Leios-header
// decode; using the decoded callback would let gouroboros' strict decode fail
// before dingo can intervene.
//
// Every chainsync-connected peer delivers a header for each new point at
// roughly the same time, so -- like blockfetchClientBlockRaw -- the decode is
// keyed by content hash and shared across connections instead of repeated
// once per connection.
func (o *Ouroboros) chainsyncClientRollForwardRaw(
	ctx ochainsync.CallbackContext,
	blockType uint,
	blockData []byte,
	tip ochainsync.Tip,
) error {
	// A held header is dropped, so it is not worth decoding.
	if o.recordHeldChainsyncTip(ctx.ConnectionId, tip) {
		return ochainsync.ErrStopSyncProcess
	}
	// Record arrival at the raw network callback boundary. Header decoding can
	// block behind another peer's in-flight decode of the same bytes, so a
	// timestamp taken by the decoded handler would already include local work.
	arrivalTime := time.Now()
	var decodeSpan trace.Span
	decodeOutcome := o.recordHeaderDecodeCacheOutcome
	if tracing.Complete() {
		_, decodeSpan = tracing.StartAt(
			o.tracingContext(),
			"block.header.decode",
			arrivalTime,
			attribute.String("peer.connection_id", ctx.ConnectionId.String()),
			attribute.Int("header.size", len(blockData)),
			tracing.Unsigned("block.type", uint64(blockType)),
			tracing.Unsigned(
				"protocol.session",
				tracing.ProtocolSession(ctx.Context()),
			),
		)
		decodeSpan.AddEvent(
			"header.raw_received",
			trace.WithTimestamp(arrivalTime),
		)
		span := decodeSpan
		decodeOutcome = func(decoded bool) {
			span.SetAttributes(attribute.Bool("decode.executed", decoded))
			o.recordHeaderDecodeCacheOutcome(decoded)
		}
	}
	key := hashDecodeInput(blockType, blockData)
	cacheBytes := decodeCacheChargeForRaw(len(blockData))
	if !hasCborArrayEnvelope(blockData) {
		cacheBytes = int(^uint(0) >> 1)
	}
	header, err := decodeWithPanicSafeMetricsSized(
		o.headerDecodeCache,
		key,
		cacheBytes,
		true,
		func() (gledger.BlockHeader, error) {
			return o.decodeChainsyncHeader(blockType, blockData)
		},
		decodeOutcome,
	)
	if decodeSpan != nil {
		decodedAt := time.Now()
		if err == nil && header != nil {
			decodeSpan.SetAttributes(
				attribute.String(
					"block.hash",
					hex.EncodeToString(header.Hash().Bytes()),
				),
			)
		}
		decodeErr := err
		if header == nil && decodeErr == nil {
			decodeErr = errors.New("decoded nil header with no error")
		}
		tracing.EndAt(decodeSpan, decodeErr, decodedAt)
	}
	if err != nil {
		return fmt.Errorf(
			"decode chain-sync header (block type %d): %w",
			blockType,
			err,
		)
	}
	if header == nil {
		// decodeCache's contract is (nil value, non-nil err) on failure, but
		// that is a convention on decodeFn, not something the generic cache
		// itself enforces -- guard explicitly rather than trust it silently.
		return fmt.Errorf(
			"decode chain-sync header (block type %d): decoded nil header with no error",
			blockType,
		)
	}
	if blockType == gledger.BlockTypeDijkstra {
		o.startLeiosForDijkstraPeer(ctx.ConnectionId)
	}
	return o.chainsyncClientRollForwardAt(
		ctx,
		blockType,
		header,
		tip,
		arrivalTime,
	)
}

func (o *Ouroboros) instrumentChainsyncRollForwardRaw(
	fn func(ochainsync.CallbackContext, uint, []byte, ochainsync.Tip) error,
) func(ochainsync.CallbackContext, uint, []byte, ochainsync.Tip) error {
	return func(
		ctx ochainsync.CallbackContext,
		blockType uint,
		blockData []byte,
		tip ochainsync.Tip,
	) error {
		start := time.Now()
		err := fn(ctx, blockType, blockData, tip)
		o.recordProtocolMessage("chainsync", err, time.Since(start))
		// The instrumented callback's error passes through unchanged.
		return err
	}
}
