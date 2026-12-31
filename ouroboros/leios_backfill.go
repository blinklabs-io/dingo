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
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	oleiosfetch "github.com/blinklabs-io/gouroboros/protocol/leiosfetch"
)

// leiosFetchRequestContext returns a context bounding a single leios-fetch
// client request, derived from parent so a cancelled caller (shutdown, or a
// backfill whose ledger-side budget has elapsed) does not leave a request
// parked. gouroboros no longer applies a protocol-level timeout to the block
// and block-txs states, because a timeout there fires SendError and tears down
// the whole multiplexed connection (killing the chainsync/blockfetch on the
// same bearer). Each request must therefore carry its own deadline. When an
// attempt deadline is set (the by-point backfill path) the request is bounded
// by it; otherwise (tip-driven fetches) it falls back to
// leiosFetchResponseTimeout. On expiry the request returns a normal error and
// the caller fails over to another peer, leaving the shared connection intact.
//
// Expiry is not free: the gouroboros client abandons its request slot, which
// stays busy until the peer's late response drains it, so every later request
// on that connection reports ErrRequestSlotAbandoned. That is why the backfill
// classifies an abandoned slot as a dead connection rather than a cooldown
// (see classifyLeiosFetchFailure).
//
// When parent already carries a deadline no later than the requested one, this
// derives the request context with context.WithCancel(parent) instead of
// context.WithDeadline(parent, deadline), reusing the parent's own
// cancellation rather than arming a second, independent timer for what is, in
// effect, the same deadline.
//
// This is not merely an optimization. context.WithDeadline only takes that
// shortcut itself when the parent's deadline is *strictly earlier* than the
// requested one; given two deadlines that are equal -- or, under clock skew or
// scheduling delay, off by a few microseconds in either direction -- Go's own
// check does not apply and a second, independent timer is armed alongside the
// parent's. That second timer can then fire fractionally before the parent's
// own does, so a caller reading the parent context's Err() immediately after
// the request returns (as fetchEndorserBlockOnConn's cooldown classification
// does) can observe it as not-yet-expired even though the request failed on
// what is, in effect, the caller's own deadline -- misattributing a caller
// timeout to the peer (dingo flake: TestFetchEndorserBlockByPointDeadlineDoesNotCoolDownPeer).
// Reusing the parent's own cancellation instead of a second timer closes that
// window structurally: there is then only one context object and one
// cancellation to observe.
//
// A deadline genuinely earlier than the parent's still gets its own timer, as
// before: that attempt is meant to fail over to another connection before the
// caller's own budget elapses, and ctx.Err() being nil in that case correctly
// means the caller has not given up.
func leiosFetchRequestContext(
	parent context.Context,
	deadline time.Time,
) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	if deadline.IsZero() {
		return context.WithTimeout(
			parent,
			leiosFetchResponseTimeout,
		)
	}
	parentDeadline, hasParentDeadline := parent.Deadline()
	if leiosFetchRequestContextReusesParent(
		parentDeadline,
		hasParentDeadline,
		deadline,
	) {
		return context.WithCancel(parent)
	}
	return context.WithDeadline(parent, deadline)
}

// leiosFetchRequestContextReusesParent reports whether leiosFetchRequestContext
// should derive the request context from parent's own cancellation
// (context.WithCancel) rather than arming an independent deadline timer
// (context.WithDeadline) for deadline. It is a separate, directly-testable
// predicate because the race it prevents -- two independent timers targeting
// the same or nearly the same instant -- cannot be forced deterministically
// through the timers themselves; asserting the decision is the reliable way
// to pin the boundary. See leiosFetchRequestContext's doc comment for why the
// equal-deadline case matters: context.WithDeadline only reuses parent's own
// timer when parentDeadline is *strictly* earlier than deadline, so an equal
// (or, under skew, marginally later) parentDeadline still gets its own timer
// without this check.
func leiosFetchRequestContextReusesParent(
	parentDeadline time.Time,
	hasParentDeadline bool,
	deadline time.Time,
) bool {
	return hasParentDeadline && !parentDeadline.After(deadline)
}

// leiosBackfillConnCursor rotates the starting connection across backfill
// requests so concurrent fetches spread over the available relay connections
// instead of contending on a single connection's fetch guard.
var leiosBackfillConnCursor atomic.Uint64

// leiosBackfillConnCooldown is how long the backfill connection selector skips a
// leios-fetch connection after a failed or timed-out fetch, so it prefers
// healthy connections instead of repeatedly retrying a stalled or flaky one. It
// only falls back to a cooled-down connection when no healthy connection is
// available, so every connection is still eventually tried.
const leiosBackfillConnCooldown = 20 * time.Second

// leiosBackfillConnCooldownMax caps the escalated per-connection backfill
// cooldown so a persistently-failing connection is deprioritized aggressively
// but its cooldown never grows without bound (it is still eventually retried
// when no healthy connection is available).
const leiosBackfillConnCooldownMax = 5 * time.Minute

// leiosBackfillConnCooldownMaxShift bounds the exponential cooldown escalation
// (base << shift) so the shift can never overflow the duration; the cap above
// is reached well before this bound (20s << 4 = 320s > 5m), so this is only a
// safety ceiling on the shift amount.
const leiosBackfillConnCooldownMaxShift = 5

// leiosBackfillPerAttemptTimeout bounds how long a single by-point backfill
// attempt on one connection may run before it is abandoned so
// FetchEndorserBlockByPoint can fail over to another connection. Without it, a
// slow-but-alive relay that keeps dribbling transactions within the leios-fetch
// protocol per-message timeout (so that timeout never fires) parks the whole
// ledger apply loop on one peer for minutes. It is deliberately
// well under the ledger-side leiosBackfillMaxWait (2m) so several connections
// can be tried within one await window, yet comfortably above the few seconds a
// legitimately large endorser block takes to serve, so a healthy fetch is never
// cut short.
const leiosBackfillPerAttemptTimeout = 30 * time.Second

// leiosBackfillTotalBudget bounds one FetchEndorserBlockByPoint call when the
// caller supplies no deadline of its own. It matches the ledger-side
// leiosBackfillMaxWait so a caller that waits for this fetch and a caller that
// bounds it agree on how long a single by-point fetch may run.
const leiosBackfillTotalBudget = 2 * time.Minute

var errLeiosBackfillConnBusy = errors.New(
	"leios backfill: connection fetch already in progress",
)

// leiosFetchFailureClass is how a failed by-point fetch attempt on one
// connection is classified, so a momentarily busy connection, a stalled one,
// and one whose leios-fetch protocol can never answer again each get the
// failover weight they need rather than one shared cooldown.
type leiosFetchFailureClass int

const (
	// leiosFetchFailureNone is a successful attempt.
	leiosFetchFailureNone leiosFetchFailureClass = iota
	// leiosFetchFailureBusy means another fetch held this connection's guard.
	// Not a peer fault and not even an attempt: no cooldown, no failover
	// weight, and the connection stays a first-class candidate.
	leiosFetchFailureBusy
	// leiosFetchFailureDead means this connection's leios-fetch protocol cannot
	// complete any further request. The gouroboros client's request slot is
	// left busy-and-abandoned when a request's context expires before the peer
	// answers, and only that late response can drain it, so every subsequent
	// request returns ErrRequestSlotAbandoned. No cooldown can repair it: the
	// connection must be replaced.
	leiosFetchFailureDead
	// leiosFetchFailureLocal means this node's own LeiosDB write failed or was
	// refused. The peer did nothing wrong and every other candidate would hit
	// the same store, so the connection's cooldown is left as it was and the
	// caller does not fail over.
	leiosFetchFailureLocal
	// leiosFetchFailureTransient is everything else -- a stalled peer, a
	// deadline overrun, wrong or incomplete bytes. Escalating cooldown, retry
	// later.
	leiosFetchFailureTransient
)

// classifyLeiosFetchFailure maps a by-point fetch attempt's error to the
// failover weight it deserves.
func classifyLeiosFetchFailure(err error) leiosFetchFailureClass {
	switch {
	case err == nil:
		return leiosFetchFailureNone
	case errors.Is(err, errLeiosBackfillConnBusy):
		return leiosFetchFailureBusy
	case errors.Is(err, errLeiosPersistWrite),
		errors.Is(err, errLeiosPersistStopped):
		return leiosFetchFailureLocal
	case errors.Is(err, oleiosfetch.ErrRequestSlotAbandoned),
		errors.Is(err, protocol.ErrProtocolShuttingDown):
		return leiosFetchFailureDead
	default:
		return leiosFetchFailureTransient
	}
}

// leiosBackfillAttemptBudget divides the remaining fetch budget across the
// connections still to be tried. Splitting it means a multi-peer failover still
// bounds each peer at leiosBackfillPerAttemptTimeout, while the
// last remaining candidate -- the normal case on a topology with a single Leios
// relay -- gets the whole remainder instead of having its only attempt truncated
// at 30s with nothing to fail over to, which is what turned a slow relay into a
// permanent wedge.
func leiosBackfillAttemptBudget(
	remaining time.Duration,
	candidatesLeft int,
) time.Duration {
	if remaining <= 0 {
		return 0
	}
	if candidatesLeft < 1 {
		candidatesLeft = 1
	}
	share := remaining / time.Duration(candidatesLeft)
	share = max(share, leiosBackfillPerAttemptTimeout)
	return min(share, remaining)
}

// leiosBackfillAffinityWindow is how recently a connection must have served a
// backfill fetch to be preferred (positive peer affinity) over never-tried
// connections. It complements the per-connection failure cooldown: cooldown
// pushes recently-failed connections to the back, affinity pulls
// recently-succeeded ones to the front. It is generous because a connection that
// served an endorser block is known-good; the preference only reorders the
// attempt sequence, never excludes a connection.
const leiosBackfillAffinityWindow = 2 * time.Minute

// FetchEndorserBlockByPoint fetches the endorser block identified by
// (ebSlot, ebHash) -- its manifest and all transaction bodies -- over
// leios-fetch and caches it, so EndorserBlockTxsByHash subsequently returns it.
//
// Unlike the tip path (which waits for the relay to diffuse an endorser block
// it is already pushing), this requests the block by point. A node serves the
// endorser blocks its chain certifies however old they are, so this backfills
// the endorser-resident outputs of older ranking blocks during catch-up rather
// than leaving the UTxO set incomplete and trusting the chain. It satisfies
// ledger.EndorserBlockFetcherFunc.
//
// ctx bounds the whole call: every connection attempt, and the gap between
// them, come out of one budget (the caller's deadline, or
// leiosBackfillTotalBudget when it has none), so a caller that also waits for
// the result cannot be outlived by the fetch it started.
//
// Each attempt's outcome is classified (classifyLeiosFetchFailure) rather than
// folded into one cooldown:
//
//   - busy: another fetch holds this connection's guard. Not an attempt; the
//     connection keeps its place and its budget share is not consumed. When
//     every usable connection was busy and ctx is marked
//     ledger.WithRequiredEndorserBlockFetch, the fetch then waits for the
//     preferred busy connection within ctx and the overall budget.
//   - dead: this connection's leios-fetch request slot is permanently
//     abandoned. A cooldown cannot repair it, so the connection is recycled
//     (one request per connection) and ordered last; the replacement dialled by
//     peer governance is what makes failover real.
//   - transient: escalating per-connection cooldown.
//
// The leios-fetch protocol has no absence reply for a Block or BlockTxs
// request, and cardano-node closes the connection of a peer that requests an
// endorser block or transactions it does not hold. Only peers known to hold
// this endorser block are asked (leiosPeerHoldsEndorserBlock); when there is
// none the fetch fails with ledger.ErrEndorserBlockFetchNoPeer and the caller
// retries.
//
// A peer that is asked and never answers ends its attempt at the attempt
// deadline as transient and the next candidate is tried; the unanswered
// request leaves that connection's request slot abandoned, so the next request
// on it is classified dead.
func (o *Ouroboros) FetchEndorserBlockByPoint(
	ctx context.Context, //nolint:contextcheck // literal-nil fallback
	ebSlot uint64,
	ebHash []byte,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	// The caller's point comes from the ranking block being applied, so it is
	// authoritative for this endorser block's slot. Reconcile any entry cached
	// from a peer offer before an announcement corroborated it: a matching
	// entry is promoted (and published) here, a contradicting one is evicted so
	// the fetch below replaces it rather than serving a poisoned slot to the
	// ledger.
	if publish := o.bindLeiosEndorserBlockSlot(ebHash, ebSlot); publish != nil {
		publish()
	}
	// The lookup is keyed by (slot, hash): loadLeiosEBFromDB's blob reload
	// only satisfies this specific occurrence when its persisted slot
	// actually matches ebSlot, so a stale reload of a different occurrence
	// cannot satisfy this check.
	// A cached entry whose write failed is retried here: the ledger would
	// otherwise be told the block is available when it would not survive a
	// restart. A durable one is served without touching a peer.
	if data, ok := o.lookupLeiosEndorserBlock(ebSlot, ebHash); ok &&
		data.completeTxCache() && data.slotVerified {
		return o.ensureLeiosEndorserBlockDurable(data)
	}
	if o.connManager == nil {
		return errors.New("leios backfill: no connection manager")
	}
	connIds := o.connManager.LeiosFetchConnectionIds()
	if len(connIds) == 0 {
		return fmt.Errorf(
			"leios backfill: %w",
			ledger.ErrEndorserBlockFetchNoPeer,
		)
	}
	return o.fetchEndorserBlockByPointWithConnections(
		ctx,
		ebSlot,
		ebHash,
		connIds,
		o.connManager.GetConnectionById,
	)
}

// leiosPeerHoldsEndorserBlock reports whether the peer on connId is known to
// hold the whole endorser block at point: it offered the transactions, or its
// chain has the ranking block that certifies the endorser block, which a node
// selects only once it holds them. An announcement or a body offer does not
// show that the peer holds the transactions.
func (o *Ouroboros) leiosPeerHoldsEndorserBlock(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	point ocommon.Point,
) bool {
	if o.leiosPeerOfferedClosure(leiosConnectionIdString(connId), point) {
		return true
	}
	certifier, ok := ledger.CertifyingBlock(ctx)
	return ok && o.peerChainHasBlock(ctx, connId, certifier)
}

// peerChainHasBlock reports whether the chain the peer on connId has delivered
// is known to have block on it: the peer's retained history holds block, or a
// point of the peer's chain above block descends from block on the local chain.
// That point is the first one retained above block or, when the local chain
// does not hold it, the newest one that was found on the local chain as the
// peer delivered it. A history that merely starts above block proves nothing,
// since a peer on a fork that left before block has one too.
func (o *Ouroboros) peerChainHasBlock(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	block ocommon.Point,
) bool {
	if o.chainsyncState == nil {
		return false
	}
	point, ok := o.chainsyncState.ClientProtocolChainFrom(connId, block.Slot)
	if ok && point.Slot == block.Slot {
		return bytes.Equal(point.Hash, block.Hash)
	}
	if o.ledgerState == nil {
		return false
	}
	local := o.ledgerState.Chain()
	// Two reads describe one chain only while nothing is withdrawn between
	// them: a fork switch could otherwise pair a block the chain dropped with a
	// point it gained.
	withdrawals := local.WithdrawalGeneration()
	// A peer delivers headers ahead of their blocks, so its point may still be
	// queued. The queue is read first because a queued header becomes a block.
	holds := func(p ocommon.Point) bool {
		return local.HoldsQueuedHeader(p) || local.HoldsPoint(ctx, p)
	}
	if !ok || !holds(point) {
		// The retained history can start inside a fork the local chain has not
		// adopted, above every block the two share. The local chain may have
		// withdrawn the recorded point since, so it is checked again here.
		point, ok = o.chainsyncState.ClientVerifiedPoint(connId)
		if !ok || point.Slot < block.Slot ||
			(point.Slot == block.Slot &&
				!bytes.Equal(point.Hash, block.Hash)) ||
			!holds(point) {
			return false
		}
	}
	return local.HoldsPoint(ctx, block) &&
		local.WithdrawalGeneration() == withdrawals
}

func (o *Ouroboros) fetchEndorserBlockByPointWithConnections(
	ctx context.Context,
	ebSlot uint64,
	ebHash []byte,
	connIds []ouroboros.ConnectionId,
	getConnection func(ouroboros.ConnectionId) *ouroboros.Connection,
) error {
	return o.fetchEndorserBlockWithCandidates(
		ctx,
		ebSlot,
		ebHash,
		connIds,
		getConnection,
		o.fetchEndorserBlockOnConn,
	)
}

func (o *Ouroboros) fetchEndorserBlockWithCandidates(
	ctx context.Context,
	ebSlot uint64,
	ebHash []byte,
	connIds []ouroboros.ConnectionId,
	getConnection func(ouroboros.ConnectionId) *ouroboros.Connection,
	fetch func(context.Context, ouroboros.ConnectionId, *oleiosfetch.Client, ocommon.Point, time.Time) error,
) error {
	overall, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		overall = time.Now().Add(leiosBackfillTotalBudget)
	}
	point := ocommon.Point{Slot: ebSlot, Hash: ebHash}
	holders := make([]ouroboros.ConnectionId, 0, len(connIds))
	for _, connId := range connIds {
		if o.leiosPeerHoldsEndorserBlock(ctx, connId, point) {
			holders = append(holders, connId)
		}
	}
	connIds = holders
	if len(connIds) == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf(
			"leios backfill: no connected peer is known to hold the endorser block: %w",
			ledger.ErrEndorserBlockFetchNoPeer,
		)
	}
	//nolint:gosec // bounded by len(connIds), so it fits in int
	start := int(leiosBackfillConnCursor.Add(1) % uint64(len(connIds)))
	// Order the connections for this attempt: recently-successful ones first
	// (positive affinity), then other healthy ones, then ones cooling down from a
	// recent failed fetch, then ones whose leios-fetch protocol is dead, each
	// partition kept in round-robin order so concurrent backfills still spread. A
	// cooled or dead connection is still eventually tried, so a transiently-flaky
	// one is skipped, not starved.
	candidates := o.leiosBackfillConnCandidatesForPoint(
		connIds,
		start,
		point,
		time.Now(),
	)
	var lastErr, busyErr error
	// The first busy candidate, in preference order, is the one a required
	// fetch waits for if no connection could be asked at all.
	var busyConnId ouroboros.ConnectionId
	var busyClient *oleiosfetch.Client
	// finish applies the bookkeeping shared by a sweep attempt and the
	// required-fetch wait below, and reports whether the endorser block is now
	// cached complete. The recycle request is published here, with the
	// connection's fetch guard already released, so no lock is held across an
	// event-bus publish.
	finish := func(connId ouroboros.ConnectionId, err error) (bool, error) {
		if classifyLeiosFetchFailure(err) == leiosFetchFailureDead &&
			o.leiosFetchGuardFor(connId).takeRecycleEvent() {
			o.requestLeiosFetchConnRecycle(connId, point, err)
		}
		if err != nil {
			return false, err
		}
		if data, ok := o.lookupLeiosEndorserBlock(ebSlot, ebHash); ok &&
			data.completeTxCache() && data.slotVerified {
			return true, nil
		}
		return false, errors.New(
			"leios backfill: fetch completed but cache incomplete",
		)
	}
	usableConnection := false
	remainingCandidates := len(connIds)
	counted := make(map[ouroboros.ConnectionId]bool, len(connIds))
	var preferredConn *ouroboros.Connection
	if len(candidates) > 0 {
		preferredConn = candidates[0].conn
	}
	preferredInFallback := false
	if preferredConn != nil {
		for _, id := range connIds {
			if id == preferredConn.Id() {
				preferredInFallback = true
				break
			}
		}
		if !preferredInFallback {
			remainingCandidates++
		}
	}
	for _, candidate := range candidates {
		connId := candidate.connId
		if err := ctx.Err(); err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}
		conn := o.leiosBackfillCandidateConn(candidate, preferredConn, getConnection)
		// A reconnected peer remains eligible at its fallback position; only
		// the exact already-promoted connection is a duplicate.
		if candidate.conn != nil && conn == nil {
			if !preferredInFallback {
				remainingCandidates--
			}
			continue
		}
		if !counted[connId] {
			remainingCandidates--
			counted[connId] = true
		}
		if conn == nil || conn.LeiosFetch() == nil ||
			conn.LeiosFetch().Client == nil || !o.leiosPeerSpeaks(conn) {
			continue
		}
		// The connection may have been replaced since the sweep began, and a
		// promoted one was not filtered above.
		if !o.leiosPeerHoldsEndorserBlock(ctx, connId, point) {
			continue
		}
		usableConnection = true
		// now anchors both remaining and attemptDeadline below to a single
		// clock read, so a last/only candidate's attemptDeadline is computed
		// as now.Add(overall.Sub(now)) -- algebraically exactly overall, with
		// no drift from a second, later time.Now() call. A second read (as
		// fetchEndorserBlockOnConn used to take internally) can only ever
		// land later in wall-clock terms, which sounds harmless, but Go's
		// context.WithDeadline only reuses the parent's own timer when the
		// derived deadline is strictly *later* than the parent's; an
		// attemptDeadline that drifted to exactly overall (or, under enough
		// clock skew, slightly earlier) instead gets its own independent
		// timer racing ctx's, so fetchEndorserBlockOnConn's ctx.Err() check
		// can observe nil even though the request failed on what is, in
		// effect, the caller's own deadline (see leiosFetchRequestContext).
		now := time.Now()
		remaining := overall.Sub(now)
		budget := leiosBackfillAttemptBudget(
			remaining,
			remainingCandidates+1,
		)
		if budget <= 0 {
			if lastErr == nil {
				lastErr = errors.New("leios backfill: fetch budget exhausted")
			}
			break
		}
		attemptDeadline := now.Add(budget)
		// fetchEndorserBlockOnConn records the cooldown outcome
		// (markFetchFailed/markFetchOK) itself, under the connection's fetch
		// guard, so concurrent backfill fetches on the same connection publish
		// their cooldown state in fetch-completion order. Doing it here, after
		// the guard is released, would let a slow failure's mark land after a
		// newer success's mark and wrongly cool down a healthy connection.
		done, err := finish(connId, fetch(
			ctx,
			connId,
			conn.LeiosFetch().Client,
			point,
			attemptDeadline,
		))
		if done {
			return nil
		}
		// A busy connection was never asked, so its error must not mask
		// the outcome of a connection that was.
		if classifyLeiosFetchFailure(err) == leiosFetchFailureBusy {
			if busyErr == nil {
				busyErr = err
				busyConnId = connId
				busyClient = conn.LeiosFetch().Client
			}
			continue
		}
		// Another peer would write to the same failing store.
		if classifyLeiosFetchFailure(err) == leiosFetchFailureLocal {
			return err
		}
		lastErr = err
	}
	// Every usable connection was busy serving another fetch, so nothing was
	// asked. A background prefetch gives up here and is re-offered later, but
	// a required fetch is the certified closure block application is blocked
	// on: returning busy would fail the chunk and restart the pipeline, which
	// also cancels in-flight fetches and leaves their request slots abandoned.
	// Wait for the preferred busy connection instead, within ctx and the
	// overall budget, the same way the tip path queues on the guard
	// (dispatchLeiosFetchReserved). Waiting only after a full non-blocking
	// sweep keeps failover to an idle connection first.
	if lastErr == nil && busyErr != nil && busyClient != nil &&
		ledger.IsRequiredEndorserBlockFetch(ctx) && ctx.Err() == nil {
		done, err := finish(busyConnId, fetch(
			withLeiosFetchGuardWait(ctx),
			busyConnId,
			busyClient,
			point,
			overall,
		))
		if done {
			return nil
		}
		if classifyLeiosFetchFailure(err) == leiosFetchFailureLocal {
			return err
		}
		if classifyLeiosFetchFailure(err) == leiosFetchFailureBusy {
			busyErr = err
		} else {
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = busyErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !usableConnection {
		return fmt.Errorf(
			"leios backfill: %w",
			ledger.ErrEndorserBlockFetchNoPeer,
		)
	}
	if lastErr == nil {
		lastErr = errors.New("leios backfill: fetch failed")
	}
	return lastErr
}

func (o *Ouroboros) leiosEndorserBlockRelayOfferSource(
	point ocommon.Point,
) string {
	o.leiosMu.RLock()
	defer o.leiosMu.RUnlock()
	data := o.leiosEndorserBlocks[leiosBlockKey(point.Slot, point.Hash)]
	if data == nil {
		return ""
	}
	return data.relayOfferSource
}

func preferLeiosBackfillOfferSource(
	order []ouroboros.ConnectionId,
	connectionID string,
	guardFor func(ouroboros.ConnectionId) *leiosFetchGuard,
) []ouroboros.ConnectionId {
	if connectionID == "" {
		return order
	}
	for idx, connID := range order {
		if leiosConnectionIdString(connID) != connectionID ||
			guardFor(connID).isProtocolDead() {
			continue
		}
		if idx > 0 {
			copy(order[1:idx+1], order[:idx])
			order[0] = connID
		}
		break
	}
	return order
}

// requestLeiosFetchConnRecycle asks the connection manager to close a
// connection whose leios-fetch protocol can no longer answer, so peer
// governance dials a replacement and the next by-point fetch has a usable
// bearer. Publishing the ledger-owned recycle event (the node translates it for
// connmanager) keeps this consistent with the chainsync verification-failure
// path. Exactly one request is published per connection.
//
// Called with no fetch guard held: fetchEndorserBlockOnConn reserves the event
// while holding the guard and this function publishes it after unlock.
func (o *Ouroboros) requestLeiosFetchConnRecycle(
	connId ouroboros.ConnectionId,
	point ocommon.Point,
	cause error,
) {
	if o.config.Logger != nil {
		o.config.Logger.Warn(
			"recycling connection with an unusable leios-fetch protocol",
			"component", "network",
			"protocol", "leios-fetch",
			"connection_id", connId.String(),
			"slot", point.Slot,
			"error", cause,
		)
	}
	if o.eventBus == nil {
		return
	}
	o.eventBus.Publish(
		ledger.ConnectionRecycleRequestedEventType,
		event.NewEvent(
			ledger.ConnectionRecycleRequestedEventType,
			ledger.ConnectionRecycleRequestedEvent{
				ConnectionId: connId,
				Reason:       "leios_fetch_request_slot_abandoned",
			},
		),
	)
}

// fetchEndorserBlockOnConn fetches the manifest (if not already cached) and all
// transaction bodies for point on a single connection, holding that
// connection's fetch guard so the strict request/response leios-fetch client is
// never used concurrently with a tip-driven fetch. A connection whose guard is
// already held is skipped so time queued behind that fetch cannot consume an
// unbounded amount of the caller's failover window. It records the connection's
// cooldown outcome while the guard is still held, so backfill fetches on the
// same connection publish their cooldown state in fetch-completion order rather
// than racing; which cooldown depends on the failure class
// (classifyLeiosFetchFailure).
//
// deadline bounds this one connection's attempt; the caller derives it from
// the whole call's remaining budget (see FetchEndorserBlockByPoint) and it
// must be used as-is, not recomputed from a fresh time.Now() here -- see
// leiosFetchRequestContext for why a second clock read is unsafe for the
// last/only candidate, which gets the caller's entire remaining window.
func (o *Ouroboros) fetchEndorserBlockOnConn(
	ctx context.Context,
	connId ouroboros.ConnectionId,
	client *oleiosfetch.Client,
	point ocommon.Point,
	deadline time.Time,
) (err error) {
	g := o.leiosFetchGuardFor(connId)
	// The strict leios-fetch client cannot accept a second request while a
	// tip-driven or backfill fetch is in progress. A sweep attempt does not
	// wait here, so failover moves on to an idle connection instead of
	// stalling behind the existing fetch. Only the required-fetch wait in
	// fetchEndorserBlockWithCandidates, after a sweep found every connection
	// busy, marks ctx to queue on the guard; that wait is bounded by ctx and
	// deadline. Busy, a cancelled wait and an expired wait are not peer
	// failures, so return before installing the cooldown outcome defer.
	if !g.mu.TryLock() {
		if !leiosFetchWaitsForGuard(ctx) {
			return errLeiosBackfillConnBusy
		}
		if err := g.lockUntil(ctx, deadline); err != nil {
			return err
		}
	}
	defer g.mu.Unlock()
	// Bound this connection's attempt so a slow-but-alive relay cannot park the
	// whole backfill on one peer; on expiry the tx fetch returns a
	// deadline error, this attempt is marked failed, and FetchEndorserBlockByPoint
	// moves on to the next connection. Busy connections are skipped above, so the
	// deadline can cover only serving time without leaving lock acquisition
	// unbounded. deadline is the caller's already-computed absolute value
	// (see the doc comment above), not recomputed here.
	// Runs before the deferred Unlock above (LIFO), so the cooldown state is
	// published while the guard is still held and stays ordered with the fetch.
	defer func() {
		// Caller cancellation is not evidence of a peer failure. In particular,
		// ledger shutdown and apply cancellation must not cool down a healthy
		// connection.
		if ctx.Err() != nil {
			return
		}
		switch classifyLeiosFetchFailure(err) {
		case leiosFetchFailureNone:
			g.markFetchOK()
		case leiosFetchFailureDead:
			// The cooldown is immaterial (the connection is being recycled) but
			// it keeps this connection last in the ordering until it is gone.
			g.markFetchFailed(
				time.Now(),
				leiosBackfillConnCooldownMax,
			)
			if g.markProtocolDead() {
				g.recycleEventPending.Store(true)
			}
		case leiosFetchFailureLocal:
			// The peer answered correctly; its cooldown is unchanged.
		case leiosFetchFailureBusy, leiosFetchFailureTransient:
			// A stalled peer, a deadline overrun, wrong or incomplete bytes.
			// leiosFetchFailureBusy cannot occur here (the TryLock guard above
			// returns before this defer is installed) and has no behavior of
			// its own; it is named rather than folded into a default for the
			// same reason as in FetchEndorserBlockByPoint.
			g.markFetchFailed(time.Now(), leiosBackfillConnCooldown)
		}
	}()
	// Keyed by (slot, hash): a cached or blob-reloaded entry for a different
	// occurrence of this hash lives under its own key and is simply not
	// found here, so it cannot be mistaken for this attempt's authoritative
	// point.
	data, ok := o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
	if !ok {
		reqCtx, cancel := leiosFetchRequestContext(ctx, deadline)
		resp, err := client.BlockRequest(reqCtx, point)
		cancel()
		if err != nil {
			return fmt.Errorf("manifest fetch: %w", err)
		}
		blk, ok := resp.(*oleiosfetch.MsgBlock)
		if !ok {
			return fmt.Errorf(
				"unexpected leios-fetch block response %T",
				resp,
			)
		}
		//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this bounded backfill request.
		if err := o.storeLeiosEndorserBlock(
			point,
			blk.BlockRaw,
			nil,
			leiosStoreBackfill,
		); err != nil {
			return fmt.Errorf("store manifest: %w", err)
		}
		data, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		if !ok || data == nil {
			return errors.New("manifest stored but not found in cache")
		}
	} else if !data.slotVerified {
		// The entry already exists -- e.g. cached from a peer offer that
		// raced ahead of its announcement -- but was never bound to an
		// authoritative slot. point is ledger-derived and authoritative for
		// this hash, and the bytes are already held, so bind it in place
		// rather than falling through: completeTxCache() below would
		// otherwise return nil on every connection this backfill tries
		// without any of them ever verifying the entry, since none would
		// take the !ok branch above.
		//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this bounded backfill request.
		if publish := o.bindLeiosEndorserBlockSlot(point.Hash, point.Slot); publish != nil {
			publish()
		}
		data, ok = o.lookupLeiosEndorserBlock(point.Slot, point.Hash)
		if !ok || data == nil {
			return errors.New(
				"manifest evicted while binding to authoritative point",
			)
		}
	}
	if data.txCount == 0 || data.completeTxCache() {
		//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this bounded backfill request.
		if err := o.ensureLeiosEndorserBlockDurable(data); err != nil {
			return fmt.Errorf("persist cached endorser block: %w", err)
		}
		return nil
	}
	txs, err := o.fetchLeiosEbTxsBatchedUntil(
		ctx,
		client,
		point,
		data.txCount,
		data.blockRaw,
		deadline,
	)
	if err != nil {
		return fmt.Errorf(
			"tx fetch (%d/%d): %w",
			len(txs),
			data.txCount,
			err,
		)
	}
	if err := validateLeiosEndorserBlockTxs(data.blockRaw, txs); err != nil {
		return fmt.Errorf("validate tx references: %w", err)
	}
	//nolint:contextcheck // Validation and persistence GC are node-owned and must outlive this bounded backfill request.
	if err := o.storeLeiosEndorserBlock(
		point,
		data.blockRaw,
		txs,
		leiosStoreBackfill,
	); err != nil {
		return fmt.Errorf("store txs: %w", err)
	}
	return nil
}

type leiosFetchGuardWaitKey struct{}

// withLeiosFetchGuardWait marks ctx so fetchEndorserBlockOnConn waits for a
// held connection guard instead of returning errLeiosBackfillConnBusy.
func withLeiosFetchGuardWait(ctx context.Context) context.Context {
	return context.WithValue(ctx, leiosFetchGuardWaitKey{}, true)
}

func leiosFetchWaitsForGuard(ctx context.Context) bool {
	wait, _ := ctx.Value(leiosFetchGuardWaitKey{}).(bool)
	return wait
}

// lockUntil acquires g.mu, waiting until the current holder releases it, ctx
// is done or deadline passes (a zero deadline means no deadline). It returns
// ctx.Err() on cancellation and a wrapped errLeiosBackfillConnBusy when the
// deadline passes first, with g.mu not held in either case.
//
// sync.Mutex has no context-aware Lock, so the blocking Lock runs in a helper
// goroutine and the waiter queues on the guard alongside the tip path's
// blocking Lock. If the wait is abandoned the helper still takes the guard
// when the holder releases it and releases it again at once, so an abandoned
// wait never leaves the guard held; the helper lives only as long as the
// current holder's fetch, which is bounded by that fetch's own deadline.
func (g *leiosFetchGuard) lockUntil(
	ctx context.Context,
	deadline time.Time,
) error {
	if g.mu.TryLock() {
		return nil
	}
	acquired := make(chan struct{})
	go func() {
		g.mu.Lock()
		close(acquired)
	}()
	var expired <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expired = timer.C
	}
	var err error
	select {
	case <-acquired:
		return nil
	case <-ctx.Done():
		err = ctx.Err()
	case <-expired:
		err = fmt.Errorf(
			"%w: still held at the attempt deadline",
			errLeiosBackfillConnBusy,
		)
	}
	go func() {
		<-acquired
		g.mu.Unlock()
		if g.abandonedWaitReleased != nil {
			g.abandonedWaitReleased()
		}
	}()
	return err
}

// leiosBackfillConnOrder orders connIds for a by-point backfill attempt.
// Connections that recently served an endorser block (positive affinity) come
// first, then other healthy connections, then connections cooling down from a
// recent failed fetch, then connections whose leios-fetch protocol has been
// diagnosed dead (their request slot is permanently abandoned, so an attempt can
// only burn the caller's grace period; they are still last-resort candidates
// rather than excluded, so a misdiagnosis cannot black out the backfill).
// Each partition preserves the round-robin order starting
// at start, so concurrent backfills still spread across proven peers rather than
// all hammering the single most-recent one (the prototype relay returns empty
// manifests / resets when hammered). Because a connection becomes "proven" after
// one success, the proven partition normally holds most healthy connections and
// the ordering is near-uniform; the transient case of one proven among many
// fresh resolves as the fresh ones each serve a fetch. guardFor returns the
// fetch guard for a connection.
func leiosBackfillConnOrder(
	connIds []ouroboros.ConnectionId,
	start int,
	now time.Time,
	affinityWindow time.Duration,
	guardFor func(ouroboros.ConnectionId) *leiosFetchGuard,
) []ouroboros.ConnectionId {
	n := len(connIds)
	if n == 0 {
		return nil
	}
	proven := make([]ouroboros.ConnectionId, 0, n)
	fresh := make([]ouroboros.ConnectionId, 0, n)
	cooled := make([]ouroboros.ConnectionId, 0, n)
	dead := make([]ouroboros.ConnectionId, 0, n)
	for off := range connIds {
		connId := connIds[(start+off)%n]
		g := guardFor(connId)
		switch {
		case g.isProtocolDead():
			dead = append(dead, connId)
		case g.inCooldown(now):
			cooled = append(cooled, connId)
		case g.recentlySucceeded(now, affinityWindow):
			proven = append(proven, connId)
		default:
			fresh = append(fresh, connId)
		}
	}
	order := make([]ouroboros.ConnectionId, 0, n)
	order = append(order, proven...)
	order = append(order, fresh...)
	order = append(order, cooled...)
	order = append(order, dead...)
	return order
}

type leiosBackfillConnCandidate struct {
	connId ouroboros.ConnectionId
	conn   *ouroboros.Connection
}

func (o *Ouroboros) leiosBackfillCandidateConn(
	candidate leiosBackfillConnCandidate,
	preferred *ouroboros.Connection,
	getConnection func(ouroboros.ConnectionId) *ouroboros.Connection,
) *ouroboros.Connection {
	if candidate.conn != nil {
		if getConnection(candidate.connId) != candidate.conn {
			return nil
		}
		return candidate.conn
	}
	conn := getConnection(candidate.connId)
	if conn == preferred {
		return nil
	}
	return conn
}

func (o *Ouroboros) leiosBackfillConnCandidatesForPoint(
	connIds []ouroboros.ConnectionId,
	start int,
	point ocommon.Point,
	now time.Time,
) []leiosBackfillConnCandidate {
	order := leiosBackfillConnOrder(
		connIds,
		start,
		now,
		leiosBackfillAffinityWindow,
		o.leiosFetchGuardFor,
	)
	order = preferLeiosBackfillOfferSource(
		order,
		o.leiosEndorserBlockRelayOfferSource(point),
		o.leiosFetchGuardFor,
	)
	candidates := make([]leiosBackfillConnCandidate, 0, len(order)+1)
	if len(order) > 0 && o.chainsyncState != nil {
		active := o.chainsyncState.GetClientConnId()
		if active != nil {
			activeConn := o.leiosBackfillSourceConn(point, *active)
			if activeConn != nil {
				g := o.leiosFetchGuardFor(*active)
				if !g.isProtocolDead() && !g.inCooldown(now) {
					candidates = append(candidates, leiosBackfillConnCandidate{
						connId: *active,
						conn:   activeConn,
					})
				}
			}
		}
	}
	for _, connId := range order {
		candidates = append(candidates, leiosBackfillConnCandidate{connId: connId})
	}
	return candidates
}
