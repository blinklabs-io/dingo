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
	"sync"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
)

const (
	// txsubmissionClaimLease bounds how long one peer may hold the right to
	// fetch a transaction body. A peer that stalls or vanishes without
	// releasing it cannot keep the transaction from the others for longer.
	txsubmissionClaimLease = 5 * time.Second
	// txsubmissionClaimAcceptedRetention is how long an accepted or already
	// applied transaction is remembered, so later offers of it are skipped
	// even after the mempool no longer holds it.
	txsubmissionClaimAcceptedRetention = time.Minute
	// txsubmissionClaimRejectedRetention is shorter because a rejection can
	// stop applying: a transaction not yet valid at its first rejection may
	// be valid a moment later.
	txsubmissionClaimRejectedRetention = 15 * time.Second
	// txsubmissionClaimMaxEntries bounds the registry. Past it the oldest
	// retained outcomes are evicted, and a claim that finds no room is
	// granted untracked.
	txsubmissionClaimMaxEntries = 16384
	// txsubmissionClaimMaxWaitRounds bounds how many times a peer waits out
	// other peers' claims on the same transaction before it fetches the body
	// anyway.
	txsubmissionClaimMaxWaitRounds = 3
)

// Events the registry reports to the claims counter.
const (
	txsubmissionClaimGranted         = "granted"
	txsubmissionClaimSkippedRetained = "skipped_retained"
	txsubmissionClaimDeferred        = "deferred"
	txsubmissionClaimReclaimed       = "reclaimed"
	txsubmissionClaimReleased        = "released"
	txsubmissionClaimExpired         = "expired"
	txsubmissionClaimEvicted         = "evicted"
	txsubmissionClaimUntracked       = "untracked"
	txsubmissionClaimForced          = "forced"
)

var txsubmissionClaimEvents = []string{
	txsubmissionClaimGranted,
	txsubmissionClaimSkippedRetained,
	txsubmissionClaimDeferred,
	txsubmissionClaimReclaimed,
	txsubmissionClaimReleased,
	txsubmissionClaimExpired,
	txsubmissionClaimEvicted,
	txsubmissionClaimUntracked,
	txsubmissionClaimForced,
}

// txsubmissionClaimOutcome is what a claim holder learned about a transaction.
type txsubmissionClaimOutcome uint8

const (
	// txsubmissionClaimOutcomeAccepted covers a transaction the mempool took
	// and one the ledger already applied. Neither needs fetching again.
	txsubmissionClaimOutcomeAccepted txsubmissionClaimOutcome = iota + 1
	// txsubmissionClaimOutcomeRejected is a permanent rejection of the
	// transaction itself.
	txsubmissionClaimOutcomeRejected
)

// txsubmissionClaimState is the answer to a claim attempt.
type txsubmissionClaimState uint8

const (
	// txsubmissionClaimStateGranted means the caller holds the claim and
	// should fetch the body.
	txsubmissionClaimStateGranted txsubmissionClaimState = iota + 1
	// txsubmissionClaimStateRetained means an earlier fetch already settled
	// the transaction. The caller must not fetch it.
	txsubmissionClaimStateRetained
	// txsubmissionClaimStateHeld means another peer is fetching it now.
	txsubmissionClaimStateHeld
)

type txsubmissionClaimEntry struct {
	owner ouroboros.ConnectionId
	// expiry is the lease end while the claim is in flight and the end of
	// the retention once it is settled.
	expiry time.Time
	// done is closed when an in-flight claim settles or is released. It is
	// nil once the entry is settled.
	done chan struct{}
}

// txsubmissionClaims coordinates body fetches across the tx-submission loops
// of all connections. The first peer to claim a transaction fetches it; peers
// that offer the same transaction meanwhile wait for the outcome instead of
// downloading and decoding it again. The outcome is retained for a while so
// later offers are skipped. A nil registry grants every claim.
type txsubmissionClaims struct {
	mu      sync.Mutex
	entries map[[32]byte]*txsubmissionClaimEntry

	lease             time.Duration
	acceptedRetention time.Duration
	rejectedRetention time.Duration
	maxEntries        int
	now               func() time.Time
	// observe, when set, receives one event per registry decision.
	observe func(event string, count int)
}

func newTxsubmissionClaims() *txsubmissionClaims {
	return &txsubmissionClaims{
		entries:           make(map[[32]byte]*txsubmissionClaimEntry),
		lease:             txsubmissionClaimLease,
		acceptedRetention: txsubmissionClaimAcceptedRetention,
		rejectedRetention: txsubmissionClaimRejectedRetention,
		maxEntries:        txsubmissionClaimMaxEntries,
		now:               time.Now,
	}
}

func (c *txsubmissionClaims) emit(event string, count int) {
	if c != nil && c.observe != nil && count > 0 {
		c.observe(event, count)
	}
}

// claim asks for the right to fetch id on behalf of conn. For a held claim it
// also returns a channel closed when the holder settles or releases it, and
// how long until the lease runs out, which is the longest worth waiting.
func (c *txsubmissionClaims) claim(
	id [32]byte,
	conn ouroboros.ConnectionId,
) (txsubmissionClaimState, <-chan struct{}, time.Duration) {
	if c == nil {
		return txsubmissionClaimStateGranted, nil, 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if entry, ok := c.entries[id]; ok {
		if now.Before(entry.expiry) {
			switch {
			case entry.done == nil:
				c.emit(txsubmissionClaimSkippedRetained, 1)
				return txsubmissionClaimStateRetained, nil, 0
			case entry.owner == conn:
				return txsubmissionClaimStateGranted, nil, 0
			default:
				return txsubmissionClaimStateHeld,
					entry.done,
					entry.expiry.Sub(now)
			}
		}
		// A lease that ran out is a holder that stalled. Wake anyone still
		// waiting on it, then take the claim over.
		if entry.done != nil {
			close(entry.done)
			c.emit(txsubmissionClaimExpired, 1)
		}
		delete(c.entries, id)
	}
	if len(c.entries) >= c.maxEntries && !c.makeRoomLocked(now) {
		c.emit(txsubmissionClaimUntracked, 1)
		return txsubmissionClaimStateGranted, nil, 0
	}
	c.entries[id] = &txsubmissionClaimEntry{
		owner:  conn,
		expiry: now.Add(c.lease),
		done:   make(chan struct{}),
	}
	c.emit(txsubmissionClaimGranted, 1)
	return txsubmissionClaimStateGranted, nil, 0
}

// makeRoomLocked frees at least one entry and reports whether it did. Expired
// entries go first, then the retained outcome closest to expiry. In-flight
// claims are never evicted, so a registry full of them frees nothing. Must be
// called with c.mu held.
func (c *txsubmissionClaims) makeRoomLocked(now time.Time) bool {
	var oldest [32]byte
	var oldestExpiry time.Time
	haveOldest := false
	freed := false
	for id, entry := range c.entries {
		if !now.Before(entry.expiry) {
			if entry.done != nil {
				close(entry.done)
				c.emit(txsubmissionClaimExpired, 1)
			}
			delete(c.entries, id)
			freed = true
			continue
		}
		if entry.done == nil &&
			(!haveOldest || entry.expiry.Before(oldestExpiry)) {
			oldest, oldestExpiry, haveOldest = id, entry.expiry, true
		}
	}
	if freed {
		return true
	}
	if haveOldest {
		delete(c.entries, oldest)
		c.emit(txsubmissionClaimEvicted, 1)
		return true
	}
	return false
}

// settle records the outcome of a fetch that conn held the claim for and wakes
// the peers waiting on it. A claim that expired and was taken over is left
// alone: the new holder will report its own outcome.
func (c *txsubmissionClaims) settle(
	id [32]byte,
	conn ouroboros.ConnectionId,
	outcome txsubmissionClaimOutcome,
) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[id]
	if !ok || entry.done == nil || entry.owner != conn {
		return
	}
	retention := c.acceptedRetention
	if outcome == txsubmissionClaimOutcomeRejected {
		retention = c.rejectedRetention
	}
	entry.expiry = c.now().Add(retention)
	close(entry.done)
	entry.done = nil
}

// release drops conn's in-flight claims on ids without recording an outcome,
// so another peer can fetch them. Settled entries are untouched.
func (c *txsubmissionClaims) release(
	conn ouroboros.ConnectionId,
	ids ...[32]byte,
) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var released int
	for _, id := range ids {
		entry, ok := c.entries[id]
		if !ok || entry.done == nil || entry.owner != conn {
			continue
		}
		close(entry.done)
		delete(c.entries, id)
		released++
	}
	c.emit(txsubmissionClaimReleased, released)
}

// releaseConn drops every in-flight claim conn holds. It runs when the
// connection's loop ends, so no claim outlives its holder.
func (c *txsubmissionClaims) releaseConn(conn ouroboros.ConnectionId) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var released int
	for id, entry := range c.entries {
		if entry.done == nil || entry.owner != conn {
			continue
		}
		close(entry.done)
		delete(c.entries, id)
		released++
	}
	c.emit(txsubmissionClaimReleased, released)
}

// claimTxsubmissionBodies decides which of the offered IDs conn fetches now.
// An ID that an earlier fetch settled needs no body. An ID another peer is
// fetching comes back as held so the caller can wait for that peer's outcome
// rather than drop it. An ID the mempool already holds is still fetched:
// re-offering a transaction is what keeps it from expiring there.
func (o *Ouroboros) claimTxsubmissionBodies(
	conn ouroboros.ConnectionId,
	offered []txsubmission.TxIdAndSize,
) (fetch, held []txsubmission.TxIdAndSize) {
	fetch = make([]txsubmission.TxIdAndSize, 0, len(offered))
	for _, offer := range offered {
		switch state, _, _ := o.txsubmissionClaims.claim(
			offer.TxId.TxId,
			conn,
		); state {
		case txsubmissionClaimStateGranted:
			fetch = append(fetch, offer)
		case txsubmissionClaimStateHeld:
			held = append(held, offer)
		case txsubmissionClaimStateRetained:
			// Settled by an earlier fetch: nothing to download.
		}
	}
	o.txsubmissionClaims.emit(txsubmissionClaimDeferred, len(held))
	return fetch, held
}

// awaitTxsubmissionClaims waits for the claims other peers hold on deferred
// IDs and returns those conn must now fetch itself: the holder released its
// claim, disconnected or ran out its lease. IDs the holder settled are
// dropped. A peer never waits more than txsubmissionClaimMaxWaitRounds leases
// on one ID; after that it fetches the body regardless. It reports false when
// the connection closed first.
func (o *Ouroboros) awaitTxsubmissionClaims(
	conn ouroboros.ConnectionId,
	deferred []txsubmission.TxIdAndSize,
	connDone <-chan struct{},
) (carry []txsubmission.TxIdAndSize, ok bool) {
	remaining := deferred
	for round := 0; len(remaining) > 0; round++ {
		var still []txsubmission.TxIdAndSize
		for _, offer := range remaining {
			if round >= txsubmissionClaimMaxWaitRounds {
				o.txsubmissionClaims.emit(txsubmissionClaimForced, 1)
				carry = append(carry, offer)
				continue
			}
			state, done, wait := o.txsubmissionClaims.claim(
				offer.TxId.TxId,
				conn,
			)
			switch state {
			case txsubmissionClaimStateGranted:
				o.txsubmissionClaims.emit(txsubmissionClaimReclaimed, 1)
				carry = append(carry, offer)
			case txsubmissionClaimStateHeld:
				timer := time.NewTimer(wait)
				select {
				case <-done:
				case <-timer.C:
				case <-connDone:
					timer.Stop()
					return nil, false
				}
				timer.Stop()
				still = append(still, offer)
			case txsubmissionClaimStateRetained:
				// The holder settled it while this peer waited.
			}
		}
		remaining = still
	}
	return carry, true
}

// releaseTxsubmissionClaims drops conn's unsettled claims on the requested
// IDs so another peer can fetch them.
func (o *Ouroboros) releaseTxsubmissionClaims(
	conn ouroboros.ConnectionId,
	requested []txsubmission.TxIdAndSize,
) {
	ids := make([][32]byte, len(requested))
	for i, offer := range requested {
		ids[i] = offer.TxId.TxId
	}
	o.txsubmissionClaims.release(conn, ids...)
}
