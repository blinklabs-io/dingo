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
	"container/list"
	"encoding/hex"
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
	// txsubmissionClaimRetention is how long an accepted or already applied
	// transaction is remembered, so later offers of it are skipped once the
	// mempool no longer holds it. Rejections are never remembered: a
	// transaction ID covers the body only, so a copy with bad witnesses must
	// not hide a valid copy another peer offers.
	txsubmissionClaimRetention = time.Minute
	// txsubmissionClaimMaxEntries bounds the registry. Past it the oldest
	// retained outcomes are evicted, and a claim that finds no room is
	// granted untracked.
	txsubmissionClaimMaxEntries = 16384
	// txsubmissionClaimMaxWait bounds how long a peer waits for other peers'
	// claims on the transactions it offered before it fetches the bodies
	// anyway. It is a deadline, not a count of wake-ups: a holder that settles
	// claims one by one is making progress and must not trip it.
	txsubmissionClaimMaxWait = 3 * txsubmissionClaimLease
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
	id [32]byte
	// elem is the entry's place in the registry's inFlight list while done is
	// set, and in its retained list afterwards.
	elem  *list.Element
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
	// inFlight and retained order the entries by expiry, so making room never
	// scans the map. Each is appended to under mu with a fixed duration added
	// to the current time, which keeps the earliest expiry at the front.
	inFlight list.List
	retained list.List

	lease      time.Duration
	retention  time.Duration
	maxWait    time.Duration
	maxEntries int
	now        func() time.Time
	// observe, when set, receives one event per registry decision.
	observe func(event string, count int)
}

func newTxsubmissionClaims() *txsubmissionClaims {
	return &txsubmissionClaims{
		entries:    make(map[[32]byte]*txsubmissionClaimEntry),
		lease:      txsubmissionClaimLease,
		retention:  txsubmissionClaimRetention,
		maxWait:    txsubmissionClaimMaxWait,
		maxEntries: txsubmissionClaimMaxEntries,
		now:        time.Now,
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
		c.removeLocked(entry)
	}
	if len(c.entries) >= c.maxEntries && !c.makeRoomLocked(now) {
		c.emit(txsubmissionClaimUntracked, 1)
		return txsubmissionClaimStateGranted, nil, 0
	}
	c.addLocked(id, conn, now)
	c.emit(txsubmissionClaimGranted, 1)
	return txsubmissionClaimStateGranted, nil, 0
}

// addLocked records conn's in-flight claim on id, which must not be tracked
// already. Must be called with c.mu held.
func (c *txsubmissionClaims) addLocked(
	id [32]byte,
	conn ouroboros.ConnectionId,
	now time.Time,
) {
	entry := &txsubmissionClaimEntry{
		id:     id,
		owner:  conn,
		expiry: now.Add(c.lease),
		done:   make(chan struct{}),
	}
	entry.elem = c.inFlight.PushBack(entry)
	c.entries[id] = entry
}

// removeLocked forgets entry. It does not close done. Must be called with c.mu
// held.
func (c *txsubmissionClaims) removeLocked(entry *txsubmissionClaimEntry) {
	if entry.done == nil {
		c.retained.Remove(entry.elem)
	} else {
		c.inFlight.Remove(entry.elem)
	}
	delete(c.entries, entry.id)
}

// oldestLocked returns the entry at the front of order, or nil when it is
// empty. Must be called with c.mu held.
func oldestLocked(order *list.List) *txsubmissionClaimEntry {
	front := order.Front()
	if front == nil {
		return nil
	}
	entry, _ := front.Value.(*txsubmissionClaimEntry)
	return entry
}

// makeRoomLocked frees at least one entry and reports whether it did. Expired
// entries go first, then the oldest retained outcome. In-flight
// claims are never evicted, so a registry full of them frees nothing. Must be
// called with c.mu held.
func (c *txsubmissionClaims) makeRoomLocked(now time.Time) bool {
	freed := false
	for _, order := range []*list.List{&c.inFlight, &c.retained} {
		for entry := oldestLocked(order); entry != nil &&
			!now.Before(entry.expiry); entry = oldestLocked(order) {
			if entry.done != nil {
				close(entry.done)
				c.emit(txsubmissionClaimExpired, 1)
			}
			c.removeLocked(entry)
			freed = true
		}
	}
	if freed {
		return true
	}
	if oldest := oldestLocked(&c.retained); oldest != nil {
		c.removeLocked(oldest)
		c.emit(txsubmissionClaimEvicted, 1)
		return true
	}
	return false
}

// take gives conn the claim on id even while another peer holds it. A peer
// that has waited out its rounds uses it so the forced fetch cannot be
// deferred again. The displaced holder's waiters are woken, and its late
// settle is ignored.
func (c *txsubmissionClaims) take(
	id [32]byte,
	conn ouroboros.ConnectionId,
) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[id]
	if ok && c.now().Before(entry.expiry) {
		switch {
		case entry.done == nil, entry.owner == conn:
			return
		}
	}
	if ok {
		if entry.done != nil {
			close(entry.done)
			if entry.owner != conn {
				c.emit(txsubmissionClaimForced, 1)
			}
		}
		c.removeLocked(entry)
	}
	if len(c.entries) >= c.maxEntries && !c.makeRoomLocked(c.now()) {
		c.emit(txsubmissionClaimUntracked, 1)
		return
	}
	c.addLocked(id, conn, c.now())
}

// settle records that conn, which held the claim, got the transaction
// accepted or found it already applied, and wakes the peers waiting on it. A
// claim that expired and was taken over is left alone: the new holder will
// report its own outcome.
func (c *txsubmissionClaims) settle(
	id [32]byte,
	conn ouroboros.ConnectionId,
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
	entry.expiry = c.now().Add(c.retention)
	close(entry.done)
	c.inFlight.Remove(entry.elem)
	entry.done = nil
	entry.elem = c.retained.PushBack(entry)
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
		c.removeLocked(entry)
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
	for _, entry := range c.entries {
		if entry.done == nil || entry.owner != conn {
			continue
		}
		close(entry.done)
		c.removeLocked(entry)
		released++
	}
	c.emit(txsubmissionClaimReleased, released)
}

// claimTxsubmissionBodies decides which of the offered IDs conn fetches now.
// An ID that an earlier fetch settled needs no body, unless the mempool still
// holds it: re-offering a transaction is what keeps it from expiring there. An
// ID another peer is fetching comes back as held so the caller can wait for
// that peer's outcome rather than drop it, and so does every ID after it,
// because bodies must reach admission in offer order for a dependent to find
// its parent. IDs in decided are fetched regardless of other claims.
func (o *Ouroboros) claimTxsubmissionBodies(
	conn ouroboros.ConnectionId,
	offered []txsubmission.TxIdAndSize,
	decided map[[32]byte]struct{},
) (fetch, held []txsubmission.TxIdAndSize) {
	fetch = make([]txsubmission.TxIdAndSize, 0, len(offered))
	for i, offer := range offered {
		id := offer.TxId.TxId
		if _, ok := decided[id]; ok {
			delete(decided, id)
			o.txsubmissionClaims.take(id, conn)
			fetch = append(fetch, offer)
			continue
		}
		state, _, _ := o.txsubmissionClaims.claim(id, conn)
		switch state {
		case txsubmissionClaimStateGranted:
			fetch = append(fetch, offer)
		case txsubmissionClaimStateRetained:
			if o.mempool != nil &&
				o.mempool.HasTransaction(hex.EncodeToString(id[:])) {
				fetch = append(fetch, offer)
			}
		case txsubmissionClaimStateHeld:
			held = append(held, offered[i:]...)
			o.txsubmissionClaims.emit(txsubmissionClaimDeferred, len(held))
			return fetch, held
		}
	}
	return fetch, nil
}

// awaitTxsubmissionClaims waits for the claims other peers hold on deferred
// IDs and returns those conn must now fetch itself, in offer order: the holder
// released its claim, disconnected or ran out its lease. IDs the holder
// settled are dropped. An ID after one still being waited on waits with it, to
// keep offer order. Once the registry's wait budget is spent, every ID still
// held is returned regardless, and one already settled is still dropped. It
// reports false when the connection closed first.
func (o *Ouroboros) awaitTxsubmissionClaims(
	conn ouroboros.ConnectionId,
	deferred []txsubmission.TxIdAndSize,
	connDone <-chan struct{},
) (carry []txsubmission.TxIdAndSize, ok bool) {
	claims := o.txsubmissionClaims
	if claims == nil {
		return deferred, true
	}
	deadline := time.Now().Add(claims.maxWait)
	remaining := deferred
	for len(remaining) > 0 {
		left := time.Until(deadline)
		var still []txsubmission.TxIdAndSize
		for i, offer := range remaining {
			state, done, wait := claims.claim(offer.TxId.TxId, conn)
			switch {
			case state == txsubmissionClaimStateGranted:
				claims.emit(txsubmissionClaimReclaimed, 1)
				carry = append(carry, offer)
			case state == txsubmissionClaimStateRetained:
				// The holder settled it while this peer waited.
			case left <= 0:
				carry = append(carry, offer)
			default:
				timer := time.NewTimer(min(wait, left))
				select {
				case <-done:
				case <-timer.C:
				case <-connDone:
					timer.Stop()
					return nil, false
				}
				timer.Stop()
				still = remaining[i:]
			}
			if still != nil {
				break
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
