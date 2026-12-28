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
	"math/rand/v2"
	"sync"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
)

const (
	// txsubmissionMaxFastPeers bounds how many non-local-root peers poll for
	// transaction IDs without a pause at the same time.
	txsubmissionMaxFastPeers = 10
	// txsubmissionSlowPollInterval is the least time between two transaction
	// ID requests to a peer that is not in the fast tier.
	txsubmissionSlowPollInterval = 2 * time.Second
	// txsubmissionFastLeaseMin and txsubmissionFastLeaseMax bound how long a
	// promoted peer keeps its fast slot. The lease is drawn uniformly from the
	// range, so promoted peers do not all expire together.
	txsubmissionFastLeaseMin = 30 * time.Second
	txsubmissionFastLeaseMax = 60 * time.Second
)

// txsubmissionPollTiers decides how often the tx-submission pull loop of each
// connection asks its peer for transaction IDs. Local roots and a bounded set
// of peers that recently supplied accepted transactions poll without a pause.
// Every other peer is parked for a minimum interval between requests, so a
// large peer set does not each hold a request open and decode the same
// announcements. A promoted peer's slot expires after a randomized lease and
// must be earned again, which rotates the fast set among the peers that keep
// supplying transactions.
type txsubmissionPollTiers struct {
	mu           sync.Mutex
	fast         map[ouroboros.ConnectionId]time.Time
	lastRequest  map[ouroboros.ConnectionId]time.Time
	maxFast      int
	slowInterval time.Duration
	leaseMin     time.Duration
	leaseMax     time.Duration
	now          func() time.Time
	// park, when set, replaces the timer that waits out a delay. It returns
	// a channel that fires when the wait is over. Nil uses a real timer.
	park func(d time.Duration) <-chan time.Time
	// randDuration returns a duration in [0, n).
	randDuration func(n time.Duration) time.Duration
}

func newTxsubmissionPollTiers() *txsubmissionPollTiers {
	return &txsubmissionPollTiers{
		fast:         make(map[ouroboros.ConnectionId]time.Time),
		lastRequest:  make(map[ouroboros.ConnectionId]time.Time),
		maxFast:      txsubmissionMaxFastPeers,
		slowInterval: txsubmissionSlowPollInterval,
		leaseMin:     txsubmissionFastLeaseMin,
		leaseMax:     txsubmissionFastLeaseMax,
		now:          time.Now,
		randDuration: func(n time.Duration) time.Duration {
			if n <= 0 {
				return 0
			}
			//nolint:gosec // lease spread, not security-sensitive
			return rand.N(n)
		},
	}
}

// expireLocked drops fast slots whose lease has ended. Must be called with
// t.mu held.
func (t *txsubmissionPollTiers) expireLocked(now time.Time) {
	for id, expiry := range t.fast {
		if !now.Before(expiry) {
			delete(t.fast, id)
		}
	}
}

// delay returns how long the loop of connId must wait before its next
// transaction ID request. localRoot peers and fast-tier peers never wait. It
// is zero for a peer that has not been polled yet. A nil receiver disables
// tiering.
func (t *txsubmissionPollTiers) delay(
	connId ouroboros.ConnectionId,
	localRoot bool,
) time.Duration {
	if t == nil || localRoot {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.expireLocked(now)
	if _, ok := t.fast[connId]; ok {
		return 0
	}
	last, ok := t.lastRequest[connId]
	if !ok {
		return 0
	}
	if wait := t.slowInterval - now.Sub(last); wait > 0 {
		return wait
	}
	return 0
}

// waitChan returns the channel that fires once d has elapsed. Without a park
// override it resets and returns timer's channel, which the caller owns.
func (t *txsubmissionPollTiers) waitChan(
	d time.Duration,
	timer *time.Timer,
) <-chan time.Time {
	if t != nil && t.park != nil {
		return t.park(d)
	}
	timer.Reset(d)
	return timer.C
}

// requested records that a transaction ID request to connId is being issued.
func (t *txsubmissionPollTiers) requested(connId ouroboros.ConnectionId) {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.lastRequest[connId] = t.now()
	t.mu.Unlock()
}

// promote gives connId a fast slot after it supplied a transaction the mempool
// accepted. It reports whether the peer holds a slot afterward. A local root
// never waits, so it takes no slot from the bounded set. A peer that already
// holds a slot keeps its lease: only a lapse and a new acceptance renew it,
// which is what rotates the set. A full tier leaves the peer slow.
func (t *txsubmissionPollTiers) promote(
	connId ouroboros.ConnectionId,
	localRoot bool,
) bool {
	if t == nil || localRoot {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.expireLocked(now)
	if _, ok := t.fast[connId]; ok {
		return true
	}
	if len(t.fast) >= t.maxFast {
		return false
	}
	lease := t.leaseMin
	if t.leaseMax > t.leaseMin {
		lease += t.randDuration(t.leaseMax - t.leaseMin)
	}
	t.fast[connId] = now.Add(lease)
	return true
}

// removePeer forgets connId when its connection closes.
func (t *txsubmissionPollTiers) removePeer(connId ouroboros.ConnectionId) {
	if t == nil {
		return
	}
	t.mu.Lock()
	delete(t.fast, connId)
	delete(t.lastRequest, connId)
	t.mu.Unlock()
}
