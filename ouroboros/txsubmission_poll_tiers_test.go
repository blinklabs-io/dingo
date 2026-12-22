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
	"sync/atomic"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tiersClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *tiersClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *tiersClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newTestTiers(maxFast int) (*txsubmissionPollTiers, *tiersClock) {
	clock := &tiersClock{now: time.Unix(1_000_000, 0)}
	tiers := newTxsubmissionPollTiers()
	tiers.now = clock.Now
	tiers.maxFast = maxFast
	tiers.slowInterval = 2 * time.Second
	tiers.leaseMin = 10 * time.Second
	tiers.leaseMax = 20 * time.Second
	// Always the top of the range so expiry is predictable.
	tiers.randDuration = func(n time.Duration) time.Duration { return n - 1 }
	return tiers, clock
}

func tiersConn(port int) ouroboros.ConnectionId {
	return ouroboros.ConnectionId{
		LocalAddr:  &tcpAddr{"127.0.0.1:3001"},
		RemoteAddr: &tcpAddr{"10.0.0.1:" + string(rune('0'+port))},
	}
}

// isFast reports whether connId currently holds a fast slot.
func isFast(t *txsubmissionPollTiers, connId ouroboros.ConnectionId) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expireLocked(t.now())
	_, ok := t.fast[connId]
	return ok
}

type tcpAddr struct{ s string }

func (a *tcpAddr) Network() string { return "tcp" }
func (a *tcpAddr) String() string  { return a.s }

func TestTxsubmissionPollTiersSlowPeerIsParked(t *testing.T) {
	t.Parallel()
	tiers, clock := newTestTiers(1)
	id := tiersConn(1)

	assert.Zero(t, tiers.delay(id, false), "first request is not delayed")
	tiers.requested(id)
	assert.Equal(t, 2*time.Second, tiers.delay(id, false))
	clock.advance(500 * time.Millisecond)
	assert.Equal(t, 1500*time.Millisecond, tiers.delay(id, false))
	clock.advance(1500 * time.Millisecond)
	assert.Zero(t, tiers.delay(id, false), "interval has elapsed")
}

func TestTxsubmissionPollTiersLocalRootAndNilNeverWait(t *testing.T) {
	t.Parallel()
	tiers, _ := newTestTiers(1)
	id := tiersConn(1)
	tiers.requested(id)
	assert.Zero(t, tiers.delay(id, true))

	var none *txsubmissionPollTiers
	none.requested(id)
	assert.Zero(t, none.delay(id, false))
	assert.False(t, none.promote(id, false))
	assert.False(t, isFast(none, id))
	none.removePeer(id)
}

func TestTxsubmissionPollTiersLocalRootTakesNoSlot(t *testing.T) {
	t.Parallel()
	tiers, _ := newTestTiers(1)
	local, other := tiersConn(1), tiersConn(2)
	assert.False(t, tiers.promote(local, true))
	assert.True(t, tiers.promote(other, false),
		"the local root left the bounded slot free")
}

func TestTxsubmissionPollTiersPromotedPeerPollsFreely(t *testing.T) {
	t.Parallel()
	tiers, _ := newTestTiers(1)
	id := tiersConn(1)
	tiers.requested(id)
	require.True(t, tiers.promote(id, false))
	assert.True(t, isFast(tiers, id))
	assert.Zero(t, tiers.delay(id, false))
}

func TestTxsubmissionPollTiersFastTierIsBounded(t *testing.T) {
	t.Parallel()
	tiers, _ := newTestTiers(1)
	a, b := tiersConn(1), tiersConn(2)
	require.True(t, tiers.promote(a, false))
	assert.False(t, tiers.promote(b, false), "no slot left")
	assert.False(t, isFast(tiers, b))
	tiers.requested(b)
	assert.Equal(t, 2*time.Second, tiers.delay(b, false))
}

func TestTxsubmissionPollTiersLeaseExpiresAndRotates(t *testing.T) {
	t.Parallel()
	tiers, clock := newTestTiers(1)
	a, b := tiersConn(1), tiersConn(2)
	require.True(t, tiers.promote(a, false))

	// A repeat acceptance inside the lease does not extend it.
	clock.advance(9 * time.Second)
	require.True(t, tiers.promote(a, false))
	assert.False(t, tiers.promote(b, false))

	// The lease is leaseMin plus the drawn offset: 10s+9.999...s.
	clock.advance(11 * time.Second)
	assert.False(t, isFast(tiers, a), "lease lapsed")
	require.True(t, tiers.promote(b, false), "slot is free for another peer")
	assert.False(t, tiers.promote(a, false), "a must earn a slot again")
}

func TestTxsubmissionPollTiersRemovePeerFreesSlot(t *testing.T) {
	t.Parallel()
	tiers, _ := newTestTiers(1)
	a, b := tiersConn(1), tiersConn(2)
	require.True(t, tiers.promote(a, false))
	tiers.requested(a)
	tiers.removePeer(a)
	assert.False(t, isFast(tiers, a))
	assert.Zero(t, tiers.delay(a, false), "request history is gone")
	assert.True(t, tiers.promote(b, false))
}

// TestTxSubmissionServerInitParksSlowPeer drives the pull loop over a real
// session: a peer outside the fast tier must park for the slow interval
// between transaction ID requests, and the next request must not be sent
// until that park ends. The clock is frozen so the requested park is exactly
// the slow interval. Request, park and release events share one ordered
// channel. The park channel is unbuffered and the test ends the park by
// sending on it, which completes only when the loop is waiting on it, so a
// request that arrives instead of the send proves the loop did not wait.
func TestTxSubmissionServerInitParksSlowPeer(t *testing.T) {
	t.Parallel()

	type event struct {
		kind string
		d    time.Duration
	}
	events := make(chan event, 32)
	next := func(want string) event {
		t.Helper()
		// The deadline only turns a hang into a failure; it never decides a
		// passing outcome.
		select {
		case ev := <-events:
			require.Equal(t, want, ev.kind, "events out of order")
			return ev
		case <-time.After(30 * time.Second):
			t.Fatalf("no %q event", want)
		}
		return event{}
	}

	tiers := newTxsubmissionPollTiers()
	tiers.slowInterval = 300 * time.Millisecond
	tiers.maxFast = 0
	tiers.now = (&tiersClock{now: time.Unix(1_000_000, 0)}).Now
	releasePark := make(chan time.Time) // unbuffered: a send needs a waiting loop
	var parks atomic.Int32
	tiers.park = func(d time.Duration) <-chan time.Time {
		events <- event{kind: "park", d: d}
		if parks.Add(1) == 1 {
			return releasePark
		}
		// Later parks never end, so the loop stops after the second request.
		return nil
	}
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		pollTiersA:        tiers,
		onBlockingNextTxB: func() { events <- event{kind: "request"} },
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, txsubmissionTestFixtures(t)...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	next("request")
	park := next("park")
	assert.Equal(t, tiers.slowInterval, park.d)

	select {
	case releasePark <- time.Time{}:
	case ev := <-events:
		t.Fatalf("%q event before the park was released", ev.kind)
	case <-time.After(30 * time.Second):
		t.Fatal("loop is not waiting on the park")
	}
	next("request")
}

// TestTxSubmissionServerInitPromotesPeerThatSuppliesTransactions checks that
// accepted transactions earn the sending peer a fast slot.
func TestTxSubmissionServerInitPromotesPeerThatSuppliesTransactions(
	t *testing.T,
) {
	t.Parallel()

	tiers := newTxsubmissionPollTiers()
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		pollTiersA: tiers,
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, txsubmissionTestFixtures(t)...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	require.Eventually(t, func() bool {
		return isFast(tiers, h.connA.Id())
	}, 10*time.Second, 10*time.Millisecond)
}

// TestTxSubmissionServerInitDoesNotPromoteRelayOfKnownTransactions checks
// that a peer offering only transactions the mempool already holds earns no
// fast slot, because admitting them succeeds without adding anything.
func TestTxSubmissionServerInitDoesNotPromoteRelayOfKnownTransactions(
	t *testing.T,
) {
	t.Parallel()

	tiers := newTxsubmissionPollTiers()
	tiers.slowInterval = 10 * time.Millisecond
	var blockingWaits atomic.Int32
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		pollTiersA:        tiers,
		onBlockingNextTxB: func() { blockingWaits.Add(1) },
	})
	defer h.close(t)

	fixtures := txsubmissionTestFixtures(t)
	addTxSubmissionTestFixtures(t, h.mA, fixtures...)
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	// The second blocking request is issued only after node A has handled
	// the first reply.
	require.Eventually(t, func() bool {
		return blockingWaits.Load() >= 2
	}, 10*time.Second, 10*time.Millisecond)
	assert.False(t, isFast(tiers, h.connA.Id()))
}
