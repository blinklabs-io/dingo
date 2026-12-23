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
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type claimsTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *claimsTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *claimsTestClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func claimsTestConn(port int) ouroboros.ConnectionId {
	return ouroboros.ConnectionId{
		LocalAddr:  &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		RemoteAddr: &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: port},
	}
}

func claimsTestID(b byte) [32]byte {
	var id [32]byte
	id[0] = b
	return id
}

func newTestClaims(maxEntries int) (*txsubmissionClaims, *claimsTestClock) {
	clock := &claimsTestClock{now: time.Unix(2_000_000, 0)}
	c := newTxsubmissionClaims()
	c.now = clock.Now
	c.maxEntries = maxEntries
	c.lease = 5 * time.Second
	c.retention = time.Minute
	return c, clock
}

func requireClosed(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	default:
		t.Fatal("channel not closed")
	}
}

func TestTxsubmissionClaimsOnePeerFetchesAtATime(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	id := claimsTestID(1)

	state, _, _ := c.claim(id, a)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
	state, _, _ = c.claim(id, a)
	assert.Equal(t, txsubmissionClaimStateGranted, state, "holder re-claims")

	state, done, wait := c.claim(id, b)
	assert.Equal(t, txsubmissionClaimStateHeld, state)
	assert.Equal(t, 5*time.Second, wait)
	require.NotNil(t, done)
}

func TestTxsubmissionClaimsSettleWakesWaiterAndIsRetained(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	id := claimsTestID(1)
	c.claim(id, a)
	_, done, _ := c.claim(id, b)

	c.settle(id, a)
	requireClosed(t, done)
	state, _, _ := c.claim(id, b)
	assert.Equal(t, txsubmissionClaimStateRetained, state)
}

func TestTxsubmissionClaimsReleaseLetsAnotherPeerFetch(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	id := claimsTestID(1)
	c.claim(id, a)
	_, done, _ := c.claim(id, b)

	c.release(a, id)
	requireClosed(t, done)
	state, _, _ := c.claim(id, b)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
}

func TestTxsubmissionClaimsReleaseIgnoresOtherHoldersAndSettled(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	held, settled := claimsTestID(1), claimsTestID(2)
	c.claim(held, a)
	c.claim(settled, a)
	c.settle(settled, a)

	c.release(b, held, settled)
	c.release(a, settled)
	state, _, _ := c.claim(held, b)
	assert.Equal(t, txsubmissionClaimStateHeld, state, "b did not hold it")
	state, _, _ = c.claim(settled, b)
	assert.Equal(t, txsubmissionClaimStateRetained, state)
}

func TestTxsubmissionClaimsLeaseExpiryHandsClaimOver(t *testing.T) {
	t.Parallel()
	c, clock := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	id := claimsTestID(1)
	c.claim(id, a)
	_, done, _ := c.claim(id, b)

	clock.advance(5 * time.Second)
	state, _, _ := c.claim(id, b)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
	requireClosed(t, done)

	// The stalled holder's late outcome must not overwrite the new holder's.
	c.settle(id, a)
	state, _, _ = c.claim(id, claimsTestConn(3))
	assert.Equal(t, txsubmissionClaimStateHeld, state)
}

func TestTxsubmissionClaimsReleaseConnDropsOnlyThatPeersInFlight(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	a, b := claimsTestConn(1), claimsTestConn(2)
	mine, settled, theirs := claimsTestID(1), claimsTestID(2), claimsTestID(3)
	c.claim(mine, a)
	c.claim(settled, a)
	c.settle(settled, a)
	c.claim(theirs, b)
	_, done, _ := c.claim(mine, b)

	c.releaseConn(a)
	requireClosed(t, done)
	state, _, _ := c.claim(mine, b)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
	state, _, _ = c.claim(settled, b)
	assert.Equal(t, txsubmissionClaimStateRetained, state)
	state, _, _ = c.claim(theirs, a)
	assert.Equal(t, txsubmissionClaimStateHeld, state)
}

func TestTxsubmissionClaimsStayBounded(t *testing.T) {
	t.Parallel()
	c, clock := newTestClaims(2)
	a := claimsTestConn(1)
	var events []string
	c.observe = func(event string, _ int) { events = append(events, event) }

	// Two retained outcomes fill the registry; the oldest makes room.
	first, second, third := claimsTestID(1), claimsTestID(2), claimsTestID(3)
	c.claim(first, a)
	c.settle(first, a)
	clock.advance(time.Second)
	c.claim(second, a)
	c.settle(second, a)
	state, _, _ := c.claim(third, a)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
	assert.Contains(t, events, txsubmissionClaimEvicted)
	assert.LessOrEqual(t, len(c.entries), 2)
	state, _, _ = c.claim(second, a)
	assert.Equal(t, txsubmissionClaimStateRetained, state,
		"the newer outcome survived eviction")

	// In-flight claims are never evicted, so a registry full of them grants
	// further claims untracked instead.
	c, _ = newTestClaims(2)
	c.observe = func(event string, _ int) { events = append(events, event) }
	events = nil
	c.claim(claimsTestID(1), a)
	c.claim(claimsTestID(2), a)
	state, _, _ = c.claim(claimsTestID(3), a)
	assert.Equal(t, txsubmissionClaimStateGranted, state)
	assert.Contains(t, events, txsubmissionClaimUntracked)
	assert.Len(t, c.entries, 2)
}

func claimsTestOffers(ids ...[32]byte) []txsubmission.TxIdAndSize {
	offers := make([]txsubmission.TxIdAndSize, len(ids))
	for i, id := range ids {
		offers[i].TxId.TxId = id
	}
	return offers
}

func TestClaimTxsubmissionBodiesDefersHeldIDAndEverythingAfterIt(
	t *testing.T,
) {
	t.Parallel()
	c, _ := newTestClaims(10)
	o := &Ouroboros{txsubmissionClaims: c}
	me, other := claimsTestConn(1), claimsTestConn(2)
	first, parent, child := claimsTestID(1), claimsTestID(2), claimsTestID(3)
	c.claim(parent, other)

	fetch, deferred := o.claimTxsubmissionBodies(
		me,
		claimsTestOffers(first, parent, child),
		nil,
	)
	assert.Equal(t, claimsTestOffers(first), fetch)
	assert.Equal(t, claimsTestOffers(parent, child), deferred,
		"a dependent must not be admitted ahead of its held parent")
}

func TestClaimTxsubmissionBodiesSkipsWhatAnotherPeerSettled(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	o := &Ouroboros{txsubmissionClaims: c}
	me, other := claimsTestConn(1), claimsTestConn(2)
	settled, fresh := claimsTestID(1), claimsTestID(2)
	c.claim(settled, other)
	c.settle(settled, other)

	fetch, deferred := o.claimTxsubmissionBodies(
		me,
		claimsTestOffers(settled, fresh),
		nil,
	)
	assert.Equal(t, claimsTestOffers(fresh), fetch)
	assert.Empty(t, deferred)
}

func TestClaimTxsubmissionBodiesFetchesDecidedIDsAnotherPeerHolds(
	t *testing.T,
) {
	t.Parallel()
	c, _ := newTestClaims(10)
	o := &Ouroboros{txsubmissionClaims: c}
	me, other := claimsTestConn(1), claimsTestConn(2)
	id := claimsTestID(1)
	c.claim(id, other)
	decided := map[[32]byte]struct{}{id: {}}

	fetch, deferred := o.claimTxsubmissionBodies(
		me,
		claimsTestOffers(id),
		decided,
	)
	assert.Equal(t, claimsTestOffers(id), fetch,
		"a peer that waited its rounds must not be deferred again")
	assert.Empty(t, deferred)
	assert.Empty(t, decided)
	state, _, _ := c.claim(id, claimsTestConn(3))
	assert.Equal(t, txsubmissionClaimStateHeld, state,
		"the forced fetch now holds the claim")
}

func TestAwaitTxsubmissionClaimsFetchesWhatTheHolderDropped(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	o := &Ouroboros{txsubmissionClaims: c}
	me, holder := claimsTestConn(1), claimsTestConn(2)
	dropped, settled := claimsTestID(1), claimsTestID(2)
	c.claim(dropped, holder)
	c.claim(settled, holder)

	go func() {
		c.release(holder, dropped)
		c.settle(settled, holder)
	}()
	carry, ok := o.awaitTxsubmissionClaims(
		me,
		claimsTestOffers(dropped, settled),
		make(chan struct{}),
	)
	require.True(t, ok)
	assert.Equal(t, claimsTestOffers(dropped), carry,
		"only the released transaction still needs fetching")
}

func TestAwaitTxsubmissionClaimsStopsWhenConnectionCloses(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(10)
	o := &Ouroboros{txsubmissionClaims: c}
	id := claimsTestID(1)
	c.claim(id, claimsTestConn(2))
	connDone := make(chan struct{})
	close(connDone)

	carry, ok := o.awaitTxsubmissionClaims(
		claimsTestConn(1),
		claimsTestOffers(id),
		connDone,
	)
	assert.False(t, ok)
	assert.Empty(t, carry)
}

// TestTxSubmissionServerInitFetchesAfterHolderReleases drives the pull loop
// over a real session while another peer holds the claim on every offered
// transaction. The loop must wait rather than drop the offer, and fetch the
// bodies itself once the holder lets go: a holder that fails must not take
// the transactions with it.
func TestTxSubmissionServerInitFetchesAfterHolderReleases(t *testing.T) {
	t.Parallel()

	claims := newTxsubmissionClaims()
	var deferredIDs, reclaimedIDs atomic.Int32
	claims.observe = func(event string, count int) {
		switch event {
		case txsubmissionClaimDeferred:
			deferredIDs.Add(int32(count))
		case txsubmissionClaimReclaimed:
			reclaimedIDs.Add(int32(count))
		}
	}
	holder := claimsTestConn(9)
	fixtures := txsubmissionTestFixtures(t)
	for _, fixture := range fixtures {
		state, _, _ := claims.claim(fixture.txId.TxId, holder)
		require.Equal(t, txsubmissionClaimStateGranted, state)
	}
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		claimsA: claims,
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	// Every offered transaction is parked behind the holder, not fetched.
	require.Eventually(t, func() bool {
		return int(deferredIDs.Load()) == len(fixtures)
	}, 10*time.Second, 10*time.Millisecond)
	claims.releaseConn(holder)
	require.Eventually(t, func() bool {
		for _, fixture := range fixtures {
			if !h.mA.HasTransaction(fixture.hash) {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(len(fixtures)), reclaimedIDs.Load())
}

// TestTxSubmissionServerInitSkipsTransactionAnotherPeerSettled checks that an
// offer of a transaction another peer already fetched is not fetched again.
func TestTxSubmissionServerInitSkipsTransactionAnotherPeerSettled(
	t *testing.T,
) {
	t.Parallel()

	claims := newTxsubmissionClaims()
	holder := claimsTestConn(9)
	fixtures := txsubmissionTestFixtures(t)
	for _, fixture := range fixtures {
		id := fixture.txId.TxId
		claims.claim(id, holder)
		claims.settle(id, holder)
	}
	var blockingWaits atomic.Int32
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		claimsA:           claims,
		onBlockingNextTxB: func() { blockingWaits.Add(1) },
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	// The second blocking request is issued only after node A has dealt with
	// the whole offer.
	require.Eventually(t, func() bool {
		return blockingWaits.Load() >= 2
	}, 10*time.Second, 10*time.Millisecond)
	for _, fixture := range fixtures {
		assert.False(t, h.mA.HasTransaction(fixture.hash))
	}
}

// TestTxSubmissionServerInitRefreshesRetainedTransactionInMempool checks that
// an offer of a transaction another peer settled is still fetched while the
// mempool holds it: the duplicate admission is what refreshes its expiry.
func TestTxSubmissionServerInitRefreshesRetainedTransactionInMempool(
	t *testing.T,
) {
	t.Parallel()

	claims := newTxsubmissionClaims()
	holder := claimsTestConn(9)
	fixtures := txsubmissionTestFixtures(t)
	for _, fixture := range fixtures {
		id := fixture.txId.TxId
		claims.claim(id, holder)
		claims.settle(id, holder)
	}
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		claimsA: claims,
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mA, fixtures...)
	seeded := time.Now()
	addTxSubmissionTestFixtures(t, h.mB, fixtures...)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	require.Eventually(t, func() bool {
		for _, fixture := range fixtures {
			tx, ok := h.mA.GetTransaction(fixture.hash)
			if !ok || !tx.LastSeen.After(seeded) {
				return false
			}
		}
		return true
	}, 10*time.Second, 10*time.Millisecond)
}

func TestAwaitTxsubmissionClaimsKeepsWaitingWhileHolderSettles(t *testing.T) {
	t.Parallel()
	c, _ := newTestClaims(20)
	c.maxWait = 5 * time.Second
	o := &Ouroboros{txsubmissionClaims: c}
	me, holder := claimsTestConn(1), claimsTestConn(2)
	ids := make([][32]byte, 8)
	for i := range ids {
		ids[i] = claimsTestID(byte(i + 1))
		c.claim(ids[i], holder)
	}
	go func() {
		for _, id := range ids {
			time.Sleep(20 * time.Millisecond)
			c.settle(id, holder)
		}
	}()

	carry, ok := o.awaitTxsubmissionClaims(
		me,
		claimsTestOffers(ids...),
		make(chan struct{}),
	)
	require.True(t, ok)
	assert.Empty(t, carry,
		"a holder settling one by one is progress, not a reason to force")
}

func TestAwaitTxsubmissionClaimsForcesWhatIsStillHeldAfterTheBudget(
	t *testing.T,
) {
	t.Parallel()
	c, _ := newTestClaims(10)
	c.maxWait = 100 * time.Millisecond
	o := &Ouroboros{txsubmissionClaims: c}
	me, holder := claimsTestConn(1), claimsTestConn(2)
	stuck, settled := claimsTestID(1), claimsTestID(2)
	c.claim(stuck, holder)
	c.claim(settled, holder)
	go func() {
		time.Sleep(10 * time.Millisecond)
		c.settle(settled, holder)
	}()

	carry, ok := o.awaitTxsubmissionClaims(
		me,
		claimsTestOffers(stuck, settled),
		make(chan struct{}),
	)
	require.True(t, ok)
	assert.Equal(t, claimsTestOffers(stuck), carry,
		"the stuck ID is forced; the settled one is not fetched")
}

// TestTxSubmissionServerInitReleasesRejectedTransactionForOtherPeers checks
// that a rejected copy does not hide the transaction from other peers: its ID
// does not cover the witnesses, so another peer's copy may be valid.
func TestTxSubmissionServerInitReleasesRejectedTransactionForOtherPeers(
	t *testing.T,
) {
	t.Parallel()

	claims := newTxsubmissionClaims()
	// An hour-long lease means only an explicit release can free the claim;
	// letting it expire would pass even without one.
	claims.lease = time.Hour
	fixtures := txsubmissionTestFixtures(t)
	rejected := fixtures[0]
	logBuf := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, nil))
	h := newTxSubmissionRelayHarnessWithOpts(t, txSubmissionRelayHarnessOpts{
		logger: logger,
		validatorA: txsubmissionSelectiveRejectingValidator{
			rejectedHash: rejected.hash,
		},
		claimsA: claims,
	})
	defer h.close(t)

	addTxSubmissionTestFixtures(t, h.mB, rejected)
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))

	require.Eventually(t, func() bool {
		return strings.Contains(logBuf.String(), "failed to add tx")
	}, 10*time.Second, 10*time.Millisecond)
	other := claimsTestConn(9)
	require.Eventually(t, func() bool {
		state, _, _ := claims.claim(rejected.txId.TxId, other)
		return state == txsubmissionClaimStateGranted
	}, 10*time.Second, 10*time.Millisecond,
		"another peer must be able to fetch its own copy of the transaction")
}
