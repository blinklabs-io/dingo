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
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func claimsTestSeqID(n int) [32]byte {
	var id [32]byte
	binary.BigEndian.PutUint64(id[:8], uint64(n))
	return id
}

// claimsTestSettledRegistry returns a full registry of unexpired retained
// outcomes, IDs 0 to size-1 in settle order.
func claimsTestSettledRegistry(
	size int,
	conn ouroboros.ConnectionId,
) *txsubmissionClaims {
	c, _ := newTestClaims(size)
	for i := range size {
		c.claim(claimsTestSeqID(i), conn)
		c.settle(claimsTestSeqID(i), conn)
	}
	return c
}

// claimsTestRetained reports whether id is held as a settled outcome, without
// claiming it.
func claimsTestRetained(c *txsubmissionClaims, id [32]byte) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[id]
	return ok && entry.done == nil
}

// Retained outcomes leave in the order they settled, not the order they were
// claimed, and an older in-flight claim is never the victim.
func TestTxsubmissionClaimsEvictOldestSettledFirst(t *testing.T) {
	t.Parallel()
	c, clock := newTestClaims(4)
	a := claimsTestConn(1)
	held, first, second, third := claimsTestSeqID(0), claimsTestSeqID(1),
		claimsTestSeqID(2), claimsTestSeqID(3)
	for _, id := range [][32]byte{held, first, second, third} {
		c.claim(id, a)
	}
	for _, id := range [][32]byte{third, first, second} {
		clock.advance(time.Millisecond)
		c.settle(id, a)
	}

	for n, victim := range [][32]byte{third, first, second} {
		require.True(t, claimsTestRetained(c, victim), "victim %d", n)
		c.claim(claimsTestSeqID(10+n), a)
		assert.NotContains(t, c.entries, victim, "victim %d", n)
		assert.Len(t, c.entries, 4)
	}
	state, _, _ := c.claim(held, claimsTestConn(2))
	assert.Equal(t, txsubmissionClaimStateHeld, state)
}

// Every lapsed entry is dropped, waiters woken, before any retained outcome is
// evicted.
func TestTxsubmissionClaimsPurgeExpiredBeforeEvicting(t *testing.T) {
	t.Parallel()
	c, clock := newTestClaims(4)
	events := map[string]int{}
	c.observe = func(event string, count int) { events[event] += count }
	a, b := claimsTestConn(1), claimsTestConn(2)

	oldOutcome := claimsTestSeqID(0)
	c.claim(oldOutcome, a)
	c.settle(oldOutcome, a)
	clock.advance(c.retention - c.lease)
	lapsed1, lapsed2 := claimsTestSeqID(1), claimsTestSeqID(2)
	c.claim(lapsed1, a)
	c.claim(lapsed2, a)
	_, done, _ := c.claim(lapsed1, b)
	fresh := claimsTestSeqID(3)
	c.claim(fresh, a)
	c.settle(fresh, a)
	// The first outcome's retention and both leases run out together.
	clock.advance(c.lease)

	c.claim(claimsTestSeqID(4), a)

	requireClosed(t, done)
	assert.Equal(t, 2, events[txsubmissionClaimExpired])
	assert.Zero(t, events[txsubmissionClaimEvicted])
	assert.True(t, claimsTestRetained(c, fresh))
	assert.Len(t, c.entries, 2)
}

// An entry removed or replaced by release, take, disconnect or a lapsed lease
// must not linger as an eviction candidate: the registry would exceed its cap.
func TestTxsubmissionClaimsRemovedEntriesAreNotEvictionVictims(t *testing.T) {
	t.Parallel()
	const size = 4
	c, clock := newTestClaims(size)
	events := map[string]int{}
	c.observe = func(event string, count int) { events[event] += count }
	a, b := claimsTestConn(1), claimsTestConn(2)

	released, taken, dropped, lapsed := claimsTestSeqID(0),
		claimsTestSeqID(1), claimsTestSeqID(2), claimsTestSeqID(3)
	c.claim(released, a)
	c.release(a, released)
	c.claim(taken, a)
	c.take(taken, b)
	c.settle(taken, b)
	c.claim(dropped, b)
	c.releaseConn(b)
	retaken := claimsTestSeqID(4)
	c.claim(retaken, a)
	c.claim(lapsed, a)
	clock.advance(c.lease)
	c.claim(retaken, b)
	c.settle(retaken, b)
	// Settling a lapsed claim nobody swept still retains its outcome.
	c.settle(lapsed, a)

	// taken settled first, so it is the first to go.
	var ids []int
	for i := range 2 * size {
		ids = append(ids, 10+i)
		c.claim(claimsTestSeqID(10+i), a)
		c.settle(claimsTestSeqID(10+i), a)
		clock.advance(time.Millisecond)
		require.LessOrEqual(t, len(c.entries), size)
		if i == 2 {
			assert.NotContains(t, c.entries, taken)
			assert.True(t, claimsTestRetained(c, lapsed))
		}
	}
	for _, n := range ids[len(ids)-size:] {
		assert.True(t, claimsTestRetained(c, claimsTestSeqID(n)), "id %d", n)
	}
	assert.Zero(t, events[txsubmissionClaimUntracked])
}

// A claim on a full registry must cost the same whatever the registry holds:
// it runs under the lock every peer's claim, settle and release share. The
// small registry is the control, and the fastest of several rounds is compared
// so that a descheduled round does not count.
func TestTxsubmissionClaimsAtCapacityDoNotScan(t *testing.T) {
	t.Parallel()
	const claimsPerRound, rounds = 1000, 5
	conn := claimsTestConn(1)
	measure := func(size int) time.Duration {
		c := claimsTestSettledRegistry(size, conn)
		next := size
		var best time.Duration
		for round := range rounds {
			start := time.Now()
			for range claimsPerRound {
				c.claim(claimsTestSeqID(next), conn)
				c.settle(claimsTestSeqID(next), conn)
				next++
			}
			if elapsed := time.Since(start); round == 0 || elapsed < best {
				best = elapsed
			}
		}
		require.Len(t, c.entries, size)
		return best
	}

	small := measure(64)
	full := measure(txsubmissionClaimMaxEntries)
	if small == 0 {
		t.Skip("clock too coarse to time the control")
	}
	assert.Less(t, full, 20*small,
		"%d claims took %s at capacity %d and %s at capacity 64",
		claimsPerRound, full, txsubmissionClaimMaxEntries, small)
}

func BenchmarkTxsubmissionClaimsAtCapacity(b *testing.B) {
	for _, size := range []int{64, 1024, txsubmissionClaimMaxEntries} {
		b.Run(fmt.Sprintf("entries=%d", size), func(b *testing.B) {
			conn := claimsTestConn(1)
			c := claimsTestSettledRegistry(size, conn)
			next := size
			b.ReportAllocs()
			for b.Loop() {
				c.claim(claimsTestSeqID(next), conn)
				c.settle(claimsTestSeqID(next), conn)
				next++
			}
		})
	}
}
