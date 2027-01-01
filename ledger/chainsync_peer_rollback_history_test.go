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
	"context"
	"sync/atomic"
	"testing"

	ouroboros "github.com/blinklabs-io/gouroboros"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A peer's rollback withdraws the headers it sent past the rollback point.
// Replaying them after the local rollback would rebuild the chain the peer has
// just left.
func TestPeerRollbackWithdrawsHeaderHistoryPastItsPoint(t *testing.T) {
	t.Parallel()

	for name, toOrigin := range map[string]bool{
		"to a block": false,
		"to origin":  true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fixture := newChainsyncRollbackFixtureFromOrigin(t)
			point := ocommon.NewPointOrigin()
			keep := 0
			require.NoError(t, fixture.ls.chain.Rollback(
				context.Background(), point,
			))
			peerChain := originPeerChain(fixture, 3)
			if !toOrigin {
				point = peerChain[0].Point
				keep = 1
			}

			var pending pendingPublishes
			fixture.ls.chainsyncMutex.Lock()
			fixture.ls.processChainsyncRollback(ChainsyncEvent{
				ConnectionId: fixture.connId,
				Rollback:     true,
				Point:        point,
			}, &pending)
			fixture.ls.chainsyncMutex.Unlock()
			pending.flush()

			history := fixture.ls.peerHeaderHistorySnapshot(
				connIdKey(fixture.connId),
			)
			if keep == 0 {
				assert.True(t, history == nil, "no withdrawn header is retained")
			} else {
				require.NotNil(t, history)
				assert.Len(t, history.order, keep)
			}
			result := fixture.ls.RecoverAfterLocalRollback(
				context.Background(),
				[]ouroboros.ConnectionId{fixture.connId},
				point,
			)
			assert.False(t, result.Recovered)
			assert.Zero(t, fixture.ls.chain.HeaderCount(),
				"withdrawn headers must not be queued again")
		})
	}
}

// Headers buffered for replay were sent before the rollback too. A rollback
// that applies nothing still moves the peer's cursor, so the buffered headers
// past its point must not be replayed.
func TestPeerRollbackWithdrawsBufferedHeadersPastItsPoint(t *testing.T) {
	t.Parallel()

	fixture := newChainsyncRollbackFixtureFromOrigin(t)
	require.NoError(t, fixture.ls.chain.Rollback(
		context.Background(), ocommon.NewPointOrigin(),
	))
	peerChain := originPeerChain(fixture, 3)
	key := connIdKey(fixture.connId)
	fixture.ls.bufferedHeaderEvents = map[string][]ChainsyncEvent{
		key: append([]ChainsyncEvent(nil), peerChain...),
	}

	// Only the headers past the point are withdrawn.
	var pending pendingPublishes
	fixture.ls.withdrawPeerHeaders(ChainsyncEvent{
		ConnectionId: fixture.connId,
		Rollback:     true,
		Point:        peerChain[0].Point,
	}, &pending)
	pending.flush()
	requireEventPoints(
		t, peerChain[:1], fixture.ls.bufferedHeaderEvents[key],
	)

	// A rollback to the current tip applies nothing, yet withdraws the rest.
	pending = pendingPublishes{}
	fixture.ls.chainsyncMutex.Lock()
	fixture.ls.processChainsyncRollback(ChainsyncEvent{
		ConnectionId: fixture.connId,
		Rollback:     true,
		Point:        ocommon.NewPointOrigin(),
	}, &pending)
	fixture.ls.chainsyncMutex.Unlock()
	pending.flush()
	assert.Empty(t, fixture.ls.bufferedHeaderEvents[key])
}

// headerCallbackCounts counts what the ingress owner is told about a header.
type headerCallbackCounts struct {
	rejected    atomic.Int32
	withdrawn   atomic.Int32
	invalidated atomic.Int32
}

func (c *headerCallbackCounts) attach(e *ChainsyncEvent) {
	e.PeerTipAdmission = func(admitted bool) {
		if !admitted {
			c.rejected.Add(1)
		}
	}
	e.PeerHeaderWithdrawn = func() { c.withdrawn.Add(1) }
	e.InvalidatePeerHeaderHistory = func() { c.invalidated.Add(1) }
}

// A header the peer's rollback took off its chain is withdrawn, not rejected:
// the peer's cursor is already past it, so the ingress owner must not recover
// it, and must not invalidate history a header rebuilt at the same point may
// already have recorded.
func TestPeerRollbackWithdrawsBufferedHeadersWithoutRejection(t *testing.T) {
	t.Parallel()

	t.Run("no-op rollback", func(t *testing.T) {
		t.Parallel()

		fixture := newChainsyncRollbackFixtureFromOrigin(t)
		require.NoError(t, fixture.ls.chain.Rollback(
			context.Background(), ocommon.NewPointOrigin(),
		))
		peerChain := originPeerChain(fixture, 2)
		var counts headerCallbackCounts
		counts.attach(&peerChain[0])
		fixture.ls.bufferedHeaderEvents = map[string][]ChainsyncEvent{
			connIdKey(fixture.connId): peerChain[:1],
		}

		var pending pendingPublishes
		fixture.ls.chainsyncMutex.Lock()
		fixture.ls.processChainsyncRollback(ChainsyncEvent{
			ConnectionId: fixture.connId,
			Rollback:     true,
			Point:        ocommon.NewPointOrigin(),
		}, &pending)
		fixture.ls.chainsyncMutex.Unlock()
		pending.flush()

		assert.EqualValues(t, 1, counts.withdrawn.Load())
		assert.Zero(t, counts.rejected.Load(),
			"a withdrawn header must not report a rejection")
		assert.Zero(t, counts.invalidated.Load(),
			"a withdrawn header must not invalidate peer history")
	})

	t.Run("deferred opening rollback", func(t *testing.T) {
		t.Parallel()

		f := newBehindPeerFixture(t)
		point := f.pointAtDepth(3)
		var counts headerCallbackCounts
		buffered := ChainsyncEvent{
			ConnectionId: f.connId,
			Point: ocommon.NewPoint(
				point.Slot+10, testHashBytes("abandoned-buffered"),
			),
		}
		counts.attach(&buffered)
		// The reopen rejects what the old cursor buffered, so the header is
		// buffered once the new session is open.
		f.sendChainsync(ChainsyncEvent{SessionReopened: true})
		f.ls.bufferedHeaderMutex.Lock()
		f.ls.bufferedHeaderEvents = map[string][]ChainsyncEvent{
			connIdKey(f.connId): {buffered},
		}
		f.ls.bufferedHeaderMutex.Unlock()
		f.sendOpeningRollback(3)
		require.Len(t, f.ls.chainsyncOpeningRollbacks, 1,
			"the rollback is deferred")

		assert.EqualValues(t, 1, counts.withdrawn.Load())
		assert.Zero(t, counts.rejected.Load(),
			"a withdrawn header must not report a rejection")
		assert.Zero(t, counts.invalidated.Load(),
			"a withdrawn header must not invalidate peer history")
	})
}
