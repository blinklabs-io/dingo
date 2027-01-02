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
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// peerTipAhead is the tip a peer far ahead of a syncing node advertises: it
// says nothing about where the peer's chain meets ours.
func (f *behindPeerFixture) peerTipAhead() ochainsync.Tip {
	tip := f.tipAtDepth(0)
	return ochainsync.Tip{
		Point: ocommon.NewPoint(
			tip.Point.Slot+100_000,
			testHashBytes("opening-rollback-peer-tip"),
		),
		BlockNumber: tip.BlockNumber + 5_000,
	}
}

func (f *behindPeerFixture) sendChainsync(e ChainsyncEvent) {
	e.ConnectionId = f.connId
	f.ls.handleEventChainsync(event.NewEvent(ChainsyncEventType, e))
}

func (f *behindPeerFixture) sendOpeningRollback(depth int) {
	f.sendChainsync(ChainsyncEvent{
		Rollback: true,
		Point:    f.pointAtDepth(depth),
		Tip:      f.peerTipAhead(),
	})
}

// sendHeader delivers a roll-forward header built on the block at
// parentDepth. With hashSeed empty it is the block our chain holds there.
func (f *behindPeerFixture) sendHeader(parentDepth int, hashSeed string) {
	parent := f.tipAtDepth(parentDepth)
	hash := f.pointAtDepth(parentDepth - 1).Hash
	if hashSeed != "" {
		hash = testHashBytes(hashSeed)
	}
	point := ocommon.NewPoint(parent.Point.Slot+10, hash)
	f.sendChainsync(ChainsyncEvent{
		Point: point,
		Tip:   f.peerTipAhead(),
		BlockHeader: mockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(parent.Point.Hash),
			blockNumber: parent.BlockNumber + 1,
			slot:        point.Slot,
		},
		BlockNumber: parent.BlockNumber + 1,
	})
}

// fetchRequests records the candidate body fetches the ledger asks for, which
// is how a fork the ledger decided to follow shows itself before any block of
// it has been applied.
func (f *behindPeerFixture) fetchRequests() <-chan ocommon.Point {
	requests := make(chan ocommon.Point, 4)
	f.ls.config.BlockfetchRequestRangeFunc = func(
		_ ouroboros.ConnectionId,
		_, end ocommon.Point,
	) (uint64, error) {
		requests <- end
		return 1, nil
	}
	return requests
}

// sendForkHeader delivers a header that leaves our chain below parentDepth,
// its producer authorized for fork resolution by ingress verification.
func (f *behindPeerFixture) sendForkHeader(
	parentDepth int,
	hashSeed string,
) ocommon.Point {
	parent := f.tipAtDepth(parentDepth)
	hash := testHashBytes(hashSeed)
	point := ocommon.NewPoint(parent.Point.Slot+10, hash)
	f.sendChainsync(ChainsyncEvent{
		Point: point,
		Tip: ochainsync.Tip{
			Point:       point,
			BlockNumber: f.tipAtDepth(0).BlockNumber + 1,
		},
		BlockHeader: mockHeader{
			hash:        lcommon.NewBlake2b256(hash),
			prevHash:    lcommon.NewBlake2b256(parent.Point.Hash),
			blockNumber: f.tipAtDepth(0).BlockNumber + 1,
			slot:        point.Slot,
		},
		BlockNumber:                        f.tipAtDepth(0).BlockNumber + 1,
		HeaderCryptoVerificationGeneration: f.ls.loadConsensusSnapshot().generation,
	})
	return point
}

// A peer that reconnects intersects at our tip as of its FindIntersect. Our
// tip moves on before its opening MsgRollBackward arrives, so that rollback
// names a point on our own chain behind our applied tip. It must move only the
// peer's cursor: rolling our chain back to it undid applied blocks, published a
// local-rollback recovery that closed every connection, and broke downstream
// chain iterators. The peer then replays the block we already hold.
func TestOpeningRollbackBehindOurTipKeepsOurChain(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()

	f.sendOpeningRollback(1)
	require.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a session's opening rollback to a point on our chain must not roll our chain back",
	)

	f.sendHeader(1, "")
	assert.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a peer replaying our own chain must not roll it back",
	)
	assert.Equal(t, SyncingChainsyncState, f.ls.chainsyncState)
	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
	f.requireNoResyncEvent(t)
}

// The deferral must not change fork following, and fork following must not
// touch the selected chain before the candidate validates: a peer whose first
// header leaves our chain at its intersection keeps our chain in place while
// the candidate's bodies are fetched for validation.
func TestOpeningRollbackKeepsChainWhileForkCandidateFetches(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	requests := f.fetchRequests()

	f.sendOpeningRollback(2)
	forkPoint := f.sendForkHeader(2, "opening-rollback-fork-block")

	require.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a peer diverging at its intersection must not roll our chain back before its candidate validates",
	)
	select {
	case end := <-requests:
		assert.Equal(t, forkPoint, end)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("a peer diverging at its intersection must start a candidate fetch")
	}
	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
}

// The ingress apply gate can withhold a session's headers until the peer is
// selected, so its first header reaching the ledger need not build on the
// rollback point. Such a header carries no evidence that the peer's chain
// leaves ours there, and the rollback must not undo our chain for it.
func TestOpeningRollbackDroppedWhenFirstHeaderSkipsAhead(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()

	f.sendOpeningRollback(3)
	unknownParent := testHashBytes("opening-rollback-withheld-parent")
	point := ocommon.NewPoint(localTip.Point.Slot+20, testHashBytes("opening-rollback-ahead"))
	f.sendChainsync(ChainsyncEvent{
		Point: point,
		Tip:   f.peerTipAhead(),
		BlockHeader: mockHeader{
			hash:        lcommon.NewBlake2b256(point.Hash),
			prevHash:    lcommon.NewBlake2b256(unknownParent),
			blockNumber: localTip.BlockNumber + 2,
			slot:        point.Slot,
		},
		BlockNumber: localTip.BlockNumber + 2,
	})

	assert.Equal(t, localTip, f.ls.chain.Tip())
	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
}

// A peer that intersected at a header still queued ahead of our blocks gets
// the same treatment: the header can be committed before the rollback runs,
// and a peer replaying our queue must not trim it.
func TestOpeningRollbackToQueuedHeaderKeepsQueue(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	parent := localTip
	queued := make([]mockHeader, 0, 2)
	for i, seed := range []string{"opening-rollback-queued-1", "opening-rollback-queued-2"} {
		hdr := mockHeader{
			hash:        lcommon.NewBlake2b256(testHashBytes(seed)),
			prevHash:    lcommon.NewBlake2b256(parent.Point.Hash),
			blockNumber: parent.BlockNumber + 1,
			slot:        localTip.Point.Slot + uint64(i+1)*10,
		}
		require.NoError(t, f.ls.chain.AddBlockHeader(context.Background(), hdr))
		queued = append(queued, hdr)
		parent = ochainsync.Tip{
			Point:       ocommon.NewPoint(hdr.slot, hdr.hash.Bytes()),
			BlockNumber: hdr.blockNumber,
		}
	}
	require.Equal(t, 2, f.ls.chain.HeaderCount())

	f.sendChainsync(ChainsyncEvent{
		Rollback: true,
		Point:    ocommon.NewPoint(queued[0].slot, queued[0].hash.Bytes()),
		Tip:      f.peerTipAhead(),
	})
	require.Equal(
		t,
		2,
		f.ls.chain.HeaderCount(),
		"an opening rollback to a queued header must not trim the queue",
	)
	f.sendChainsync(ChainsyncEvent{
		Point:       ocommon.NewPoint(queued[1].slot, queued[1].hash.Bytes()),
		Tip:         f.peerTipAhead(),
		BlockHeader: queued[1],
		BlockNumber: queued[1].blockNumber,
	})

	assert.Equal(t, localTip, f.ls.chain.Tip())
	assert.Equal(
		t,
		2,
		f.ls.chain.HeaderCount(),
		"a peer replaying our queued headers must not trim them",
	)
}

// Once a session has delivered a header, a rollback is the peer moving off a
// chain it already showed us. It reaches fork handling at once, but the
// selected chain stays until a candidate validates.
func TestStreamingSessionRollbackKeepsChainWhileForkCandidateFetches(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	requests := f.fetchRequests()

	f.sendHeader(1, "")
	f.sendChainsync(ChainsyncEvent{
		Rollback: true,
		Point:    f.pointAtDepth(2),
		Tip:      f.peerTipAhead(),
	})
	require.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a streaming peer's rollback must not roll our chain back",
	)
	forkPoint := f.sendForkHeader(2, "streaming-rollback-fork-block")

	require.Equal(t, localTip, f.ls.chain.Tip())
	select {
	case end := <-requests:
		assert.Equal(t, forkPoint, end)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("a streaming peer's fork must start a candidate fetch")
	}
	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
}

// A connection's opening-rollback state ends with the connection.
func TestOpeningRollbackStateClearedOnConnectionClose(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)

	f.sendOpeningRollback(1)
	require.Len(t, f.ls.chainsyncOpeningRollbacks, 1)
	f.ls.handleConnectionClosedEvent(event.NewEvent(
		ConnectionClosedEventType,
		ConnectionClosedEvent{ConnectionId: f.connId},
	))

	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
	assert.Empty(t, f.ls.chainsyncHeaderSessions)
}

// An in-place re-intersect opens a new session on a connection that has
// already streamed headers. Its opening rollback to a point behind our tip on
// our chain must move only the peer's cursor, exactly as on a fresh
// connection: applying it undid blocks already applied and published a
// local-rollback recovery that closed every connection.
func TestReintersectOpeningRollbackBehindOurTipKeepsOurChain(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	f.sendHeader(1, "")

	f.sendChainsync(ChainsyncEvent{SessionReopened: true})
	f.sendOpeningRollback(3)
	require.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a re-intersect's opening rollback must not roll our chain back",
	)
	f.sendHeader(3, "")

	assert.Equal(
		t,
		localTip,
		f.ls.chain.Tip(),
		"a re-intersected peer replaying our chain must not roll it back",
	)
	assert.Empty(t, f.ls.chainsyncOpeningRollbacks)
	f.requireNoResyncEvent(t)
}

// A re-intersected peer whose first header leaves our chain at the
// intersection keeps our chain in place while its candidate is fetched.
func TestReintersectOpeningRollbackKeepsChainWhileForkCandidateFetches(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	localTip := f.ls.chain.Tip()
	requests := f.fetchRequests()
	f.sendHeader(1, "")

	f.sendChainsync(ChainsyncEvent{SessionReopened: true})
	f.sendOpeningRollback(2)
	forkPoint := f.sendForkHeader(2, "reintersect-fork-block")

	require.Equal(t, localTip, f.ls.chain.Tip())
	select {
	case end := <-requests:
		assert.Equal(t, forkPoint, end)
	case <-time.After(testutil.AsyncWait):
		t.Fatal("a re-intersected peer's fork must start a candidate fetch")
	}
}

// Resync requests for one connection are coalesced because the subscriber
// used to close the connection once per divergence, and the reconnect came
// back under a new connection ID. A re-intersect keeps the ID, so a
// divergence on the new cursor must be published rather than coalesced into
// the request that opened it: suppressed, the peer keeps delivering headers
// the ledger discards until the window expires.
func TestReintersectEndsResyncCoalescing(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	reason := event.ChainsyncResyncReasonHeaderAuthorizationChanged

	require.False(t, f.ls.coalesceChainsyncResync(f.connId, reason))
	require.True(
		t,
		f.ls.coalesceChainsyncResync(f.connId, reason),
		"a repeat on the same cursor is coalesced",
	)

	f.sendChainsync(ChainsyncEvent{SessionReopened: true})

	assert.False(
		t,
		f.ls.coalesceChainsyncResync(f.connId, reason),
		"a divergence on the re-intersected cursor must be published",
	)
}

// A connection's buffered headers and its consecutive-mismatch count describe
// the cursor that delivered them. Both used to end with the connection. After
// a re-intersect the peer replays from the intersection, so headers buffered
// from the old cursor would sit ahead of the replay and break its order when
// the connection takes over the header pipeline, and old mismatches would
// count the new cursor's first mismatch as a persistent fork.
func TestReintersectDropsOldCursorBufferedHeaders(t *testing.T) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	key := connIdKey(f.connId)
	var rejected []bool
	f.ls.bufferedHeaderMutex.Lock()
	f.ls.bufferedHeaderEvents = map[string][]ChainsyncEvent{
		key: {{
			ConnectionId: f.connId,
			Point:        f.peerTipAhead().Point,
			PeerTipAdmission: func(admitted bool) {
				rejected = append(rejected, !admitted)
			},
		}},
	}
	f.ls.bufferedHeaderMutex.Unlock()
	f.ls.headerMismatchMu.Lock()
	f.ls.headerMismatchCounts = map[string]int{key: 3}
	f.ls.headerMismatchMu.Unlock()

	f.sendChainsync(ChainsyncEvent{SessionReopened: true})

	f.ls.bufferedHeaderMutex.Lock()
	buffered := len(f.ls.bufferedHeaderEvents[key])
	f.ls.bufferedHeaderMutex.Unlock()
	assert.Zero(t, buffered, "the old cursor's buffered headers must be dropped")
	assert.Equal(t, []bool{true}, rejected,
		"a dropped header's staged peer tip must be rejected")
	f.ls.headerMismatchMu.Lock()
	mismatches := f.ls.headerMismatchCounts[key]
	f.ls.headerMismatchMu.Unlock()
	assert.Zero(t, mismatches, "the new cursor starts with no mismatches")
}

// A rollback deferred to the peer's next header may be dropped there, yet the
// peer's cursor has moved to its point. A header the peer sent from its old
// cursor past that point must not stay replayable after an in-place
// re-intersect.
func TestDeferredOpeningRollbackWithdrawsHeaderHistoryPastItsPoint(
	t *testing.T,
) {
	t.Parallel()

	f := newBehindPeerFixture(t)
	f.sendHeader(1, "fork-header")
	key := connIdKey(f.connId)
	require.NotNil(
		t, f.ls.peerHeaderHistorySnapshot(key),
		"the streamed header is retained",
	)

	f.sendChainsync(ChainsyncEvent{SessionReopened: true})
	f.sendOpeningRollback(3)
	require.Len(t, f.ls.chainsyncOpeningRollbacks, 1,
		"the rollback is deferred")

	assert.Nil(
		t,
		f.ls.peerHeaderHistorySnapshot(key),
		"a deferred rollback still withdraws the headers past its point",
	)
}
