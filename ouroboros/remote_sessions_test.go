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
	"encoding/hex"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros_connection "github.com/blinklabs-io/gouroboros/connection"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/stretchr/testify/require"
)

// TestRemoteFollowsChainTracksServerSession drives a node-to-node peer
// through the real chain-sync server callbacks. A remote that has only found
// an intersection does not follow yet; one the server has answered a
// RequestNext for does.
func TestRemoteFollowsChainTracksServerSession(t *testing.T) {
	t.Parallel()

	f := newChainsyncServerFixture(t, csmock.ModeNtN)
	connId := f.conn.Id()
	require.False(t, f.o.RemoteFollowsChain(connId),
		"a connection with no chain-sync session must not follow")

	require.NoError(t, f.h.FindIntersect(makeFindIntersectPoints(1)))
	require.True(t, f.observe(t).IsIntersectFound())
	require.False(t, f.o.RemoteFollowsChain(connId),
		"an intersection alone is not following the chain")

	require.NoError(t, f.h.RequestNext())
	f.observe(t)
	testutil.WaitForCondition(t, func() bool {
		return f.o.RemoteFollowsChain(connId)
	}, 5*time.Second, "an answered RequestNext must make the remote a follower")

	// A remote that stops following sends MsgDone and keeps the connection.
	require.NoError(t, f.h.SendDone())
	testutil.WaitForCondition(t, func() bool {
		return !f.o.RemoteFollowsChain(connId)
	}, 5*time.Second, "a remote that sent MsgDone must stop counting")
	require.NotNil(t, f.o.connManager.GetConnectionById(connId),
		"the connection stays open after the remote ends its session")

	// The restarted server instance serves a new session on the same
	// connection, and a remote that follows again counts again.
	require.NoError(t, f.h.FindIntersect(makeFindIntersectPoints(1)))
	require.True(t, f.observe(t).IsIntersectFound())
	require.NoError(t, f.h.RequestNext())
	f.observe(t)
	testutil.WaitForCondition(t, func() bool {
		return f.o.RemoteFollowsChain(connId)
	}, 5*time.Second, "a remote that follows again after MsgDone must count again")

	// Closing the connection drops the session record.
	require.NoError(t, f.conn.Close(t.Context()))
	f.o.HandleConnClosedEvent(event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{ConnectionId: connId},
	))
	_, recorded := f.o.chainsyncServerSessions.Load(connId)
	require.False(t, recorded, "a closed connection must not keep a session record")
}

// TestRemoteFollowsChainKeepsSessionOnDelayedClose delivers a close event for
// a connection id while a connection with that id is still open. That is the
// order a listen-port-reusing peer can produce: the close of an earlier
// connection is handled after a replacement with the same id has started
// following. The live session must keep counting, and its own close event
// must still remove it.
func TestRemoteFollowsChainKeepsSessionOnDelayedClose(t *testing.T) {
	t.Parallel()

	f := newChainsyncServerFixture(t, csmock.ModeNtN)
	connId := f.conn.Id()
	closed := event.NewEvent(
		connmanager.ConnectionClosedEventType,
		connmanager.ConnectionClosedEvent{ConnectionId: connId},
	)

	require.NoError(t, f.h.FindIntersect(makeFindIntersectPoints(1)))
	require.True(t, f.observe(t).IsIntersectFound())
	require.NoError(t, f.h.RequestNext())
	f.observe(t)
	testutil.WaitForCondition(t, func() bool {
		return f.o.RemoteFollowsChain(connId)
	}, 5*time.Second, "an answered RequestNext must make the remote a follower")

	f.o.HandleConnClosedEvent(closed)
	require.True(t, f.o.RemoteFollowsChain(connId),
		"a close event for an earlier connection must not end a live session")

	require.NoError(t, f.conn.Close(t.Context()))
	f.o.HandleConnClosedEvent(closed)
	require.False(t, f.o.RemoteFollowsChain(connId))
	_, recorded := f.o.chainsyncServerSessions.Load(connId)
	require.False(t, recorded, "the session's own close must remove its record")
}

// TestTxsubmissionServerSessionEndKeepsNewerSession ends a pull loop's
// session after a newer loop on the same connection has begun, as when a
// remote sends MsgDone and then MsgInit before the old loop has returned.
// The newer session must keep counting until it ends itself.
func TestTxsubmissionServerSessionEndKeepsNewerSession(t *testing.T) {
	t.Parallel()

	o := &Ouroboros{}
	connId := gouroboros_connection.NewConnectionId(
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3001},
		&net.TCPAddr{IP: net.IPv4(127, 0, 0, 2), Port: 3001},
	)
	endOld := o.beginTxsubmissionServerSession(connId)
	endNew := o.beginTxsubmissionServerSession(connId)
	endOld()
	require.True(t, o.RemoteSendsTxs(connId),
		"the end of an earlier loop must not end the newer session")
	endNew()
	require.False(t, o.RemoteSendsTxs(connId))
}

// TestRemoteSendsTxsTracksServerSession runs the real tx-submission server
// pull loop over a connection pair. The remote counts as a transaction source
// from its MsgInit until the connection ends.
func TestRemoteSendsTxsTracksServerSession(t *testing.T) {
	t.Parallel()

	h := newTxSubmissionRelayHarness(t)
	closed := false
	defer func() {
		if !closed {
			h.close(t)
		}
	}()
	require.False(t, h.nodeA.RemoteSendsTxs(h.connA.Id()),
		"a connection that has not initialised tx-submission must not count")

	txBytes, err := hex.DecodeString(txsubmissionRelayTestTxHex)
	require.NoError(t, err)
	require.NoError(t, h.mB.AddTransaction(
		t.Context(), txsubmissionRelayTestEraId, txBytes,
	))
	require.NoError(t, h.nodeB.txsubmissionClientStart(h.connB.Id()))
	testutil.WaitForCondition(t, func() bool {
		return h.nodeA.RemoteSendsTxs(h.connA.Id())
	}, 5*time.Second, "the server pull loop must register the remote")

	h.close(t)
	closed = true
	testutil.WaitForCondition(t, func() bool {
		return !h.nodeA.RemoteSendsTxs(h.connA.Id())
	}, 5*time.Second, "the session must end with the connection")
}
