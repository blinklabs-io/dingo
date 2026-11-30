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
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/stretchr/testify/require"
)

// TestChainsyncServerRequestNextBeforeIntersectStartsAtOrigin verifies a
// client that asks for an update before any FindIntersect starts at origin, as
// the ChainSync protocol initialises a new consumer's read pointer, and is
// served the whole chain rather than only blocks after the tip.
func TestChainsyncServerRequestNextBeforeIntersectStartsAtOrigin(
	t *testing.T,
) {
	t.Parallel()

	f := newChainsyncServerFixture(t, csmock.ModeNtC)
	f.appendLinkedBlocks(t, 2)

	f.requireServesFromIntersect(t, csmock.OriginPoint(), 1, 2)
}

// clientUpdate is one update a gouroboros chainsync client received.
type clientUpdate struct {
	rollback bool
	point    ocommon.Point
	cbor     []byte
}

// TestChainsyncStateResetClientCancelsReplacedIterator verifies ResetClient
// cancels the iterator it replaces. The chain tracks every iterator until it is
// cancelled, so an uncancelled one would leak on each re-intersect.
func TestChainsyncStateResetClientCancelsReplacedIterator(t *testing.T) {
	t.Parallel()

	f := newChainsyncServerFixture(t, csmock.ModeNtC)
	tip := f.appendLinkedBlocks(t, 1)[0]
	connId := newTestConnId("127.0.0.1:6000", "10.0.0.1:3001")
	replaced, err := f.o.chainsyncState.AddClient(connId, tip)
	require.NoError(t, err)
	replacedIter := replaced.ChainIter
	t.Cleanup(replacedIter.Cancel)

	_, err = f.o.chainsyncState.ResetClient(connId, ocommon.NewPointOrigin())
	require.NoError(t, err)

	// At the tip, a blocking Next returns only on a new block or cancellation.
	nextErr := make(chan error, 1)
	go func() {
		_, err := replacedIter.Next(true)
		nextErr <- err
	}()
	err = testutil.RequireReceive(
		t,
		nextErr,
		2*time.Second,
		"replaced iterator's Next",
	)
	require.ErrorIs(t, err, context.Canceled)
}

// TestChainsyncServerGouroborosClientReintersectMovesReadPointer drives Dingo's
// real server callbacks with the gouroboros chainsync client over loopback TCP,
// through the Sync-then-Reintersect sequence Dingo's own client uses to resync
// in place. The client re-intersects while its request is parked at the tip,
// so new blocks answer that request before the FindIntersect.
func TestChainsyncServerGouroborosClientReintersectMovesReadPointer(
	t *testing.T,
) {
	t.Parallel()

	parked := make(chan struct{}, 8)
	f := newChainsyncServerFixtureWithConfig(
		t,
		csmock.ModeNtC,
		OuroborosConfig{},
		func(o *Ouroboros) {
			o.chainsyncServerAwaitNextHook = func() { parked <- struct{}{} }
		},
	)
	points := f.appendLinkedBlocks(t, 3)
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	serverCfg := ochainsync.NewConfig(
		f.o.chainsyncServerConnOpts(context.Background(), f.limiter, false)...,
	)
	serverReady := make(chan *ouroboros.Connection, 1)
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		serverConn, err := ouroboros.New(
			ouroboros.WithConnection(conn),
			ouroboros.WithServer(true),
			ouroboros.WithNodeToNode(false),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithDelayProtocolStart(true),
			ouroboros.WithLogger(logger),
			ouroboros.WithChainSyncConfig(serverCfg),
		)
		if err != nil {
			serverErr <- err
			return
		}
		serverReady <- serverConn
	}()

	updates := make(chan clientUpdate, 32)
	intersected := make(chan struct{}, 2)
	clientCfg := ochainsync.NewConfig(
		ochainsync.WithPipelineLimit(1),
		ochainsync.WithIntersectFoundFunc(func(
			_ ochainsync.CallbackContext,
			_ ocommon.Point,
			_ ochainsync.Tip,
		) error {
			intersected <- struct{}{}
			return nil
		}),
		ochainsync.WithRollForwardRawFunc(func(
			_ ochainsync.CallbackContext,
			_ uint,
			blockCbor []byte,
			_ ochainsync.Tip,
		) error {
			updates <- clientUpdate{cbor: bytes.Clone(blockCbor)}
			return nil
		}),
		ochainsync.WithRollBackwardFunc(func(
			_ ochainsync.CallbackContext,
			point ocommon.Point,
			_ ochainsync.Tip,
		) error {
			updates <- clientUpdate{rollback: true, point: point}
			return nil
		}),
	)
	clientNetConn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	client, err := ouroboros.New(
		ouroboros.WithConnection(clientNetConn),
		ouroboros.WithNodeToNode(false),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithDelayProtocolStart(true),
		ouroboros.WithLogger(logger),
		ouroboros.WithChainSyncConfig(clientCfg),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	var serverConn *ouroboros.Connection
	select {
	case serverConn = <-serverReady:
	case err := <-serverErr:
		require.NoError(t, err, "server connection")
	case <-time.After(5 * time.Second):
		require.FailNow(t, "server handshake timed out")
	}
	t.Cleanup(func() { _ = serverConn.Close(context.Background()) })
	// The post-AwaitReply waiter resolves its peer through ConnManager.
	require.True(
		t,
		f.o.connManager.AddConnection(
			serverConn,
			true,
			clientNetConn.LocalAddr().String(),
		),
	)
	serverConn.ChainSync().Server.Start()
	client.ChainSync().Client.Start()

	requireRollBackward := func(want ocommon.Point) {
		t.Helper()
		got := testutil.RequireReceive(t, updates, 5*time.Second, "update")
		require.True(t, got.rollback, "expected RollBackward, got RollForward")
		require.Equal(t, want, got.point, "rollback point")
	}
	requireRollForward := func(block int) {
		t.Helper()
		got := testutil.RequireReceive(t, updates, 5*time.Second, "update")
		require.False(
			t,
			got.rollback,
			"expected RollForward of block %d, got RollBackward to slot %d",
			block,
			got.point.Slot,
		)
		require.Equal(
			t,
			testLinkedBlockCbor(block),
			got.cbor,
			"block %d",
			block,
		)
	}

	require.NoError(
		t,
		client.ChainSync().Client.Sync(
			[]ocommon.Point{ocommon.NewPointOrigin()},
		),
	)
	testutil.RequireReceive(t, intersected, 5*time.Second, "Sync intersect")
	requireRollBackward(ocommon.NewPointOrigin())
	requireRollForward(1)
	requireRollForward(2)
	requireRollForward(3)
	testutil.RequireReceive(t, parked, 5*time.Second, "request parked at tip")

	type reintersectResult struct {
		point ocommon.Point
		err   error
	}
	reintersected := make(chan reintersectResult, 1)
	go func() {
		point, _, err := client.ChainSync().Client.Reintersect(
			[]ocommon.Point{points[0]},
		)
		reintersected <- reintersectResult{point: point, err: err}
	}()
	// Reintersect stops the sync loop, then waits for the parked request to be
	// answered before it sends FindIntersect. The loop may send one more
	// RequestNext before it sees the stop, so keep answering parked requests
	// with new blocks until the intersection arrives. A request parked before
	// FindIntersect holds Reintersect back, so once intersected is ready any
	// park is the resumed sync's.
	last := 3
	prev := gledger.NewBlake2b256(points[2].Hash)
	for {
		last++
		_, prev = f.appendLinkedBlock(t, last, prev)
		requireRollForward(last)
		select {
		case <-intersected:
		case <-parked:
			select {
			case <-intersected:
			default:
				continue
			}
		case <-time.After(5 * time.Second):
			require.FailNow(t, "Reintersect neither intersected nor parked")
		}
		break
	}
	result := testutil.RequireReceive(
		t,
		reintersected,
		5*time.Second,
		"Reintersect result",
	)
	require.NoError(t, result.err)
	require.Equal(t, points[0], result.point, "IntersectFound point")

	requireRollBackward(points[0])
	for block := 2; block <= last; block++ {
		requireRollForward(block)
	}
}
