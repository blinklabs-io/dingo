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
	"context"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dchainsync "github.com/blinklabs-io/dingo/chainsync"
	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// reintersectFixture runs dingo's resync handler against a real chainsync
// client whose peer streams blocks as fast as it is asked.
type reintersectFixture struct {
	o         *Ouroboros
	cm        *connmanager.ConnectionManager
	state     *dchainsync.State
	connId    ouroboros.ConnectionId
	intersect ocommon.Point
	logger    *slog.Logger
	results   chan string

	findIntersects atomic.Int32
	rollForwards   atomic.Int32
	rollBackwards  atomic.Int32
	// await makes the peer answer every later RequestNext with AwaitReply and
	// never send the block, as a peer at its tip does.
	await atomic.Bool
	// refuseIntersect makes the peer answer every later FindIntersect with
	// IntersectNotFound.
	refuseIntersect atomic.Bool
	// awaitReplies counts the AwaitReply answers the peer has sent.
	awaitReplies atomic.Int32

	// parked holds the server sides of the requests the peer answered with
	// AwaitReply and has not yet answered with a block; see answerParked.
	parked []*ochainsync.Server

	mu                  sync.Mutex
	offered             [][]ocommon.Point
	needRollback        bool
	observeIntersection func()
	// ledgerEvents records the rollback and session-reopen events reaching
	// the ledger's chainsync stream, in order: "rollback" or "reopened".
	ledgerEvents []string
}

type reintersectResultHandler struct {
	results chan<- string
}

func (h reintersectResultHandler) Enabled(context.Context, slog.Level) bool {
	return true
}

func (h reintersectResultHandler) WithAttrs([]slog.Attr) slog.Handler {
	return h
}

func (h reintersectResultHandler) WithGroup(string) slog.Handler {
	return h
}

func (h reintersectResultHandler) Handle(
	_ context.Context,
	record slog.Record,
) error {
	switch record.Message {
	case "re-intersected chainsync in place",
		"chainsync re-intersect failed on a closed connection",
		"chainsync re-intersect failed, closing connection":
		select {
		case h.results <- record.Message:
		default:
		}
	}
	return nil
}

func newReintersectFixture(
	t *testing.T,
	timeout time.Duration,
) *reintersectFixture {
	t.Helper()
	results := make(chan string, 32)
	logger := slog.New(reintersectResultHandler{results: results})
	bus := event.NewEventBus(nil, logger)
	t.Cleanup(bus.Close)
	cm := connmanager.NewConnectionManager(
		connmanager.ConnectionManagerConfig{EventBus: bus, Logger: logger},
	)
	// t.Context is already cancelled when cleanups run.
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()
		_ = cm.Stop(stopCtx)
	})

	ls, _ := newTestLedgerStateWithChain(t, 3)
	f := &reintersectFixture{
		cm:        cm,
		intersect: ls.PrimaryChainTip().Point,
		logger:    logger,
		results:   results,
	}
	f.o = newOuroboros(OuroborosConfig{EventBus: bus, Logger: logger})
	f.o.eventBus = bus
	f.o.connManager = cm
	installTestLedger(f.o, ls)
	f.o.chainsyncReintersectTimeout = timeout
	bus.SubscribeFunc(ledger.ChainsyncEventType, func(evt event.Event) {
		e, ok := evt.Data.(ledger.ChainsyncEvent)
		if !ok {
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case e.SessionReopened:
			f.ledgerEvents = append(f.ledgerEvents, "reopened")
		case e.Rollback:
			f.ledgerEvents = append(f.ledgerEvents, "rollback")
		}
	})

	client := f.dial(t)
	f.connId = client.Id()
	f.state = dchainsync.NewStateWithConfig(
		bus,
		nil,
		dchainsync.DefaultConfig(),
	)
	require.True(t, f.state.AddClientConnId(f.connId))
	f.o.chainsyncState = f.state
	f.o.SubscribeChainsyncResync(t.Context())
	f.startSync(t, client)
	return f
}

// dial connects a new client to a new peer over a pipe and registers it with
// the connection manager. Every pipe connection has the same ID, so a second
// dial replaces the first connection under its ID.
func (f *reintersectFixture) dial(t *testing.T) *ouroboros.Connection {
	t.Helper()
	tip := testLedgerState(t, f.o).PrimaryChainTip()
	serverPipe, clientPipe := net.Pipe()
	t.Cleanup(func() { _ = serverPipe.Close(); _ = clientPipe.Close() })
	serverConfig := chainsyncConfig(
		ochainsync.WithFindIntersectFunc(func(
			_ ochainsync.CallbackContext,
			points []ocommon.Point,
		) (ocommon.Point, ochainsync.Tip, error) {
			n := f.findIntersects.Add(1)
			f.mu.Lock()
			f.offered = append(f.offered, points)
			f.needRollback = true
			f.mu.Unlock()
			if n > 1 && f.refuseIntersect.Load() {
				return ocommon.Point{}, tip, ochainsync.ErrIntersectNotFound
			}
			return f.intersect, tip, nil
		}),
		ochainsync.WithRequestNextFunc(
			func(cb ochainsync.CallbackContext) error {
				if f.await.Load() {
					f.mu.Lock()
					f.parked = append(f.parked, cb.Server)
					f.mu.Unlock()
					f.awaitReplies.Add(1)
					return cb.Server.AwaitReply()
				}
				f.mu.Lock()
				rollback := f.needRollback
				f.needRollback = false
				f.mu.Unlock()
				if rollback {
					return cb.Server.RollBackward(f.intersect, tip)
				}
				return cb.Server.RollForward(1, []byte{0x80}, tip)
			},
		),
	)
	serverReady := make(chan error, 1)
	var serverConn *ouroboros.Connection
	go func() {
		var err error
		serverConn, err = ouroboros.New(
			ouroboros.WithConnection(serverPipe),
			ouroboros.WithServer(true),
			ouroboros.WithNodeToNode(false),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithDelayProtocolStart(true),
			ouroboros.WithLogger(f.logger),
			ouroboros.WithChainSyncConfig(serverConfig),
		)
		serverReady <- err
	}()
	clientConfig := chainsyncConfig(
		ochainsync.WithPipelineLimit(4),
		ochainsync.WithIntersectFoundFunc(func(
			cb ochainsync.CallbackContext,
			point ocommon.Point,
			tip ochainsync.Tip,
		) error {
			if err := f.o.chainsyncClientIntersectFound(cb, point, tip); err != nil {
				return err
			}
			f.mu.Lock()
			observe := f.observeIntersection
			f.observeIntersection = nil
			f.mu.Unlock()
			if observe != nil {
				observe()
			}
			return nil
		}),
		ochainsync.WithRollForwardRawFunc(func(
			ochainsync.CallbackContext,
			uint,
			[]byte,
			ochainsync.Tip,
		) error {
			f.rollForwards.Add(1)
			return nil
		}),
		// Publishes the rollback to the ledger stream as the production
		// callback does, so its order against the reopen marker is visible.
		ochainsync.WithRollBackwardFunc(func(
			cb ochainsync.CallbackContext,
			point ocommon.Point,
			tip ochainsync.Tip,
		) error {
			f.rollBackwards.Add(1)
			return f.o.eventBus.PublishBlocking(
				ledger.ChainsyncEventType,
				event.NewEvent(
					ledger.ChainsyncEventType,
					ledger.ChainsyncEvent{
						ConnectionId: cb.ConnectionId,
						Rollback:     true,
						Point:        point,
						Tip:          tip,
					},
				),
			)
		}),
	)
	client, err := ouroboros.New(
		ouroboros.WithConnection(clientPipe),
		ouroboros.WithNodeToNode(false),
		ouroboros.WithNetworkMagic(42),
		ouroboros.WithDelayProtocolStart(true),
		ouroboros.WithLogger(f.logger),
		ouroboros.WithChainSyncConfig(clientConfig),
	)
	require.NoError(t, err)
	require.NoError(t, testutil.RequireReceive(
		t, serverReady, 5*time.Second, "server handshake",
	))
	t.Cleanup(
		func() { _ = client.Close(context.Background()); _ = serverConn.Close(context.Background()) },
	)
	require.True(t, f.cm.AddConnection(client, false, "127.0.0.1:3001"))
	serverConn.ChainSync().Server.Start()
	return client
}

// holdNextIntersection pauses the real client callback after Dingo has
// processed the intersection and before the client can request new headers.
func (f *reintersectFixture) holdNextIntersection(
	t *testing.T,
) (<-chan struct{}, func()) {
	t.Helper()
	found := make(chan struct{})
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(resume)
	f.mu.Lock()
	f.observeIntersection = func() {
		close(found)
		<-release
	}
	f.mu.Unlock()
	return found, resume
}

// startSync starts client's sync at the fixture's intersection and waits for
// the peer to stream.
func (f *reintersectFixture) startSync(
	t *testing.T,
	client *ouroboros.Connection,
) {
	t.Helper()
	forwards := f.rollForwards.Load()
	client.ChainSync().Client.Start()
	require.NoError(t, client.ChainSync().Client.Sync(
		[]ocommon.Point{f.intersect},
	))
	testutil.WaitForCondition(
		t,
		func() bool { return f.rollForwards.Load() > forwards },
		5*time.Second,
		"peer never started streaming",
	)
}

func (f *reintersectFixture) publish(reason string) {
	f.o.eventBus.Publish(
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				ConnectionId: f.connId,
				Reason:       reason,
			},
		),
	)
}

func (f *reintersectFixture) connected() bool {
	return f.cm.GetConnectionById(f.connId) != nil
}

// A local resync reason re-intersects the live client on its own connection:
// the peer sees one more FindIntersect, answers it, and keeps streaming.
func TestChainsyncResyncReintersectsInPlace(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)

	f.publish(event.ChainsyncResyncReasonIngressPromotion)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"the resync must send one more FindIntersect",
	)
	forwardsAtIntersect := f.rollForwards.Load()
	testutil.WaitForCondition(
		t,
		func() bool {
			return f.rollBackwards.Load() >= 1 &&
				f.rollForwards.Load() > forwardsAtIntersect
		},
		5*time.Second,
		"the re-intersected sync must roll back to the intersection and stream on",
	)
	require.True(
		t,
		f.connected(),
		"an in-place resync must keep the connection",
	)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.offered[1])
	require.Equal(t, f.intersect, f.offered[1][0],
		"the re-intersect must offer the ledger's own points")
}

// Evidence a peer delivered at or below the new intersection survives the
// re-intersect, and anything above it is dropped.
func TestChainsyncResyncReintersectKeepsHistoryBelowIntersection(
	t *testing.T,
) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	below := newTestBlockHeader(f.intersect.Slot-1, 2, 0xa1)
	at := newTestBlockHeader(f.intersect.Slot, 3, 0xa2)
	above := newTestBlockHeader(f.intersect.Slot+5, 4, 0xa3)
	for _, hdr := range []gledger.BlockHeader{below, at, above} {
		f.state.RecordObservedHeader(dchainsync.ObservedHeader{
			ConnectionId: f.connId,
			BlockHeader:  hdr,
			Point: ocommon.NewPoint(
				hdr.SlotNumber(), hdr.Hash().Bytes(),
			),
		})
	}

	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"the resync must re-intersect",
	)
	testutil.WaitForCondition(
		t,
		func() bool {
			_, _, ok := f.state.LookupObservedHeader(
				f.connId, above.Hash().Bytes(),
			)
			return !ok
		},
		5*time.Second,
		"history above the intersection must be dropped",
	)
	for name, hdr := range map[string][]byte{
		"below": below.Hash().Bytes(),
		"at":    at.Hash().Bytes(),
	} {
		_, _, ok := f.state.LookupObservedHeader(f.connId, hdr)
		require.True(t, ok, "history %s the intersection must survive", name)
	}
	require.True(t, f.connected())
}

// A re-intersect that cannot finish inside the watchdog falls back to the
// close: at its tip a peer answers the drained request only with the next
// block.
func TestChainsyncResyncReintersectWatchdogFallsBackToClose(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 300*time.Millisecond)
	f.await.Store(true)
	// A request answered with AwaitReply stays outstanding, so Reintersect
	// cannot drain before the watchdog expires.
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)

	f.publish(event.ChainsyncResyncReasonIngressPromotion)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a re-intersect that never drains must close the connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"no FindIntersect may be sent while a reply is outstanding")
}

// A peer that does not know any offered point is closed rather than left in
// Idle with no sync running.
func TestChainsyncResyncReintersectNotFoundFallsBackToClose(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	f.refuseIntersect.Store(true)

	f.publish(event.ChainsyncResyncReasonIngressPromotion)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"IntersectNotFound must close the connection",
	)
	require.EqualValues(t, 2, f.findIntersects.Load())
}

// A resync that blames the peer closes it even though a client is running.
func TestChainsyncResyncPeerFaultReasonStillCloses(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)

	f.publish(event.ChainsyncResyncReasonRollbackExceedsK)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a peer-fault resync must close the connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"a peer-fault resync must not re-intersect")
}

// The re-intersected sync resumes as soon as Reintersect returns, so the
// history trim and the withheld-header marker must be settled before the first
// reply of the new cursor, not after Reintersect returns: a header of the new
// cursor delivered in between would be withheld or trimmed.
func TestChainsyncResyncReintersectSettlesStateBeforeSyncResumes(
	t *testing.T,
) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	cfg := chainsyncConfig(f.o.chainsyncClientConnOpts()...)
	require.NotNil(t, cfg.IntersectFoundFunc,
		"production clients must settle a re-intersect on IntersectFound")
	above := newTestBlockHeader(f.intersect.Slot+5, 4, 0xa3)
	f.state.RecordObservedHeader(dchainsync.ObservedHeader{
		ConnectionId: f.connId,
		BlockHeader:  above,
		Point: ocommon.NewPoint(
			above.SlotNumber(), above.Hash().Bytes(),
		),
	})
	f.o.futureHeaderResyncMu.Lock()
	f.o.futureHeaderResyncs[f.connId] = &scheduledChainsyncResync{
		fired:  true,
		reason: event.ChainsyncResyncReasonFutureHeaderAdmissionRecovery,
		cancel: func() {},
	}
	f.o.futureHeaderResyncMu.Unlock()
	found, resume := f.holdNextIntersection(t)

	f.publish(event.ChainsyncResyncReasonFutureHeaderAdmissionRecovery)
	testutil.RequireReceive(t, found, 5*time.Second, "intersection found")
	require.False(t, f.o.futureHeaderResyncPending(f.connId),
		"the new cursor's headers must not be withheld")
	_, _, ok := f.state.LookupObservedHeader(f.connId, above.Hash().Bytes())
	require.False(t, ok,
		"history above the intersection must be gone before the new cursor")
	forwardsBeforeResume := f.rollForwards.Load()
	rollbacksBeforeResume := f.rollBackwards.Load()
	resume()
	testutil.WaitForCondition(
		t,
		func() bool {
			return f.rollBackwards.Load() > rollbacksBeforeResume &&
				f.rollForwards.Load() > forwardsBeforeResume
		},
		5*time.Second,
		"the re-intersected sync must stream on",
	)
}

// The watchdog bounds building the intersect points as well as Reintersect: a
// ledger read that never returns still falls back to the close.
func TestChainsyncResyncReintersectWatchdogBoundsPointBuild(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 300*time.Millisecond)
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	f.o.config.ChainsyncIntersectAtLedgerTip = func() bool {
		<-block
		return false
	}

	f.publish(event.ChainsyncResyncReasonIngressPromotion)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a re-intersect whose points never build must close the connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load())
}

// A resync that arrives after the running re-intersect found its intersection
// is not absorbed by it: that run has already settled its state, so the later
// resync re-intersects again.
func TestChainsyncResyncAfterIntersectFoundReintersectsAgain(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	found, resume := f.holdNextIntersection(t)

	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.RequireReceive(t, found, 5*time.Second, "first intersection found")
	f.o.chainsyncReintersectMu.Lock()
	first := f.o.chainsyncReintersecting[f.connId]
	f.o.chainsyncReintersectMu.Unlock()
	require.NotNil(t, first)
	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.WaitForCondition(
		t,
		func() bool {
			f.o.chainsyncReintersectMu.Lock()
			defer f.o.chainsyncReintersectMu.Unlock()
			next := f.o.chainsyncReintersecting[f.connId]
			return next != nil && next != first
		},
		5*time.Second,
		"a resync after IntersectFound must start a new run",
	)
	resume()
	for range 2 {
		require.Equal(
			t,
			"re-intersected chainsync in place",
			testutil.RequireReceive(
				t,
				f.results,
				5*time.Second,
				"re-intersect outcome",
			),
		)
	}
	require.EqualValues(t, 3, f.findIntersects.Load())
	require.True(t, f.connected())
}

// A re-intersect still running for a closed connection neither absorbs a
// resync of the connection that replaced it under the same ID nor closes that
// replacement when it fails.
func TestChainsyncResyncReintersectIgnoresReplacedConnection(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	var builds atomic.Int32
	building := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	f.o.config.ChainsyncIntersectAtLedgerTip = func() bool {
		if builds.Add(1) == 1 {
			close(building)
			<-release
		}
		return false
	}

	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.RequireReceive(
		t, building, 5*time.Second, "the first re-intersect must start",
	)
	old := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, old)
	require.NoError(t, old.Close(context.Background()))
	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		5*time.Second,
		"the old connection must be removed",
	)
	replacement := f.dial(t)
	require.Equal(t, f.connId, replacement.Id())
	f.startSync(t, replacement)
	findsBefore := f.findIntersects.Load()

	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == findsBefore+1 },
		5*time.Second,
		"the replacement's resync must re-intersect it",
	)
	require.Equal(
		t,
		"re-intersected chainsync in place",
		testutil.RequireReceive(
			t,
			f.results,
			5*time.Second,
			"replacement re-intersect",
		),
	)
	close(release)
	require.Equal(
		t,
		"chainsync re-intersect failed on a closed connection",
		testutil.RequireReceive(
			t,
			f.results,
			5*time.Second,
			"old re-intersect outcome",
		),
	)
	require.Same(t, replacement, f.cm.GetConnectionById(f.connId),
		"the stale re-intersect must not close the replacement")
}

// The rollback a peer sends right after a re-intersect is the opening of a new
// session, not the peer leaving a chain it showed us. The ledger learns that
// from a reopen marker ahead of the rollback on the same ordered stream; an
// initial intersect sends none.
func TestChainsyncResyncReintersectReopensLedgerSession(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)

	f.publish(event.ChainsyncResyncReasonBehindLocalTip)

	testutil.WaitForCondition(
		t,
		func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return len(f.ledgerEvents) >= 3
		},
		5*time.Second,
		"the re-intersect's rollback must reach the ledger stream",
	)
	f.mu.Lock()
	defer f.mu.Unlock()
	require.Equal(t, []string{"rollback", "reopened", "rollback"},
		f.ledgerEvents,
		"the reopen marker must precede the re-intersect's opening rollback")
	require.True(t, f.connected())
}

// A re-intersect whose connection is torn down under it has nothing left to
// recover: it returns without the close fallback, which would otherwise drop
// the connection's history as a fresh resync does.
func TestChainsyncResyncReintersectOnTornDownConnectionIsNoOp(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	below := newTestBlockHeader(f.intersect.Slot-1, 2, 0xb1)
	f.state.RecordObservedHeader(dchainsync.ObservedHeader{
		ConnectionId: f.connId,
		BlockHeader:  below,
		Point: ocommon.NewPoint(
			below.SlotNumber(), below.Hash().Bytes(),
		),
	})
	building := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	f.o.config.ChainsyncIntersectAtLedgerTip = func() bool {
		close(building)
		<-release
		return false
	}
	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.RequireReceive(
		t, building, 5*time.Second, "the re-intersect must start",
	)
	conn := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, conn)
	require.NoError(t, conn.Close(context.Background()))
	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		5*time.Second,
		"the connection must be removed",
	)
	close(release)
	testutil.WaitForCondition(
		t,
		func() bool {
			f.o.chainsyncReintersectMu.Lock()
			defer f.o.chainsyncReintersectMu.Unlock()
			return len(f.o.chainsyncReintersecting) == 0
		},
		5*time.Second,
		"the re-intersect must finish",
	)

	_, _, ok := f.state.LookupObservedHeader(f.connId, below.Hash().Bytes())
	require.True(
		t,
		ok,
		"a re-intersect on a torn-down connection must not run the close fallback",
	)
}

// Closing a connection used to end everything recorded against its cursor:
// the observer header gap, a parked deferred-header recovery and the accepted
// header tip all went with the connection ID. A re-intersect keeps the ID, so
// it must end them itself. Left behind, the gap re-arms an ingress-promotion
// resync on every later header, and the parked recovery re-intersects the peer
// again on the next applied block for a header the new cursor replays anyway.
func TestChainsyncResyncReintersectEndsOldCursorState(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	session := f.state.ClientSession(f.connId)
	f.state.RecordClientObserverHeaderGap(f.connId, session)
	require.True(t, f.state.ClientObserverHeaderGap(f.connId))
	stale := newTestBlockHeader(f.intersect.Slot+5, 4, 0xa4)
	f.o.deferredHeaderRecoveryMu.Lock()
	f.o.deferredHeaderRecovery = map[ouroboros.ConnectionId]deferredHeaderRecoveryState{
		f.connId: {
			point: ocommon.NewPoint(
				stale.SlotNumber(), stale.Hash().Bytes(),
			),
			resolvable: true,
		},
	}
	f.o.deferredHeaderRecoveryMu.Unlock()
	f.o.recordAcceptedHeaderTip(f.connId, stale.Hash().Bytes())
	epoch := f.o.chainsyncCursorEpoch(f.connId)
	rollBackwards := f.rollBackwards.Load()

	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.WaitForCondition(
		t,
		func() bool { return f.rollBackwards.Load() > rollBackwards },
		5*time.Second,
		"the re-intersected sync must roll back to the intersection",
	)

	require.False(t, f.state.ClientObserverHeaderGap(f.connId),
		"a re-intersect replays the headers the observer skipped")
	f.o.deferredHeaderRecoveryMu.Lock()
	_, parked := f.o.deferredHeaderRecovery[f.connId]
	f.o.deferredHeaderRecoveryMu.Unlock()
	require.False(t, parked,
		"a recovery parked for the old cursor must not re-intersect again")
	f.o.acceptedHeaderMu.Lock()
	_, accepted := f.o.acceptedHeaderTips[f.connId]
	f.o.acceptedHeaderMu.Unlock()
	require.False(t, accepted,
		"the old cursor's accepted tip must not extend the new cursor")
	require.Greater(t, f.o.chainsyncCursorEpoch(f.connId), epoch,
		"the new cursor must be distinguishable from the old one")
}

// A resync condemns the client's cursor, but the replies to requests already
// pipelined still arrive while the re-intersect drains them. A close used to
// discard them with the connection. Processed instead, each one is verified
// and fails in the ledger the way the header that triggered the resync did,
// under the ledger's chainsync lock, and a rollback among them would be
// applied to the chain before the new session opens.
func TestDrainedRepliesOfReintersectingClientAreDropped(t *testing.T) {
	t.Parallel()
	f := newPromotionGapFixture(t)
	f.o.chainsyncState.RemoveClientConnId(f.fillers[0])
	f.rollback(t, ocommon.Point{})
	for {
		select {
		case <-f.ledgerCh:
			continue
		default:
		}
		break
	}
	client := &ochainsync.Client{}
	cb := ochainsync.CallbackContext{ConnectionId: f.conn, Client: client}
	f.o.chainsyncReintersectMu.Lock()
	f.o.chainsyncReintersecting[f.conn] = &chainsyncReintersectRun{
		client: client,
	}
	f.o.chainsyncReintersectMu.Unlock()

	require.NoError(t, f.o.chainsyncClientRollForwardAt(
		cb, 0, newTestBlockHeader(100, 1, 0xaa), ochainsync.Tip{
			Point:       ocommon.NewPoint(200, []byte("advertised")),
			BlockNumber: 2,
		}, time.Now(),
	))
	require.NoError(t, f.o.chainsyncClientRollBackward(
		cb, ocommon.NewPoint(50, []byte("old-cursor")), ochainsync.Tip{
			Point:       ocommon.NewPoint(200, []byte("advertised")),
			BlockNumber: 2,
		},
	))

	require.EqualValues(t, 0, f.verified.Load(),
		"a reply of the condemned cursor must not be verified")
	select {
	case evt := <-f.ledgerCh:
		t.Fatalf("a reply of the condemned cursor reached the ledger: %+v",
			evt.Data)
	default:
	}

	// Once the peer has agreed to the new intersection the client's replies
	// belong to the new cursor.
	f.o.chainsyncReintersectMu.Lock()
	f.o.chainsyncReintersecting[f.conn].settled = true
	f.o.chainsyncReintersectMu.Unlock()
	require.NoError(t, f.o.chainsyncClientRollForwardAt(
		cb, 0, newTestBlockHeader(100, 1, 0xaa), ochainsync.Tip{
			Point:       ocommon.NewPoint(200, []byte("advertised")),
			BlockNumber: 2,
		}, time.Now(),
	))
	evt := testutil.RequireReceive(
		t,
		f.ledgerCh,
		5*time.Second,
		"the new cursor's header must be ingested",
	)
	require.NotNil(t, evt.Data.(ledger.ChainsyncEvent).BlockHeader)
}

// A verification-context recovery replays a withheld header, but its ordered
// pipelined descendants can be verified against the newly published state
// while Reintersect drains its old request window. Dropping them freezes the
// competing candidate for one block per outstanding AwaitReply.
func TestDeferredRecoveryKeepsDrainedCandidateReplies(t *testing.T) {
	t.Parallel()
	f := newPromotionGapFixture(t)
	f.o.chainsyncState.RemoveClientConnId(f.fillers[0])
	f.rollback(t, ocommon.Point{})
	for {
		select {
		case <-f.ledgerCh:
			continue
		default:
		}
		break
	}
	client := &ochainsync.Client{}
	cb := ochainsync.CallbackContext{ConnectionId: f.conn, Client: client}
	f.o.chainsyncReintersectMu.Lock()
	f.o.chainsyncReintersecting[f.conn] = &chainsyncReintersectRun{
		client: client,
		preserveReplies: chainsyncReintersectPreservesReplies(
			event.ChainsyncResyncReasonHeaderValidationRecovery,
		),
	}
	f.o.chainsyncReintersectMu.Unlock()

	require.NoError(t, f.o.chainsyncClientRollForwardAt(
		cb, 0, newTestBlockHeader(100, 1, 0xaa), ochainsync.Tip{
			Point:       ocommon.NewPoint(200, []byte("advertised")),
			BlockNumber: 2,
		}, time.Now(),
	))
	require.EqualValues(t, 1, f.verified.Load(),
		"a verification recovery must keep authenticating its ordered replies")
	evt := testutil.RequireReceive(
		t, f.ledgerCh, 5*time.Second,
		"the verified descendant must remain available to chain selection",
	)
	require.NotNil(t, evt.Data.(ledger.ChainsyncEvent).BlockHeader)
}

// An intersection made stale by an absorbed resync is re-done, so no reply of
// its session may reach the ledger: its opening rollback would arrive without
// the session-reopen marker and, built from points older than the drained
// headers, cross more than the security parameter. A verification recovery's
// exemption covers only the replies requested before that FindIntersect.
func TestStaleIntersectionDropsItsRepliesAfterVerificationRecovery(
	t *testing.T,
) {
	t.Parallel()
	f := newPromotionGapFixture(t)
	f.o.chainsyncState.RemoveClientConnId(f.fillers[0])
	f.rollback(t, ocommon.Point{})
	for {
		select {
		case <-f.ledgerCh:
			continue
		default:
		}
		break
	}
	client := &ochainsync.Client{}
	cb := ochainsync.CallbackContext{ConnectionId: f.conn, Client: client}
	f.o.chainsyncReintersectMu.Lock()
	f.o.chainsyncReintersecting[f.conn] = &chainsyncReintersectRun{
		client: client,
		preserveReplies: chainsyncReintersectPreservesReplies(
			event.ChainsyncResyncReasonHeaderAuthorizationChanged,
		),
		absorbed: true,
	}
	f.o.chainsyncReintersectMu.Unlock()
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(200, []byte("advertised")),
		BlockNumber: 2,
	}
	stale := ocommon.NewPoint(50, []byte("stale-intersection"))

	require.NoError(t, f.o.chainsyncClientIntersectFound(cb, stale, tip))
	require.NoError(t, f.o.chainsyncClientRollBackward(cb, stale, tip))

	select {
	case evt := <-f.ledgerCh:
		t.Fatalf("a reply of the stale session reached the ledger: %+v",
			evt.Data)
	default:
	}
}

// "Rollback point not found" means the peer's cursor and the local view of its
// chain no longer line up: a header that does not fit and whose ancestry the
// node does not hold, or a rollback to a point it does not hold. A fresh
// intersection is the recovery either way, and the connection is not needed
// for it.
func TestChainsyncResyncRollbackNotFoundReintersectsInPlace(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)

	f.publish(event.ChainsyncResyncReasonRollbackNotFound)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"a cursor that lost its place must re-intersect",
	)
	require.True(t, f.connected(),
		"finding a new intersection must keep the connection")
}

// A peer whose chain the node cannot follow answers every fresh intersection
// with headers that fail the same way. Closing the connection hands that peer
// to the governor's reconnect backoff; re-intersecting it in place again would
// loop with nothing to slow it.
func TestChainsyncResyncRepeatedRollbackNotFoundCloses(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)

	f.publish(event.ChainsyncResyncReasonRollbackNotFound)
	require.Equal(
		t,
		"re-intersected chainsync in place",
		testutil.RequireReceive(
			t,
			f.results,
			5*time.Second,
			"first re-intersect outcome",
		),
	)
	require.True(t, f.connected())
	f.publish(event.ChainsyncResyncReasonRollbackNotFound)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a cursor that loses its place again at once must close",
	)
	require.EqualValues(t, 2, f.findIntersects.Load(),
		"the repeat must not re-intersect")
}

// publishLocalRollback publishes the resync a local ledger rollback raises:
// no connection ID, the rollback point, and the local-rollback reason.
func (f *reintersectFixture) publishLocalRollback(point ocommon.Point) {
	f.o.eventBus.Publish(
		event.ChainsyncResyncEventType,
		event.NewEvent(
			event.ChainsyncResyncEventType,
			event.ChainsyncResyncEvent{
				Reason: event.ChainsyncResyncReasonLocalLedgerRollback,
				Point:  point,
			},
		),
	)
}

// A local rollback that finds no peer history to replay used to close every
// tracked client's connection. On a connection the peer dialed, the close also
// ended the session our server runs for that peer, so a downstream follower
// lost us, and peer governance does not redial a peer it knows only from that
// connection. The inbound client is re-intersected in place instead.
func TestLocalRollbackWithoutPeerHistoryReintersectsInboundInPlace(
	t *testing.T,
) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	require.True(t, f.state.SetClientStartedAsOutbound(f.connId, false))
	conn := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, conn)
	// The initial sync already rolled back to the intersection.
	rollbacksBefore := f.rollBackwards.Load()

	f.publishLocalRollback(f.intersect)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"the inbound client must be re-intersected",
	)
	forwardsAtIntersect := f.rollForwards.Load()
	testutil.WaitForCondition(
		t,
		func() bool {
			return f.rollBackwards.Load() > rollbacksBefore &&
				f.rollForwards.Load() > forwardsAtIntersect
		},
		5*time.Second,
		"the re-intersected sync must roll back to the intersection and stream on",
	)
	require.Same(t, conn, f.cm.GetConnectionById(f.connId),
		"a local rollback must keep the inbound connection")
}

// A competing peer can roll its protocol cursor back to the same point that
// the ledger then adopts and immediately stream descendants. Re-intersecting
// that already-correct cursor would condemn every pipelined descendant while
// the old request window drains, freezing its chain-selection frontier.
func TestLocalRollbackPreservesCursorAlreadyStreamingFromPoint(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	session := f.state.ClientSession(f.connId)
	f.state.RecordClientProtocolPoint(f.connId, session, f.intersect)
	next := newTestBlockHeader(f.intersect.Slot+1, 4, 0xa5)
	f.state.RecordClientRollForward(
		f.connId,
		session,
		ocommon.NewPoint(next.SlotNumber(), next.Hash().Bytes()),
		next.Era().Id,
		false,
		4,
	)
	require.True(t, f.state.ClientProtocolChainContains(f.connId, f.intersect))
	findsBefore := f.findIntersects.Load()
	forwardsBefore := f.rollForwards.Load()

	f.publishLocalRollback(f.intersect)
	testutil.WaitForCondition(
		t,
		func() bool { return f.rollForwards.Load() > forwardsBefore },
		5*time.Second,
		"the existing cursor must keep streaming",
	)
	require.Equal(
		t,
		findsBefore,
		f.findIntersects.Load(),
		"a cursor already continuing from the rollback point must not re-intersect",
	)
	require.True(t, f.connected())
}

// An outbound connection is still closed so peer governance redials it from
// the new intersect points, as before.
func TestLocalRollbackWithoutPeerHistoryClosesOutbound(t *testing.T) {
	t.Parallel()
	f := newReintersectFixture(t, 10*time.Second)
	outbound, tracked := f.state.ClientStartedAsOutbound(f.connId)
	require.True(t, tracked)
	require.True(t, outbound)

	f.publishLocalRollback(f.intersect)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a local rollback must close an outbound connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"an outbound connection must not be re-intersected")
}

// answerParked makes the peer stream again, sending the block each request it
// answered with AwaitReply was waiting for, as a peer at its tip does when the
// next block arrives.
func (f *reintersectFixture) answerParked(t *testing.T) {
	t.Helper()
	f.await.Store(false)
	f.mu.Lock()
	parked := f.parked
	f.parked = nil
	f.mu.Unlock()
	require.NotEmpty(t, parked, "the peer parked no request")
	tip := testLedgerState(t, f.o).PrimaryChainTip()
	for _, server := range parked {
		require.NoError(t, server.RollForward(1, []byte{0x80}, tip))
	}
}

// requireInboundReintersectOutlastsWatchdog parks an inbound client at its
// peer's tip, raises a resync with publish, and has the peer send its next
// block only after several watchdog periods. The re-intersect drains that
// block first, so until then it waits on the peer; the connection must stay
// open throughout and the sync must resume from the new intersection.
func requireInboundReintersectOutlastsWatchdog(
	t *testing.T,
	publish func(f *reintersectFixture),
) {
	t.Helper()
	const watchdog = 200 * time.Millisecond
	f := newReintersectFixture(t, watchdog)
	require.True(t, f.state.SetClientStartedAsOutbound(f.connId, false))
	conn := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, conn)
	f.await.Store(true)
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)
	// The initial sync already rolled back to the intersection.
	rollbacksBefore := f.rollBackwards.Load()

	publish(f)

	testutil.RequireNever(
		t,
		func() bool { return f.cm.GetConnectionById(f.connId) != conn },
		5*watchdog,
		10*time.Millisecond,
		"an inbound connection must not be closed while its re-intersect "+
			"waits for the peer's next block",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"no FindIntersect may be sent while a reply is outstanding")

	f.answerParked(t)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"the re-intersect must send FindIntersect once the reply drains",
	)
	forwardsAtIntersect := f.rollForwards.Load()
	testutil.WaitForCondition(
		t,
		func() bool {
			return f.rollBackwards.Load() > rollbacksBefore &&
				f.rollForwards.Load() > forwardsAtIntersect
		},
		5*time.Second,
		"the re-intersected sync must roll back to the intersection and stream on",
	)
	require.Same(t, conn, f.cm.GetConnectionById(f.connId),
		"the inbound connection must survive the re-intersect")
}

// Block gaps longer than the watchdog are normal, and a client parked at an
// inbound peer's tip drains only when that peer sends its next block. A local
// rollback used to close such a connection when the watchdog expired; it now
// keeps it and re-intersects once the peer answers.
func TestLocalRollbackInboundReintersectOutlastsWatchdog(t *testing.T) {
	t.Parallel()
	requireInboundReintersectOutlastsWatchdog(t, func(f *reintersectFixture) {
		f.publishLocalRollback(f.intersect)
	})
}

// A local cursor resync on an inbound connection waits for the peer's next
// block the same way.
func TestChainsyncResyncInboundReintersectOutlastsWatchdog(t *testing.T) {
	t.Parallel()
	requireInboundReintersectOutlastsWatchdog(t, func(f *reintersectFixture) {
		f.publish(event.ChainsyncResyncReasonIngressPromotion)
	})
}

// A recovery caused by a local verification-context change comes while the
// peer is healthy, and its client is parked at the peer's tip until the next
// block. An outbound connection must outlast block gaps longer than the
// watchdog there too; the peer's own timers bound a peer that never answers.
func TestChainsyncRecoveryOutboundReintersectOutlastsWatchdog(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{
		event.ChainsyncResyncReasonHeaderValidationRecovery,
		event.ChainsyncResyncReasonHeaderAuthorizationChanged,
		event.ChainsyncResyncReasonForecastCorroborationRecovery,
	} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			requireOutboundRecoveryReintersectOutlastsWatchdog(t, reason)
		})
	}
}

func requireOutboundRecoveryReintersectOutlastsWatchdog(
	t *testing.T,
	reason string,
) {
	t.Helper()
	const watchdog = 200 * time.Millisecond
	f := newReintersectFixture(t, watchdog)
	outbound, tracked := f.state.ClientStartedAsOutbound(f.connId)
	require.True(t, tracked)
	require.True(t, outbound)
	conn := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, conn)
	f.await.Store(true)
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)
	rollbacksBefore := f.rollBackwards.Load()

	f.publish(reason)

	testutil.RequireNever(
		t,
		func() bool { return f.cm.GetConnectionById(f.connId) != conn },
		5*watchdog,
		10*time.Millisecond,
		"a healthy outbound connection must not be closed while its "+
			"recovery re-intersect waits for the peer's next block",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"no FindIntersect may be sent while a reply is outstanding")

	f.answerParked(t)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 2 },
		5*time.Second,
		"the re-intersect must send FindIntersect once the reply drains",
	)
	forwardsAtIntersect := f.rollForwards.Load()
	testutil.WaitForCondition(
		t,
		func() bool {
			return f.rollBackwards.Load() > rollbacksBefore &&
				f.rollForwards.Load() > forwardsAtIntersect
		},
		5*time.Second,
		"the re-intersected sync must roll back to the intersection and stream on",
	)
	require.Same(t, conn, f.cm.GetConnectionById(f.connId),
		"the outbound connection must survive the re-intersect")
}

// A recovery that keeps the replies outlasts the watchdog only while it keeps
// them. An absorbed resync whose reason drops the replies leaves the drain
// with nothing to deliver, so an outbound connection falls back to the close
// as that resync alone would, even when the watchdog has already expired.
func TestOutboundRecoveryReintersectAbsorbingCursorResyncFallsBackToClose(
	t *testing.T,
) {
	t.Parallel()
	const watchdog = 200 * time.Millisecond
	f := newReintersectFixture(t, watchdog)
	outbound, tracked := f.state.ClientStartedAsOutbound(f.connId)
	require.True(t, tracked)
	require.True(t, outbound)
	f.await.Store(true)
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)

	f.publish(event.ChainsyncResyncReasonHeaderValidationRecovery)
	testutil.RequireNever(
		t,
		func() bool { return !f.connected() },
		3*watchdog,
		10*time.Millisecond,
		"the recovery re-intersect must outlast the watchdog",
	)
	f.publish(event.ChainsyncResyncReasonIngressPromotion)
	testutil.WaitForCondition(
		t,
		func() bool {
			f.o.chainsyncReintersectMu.Lock()
			defer f.o.chainsyncReintersectMu.Unlock()
			run := f.o.chainsyncReintersecting[f.connId]
			return run == nil || run.absorbed
		},
		5*time.Second,
		"the running re-intersect must absorb the cursor resync",
	)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a drain that no longer keeps its replies must close the connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load(),
		"no FindIntersect may be sent while a reply is outstanding")
}

// Once the peer has answered FindIntersect, only the local handoff of the new
// cursor is left, and the peer's timers do not bound it. An outbound recovery
// re-intersect stuck there still falls back to the close.
func TestOutboundRecoveryReintersectBoundsSettledHandoff(t *testing.T) {
	t.Parallel()
	const watchdog = 200 * time.Millisecond
	f := newReintersectFixture(t, watchdog)
	outbound, tracked := f.state.ClientStartedAsOutbound(f.connId)
	require.True(t, tracked)
	require.True(t, outbound)
	f.await.Store(true)
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)
	found, _ := f.holdNextIntersection(t)

	f.publish(event.ChainsyncResyncReasonHeaderValidationRecovery)
	testutil.RequireNever(
		t,
		func() bool { return !f.connected() },
		3*watchdog,
		10*time.Millisecond,
		"the recovery re-intersect must outlast the watchdog",
	)
	f.answerParked(t)
	testutil.RequireReceive(
		t, found, 5*time.Second, "the peer never answered FindIntersect",
	)

	// Closing the connection cannot finish while the handoff is held, so the
	// fallback is observed where it starts.
	require.Equal(t,
		"chainsync re-intersect failed, closing connection",
		testutil.RequireReceive(
			t, f.results, 10*time.Second,
			"a re-intersect stuck after its intersection must fall back "+
				"to the close",
		),
	)
}

// On an inbound connection the watchdog still bounds building the intersect
// points, a ledger read: one that never returns falls back to the close.
func TestLocalRollbackInboundReintersectWatchdogBoundsPointBuild(
	t *testing.T,
) {
	t.Parallel()
	f := newReintersectFixture(t, 300*time.Millisecond)
	require.True(t, f.state.SetClientStartedAsOutbound(f.connId, false))
	block := make(chan struct{})
	t.Cleanup(func() { close(block) })
	f.o.config.ChainsyncIntersectAtLedgerTip = func() bool {
		<-block
		return false
	}

	f.publishLocalRollback(f.intersect)

	testutil.WaitForCondition(
		t,
		func() bool { return !f.connected() },
		10*time.Second,
		"a re-intersect whose points never build must close the connection",
	)
	require.EqualValues(t, 1, f.findIntersects.Load())
}

// A local rollback that arrives while an inbound re-intersect waits on the
// peer is absorbed by that run. The run built its intersect points before the
// rollback, which may have removed a block among them, so the intersection
// the peer picks from them is not settled: the run re-intersects once more
// with points built after the rollback, and settles only that intersection.
func TestInboundReintersectAbsorbedLocalRollbackReintersectsAgain(
	t *testing.T,
) {
	t.Parallel()
	f := newReintersectFixture(t, 200*time.Millisecond)
	require.True(t, f.state.SetClientStartedAsOutbound(f.connId, false))
	conn := f.cm.GetConnectionById(f.connId)
	require.NotNil(t, conn)
	var builds atomic.Int32
	f.o.config.ChainsyncIntersectAtLedgerTip = func() bool {
		builds.Add(1)
		return false
	}
	f.await.Store(true)
	testutil.WaitForCondition(
		t,
		func() bool { return f.awaitReplies.Load() > 0 },
		5*time.Second,
		"the peer never parked the client in MustReply",
	)

	f.publishLocalRollback(f.intersect)
	testutil.WaitForCondition(
		t,
		func() bool { return builds.Load() == 1 },
		5*time.Second,
		"the re-intersect must build its points",
	)
	f.publishLocalRollback(f.intersect)
	testutil.WaitForCondition(
		t,
		func() bool {
			f.o.chainsyncReintersectMu.Lock()
			defer f.o.chainsyncReintersectMu.Unlock()
			run := f.o.chainsyncReintersecting[f.connId]
			return run != nil && run.absorbed
		},
		5*time.Second,
		"the running re-intersect must absorb the second rollback",
	)
	require.EqualValues(t, 1, builds.Load(),
		"the second rollback must not start a run of its own")

	f.answerParked(t)

	testutil.WaitForCondition(
		t,
		func() bool { return f.findIntersects.Load() == 3 },
		5*time.Second,
		"the run must re-intersect again after the absorbed rollback",
	)
	require.EqualValues(t, 2, builds.Load(),
		"the second re-intersect must offer points built after the rollback")
	testutil.WaitForCondition(
		t,
		func() bool {
			f.o.chainsyncReintersectMu.Lock()
			defer f.o.chainsyncReintersectMu.Unlock()
			return len(f.o.chainsyncReintersecting) == 0
		},
		5*time.Second,
		"the re-intersect must finish",
	)
	f.mu.Lock()
	reopened := 0
	for _, e := range f.ledgerEvents {
		if e == "reopened" {
			reopened++
		}
	}
	f.mu.Unlock()
	require.Equal(t, 1, reopened,
		"only the intersection from fresh points may be settled")
	require.Same(t, conn, f.cm.GetConnectionById(f.connId))
}
