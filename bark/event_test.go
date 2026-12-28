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

package bark

import (
	"context"
	cryptorand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/bark/eventclient"
	"github.com/blinklabs-io/bark/eventtype"
	eventv1alpha1 "github.com/blinklabs-io/bark/proto/v1alpha1/event"
	eventconnect "github.com/blinklabs-io/bark/proto/v1alpha1/event/eventv1alpha1connect"
	"github.com/blinklabs-io/dingo/chain"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/dingo/peergov"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/anypb"
)

type eventFixture struct {
	srv    *httptest.Server
	bus    *event.EventBus
	hub    *eventHub
	client eventconnect.EventServiceClient
}

func newEventFixture(
	t *testing.T,
	mutate func(*BarkConfig),
	publish bool,
) *eventFixture {
	t.Helper()
	return newEventFixtureOn(t, mutate, publish, nil)
}

// newEventFixtureOn is newEventFixture with the server's listener passed
// through wrap, when it is not nil.
func newEventFixtureOn(
	t *testing.T,
	mutate func(*BarkConfig),
	publish bool,
	wrap func(net.Listener) net.Listener,
) *eventFixture {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	cfg := BarkConfig{
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventBus:    bus,
		EventNodeID: "node-a",
	}
	if mutate != nil {
		mutate(&cfg)
	}
	hub := newEventHub(cfg)
	hub.start()
	mux := http.NewServeMux()
	path, handler := newEventServiceHTTPHandler(
		&eventServiceHandler{hub: hub, publishEnabled: publish},
	)
	mux.Handle(path, handler)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.ConnContext = eventConnContext
	if wrap != nil {
		srv.Listener = wrap(srv.Listener)
	}
	srv.EnableHTTP2 = true
	srv.StartTLS()
	// Cleanups run last-in first-out: the hub must end its streams before
	// the server waits for them.
	t.Cleanup(srv.Close)
	t.Cleanup(hub.close)
	return &eventFixture{
		srv: srv,
		bus: bus,
		hub: hub,
		client: eventconnect.NewEventServiceClient(
			srv.Client(),
			srv.URL,
		),
	}
}

// withoutResponseCompression makes the fixture's client decline gzip, so the
// server sends frames as they are. Compressing megabytes of random data is
// uninterruptible work whose duration scales with CPU starvation, and a write
// deadline cannot cut it short.
func (f *eventFixture) withoutResponseCompression() {
	f.client = eventconnect.NewEventServiceClient(
		f.srv.Client(),
		f.srv.URL,
		connect.WithAcceptCompression("gzip", nil, nil),
	)
}

func (f *eventFixture) publishChurn(addr string) {
	f.bus.Publish(
		peergov.PeerChurnEventType,
		event.NewEvent(
			peergov.PeerChurnEventType,
			peergov.PeerChurnEvent{
				Address:  addr,
				OldState: "hot",
				NewState: "warm",
			},
		),
	)
}

func recvEvent(
	t *testing.T,
	recv func() (*eventv1alpha1.Event, error),
) *eventv1alpha1.Event {
	t.Helper()
	type result struct {
		ev  *eventv1alpha1.Event
		err error
	}
	ch := make(chan result, 1)
	go func() {
		ev, err := recv()
		ch <- result{ev, err}
	}()
	select {
	case r := <-ch:
		require.NoError(t, r.err)
		return r.ev
	case <-time.After(eventTestWait):
		t.Fatal("timed out waiting for an event")
		return nil
	}
}

// eventTestWait bounds every wait for a server-side transition in these tests.
// Each transition crosses several goroutine hand-offs (handler, send guard,
// HTTP/2 serve loop, client). When the package's other tests keep every
// processor busy, each hand-off waits for a turn, so a few seconds is not
// enough. The bound only turns a real hang into a failure.
const eventTestWait = 60 * time.Second

// subStream wraps a server stream whose Subscribe call returns only once the
// server sends its first message, so the call runs on its own goroutine.
type subStream struct {
	ready  chan struct{}
	stream *connect.ServerStreamForClient[eventv1alpha1.SubscribeResponse]
	err    error
}

func (s *subStream) wait(t *testing.T) {
	t.Helper()
	select {
	case <-s.ready:
	case <-time.After(eventTestWait):
		t.Fatal("subscribe never returned")
	}
	require.NoError(t, s.err)
}

func (s *subStream) Receive() bool {
	<-s.ready
	return s.err == nil && s.stream.Receive()
}

func (s *subStream) Msg() *eventv1alpha1.SubscribeResponse {
	return s.stream.Msg()
}

func (s *subStream) Err() error {
	<-s.ready
	if s.err != nil {
		return s.err
	}
	return s.stream.Err()
}

func startSubscribe(
	t *testing.T,
	f *eventFixture,
	types ...string,
) *subStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s := &subStream{ready: make(chan struct{})}
	go func() {
		defer close(s.ready)
		s.stream, s.err = f.client.Subscribe(ctx, connect.NewRequest(
			&eventv1alpha1.SubscribeRequest{
				Filter: &eventv1alpha1.EventFilter{EventTypes: types},
			},
		))
	}()
	return s
}

// openSubscribe starts a subscription and waits until the hub has counted it,
// so a following publish cannot race the subscription.
func openSubscribe(
	t *testing.T,
	f *eventFixture,
	types ...string,
) *subStream {
	t.Helper()
	s := startSubscribe(t, f, types...)
	require.Eventually(t, func() bool {
		f.hub.mu.Lock()
		defer f.hub.mu.Unlock()
		return f.hub.active > 0
	}, eventTestWait, 5*time.Millisecond)
	return s
}

func TestEventSubscribeDeliversConvertedEvents(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := openSubscribe(t, f, eventtype.PeerChurn)

	f.publishChurn("10.0.0.1:3001")
	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		if !stream.Receive() {
			return nil, stream.Err()
		}
		return stream.Msg().GetEvent(), nil
	})
	require.Equal(t, eventtype.PeerChurn, ev.GetEventType())
	require.Equal(t, "node-a", ev.GetOriginNodeId())
	require.NotEmpty(t, ev.GetId())
	var data eventv1alpha1.PeerChurnEventData
	require.NoError(t, ev.GetTypedData().UnmarshalTo(&data))
	require.Equal(t, "10.0.0.1:3001", data.GetAddress())
	require.Equal(t, "warm", data.GetNewState())
}

func TestEventSubscribePublishesEachEpochOnce(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, nil, false)
	stream := openSubscribe(t, f, eventtype.EpochTransition)
	publish := func(epoch uint64, nonce []byte) {
		f.bus.Publish(
			event.EpochTransitionEventType,
			event.NewEvent(
				event.EpochTransitionEventType,
				event.EpochTransitionEvent{
					PreviousEpoch: epoch - 1,
					NewEpoch:      epoch,
					BoundarySlot:  epoch * 100,
					EpochNonce:    nonce,
				},
			),
		)
	}
	receiveEpoch := func() uint64 {
		t.Helper()
		ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
			if !stream.Receive() {
				return nil, stream.Err()
			}
			return stream.Msg().GetEvent(), nil
		})
		var data eventv1alpha1.EpochTransitionEventData
		require.NoError(t, ev.GetTypedData().UnmarshalTo(&data))
		return data.GetNewEpoch()
	}

	// The internal stream deliberately emits a provisional clock event, the
	// nonce-bearing block event, and the block event again after a rollback.
	publish(5, nil)
	publish(5, []byte{1})
	publish(5, []byte{2})
	publish(6, nil)

	require.Equal(t, uint64(5), receiveEpoch())
	require.Equal(t, uint64(6), receiveEpoch())
}

func TestEventSubscribeFilterExcludesOtherTypes(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := openSubscribe(t, f, eventtype.MempoolAddTx)

	f.publishChurn("a:1")
	f.bus.Publish(
		mempool.AddTransactionEventType,
		event.NewEvent(
			mempool.AddTransactionEventType,
			mempool.AddTransactionEvent{Hash: "abcd", Body: []byte{1, 2, 3}},
		),
	)
	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		if !stream.Receive() {
			return nil, stream.Err()
		}
		return stream.Msg().GetEvent(), nil
	})
	require.Equal(t, eventtype.MempoolAddTx, ev.GetEventType())
	var data eventv1alpha1.TransactionEventData
	require.NoError(t, ev.GetTypedData().UnmarshalTo(&data))
	require.Equal(t, uint64(3), data.GetSizeBytes())
}

func TestEventSubscribeRejectsUnknownType(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := startSubscribe(t, f, "nope.x")
	require.False(t, stream.Receive())
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(stream.Err()))
}

// eventPublishBurstBound bounds the publish burst in
// TestEventSlowSubscriberDoesNotStallBusOrOthers. Unlike eventTestWait it
// measures the publisher itself: 200 in-memory publishes on the test
// goroutine. A bus that waited on the slow subscriber for even 10 ms per
// event would exceed it.
const eventPublishBurstBound = 2 * time.Second

// A subscriber that never reads must not slow the node's own EventBus
// publishers or other subscribers.
//
// Not t.Parallel: the burst is a wall-clock measurement. Sequential tests run
// before the package's parallel ones are released, so no other bark test
// competes with the burst for a processor.
func TestEventSlowSubscriberDoesNotStallBusOrOthers(t *testing.T) {
	f := newEventFixture(t, nil, false)
	_ = openSubscribe(t, f) // never read from
	fast := startSubscribe(t, f)
	waitActive(t, f, 2)

	start := time.Now()
	for i := range 200 {
		f.publishChurn("p:" + string(rune('a'+i%26)))
	}
	require.Less(t, time.Since(start), eventPublishBurstBound)

	// The fast reader still sees events after the burst.
	f.publishChurn("tail:1")
	deadline := time.After(eventTestWait)
	for {
		ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
			if !fast.Receive() {
				return nil, fast.Err()
			}
			return fast.Msg().GetEvent(), nil
		})
		var d eventv1alpha1.PeerChurnEventData
		require.NoError(t, ev.GetTypedData().UnmarshalTo(&d))
		if d.GetAddress() == "tail:1" {
			return
		}
		select {
		case <-deadline:
			t.Fatal("fast subscriber never saw the last event")
		default:
		}
	}
}

func TestEventHubDetachesLaggingReader(t *testing.T) {
	t.Parallel()

	f := newEventFixture(
		t,
		func(c *BarkConfig) { c.EventBufferSize = 4 },
		false,
	)
	for range 10 {
		f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	}
	_, _, lagged, _ := f.hub.read(
		1,
		func(*eventv1alpha1.Event) bool { return true },
		10,
	)
	require.True(t, lagged, "events 2-6 left the 4-slot ring")
	evs, next, lagged, _ := f.hub.read(
		6,
		func(*eventv1alpha1.Event) bool { return true },
		10,
	)
	require.False(t, lagged)
	require.Len(t, evs, 4)
	require.Equal(t, uint64(10), next)
}

// A client that stops reading blocks the server's Send on flow control, so the
// lag check at the top of the send loop is never reached again. The stream must
// still be detached once the events after its position have left the ring.
func TestEventSubscribeDetachesClientThatStopsReading(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, func(c *BarkConfig) { c.EventBufferSize = 64 }, false)
	f.withoutResponseCompression()
	stream := openSubscribe(t, f, eventtype.PeerChurn)
	appendBlockingBatch(f)
	// The call returns with the first message, so the handler has read the
	// batch and is sending it. Then move the ring past that batch.
	stream.wait(t)
	for range 200 {
		f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	}
	waitActive(t, f, 0)
	// Only the stream was stuck, so its connection stays open for the
	// client's other calls.
	var reused bool
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
	})
	_, err := f.client.ListEventTypes(
		ctx,
		connect.NewRequest(&eventv1alpha1.ListEventTypesRequest{}),
	)
	require.NoError(t, err)
	require.True(t, reused, "the detached stream's connection was closed")
}

// A stuck client must not hold shutdown either: closing the hub ends its
// stream although Send is blocked.
func TestEventSubscribeHubCloseEndsBlockedSend(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, func(c *BarkConfig) { c.EventBufferSize = 64 }, false)
	f.withoutResponseCompression()
	stream := openSubscribe(t, f, eventtype.PeerChurn)
	appendBlockingBatch(f)
	stream.wait(t)
	f.hub.close()
	waitActive(t, f, 0)
}

// An acknowledging client that stops reading blocks Send the same way, and
// must not hold shutdown either.
func TestEventAckHubCloseEndsBlockedSend(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, func(c *BarkConfig) { c.EventBufferSize = 64 }, false)
	f.withoutResponseCompression()
	a := openAck(t, f, "stuck", 0)
	waitActive(t, f, 1)
	appendBlockingBatch(f)
	// One event received shows the handler is sending the batch; the rest
	// cannot fit while the client does not read.
	a.recv(t)
	f.hub.close()
	waitActive(t, f, 0)
}

// An acknowledging client that stops reading is detached once the ring moves
// past the batch it is blocked on, as a plain subscriber is.
func TestEventAckDetachesClientThatStopsReading(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, func(c *BarkConfig) { c.EventBufferSize = 64 }, false)
	f.withoutResponseCompression()
	a := openAck(t, f, "stuck", 0)
	waitActive(t, f, 1)
	appendBlockingBatch(f)
	a.recv(t)
	for range 200 {
		f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	}
	waitActive(t, f, 0)
}

// Resetting a stream cannot reach a connection write held by an unread
// client. Block that write explicitly so lag and shutdown exercise transport
// closure without depending on socket buffers or compression throughput.
func TestEventSubscribeReleasesStalledConnection(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		release func(*testing.T, *eventFixture)
	}{
		{name: "lagged", release: func(_ *testing.T, f *eventFixture) {
			for range 200 {
				f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
			}
		}},
		{name: "shutdown", release: func(t *testing.T, f *eventFixture) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, f.srv.Config.Shutdown(ctx))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			accepted := make(chan *blockedWriteConn, 1)
			f := newEventFixtureOn(
				t,
				func(c *BarkConfig) { c.EventBufferSize = 64 },
				false,
				func(l net.Listener) net.Listener {
					return &blockingListener{Listener: l, accepted: accepted}
				},
			)
			f.srv.Config.RegisterOnShutdown(f.hub.close)
			stream := openSubscribe(t, f, eventtype.PeerChurn)
			f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
			stream.wait(t)
			recvEvent(t, func() (*eventv1alpha1.Event, error) {
				if !stream.Receive() {
					return nil, stream.Err()
				}
				return stream.Msg().GetEvent(), nil
			})
			conn := testutil.RequireReceive(t, accepted, 5*time.Second,
				"the subscription connection was not accepted")
			t.Cleanup(func() { _ = conn.Close() })
			// Complete one response before blocking the data write, so the
			// gate cannot catch TLS negotiation or HTTP/2 setup frames.
			conn.block.Store(true)
			blob := make([]byte, 64<<10)
			_, err := cryptorand.Read(blob)
			require.NoError(t, err)
			f.hub.append(&eventv1alpha1.Event{
				EventType: eventtype.PeerChurn,
				TypedData: &anypb.Any{TypeUrl: "type.test/blob", Value: blob},
			})
			testutil.RequireReceive(t, conn.blocked, 5*time.Second,
				"the subscription did not enter the blocked connection write")
			tc.release(t, f)
			testutil.RequireReceive(t, conn.closed, 5*time.Second,
				"the stalled transport was not closed")
			waitActive(t, f, 0)
		})
	}
}

// A batch that begin rejects is never sent, so it must not stay marked in
// flight: the watcher would otherwise end the stream, or close a healthy
// connection, for a send that does not exist.
func TestEventSendGuardBeginClearsRejectedBatch(t *testing.T) {
	t.Parallel()

	errLagged := errors.New("lagged")
	for _, tc := range []struct {
		name   string
		reject func(*eventHub)
		want   func(*testing.T, error)
	}{
		{
			name: "lagged",
			reject: func(h *eventHub) {
				for range 200 {
					h.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
				}
			},
			want: func(t *testing.T, err error) {
				require.ErrorIs(t, err, errLagged)
			},
		},
		{
			name:   "closing",
			reject: func(h *eventHub) { h.close() },
			want: func(t *testing.T, err error) {
				require.Equal(t, connect.CodeUnavailable, connect.CodeOf(err))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			f := newEventFixture(
				t,
				func(c *BarkConfig) { c.EventBufferSize = 64 },
				false,
			)
			g := f.hub.guardSends(t.Context())
			defer g.stop()
			tc.reject(f.hub)
			tc.want(t, g.begin(0, func() error { return errLagged }))
			g.mu.Lock()
			defer g.mu.Unlock()
			require.Zero(t, g.sending)
		})
	}
}

type blockingListener struct {
	net.Listener
	accepted chan *blockedWriteConn
}

func (l *blockingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	tc := &blockedWriteConn{
		Conn: c, blocked: make(chan struct{}), closed: make(chan struct{}),
	}
	select {
	case l.accepted <- tc:
	default:
	}
	return tc, nil
}

// blockedWriteConn models a connection write held by an unread client. Once
// armed, a data write larger than HTTP/2's 4 KiB output buffer stays blocked
// until the transport closes. Small frames can be buffered after Send returns;
// blocking those would not establish an in-flight Send for the guard to end.
type blockedWriteConn struct {
	net.Conn
	block     atomic.Bool
	blocked   chan struct{}
	closed    chan struct{}
	blockOnce sync.Once
	closeOnce sync.Once
}

func (c *blockedWriteConn) Write(p []byte) (int, error) {
	if c.block.Load() && len(p) > 4<<10 {
		c.blockOnce.Do(func() { close(c.blocked) })
		<-c.closed
		return 0, net.ErrClosed
	}
	return c.Conn.Write(p)
}

func (c *blockedWriteConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(func() { close(c.closed) })
	return err
}

// appendBlockingBatch fills a 64-slot ring under one lock, so the handler reads
// it as a single batch. The small first event reaches the client promptly and
// proves that batch is in flight. A client that stops there cannot take the
// remaining 63 MiB, so Send blocks before the handler can return to its lag
// check.
func appendBlockingBatch(f *eventFixture) {
	// The fixture's client must decline compression for the batch to be
	// sent as it is, which is what lets it fill the flow-control window.
	blob := make([]byte, 1<<20)
	_, _ = cryptorand.Read(blob)
	payload := &anypb.Any{TypeUrl: "type.test/blob", Value: blob}
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	f.hub.appendLocked(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	for range 63 {
		f.hub.appendLocked(&eventv1alpha1.Event{
			EventType: eventtype.PeerChurn,
			TypedData: payload,
		})
	}
}

type ackSession struct {
	stream *connect.BidiStreamForClient[
		eventv1alpha1.SubscribeWithAckRequest,
		eventv1alpha1.SubscribeWithAckResponse,
	]
	cancel context.CancelFunc
}

func openAck(
	t *testing.T,
	f *eventFixture,
	id string,
	lastAcked uint64,
) *ackSession {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream := f.client.SubscribeWithAck(ctx)
	require.NoError(t, stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId:      id,
				LastAckedSequence: lastAcked,
			},
		},
	}))
	return &ackSession{stream: stream, cancel: cancel}
}

func (a *ackSession) recv(t *testing.T) *eventv1alpha1.Event {
	t.Helper()
	return recvEvent(t, func() (*eventv1alpha1.Event, error) {
		msg, err := a.stream.Receive()
		if err != nil {
			return nil, err
		}
		return msg.GetEvent(), nil
	})
}

func (a *ackSession) ack(t *testing.T, seq uint64) {
	t.Helper()
	require.NoError(t, a.stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Ack{
			Ack: &eventv1alpha1.SubscribeWithAckAck{Sequence: seq},
		},
	}))
}

func waitActive(t *testing.T, f *eventFixture, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		f.hub.mu.Lock()
		defer f.hub.mu.Unlock()
		return f.hub.active == n
	}, eventTestWait, 5*time.Millisecond)
}

func eventPosition(h *eventHub) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.last
}

// The acknowledged position survives a dropped stream: reconnecting with it
// yields exactly the events that were not acknowledged, none lost.
func TestEventAckResumesAfterDisconnect(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	first := openAck(t, f, "sub-1", 0)
	waitActive(t, f, 1)

	for _, a := range []string{"a:1", "b:1", "c:1"} {
		f.publishChurn(a)
	}
	var seqs []uint64
	for range 3 {
		seqs = append(seqs, first.recv(t).GetSequence())
	}
	first.ack(t, seqs[1])
	require.NoError(t, first.stream.CloseRequest())
	waitActive(t, f, 0)

	f.publishChurn("d:1")
	f.publishChurn("e:1")

	second := openAck(t, f, "sub-1", seqs[1])
	var got []string
	for range 3 {
		var d eventv1alpha1.PeerChurnEventData
		require.NoError(t, second.recv(t).GetTypedData().UnmarshalTo(&d))
		got = append(got, d.GetAddress())
	}
	require.Equal(t, []string{"c:1", "d:1", "e:1"}, got)
}

func TestEventAckResumesFromOldestEventAfterServerRestart(t *testing.T) {
	old := newEventFixture(t, nil, false)
	old.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	old.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})

	current := newEventFixture(t, nil, false)
	for _, address := range []string{"a:1", "b:1", "c:1"} {
		current.publishChurn(address)
	}
	require.Eventually(t, func() bool {
		return eventPosition(current.hub) == 3
	}, eventTestWait, 5*time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream := current.client.SubscribeWithAck(ctx)
	require.NoError(t, stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId:      "restarted",
				LastAckedRunId:    old.hub.idPrefix,
				LastAckedSequence: eventPosition(old.hub),
				AcceptReady:       true,
			},
		},
	}))

	resp, err := stream.Receive()
	require.NoError(t, err)
	require.Equal(t, current.hub.idPrefix, resp.GetReady().GetRunId())
	require.Zero(t, resp.GetReady().GetResumeFromSequence())
	var got []uint64
	for range 3 {
		resp, err = stream.Receive()
		require.NoError(t, err)
		require.Equal(t, current.hub.idPrefix, resp.GetEvent().GetRunId())
		got = append(got, resp.GetEvent().GetSequence())
	}
	require.Equal(t, []uint64{1, 2, 3}, got)
}

func TestEventAckKeepsInitialPositionAcrossReconnect(t *testing.T) {
	f := newEventFixture(t, nil, false)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	first := f.client.SubscribeWithAck(ctx)
	require.NoError(t, first.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId: "initial",
				AcceptReady:  true,
			},
		},
	}))
	resp, err := first.Receive()
	require.NoError(t, err)
	ready := resp.GetReady()
	require.Equal(t, f.hub.idPrefix, ready.GetRunId())
	require.Zero(t, ready.GetResumeFromSequence())
	require.NoError(t, first.CloseRequest())
	waitActive(t, f, 0)

	f.publishChurn("a:1")
	f.publishChurn("b:1")
	require.Eventually(t, func() bool {
		return eventPosition(f.hub) == 2
	}, eventTestWait, 5*time.Millisecond)

	second := f.client.SubscribeWithAck(ctx)
	require.NoError(t, second.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId:      "initial",
				LastAckedRunId:    ready.GetRunId(),
				LastAckedSequence: ready.GetResumeFromSequence(),
				AcceptReady:       true,
			},
		},
	}))
	resp, err = second.Receive()
	require.NoError(t, err)
	require.Equal(t, ready.GetRunId(), resp.GetReady().GetRunId())
	require.Zero(t, resp.GetReady().GetResumeFromSequence())
	var got []uint64
	for range 2 {
		resp, err = second.Receive()
		require.NoError(t, err)
		got = append(got, resp.GetEvent().GetSequence())
	}
	require.Equal(t, []uint64{1, 2}, got)
}

// A client whose stream drops before it reads the ready response still has no
// run and no sequence, so its reconnect looks like a new subscriber. It must
// resume from the position the server handed out, not the current head.
func TestEventAckKeepsInitialPositionWhenReadyIsLost(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, nil, false)
	ctx, cancel := context.WithTimeout(context.Background(), eventTestWait)
	t.Cleanup(cancel)
	start := &eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId: "lost-ready",
				AcceptReady:  true,
			},
		},
	}
	first := f.client.SubscribeWithAck(ctx)
	require.NoError(t, first.Send(start))
	resp, err := first.Receive()
	require.NoError(t, err)
	require.Zero(t, resp.GetReady().GetResumeFromSequence())
	require.NoError(t, first.CloseRequest())
	waitActive(t, f, 0)

	f.publishChurn("a:1")
	f.publishChurn("b:1")
	require.Eventually(t, func() bool {
		return eventPosition(f.hub) == 2
	}, eventTestWait, 5*time.Millisecond)

	secondCtx, secondCancel := context.WithTimeout(
		context.Background(),
		eventTestWait,
	)
	t.Cleanup(secondCancel)
	second := f.client.SubscribeWithAck(secondCtx)
	require.NoError(t, second.Send(start))
	resp, err = second.Receive()
	require.NoError(t, err)
	require.Zero(t, resp.GetReady().GetResumeFromSequence())
	var got []uint64
	for range 2 {
		resp, err = second.Receive()
		require.NoError(t, err)
		got = append(got, resp.GetEvent().GetSequence())
	}
	require.Equal(t, []uint64{1, 2}, got)
}

// A filtered ack stream must not count events the filter rejected toward
// its send window: the client has nothing to acknowledge for them.
func TestEventAckFilteredStreamIgnoresRejectedEvents(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, func(c *BarkConfig) {
		c.EventBufferSize = 4
	}, false)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream := f.client.SubscribeWithAck(ctx)
	require.NoError(t, stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId: "filtered",
				Filter: &eventv1alpha1.EventFilter{
					EventTypes: []string{eventtype.EpochTransition},
				},
			},
		},
	}))
	waitActive(t, f, 1)

	// One at a time, so the stream scans each rejected event on its own
	// instead of reading them all in one batch.
	for i := range 3 {
		f.publishChurn(fmt.Sprintf("r:%d", i))
		require.Eventually(t, func() bool {
			return eventPosition(f.hub) == uint64(i+1)
		}, eventTestWait, 5*time.Millisecond)
	}
	f.bus.Publish(
		event.EpochTransitionEventType,
		event.NewEvent(
			event.EpochTransitionEventType,
			event.EpochTransitionEvent{
				PreviousEpoch: 1, NewEpoch: 2,
			},
		),
	)
	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		resp, err := stream.Receive()
		if err != nil {
			return nil, err
		}
		return resp.GetEvent(), nil
	})
	require.Equal(t, eventtype.EpochTransition, ev.GetEventType())
}

// The send window counts delivered events that await an acknowledgement. A
// client that batches acknowledgements must still receive up to a full
// window of matching events, however many rejected events lie between them.
func TestEventAckWindowCountsDeliveriesNotSequenceGap(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, func(c *BarkConfig) {
		c.EventBufferSize = 8
	}, false)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream := f.client.SubscribeWithAck(ctx)
	require.NoError(t, stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Start{
			Start: &eventv1alpha1.SubscribeWithAckStart{
				SubscriberId: "batching",
				Filter: &eventv1alpha1.EventFilter{
					EventTypes: []string{eventtype.EpochTransition},
				},
			},
		},
	}))
	waitActive(t, f, 1)
	recv := func() *eventv1alpha1.Event {
		return recvEvent(t, func() (*eventv1alpha1.Event, error) {
			resp, err := stream.Receive()
			if err != nil {
				return nil, err
			}
			return resp.GetEvent(), nil
		})
	}
	publishEpoch := func(n uint64) {
		f.bus.Publish(
			event.EpochTransitionEventType,
			event.NewEvent(event.EpochTransitionEventType,
				event.EpochTransitionEvent{PreviousEpoch: n - 1, NewEpoch: n}),
		)
	}

	for i := range 5 {
		f.publishChurn(fmt.Sprintf("r:%d", i))
		require.Eventually(t, func() bool {
			return eventPosition(f.hub) == uint64(i+1)
		}, eventTestWait, 5*time.Millisecond)
	}
	publishEpoch(1)
	recv()
	// The first event is still unacknowledged; a second must arrive anyway.
	publishEpoch(2)
	recv()
}

// A one-event buffer still delivers to an ack subscriber: the send window is
// never zero.
func TestEventAckDeliversWithSingleEventBuffer(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, func(c *BarkConfig) {
		c.EventBufferSize = 1
	}, false)
	sess := openAck(t, f, "tiny", 0)
	waitActive(t, f, 1)
	f.publishChurn("r:1")
	require.NotNil(t, sess.recv(t))
}

func TestEventAckOutOfRangeWhenNotBuffered(t *testing.T) {
	t.Parallel()

	f := newEventFixture(
		t,
		func(c *BarkConfig) { c.EventBufferSize = 4 },
		false,
	)
	for range 10 {
		f.hub.append(&eventv1alpha1.Event{EventType: eventtype.PeerChurn})
	}
	s := openAck(t, f, "sub-old", 2)
	_, err := s.stream.Receive()
	require.Equal(t, connect.CodeOutOfRange, connect.CodeOf(err))

	future := openAck(t, f, "sub-future", 999)
	_, err = future.stream.Receive()
	require.Equal(t, connect.CodeOutOfRange, connect.CodeOf(err))
}

func TestEventAckRejectsDuplicateSubscriberID(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	_ = openAck(t, f, "dup", 0)
	waitActive(t, f, 1)
	second := openAck(t, f, "dup", 0)
	_, err := second.stream.Receive()
	require.Equal(t, connect.CodeAlreadyExists, connect.CodeOf(err))
}

func TestEventAckRequiresStartFirst(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := f.client.SubscribeWithAck(context.Background())
	require.NoError(t, stream.Send(&eventv1alpha1.SubscribeWithAckRequest{
		Message: &eventv1alpha1.SubscribeWithAckRequest_Ack{
			Ack: &eventv1alpha1.SubscribeWithAckAck{Sequence: 1},
		},
	}))
	_, err := stream.Receive()
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestEventSubscriberLimits(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, func(c *BarkConfig) {
		c.EventMaxSubscribers = 1
	}, false)
	_ = openSubscribe(t, f)
	second := startSubscribe(t, f)
	require.False(t, second.Receive())
	require.Equal(
		t,
		connect.CodeResourceExhausted,
		connect.CodeOf(second.Err()),
	)

	g := newEventFixture(t, func(c *BarkConfig) {
		c.EventMaxSubscribersPerClient = 1
	}, false)
	_ = openSubscribe(t, g)
	third := startSubscribe(t, g)
	require.False(t, third.Receive())
	require.Equal(t, connect.CodeResourceExhausted, connect.CodeOf(third.Err()))
}

func TestEventSubscriberLimitsUnlimitedByDefault(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t, nil, false)
	const streams = 80
	for range streams {
		_ = startSubscribe(t, f)
	}
	require.Eventually(t, func() bool {
		f.hub.mu.Lock()
		defer f.hub.mu.Unlock()
		return f.hub.active == streams
	}, eventTestWait, 5*time.Millisecond)
}

func TestEventPublishDisabledByDefault(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	_, err := f.client.Publish(context.Background(), connect.NewRequest(
		&eventv1alpha1.PublishRequest{Event: &eventv1alpha1.Event{
			Id: "x", EventType: eventtype.PeerChurn,
		}},
	))
	require.Equal(t, connect.CodePermissionDenied, connect.CodeOf(err))
	_, err = f.client.PublishBatch(context.Background(), connect.NewRequest(
		&eventv1alpha1.PublishBatchRequest{},
	))
	require.Equal(t, connect.CodePermissionDenied, connect.CodeOf(err))
}

func TestEventPublishAndBatch(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, true)
	stream := openSubscribe(t, f)

	payload, err := anypb.New(&eventv1alpha1.PeerChurnEventData{Address: "r:1"})
	require.NoError(t, err)
	resp, err := f.client.PublishBatch(context.Background(), connect.NewRequest(
		&eventv1alpha1.PublishBatchRequest{Events: []*eventv1alpha1.Event{
			{
				Id:           "ok",
				EventType:    eventtype.PeerChurn,
				OriginNodeId: "node-b",
				TypedData:    payload,
			},
			{Id: "bad", EventType: "nope.x"},
			{
				Id:           "self",
				EventType:    eventtype.PeerChurn,
				OriginNodeId: "node-a",
			},
			{
				Id:        "wrongpayload",
				EventType: eventtype.MempoolAddTx,
				TypedData: payload,
			},
			{EventType: eventtype.PeerChurn},
			{Id: "noorigin", EventType: eventtype.PeerChurn},
		}},
	))
	require.NoError(t, err)
	res := resp.Msg.GetResults()
	require.Len(t, res, 6)
	require.Nil(t, res[0].GetFailure())
	require.Equal(
		t,
		eventv1alpha1.PublishFailureCode_PUBLISH_FAILURE_CODE_UNKNOWN_EVENT_TYPE,
		res[1].GetFailure().GetCode(),
	)
	for _, i := range []int{2, 3, 4, 5} {
		require.Equal(t,
			eventv1alpha1.PublishFailureCode_PUBLISH_FAILURE_CODE_INVALID_EVENT,
			res[i].GetFailure().GetCode(), "result %d", i)
	}

	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		if !stream.Receive() {
			return nil, stream.Err()
		}
		return stream.Msg().GetEvent(), nil
	})
	require.Equal(t, "ok", ev.GetId())
	require.Equal(t, "node-b", ev.GetOriginNodeId())
	require.NotZero(t, ev.GetSequence())

	_, err = f.client.Publish(context.Background(), connect.NewRequest(
		&eventv1alpha1.PublishRequest{Event: &eventv1alpha1.Event{
			Id: "p", EventType: "nope.x",
		}},
	))
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(err))
}

func TestEventListAndSchema(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	list, err := f.client.ListEventTypes(context.Background(),
		connect.NewRequest(&eventv1alpha1.ListEventTypesRequest{}))
	require.NoError(t, err)
	require.Len(t, list.Msg.GetEventTypes(), len(eventtype.Infos()))

	schema, err := f.client.GetEventSchema(context.Background(),
		connect.NewRequest(&eventv1alpha1.GetEventSchemaRequest{
			EventType: eventtype.PeerChurn,
		}))
	require.NoError(t, err)
	require.Equal(t,
		"bark.v1alpha1.event.PeerChurnEventData",
		schema.Msg.GetPayloadMessage())
	require.NotEmpty(t, schema.Msg.GetPayloadDescriptors().GetFile())

	_, err = f.client.GetEventSchema(
		context.Background(),
		connect.NewRequest(
			&eventv1alpha1.GetEventSchemaRequest{EventType: "nope.x"},
		),
	)
	require.Equal(t, connect.CodeNotFound, connect.CodeOf(err))
}

func TestEventAdapterConvertsRollbackAndEpoch(t *testing.T) {
	t.Parallel()

	a := &eventAdapter{
		eraNameForEpoch: func(uint64) (string, error) { return "conway", nil },
	}
	out := a.convert(
		event.NewEvent("ledger.epoch_transition", event.EpochTransitionEvent{
			PreviousEpoch: 4, NewEpoch: 5, BoundarySlot: 500,
		}),
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
	)
	require.Len(t, out, 1)
	require.Equal(t, eventtype.EpochTransition, out[0].GetEventType())
	var d eventv1alpha1.EpochTransitionEventData
	require.NoError(t, out[0].GetTypedData().UnmarshalTo(&d))
	require.Equal(t, uint64(5), d.GetNewEpoch())
	require.Equal(t, "conway", d.GetEra())
}

func TestEventAdapterConvertsRollback(t *testing.T) {
	t.Parallel()

	a := &eventAdapter{}
	out := a.convert(
		event.NewEvent("chain.update", chain.ChainRollbackEvent{
			Point: ocommon.Point{Slot: 90, Hash: []byte{9}},
			RolledBackBlocks: []models.Block{
				{Slot: 100}, {Slot: 95},
			},
		}),
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
	)
	require.Len(t, out, 1)
	require.Equal(t, eventtype.ChainUpdate, out[0].GetEventType())
	var payload eventv1alpha1.ChainUpdateEventData
	require.NoError(t, out[0].GetTypedData().UnmarshalTo(&payload))
	d := payload.GetRollback()
	require.NotNil(t, d)
	require.Equal(t, uint64(100), d.GetFromSlot())
	require.Equal(t, uint64(90), d.GetToSlot())
	require.Equal(t, uint32(2), d.GetBlocksRolledBack())
	require.Equal(t, []byte{9}, d.GetNewTipHash())
}

func TestEventSubscribeCategoryPattern(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := openSubscribe(t, f, "peergov.*")

	f.bus.Publish(
		mempool.AddTransactionEventType,
		event.NewEvent(
			mempool.AddTransactionEventType,
			mempool.AddTransactionEvent{Hash: "abcd"},
		),
	)
	f.publishChurn("a:1")
	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		if !stream.Receive() {
			return nil, stream.Err()
		}
		return stream.Msg().GetEvent(), nil
	})
	require.Equal(t, eventtype.PeerChurn, ev.GetEventType())
}

func TestEventSubscribeRejectsUnknownPattern(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	stream := startSubscribe(t, f, "nope.*")
	require.False(t, stream.Receive())
	require.Equal(t, connect.CodeInvalidArgument, connect.CodeOf(stream.Err()))
}

func TestEventSubscribeOriginFilter(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	got := make(chan *eventv1alpha1.Event, 1)
	// Connect holds the response headers until the first event, so the
	// call cannot be made inline.
	go func() {
		stream, err := f.client.Subscribe(ctx, connect.NewRequest(
			&eventv1alpha1.SubscribeRequest{
				Filter: &eventv1alpha1.EventFilter{
					OriginNodeIds: []string{"node-a"},
				},
			},
		))
		if err == nil && stream.Receive() {
			got <- stream.Msg().GetEvent()
		}
	}()
	waitActive(t, f, 1)

	f.publishChurn("local:1")
	ev := recvEvent(t, func() (*eventv1alpha1.Event, error) {
		return <-got, nil
	})
	require.Equal(t, "node-a", ev.GetOriginNodeId())
}

func TestEventSubscribeOriginFilterExcludesOtherNodes(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	got := make(chan *eventv1alpha1.Event, 1)
	go func() {
		stream, err := f.client.Subscribe(ctx, connect.NewRequest(
			&eventv1alpha1.SubscribeRequest{
				Filter: &eventv1alpha1.EventFilter{
					OriginNodeIds: []string{"node-other"},
				},
			},
		))
		if err == nil && stream.Receive() {
			got <- stream.Msg().GetEvent()
		}
	}()
	waitActive(t, f, 1)

	f.publishChurn("local:1")
	select {
	case ev := <-got:
		t.Fatalf("received an event from %q, want none", ev.GetOriginNodeId())
	case <-time.After(300 * time.Millisecond):
	}
}

// An ack subscriber using the shipped client keeps every event, in order,
// across a dropped connection.
func TestEventClientAckRecoversFromDroppedConnection(t *testing.T) {
	t.Parallel()

	f := newEventFixture(t, nil, false)
	client := eventclient.New(f.srv.Client(), f.srv.URL)

	var mu sync.Mutex
	var got []string
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- client.SubscribeWithAck(ctx, eventclient.AckConfig{
			SubscriberID:   "e2e",
			EventTypes:     []string{"peergov.*"},
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     50 * time.Millisecond,
		}, func(_ context.Context, ev *eventv1alpha1.Event) error {
			var d eventv1alpha1.PeerChurnEventData
			if err := ev.GetTypedData().UnmarshalTo(&d); err != nil {
				return err
			}
			mu.Lock()
			got = append(got, d.GetAddress())
			mu.Unlock()
			return nil
		})
	}()
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(got)
	}
	waitActive(t, f, 1)
	f.publishChurn("a:1")
	f.publishChurn("b:1")
	require.Eventually(t, func() bool { return count() == 2 },
		eventTestWait, 5*time.Millisecond)

	f.srv.CloseClientConnections()
	f.publishChurn("c:1")
	f.publishChurn("d:1")

	require.Eventually(t, func() bool { return count() == 4 },
		eventTestWait, 5*time.Millisecond)
	mu.Lock()
	require.Equal(t, []string{"a:1", "b:1", "c:1", "d:1"}, got)
	mu.Unlock()
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(eventTestWait):
		t.Fatal(
			"SubscribeWithAck did not return after its context was canceled",
		)
	}
}

// An event appended while a subscriber counts as active must come after the
// subscriber's start position, or the subscriber never receives it.
func TestEventHubAdmitAckStartPrecedesEveryCountedEvent(t *testing.T) {
	t.Parallel()
	h := newEventHub(BarkConfig{
		Logger:      slog.New(slog.NewJSONHandler(io.Discard, nil)),
		EventNodeID: "node-a",
	})
	const host = "host"
	// firstCounted is guarded by h.mu: the first sequence appended since the
	// last reset while a subscriber was counted, or 0.
	var firstCounted uint64
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			h.mu.Lock()
			h.appendLocked(&eventv1alpha1.Event{})
			if h.active > 0 && firstCounted == 0 {
				firstCounted = h.last
			}
			h.mu.Unlock()
		}
	}()
	defer func() {
		close(stop)
		<-done
	}()

	for i := range 5000 {
		h.mu.Lock()
		firstCounted = 0
		h.mu.Unlock()
		adm, err := h.admitAck(host, fmt.Sprintf("sub-%d", i), 0, "")
		require.NoError(t, err)
		adm.release()
		adm.releaseID()
		h.mu.Lock()
		counted := firstCounted
		h.mu.Unlock()
		if counted != 0 && counted <= adm.cursor {
			require.FailNowf(t, "event skipped",
				"iteration %d: event %d appended while counted, start %d",
				i, counted, adm.cursor)
		}
	}
}
