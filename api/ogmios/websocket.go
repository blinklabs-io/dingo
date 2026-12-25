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

package ogmios

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// defaultHeartbeat is the ping interval. A peer that sends no frame between
// missedHeartbeats consecutive pings is treated as disconnected.
const (
	defaultHeartbeat = 30 * time.Second
	missedHeartbeats = 3
)

func (t *transport) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	if !t.admit() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer t.release()

	upgrader := websocket.Upgrader{HandshakeTimeout: 60 * time.Second}
	// Preserve the shared browser origin policy. For any origin not
	// explicitly allowed by the middleware, Gorilla applies its same-host
	// check and still accepts clients without an Origin header.
	if w.Header().Get("Access-Control-Allow-Origin") != "" {
		upgrader.CheckOrigin = func(*http.Request) bool { return true }
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	t.runWebSocket(r.Context(), conn)
}

func (t *transport) runWebSocket(
	ctx context.Context,
	conn *websocket.Conn,
) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer t.health.sessionStarted()()
	s := t.newSession()
	s.unrouted = t.health.messageUnrouted
	if s.release != nil {
		defer s.release()
	}
	if t.maxRequestBytes > 0 {
		conn.SetReadLimit(t.maxRequestBytes)
	}
	// Any frame from the peer, including a pong, clears the count of pings
	// sent since the peer last spoke, so a silently dead connection is
	// dropped once missedHeartbeats pings have gone unanswered and its
	// session is released.
	var unanswered atomic.Int32
	conn.SetPongHandler(func(string) error {
		unanswered.Store(0)
		return nil
	})

	// Each protocol answers its requests in arrival order on its own worker,
	// as Ogmios runs one client per mini-protocol: a request that waits, such
	// as acquireMempool waiting for the mempool to change, must not hold up
	// another protocol's requests on the same connection, which may be the
	// very submission it waits for. The reader keeps running meanwhile, so it
	// still observes disconnects and cancels in-flight requests.
	var (
		writeMu sync.Mutex
		workers sync.WaitGroup
		lanes   = make(map[string]*requestQueue)
	)
	serveLane := func(inbox *requestQueue) {
		for {
			body, ok := inbox.pop()
			if !ok || ctx.Err() != nil {
				return
			}
			response, _ := s.dispatch(ctx, body)
			if ctx.Err() != nil {
				return
			}
			// The request stays unanswered until its reply is written, and
			// admission runs under the same lock, so a request that arrives
			// once the reply is out sees it answered. Only requests the reader
			// admitted are finished, and wellFormed is the reader's test.
			writeMu.Lock()
			err := conn.WriteMessage(websocket.TextMessage, response)
			if s.finished != nil && s.wellFormed(body) {
				s.finished(requestMethod(body))
			}
			writeMu.Unlock()
			if err != nil {
				cancel()
				return
			}
		}
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer func() {
			for _, inbox := range lanes {
				inbox.close()
			}
		}()
		defer cancel()
		for {
			_, body, err := conn.ReadMessage()
			if err != nil {
				return
			}
			unanswered.Store(0)
			t.health.messageReceived()
			method := requestMethod(body)
			routed := s.wellFormed(body)
			if !routed {
				// A request that names no method this session serves runs
				// nothing, so it is answered here, in read order. Queued on a
				// lane of its own it could be answered after a later request,
				// which Ogmios never does.
				response, _ := s.dispatch(ctx, body)
				writeMu.Lock()
				err := conn.WriteMessage(websocket.TextMessage, response)
				writeMu.Unlock()
				if err != nil {
					return
				}
				continue
			}
			if s.admit != nil {
				writeMu.Lock()
				fault := s.admit(method)
				var err error
				if fault != nil {
					err = conn.WriteMessage(
						websocket.TextMessage, refuse(body, method, fault),
					)
				}
				writeMu.Unlock()
				if err != nil {
					return
				}
				if fault != nil {
					continue
				}
			}
			protocol := s.protocols[method]
			inbox := lanes[protocol]
			if inbox == nil {
				inbox = &requestQueue{
					ready:       sync.NewCond(&sync.Mutex{}),
					maxRequests: t.maxQueuedRequests,
					maxBytes:    t.maxQueuedBytes,
				}
				lanes[protocol] = inbox
				workers.Go(func() { serveLane(inbox) })
			}
			if !inbox.push(body) {
				// Shed the peer rather than stall the reader: a blocked
				// reader stops observing disconnects and pongs, and cannot
				// read the other protocol's request a waiting one needs.
				_ = conn.WriteControl(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(
						websocket.ClosePolicyViolation, "request queue full",
					),
					time.Now().Add(time.Second),
				)
				return
			}
		}
	}()
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		beats := t.heartbeat
		if beats == nil {
			ticker := time.NewTicker(defaultHeartbeat)
			defer ticker.Stop()
			beats = ticker.C
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-beats:
				if unanswered.Add(1) > missedHeartbeats {
					cancel()
					return
				}
				err := conn.WriteControl(
					websocket.PingMessage, nil, time.Now().Add(time.Second),
				)
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	<-ctx.Done()
	_ = conn.Close()
	stopClose()
	<-readDone
	workers.Wait()
	<-pingDone
}

// requestQueue holds one protocol's requests for its worker, which takes
// them in arrival order. It holds at most maxRequests requests and maxBytes
// bytes of them, except that an empty queue always takes a request, so one
// request larger than maxBytes is bounded only by the read limit. A bound of
// zero is unlimited.
type requestQueue struct {
	ready       *sync.Cond
	fifo        [][]byte
	queuedBytes int64
	maxRequests int
	maxBytes    int64
	closed      bool
}

// push queues body and reports whether it fit within the bounds. A refused
// body is not queued.
func (q *requestQueue) push(body []byte) bool {
	q.ready.L.Lock()
	defer q.ready.L.Unlock()
	if (q.maxRequests > 0 && len(q.fifo) >= q.maxRequests) ||
		(q.maxBytes > 0 && len(q.fifo) > 0 &&
			q.queuedBytes+int64(len(body)) > q.maxBytes) {
		return false
	}
	q.fifo = append(q.fifo, body)
	q.queuedBytes += int64(len(body))
	q.ready.Signal()
	return true
}

func (q *requestQueue) pop() ([]byte, bool) {
	q.ready.L.Lock()
	defer q.ready.L.Unlock()
	for len(q.fifo) == 0 && !q.closed {
		q.ready.Wait()
	}
	if q.closed {
		return nil, false
	}
	body := q.fifo[0]
	q.queuedBytes -= int64(len(body))
	q.fifo[0] = nil
	q.fifo = q.fifo[1:]
	if len(q.fifo) == 0 {
		q.fifo = nil
	}
	return body, true
}

func (q *requestQueue) close() {
	q.ready.L.Lock()
	defer q.ready.L.Unlock()
	q.closed = true
	q.fifo = nil
	q.queuedBytes = 0
	q.ready.Signal()
}
