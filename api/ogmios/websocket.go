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
	"time"

	"github.com/gorilla/websocket"
)

// defaultHeartbeat is the ping interval. A peer that answers nothing for
// missedHeartbeats intervals is treated as disconnected.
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
	stopClose := context.AfterFunc(ctx, func() { _ = conn.Close() })
	s := t.newSession()
	if s.release != nil {
		defer s.release()
	}
	heartbeat := t.heartbeat
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}
	// Any frame from the peer, including a pong, extends the deadline, so a
	// silently dead connection fails the read and releases the session.
	readWait := missedHeartbeats * heartbeat
	_ = conn.SetReadDeadline(time.Now().Add(readWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(readWait))
	})

	// Keep the socket reader running while a protocol request is waiting. The
	// reader can observe client disconnects and cancel the in-flight request.
	inbox := requestQueue{ready: sync.NewCond(&sync.Mutex{})}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		defer inbox.close()
		defer cancel()
		for {
			_, body, err := conn.ReadMessage()
			if err != nil {
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(readWait))
			inbox.push(body)
		}
	}()
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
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
	defer func() {
		cancel()
		_ = conn.Close()
		stopClose()
		<-readDone
		<-pingDone
	}()

	for {
		body, ok := inbox.pop()
		if !ok || ctx.Err() != nil {
			return
		}
		response, _ := s.dispatch(ctx, body)
		if ctx.Err() != nil ||
			conn.WriteMessage(websocket.TextMessage, response) != nil {
			return
		}
	}
}

// A single consumer dispatches messages in arrival order. The reader
// independently handles control frames and detects disconnects, even if
// earlier protocol requests are still pending.
type requestQueue struct {
	ready  *sync.Cond
	fifo   [][]byte
	closed bool
}

func (q *requestQueue) push(body []byte) {
	q.ready.L.Lock()
	defer q.ready.L.Unlock()
	q.fifo = append(q.fifo, body)
	q.ready.Signal()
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
	q.ready.Signal()
}
