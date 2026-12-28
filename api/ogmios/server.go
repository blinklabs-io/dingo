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
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/apitracing"
	"github.com/blinklabs-io/dingo/internal/httpcors"
)

// Server serves the Ogmios JSON-RPC transport over HTTP and WebSocket.
type Server struct {
	listener   *apilistener.Listener
	address    string
	tls        apiconfig.EffectiveTLS
	origins    []string
	newSession func() session
	// health answers GET /health and counts the sessions it reports. Nil
	// answers 404.
	health *health
	// heartbeat delivers the WebSocket ping ticks; nil selects a ticker at
	// the default interval.
	heartbeat <-chan time.Time
	// maxRequestBytes bounds one JSON-RPC request, an HTTP body or a
	// WebSocket message. Zero or less is unlimited; the provider default is
	// DefaultMaxRequestBytes.
	maxRequestBytes int64
	// maxQueuedRequests and maxQueuedBytes bound the requests a WebSocket
	// connection queues for one protocol worker. Zero is unlimited.
	maxQueuedRequests int
	maxQueuedBytes    int64
}

// Start binds the API socket and starts serving on the listener.
func (s *Server) Start(ctx context.Context) error {
	startDone, err := s.listener.BeginStart()
	if err != nil {
		return err
	}
	defer s.listener.EndStart(startDone)

	runCtx, cancel := context.WithCancel(ctx)
	transport := &transport{
		cancel:          cancel,
		drained:         make(chan struct{}),
		newSession:      s.newSession,
		health:          s.health,
		heartbeat:       s.heartbeat,
		maxRequestBytes: s.maxRequestBytes,

		maxQueuedRequests: s.maxQueuedRequests,
		maxQueuedBytes:    s.maxQueuedBytes,
	}
	// The watcher starts only once this server is bound: a Start that loses
	// to a running server must not touch the health state that server
	// reports.
	var watched chan struct{}
	if s.health != nil && s.health.chain != nil {
		watched = make(chan struct{})
		transport.healthWatched = watched
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", transport.serve)
	transport.handler = apitracing.Handler(mux, httpcors.Handler(
		http.HandlerFunc(transport.serve),
		httpcors.Config{AllowedOrigins: s.origins},
	), "ogmios")
	server, bindDone, err := s.listener.Publish(func() *http.Server {
		return &http.Server{
			Addr:              s.address,
			Handler:           transport,
			BaseContext:       func(net.Listener) context.Context { return runCtx },
			ReadHeaderTimeout: 60 * time.Second,
			ReadTimeout:       60 * time.Second,
			IdleTimeout:       120 * time.Second,
		}
	})
	if err != nil {
		cancel()
		return err
	}
	s.listener.Watch(ctx, server, shutdown)
	_, err = s.listener.Bind(server, bindDone, s.tls)
	if err != nil {
		s.listener.Unpublish(server)
		cancel()
		if watched != nil {
			close(watched)
		}
		return err
	}
	if watched != nil {
		go func() {
			defer close(watched)
			s.health.watch(runCtx)
		}()
	}
	return nil
}

// Stop cancels active sessions and waits for them to release their state.
func (s *Server) Stop(ctx context.Context) error {
	return s.listener.Stop(ctx, shutdown)
}

type transport struct {
	handler    http.Handler
	cancel     context.CancelFunc
	newSession func() session
	health     *health
	// healthWatched closes when the health tip watcher has stopped.
	healthWatched <-chan struct{}
	heartbeat     <-chan time.Time
	// maxRequestBytes is Server.maxRequestBytes.
	maxRequestBytes int64
	// maxQueuedRequests and maxQueuedBytes are the Server fields.
	maxQueuedRequests int
	maxQueuedBytes    int64

	mu      sync.Mutex
	active  int
	closing bool
	drained chan struct{}
}

func (t *transport) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	t.handler.ServeHTTP(w, r)
}

// serve routes a request as official Ogmios does: an HTTP method a path does
// not serve gets 406 rather than 405, and an unknown path gets 404, both with
// an empty body and no Allow header.
func (t *transport) serve(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" && t.health != nil {
		switch r.Method {
		case http.MethodGet:
			t.health.serve(w, r)
		case http.MethodOptions:
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotAcceptable)
		}
		return
	}
	if r.URL.Path != "/" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	switch r.Method {
	case http.MethodPost:
		t.serveHTTPRPC(w, r)
	case http.MethodGet:
		t.serveWebSocket(w, r)
	case http.MethodOptions:
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotAcceptable)
	}
}

func (t *transport) serveHTTPRPC(w http.ResponseWriter, r *http.Request) {
	reader := io.Reader(r.Body)
	if t.maxRequestBytes > 0 {
		reader = http.MaxBytesReader(w, r.Body, t.maxRequestBytes)
	}
	body, err := io.ReadAll(reader)
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.Context().Err() != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer t.health.sessionStarted()()
	t.health.messageReceived()
	s := t.newSession()
	s.unrouted = t.health.messageUnrouted
	if s.release != nil {
		defer s.release()
	}
	response, ok := s.dispatch(r.Context(), body)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	if !ok {
		w.WriteHeader(http.StatusBadRequest)
	}
	_, _ = w.Write(response)
}

func (t *transport) admit() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closing {
		return false
	}
	t.active++
	return true
}

func (t *transport) release() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active--
	if t.closing && t.active == 0 {
		close(t.drained)
	}
}

func shutdown(ctx context.Context, srv *http.Server) error {
	t := srv.Handler.(*transport) // Every Ogmios listener uses a transport.
	t.mu.Lock()
	t.closing = true
	if t.active == 0 {
		close(t.drained)
	}
	t.mu.Unlock()

	t.cancel()
	err := srv.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, srv.Close())
	}
	select {
	case <-t.drained:
	case <-ctx.Done():
		return errors.Join(err, ctx.Err())
	}
	if t.healthWatched != nil {
		select {
		case <-t.healthWatched:
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}
