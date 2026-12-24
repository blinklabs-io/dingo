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
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package mcp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"

	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/internal/apiconfig"
	"github.com/blinklabs-io/dingo/internal/apilistener"
	"github.com/blinklabs-io/dingo/internal/apiready"
	"github.com/blinklabs-io/dingo/internal/apitracing"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Server encapsulates the MCP HTTP and SSE transport server.
type Server struct {
	lifecycleMu   sync.Mutex
	stopped       bool
	cleanupOnce   sync.Once
	config        ProviderConfig
	resolvedTLS   apiconfig.EffectiveTLS
	logger        *slog.Logger
	listenAddress string
	mcpServer     *mcp.Server
	openedDB      *sql.DB
	listener      *apilistener.Listener
	allowedOrigin []string
	ready         apiready.Check
}

// NewServer creates a new MCP Server instance.
func NewServer(
	ctx context.Context,
	cfg ProviderConfig,
	deps ProviderDependencies,
	resolvedTLS apiconfig.EffectiveTLS,
	listenAddress string,
) (*Server, error) {
	return newServer(ctx, cfg, deps, resolvedTLS, listenAddress, nil)
}

// newServer is NewServer with the socket source made explicit: a non-nil
// listen acquires the listening socket in place of net.Listen, so a caller
// that already holds a bound socket can hand it over instead of releasing a
// port number and having the server bind it again.
func newServer(
	ctx context.Context,
	cfg ProviderConfig,
	deps ProviderDependencies,
	resolvedTLS apiconfig.EffectiveTLS,
	listenAddress string,
	listen func(string, string) (net.Listener, error),
) (*Server, error) {
	if _, _, err := net.SplitHostPort(listenAddress); err != nil {
		return nil, fmt.Errorf("MCP listen address: %w", err)
	}
	mcpServer, openedDB, err := NewMCPServer(ctx, cfg, deps)
	if err != nil {
		return nil, fmt.Errorf("create MCP server: %w", err)
	}

	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &Server{
		config:        cfg,
		resolvedTLS:   resolvedTLS,
		logger:        logger,
		listenAddress: listenAddress,
		mcpServer:     mcpServer,
		openedDB:      openedDB,
		listener:      apilistener.NewWithListenerFactory("MCP API", logger, listen),
		allowedOrigin: deps.CORSAllowedOrigins,
		ready:         deps.Ready,
	}, nil
}

// handler constructs the HTTP mux and middleware stack.
func (s *Server) handler() http.Handler {
	mux := http.NewServeMux()
	sessionAdmission := newSessionAdmission()

	// Streamable HTTP transport handler (used by modern MCP clients and inspector)
	streamableHandler := &admittedStreamableHandler{
		next: mcp.NewStreamableHTTPHandler(
			func(_ *http.Request) *mcp.Server {
				return s.mcpServer
			},
			&mcp.StreamableHTTPOptions{
				Logger: s.logger,
			},
		),
		admission: sessionAdmission,
	}

	// SSE transport handler (legacy and inspector fallback)
	sseHandler := &admittedSSEHandler{
		next: mcp.NewSSEHandler(func(_ *http.Request) *mcp.Server {
			return s.mcpServer
		}, nil),
		admission: sessionAdmission,
	}

	// Mount endpoints
	mux.Handle("/mcp", streamableHandler)
	mux.Handle("/mcp/", streamableHandler)
	mux.Handle("/sse", sseHandler)
	mux.Handle("/sse/", sseHandler)

	// Health endpoints
	healthHandler := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if err := json.NewEncoder(w).Encode(map[string]string{
			"status":  "ok",
			"service": "dingo-mcp",
		}); err != nil {
			s.logger.Warn("failed to encode health response", "err", err)
		}
	}
	mux.HandleFunc("/healthz", healthHandler)
	mux.HandleFunc("/health", healthHandler)

	// Default root handler routes to streamable HTTP for convenience
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "" {
			streamableHandler.ServeHTTP(w, r)
			return
		}
		http.NotFound(w, r)
	})

	// Every tool and resource can read current state, so all but the
	// health routes wait for the IndexerDB with an IndexerDB.
	gated := apiready.Middleware(
		s.ready,
		func(r *http.Request) (indexerdb.Kind, bool) {
			switch r.URL.Path {
			case "/healthz", "/health":
				return 0, false
			}
			return indexerdb.KindCurrent, true
		},
		func(w http.ResponseWriter, status int, message string) {
			http.Error(w, message, status)
		},
		mux,
	)

	// Wrap mux with middleware (rate limiting and CORS)
	handler := newSecurityMiddleware(
		s.config.RateLimit,
		s.config.Burst,
		s.allowedOrigin,
		gated,
	)
	handler.handler = apitracing.Handler(mux, handler.handler, "mcp")
	handler.onClose = sessionAdmission.Close
	return handler
}

// Start binds the socket and starts serving in a background goroutine.
func (s *Server) Start(ctx context.Context) error {
	s.lifecycleMu.Lock()
	if s.stopped {
		s.lifecycleMu.Unlock()
		return errors.New("MCP server stopped")
	}
	startDone, err := s.listener.BeginStart()
	s.lifecycleMu.Unlock()
	if err != nil {
		return err
	}
	defer s.listener.EndStart(startDone)

	server, bindDone, err := s.listener.Publish(func() *http.Server {
		return &http.Server{
			Addr:        s.listenAddress,
			Handler:     s.handler(),
			BaseContext: apitracing.BaseContext(ctx),
		}
	})
	if err != nil {
		return err
	}

	s.listener.Watch(ctx, server, stopHTTPServer)

	served, err := s.listener.Bind(server, bindDone, s.resolvedTLS)
	if err != nil {
		s.listener.Unpublish(server)
		return err
	}
	if !served {
		return nil
	}

	s.logger.Info("MCP API listener started on " + s.listenAddress)
	return nil
}

// Stop gracefully shuts down the server.
func (s *Server) Stop(ctx context.Context) error {
	s.lifecycleMu.Lock()
	s.stopped = true
	s.lifecycleMu.Unlock()
	err := s.listener.Stop(ctx, stopHTTPServer)
	if err != nil {
		s.cleanupOnce.Do(
			func() { //nolint:contextcheck // Deferred shutdown cleanup must outlive the caller's timed-out ctx.
				// A timed-out Start still owns publication; wait for it before closing
				// the database, and prevent any later Start with the stopped gate.
				go func() {
					if cleanupErr := s.listener.Stop(
						context.WithoutCancel(ctx),
						closeHTTPServer,
					); cleanupErr != nil {
						s.logger.Error(
							"MCP deferred shutdown failed",
							"error",
							cleanupErr,
						)
						return
					}
					if s.openedDB != nil {
						_ = s.openedDB.Close()
					}
				}()
			},
		)
		return err
	}
	if s.openedDB != nil {
		return s.openedDB.Close()
	}
	return nil
}

func stopHTTPServer(ctx context.Context, server *http.Server) error {
	closeSecurityHandler(server)
	err := server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	return err
}

func closeHTTPServer(_ context.Context, server *http.Server) error {
	closeSecurityHandler(server)
	return server.Close()
}

func closeSecurityHandler(server *http.Server) {
	if handler, ok := server.Handler.(*managedSecurityHandler); ok {
		handler.Close()
	}
}
