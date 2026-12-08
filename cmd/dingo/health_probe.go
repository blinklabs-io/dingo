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

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"

	"github.com/blinklabs-io/dingo/internal/config"
	"github.com/blinklabs-io/dingo/internal/node"
)

// healthProbeServer is the liveness/readiness listener an operation that does
// not follow the chain keeps up: `dingo mithril sync`, and a serving start
// before node.Run starts its own. The serving start binds it before settings
// resolution, which may open and migrate the metadata store, and keeps it
// through the `serve` preflight.
//
// The bootstrap case is why it exists. `dingo mithril sync` runs as its own
// process, ahead of serve, and on mainnet it runs for hours; the shipped
// Dockerfile and docker-compose.yml both point a HEALTHCHECK at
// DINGO_HEALTH_PORT for that whole time. With no listener the probe is
// refused, and Swarm or ECS replaces the container after the start period and
// its retries -- long before the snapshot has finished downloading, and again
// on every replacement.
type healthProbeServer struct {
	server   *http.Server
	listener net.Listener
	errCh    <-chan error
	addr     string
}

// boundHealthProbe is a health probe whose socket is already bound: the
// server that will answer on it, and the listener it will answer on.
//
// Binding and serving are separate steps because a port number and a bound
// socket are not the same fact. Between learning that a port is free and
// binding it, anything else on the host -- including this process asking the
// kernel for an arbitrary port -- can take it, and the probe then does not
// come up. `healthPort` 0 is the operator's opt-out rather than "pick one",
// so the probe has no kernel-assigned form to fall back on.
type boundHealthProbe struct {
	server   *http.Server
	listener net.Listener
	// served is set by serveHealthProbe, so serving a probe a second time
	// hands back the server already answering on the socket.
	served *healthProbeServer
}

// bindHealthProbe binds cfg's health address, returning a nil probe when
// healthPort is 0 and the operator has disabled it.
//
// The tip gap is deliberately nil: neither a bootstrap nor a serving start
// before node.Run follows the chain, so the probe reports live and not ready,
// which is exactly the state an operator and an orchestrator should see then.
// Liveness is what keeps the container alive; readiness is what keeps it out
// of a load balancer.
func bindHealthProbe(cfg *config.Config) (*boundHealthProbe, error) {
	server := node.NewHealthServer(cfg, nil, nil)
	if server == nil {
		return nil, nil
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return nil, fmt.Errorf(
			"starting health listener on %s: %w",
			server.Addr,
			err,
		)
	}
	return &boundHealthProbe{server: server, listener: listener}, nil
}

// serveHealthProbe serves probe on the socket it already owns, and returns
// nil when probe is nil and there is nothing to serve.
//
// The bound address is reported from the listener, so the log names the port
// actually being served rather than the one that was requested.
func serveHealthProbe(
	logger *slog.Logger,
	component string,
	probe *boundHealthProbe,
) *healthProbeServer {
	if probe == nil {
		return nil
	}
	if probe.served != nil {
		return probe.served
	}
	actualAddr := probe.listener.Addr().String()
	logger.Info(
		"serving health probes on "+actualAddr,
		"component", component,
	)
	server := probe.server
	server.Addr = actualAddr
	errCh := make(chan error, 1)
	go func() {
		defer close(errCh)
		if err := server.Serve(probe.listener); err != nil &&
			!errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("health server: %w", err)
		}
	}()
	probe.served = &healthProbeServer{
		server:   server,
		listener: probe.listener,
		errCh:    errCh,
		addr:     actualAddr,
	}
	return probe.served
}

// Shutdown stops the server and closes its listener. http.Server.Shutdown
// only closes listeners that Serve has already registered, so a Shutdown that
// beats the Serve goroutine would otherwise leave the port bound until that
// goroutine ran.
func (s *healthProbeServer) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	return errors.Join(
		s.server.Shutdown(ctx),
		closeListener(s.listener),
	)
}

// closeListener closes l, treating an already-closed listener as success.
func closeListener(l net.Listener) error {
	if l == nil {
		return nil
	}
	if err := l.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (s *healthProbeServer) Err() <-chan error {
	if s == nil {
		errCh := make(chan error)
		close(errCh)
		return errCh
	}
	return s.errCh
}
