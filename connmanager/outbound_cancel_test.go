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

package connmanager

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/stretchr/testify/require"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
)

// outboundCancelBound is below the 10s handshake timeout so a pass cannot be
// the timeout firing.
const outboundCancelBound = 5 * time.Second

func TestCreateOutboundConnCancelInterruptsHandshake(t *testing.T) {
	t.Parallel()
	managedWire, peerWire := net.Pipe()
	// The peer accepts the connection, reads the handshake proposal, and
	// never answers.
	go func() { _, _ = io.Copy(io.Discard, peerWire) }()
	dialed := make(chan struct{})
	cm := NewConnectionManager(ConnectionManagerConfig{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		OutboundConnOpts: []ouroboros.ConnectionOptionFunc{
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
		},
		OutboundDialer: func(context.Context, string) (net.Conn, error) {
			close(dialed)
			return managedWire, nil
		},
	})
	t.Cleanup(func() {
		_ = managedWire.Close()
		_ = peerWire.Close()
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := cm.CreateOutboundConn(ctx, "peer:3001")
		result <- err
	}()
	testutil.RequireReceive(t, dialed, testutil.AsyncWait, "dial")
	cancel()
	err := testutil.RequireReceive(
		t, result, outboundCancelBound,
		"CreateOutboundConn did not return after context cancel",
	)
	require.Error(t, err)
	require.True(t, errors.Is(err, context.Canceled), "got %v", err)
}

// handshakeRaceConn delivers the peer's handshake reply only after the
// cancel-close has been requested, and defers that first close, so the
// handshake completes after ctx is cancelled and its close has run.
type handshakeRaceConn struct {
	net.Conn
	cancel     context.CancelFunc
	readOnce   sync.Once
	closeCalls atomic.Int32
	firstClose chan struct{}
}

func (c *handshakeRaceConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.readOnce.Do(func() {
			c.cancel()
			select {
			case <-c.firstClose:
			case <-time.After(testutil.AsyncWait):
			}
		})
	}
	return n, err
}

func (c *handshakeRaceConn) Close() error {
	if c.closeCalls.Add(1) == 1 {
		close(c.firstClose)
		return nil
	}
	return c.Conn.Close()
}

func TestCreateOutboundConnCancelAfterHandshakeClosesConn(t *testing.T) {
	t.Parallel()
	pipeWire, peerWire := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	managedWire := &handshakeRaceConn{
		Conn:       pipeWire,
		cancel:     cancel,
		firstClose: make(chan struct{}),
	}
	cm := NewConnectionManager(ConnectionManagerConfig{
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		OutboundConnOpts: []ouroboros.ConnectionOptionFunc{
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
		},
		OutboundDialer: func(context.Context, string) (net.Conn, error) {
			return managedWire, nil
		},
	})
	cm.startMuxer = func(*ouroboros.Connection) {
		t.Error("muxer started for a connection whose context was cancelled")
	}
	peerCreated := make(chan *ouroboros.Connection, 1)
	go func() {
		conn, _ := ouroboros.NewConnection(
			ouroboros.WithConnection(peerWire),
			ouroboros.WithNetworkMagic(42),
			ouroboros.WithNodeToNode(true),
			ouroboros.WithServer(true),
		)
		peerCreated <- conn
	}()
	t.Cleanup(func() {
		_ = pipeWire.Close()
		_ = peerWire.Close()
		if peer := <-peerCreated; peer != nil {
			_ = CloseOuroborosConn(context.Background(), peer)
		}
	})
	result := make(chan error, 1)
	go func() {
		_, err := cm.CreateOutboundConn(ctx, "peer:3001")
		result <- err
	}()
	err := testutil.RequireReceive(
		t, result, outboundCancelBound,
		"CreateOutboundConn did not return after context cancel",
	)
	require.ErrorIs(t, err, context.Canceled)
	require.GreaterOrEqual(
		t, managedWire.closeCalls.Load(), int32(2),
		"the handshaken connection must be closed",
	)
}
