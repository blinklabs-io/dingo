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
	"encoding/binary"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

type registrationLogGate struct {
	message     string
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func (h *registrationLogGate) Enabled(
	context.Context,
	slog.Level,
) bool {
	return true
}

func (h *registrationLogGate) Handle(
	_ context.Context,
	record slog.Record,
) error {
	if record.Message == h.message {
		h.enterOnce.Do(func() { close(h.entered) })
		<-h.release
	}
	return nil
}
func (h *registrationLogGate) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *registrationLogGate) WithGroup(string) slog.Handler      { return h }
func (h *registrationLogGate) unblock() {
	h.releaseOnce.Do(func() { close(h.release) })
}

type registrationRequestConn struct {
	net.Conn
	started chan struct{}
	once    sync.Once
}

func (c *registrationRequestConn) Write(data []byte) (int, error) {
	if len(data) >= 8 &&
		binary.BigEndian.Uint16(data[4:6])&0x7fff == blockfetch.ProtocolId {
		c.once.Do(func() { close(c.started) })
	}
	return c.Conn.Write(data)
}

func TestConnectionCallbacksWaitForManagerRegistration(t *testing.T) {
	t.Parallel()
	for _, outbound := range []bool{false, true} {
		name := "inbound"
		message := "listener: inbound connection"
		if outbound {
			name = "outbound"
			message = "outbound connection established"
		}
		t.Run(name, func(t *testing.T) {
			gate := &registrationLogGate{
				message: message,
				entered: make(chan struct{}),
				release: make(chan struct{}),
			}
			managedWire, peerWire := net.Pipe()
			requestWire := &registrationRequestConn{
				Conn:    peerWire,
				started: make(chan struct{}),
			}
			var cm *ConnectionManager
			callbacks := make(chan bool, 2)
			fetchConfig, err := blockfetch.NewConfig(
				blockfetch.WithRequestRangeFunc(func(
					ctx blockfetch.CallbackContext, _, _ pcommon.Point,
				) error {
					conn, done := cm.GetConnectionWithDone(ctx.ConnectionId)
					callbacks <- conn != nil && done != nil
					return ctx.Server.NoBlocks()
				}),
			)
			require.NoError(t, err)
			options := []ouroboros.ConnectionOptionFunc{
				ouroboros.WithNetworkMagic(42),
				ouroboros.WithNodeToNode(true),
				ouroboros.WithFullDuplex(true),
				ouroboros.WithBlockFetchConfig(fetchConfig),
				ouroboros.WithDelayMuxerStart(false),
			}
			cfg := ConnectionManagerConfig{Logger: slog.New(gate)}
			if outbound {
				cfg.OutboundConnOpts = options
				cfg.OutboundDialer = func(context.Context, string) (net.Conn, error) {
					return managedWire, nil
				}
			} else {
				listener := newToggleMockListener()
				cfg.Listeners = []ListenerConfig{{Listener: listener, ConnectionOpts: options}}
				listener.ProvideConnection(managedWire)
			}
			cm = NewConnectionManager(cfg)
			t.Cleanup(func() {
				gate.unblock()
				_ = managedWire.Close()
				_ = peerWire.Close()
				ctx, cancel := context.WithTimeout(
					context.Background(),
					testutil.AsyncWait,
				)
				defer cancel()
				require.NoError(t, cm.Stop(ctx))
			})
			created := make(chan error, 1)
			if outbound {
				go func() {
					_, err := cm.CreateOutboundConn(
						context.Background(),
						"peer:3001",
					)
					created <- err
				}()
			} else {
				require.NoError(t, cm.Start(context.Background()))
			}
			type peerResult struct {
				conn *ouroboros.Connection
				err  error
			}
			peerCreated := make(chan peerResult, 1)
			go func() {
				conn, err := ouroboros.NewConnection(
					ouroboros.WithConnection(requestWire),
					ouroboros.WithNetworkMagic(42),
					ouroboros.WithNodeToNode(true),
					ouroboros.WithServer(outbound),
					ouroboros.WithFullDuplex(true),
				)
				peerCreated <- peerResult{conn: conn, err: err}
			}()
			peer := testutil.RequireReceive(
				t,
				peerCreated,
				testutil.AsyncWait,
				"peer handshake must finish",
			)
			require.NoError(t, peer.err)
			require.NotNil(t, peer.conn)
			t.Cleanup(func() {
				gate.unblock()
				_ = managedWire.Close()
				_ = peerWire.Close()
				ctx, cancel := context.WithTimeout(
					context.Background(),
					testutil.AsyncWait,
				)
				defer cancel()
				require.NoError(t, peer.conn.Close(ctx))
			})
			testutil.RequireReceive(
				t,
				gate.entered,
				testutil.AsyncWait,
				"manager must reach pre-registration gate",
			)
			fetched := make(chan error, 1)
			go func() {
				_, err := peer.conn.BlockFetch().Client.GetBlock(
					pcommon.NewPoint(1, make([]byte, 32)),
				)
				fetched <- err
			}()
			testutil.RequireReceive(
				t,
				requestWire.started,
				testutil.AsyncWait,
				"peer must attempt the request while registration is gated",
			)
			testutil.RequireNoReceive(
				t,
				callbacks,
				100*time.Millisecond,
				"protocol callback ran before manager registration",
			)
			gate.unblock()
			require.True(
				t,
				testutil.RequireReceive(
					t,
					callbacks,
					testutil.AsyncWait,
					"registered connection must receive the pending request",
				),
				"callback must find its connection and close notification",
			)
			require.ErrorIs(
				t,
				testutil.RequireReceive(
					t,
					fetched,
					testutil.AsyncWait,
					"registered server must answer the request",
				),
				blockfetch.ErrNoBlocks,
			)
			if outbound {
				require.NoError(
					t,
					testutil.RequireReceive(
						t,
						created,
						testutil.AsyncWait,
						"outbound setup must finish",
					),
				)
			}
		})
	}
}
