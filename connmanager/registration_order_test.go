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
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/internal/ntnprofile"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/handshake"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

type registrationLogGate struct {
	message     string
	entered     chan struct{}
	release     chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
	released    atomic.Bool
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
	h.releaseOnce.Do(func() {
		h.released.Store(true)
		close(h.release)
	})
}

// registrationReadSpy records whether the manager's side of the wire is being
// read while registration is gated. A delayed-start muxer reads nothing past
// the handshake before Start, so a read in progress, or begun, before release
// means the muxer was started without the delay. Whether such a muxer has
// reached its read by the time the test looks depends on scheduling, so this
// check can miss it; the ordering of Start against registration is asserted
// deterministically through startMuxer.
type registrationReadSpy struct {
	net.Conn
	gate           *registrationLogGate
	reading        atomic.Int32
	readWhileGated atomic.Bool
}

func (c *registrationReadSpy) Read(data []byte) (int, error) {
	select {
	case <-c.gate.entered:
		if !c.gate.released.Load() {
			c.readWhileGated.Store(true)
		}
	default:
	}
	c.reading.Add(1)
	defer c.reading.Add(-1)
	return c.Conn.Read(data)
}

func (c *registrationReadSpy) readActive() bool {
	return c.reading.Load() > 0 || c.readWhileGated.Load()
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
			pipeWire, peerWire := net.Pipe()
			managedWire := &registrationReadSpy{Conn: pipeWire, gate: gate}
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
			muxerStarts := make(chan bool, 1)
			cm.startMuxer = func(conn *ouroboros.Connection) {
				registered, done := cm.GetConnectionWithDone(conn.Id())
				muxerStarts <- registered == conn && done != nil
				startConnectionMuxer(conn)
			}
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
			require.False(
				t,
				managedWire.readActive(),
				"manager read the wire before registration",
			)
			gate.unblock()
			require.True(
				t,
				testutil.RequireReceive(
					t,
					muxerStarts,
					testutil.AsyncWait,
					"manager must start the muxer",
				),
				"muxer started before manager registration",
			)
			require.True(
				t,
				testutil.RequireReceive(
					t,
					callbacks,
					testutil.AsyncWait,
					"registered connection must receive the pending request",
				),
				"protocol callback ran before manager registration",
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

func TestOutboundV16RetryRegistersOnlySuccessfulAttempt(t *testing.T) {
	t.Parallel()
	for _, legacy := range []bool{false, true} {
		for _, sharing := range []bool{false, true} {
			t.Run(
				fmt.Sprintf("legacy=%t/sharing=%t", legacy, sharing),
				func(t *testing.T) {
					profile := ntnprofile.NodeToNodeProfile{
						NetworkMagic: 42,
						FullDuplex:   true,
						PeerSharing:  sharing,
						LegacyV16:    legacy,
					}
					alternate := profile
					alternate.LegacyV16 = !legacy
					maps := []protocol.ProtocolVersionMap{
						profile.VersionMap(),
						alternate.VersionMap(),
					}
					var wires []net.Conn
					for attempt, versions := range maps {
						response := protocol.Message(
							handshake.NewMsgAcceptVersion(16, versions[16]),
						)
						if attempt == 0 {
							response = handshake.NewMsgRefuse(
								[]any{
									handshake.RefuseReasonDecodeError,
									uint64(16),
									"unsupported version-data shape",
								},
							)
						}
						wire := ouroboros_mock.NewConnection(
							ouroboros_mock.ProtocolRoleClient,
							[]ouroboros_mock.ConversationEntry{
								ouroboros_mock.ConversationEntryInput{
									ProtocolId:      handshake.ProtocolId,
									MsgFromCborFunc: handshake.NewMsgFromCbor,
									Message: handshake.NewMsgProposeVersions(
										versions,
									),
								},
								ouroboros_mock.ConversationEntryOutput{
									ProtocolId: handshake.ProtocolId,
									IsResponse: true,
									Messages:   []protocol.Message{response},
								},
							},
						)
						wires = append(wires, wire)
						t.Cleanup(func() { _ = wire.Close() })
					}
					attempts := 0
					cachedOptions := make(
						[]ouroboros.ConnectionOptionFunc,
						2,
						3,
					)
					cachedOptions[1] = ouroboros.WithDelayMuxerStart(false)
					var cm *ConnectionManager
					cm = NewConnectionManager(ConnectionManagerConfig{
						OutboundConnOpts: []ouroboros.ConnectionOptionFunc{
							ouroboros.WithNetworkMagic(42),
							ouroboros.WithNodeToNode(true),
							ouroboros.WithFullDuplex(true),
							ouroboros.WithPeerSharing(sharing),
							profile.Option(),
						},
						OutboundConnRetryOpts: func(err error) []ouroboros.ConnectionOptionFunc {
							opts := profile.RetryOptions(err)
							require.Len(t, opts, 1)
							cachedOptions[0] = opts[0]
							return cachedOptions
						},
						OutboundDialer: func(context.Context, string) (net.Conn, error) {
							require.Less(
								t,
								attempts,
								2,
								"at most one handshake retry",
							)
							require.Empty(
								t,
								cm.PeerConnections(),
								"failed attempt must not be registered",
							)
							if attempts == 1 {
								require.NoError(
									t,
									testutil.RequireReceive(
										t,
										wires[0].(*ouroboros_mock.Connection).ErrorChan(),
										testutil.AsyncWait,
										"failed socket must close before the second dial",
									),
								)
							}
							wire := wires[attempts]
							attempts++
							return wire, nil
						},
					})
					t.Cleanup(
						func() { require.NoError(t, cm.Stop(context.Background())) },
					)
					starts := 0
					cm.startMuxer = func(conn *ouroboros.Connection) {
						starts++
						registered, done := cm.GetConnectionWithDone(conn.Id())
						require.Same(t, conn, registered)
						require.NotNil(t, done)
					}
					conn, err := cm.CreateOutboundConn(t.Context(), "peer:3001")
					require.NoError(t, err)
					require.Equal(t, 2, attempts)
					require.Nil(
						t,
						cachedOptions[:cap(cachedOptions)][2],
						"callback-owned options must not be modified",
					)
					require.Equal(t, 1, starts)
					require.Len(t, cm.PeerConnections(), 1)
					version, data := conn.ProtocolVersion()
					require.EqualValues(t, 16, version)
					require.Equal(t, maps[1][16], data)
				},
			)
		}
	}
}

func TestOutboundV16RetryClassification(t *testing.T) {
	t.Parallel()
	profile := ntnprofile.NodeToNodeProfile{NetworkMagic: 42}
	for _, err := range []error{
		&handshake.DecodeError{Version: 15},
		&handshake.DecodeError{Version: 16 + protocol.ProtocolVersionNtCOffset},
		&handshake.RefusedError{Version: 16, Message: "network magic mismatch"},
		&handshake.VersionMismatchError{SupportedVersions: []uint16{15}},
		context.Canceled, context.DeadlineExceeded, errors.New("decode error (version 16)"),
	} {
		require.Empty(
			t,
			profile.RetryOptions(err),
			"must not retry %T: %v",
			err,
			err,
		)
	}
	require.Len(
		t,
		profile.RetryOptions(
			fmt.Errorf("wrapped: %w", &handshake.DecodeError{Version: 16}),
		),
		1,
	)
}

func TestOutboundV16RetryBoundAndCancellation(t *testing.T) {
	t.Parallel()
	for _, cancelRetry := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelRetry), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			stopped := errors.New("owner stopped handshake")
			profile := ntnprofile.NodeToNodeProfile{
				NetworkMagic: 42,
				FullDuplex:   true,
			}
			attempts := 0
			var wires []net.Conn
			cm := NewConnectionManager(ConnectionManagerConfig{
				OutboundConnOpts: []ouroboros.ConnectionOptionFunc{
					ouroboros.WithNetworkMagic(42),
					ouroboros.WithNodeToNode(true),
					ouroboros.WithFullDuplex(true),
				},
				OutboundConnRetryOpts: func(err error) []ouroboros.ConnectionOptionFunc {
					if cancelRetry {
						cancel(stopped)
					}
					return profile.RetryOptions(err)
				},
				OutboundDialer: func(context.Context, string) (net.Conn, error) {
					require.Less(t, attempts, 2)
					proposed := profile
					proposed.LegacyV16 = attempts > 0
					wire := ouroboros_mock.NewConnection(
						ouroboros_mock.ProtocolRoleClient,
						[]ouroboros_mock.ConversationEntry{
							ouroboros_mock.ConversationEntryInput{
								ProtocolId:      handshake.ProtocolId,
								MsgFromCborFunc: handshake.NewMsgFromCbor,
								Message: handshake.NewMsgProposeVersions(
									proposed.VersionMap(),
								),
							},
							ouroboros_mock.ConversationEntryOutput{
								ProtocolId: handshake.ProtocolId,
								IsResponse: true,
								Messages: []protocol.Message{
									handshake.NewMsgRefuse(
										[]any{
											handshake.RefuseReasonDecodeError,
											uint64(16),
											"unsupported version-data shape",
										},
									),
								},
							},
						},
					)
					wires = append(wires, wire)
					attempts++
					return wire, nil
				},
			})
			t.Cleanup(
				func() { require.NoError(t, cm.Stop(context.Background())) },
			)
			conn, err := cm.CreateOutboundConn(ctx, "peer:3001")
			require.Nil(t, conn)
			require.Error(t, err)
			require.Empty(t, cm.PeerConnections())
			if cancelRetry {
				require.ErrorIs(t, err, stopped)
				require.Equal(t, 1, attempts)
			} else {
				var decode *handshake.DecodeError
				require.ErrorAs(t, err, &decode)
				require.EqualValues(t, 16, decode.Version)
				require.Equal(t, 2, attempts)
			}
			for _, wire := range wires {
				require.NoError(
					t,
					testutil.RequireReceive(
						t,
						wire.(*ouroboros_mock.Connection).ErrorChan(),
						testutil.AsyncWait,
						"failed socket was not closed",
					),
				)
			}
		})
	}
}
