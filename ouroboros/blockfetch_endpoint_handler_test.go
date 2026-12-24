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
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/connmanager"
	"github.com/blinklabs-io/dingo/event"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	oblockfetch "github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/handshake"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
)

// TestBlockfetchServerRequestRangeRejectsInvalidEnd exercises the handler
// path that validates the end point after accepting a valid start point. The
// sender-level tests cannot cover this branch because they bypass the handler.
func TestBlockfetchServerRequestRangeRejectsInvalidEnd(t *testing.T) {
	cases := []struct {
		name string
		end  func([]gledger.Block) ocommon.Point
	}{
		{
			name: "missing end",
			end: func(blocks []gledger.Block) ocommon.Point {
				missingEndHash := make([]byte, 32)
				copy(missingEndHash, "missing-end")
				return ocommon.NewPoint(blocks[0].SlotNumber(), missingEndHash)
			},
		},
		{
			name: "rolled-back fork end",
			end: func(blocks []gledger.Block) ocommon.Point {
				return ocommon.NewPoint(
					blocks[1].SlotNumber(),
					blocks[1].Hash().Bytes(),
				)
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			ledgerState := newTestLedgerState(t)
			blocks, err := testfixtures.GenerateConwayChain(3)
			require.NoError(t, err)
			for _, block := range blocks {
				require.NoError(
					t,
					ledgerState.Chain().
						AddBlock(context.Background(), block, nil),
				)
			}
			// Keep block 1 as an actual rolled-back point. Chain.FromPoint
			// rejects this point through its membership check even though
			// BlockByPoint can still resolve the historical block from the
			// manager cache.
			require.NoError(
				t,
				ledgerState.Chain().
					Rollback(context.Background(), ocommon.NewPoint(
						blocks[0].SlotNumber(),
						blocks[0].Hash().Bytes(),
					)),
			)

			point := func(index int) ocommon.Point {
				return ocommon.NewPoint(
					blocks[index].SlotNumber(),
					blocks[index].Hash().Bytes(),
				)
			}
			start := point(0)
			validEnd := point(0)
			invalidEnd := test.end(blocks)
			publishTestAppliedTip(t, ledgerState, ochainsync.Tip{
				Point:       validEnd,
				BlockNumber: blocks[0].BlockNumber(),
			})
			logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
			bus := event.NewEventBus(nil, logger)
			t.Cleanup(bus.Close)
			manager := connmanager.NewConnectionManager(
				connmanager.ConnectionManagerConfig{
					Logger:   logger,
					EventBus: bus,
				},
			)
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(
					context.Background(),
					5*time.Second,
				)
				defer cancel()
				require.NoError(t, manager.Stop(ctx))
			})
			o := newOuroboros(OuroborosConfig{
				Logger: logger, EventBus: bus, ConnManager: manager,
			})
			installTestLedger(o, ledgerState)
			peer := newRegisteredBlockfetchServerPeer(t, o)

			// Prove the asynchronous sender is reachable through this exact
			// handler and connection before testing its endpoint rejection.
			// Assert on whole protocol messages, not whole muxer segments:
			// StartBatch and the first block body legitimately share one
			// segment whenever the async sender queues the body before the
			// send loop has closed the segment carrying StartBatch.
			assertValidBatch := func() {
				t.Helper()
				peer.send(t, oblockfetch.ProtocolId,
					oblockfetch.NewMsgRequestRange(start, validEnd))
				protocolId, payload := peer.readMessage(t, testutil.AsyncWait)
				require.Equal(t, oblockfetch.ProtocolId, protocolId)
				require.Equal(
					t,
					[]byte{0x81, oblockfetch.MessageTypeStartBatch},
					payload,
				)
				protocolId, payload = peer.readMessage(t, testutil.AsyncWait)
				require.Equal(t, oblockfetch.ProtocolId, protocolId)
				var msg oblockfetch.MsgBlock
				_, err := cbor.Decode(payload, &msg)
				require.NoError(t, err)
				require.Equal(
					t,
					uint8(oblockfetch.MessageTypeBlock),
					msg.Type(),
				)
				wrapped, err := cbor.Encode(
					[]any{blocks[0].Type(), cbor.RawMessage(blocks[0].Cbor())},
				)
				require.NoError(t, err)
				require.Equal(t, wrapped, msg.WrappedBlock)
				protocolId, payload = peer.readMessage(t, testutil.AsyncWait)
				require.Equal(t, oblockfetch.ProtocolId, protocolId)
				require.Equal(
					t,
					[]byte{0x81, oblockfetch.MessageTypeBatchDone},
					payload,
				)
			}
			assertValidBatch()
			peer.send(
				t,
				oblockfetch.ProtocolId,
				oblockfetch.NewMsgRequestRange(start, invalidEnd),
			)
			protocolId, payload := peer.readMessage(t, testutil.AsyncWait)
			require.Equal(t, oblockfetch.ProtocolId, protocolId)
			require.Equal(
				t,
				[]byte{0x81, oblockfetch.MessageTypeNoBlocks},
				payload,
				"invalid end must be rejected before StartBatch",
			)
			// Rejection must also leave the same connection able to serve.
			assertValidBatch()
		})
	}
}

// newRegisteredBlockfetchServerPeer uses the shared handshake fixture and
// existing raw-wire peer with a full connection, as the asynchronous handler
// resolves that connection through the manager before sending StartBatch.
func newRegisteredBlockfetchServerPeer(
	t *testing.T,
	o *Ouroboros,
	extraOptions ...gouroboros.ConnectionOptionFunc,
) *muxerServerPeer {
	t.Helper()
	serverPipe, peerPipe := net.Pipe()
	t.Cleanup(func() {
		_ = serverPipe.Close()
		_ = peerPipe.Close()
	})
	require.NoError(t, peerPipe.SetWriteDeadline(time.Now().Add(5*time.Second)))
	peer := &muxerServerPeer{peerConn: peerPipe}
	cfg, err := oblockfetch.NewConfig(o.blockfetchServerConnOpts()...)
	require.NoError(t, err)
	type result struct {
		conn *gouroboros.Connection
		err  error
	}
	ready := make(chan result, 1)
	go func() {
		options := []gouroboros.ConnectionOptionFunc{
			gouroboros.WithConnection(serverPipe),
			gouroboros.WithServer(true),
			gouroboros.WithNodeToNode(true),
			gouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
			gouroboros.WithLogger(o.config.Logger),
			gouroboros.WithBlockFetchConfig(cfg),
		}
		conn, err := gouroboros.New(append(options, extraOptions...)...)
		ready <- result{conn: conn, err: err}
	}()
	peer.send(t, handshake.ProtocolId,
		ouroboros_mock.ConversationEntryHandshakeRequestOutput.Messages[0])
	protocolId, payload := peer.readMessage(t, testutil.AsyncWait)
	require.Equal(t, uint16(handshake.ProtocolId), protocolId)
	var accepted handshake.MsgAcceptVersion
	_, err = cbor.Decode(payload, &accepted)
	require.NoError(t, err)
	require.Equal(t, uint8(handshake.MessageTypeAcceptVersion), accepted.Type())
	select {
	case r := <-ready:
		require.NoError(t, r.err)
		t.Cleanup(func() { _ = r.conn.Close(context.Background()) })
		require.True(t, o.connManager.AddConnection(
			r.conn, true, r.conn.Id().RemoteAddr.String()))
	case <-time.After(5 * time.Second):
		t.Fatal("server connection did not finish its handshake")
	}
	return peer
}
