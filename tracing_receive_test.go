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

package dingo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/protocol"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/handshake"
	ouroboros_mock "github.com/blinklabs-io/ouroboros-mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestBodyReceiveExportPreservesNativeBoundariesAndLoss(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"success", "early_rejection", "exhausted", "compressed"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recorder, err := blockfetch.NewReceiveRecorder(2)
			require.NoError(t, err)
			if name == "exhausted" {
				recorder = new(blockfetch.ReceiveRecorder)
			}
			raw := testutil.BuildDecodableConwayBlockBytes(t, 42, 7)
			block, err := ledger.NewBlockFromCbor(ledger.BlockTypeConway, raw)
			require.NoError(t, err)
			wrapped, err := cbor.Encode(
				blockfetch.WrappedBlock{
					Type:     ledger.BlockTypeConway,
					RawBlock: cbor.RawMessage(raw),
				},
			)
			require.NoError(t, err)
			if name == "early_rejection" {
				wrapped, err = cbor.Encode(
					blockfetch.WrappedBlock{
						Type:     ledger.BlockTypeBabbage,
						RawBlock: cbor.RawMessage{0x80},
					},
				)
				require.NoError(t, err)
			}
			var message protocol.Message = blockfetch.NewMsgBlock(wrapped)
			handshakeReply := ouroboros_mock.ConversationEntryHandshakeNtNResponse
			if name == "compressed" {
				message = &blockfetch.MsgCompressedBlocks{
					MessageBase: protocol.MessageBase{
						MessageType: blockfetch.MessageTypeCompressedBlocks,
					},
					Encoding:    blockfetch.CompressionRaw,
					EncodedData: wrapped,
				}
				handshakeReply = ouroboros_mock.ConversationEntryOutput{
					ProtocolId: handshake.ProtocolId,
					IsResponse: true,
					Messages: []protocol.Message{
						handshake.NewMsgAcceptVersion(
							15,
							protocol.VersionDataNtN13andUp{
								VersionDataNtN11to12: protocol.VersionDataNtN11to12{
									CborNetworkMagic: ouroboros_mock.MockNetworkMagic,
								},
							},
						),
					},
				}
			}
			encoded, err := cbor.Encode(message)
			require.NoError(t, err)
			hash := sha256.Sum256(encoded)
			messages := []protocol.Message{
				blockfetch.NewMsgStartBatch(),
				message,
			}
			if name != "early_rejection" {
				messages = append(messages, blockfetch.NewMsgBatchDone())
			}
			peer := ouroboros_mock.NewConnection(
				ouroboros_mock.ProtocolRoleClient,
				[]ouroboros_mock.ConversationEntry{
					ouroboros_mock.ConversationEntryHandshakeRequestGeneric,
					handshakeReply,
					ouroboros_mock.ConversationEntryInput{
						ProtocolId:  blockfetch.ProtocolId,
						MessageType: blockfetch.MessageTypeRequestRange,
					},
					ouroboros_mock.ConversationEntryOutput{
						ProtocolId: blockfetch.ProtocolId,
						IsResponse: true,
						Messages:   messages,
					},
				},
			)
			done := make(chan error, 1)
			calls := make(chan blockfetch.CallbackContext, 1)
			cfg, err := blockfetch.NewConfig(
				blockfetch.WithReceiveRecorder(recorder),
				blockfetch.WithCompressionEnabled(name == "compressed"),
				blockfetch.WithRequestPipelining(true),
				blockfetch.WithBlockFunc(
					func(ctx blockfetch.CallbackContext, _ uint, _ ledger.Block) error { calls <- ctx; return nil },
				),
				blockfetch.WithRangeDoneFunc(
					func(_ blockfetch.CallbackContext, err error) error { done <- err; return nil },
				),
			)
			require.NoError(t, err)
			conn, err := ouroboros.New(
				ouroboros.WithConnection(peer),
				ouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
				ouroboros.WithNodeToNode(true),
				ouroboros.WithBlockFetchConfig(cfg),
			)
			require.NoError(t, err)
			t.Cleanup(
				func() { require.NoError(t, conn.Close(context.Background())) },
			)
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			point := pcommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
			id, err := conn.BlockFetch().Client.RequestRange(
				ctx,
				blockfetch.RangeRequest{Start: point, End: point},
			)
			require.NoError(t, err)
			result := testutil.RequireReceive(
				t,
				done,
				testutil.AsyncWait,
				"native range completion",
			)
			if name == "early_rejection" {
				require.Error(t, result)
				require.Empty(t, calls)
			} else {
				require.NoError(t, result)
				require.Len(t, calls, 1)
			}
			require.NoError(t, conn.Close(ctx))
			native := recorder.Snapshot()
			exporter := tracetest.NewInMemoryExporter()
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSyncer(exporter),
			)
			t.Cleanup(
				func() { require.NoError(t, provider.Shutdown(context.Background())) },
			)
			err = traceBodyReceives(ctx, recorder, provider)
			if name == "exhausted" {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			spans := exporter.GetSpans()
			summary := spans[len(spans)-1]
			require.Equal(t, "blockfetch.receive.finalize", summary.Name)
			attrs := receiveTestAttributes(summary)
			require.Equal(
				t,
				name != "exhausted",
				attrs["observation.complete"].AsBool(),
			)
			if name == "exhausted" {
				require.Len(t, spans, 1)
				require.Equal(t, "1", attrs["receive.rejected"].AsString())
				return
			}
			count := 1
			if name == "compressed" {
				count = 2
			}
			require.Len(t, native, count)
			require.Len(t, spans, count+1)
			record := spans[0]
			if name == "compressed" {
				require.Equal(t, "blockfetch.frame.transport", record.Name)
				child := spans[1]
				require.Equal(t, "blockfetch.body.transport", child.Name)
				require.Equal(t, native[0].ReceivedAt, child.StartTime)
				require.Equal(
					t,
					strconv.FormatUint(native[0].ID, 10),
					receiveTestAttributes(child)["receive.frame_id"].AsString(),
				)
				require.Equal(
					t,
					"1",
					receiveTestAttributes(summary)["receive.frames"].AsString(),
				)
			} else {
				require.Equal(t, "blockfetch.body.transport", record.Name)
			}
			require.Equal(t, native[0].ReceivedAt, record.StartTime)
			require.Equal(t, native[0].CompletedAt, record.EndTime)
			attrs = receiveTestAttributes(record)
			require.Equal(
				t,
				hex.EncodeToString(hash[:]),
				attrs["receive.encoded_sha256"].AsString(),
			)
			require.Equal(
				t,
				strconv.FormatUint(id, 10),
				attrs["request.id"].AsString(),
			)
			require.Equal(
				t,
				strconv.FormatUint(native[0].ID, 10),
				attrs["receive.id"].AsString(),
			)
			events := make(map[string]time.Time)
			for _, e := range record.Events {
				events[e.Name] = e.Time
			}
			require.Equal(
				t,
				native[0].DecodeCompletedAt,
				events["decode_completed"],
			)
			if name == "early_rejection" {
				require.Equal(
					t,
					int64(blockfetch.ReceiveFailureDecode),
					attrs["receive.failure"].AsInt64(),
				)
				require.NotContains(t, events, "callback_started")
			} else {
				callback := <-calls
				body := native[len(native)-1]
				require.Equal(t, body.ID, callback.ReceiveObservationID)
				if name == "compressed" {
					require.NotContains(t, events, "callback_started")
				} else {
					require.Equal(t, body.CallbackStartedAt, events["callback_started"])
				}
			}
		})
	}
}

func receiveTestAttributes(
	span tracetest.SpanStub,
) map[attribute.Key]attribute.Value {
	ret := make(map[attribute.Key]attribute.Value, len(span.Attributes))
	for _, a := range span.Attributes {
		ret[a.Key] = a.Value
	}
	return ret
}

func TestBodyReceiveExportRetainsAbandonedQueueEntry(t *testing.T) {
	t.Parallel()
	recorder, err := blockfetch.NewReceiveRecorder(4)
	require.NoError(t, err)
	raw := testutil.BuildDecodableConwayBlockBytes(t, 42, 7)
	block, err := ledger.NewBlockFromCbor(ledger.BlockTypeConway, raw)
	require.NoError(t, err)
	wrapped, err := cbor.Encode(
		blockfetch.WrappedBlock{
			Type:     ledger.BlockTypeConway,
			RawBlock: cbor.RawMessage(raw),
		},
	)
	require.NoError(t, err)
	peer := ouroboros_mock.NewConnection(
		ouroboros_mock.ProtocolRoleClient,
		[]ouroboros_mock.ConversationEntry{
			ouroboros_mock.ConversationEntryHandshakeRequestGeneric, ouroboros_mock.ConversationEntryHandshakeNtNResponse,
			ouroboros_mock.ConversationEntryInput{
				ProtocolId:  blockfetch.ProtocolId,
				MessageType: blockfetch.MessageTypeRequestRange,
			},
			ouroboros_mock.ConversationEntryOutput{
				ProtocolId: blockfetch.ProtocolId,
				IsResponse: true,
				Messages: []protocol.Message{
					blockfetch.NewMsgStartBatch(),
					blockfetch.NewMsgBlock(wrapped),
					blockfetch.NewMsgBlock(wrapped),
					blockfetch.NewMsgBatchDone(),
				},
			},
		},
	)
	entered, release := make(chan struct{}), make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	t.Cleanup(releaseOnce)
	done := make(chan error, 1)
	cfg, err := blockfetch.NewConfig(
		blockfetch.WithReceiveRecorder(recorder),
		blockfetch.WithRequestPipelining(true),
		blockfetch.WithBlockRawFunc(
			func(blockfetch.CallbackContext, uint, []byte) error {
				close(entered)
				<-release
				return errors.New("consumer rejected body")
			},
		),
		blockfetch.WithRangeDoneFunc(
			func(_ blockfetch.CallbackContext, err error) error { done <- err; return nil },
		),
	)
	require.NoError(t, err)
	conn, err := ouroboros.New(
		ouroboros.WithConnection(peer),
		ouroboros.WithNetworkMagic(ouroboros_mock.MockNetworkMagic),
		ouroboros.WithNodeToNode(true),
		ouroboros.WithBlockFetchConfig(cfg),
	)
	require.NoError(t, err)
	t.Cleanup(
		func() { releaseOnce(); require.NoError(t, conn.Close(context.Background())) },
	)
	point := pcommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
	_, err = conn.BlockFetch().Client.RequestRange(
		t.Context(),
		blockfetch.RangeRequest{Start: point, End: point},
	)
	require.NoError(t, err)
	testutil.RequireReceive(t, entered, testutil.AsyncWait, "consumer entry")
	// The handler is parked and the second message has not entered a handler.
	// A snapshot here cannot contend with either record's stage updates.
	testutil.WaitForCondition(
		t,
		func() bool { return len(recorder.Snapshot()) == 2 },
		testutil.AsyncWait,
		"queued receipt",
	)
	releaseOnce()
	require.Error(
		t,
		testutil.RequireReceive(
			t,
			done,
			testutil.AsyncWait,
			"consumer rejection",
		),
	)
	require.NoError(t, conn.Close(t.Context()))
	native := recorder.Snapshot()
	require.Len(t, native, 2)
	require.True(t, native[1].HandlingStartedAt.IsZero())
	require.True(t, native[1].CompletedAt.IsZero())
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(
		func() { require.NoError(t, provider.Shutdown(context.Background())) },
	)
	require.NoError(t, traceBodyReceives(t.Context(), recorder, provider))
	spans := exporter.GetSpans()
	require.Len(t, spans, 3)
	unhandled := spans[1]
	require.Equal(
		t,
		"abandoned_before_handler",
		receiveTestAttributes(unhandled)["receive.outcome"].AsString(),
	)
	require.Equal(t, native[1].ReceivedAt, unhandled.StartTime)
	require.Equal(t, unhandled.StartTime, unhandled.EndTime)
	require.Len(t, unhandled.Events, 1)
	require.Equal(t, "received", unhandled.Events[0].Name)
	summary := receiveTestAttributes(spans[2])
	require.True(t, summary["observation.complete"].AsBool())
	require.Equal(t, "1", summary["receive.unhandled"].AsString())
	require.Equal(t, "1", summary["receive.failures"].AsString())
}
