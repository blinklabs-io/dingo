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
	"encoding/hex"
	"testing"
	"testing/synctest"
	"time"

	"github.com/blinklabs-io/dingo/event"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/ledger"
	ouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/muxer"
	"github.com/blinklabs-io/gouroboros/protocol"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	csmock "github.com/blinklabs-io/ouroboros-mock/chainsync"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteBlockfetchClientCorrelatesRepeatedRanges(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	tracing.SetNearTipFor(context.Background(), false)
	writes, err := muxer.NewWriteRecorder(8)
	require.NoError(t, err)
	receives, err := blockfetch.NewReceiveRecorder(8)
	require.NoError(t, err)
	var requestIDs []uint64
	var session uint64
	raw := testutil.BuildDecodableConwayBlockBytes(t, 42, 7)
	block, err := gledger.NewBlockFromCbor(gledger.BlockTypeConway, raw)
	require.NoError(t, err)
	wrapped, err := cbor.Encode(
		[]any{uint(gledger.BlockTypeConway), cbor.RawMessage(raw)},
	)
	require.NoError(t, err)
	headerOnly, err := cbor.Encode([]cbor.RawMessage{block.Header().Cbor()})
	require.NoError(t, err)
	malformed, err := cbor.Encode(
		[]any{uint(gledger.BlockTypeConway), cbor.RawMessage(headerOnly)},
	)
	require.NoError(t, err)
	t.Run("wire delivery", func(t *testing.T) {
		o := newTracingTestOuroboros(t)
		o.config.RequestWriteRecorder = writes
		o.config.BodyReceiveRecorder = receives
		peer := newBlockfetchPeerWithOpts(t, o.blockfetchClientConnOpts()...)
		session = peer.client.WriteObservationSession()
		require.NotZero(t, session)
		point := ocommon.NewPoint(42, block.Hash().Bytes())
		for i := range 3 {
			type result struct {
				id  uint64
				err error
			}
			requested := make(chan result, 1)
			go func() {
				id, err := peer.client.RequestRange(
					t.Context(),
					blockfetch.RangeRequest{Start: point, End: point},
				)
				requested <- result{id, err}
			}()
			require.NoError(t, peer.readRequestRangeErr())
			request := testutil.RequireReceive(
				t,
				requested,
				testutil.AsyncWait,
				"range admission",
			)
			require.NoError(t, request.err)
			requestIDs = append(requestIDs, request.id)
			if i == 2 {
				require.NoError(t, peer.sendErr(blockfetch.NewMsgStartBatch()))
				require.NoError(
					t,
					peer.sendErr(blockfetch.NewMsgBlock(malformed)),
				)
				require.ErrorContains(
					t,
					testutil.RequireReceive(
						t,
						peer.errChan,
						testutil.AsyncWait,
						"decode error",
					),
					"decode block-fetch block",
				)
				break
			}
			for _, msg := range []protocol.Message{blockfetch.NewMsgStartBatch(), blockfetch.NewMsgBlock(wrapped), blockfetch.NewMsgBatchDone()} {
				require.NoError(t, peer.sendErr(msg))
			}
			testutil.WaitForCondition(t, func() bool {
				return len(
					observationSpans(recorder, "block.body.decoded"),
				) == i+1
			}, testutil.AsyncWait, "decoded body observation")
		}
	})
	require.NotEqual(t, requestIDs[0], requestIDs[1])
	decoded := observationSpans(recorder, "block.body.decoded")
	decode := observationSpans(recorder, "block.body.decode")
	require.Len(t, decode, 3)
	require.Len(t, decoded, 2)
	require.Equal(t, codes.Error, decode[2].Status().Code)
	require.Equal(
		t,
		tracing.Unsigned("request.id", requestIDs[2]).Value,
		observationAttrs(decode[2])["request.id"],
	)
	require.Len(t, decode[2].Events(), 3)
	for i, span := range decoded {
		attrs := observationAttrs(span)
		require.Equal(
			t,
			tracing.Unsigned("peer.session", session).Value,
			attrs["peer.session"],
		)
		require.Equal(
			t,
			tracing.Unsigned("request.id", requestIDs[i]).Value,
			attrs["request.id"],
		)
		require.NotEqual(t, "0", attrs["protocol.session"].AsString())
		require.Equal(t, block.Hash().String(), attrs["block.hash"].AsString())
		require.Equal(
			t,
			i == 0,
			observationAttrs(decode[i])["decode.executed"].AsBool(),
		)
		require.Len(t, decode[i].Events(), 2)
		require.False(t, decode[i].Events()[0].Time.After(span.StartTime()))
	}
	nativeReceives := receives.Snapshot()
	require.Len(t, nativeReceives, 3)
	for i, r := range nativeReceives {
		require.Equal(t, session, r.Session)
		require.Equal(t, requestIDs[i], r.RequestID)
		require.Equal(
			t,
			tracing.Unsigned("receive.id", r.ID).Value,
			observationAttrs(decode[i])["receive.id"],
		)
		require.Equal(t, r.ReceivedAt, decode[i].Events()[0].Time)
		require.False(t, decode[i].Events()[1].Time.Before(r.ReceivedAt))
		require.Equal(t, decode[i].Events()[1].Time, decode[i].StartTime())
	}
	records := writes.Snapshot()
	require.Len(t, records, 3)
	for i, record := range records {
		require.Equal(t, session, record.Metadata.Session)
		require.Equal(t, requestIDs[i], record.Metadata.RequestID)
		require.False(t, record.WriteCompletedAt.IsZero())
		require.False(t, record.Lost)
	}
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteHeaderDecodeStartsAtRawArrival(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	synctest.Test(t, func(t *testing.T) {
		o := newTracingTestOuroboros(t)
		arrival := time.Now()
		err := o.chainsyncClientRollForwardRaw(
			ochainsync.CallbackContext{},
			gledger.BlockTypeConway,
			[]byte{0xff},
			ochainsync.Tip{},
		)
		require.Error(t, err)
		spans := observationSpans(recorder, "block.header.decode")
		require.Len(t, spans, 1)
		require.Equal(t, arrival, spans[0].StartTime())
		require.Equal(t, arrival, spans[0].Events()[0].Time)
		require.Equal(t, codes.Error, spans[0].Status().Code)
	})
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteBodyDecodeRejectsMalformedInput(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	o := newTracingTestOuroboros(t)
	err := o.blockfetchClientBlockRaw(
		blockfetch.CallbackContext{},
		gledger.BlockTypeConway,
		[]byte{0xff},
	)
	require.Error(t, err)
	spans := observationSpans(recorder, "block.body.decode")
	require.Len(t, spans, 1)
	require.Equal(t, codes.Error, spans[0].Status().Code)
	require.Equal(t, spans[0].Events()[0].Time, spans[0].StartTime())
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteServedRangeCountsBlocksAcrossSparseSlots(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	f := newBlockfetchRangeFixtureWithSlots(t, []uint64{1, 100, 1000})
	f.requestRange(t, f.point(0), f.point(2))
	require.Equal(t, []byte{2, 4, 4, 4, 5}, f.readMessageTypes(t, 5))
	testutil.WaitForCondition(t, func() bool {
		return len(observationSpans(recorder, "blockfetch.range.served")) == 1
	}, testutil.AsyncWait, "served range observation")
	rangeSpan := observationSpans(recorder, "blockfetch.range.served")[0]
	attrs := observationAttrs(rangeSpan)
	require.Equal(t, "3", attrs["range.blocks_sent"].AsString())
	require.Equal(t, "complete", attrs["range.outcome"].AsString())
	require.True(t, attrs["range.batch_done"].AsBool())
	require.NotEqual(t, "0", attrs["protocol.session"].AsString())
	bodies := observationSpans(recorder, "block.body.send_call")
	require.Len(t, bodies, 3)
	for i, body := range bodies {
		attrs := observationAttrs(body)
		require.Equal(
			t,
			hex.EncodeToString(f.blocks[i].Hash),
			attrs["block.hash"].AsString(),
		)
		require.Equal(
			t,
			hex.EncodeToString(f.blocks[i].PrevHash),
			attrs["block.parent"].AsString(),
		)
		require.Equal(
			t,
			tracing.Unsigned("block.slot", f.blocks[i].Slot).Value,
			attrs["block.slot"],
		)
	}
}

// Not t.Parallel: installs the process-wide tracing provider and configuration.
func TestCompleteChainsyncSendPointsIncludeAwaitedReplies(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{Complete: true})
	f := newChainsyncServerFixture(t, csmock.ModeNtN)
	blocks, err := fixtures.GenerateAlonzoChain(
		1,
		lcommon.Blake2b256{},
		10,
		1,
		4,
	)
	require.NoError(t, err)
	for _, block := range blocks[:3] {
		require.NoError(
			t,
			f.o.ledgerState.Chain().AddBlock(t.Context(), block, nil),
		)
	}
	point := func(i int) ocommon.Point { return ocommon.NewPoint(blocks[i].SlotNumber(), blocks[i].Hash().Bytes()) }
	publishTestAppliedTip(t, testLedgerState(t, f.o), ochainsync.Tip{Point: point(2), BlockNumber: blocks[2].BlockNumber()})
	f.drainInitialRollback(t, ocommon.NewPointOrigin())
	for range 3 {
		require.NoError(t, f.h.RequestNext())
		require.True(t, f.observe(t).IsRollForward())
	}
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())
	require.NoError(
		t,
		f.o.ledgerState.Chain().AddBlock(t.Context(), blocks[3], nil),
	)
	publishTestAppliedTip(t, testLedgerState(t, f.o), ochainsync.Tip{Point: point(3), BlockNumber: blocks[3].BlockNumber()})
	require.True(t, f.observe(t).IsRollForward())
	require.NoError(t, f.h.RequestNext())
	require.True(t, f.observe(t).IsAwaitReply())
	require.NoError(t, f.o.ledgerState.Chain().Rollback(t.Context(), point(0)))
	require.True(t, f.observe(t).IsRollBackward())
	testutil.WaitForCondition(t, func() bool {
		return len(observationSpans(recorder, "block.header.send_call")) == 4 &&
			len(observationSpans(recorder, "block.rollback.send_call")) == 2
	}, testutil.AsyncWait, "ChainSync send observations")
	for i, span := range observationSpans(recorder, "block.header.send_call") {
		attrs := observationAttrs(span)
		require.Equal(
			t,
			blocks[i].Hash().String(),
			attrs["point.hash"].AsString(),
		)
		require.Equal(
			t,
			blocks[i].Hash().String(),
			attrs["block.hash"].AsString(),
		)
		require.Equal(t, i == 3, attrs["send.after_await"].AsBool())
		require.NotEqual(t, "0", attrs["protocol.session"].AsString())
		if i == 0 {
			require.Equal(
				t,
				blocks[2].Hash().String(),
				attrs["server.tip.hash"].AsString(),
			)
		}
	}
	rolledBack := observationSpans(recorder, "block.rollback.send_call")
	require.Empty(t, observationAttrs(rolledBack[0])["point.hash"].AsString())
	require.Equal(
		t,
		blocks[0].Hash().String(),
		observationAttrs(rolledBack[1])["point.hash"].AsString(),
	)
	require.True(
		t,
		observationAttrs(rolledBack[1])["send.after_await"].AsBool(),
	)
}

func observationSpans(
	recorder *tracetest.SpanRecorder,
	name string,
) []sdktrace.ReadOnlySpan {
	var found []sdktrace.ReadOnlySpan
	for _, span := range recorder.Ended() {
		if span.Name() == name {
			found = append(found, span)
		}
	}
	return found
}

func observationAttrs(
	span sdktrace.ReadOnlySpan,
) map[attribute.Key]attribute.Value {
	attrs := make(map[attribute.Key]attribute.Value)
	for _, attr := range span.Attributes() {
		attrs[attr.Key] = attr.Value
	}
	return attrs
}

// onlySpan returns the attributes of the single ended span, after checking
// its name and that it did not record a failure.
func onlySpan(
	t *testing.T,
	recorder *tracetest.SpanRecorder,
	name string,
) map[attribute.Key]attribute.Value {
	t.Helper()
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	require.Equal(t, name, spans[0].Name())
	require.Equal(t, codes.Unset, spans[0].Status().Code)
	attrs := map[attribute.Key]attribute.Value{}
	for _, kv := range spans[0].Attributes() {
		attrs[kv.Key] = kv.Value
	}
	return attrs
}

func newTracingTestOuroboros(t *testing.T) *Ouroboros {
	t.Helper()
	bus := event.NewEventBus(nil, nil)
	t.Cleanup(bus.Close)
	_, _ = bus.Subscribe(ledger.ChainsyncEventType)
	traceCtx := tracing.WithChainInstance(t.Context(), "preview")
	tracing.SetNearTipFor(traceCtx, true)
	return newOuroboros(OuroborosConfig{
		EventBus:       bus,
		TracingContext: traceCtx,
		ChainsyncIngressEligible: func(ouroboros.ConnectionId) bool {
			return true
		},
	})
}

// Not t.Parallel: installs a recording OpenTelemetry provider, which is a
// process global.
func TestChainsyncClientRollForwardRecordsSpan(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	o := newTracingTestOuroboros(t)
	connID := newTestConnId("127.0.0.1:6000", "1.1.1.1:3001")
	header := newTestBlockHeader(100, 1, 0xaa)
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, header.Hash().Bytes()),
		BlockNumber: 1,
	}

	require.NoError(t, o.chainsyncClientRollForward(
		ochainsync.CallbackContext{ConnectionId: connID},
		0,
		header,
		tip,
	))

	attrs := onlySpan(t, recorder, "block.header_received")
	require.Equal(t, connID.String(), attrs["peer.connection_id"].AsString())
	require.Equal(t, int64(100), attrs["block.slot"].AsInt64())
	require.Equal(t, int64(1), attrs["block.number"].AsInt64())
	require.Equal(
		t,
		"preview",
		attrs["dingo.chain.instance"].AsString(),
	)
	require.Equal(
		t,
		tracing.BlockTraceID(header.Hash().Bytes()),
		recorder.Ended()[0].SpanContext().TraceID(),
	)
}

// Not t.Parallel: installs a recording OpenTelemetry provider, which is a
// process global.
func TestHeaderFromTwoPeersTwoSpansOneTrace(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	header := newTestBlockHeader(100, 1, 0xbb)
	tip := ochainsync.Tip{
		Point:       ocommon.NewPoint(100, header.Hash().Bytes()),
		BlockNumber: 1,
	}
	for _, remote := range []string{"1.1.1.1:3001", "2.2.2.2:3001"} {
		o := newTracingTestOuroboros(t)
		require.NoError(t, o.chainsyncClientRollForward(
			ochainsync.CallbackContext{
				ConnectionId: newTestConnId("127.0.0.1:6000", remote),
			},
			0,
			header,
			tip,
		))
	}

	var peers []string
	for _, span := range recorder.Ended() {
		if span.Name() != "block.header_received" {
			continue
		}
		require.Equal(
			t,
			tracing.BlockTraceID(header.Hash().Bytes()),
			span.SpanContext().TraceID(),
		)
		for _, kv := range span.Attributes() {
			if kv.Key == "peer.connection_id" {
				peers = append(peers, kv.Value.AsString())
			}
		}
	}
	require.Len(t, peers, 2)
	require.NotEqual(t, peers[0], peers[1])
}

// Not t.Parallel: installs a recording OpenTelemetry provider, which is a
// process global.
func TestBlockfetchClientBlockRawRecordsSpan(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	o := newTracingTestOuroboros(t)
	connID := testConnId()
	raw := testutil.BuildDecodableConwayBlockBytes(t, 42, 7)
	block, err := gledger.NewBlockFromCbor(gledger.BlockTypeConway, raw)
	require.NoError(t, err)

	require.NoError(t, o.blockfetchClientBlockRaw(
		blockfetch.CallbackContext{ConnectionId: connID},
		gledger.BlockTypeConway,
		raw,
	))

	attrs := onlySpan(t, recorder, "block.body_received")
	require.Equal(t, connID.String(), attrs["peer.connection_id"].AsString())
	require.Equal(t, int64(42), attrs["block.slot"].AsInt64())
	require.Equal(
		t,
		tracing.BlockTraceID(block.Hash().Bytes()),
		recorder.Ended()[0].SpanContext().TraceID(),
	)
}

// Not t.Parallel: installs a recording OpenTelemetry provider, which is a
// process global.
func TestBlockfetchDecodeFailureRecordsNoBlockSpan(t *testing.T) {
	recorder := testutil.RecordSpans(t)
	testutil.ConfigureBlockTracing(t, tracing.Config{SampleRatio: 1})
	o := newTracingTestOuroboros(t)

	require.Error(t, o.blockfetchClientBlockRaw(
		blockfetch.CallbackContext{ConnectionId: testConnId()},
		gledger.BlockTypeConway,
		[]byte{0xff},
	))

	require.Empty(t, recorder.Ended())
}
