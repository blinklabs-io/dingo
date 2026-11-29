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
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func startChainsyncSend(
	ctx chainsync.CallbackContext,
	point ocommon.Point,
	block *models.Block,
	tip chainsync.Tip,
	awaited bool,
) trace.Span {
	if !tracing.Complete() {
		return nil
	}
	name := "block.header.send_call"
	if block == nil {
		name = "block.rollback.send_call"
	}
	_, span := tracing.StartBlock(
		context.Background(),
		tracing.StageHeaderReceived,
		name,
		point.Hash,
		nil,
		trace.WithAttributes(
			attribute.String("peer.connection_id", ctx.ConnectionId.String()),
			tracing.Unsigned(
				"protocol.session",
				tracing.ProtocolSession(ctx.Context()),
			),
			attribute.Bool("send.after_await", awaited),
			tracing.Unsigned("point.slot", point.Slot),
			attribute.String("point.hash", hex.EncodeToString(point.Hash)),
			tracing.Unsigned("server.tip.slot", tip.Point.Slot),
			tracing.Unsigned("server.tip.number", tip.BlockNumber),
			attribute.String(
				"server.tip.hash",
				hex.EncodeToString(tip.Point.Hash),
			),
		),
	)
	if block != nil {
		span.SetAttributes(
			tracing.Unsigned("block.number", block.Number),
			attribute.String(
				"block.parent",
				hex.EncodeToString(block.PrevHash),
			),
		)
	}
	return span
}

func endSend(span trace.Span, err error) {
	if span != nil {
		tracing.End(span, err)
	}
}

type servedRangeObservation struct {
	ctx       context.Context
	span      trace.Span
	attrs     []attribute.KeyValue
	handedOff bool
	sent      uint64
	reached   bool
	batchDone bool
	outcome   string
}

func observeServedRange(
	ctx blockfetch.CallbackContext,
	start, end ocommon.Point,
) *servedRangeObservation {
	if !tracing.Complete() {
		return nil
	}
	attrs := make([]attribute.KeyValue, 0, 7)
	attrs = append(
		attrs,
		attribute.String("peer.connection_id", ctx.ConnectionId.String()),
		tracing.Unsigned(
			"protocol.session",
			tracing.ProtocolSession(ctx.Context()),
		),
		tracing.Unsigned("range.start.slot", start.Slot),
		attribute.String("range.start.hash", hex.EncodeToString(start.Hash)),
		tracing.Unsigned("range.end.slot", end.Slot),
		attribute.String("range.end.hash", hex.EncodeToString(end.Hash)),
	)
	spanCtx, span := tracing.Start(
		context.Background(),
		"blockfetch.range.served",
		attrs...)
	attrs = append(
		attrs,
		attribute.String("range.id", span.SpanContext().SpanID().String()),
	)
	span.SetAttributes(attrs[len(attrs)-1])
	return &servedRangeObservation{ctx: spanCtx, span: span, attrs: attrs}
}

func (r *servedRangeObservation) finish(err error) {
	end := time.Now()
	outcome := r.outcome
	if outcome == "" {
		switch {
		case err != nil:
			outcome = "error"
		case !r.handedOff:
			outcome = "no_batch"
		case !r.reached:
			outcome = "partial"
		default:
			outcome = "complete"
		}
	}
	r.span.SetAttributes(
		tracing.Unsigned("range.blocks_sent", r.sent),
		attribute.Bool("range.reached_end", r.reached),
		attribute.Bool("range.batch_done", r.batchDone),
		attribute.String("range.outcome", outcome),
	)
	tracing.EndAt(r.span, err, end)
}

func (r *servedRangeObservation) beginBody(block models.Block) trace.Span {
	_, span := tracing.StartBlock(
		r.ctx,
		tracing.StageBodyReceived,
		"block.body.send_call",
		block.Hash,
		nil,
		trace.WithAttributes(r.attrs...),
	)
	span.SetAttributes(
		tracing.Unsigned("block.slot", block.Slot),
		tracing.Unsigned("block.number", block.Number),
		attribute.String("block.parent", hex.EncodeToString(block.PrevHash)),
		attribute.Int("block.size", len(block.Cbor)),
		tracing.Unsigned("range.block_index", r.sent),
	)
	return span
}
