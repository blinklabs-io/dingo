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
	"errors"
	"time"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/dingo/mempool"
	sdkchain "github.com/blinklabs-io/dingo/sdk/chain"
	gouroboros "github.com/blinklabs-io/gouroboros"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	"github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/blinklabs-io/gouroboros/protocol/txsubmission"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func beginTxReply(
	ctx context.Context,
	session uint64,
	connection gouroboros.ConnectionId,
	requested []txsubmission.TxId,
) (uint64, trace.Span) {
	if !tracing.Complete() {
		return 0, nil
	}
	ids := make([]string, len(requested))
	eras := make([]int64, len(requested))
	for i, tx := range requested {
		ids[i] = hex.EncodeToString(tx.TxId[:])
		eras[i] = int64(tx.EraId)
	}
	id := tracing.NextOperation()
	_, span := tracing.Start(ctx, "tx.reply",
		tracing.Unsigned("tx.reply_group", id),
		tracing.Unsigned("protocol.session", session),
		attribute.String("peer.connection_id", connection.String()),
		attribute.Int("tx.reply.requested", len(requested)),
		attribute.StringSlice("tx.reply.requested_ids", ids),
		attribute.Int64Slice("tx.reply.requested_eras", eras),
	)
	return id, span
}

func endTxReply(
	span trace.Span,
	received, validated int,
	outcome string,
	err error,
) {
	if span == nil {
		return
	}
	span.SetAttributes(attribute.Int("tx.reply.received", received),
		attribute.Int("tx.reply.validated", validated),
		attribute.String("tx.reply.outcome", outcome))
	tracing.End(span, err)
}

func finishTxAdmission(submission *tracing.AdmissionSubmission, err error) {
	outcome := ""
	switch {
	case errors.Is(err, context.Canceled),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, errTxsubmissionAdmissionStopped):
		outcome = "cancelled"
	case errors.Is(err, errTxsubmissionMempoolUnavailable),
		errors.Is(err, errLocalTxSubmissionMempoolUnavailable),
		errors.Is(err, mempool.ErrMempoolStopped):
		outcome = "infrastructure"
	}
	submission.Finish(outcome)
}

func (o *Ouroboros) admitObservedTx(ctx context.Context, tx sdkchain.Tx) error {
	ctx, call := tracing.BeginAdmissionCall(ctx)
	if isNilInterface(o.chainMempool) {
		call.Finish("infrastructure", errTxsubmissionMempoolUnavailable)
		return errTxsubmissionMempoolUnavailable
	}
	err := o.chainMempool.AddTx(ctx, tx)
	if call != nil {
		outcome := ""
		switch {
		case errors.Is(err, context.Canceled),
			errors.Is(err, context.DeadlineExceeded):
			outcome = "cancelled"
		case errors.Is(err, mempool.ErrPendingStateMoved):
			outcome = "transient"
		case errors.Is(err, mempool.ErrTransactionAlreadyApplied):
			outcome = "already_applied"
		case errors.Is(err, mempool.ErrInputResolution),
			errors.Is(err, mempool.ErrMempoolStopped),
			errors.Is(err, mempool.ErrNilValidator),
			errors.Is(err, mempool.ErrAppliedLookup):
			outcome = "infrastructure"
		default:
			if _, full := errors.AsType[*mempool.MempoolFullError](err); full {
				outcome = "capacity"
			}
		}
		call.Finish(outcome, err)
	}
	return err
}

func startChainsyncSend(
	traceCtx context.Context,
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
		traceCtx,
		tracing.StageHeaderReceived,
		name,
		point.Hash,
		nil,
		trace.WithAttributes(
			attribute.String("peer.connection_id", ctx.ConnectionId.String()),
			tracing.Unsigned(
				"protocol.session",
				// The callback context owns the protocol session; traceCtx owns
				// the node attribution carried by the span.
				tracing.ProtocolSession(ctx.Context()), //nolint:contextcheck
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
	traceCtx context.Context,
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
			// The callback context owns the protocol session; traceCtx owns
			// the node attribution carried by the span.
			tracing.ProtocolSession(ctx.Context()), //nolint:contextcheck
		),
		tracing.Unsigned("range.start.slot", start.Slot),
		attribute.String("range.start.hash", hex.EncodeToString(start.Hash)),
		tracing.Unsigned("range.end.slot", end.Slot),
		attribute.String("range.end.hash", hex.EncodeToString(end.Hash)),
	)
	spanCtx, span := tracing.Start(
		traceCtx,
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
