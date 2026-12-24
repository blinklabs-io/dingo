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
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/muxer"
	"github.com/blinklabs-io/gouroboros/protocol/blockfetch"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Connection shutdown must join the protocol writers before their snapshots
// are copied; exporter backpressure belongs only on this finalization path.
func traceBodyReceives(
	ctx context.Context,
	recorder *blockfetch.ReceiveRecorder,
	provider *sdktrace.TracerProvider,
) error {
	records := recorder.Snapshot()
	tracer := provider.Tracer(tracing.Name)
	var incomplete, unhandled, failures, frames uint64
	var flushErr error
	for i, record := range records {
		name := "blockfetch.body.transport"
		if record.MessageType == blockfetch.MessageTypeCompressedBlocks {
			name = "blockfetch.frame.transport"
			frames++
		}
		outcome := "completed"
		end := record.CompletedAt
		missing := record.ReceivedAt.IsZero() || record.Lost
		if record.HandlingStartedAt.IsZero() && record.CompletedAt.IsZero() {
			outcome = "abandoned_before_handler"
			unhandled++
			// This container span describes only the receipt point. It supplies no
			// terminal event or invented handling duration for an unhandled message.
			end = record.ReceivedAt
		} else if record.CompletedAt.IsZero() {
			missing = true
			outcome = "unfinished"
			end = record.HandlingStartedAt
		}
		if record.Failure != blockfetch.ReceiveFailureNone {
			failures++
			outcome = "rejected"
			if record.Failure == blockfetch.ReceiveFailureInterrupted {
				outcome = "interrupted"
			}
		}
		if missing {
			incomplete++
		}
		attrs := []attribute.KeyValue{
			attribute.String("peer.connection_id", record.Connection),
			tracing.Unsigned("peer.session", record.Session),
			attribute.Int("protocol.id", int(blockfetch.ProtocolId)),
			tracing.Unsigned("receive.id", record.ID),
			tracing.Unsigned("receive.frame_id", record.FrameID),
			tracing.Unsigned("receive.frame_index", record.FrameIndex),
			tracing.Unsigned("receive.frame.blocks", record.FrameBlocks),
			attribute.Bool("receive.frame.complete", record.FrameComplete),
			attribute.Int("receive.message_type", int(record.MessageType)),
			attribute.Int("receive.encoded_size", record.EncodedBytes),
			attribute.String(
				"receive.encoded_sha256",
				hex.EncodeToString(record.EncodedHash[:]),
			),
			attribute.Int("block.size", record.BlockBytes),
			tracing.Unsigned("block.type", uint64(record.BlockType)),
			attribute.Bool("receive.has_block_type", record.HasBlockType),
			attribute.Bool("receive.has_point", record.HasPoint),
			tracing.Unsigned("request.id", record.RequestID),
			tracing.Unsigned("request.block_index", record.RangeIndex),
			attribute.Bool("receive.decode_succeeded", record.DecodeSucceeded),
			attribute.Bool("receive.raw_fallback", record.RawFallback),
			attribute.Bool("receive.pipeline", record.Pipeline),
			attribute.Int("receive.failure", int(record.Failure)),
			attribute.String("receive.outcome", outcome),
			attribute.Bool("observation.lost", record.Lost),
			attribute.Bool("observation.incomplete", missing),
		}
		attrs = append(
			attrs,
			receivePointAttributes("request.start", record.Start)...)
		attrs = append(
			attrs,
			receivePointAttributes("request.end", record.End)...)
		if record.HasPoint {
			attrs = append(
				attrs,
				receivePointAttributes("block", record.Point)...)
			attrs = append(
				attrs,
				attribute.String(
					"block.parent",
					hex.EncodeToString(record.ParentHash[:]),
				),
			)
		}
		attrs = append(attrs, tracing.ChainInstanceAttributes(ctx)...)
		_, span := tracer.Start(
			ctx,
			name,
			trace.WithNewRoot(),
			trace.WithTimestamp(record.ReceivedAt),
			trace.WithAttributes(attrs...),
		)
		for _, event := range []struct {
			name string
			at   time.Time
		}{
			{"received", record.ReceivedAt},
			{"handling_started", record.HandlingStartedAt},
			{"wrapper_started", record.WrapperStartedAt},
			{"wrapper_completed", record.WrapperCompletedAt},
			{"decode_started", record.DecodeStartedAt},
			{"decode_completed", record.DecodeCompletedAt},
			{"range_correlated", record.CorrelatedAt},
			{"callback_started", record.CallbackStartedAt},
			{"callback_completed", record.CallbackCompletedAt},
			{"handler_completed", record.CompletedAt},
		} {
			if !event.at.IsZero() {
				span.AddEvent(event.name, trace.WithTimestamp(event.at))
			}
		}
		span.End(trace.WithTimestamp(end))
		if (i+1)%512 == 0 {
			if err := provider.ForceFlush(ctx); err != nil && flushErr == nil {
				flushErr = err
			}
		}
	}
	rejected, lost := recorder.Rejected(), recorder.Lost()
	complete := incomplete == 0 && rejected == 0 && lost == 0 && flushErr == nil
	summaryAttrs := make([]attribute.KeyValue, 0, 9)
	summaryAttrs = append(summaryAttrs,
		attribute.Bool("observation.complete", complete),
		attribute.Int("receive.records", len(records)),
		tracing.Unsigned("receive.frames", frames),
		tracing.Unsigned("receive.unhandled", unhandled),
		tracing.Unsigned("receive.failures", failures),
		tracing.Unsigned("receive.incomplete", incomplete),
		tracing.Unsigned("receive.rejected", rejected),
		tracing.Unsigned("receive.lost", lost),
	)
	summaryAttrs = append(summaryAttrs, tracing.ChainInstanceAttributes(ctx)...)
	_, summary := tracer.Start(
		ctx,
		"blockfetch.receive.finalize",
		trace.WithNewRoot(),
		trace.WithAttributes(summaryAttrs...),
	)
	summary.End()
	if !complete {
		return errors.Join(
			flushErr,
			fmt.Errorf(
				"incomplete receive recording: incomplete=%d rejected=%d lost=%d",
				incomplete,
				rejected,
				lost,
			),
		)
	}
	return nil
}

func receivePointAttributes(
	prefix string,
	point muxer.WritePoint,
) []attribute.KeyValue {
	return []attribute.KeyValue{
		tracing.Unsigned(prefix+".slot", point.Slot),
		attribute.String(
			prefix+".hash",
			hex.EncodeToString(point.Hash[:point.HashLength]),
		),
	}
}
