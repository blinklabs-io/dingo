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
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Snapshot only after connection shutdown. A live snapshot can contend with a
// write and mark that observation lost; export never belongs on a mux thread.
func traceRequestWrites(
	ctx context.Context,
	recorder *muxer.WriteRecorder,
	provider *sdktrace.TracerProvider,
) error {
	records := recorder.Snapshot()
	var incomplete uint64
	var flushErr error
	tracer := provider.Tracer(tracing.Name)
	for i, record := range records {
		meta := record.Metadata
		attrs := make([]attribute.KeyValue, 0, 14)
		attrs = append(attrs,
			attribute.String("peer.connection_id", meta.Connection),
			tracing.Unsigned("peer.session", meta.Session),
			attribute.Int("protocol.id", int(meta.ProtocolID)),
			tracing.Unsigned("request.id", meta.RequestID),
			tracing.Unsigned("write.attempt", uint64(i)+1),
			tracing.Unsigned("request.start.slot", meta.Start.Slot),
			attribute.String(
				"request.start.hash",
				hex.EncodeToString(meta.Start.Hash[:meta.Start.HashLength]),
			),
			tracing.Unsigned("request.end.slot", meta.End.Slot),
			attribute.String(
				"request.end.hash",
				hex.EncodeToString(meta.End.Hash[:meta.End.HashLength]),
			),
			attribute.Int("write.failure", int(record.Failure)),
			attribute.Int("write.first_payload_offset", record.FirstPayloadOffset),
			attribute.Bool("observation.lost", record.Lost),
		)
		attrs = append(attrs, tracing.ChainInstanceAttributes(ctx)...)
		_, span := tracer.Start(ctx, "blockfetch.request.transport",
			trace.WithNewRoot(), trace.WithTimestamp(record.RequestedAt),
			trace.WithAttributes(attrs...),
		)
		for _, event := range []struct {
			name string
			at   time.Time
		}{
			{"enqueue_started", record.EnqueueStartedAt},
			{"dequeued", record.DequeuedAt},
			{"write_started", record.WriteStartedAt},
			{"write_completed", record.WriteCompletedAt},
			{"write_failed", record.FailedAt},
		} {
			if !event.at.IsZero() {
				span.AddEvent(event.name, trace.WithTimestamp(event.at))
			}
		}
		end := record.WriteCompletedAt
		if end.IsZero() {
			end = record.FailedAt
		}
		if end.IsZero() || record.Lost {
			incomplete++
			span.SetAttributes(attribute.Bool("observation.incomplete", true))
		}
		if end.IsZero() {
			end = time.Now()
		}
		span.End(trace.WithTimestamp(end))
		// Producers have stopped, so flushing here avoids overflowing the
		// bounded SDK queue while exporting a long measurement window.
		if (i+1)%512 == 0 {
			if err := provider.ForceFlush(ctx); err != nil && flushErr == nil {
				flushErr = err
			}
		}
	}
	rejected, lost := recorder.Rejected(), recorder.Lost()
	complete := incomplete == 0 && rejected == 0 && lost == 0 && flushErr == nil
	summaryAttrs := make([]attribute.KeyValue, 0, 7)
	summaryAttrs = append(summaryAttrs,
		attribute.Bool("observation.complete", complete),
		attribute.Int("transport.records", len(records)),
		tracing.Unsigned("transport.incomplete", incomplete),
		tracing.Unsigned("transport.rejected", rejected),
		tracing.Unsigned("transport.lost", lost),
	)
	summaryAttrs = append(summaryAttrs, tracing.ChainInstanceAttributes(ctx)...)
	_, summary := tracer.Start(
		ctx,
		"blockfetch.transport.finalize",
		trace.WithNewRoot(),
		trace.WithAttributes(summaryAttrs...),
	)
	summary.End()
	if !complete {
		return errors.Join(flushErr, fmt.Errorf(
			"incomplete transport recording: incomplete=%d rejected=%d lost=%d",
			incomplete, rejected, lost))
	}
	return nil
}
