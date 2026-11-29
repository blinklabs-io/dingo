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

package tracing

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestCompletionExportsSequencesAndFinalCounts(t *testing.T) {
	t.Parallel()
	exporter := &completionTestExporter{}
	c := NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	for range 3 {
		_, span := provider.Tracer(Name).
			Start(t.Context(), "block.header_received")
		span.End()
	}
	require.NoError(t, provider.ForceFlush(t.Context()))
	spans := exporter.snapshot()
	require.Len(t, spans, 3)
	var source string
	for i, span := range spans {
		attrs := completionAttrs(span.Attributes())
		require.Equal(
			t,
			strconv.Itoa(i+1),
			attrs["observation.sequence"].AsString(),
		)
		if i == 0 {
			source = attrs["observation.source"].AsString()
			require.NotEmpty(t, source)
		}
		require.Equal(t, source, attrs["observation.source"].AsString())
	}
	require.NoError(t, c.Finalize(t.Context(), provider))
	require.True(t, c.finalized.Load())
	require.Equal(t, uint64(3), c.exported.Load())
	spans = exporter.snapshot()
	require.Len(t, spans, 4)
	footer := completionAttrs(spans[3].Attributes())
	require.Equal(t, finalizationSpan, spans[3].Name())
	require.Equal(t, "4", footer["observation.sequence"].AsString())
	require.Equal(t, source, footer["observation.source"].AsString())
	require.True(t, footer["observation.complete"].AsBool())
	for _, name := range []string{"started", "ended", "exported"} {
		require.Equal(t, "3", footer["observation."+name].AsString())
	}
	require.NoError(t, c.Finalize(t.Context(), provider))
	require.Len(t, exporter.snapshot(), 4)
}

func TestCompletionRejectsUnfinishedSpan(t *testing.T) {
	t.Parallel()
	c := NewCompletion(tracetest.NewNoopExporter())
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	_, span := provider.Tracer(Name).Start(t.Context(), "block.forge.attempt")
	require.ErrorContains(
		t,
		c.Finalize(t.Context(), provider),
		"started=1 ended=0",
	)
	span.End()
}

func TestCompletionRejectsTruncatedAttributes(t *testing.T) {
	t.Parallel()
	c := NewCompletion(tracetest.NewNoopExporter())
	limits := sdktrace.NewSpanLimits()
	limits.AttributeCountLimit = 1
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(c), sdktrace.WithRawSpanLimits(limits),
	)
	_, span := provider.Tracer(Name).Start(t.Context(), "block.apply",
		trace.WithAttributes(attribute.String("block.hash", "hash")))
	span.End()
	require.ErrorContains(t, c.Finalize(t.Context(), provider), "truncated=2")
}

type completionTestExporter struct {
	entered   chan struct{}
	release   chan struct{}
	fail      bool
	mu        sync.Mutex
	spans     []sdktrace.ReadOnlySpan
	shutdowns atomic.Uint64
}

func (e *completionTestExporter) ExportSpans(
	ctx context.Context,
	spans []sdktrace.ReadOnlySpan,
) error {
	if e.entered != nil {
		select {
		case e.entered <- struct{}{}:
		default:
		}
		select {
		case <-e.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if e.fail {
		return errors.New("export failed")
	}
	e.mu.Lock()
	e.spans = append(e.spans, spans...)
	e.mu.Unlock()
	return nil
}

func (e *completionTestExporter) snapshot() []sdktrace.ReadOnlySpan {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]sdktrace.ReadOnlySpan(nil), e.spans...)
}

func TestCompletionRejectsInvalidatedRecording(t *testing.T) {
	t.Parallel()
	exporter := &completionTestExporter{}
	c := NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	c.Invalidate()
	require.ErrorContains(
		t,
		c.Finalize(t.Context(), provider),
		"incomplete trace recording",
	)
	spans := exporter.snapshot()
	require.Len(t, spans, 1)
	attrs := completionAttrs(spans[0].Attributes())
	require.Equal(t, attribute.BoolValue(false), attrs["observation.complete"])
	require.Equal(t, "1", attrs["observation.recording_failures"].AsString())
}

func (e *completionTestExporter) Shutdown(context.Context) error {
	e.shutdowns.Add(1)
	return nil
}

func TestCompletionReplayBatchesAndPreservesExporterOwnership(t *testing.T) {
	t.Parallel()
	exporter := &completionTestExporter{}
	c := NewCompletion(exporter, sdktrace.WithMaxQueueSize(1))
	main := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	replay := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(c.ReplayProcessor(t.Context())),
	)
	for range 1025 {
		_, span := replay.Tracer(Name).Start(t.Context(), "native-record")
		span.End()
	}
	require.NoError(t, replay.Shutdown(t.Context()))
	require.Zero(t, exporter.shutdowns.Load())
	require.NoError(t, c.Finalize(t.Context(), main))
	require.Equal(t, uint64(1), exporter.shutdowns.Load())
	spans := exporter.snapshot()
	require.Len(t, spans, 1026)
	for i, span := range spans {
		attrs := completionAttrs(span.Attributes())
		require.Equal(
			t,
			strconv.Itoa(i+1),
			attrs["observation.sequence"].AsString(),
		)
	}
}

func TestCompletionReplayCancellationWhileLiveExporterIsBlocked(t *testing.T) {
	t.Parallel()
	exporter := &completionTestExporter{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	c := NewCompletion(exporter, sdktrace.WithMaxExportBatchSize(1))
	main := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	t.Cleanup(
		func() { close(exporter.release); _ = main.Shutdown(context.Background()) },
	)
	_, live := main.Tracer(Name).Start(t.Context(), "live")
	live.End()
	select {
	case <-exporter.entered:
	case <-time.After(time.Second):
		t.Fatal("export did not start")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	processor := c.ReplayProcessor(ctx)
	replay := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(processor))
	t.Cleanup(func() { _ = replay.Shutdown(context.Background()) })
	_, native := replay.Tracer(Name).Start(ctx, "native")
	native.End()
	cancel()
	require.ErrorIs(t, processor.ForceFlush(ctx), context.Canceled)
	require.Equal(t, uint64(1), c.failures.Load())
	// A live producer must still finish while the shared exporter is blocked.
	_, next := main.Tracer(Name).Start(t.Context(), "live-after-replay")
	next.End()
	require.Equal(t, uint64(3), c.ended.Load())
}

func TestCompletionRejectsExporterFailure(t *testing.T) {
	t.Parallel()
	c := NewCompletion(&completionTestExporter{fail: true})
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	_, span := provider.Tracer(Name).Start(t.Context(), "block.body_received")
	span.End()
	require.ErrorContains(
		t,
		c.Finalize(t.Context(), provider),
		"export_failures=",
	)
	require.False(t, c.finalized.Load())
	require.Positive(t, c.failures.Load())
}

func TestCompletionRejectsQueueLossWithoutBlockingProducer(t *testing.T) {
	t.Parallel()
	exporter := &completionTestExporter{
		entered: make(chan struct{}, 1), release: make(chan struct{}),
	}
	c := NewCompletion(exporter,
		sdktrace.WithMaxQueueSize(1), sdktrace.WithMaxExportBatchSize(1))
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(c))
	_, first := provider.Tracer(Name).Start(t.Context(), "first")
	first.End()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	select {
	case <-exporter.entered:
	case <-ctx.Done():
		t.Fatal("exporter did not start")
	}
	// The worker is in ExportSpans, so exactly one more span can enter its
	// queue. Ending the next span must return while that worker is blocked.
	for _, name := range []string{"queued", "lost"} {
		_, span := provider.Tracer(Name).Start(t.Context(), name)
		span.End()
	}
	close(exporter.release)
	require.ErrorContains(
		t,
		c.Finalize(t.Context(), provider),
		"ended=3 exported=2",
	)
	require.True(t, c.finalized.Load())
}

func completionAttrs(attrs []attribute.KeyValue) map[string]attribute.Value {
	ret := make(map[string]attribute.Value, len(attrs))
	for _, attr := range attrs {
		ret[string(attr.Key)] = attr.Value
	}
	return ret
}
