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
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const finalizationSpan = "observation.finalize"

// Completion adds source-local sequence numbers and reconciles ended spans
// with successful exports. It retains the SDK's nonblocking batch processor;
// saturation invalidates the recording instead of stalling node operations.
type Completion struct {
	origin    time.Time
	source    string
	batch     sdktrace.SpanProcessor
	exporter  *completionExporter
	started   atomic.Uint64
	ended     atomic.Uint64
	exported  atomic.Uint64
	failures  atomic.Uint64
	truncated atomic.Uint64
	finalized atomic.Bool
	invalid   atomic.Uint64
	finish    sync.Once
	finishErr error
}

// NewCompletion wraps exporter using the existing SDK batch processor.
func NewCompletion(
	exporter sdktrace.SpanExporter,
	opts ...sdktrace.BatchSpanProcessorOption,
) *Completion {
	c := &Completion{source: rand.Text(), origin: time.Now()}
	c.exporter = &completionExporter{
		exporter: exporter, completion: c, gate: make(chan struct{}, 1),
	}
	c.batch = sdktrace.NewBatchSpanProcessor(
		c.exporter, opts...,
	)
	return c
}

// OnStart attaches an immutable source and a decimal sequence number.
func (c *Completion) OnStart(ctx context.Context, span sdktrace.ReadWriteSpan) {
	sequence := c.started.Load() + 1
	if span.Name() != finalizationSpan {
		sequence = c.started.Add(1)
	}
	span.SetAttributes(
		attribute.String("observation.source", c.source),
		attribute.String(
			"observation.sequence",
			strconv.FormatUint(sequence, 10),
		),
	)
	c.batch.OnStart(ctx, span)
}

// OnEnd counts spans before the SDK can discard them from a full queue.
func (c *Completion) OnEnd(span sdktrace.ReadOnlySpan) {
	c.countEnd(span)
	c.batch.OnEnd(span)
}

func (c *Completion) countEnd(span sdktrace.ReadOnlySpan) {
	if span.DroppedAttributes() != 0 || span.DroppedEvents() != 0 ||
		span.DroppedLinks() != 0 {
		c.truncated.Add(1)
	}
	if span.Name() != finalizationSpan {
		c.ended.Add(1)
	}
}

// CompleteSpanLimits preserves full identities while retaining the configured
// count limits, whose overflow is detected by Completion.
func CompleteSpanLimits() sdktrace.SpanLimits {
	limits := sdktrace.NewSpanLimits()
	limits.AttributeValueLengthLimit = -1
	return limits
}

// ReplayProcessor batches retained observations on the shutdown caller. Its
// backpressure cannot reach a live protocol callback or the regular processor.
// The main provider retains ownership of the shared exporter shutdown.
func (c *Completion) ReplayProcessor(
	ctx context.Context,
) sdktrace.SpanProcessor {
	return &replayProcessor{completion: c, ctx: ctx}
}

type replayProcessor struct {
	completion *Completion
	ctx        context.Context
	mu         sync.Mutex
	spans      []sdktrace.ReadOnlySpan
	err        error
}

func (p *replayProcessor) OnStart(
	ctx context.Context,
	span sdktrace.ReadWriteSpan,
) {
	p.completion.OnStart(ctx, span)
}

func (p *replayProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	p.completion.countEnd(span)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.spans = append(p.spans, span)
	if len(p.spans) == 512 {
		p.flush(p.ctx)
	}
}

func (p *replayProcessor) flush(ctx context.Context) {
	if len(p.spans) == 0 {
		return
	}
	// The counters retain every failed batch; repeating accumulated causes
	// would make the shutdown error grow with the recording window.
	if err := p.completion.exporter.ExportSpans(ctx, p.spans); err != nil &&
		p.err == nil {
		p.err = err
	}
	clear(p.spans)
	p.spans = p.spans[:0]
}

func (p *replayProcessor) ForceFlush(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flush(ctx)
	return p.err
}

func (p *replayProcessor) Shutdown(ctx context.Context) error {
	return p.ForceFlush(ctx)
}

// ForceFlush forwards to the SDK batch processor.
func (c *Completion) ForceFlush(ctx context.Context) error {
	return c.batch.ForceFlush(ctx)
}

// Shutdown forwards to the SDK batch processor. Node shutdown uses Finalize
// before shutting the provider down so the finalization span can still start.
func (c *Completion) Shutdown(ctx context.Context) error {
	return c.batch.Shutdown(ctx)
}

// Invalidate records a loss or recording failure outside the SDK exporter.
func (c *Completion) Invalidate() {
	c.invalid.Add(1)
}

// Finalize drains spans after their producers stop, exports the final counts,
// and shuts down the provider. A missing finalization record, gaps, a false
// complete attribute or a returned error invalidate a recording.
func (c *Completion) Finalize(
	ctx context.Context,
	provider *sdktrace.TracerProvider,
) error {
	c.finish.Do(func() {
		nativeFailures := incompleteObservations()
		invalid := c.invalid.Add(nativeFailures)
		flushErr := provider.ForceFlush(ctx)
		started, ended := c.started.Load(), c.ended.Load()
		exported, failures := c.exported.Load(), c.failures.Load()
		truncated := c.truncated.Load()
		complete := flushErr == nil && started == ended && ended == exported &&
			failures == 0 && truncated == 0 && invalid == 0
		_, span := provider.Tracer(Name).Start(
			ctx, finalizationSpan, trace.WithNewRoot(),
			trace.WithAttributes(
				attribute.Bool("observation.complete", complete),
				Unsigned("observation.recording_failures", c.invalid.Load()),
				attribute.String(
					"observation.started",
					strconv.FormatUint(started, 10),
				),
				attribute.String(
					"observation.ended",
					strconv.FormatUint(ended, 10),
				),
				attribute.String(
					"observation.exported",
					strconv.FormatUint(exported, 10),
				),
				attribute.String(
					"observation.export_failures",
					strconv.FormatUint(failures, 10),
				),
				attribute.String(
					"observation.truncated",
					strconv.FormatUint(truncated, 10),
				),
			),
		)
		span.End()
		shutdownErr := provider.Shutdown(ctx)
		if !complete || !c.finalized.Load() || c.started.Load() != started ||
			c.ended.Load() != ended ||
			c.exported.Load() != exported ||
			c.failures.Load() != failures ||
			c.truncated.Load() != truncated ||
			c.invalid.Load() != invalid ||
			incompleteObservations() != nativeFailures {
			c.finishErr = fmt.Errorf(
				"incomplete trace recording: started=%d ended=%d exported=%d export_failures=%d truncated=%d",
				c.started.Load(),
				c.ended.Load(),
				c.exported.Load(),
				c.failures.Load(),
				c.truncated.Load(),
			)
		}
		c.finishErr = errors.Join(c.finishErr, flushErr, shutdownErr)
	})
	return c.finishErr
}

type completionExporter struct {
	exporter   sdktrace.SpanExporter
	completion *Completion
	gate       chan struct{}
}

func (e completionExporter) ExportSpans(
	ctx context.Context,
	spans []sdktrace.ReadOnlySpan,
) error {
	// SpanExporter does not require concurrent ExportSpans or Shutdown support.
	select {
	case e.gate <- struct{}{}:
		defer func() { <-e.gate }()
	case <-ctx.Done():
		e.completion.failures.Add(1)
		return ctx.Err()
	}
	clocked := make([]sdktrace.ReadOnlySpan, len(spans))
	for i, span := range spans {
		clocked[i] = clockSpan{ReadOnlySpan: span, origin: e.completion.origin}
	}
	if err := e.exporter.ExportSpans(ctx, clocked); err != nil {
		e.completion.failures.Add(1)
		return err
	}
	var exported uint64
	for _, span := range spans {
		if span.Name() == finalizationSpan {
			e.completion.finalized.Store(true)
		} else {
			exported++
		}
	}
	e.completion.exported.Add(exported)
	return nil
}

func (e completionExporter) Shutdown(ctx context.Context) error {
	select {
	case e.gate <- struct{}{}:
		defer func() { <-e.gate }()
	case <-ctx.Done():
		return ctx.Err()
	}
	return e.exporter.Shutdown(ctx)
}
