// Copyright 2024 Blink Labs Software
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

package forging

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// traceForgedBlock records a block.forge span in the forged block's trace,
// covering the forge attempt from start until the block was adopted. On a
// network of dingo nodes this is the first span of the block's trace. The
// returned function exports its child phases after publication. The root ends
// before the observer starts, so the exporter can send it while publication
// is still running.
func traceForgedBlock(
	ctx context.Context,
	block ledger.Block,
	slot uint64,
	start, end time.Time,
) func() {
	// Keep one wall-clock origin and convert the recorded monotonic intervals
	// to timestamps. An operating system clock correction cannot reverse them.
	end = start.Add(end.Sub(start))
	_, span := tracing.StartHeader(
		ctx,
		tracing.StageForge,
		"block.forge",
		block,
		trace.WithTimestamp(start),
	)
	if !span.IsRecording() {
		span.End(trace.WithTimestamp(end))
		return func() {}
	}
	span.SetAttributes(tracing.Uint64("forge.slot", slot))
	root := span.SpanContext()
	span.End(trace.WithTimestamp(end))
	if tracing.Complete() {
		return func() {}
	}
	timings, ok := ctx.Value(forgeTraceKey{}).(*forgeTrace)
	if !ok {
		return func() {}
	}
	return func() {
		parents := make([]trace.SpanContext, len(timings.phases))
		for i, phase := range timings.phases {
			if phase.end.IsZero() {
				continue
			}
			parent := root
			if phase.parent >= 0 {
				parent = parents[phase.parent]
			}
			_, child := otel.Tracer(tracing.Name).Start(
				trace.ContextWithSpanContext(ctx, parent), phase.name,
				trace.WithTimestamp(start.Add(phase.start.Sub(start))),
				trace.WithAttributes(phase.attrs...))
			parents[i] = child.SpanContext()
			child.End(trace.WithTimestamp(start.Add(phase.end.Sub(start))))
		}
	}
}

// The block hash is not known until construction finishes. Capture timestamps
// on the forging goroutine, then export them under the sampled block trace
// rather than starting an unrelated trace before selection.
type forgeTraceKey struct{}

type forgePhase struct {
	name       string
	start, end time.Time
	parent     int
	attrs      []attribute.KeyValue
}

type forgeTrace struct {
	phases []forgePhase
	active int
}

func withForgeTrace(
	ctx context.Context,
	start, leaderChecked time.Time,
) context.Context {
	if !tracing.Enabled() {
		return ctx
	}
	if _, ok := ctx.Value(forgeTraceKey{}).(*forgeTrace); ok {
		return ctx
	}
	timings := &forgeTrace{phases: make([]forgePhase, 1, 16), active: -1}
	timings.phases[0] = forgePhase{
		name:  "block.forge.leader_check",
		start: start, end: leaderChecked, parent: -1,
	}
	return context.WithValue(ctx, forgeTraceKey{}, timings)
}

func beginForgePhase(
	ctx context.Context,
	name string,
) func(...attribute.KeyValue) {
	timings, ok := ctx.Value(forgeTraceKey{}).(*forgeTrace)
	if !ok {
		return func(...attribute.KeyValue) {}
	}
	parent := timings.active
	index := len(timings.phases)
	timings.phases = append(timings.phases, forgePhase{
		name: name, start: time.Now(), parent: parent,
	})
	timings.active = index
	ended := false
	return func(attrs ...attribute.KeyValue) {
		if ended {
			return
		}
		ended = true
		timings.phases[index].end = time.Now()
		timings.phases[index].attrs = attrs
		timings.active = parent
	}
}

type forgeAttemptKey struct{}

type forgeAttempt struct {
	span          trace.Span
	start         time.Time
	signedAt      time.Time
	signedCount   uint64
	buildCount    uint64
	leaderChecked bool
	leader        bool
	checkerPanic  bool
	adopted       bool
}

//
//nolint:spancheck // the returned attempt owns the span; callers defer finish
func beginForgeAttempt(
	ctx context.Context,
	start time.Time,
) (context.Context, *forgeAttempt) {
	ctx, span := otel.Tracer(tracing.Name).
		Start(ctx, "block.forge.attempt", trace.WithTimestamp(start))
	span.SetAttributes(
		attribute.String("forge.attempt", span.SpanContext().SpanID().String()),
	)
	a := &forgeAttempt{span: span, start: start}
	ctx = context.WithValue(ctx, forgeAttemptKey{}, a)
	ctx = context.WithValue(ctx, forgeTraceKey{}, &forgeTrace{active: -1})
	return ctx, a
}

func (a *forgeAttempt) finish(ctx context.Context, err error) {
	end := time.Now()
	outcome := "refused"
	switch {
	case a.checkerPanic:
		outcome = "checker_panic"
	case err != nil:
		outcome = "error"
	case a.adopted:
		outcome = "adopted"
	case a.signedCount > 0:
		outcome = "signed_not_adopted"
	case a.leaderChecked && !a.leader:
		outcome = "not_leader"
	}
	a.span.SetAttributes(
		attribute.String("forge.outcome", outcome),
		attribute.Bool("forge.leader_checked", a.leaderChecked),
		attribute.Bool("forge.leader", a.leader),
		tracing.Unsigned("forge.signed_count", a.signedCount),
	)
	exportForgePhases(ctx, a.span.SpanContext(), a.start, end)
	tracing.EndAt(a.span, err, a.start.Add(end.Sub(a.start)))
}

func exportForgePhases(
	ctx context.Context,
	root trace.SpanContext,
	start, end time.Time,
) {
	timings, ok := ctx.Value(forgeTraceKey{}).(*forgeTrace)
	if !ok {
		return
	}
	parents := make([]trace.SpanContext, len(timings.phases))
	for i, phase := range timings.phases {
		parent := root
		if phase.parent >= 0 {
			parent = parents[phase.parent]
		}
		_, span := otel.Tracer(tracing.Name).Start(
			trace.ContextWithSpanContext(ctx, parent), phase.name,
			trace.WithTimestamp(start.Add(phase.start.Sub(start))),
			trace.WithAttributes(phase.attrs...),
		)
		parents[i] = span.SpanContext()
		phaseEnd := phase.end
		if phaseEnd.IsZero() {
			phaseEnd = end
			span.SetAttributes(attribute.Bool("forge.phase.interrupted", true))
		}
		span.End(trace.WithTimestamp(start.Add(phaseEnd.Sub(start))))
	}
}

func forgeAttemptFrom(ctx context.Context) *forgeAttempt {
	a, _ := ctx.Value(forgeAttemptKey{}).(*forgeAttempt)
	return a
}

func recordSignedCandidate(
	ctx context.Context,
	block ledger.Block,
	size int,
	at time.Time,
) {
	a := forgeAttemptFrom(ctx)
	if a == nil {
		return
	}
	hash := block.Hash()
	a.signedCount++
	knownSigningTime := !at.IsZero()
	if !knownSigningTime {
		at = time.Now()
	}
	a.span.SetAttributes(
		attribute.String("block.hash", hex.EncodeToString(hash.Bytes())),
	)
	tracing.ObserveHeader(
		ctx,
		"block.forge.signed",
		block,
		at,
		attribute.String(
			"forge.attempt",
			a.span.SpanContext().SpanID().String(),
		),
		tracing.Unsigned("forge.candidate", a.signedCount),
		attribute.Int("block.size", size),
		attribute.Bool("forge.signing_time_known", knownSigningTime),
	)
}

func recordSignedHeader(
	ctx context.Context,
	header []byte,
	parent []byte,
	slot, number, bodySize uint64,
) trace.Span {
	a := forgeAttemptFrom(ctx)
	if a == nil {
		return nil
	}
	a.signedCount++
	hash := lcommon.Blake2b256Hash(header)
	_, span := tracing.StartBlock(
		ctx,
		tracing.StageForge,
		"block.forge.signed",
		hash.Bytes(),
		nil,
		trace.WithTimestamp(a.signedAt),
	)
	span.SetAttributes(
		attribute.String(
			"forge.attempt",
			a.span.SpanContext().SpanID().String(),
		),
		tracing.Unsigned("forge.candidate", a.signedCount),
		attribute.Bool("forge.signing_time_known", true),
		attribute.String("block.parent", hex.EncodeToString(parent)),
		tracing.Unsigned("block.slot", slot),
		tracing.Unsigned("block.number", number),
		attribute.Int("block.header_size", len(header)),
		tracing.Unsigned("block.body_size", bodySize),
	)
	a.span.SetAttributes(
		attribute.String("block.hash", hex.EncodeToString(hash.Bytes())),
	)
	return span
}

// Publication enqueues diffusion after adoption. Keep it separate so the
// existing block.forge interval still ends at durable acceptance.
func beginForgePublication(
	ctx context.Context,
	block ledger.Block,
	forgeStart time.Time,
) func() {
	_, span := tracing.StartHeader(
		ctx,
		tracing.StageForge,
		"block.forge.publish",
		block,
		trace.WithTimestamp(forgeStart.Add(time.Since(forgeStart))),
	)
	return func() { span.End(trace.WithTimestamp(forgeStart.Add(time.Since(forgeStart)))) }
}
