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

// Package tracing starts spans on the process-wide OpenTelemetry tracer
// provider. With no provider installed the spans are no-ops.
package tracing

import (
	"context"
	"math"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Name is the instrumentation scope of every span the node starts.
const Name = "dingo"

type chainInstanceContextKey struct{}

type chainInstanceContext struct {
	name    string
	nearTip atomic.Bool
}

var unscopedNearTip atomic.Bool

// WithChainInstance attaches the node instance name to spans started from ctx.
func WithChainInstance(ctx context.Context, name string) context.Context {
	if name == "" {
		return ctx
	}
	return context.WithValue(
		ctx,
		chainInstanceContextKey{},
		&chainInstanceContext{name: name},
	)
}

func chainInstanceAttribute(ctx context.Context) []attribute.KeyValue {
	chain, _ := ctx.Value(chainInstanceContextKey{}).(*chainInstanceContext)
	if chain == nil || chain.name == "" {
		return nil
	}
	return []attribute.KeyValue{
		attribute.String("dingo.chain.instance", chain.name),
	}
}

// ChainInstanceAttributes returns the node attribution carried by ctx for
// spans started through a non-global tracer provider, such as final replay.
func ChainInstanceAttributes(ctx context.Context) []attribute.KeyValue {
	return chainInstanceAttribute(ctx)
}

// SetNearTip records near-tip state for tracing work without a node lifecycle
// context, such as package-level tools and tests.
func SetNearTip(near bool) {
	unscopedNearTip.Store(near)
}

// SetNearTipFor records whether the node represented by ctx is near its
// upstream tip. Each named node carries independent state in its lifecycle
// context.
func SetNearTipFor(ctx context.Context, near bool) {
	chain, _ := ctx.Value(chainInstanceContextKey{}).(*chainInstanceContext)
	if chain != nil {
		chain.nearTip.Store(near)
		return
	}
	unscopedNearTip.Store(near)
}

// NearTip reports near-tip state for tracing work without a node lifecycle
// context.
func NearTip() bool {
	return unscopedNearTip.Load()
}

// NearTipFor reports whether the node represented by ctx is near its upstream
// tip. Unscoped callers share the standalone near-tip state.
func NearTipFor(ctx context.Context) bool {
	chain, _ := ctx.Value(chainInstanceContextKey{}).(*chainInstanceContext)
	if chain != nil {
		return chain.nearTip.Load()
	}
	return unscopedNearTip.Load()
}

// Start starts a span named name as a child of any span in ctx.
func Start(
	ctx context.Context,
	name string,
	attrs ...attribute.KeyValue,
) (context.Context, trace.Span) {
	attrs = append(attrs, chainInstanceAttribute(ctx)...)
	//nolint:spancheck // the caller ends the returned span
	return otel.Tracer(Name).Start(
		ctx,
		name,
		trace.WithAttributes(attrs...),
	)
}

// StartAt starts a span at a previously captured native boundary.
func StartAt(
	ctx context.Context,
	name string,
	at time.Time,
	attrs ...attribute.KeyValue,
) (context.Context, trace.Span) {
	attrs = append(attrs, chainInstanceAttribute(ctx)...)
	//nolint:spancheck // the caller ends the returned span
	return otel.Tracer(Name).Start(
		ctx,
		name,
		trace.WithTimestamp(at),
		trace.WithAttributes(attrs...),
	)
}

// StartWithOptions starts a span while preserving node attribution alongside
// caller-supplied span options.
func StartWithOptions(
	ctx context.Context,
	name string,
	opts ...trace.SpanStartOption,
) (context.Context, trace.Span) {
	attrs := chainInstanceAttribute(ctx)
	if len(attrs) > 0 {
		opts = append(opts, trace.WithAttributes(attrs...))
	}
	//nolint:spancheck // the caller ends the returned span
	return otel.Tracer(Name).Start(ctx, name, opts...)
}

// End ends span, marking it failed when err is non-nil.
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// EndAt ends a span at the captured boundary, excluding observation export work.
func EndAt(span trace.Span, err error, at time.Time) {
	if err != nil {
		span.RecordError(err, trace.WithTimestamp(at))
		span.SetStatus(codes.Error, err.Error())
	}
	span.End(trace.WithTimestamp(at))
}

// Uint64 is attribute.Int64 for an unsigned value. A value above the int64
// limit is recorded as that limit, so a corrupt slot or number read back
// from storage never wraps to a negative attribute.
func Uint64(key string, v uint64) attribute.KeyValue {
	if v > math.MaxInt64 {
		return attribute.Int64(key, math.MaxInt64)
	}
	return attribute.Int64(key, int64(v))
}
