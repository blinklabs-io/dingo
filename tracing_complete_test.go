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
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/blinklabs-io/gouroboros/muxer"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/exporters/autoexport"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type recordingCompleteExporter struct {
	entered chan int
	release chan struct{}
	mu      sync.Mutex
	spans   []sdktrace.ReadOnlySpan
	failure error
}

func (e *recordingCompleteExporter) ExportSpans(
	ctx context.Context,
	spans []sdktrace.ReadOnlySpan,
) error {
	select {
	case e.entered <- len(spans):
	default:
	}
	select {
	case <-e.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	if e.failure != nil {
		return e.failure
	}
	e.mu.Lock()
	e.spans = append(e.spans, spans...)
	e.mu.Unlock()
	return nil
}

func (*recordingCompleteExporter) Shutdown(context.Context) error { return nil }

func completeExporterForTest(t *testing.T) *recordingCompleteExporter {
	t.Helper()
	e := &recordingCompleteExporter{
		entered: make(chan int, 1),
		release: make(chan struct{}),
	}
	name := strings.ToLower(rand.Text())
	autoexport.RegisterSpanExporter(
		name,
		func(context.Context) (sdktrace.SpanExporter, error) { return e, nil },
	)
	t.Setenv("OTEL_TRACES_EXPORTER", name)
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		otel.SetTextMapPropagator(propagator)
		tracing.Disable()
	})
	return e
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestCompleteReplayErrorReportDoesNotGrowWithBatches(t *testing.T) {
	failure := errors.New("native-export-sentinel")
	var reports []int
	for _, count := range []int{1025, 8193} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			e := completeExporterForTest(t)
			e.failure = failure
			close(e.release)
			n := &Node{
				config: NewConfig(
					WithTracingComplete(true),
					WithTracingTransportCapacity(count),
				),
			}
			require.NoError(t, n.setupTracing(t.Context()))
			for range count {
				n.requestWriteRecorder.Begin(muxer.WriteMetadata{ProtocolID: 3}).
					Fail(muxer.WriteFailureCanceled)
			}
			err := n.shutdownFuncs[0](t.Context())
			require.ErrorIs(t, err, failure)
			reports = append(
				reports,
				strings.Count(err.Error(), failure.Error()),
			)
		})
	}
	require.Len(t, reports, 2)
	require.Positive(t, reports[0])
	require.Equal(
		t,
		reports[0],
		reports[1],
		"the same exporter failure must not be repeated for every retained batch",
	)
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestStandaloneCompleteTracingStopIsIdempotent(t *testing.T) {
	for _, name := range []string{"one footer set", "preserve next owner"} {
		t.Run(name, func(t *testing.T) {
			e := completeExporterForTest(t)
			close(e.release)
			stop, err := SetupStandaloneTracing(
				t.Context(),
				NewConfig(
					WithTracingComplete(true),
					WithTracingTransportCapacity(1),
				),
			)
			require.NoError(t, err)
			require.NoError(t, stop(t.Context()))
			count := len(e.spans)
			if name == "preserve next owner" {
				next := sdktrace.NewTracerProvider()
				t.Cleanup(func() { _ = next.Shutdown(context.Background()) })
				otel.SetTracerProvider(next)
				tracing.Configure(tracing.Config{Complete: true})
				require.NoError(t, stop(t.Context()))
				require.Same(t, next, otel.GetTracerProvider())
				require.True(t, tracing.Complete())
			} else {
				require.NoError(t, stop(t.Context()))
				require.Len(t, e.spans, count)
			}
		})
	}
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestCompleteTracingRejectsNoOutput(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	previous, propagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		otel.SetTracerProvider(previous)
		otel.SetTextMapPropagator(propagator)
		tracing.Disable()
	})
	stop, err := SetupStandaloneTracing(
		t.Context(),
		NewConfig(WithTracingComplete(true), WithTracingTransportCapacity(1)),
	)
	if stop != nil {
		t.Cleanup(func() { _ = stop(t.Context()) })
	}
	require.Error(t, err)
	ordinary, err := SetupStandaloneTracing(
		t.Context(),
		NewConfig(WithTracing(true)),
	)
	require.NoError(t, err)
	require.NoError(t, ordinary(t.Context()))
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestFailedTracingSetupPreservesPropagator(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "invalid-complete-exporter")
	previous := otel.GetTextMapPropagator()
	t.Cleanup(func() { otel.SetTextMapPropagator(previous) })
	want := propagation.Baggage{}
	otel.SetTextMapPropagator(want)
	_, err := SetupStandaloneTracing(
		t.Context(),
		NewConfig(WithTracingComplete(true), WithTracingTransportCapacity(1)),
	)
	require.Error(t, err)
	require.Equal(t, want, otel.GetTextMapPropagator())
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestCompleteTracingPreservesHashAttributes(t *testing.T) {
	e := completeExporterForTest(t)
	close(e.release)
	t.Setenv("OTEL_SPAN_ATTRIBUTE_VALUE_LENGTH_LIMIT", "32")
	n := &Node{
		config: NewConfig(
			WithTracingComplete(true),
			WithTracingTransportCapacity(1),
		),
	}
	require.NoError(t, n.setupTracing(t.Context()))
	recorder := tracetest.NewSpanRecorder()
	otel.GetTracerProvider().(*sdktrace.TracerProvider).RegisterSpanProcessor(
		recorder,
	)
	hash := strings.Repeat("ab", 32)
	_, span := tracing.Start(
		t.Context(),
		"full-hash",
		attribute.String("block.hash", hash),
	)
	span.End()
	for _, stop := range n.shutdownFuncs {
		require.NoError(t, stop(t.Context()))
	}
	attrs := map[attribute.Key]attribute.Value{}
	for _, attr := range recorder.Ended()[0].Attributes() {
		attrs[attr.Key] = attr.Value
	}
	require.Equal(t, hash, attrs["block.hash"].AsString())
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestCompleteNativeReplaySurvivesSmallLiveQueue(t *testing.T) {
	const records = 130
	e := completeExporterForTest(t)
	var release sync.Once
	t.Cleanup(func() { release.Do(func() { close(e.release) }) })
	t.Setenv("OTEL_BSP_MAX_QUEUE_SIZE", "1")
	t.Setenv("OTEL_BSP_MAX_EXPORT_BATCH_SIZE", "1")
	n := &Node{
		config: NewConfig(
			WithTracingComplete(true),
			WithTracingTransportCapacity(records),
		),
	}
	require.NoError(t, n.setupTracing(t.Context()))
	recorder := tracetest.NewSpanRecorder()
	otel.GetTracerProvider().(*sdktrace.TracerProvider).RegisterSpanProcessor(
		recorder,
	)
	for range records {
		attempt := n.requestWriteRecorder.Begin(
			muxer.WriteMetadata{ProtocolID: 3},
		)
		require.NotNil(t, attempt)
		attempt.Fail(muxer.WriteFailureCanceled)
	}
	done := make(chan error, 1)
	go func() { done <- n.shutdownFuncs[0](t.Context()) }()
	batch := testutil.RequireReceive(
		t,
		e.entered,
		testutil.AsyncWait,
		"native export",
	)
	if batch < records {
		testutil.WaitForCondition(
			t,
			func() bool { return len(recorder.Ended()) >= records },
			testutil.AsyncWait,
			"native spans ended",
		)
	}
	release.Do(func() { close(e.release) })
	require.NoError(
		t,
		testutil.RequireReceive(
			t,
			done,
			testutil.AsyncWait,
			"complete shutdown",
		),
	)
	var attempts []string
	for _, span := range e.spans {
		if span.Name() != "blockfetch.request.transport" {
			continue
		}
		for _, attr := range span.Attributes() {
			if attr.Key == "write.attempt" {
				attempts = append(attempts, attr.Value.AsString())
			}
		}
	}
	require.Len(t, attempts, records)
	require.Equal(t, "1", attempts[0])
	require.Equal(t, "130", attempts[records-1])
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestProcessCompleteTracingReplaysEveryNamedNode(t *testing.T) {
	e := completeExporterForTest(t)
	close(e.release)
	process := NewProcessTracing()
	owner := &Node{config: NewConfig(
		WithTracingComplete(true),
		WithTracingTransportCapacity(2),
		WithChainInstanceName("preview"),
		WithProcessTracing(process, true),
	)}
	peer := &Node{config: NewConfig(
		WithTracingComplete(true),
		WithTracingTransportCapacity(2),
		WithChainInstanceName("mainnet"),
		WithProcessTracing(process, false),
	)}
	require.NoError(t, owner.setupTracing(t.Context()))
	require.NoError(t, peer.setupTracing(t.Context()))
	require.NotNil(t, owner.requestWriteRecorder)
	require.NotNil(t, peer.requestWriteRecorder)
	owner.requestWriteRecorder.Begin(muxer.WriteMetadata{ProtocolID: 3}).
		Fail(muxer.WriteFailureCanceled)
	peer.requestWriteRecorder.Begin(muxer.WriteMetadata{ProtocolID: 3}).
		Fail(muxer.WriteFailureCanceled)

	require.NoError(t, process.Shutdown(t.Context()))
	require.NoError(t, process.Shutdown(t.Context()))
	chains := map[string]int{}
	for _, span := range e.spans {
		if span.Name() != "blockfetch.request.transport" {
			continue
		}
		for _, attr := range span.Attributes() {
			if attr.Key == "dingo.chain.instance" {
				chains[attr.Value.AsString()]++
			}
		}
	}
	require.Equal(t, map[string]int{"preview": 1, "mainnet": 1}, chains)
}

// Not t.Parallel: changes OTEL environment and global tracing state.
func TestCompleteTracingReplayCarriesChainInstance(t *testing.T) {
	e := completeExporterForTest(t)
	close(e.release)
	n := &Node{config: NewConfig(
		WithTracingComplete(true),
		WithTracingTransportCapacity(1),
		WithChainInstanceName("preview"),
	)}
	require.NoError(t, n.setupTracing(t.Context()))
	n.requestWriteRecorder.Begin(muxer.WriteMetadata{ProtocolID: 3}).
		Fail(muxer.WriteFailureCanceled)
	require.NoError(t, n.shutdownFuncs[0](t.Context()))

	wantSpans := map[string]bool{
		"blockfetch.request.transport":  false,
		"blockfetch.transport.finalize": false,
		"blockfetch.receive.finalize":   false,
	}
	for _, span := range e.spans {
		if _, ok := wantSpans[span.Name()]; !ok {
			continue
		}
		var chain string
		for _, attr := range span.Attributes() {
			if attr.Key == "dingo.chain.instance" {
				chain = attr.Value.AsString()
			}
		}
		require.Equal(t, "preview", chain, span.Name())
		wantSpans[span.Name()] = true
	}
	for name, found := range wantSpans {
		require.True(t, found, name)
	}
}
