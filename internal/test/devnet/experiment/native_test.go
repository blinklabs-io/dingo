//go:build linux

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

package experiment

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func TestNativeCaptureVerifiesActualPrettySDKExportAndFinalization(
	t *testing.T,
) {
	t.Parallel()
	var output bytes.Buffer
	exporter, err := stdouttrace.New(
		stdouttrace.WithWriter(&output),
		stdouttrace.WithPrettyPrint(),
	)
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(completion),
		sdktrace.WithRawSpanLimits(tracing.CompleteSpanLimits()),
	)
	tracer := provider.Tracer(tracing.Name)
	for _, name := range []string{"blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
		_, span := tracer.Start(
			t.Context(),
			name,
			trace.WithAttributes(
				attribute.Bool("observation.complete", true),
				attribute.Int("transport.records", 0),
				attribute.Int("receive.records", 0),
			),
		)
		span.End()
	}
	_, span := tracer.Start(
		t.Context(),
		"chain.receive",
		trace.WithAttributes(
			attribute.String("long", strings.Repeat("x", 128*1024)),
		),
	)
	span.End()
	require.NoError(t, completion.Finalize(t.Context(), provider))
	var quality NativeCapture
	var records []json.RawMessage
	require.NoError(
		t,
		CaptureStream(
			bytes.NewReader(output.Bytes()),
			io.Discard,
			NewJournal(io.Discard),
			"native",
			1,
			func(record JSONRecord) error {
				records = append(records, bytes.Clone(record.Raw))
				return quality.Observe(record.Raw)
			},
		),
	)
	require.Len(t, records, 4)
	require.NoError(t, quality.Verify())
	require.ErrorContains(t, quality.Observe(records[0]), "duplicate")
	var missing NativeCapture
	for _, raw := range records[:len(records)-1] {
		require.NoError(t, missing.Observe(raw))
	}
	require.ErrorContains(t, missing.Verify(), "finalize")
	negative := bytes.Replace(
		records[0],
		[]byte(`"EndTime":`),
		[]byte(`"IgnoredEndTime":`),
		1,
	)
	var invalid NativeCapture
	require.ErrorContains(t, invalid.Observe(negative), "interval")
}
