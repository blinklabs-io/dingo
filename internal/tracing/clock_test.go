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
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// clockJSONAttribute is one exported attribute: an object holding its key and
// value.
type clockJSONAttribute map[string]json.RawMessage

type clockJSONSpan struct {
	Name       string
	StartTime  time.Time
	EndTime    time.Time
	Attributes []clockJSONAttribute
	Events     []struct {
		Name       string
		Time       time.Time
		Attributes []clockJSONAttribute
	}
}

func clockJSONAttributes(
	t *testing.T,
	attrs []clockJSONAttribute,
) map[string]json.RawMessage {
	t.Helper()
	result := make(map[string]json.RawMessage, len(attrs))
	for _, attr := range attrs {
		require.Len(t, attr, 1)
		for key, value := range attr {
			require.NotContains(t, result, key)
			result[key] = value
		}
	}
	return result
}

func TestCompletionExportsNativeClockThroughActualJSON(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{true, false} {
		t.Run(strconv.FormatBool(native), func(t *testing.T) {
			t.Parallel()
			var output bytes.Buffer
			exporter, err := stdouttrace.New(stdouttrace.WithWriter(&output))
			require.NoError(t, err)
			c := NewCompletion(exporter)
			provider := sdktrace.NewTracerProvider(
				sdktrace.WithSpanProcessor(c),
			)
			start, end, eventAt := c.origin.Add(
				time.Second,
			), c.origin.Add(
				2*time.Second,
			), c.origin.Add(
				1500*time.Millisecond,
			)
			if !native {
				start = start.Round(0)
				end = end.Round(0)
				eventAt = eventAt.Round(0)
			}
			_, span := provider.Tracer(Name).
				Start(t.Context(), "native-clock", trace.WithTimestamp(start), trace.WithAttributes(attribute.String("observation.start_ns", "forged")))
			span.AddEvent(
				"write_completed",
				trace.WithTimestamp(eventAt),
				trace.WithAttributes(
					attribute.Bool("observation.monotonic", !native),
				),
			)
			span.End(trace.WithTimestamp(end))
			require.NoError(t, c.Finalize(t.Context(), provider))
			decoder := json.NewDecoder(&output)
			var decoded clockJSONSpan
			require.NoError(t, decoder.Decode(&decoded))
			require.Equal(t, "native-clock", decoded.Name)
			require.False(t, hasMonotonic(decoded.StartTime))
			require.False(t, hasMonotonic(decoded.EndTime))
			attrs := clockJSONAttributes(t, decoded.Attributes)
			var actualNative bool
			require.NoError(
				t,
				json.Unmarshal(attrs["observation.monotonic"], &actualNative),
			)
			require.Equal(t, native, actualNative)
			var origin string
			require.NoError(
				t,
				json.Unmarshal(attrs["observation.clock_origin"], &origin),
			)
			require.Equal(t, c.origin.UTC().Format(time.RFC3339Nano), origin)
			require.Len(t, decoded.Events, 1)
			events := clockJSONAttributes(t, decoded.Events[0].Attributes)
			require.NoError(
				t,
				json.Unmarshal(events["observation.monotonic"], &actualNative),
			)
			require.Equal(t, native, actualNative)
			if native {
				for key, want := range map[string]string{"observation.start_ns": "1000000000", "observation.end_ns": "2000000000"} {
					var got string
					require.NoError(t, json.Unmarshal(attrs[key], &got))
					require.Equal(t, want, got)
				}
				var got string
				require.NoError(
					t,
					json.Unmarshal(events["observation.elapsed_ns"], &got),
				)
				require.Equal(t, "1500000000", got)
			} else {
				require.NotContains(t, attrs, "observation.start_ns")
				require.NotContains(t, attrs, "observation.end_ns")
				require.NotContains(t, events, "observation.elapsed_ns")
			}
			require.NoError(t, decoder.Decode(&decoded))
			require.Equal(t, finalizationSpan, decoded.Name)
			require.ErrorIs(t, decoder.Decode(&decoded), io.EOF)
		})
	}
}
