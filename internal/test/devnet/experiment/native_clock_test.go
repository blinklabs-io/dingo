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
	"maps"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/tracing"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

func capturedClockRecords(
	t *testing.T,
	status ...codes.Code,
) []json.RawMessage {
	t.Helper()
	var output bytes.Buffer
	exporter, err := stdouttrace.New(
		stdouttrace.WithWriter(&output),
		stdouttrace.WithPrettyPrint(),
	)
	require.NoError(t, err)
	completion := tracing.NewCompletion(exporter)
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(completion),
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
	start := time.Now()
	_, span := tracer.Start(
		t.Context(),
		"block.body.decode",
		trace.WithTimestamp(start),
		trace.WithAttributes(
			attribute.StringSlice("membership", []string{"a", "b"}),
		),
	)
	span.AddEvent(
		"body.raw_received",
		trace.WithTimestamp(start.Add(-time.Millisecond)),
	)
	if len(status) > 0 {
		span.SetStatus(status[0], "decode outcome")
	}
	span.End(trace.WithTimestamp(start.Add(5 * time.Millisecond)))
	require.NoError(t, completion.Finalize(t.Context(), provider))
	var rows []json.RawMessage
	require.NoError(
		t,
		CaptureStream(
			&output,
			io.Discard,
			NewJournal(io.Discard),
			"native",
			1,
			func(record JSONRecord) error { rows = append(rows, bytes.Clone(record.Raw)); return nil },
		),
	)
	require.Len(t, rows, 4)
	return rows
}

func editClockRecord(
	t *testing.T,
	raw []byte,
	edit func(map[string]json.RawMessage, []nativeAttribute) []nativeAttribute,
) []byte {
	t.Helper()
	var record map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &record))
	var attrs []nativeAttribute
	require.NoError(t, json.Unmarshal(record["Attributes"], &attrs))
	attrs = edit(record, attrs)
	var err error
	record["Attributes"], err = json.Marshal(attrs)
	require.NoError(t, err)
	result, err := json.Marshal(record)
	require.NoError(t, err)
	return result
}

func TestNativeClockSurvivesUTCAdjustmentThroughRealExport(t *testing.T) {
	t.Parallel()
	rows := capturedClockRecords(t)
	batch, err := json.Marshal(
		append(rows, json.RawMessage(`{"message":"ordinary log"}`)),
	)
	require.NoError(t, err)
	decodedBatch, err := NativeObservations(batch)
	require.NoError(t, err)
	require.Len(t, decodedBatch, len(rows))
	var capture NativeCapture
	for _, row := range rows {
		require.NoError(t, capture.Observe(row))
	}
	require.NoError(t, capture.Verify())
	observations, err := NativeObservations(rows[2])
	require.NoError(t, err)
	require.Len(t, observations, 1)
	observed := observations[0]
	duration, err := observed.Clock.DurationNS()
	require.NoError(t, err)
	require.EqualValues(t, 5*time.Millisecond, duration)
	require.Len(t, observed.Events, 1)
	require.True(t, observed.Events[0].Monotonic)
	require.EqualValues(
		t,
		-time.Millisecond,
		*observed.Events[0].OffsetNS-*observed.Clock.StartNS,
	)
	changed := editClockRecord(
		t,
		rows[2],
		func(record map[string]json.RawMessage, attrs []nativeAttribute) []nativeAttribute {
			record["StartTime"], err = json.Marshal(
				observed.EndUTC.Add(time.Hour),
			)
			require.NoError(t, err)
			return attrs
		},
	)
	observations, err = NativeObservations(changed)
	require.NoError(t, err)
	require.True(t, observations[0].EndUTC.Before(observations[0].StartUTC))
	duration, err = observations[0].Clock.DurationNS()
	require.NoError(t, err)
	require.EqualValues(t, 5*time.Millisecond, duration)
	var adjusted NativeCapture
	rows[2] = changed
	for _, row := range rows {
		require.NoError(t, adjusted.Observe(row))
	}
	require.NoError(t, adjusted.Verify())
	raw, err := json.Marshal(observations[0])
	require.NoError(t, err)
	var roundtrip NativeObservation
	require.NoError(t, json.Unmarshal(raw, &roundtrip))
	require.Equal(t, observations[0], roundtrip)
}

func TestNativeSourceClockCannotChangeWithinALifetime(t *testing.T) {
	t.Parallel()
	rows := capturedClockRecords(t)
	for _, missing := range []bool{false, true} {
		var capture NativeCapture
		require.NoError(t, capture.Observe(rows[0]))
		changed := editClockRecord(
			t,
			rows[1],
			func(_ map[string]json.RawMessage, attrs []nativeAttribute) []nativeAttribute {
				var result []nativeAttribute
				for _, attr := range attrs {
					if missing &&
						(attr.Key == "observation.clock_origin" || attr.Key == "observation.monotonic" || attr.Key == "observation.start_ns" || attr.Key == "observation.end_ns") {
						continue
					}
					if !missing && attr.Key == "observation.clock_origin" {
						var text string
						require.NoError(
							t,
							json.Unmarshal(attr.Value.Value, &text),
						)
						at, err := time.Parse(time.RFC3339Nano, text)
						require.NoError(t, err)
						attr.Value.Value, err = json.Marshal(
							at.Add(time.Hour).UTC().Format(time.RFC3339Nano),
						)
						require.NoError(t, err)
					}
					result = append(result, attr)
				}
				return result
			},
		)
		require.ErrorContains(t, capture.Observe(changed), "clock")
	}
}

func TestNativeClockRejectsContradictoryMetadata(t *testing.T) {
	t.Parallel()
	base := map[string]json.RawMessage{
		"observation.clock_origin": json.RawMessage(`"2026-01-01T00:00:00Z"`),
		"observation.monotonic":    json.RawMessage(`true`),
		"observation.start_ns":     json.RawMessage(`"-5"`),
		"observation.end_ns":       json.RawMessage(`"5"`),
	}
	clock, err := readNativeClock(base)
	require.NoError(t, err)
	duration, err := clock.DurationNS()
	require.NoError(t, err)
	require.EqualValues(t, 10, duration)
	for name, update := range map[string]struct{ key, value string }{
		"null availability":   {"observation.monotonic", `null`},
		"false with offsets":  {"observation.monotonic", `false`},
		"null origin":         {"observation.clock_origin", `null`},
		"noncanonical origin": {"observation.clock_origin", `"2026-01-01T01:00:00+01:00"`},
		"plus sign":           {"observation.start_ns", `"+0"`},
		"leading zero":        {"observation.start_ns", `"01"`},
		"negative zero":       {"observation.start_ns", `"-0"`},
		"number":              {"observation.start_ns", `0`},
		"missing offset":      {"observation.start_ns", `null`},
		"overflow":            {"observation.end_ns", `"9223372036854775808"`},
		"reversed":            {"observation.end_ns", `"-6"`},
		"event offset":        {"observation.elapsed_ns", `"5"`},
	} {
		t.Run(name, func(t *testing.T) {
			attrs := make(map[string]json.RawMessage, len(base))
			maps.Copy(attrs, base)
			attrs[update.key] = json.RawMessage(update.value)
			_, err := readNativeClock(attrs)
			require.Error(t, err)
		})
	}
	first, last := int64(math.MinInt64), int64(0)
	clock.StartNS, clock.EndNS = &first, &last
	_, err = clock.DurationNS()
	require.ErrorContains(t, err, "overflows")
	zero := int64(0)
	clock.StartNS, clock.EndNS = &zero, &zero
	duration, err = clock.DurationNS()
	require.NoError(t, err)
	require.Zero(t, duration)
	clock.OriginUTC = nil
	_, err = clock.DurationNS()
	require.ErrorContains(t, err, "unavailable")
	for _, attrs := range []map[string]json.RawMessage{nil, {"observation.clock_origin": base["observation.clock_origin"], "observation.monotonic": json.RawMessage(`false`)}} {
		clock, err = readNativeClock(attrs)
		require.NoError(t, err)
		_, err = clock.DurationNS()
		require.ErrorContains(t, err, "unavailable")
	}
	_, err = readNativeClock(map[string]json.RawMessage{
		"observation.elapsed_ns": json.RawMessage(`"0"`),
	})
	require.ErrorContains(t, err, "event clock offset")
}

func TestNativeEventOffsetsRequireTheirOwnEvidence(t *testing.T) {
	t.Parallel()
	rows := capturedClockRecords(t)
	for _, value := range []string{`null`, `"01"`, `"9223372036854775808"`} {
		var record map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(rows[2], &record))
		var events []struct {
			Name       string
			Time       time.Time
			Attributes []nativeAttribute
		}
		require.NoError(t, json.Unmarshal(record["Events"], &events))
		for i := range events[0].Attributes {
			if events[0].Attributes[i].Key == "observation.elapsed_ns" {
				events[0].Attributes[i].Value.Value = json.RawMessage(value)
			}
		}
		raw, err := json.Marshal(events)
		require.NoError(t, err)
		record["Events"] = raw
		raw, err = json.Marshal(record)
		require.NoError(t, err)
		_, err = NativeObservations(raw)
		require.Error(t, err)
	}
	for _, value := range []int64{math.MinInt64, math.MaxInt64} {
		raw, err := json.Marshal(strconv.FormatInt(value, 10))
		require.NoError(t, err)
		got, err := nativeSigned(
			map[string]json.RawMessage{"offset": raw},
			"offset",
		)
		require.NoError(t, err)
		require.Equal(t, value, got)
	}
	for _, key := range []string{"observation.clock_origin", "observation.start_ns", "observation.end_ns"} {
		t.Run(key, func(t *testing.T) {
			span, _, err := decodeNativeSpan(rows[2])
			require.NoError(t, err)
			attr := nativeAttribute{Key: key}
			attr.Value.Value = json.RawMessage(`"0"`)
			span.Events[0].Attributes = append(span.Events[0].Attributes, attr)
			raw, err := json.Marshal(span)
			require.NoError(t, err)
			_, err = NativeObservations(raw)
			require.ErrorContains(t, err, "span clock metadata")
		})
	}
}

func TestNativeStatusSurvivesActualSDKExport(t *testing.T) {
	t.Parallel()
	for _, code := range []codes.Code{codes.Unset, codes.Error, codes.Ok} {
		rows := capturedClockRecords(t, code)
		observations, err := NativeObservations(rows[2])
		require.NoError(t, err)
		require.NotNil(t, observations[0].Status)
		require.Equal(t, code, observations[0].Status.Code)
		raw, err := json.Marshal(observations[0])
		require.NoError(t, err)
		var roundtrip NativeObservation
		require.NoError(t, json.Unmarshal(raw, &roundtrip))
		require.Equal(t, observations[0], roundtrip)
	}
	rows := capturedClockRecords(t)
	for _, status := range []string{`{}`, `{"Code":null}`, `{"Code":"Success"}`, `{"Code":3}`} {
		changed := editClockRecord(
			t,
			rows[2],
			func(record map[string]json.RawMessage, attrs []nativeAttribute) []nativeAttribute {
				record["Status"] = json.RawMessage(status)
				return attrs
			},
		)
		_, err := NativeObservations(changed)
		require.Error(t, err)
		var cap NativeCapture
		require.Error(t, cap.Observe(changed))
	}
	changed := editClockRecord(
		t,
		rows[2],
		func(record map[string]json.RawMessage, attrs []nativeAttribute) []nativeAttribute {
			delete(record, "Status")
			return attrs
		},
	)
	observations, err := NativeObservations(changed)
	require.NoError(t, err)
	require.Nil(t, observations[0].Status)
}

func TestNativeObservationsRejectMissingNestedAttributeValue(t *testing.T) {
	t.Parallel()
	raw := capturedClockRecords(t)[2]
	for _, site := range []string{"span", "event"} {
		t.Run(site, func(t *testing.T) {
			var record map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &record))
			attribute := json.RawMessage(
				`{"Key":"user.malformed","Value":{"Type":"INT64"}}`,
			)
			if site == "span" {
				var attrs []json.RawMessage
				require.NoError(t, json.Unmarshal(record["Attributes"], &attrs))
				encoded, err := json.Marshal(append(attrs, attribute))
				require.NoError(t, err)
				record["Attributes"] = encoded
			} else {
				var events []map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(record["Events"], &events))
				var attrs []json.RawMessage
				require.NoError(t, json.Unmarshal(events[0]["Attributes"], &attrs))
				encoded, err := json.Marshal(append(attrs, attribute))
				require.NoError(t, err)
				events[0]["Attributes"] = encoded
				encoded, err = json.Marshal(events)
				require.NoError(t, err)
				record["Events"] = encoded
			}
			changed, err := json.Marshal(record)
			require.NoError(t, err)
			_, err = NativeObservations(changed)
			require.ErrorContains(t, err, "nested value")
		})
	}
}
