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
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type clockSpan struct {
	sdktrace.ReadOnlySpan
	origin time.Time
}

// Round(0) strips precisely the monotonic component. Wall-only timestamps must
// not acquire an apparent monotonic offset through time.Time.Sub's fallback.
func hasMonotonic(at time.Time) bool { return at != at.Round(0) }

func clockAttributes(attrs []attribute.KeyValue) []attribute.KeyValue {
	result := make([]attribute.KeyValue, 0, len(attrs)+4)
	for _, attr := range attrs {
		switch string(attr.Key) {
		case "observation.clock_origin",
			"observation.monotonic",
			"observation.start_ns",
			"observation.end_ns",
			"observation.elapsed_ns":
			continue
		}
		result = append(result, attr)
	}
	return result
}

func (s clockSpan) Attributes() []attribute.KeyValue {
	attrs := clockAttributes(s.ReadOnlySpan.Attributes())
	native := hasMonotonic(s.origin) && hasMonotonic(s.StartTime()) &&
		hasMonotonic(s.EndTime())
	attrs = append(
		attrs,
		attribute.String(
			"observation.clock_origin",
			s.origin.UTC().Format(time.RFC3339Nano),
		),
		attribute.Bool("observation.monotonic", native),
	)
	if native {
		attrs = append(
			attrs,
			attribute.String(
				"observation.start_ns",
				strconv.FormatInt(
					s.StartTime().Sub(s.origin).Nanoseconds(),
					10,
				),
			),
			attribute.String(
				"observation.end_ns",
				strconv.FormatInt(s.EndTime().Sub(s.origin).Nanoseconds(), 10),
			),
		)
	}
	return attrs
}

func (s clockSpan) Events() []sdktrace.Event {
	original := s.ReadOnlySpan.Events()
	events := make([]sdktrace.Event, len(original))
	for i, event := range original {
		events[i] = event
		attrs := clockAttributes(event.Attributes)
		native := hasMonotonic(s.origin) && hasMonotonic(event.Time)
		attrs = append(attrs, attribute.Bool("observation.monotonic", native))
		if native {
			attrs = append(
				attrs,
				attribute.String(
					"observation.elapsed_ns",
					strconv.FormatInt(
						event.Time.Sub(s.origin).Nanoseconds(),
						10,
					),
				),
			)
		}
		events[i].Attributes = attrs
	}
	return events
}
