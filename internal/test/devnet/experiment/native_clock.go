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
	"errors"
	"math"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/codes"
)

// NativeClock retains native offsets separately from diagnostic UTC times.
// Recorded distinguishes an absent clock contract from an explicitly wall-only
// span. Offsets from different source lifetimes do not share an origin.
type NativeClock struct {
	Recorded  bool       `json:"recorded"`
	Monotonic bool       `json:"monotonic"`
	OriginUTC *time.Time `json:"origin_utc"`
	StartNS   *int64     `json:"start_ns"`
	EndNS     *int64     `json:"end_ns"`
}

// DurationNS requires actual native monotonic evidence. It never substitutes a
// difference between serialized wall timestamps for an unavailable duration.
func (c NativeClock) DurationNS() (int64, error) {
	if !c.Recorded || !c.Monotonic || c.OriginUTC == nil ||
		c.OriginUTC.IsZero() || c.StartNS == nil || c.EndNS == nil {
		return 0, errors.New("native monotonic duration is unavailable")
	}
	start, end := *c.StartNS, *c.EndNS
	if end < start || (start < 0 && end > math.MaxInt64+start) {
		return 0, errors.New(
			"native monotonic interval is negative or overflows",
		)
	}
	return end - start, nil
}

// NativeEvent keeps its own clock availability. A retained event can precede
// the containing span, such as receipt preceding decoder entry.
type NativeEvent struct {
	Name          string                     `json:"name"`
	UTC           time.Time                  `json:"utc"`
	ClockRecorded bool                       `json:"clock_recorded"`
	Monotonic     bool                       `json:"monotonic"`
	OffsetNS      *int64                     `json:"offset_ns"`
	Attributes    map[string]json.RawMessage `json:"attributes"`
}

// NativeObservation is a decoded native span, including full source identity
// and owned, normalized JSON values. Its use remains provisional until NativeCapture
// has reconciled every source and the caller has verified recording durability.
type NativeObservation struct {
	Name       string                     `json:"name"`
	Source     string                     `json:"source"`
	Sequence   uint64                     `json:"sequence"`
	Context    json.RawMessage            `json:"context"`
	Parent     json.RawMessage            `json:"parent"`
	Status     *NativeStatus              `json:"status"`
	StartUTC   time.Time                  `json:"start_utc"`
	EndUTC     time.Time                  `json:"end_utc"`
	Clock      NativeClock                `json:"clock"`
	Events     []NativeEvent              `json:"events"`
	Attributes map[string]json.RawMessage `json:"attributes"`
}

// NativeStatus preserves the SDK status separately from metric-specific
// outcomes. Unset is not an assertion of success; an absent status stays nil.
type NativeStatus struct {
	Code        codes.Code `json:"code"`
	Description *string    `json:"description"`
}

func readNativeStatus(raw json.RawMessage) (*NativeStatus, error) {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return nil, nil
	}
	var status struct {
		Code        *codes.Code `json:"Code"`
		Description *string     `json:"Description"`
	}
	if err := json.Unmarshal(raw, &status); err != nil {
		return nil, err
	}
	if status.Code == nil {
		return nil, errors.New("native status lacks its explicit SDK code")
	}
	return &NativeStatus{
		Code:        *status.Code,
		Description: status.Description,
	}, nil
}

// NativeObservations shares record classification and validation with capture
// and admissions. Ordinary JSON logs produce no native observations.
func NativeObservations(raw []byte) ([]NativeObservation, error) {
	rows := []json.RawMessage{raw}
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &rows); err != nil {
			return nil, err
		}
	}
	result := make([]NativeObservation, 0, len(rows))
	for _, row := range rows {
		span, attrs, err := decodeNativeSpan(row)
		if err != nil {
			return nil, err
		}
		if span == nil {
			continue
		}
		clock, err := readNativeClock(attrs)
		if err != nil {
			return nil, err
		}
		events, err := nativeEvents(span, clock)
		if err != nil {
			return nil, err
		}
		var source string
		if err = json.Unmarshal(attrs["observation.source"], &source); err != nil {
			return nil, err
		}
		sequence, err := nativeUint(attrs, "observation.sequence")
		if err != nil {
			return nil, err
		}
		context, err := normalizedNativeJSON(span.SpanContext)
		if err != nil {
			return nil, err
		}
		parent, err := normalizedNativeJSON(span.Parent)
		if err != nil {
			return nil, err
		}
		status, err := readNativeStatus(span.Status)
		if err != nil {
			return nil, err
		}
		attrs, err = normalizedNativeAttributes(attrs)
		if err != nil {
			return nil, err
		}
		for i := range events {
			events[i].Attributes, err = normalizedNativeAttributes(
				events[i].Attributes,
			)
			if err != nil {
				return nil, err
			}
		}
		result = append(
			result,
			NativeObservation{
				Name:       span.Name,
				Source:     source,
				Sequence:   sequence,
				Context:    context,
				Parent:     parent,
				Status:     status,
				StartUTC:   span.StartTime,
				EndUTC:     span.EndTime,
				Clock:      clock,
				Events:     events,
				Attributes: attrs,
			},
		)
	}
	return result, nil
}

func normalizedNativeJSON(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	return json.Marshal(raw)
}

func normalizedNativeAttributes(
	attrs map[string]json.RawMessage,
) (map[string]json.RawMessage, error) {
	result := make(map[string]json.RawMessage, len(attrs))
	for key, value := range attrs {
		normalized, err := normalizedNativeJSON(value)
		if err != nil {
			return nil, err
		}
		result[key] = normalized
	}
	return result, nil
}

func nativeAttributes(
	values []nativeAttribute,
) (map[string]json.RawMessage, error) {
	result := make(map[string]json.RawMessage, len(values))
	for _, attr := range values {
		if _, ok := result[attr.Key]; ok {
			return nil, errors.New("duplicate native attribute")
		}
		if len(attr.Value.Value) == 0 {
			return nil, errors.New("native attribute lacks its nested value")
		}
		result[attr.Key] = attr.Value.Value
	}
	return result, nil
}

func nativeSigned(attrs map[string]json.RawMessage, key string) (int64, error) {
	var text *string
	if err := json.Unmarshal(attrs[key], &text); err != nil || text == nil {
		return 0, errors.New("missing signed native clock offset")
	}
	value, err := strconv.ParseInt(*text, 10, 64)
	if err != nil || strconv.FormatInt(value, 10) != *text {
		return 0, errors.New("invalid signed native clock offset")
	}
	return value, nil
}

func readNativeClock(attrs map[string]json.RawMessage) (NativeClock, error) {
	var result NativeClock
	if _, ok := attrs["observation.elapsed_ns"]; ok {
		return result, errors.New("native span contains an event clock offset")
	}
	for _, key := range []string{"observation.clock_origin", "observation.monotonic", "observation.start_ns", "observation.end_ns"} {
		if _, ok := attrs[key]; ok {
			result.Recorded = true
		}
	}
	if !result.Recorded {
		return result, nil
	}
	var origin *string
	var monotonic *bool
	if err := json.Unmarshal(attrs["observation.clock_origin"], &origin); err != nil ||
		origin == nil {
		return result, errors.New("missing native clock origin")
	}
	at, err := time.Parse(time.RFC3339Nano, *origin)
	if err != nil || at.IsZero() ||
		at.UTC().Format(time.RFC3339Nano) != *origin {
		return result, errors.New("invalid native clock origin")
	}
	result.OriginUTC = &at
	if err = json.Unmarshal(attrs["observation.monotonic"], &monotonic); err != nil ||
		monotonic == nil {
		return result, errors.New("missing native monotonic availability")
	}
	result.Monotonic = *monotonic
	if !result.Monotonic {
		if _, ok := attrs["observation.start_ns"]; ok {
			return result, errors.New(
				"wall-only span contains a monotonic offset",
			)
		}
		if _, ok := attrs["observation.end_ns"]; ok {
			return result, errors.New(
				"wall-only span contains a monotonic offset",
			)
		}
		return result, nil
	}
	start, err := nativeSigned(attrs, "observation.start_ns")
	if err != nil {
		return result, err
	}
	end, err := nativeSigned(attrs, "observation.end_ns")
	if err != nil {
		return result, err
	}
	result.StartNS, result.EndNS = &start, &end
	_, err = result.DurationNS()
	return result, err
}

func nativeEvents(span *nativeSpan, clock NativeClock) ([]NativeEvent, error) {
	result := make([]NativeEvent, 0, len(span.Events))
	for _, event := range span.Events {
		if event.Name == "" || event.Time.IsZero() {
			return nil, errors.New("native event has no name or occurrence")
		}
		attrs, err := nativeAttributes(event.Attributes)
		if err != nil {
			return nil, err
		}
		for _, key := range []string{"observation.clock_origin", "observation.start_ns", "observation.end_ns"} {
			if _, ok := attrs[key]; ok {
				return nil, errors.New(
					"native event contains span clock metadata",
				)
			}
		}
		observation := NativeEvent{
			Name:       event.Name,
			UTC:        event.Time,
			Attributes: attrs,
		}
		_, present := attrs["observation.monotonic"]
		_, offsetPresent := attrs["observation.elapsed_ns"]
		observation.ClockRecorded = present || offsetPresent
		if clock.Recorded != observation.ClockRecorded {
			return nil, errors.New(
				"native event clock contract differs from its source",
			)
		}
		if observation.ClockRecorded {
			var monotonic *bool
			if err = json.Unmarshal(attrs["observation.monotonic"], &monotonic); err != nil ||
				monotonic == nil {
				return nil, errors.New("missing event monotonic availability")
			}
			observation.Monotonic = *monotonic
			if observation.Monotonic {
				offset, err := nativeSigned(attrs, "observation.elapsed_ns")
				if err != nil {
					return nil, err
				}
				observation.OffsetNS = &offset
			} else if offsetPresent {
				return nil, errors.New("wall-only event contains a monotonic offset")
			}
		}
		result = append(result, observation)
	}
	return result, nil
}
