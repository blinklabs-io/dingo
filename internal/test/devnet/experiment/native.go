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
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// nativeAttribute is one span or event attribute. The stdout trace exporter
// writes each attribute as a single-key object mapping its key to its value.
type nativeAttribute struct {
	Key   string
	Value struct {
		Value json.RawMessage
	}
}

func (a *nativeAttribute) UnmarshalJSON(data []byte) error {
	var entry map[string]json.RawMessage
	if err := json.Unmarshal(data, &entry); err != nil {
		return err
	}
	if len(entry) != 1 {
		return errors.New("native attribute must hold exactly one key")
	}
	for key, value := range entry {
		a.Key = key
		a.Value.Value = value
	}
	return nil
}

func (a nativeAttribute) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]json.RawMessage{a.Key: a.Value.Value})
}

type nativeSpan struct {
	Name        string            `json:"Name"`
	SpanContext json.RawMessage   `json:"SpanContext"`
	Parent      json.RawMessage   `json:"Parent"`
	Status      json.RawMessage   `json:"Status"`
	StartTime   time.Time         `json:"StartTime"`
	EndTime     time.Time         `json:"EndTime"`
	Attributes  []nativeAttribute `json:"Attributes"`
	Events      []struct {
		Name       string            `json:"Name"`
		Time       time.Time         `json:"Time"`
		Attributes []nativeAttribute `json:"Attributes"`
	} `json:"Events"`
}

type nativeSource struct {
	clockKnown    bool
	clockRecorded bool
	clockOrigin   time.Time
	sequences     map[uint64]struct{}
	names         map[string]uint64
	final         map[string]map[string]json.RawMessage
}

// NativeCapture validates native source completeness independently of metric
// reducers. Export order need not equal occurrence order or source sequence.
type NativeCapture struct {
	mu      sync.Mutex
	sources map[string]*nativeSource
	err     error
}

// Observe accepts ordinary JSON logs as well as stdouttrace objects or arrays.
// Every actual native span must have a complete identity and valid timestamps.
func (c *NativeCapture) Observe(raw []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	var rows []json.RawMessage
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &rows); err != nil {
			c.err = err
			return err
		}
	} else {
		rows = []json.RawMessage{raw}
	}
	for _, row := range rows {
		if err := c.observe(row); err != nil {
			c.err = err
			return err
		}
	}
	return nil
}

func decodeNativeSpan(
	raw []byte,
) (*nativeSpan, map[string]json.RawMessage, error) {
	var span nativeSpan
	if err := json.Unmarshal(raw, &span); err != nil {
		return nil, nil, err
	}
	if len(span.SpanContext) == 0 ||
		bytes.Equal(span.SpanContext, []byte("null")) {
		if span.Name == "tx.admission.submission" {
			return nil, nil, errors.New(
				"terminal native submission lacks a span identity",
			)
		}
		return nil, nil, nil
	}
	var identity struct {
		TraceID string `json:"TraceID"`
		SpanID  string `json:"SpanID"`
	}
	if err := json.Unmarshal(span.SpanContext, &identity); err != nil {
		return nil, nil, err
	}
	if _, err := trace.TraceIDFromHex(identity.TraceID); err != nil {
		return nil, nil, errors.New("native span lacks a valid trace identity")
	}
	if _, err := trace.SpanIDFromHex(identity.SpanID); err != nil {
		return nil, nil, errors.New("native span lacks a valid span identity")
	}
	if span.Name == "" || span.StartTime.IsZero() || span.EndTime.IsZero() {
		return nil, nil, errors.New(
			"native span has an invalid name or negative/missing interval",
		)
	}
	attrs, err := nativeAttributes(span.Attributes)
	if err != nil {
		return nil, nil, err
	}
	clock, err := readNativeClock(attrs)
	if err != nil {
		return nil, nil, err
	}
	if !clock.Monotonic && span.EndTime.Before(span.StartTime) {
		return nil, nil, errors.New(
			"native span has a negative wall interval without monotonic evidence",
		)
	}
	if _, err := nativeEvents(&span, clock); err != nil {
		return nil, nil, err
	}
	if _, err := readNativeStatus(span.Status); err != nil {
		return nil, nil, err
	}
	var source string
	if err := json.Unmarshal(attrs["observation.source"], &source); err != nil ||
		source == "" {
		return nil, nil, errors.New("native span lacks observation.source")
	}
	seq, err := nativeUint(attrs, "observation.sequence")
	if err != nil || seq == 0 {
		return nil, nil, errors.New(
			"native span lacks a positive source sequence",
		)
	}
	return &span, attrs, nil
}

func (c *NativeCapture) observe(raw []byte) error {
	span, attrs, err := decodeNativeSpan(raw)
	if err != nil || span == nil {
		return err
	}
	var source string
	if err := json.Unmarshal(attrs["observation.source"], &source); err != nil {
		return err
	}
	seq, err := nativeUint(attrs, "observation.sequence")
	if err != nil {
		return err
	}
	if c.sources == nil {
		c.sources = make(map[string]*nativeSource)
	}
	s := c.sources[source]
	if s == nil {
		s = &nativeSource{
			sequences: make(map[uint64]struct{}),
			names:     make(map[string]uint64),
			final:     make(map[string]map[string]json.RawMessage),
		}
		c.sources[source] = s
	}
	clock, err := readNativeClock(attrs)
	if err != nil {
		return err
	}
	if s.clockKnown && s.clockRecorded != clock.Recorded {
		return errors.New("native source clock contract changed")
	}
	if clock.Recorded && s.clockKnown &&
		!s.clockOrigin.Equal(*clock.OriginUTC) {
		return errors.New("native source clock origin changed")
	}
	s.clockKnown = true
	s.clockRecorded = clock.Recorded
	if clock.Recorded {
		s.clockOrigin = *clock.OriginUTC
	}
	if _, exists := s.sequences[seq]; exists {
		return errors.New("duplicate native source sequence")
	}
	s.sequences[seq] = struct{}{}
	s.names[span.Name]++
	switch span.Name {
	case "observation.finalize",
		"blockfetch.transport.finalize",
		"blockfetch.receive.finalize":
		if s.final[span.Name] != nil {
			return errors.New("duplicate native finalization")
		}
		s.final[span.Name] = attrs
	}
	return nil
}

func nativeUint(attrs map[string]json.RawMessage, key string) (uint64, error) {
	var text string
	if err := json.Unmarshal(attrs[key], &text); err != nil {
		return 0, err
	}
	return strconv.ParseUint(text, 10, 64)
}

// SourceIDs identifies SDK lifetimes, including an in-place daemon re-exec.
func (c *NativeCapture) SourceIDs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := make([]string, 0, len(c.sources))
	for id := range c.sources {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Verify requires the SDK, request-write and receive-capture finalizers. A live
// attached node that has not finalized cannot certify these native recordings.
func (c *NativeCapture) Verify() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return c.err
	}
	if len(c.sources) == 0 {
		return errors.New("no native observation sources")
	}
	for source, s := range c.sources {
		for seq := uint64(1); seq <= uint64(len(s.sequences)); seq++ {
			if _, ok := s.sequences[seq]; !ok {
				return fmt.Errorf(
					"source %s has a lost native tail or sequence gap",
					source,
				)
			}
		}
		for _, name := range []string{"observation.finalize", "blockfetch.transport.finalize", "blockfetch.receive.finalize"} {
			footer := s.final[name]
			var complete bool
			if footer == nil ||
				json.Unmarshal(
					footer["observation.complete"],
					&complete,
				) != nil ||
				!complete {
				return fmt.Errorf("source %s lacks complete %s", source, name)
			}
		}
		final := s.final["observation.finalize"]
		finalSequence, err := nativeUint(final, "observation.sequence")
		if err != nil || finalSequence != uint64(len(s.sequences)) {
			return fmt.Errorf(
				"source %s: invalid finalization sequence",
				source,
			)
		}
		for _, name := range []string{"observation.started", "observation.ended", "observation.exported"} {
			n, err := nativeUint(final, name)
			if err != nil || n != uint64(len(s.sequences))-1 {
				return fmt.Errorf("source %s: %s mismatch", source, name)
			}
		}
		for _, name := range []string{"observation.recording_failures", "observation.export_failures", "observation.truncated"} {
			n, err := nativeUint(final, name)
			if err != nil || n != 0 {
				return fmt.Errorf("source %s: %s reports loss", source, name)
			}
		}
		requests, err := nativeCount(
			s.final["blockfetch.transport.finalize"],
			"transport.records",
		)
		if err != nil || requests != s.names["blockfetch.request.transport"] {
			return errors.New("native request-write count mismatch")
		}
		receives, err := nativeCount(
			s.final["blockfetch.receive.finalize"],
			"receive.records",
		)
		if err != nil ||
			receives != s.names["blockfetch.body.transport"]+s.names["blockfetch.frame.transport"] {
			return errors.New("native receive count mismatch")
		}
	}
	return nil
}

func nativeCount(attrs map[string]json.RawMessage, key string) (uint64, error) {
	// These population counts are SDK INT64 attributes; source IDs and the
	// separately unsigned counters retain their decimal-string encoding.
	var count *uint64
	err := json.Unmarshal(attrs[key], &count)
	if err != nil || count == nil {
		return 0, errors.New("missing or null native population count")
	}
	return *count, nil
}
