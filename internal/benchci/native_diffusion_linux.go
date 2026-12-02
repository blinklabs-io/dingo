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

package benchci

import (
	"errors"
	"fmt"
	"slices"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeDiffusionBoundary names a process-native occurrence. Source lifetime
// and clock origin must agree before offsets from two observations can join.
type NativeDiffusionBoundary struct {
	Observation experiment.NativeObservation `json:"observation"`
	Event       string                       `json:"event"`
	OffsetNS    *int64                       `json:"offset_ns"`
	Unavailable string                       `json:"unavailable"`
}

// NativeDiffusionDelta preserves signed ordering. A body can be fetched before
// its header is noticed, so such an interval is retained rather than clamped.
// Inside records window membership independently of a known native duration.
type NativeDiffusionDelta struct {
	FromHost            *HostMembership          `json:"from_host"`
	ToHost              *HostMembership          `json:"to_host"`
	FromHostUnavailable string                   `json:"from_host_unavailable"`
	ToHostUnavailable   string                   `json:"to_host_unavailable"`
	Inside              bool                     `json:"inside"`
	Name                string                   `json:"name"`
	From                *NativeDiffusionBoundary `json:"from"`
	To                  *NativeDiffusionBoundary `json:"to"`
	DurationNS          *int64                   `json:"duration_ns"`
	Forward             bool                     `json:"forward"`
	Unavailable         string                   `json:"unavailable"`
}

// NativeHeaderNotice retains every raw header callback, including failed
// decoding without a known hash and repeated notices from different peers.
type NativeHeaderNotice struct {
	Observation     experiment.NativeObservation `json:"observation"`
	Hash            string                       `json:"hash"`
	Connection      string                       `json:"connection"`
	ProtocolSession uint64                       `json:"protocol_session,string"`
	Raw             NativeDiffusionBoundary      `json:"raw"`
}

// NativeFetchLifecycle describes one body receive, not one distinct block.
// Repeated fetches remain separate. Consumer decode is distinct from protocol
// wrapper decoding and from the later callback, ledger and publication stages.
type NativeFetchLifecycle struct {
	Decoded                *NativeDiffusionBoundary `json:"decoded"`
	BodySequence           uint64                   `json:"body_sequence"`
	Source                 string                   `json:"source"`
	Point                  *ReferencePoint          `json:"point"`
	RequestSequence        *uint64                  `json:"request_sequence"`
	RequestUnavailable     string                   `json:"request_unavailable"`
	ConsumerSequences      []uint64                 `json:"consumer_sequences"`
	NoticeSequences        []uint64                 `json:"notice_sequences"`
	FirstNotice            *uint64                  `json:"first_notice"`
	FirstNoticeUnavailable string                   `json:"first_notice_unavailable"`
	Timings                []NativeDiffusionDelta   `json:"timings"`
	Unavailable            string                   `json:"unavailable"`
}

// NativeDiffusionAnalysis keeps unmatched and failed observations visible.
// It uses full block hashes and transport receive identities; ChainSync and
// BlockFetch protocol-session numbers are never treated as interchangeable.
type NativeDiffusionAnalysis struct {
	Notices   []NativeHeaderNotice           `json:"notices"`
	Consumers []experiment.NativeObservation `json:"consumers"`
	Fetches   []NativeFetchLifecycle         `json:"fetches"`
}

func diffusionBoundary(
	o experiment.NativeObservation,
	event string,
) (NativeDiffusionBoundary, error) {
	b := NativeDiffusionBoundary{Observation: o, Event: event}
	if !o.Clock.Recorded || !o.Clock.Monotonic || o.Clock.OriginUTC == nil ||
		o.Clock.OriginUTC.IsZero() {
		b.Unavailable = "native monotonic source clock is unavailable"
		return b, nil
	}
	switch event {
	case "span.start":
		b.OffsetNS = o.Clock.StartNS
	case "span.end":
		b.OffsetNS = o.Clock.EndNS
	default:
		count := 0
		for _, e := range o.Events {
			if e.Name == event {
				count++
				if e.ClockRecorded && e.Monotonic {
					b.OffsetNS = e.OffsetNS
				}
			}
		}
		if count > 1 {
			return b, errors.New("duplicate native diffusion boundary")
		}
	}
	if b.OffsetNS == nil {
		b.Unavailable = "native occurrence offset was not observed"
	}
	return b, nil
}

func diffusionDelta(
	name string,
	from, to *NativeDiffusionBoundary,
) (NativeDiffusionDelta, error) {
	d := NativeDiffusionDelta{Name: name, From: from, To: to}
	if from == nil || to == nil || from.OffsetNS == nil || to.OffsetNS == nil {
		d.Unavailable = "one or both native boundaries are unavailable"
		return d, nil
	}
	a, b := from.Observation, to.Observation
	if a.Source == "" || a.Source != b.Source || a.Clock.OriginUTC == nil ||
		b.Clock.OriginUTC == nil ||
		!a.Clock.OriginUTC.Equal(*b.Clock.OriginUTC) {
		d.Unavailable = "native boundaries have different source lifetimes or clock origins"
		return d, nil
	}
	value, err := hostClockSubtract(*to.OffsetNS, *from.OffsetNS)
	if err != nil {
		return d, err
	}
	d.DurationNS = &value
	d.Forward = value >= 0
	return d, nil
}

func diffusionReceiveKey(o experiment.NativeObservation) (string, error) {
	var connection string
	if err := nativeValue(o.Attributes, "peer.connection_id", &connection); err != nil ||
		connection == "" {
		return "", errors.New("consumer decode lacks its connection")
	}
	ids := make([]uint64, 3)
	for i, key := range []string{"peer.session", "request.id", "receive.id"} {
		value, err := nativeUnsignedValue(o.Attributes, key)
		if err != nil || value == 0 {
			return "", errors.New(
				"consumer decode lacks its transport incarnation",
			)
		}
		ids[i] = value
	}
	return fmt.Sprintf(
		"%s/%s/%d/%d/%d",
		o.Source,
		connection,
		ids[0],
		ids[1],
		ids[2],
	), nil
}

// ReduceNativeDiffusion joins source-native ingress and successful consumer
// decode to the uniquely correlated request attempt. Export order does not
// establish temporal order. Missing or ambiguous evidence stays explicit.
func ReduceNativeDiffusion(
	rows []experiment.NativeObservation,
	transport *NativeTransportAnalysis,
) (*NativeDiffusionAnalysis, error) {
	result := &NativeDiffusionAnalysis{}
	consumers := map[string][]experiment.NativeObservation{}
	seen := map[string]bool{}
	for _, o := range rows {
		if o.Name != "block.header.decode" && o.Name != "block.body.decode" {
			continue
		}
		key := fmt.Sprintf("%s/%d", o.Source, o.Sequence)
		if o.Source == "" || o.Sequence == 0 || seen[key] {
			return nil, errors.New(
				"missing or duplicate native diffusion observation identity",
			)
		}
		seen[key] = true
		if o.Name == "block.header.decode" {
			notice := NativeHeaderNotice{Observation: o}
			var err error
			if err = nativeValue(o.Attributes, "peer.connection_id", &notice.Connection); err != nil ||
				notice.Connection == "" {
				return nil, errors.New(
					"header notice lacks its peer connection",
				)
			}
			if notice.ProtocolSession, err = nativeUnsignedValue(o.Attributes, "protocol.session"); err != nil ||
				notice.ProtocolSession == 0 {
				return nil, errors.New(
					"header notice lacks its protocol incarnation",
				)
			}
			if _, ok := o.Attributes["block.hash"]; ok {
				if notice.Hash, err = forgeHash(o.Attributes, "block.hash"); err != nil {
					return nil, err
				}
			}
			if notice.Raw, err = diffusionBoundary(o, "header.raw_received"); err != nil {
				return nil, err
			}
			result.Notices = append(result.Notices, notice)
		} else {
			key, err := diffusionReceiveKey(o)
			if err != nil {
				return nil, err
			}
			consumers[key] = append(consumers[key], o)
			result.Consumers = append(result.Consumers, o)
		}
	}
	if transport == nil {
		return result, nil
	}
	for _, body := range transport.Bodies {
		f := NativeFetchLifecycle{
			BodySequence:       body.Observation.Sequence,
			Source:             body.Observation.Source,
			Point:              body.Point,
			RequestUnavailable: body.RequestUnavailable,
		}
		var first *NativeDiffusionBoundary
		missingNoticeClock := false
		for _, notice := range result.Notices {
			if body.Point == nil || notice.Hash != body.Point.Hash ||
				notice.Observation.Source != body.Observation.Source {
				continue
			}
			f.NoticeSequences = append(
				f.NoticeSequences,
				notice.Observation.Sequence,
			)
			if notice.Raw.OffsetNS == nil {
				missingNoticeClock = true
				continue
			}
			if first != nil &&
				!notice.Raw.Observation.Clock.OriginUTC.Equal(
					*first.Observation.Clock.OriginUTC,
				) {
				return nil, errors.New(
					"one native source uses inconsistent clock origins",
				)
			}
			if first == nil || *notice.Raw.OffsetNS < *first.OffsetNS ||
				*notice.Raw.OffsetNS == *first.OffsetNS &&
					notice.Observation.Sequence < first.Observation.Sequence {
				copy := notice.Raw
				first = &copy
			}
		}
		slices.Sort(f.NoticeSequences)
		if missingNoticeClock {
			first = nil
			f.FirstNoticeUnavailable = "a matching notice lacks a native occurrence clock"
		} else if first == nil {
			f.FirstNoticeUnavailable = "no matching full-hash notice was observed"
		} else {
			seq := first.Observation.Sequence
			f.FirstNotice = &seq
		}
		var write, complete, decoded *NativeDiffusionBoundary
		if body.RequestAttempt != nil {
			var candidates []NativeRequestWrite
			for _, request := range transport.Requests {
				if request.Observation.Source == body.Observation.Source &&
					request.Connection == body.Connection &&
					request.Session == body.Session &&
					request.Request == body.Request &&
					request.Attempt == *body.RequestAttempt {
					candidates = append(candidates, request)
				}
			}
			if len(candidates) == 1 {
				request := candidates[0]
				seq := request.Observation.Sequence
				f.RequestSequence = &seq
				a, err := diffusionBoundary(
					request.Observation,
					"write_started",
				)
				if err != nil {
					return nil, err
				}
				write = &a
				b, err := diffusionBoundary(
					request.Observation,
					"write_completed",
				)
				if err != nil {
					return nil, err
				}
				complete = &b
			} else {
				f.RequestUnavailable = "receive has no unique native request attempt"
			}
		}
		key, keyErr := diffusionReceiveKey(body.Observation)
		var matches []experiment.NativeObservation
		if keyErr == nil {
			matches = consumers[key]
		}
		for _, o := range matches {
			f.ConsumerSequences = append(f.ConsumerSequences, o.Sequence)
		}
		slices.Sort(f.ConsumerSequences)
		if len(matches) == 1 {
			o := matches[0]
			_, known := o.Attributes["block.hash"]
			if known {
				fullHash, err := forgeHash(o.Attributes, "block.hash")
				if err != nil {
					return nil, err
				}
				if body.Point == nil || fullHash != body.Point.Hash {
					return nil, errors.New(
						"transport body and consumer decode disagree on full hash",
					)
				}
				end, err := diffusionBoundary(o, "span.end")
				if err != nil {
					return nil, err
				}
				decoded = &end
				f.Decoded = decoded
			} else {
				f.Unavailable = "consumer did not successfully decode a full block hash"
			}
		} else {
			f.Unavailable = "consumer decode identity is missing or ambiguous"
		}
		for _, spec := range []struct {
			name     string
			from, to *NativeDiffusionBoundary
		}{
			{"first_notice_to_request_write_start", first, write},
			{"first_notice_to_request_write_completion", first, complete},
			{"request_write_start_to_consumer_decode", write, decoded},
			{"request_write_completion_to_consumer_decode", complete, decoded},
			{"first_notice_to_consumer_decode", first, decoded},
		} {
			d, err := diffusionDelta(spec.name, spec.from, spec.to)
			if err != nil {
				return nil, err
			}
			f.Timings = append(f.Timings, d)
		}
		result.Fetches = append(result.Fetches, f)
	}
	return result, nil
}
