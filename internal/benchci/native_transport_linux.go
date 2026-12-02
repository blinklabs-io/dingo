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
	"github.com/blinklabs-io/gouroboros/muxer"
)

// NativeTransportPhase preserves its actual event names and native offsets.
// Missing events and wall-only timestamps cannot become zero elapsed times.
type NativeTransportPhase struct {
	Name        string `json:"name"`
	From        string `json:"from"`
	To          string `json:"to"`
	FromNS      *int64 `json:"from_ns"`
	ToNS        *int64 `json:"to_ns"`
	DurationNS  *int64 `json:"duration_ns"`
	Unavailable string `json:"unavailable"`
}

// NativeRequestWrite retains every attempt, including failure before the first
// payload write. The peer session is the block-fetch writer incarnation; it is
// not a ChainSync protocol-session identifier.
// Request is zero when admission failed before assigning a protocol ID. Such
// attempts retain their own identity and cannot be joined to a received body.
type NativeRequestWrite struct {
	Observation experiment.NativeObservation `json:"observation"`
	Connection  string                       `json:"connection"`
	Session     uint64                       `json:"session,string"`
	Request     uint64                       `json:"request,string"`
	Attempt     uint64                       `json:"attempt,string"`
	Start       ReferencePoint               `json:"start"`
	End         ReferencePoint               `json:"end"`
	Failure     uint64                       `json:"failure"`
	Phases      []NativeTransportPhase       `json:"phases"`
}

// NativeBodyReceive retains decoded bodies separately from compressed frames.
// A frame's single ingress event is not multiplied into independent wire reads.
// Rejected, interrupted and abandoned records remain part of the population.
type NativeBodyReceive struct {
	Observation        experiment.NativeObservation `json:"observation"`
	Connection         string                       `json:"connection"`
	Session            uint64                       `json:"session,string"`
	Request            uint64                       `json:"request,string"`
	Receive            uint64                       `json:"receive,string"`
	Frame              uint64                       `json:"frame,string"`
	FrameIndex         uint64                       `json:"frame_index,string"`
	FrameBlocks        uint64                       `json:"frame_blocks,string"`
	CompressedFrame    bool                         `json:"compressed_frame"`
	Outcome            string                       `json:"outcome"`
	Failure            uint64                       `json:"failure"`
	Point              *ReferencePoint              `json:"point"`
	RangeIndex         uint64                       `json:"range_index,string"`
	RequestFailure     *uint64                      `json:"request_failure"`
	RequestAttempt     *uint64                      `json:"request_attempt"`
	RequestUnavailable string                       `json:"request_unavailable"`
	Phases             []NativeTransportPhase       `json:"phases"`
}

// NativeTransportAnalysis is the source-lifetime request and receive
// population. It does not treat decoding or callback completion as ledger
// validation, selection, transaction commit or application publication.
type NativeTransportAnalysis struct {
	Timings  []NativeTransportHostTiming `json:"timings"`
	Requests []NativeRequestWrite        `json:"requests"`
	Bodies   []NativeBodyReceive         `json:"bodies"`
	Frames   []NativeBodyReceive         `json:"frames"`
}

func nativeTransportPhase(
	o experiment.NativeObservation,
	name, from, to string,
) (NativeTransportPhase, error) {
	r := NativeTransportPhase{Name: name, From: from, To: to}
	var a, b *experiment.NativeEvent
	for i := range o.Events {
		event := &o.Events[i]
		if event.Name == from {
			if a != nil {
				return r, errors.New("duplicate native transport phase start")
			}
			a = event
		}
		if event.Name == to {
			if b != nil {
				return r, errors.New("duplicate native transport phase end")
			}
			b = event
		}
	}
	if a == nil || b == nil {
		r.Unavailable = "native phase boundary was not observed"
		return r, nil
	}
	if !o.Clock.Recorded || !o.Clock.Monotonic || o.Clock.OriginUTC == nil ||
		o.Clock.OriginUTC.IsZero() ||
		!a.ClockRecorded ||
		!a.Monotonic ||
		a.OffsetNS == nil ||
		!b.ClockRecorded ||
		!b.Monotonic ||
		b.OffsetNS == nil {
		r.Unavailable = "native monotonic phase offsets are unavailable"
		return r, nil
	}
	duration, err := hostClockSubtract(*b.OffsetNS, *a.OffsetNS)
	if err != nil || duration < 0 {
		return r, errors.New("native transport phase reverses or overflows")
	}
	r.FromNS, r.ToNS = a.OffsetNS, b.OffsetNS
	r.DurationNS = &duration
	return r, nil
}

func transportPhases(
	o experiment.NativeObservation,
	spec [][3]string,
) ([]NativeTransportPhase, error) {
	var phases []NativeTransportPhase
	for _, entry := range spec {
		phase, err := nativeTransportPhase(o, entry[0], entry[1], entry[2])
		if err != nil {
			return nil, err
		}
		phases = append(phases, phase)
	}
	return phases, nil
}

func transportIdentity(
	o experiment.NativeObservation,
) (string, uint64, uint64, error) {
	if o.Source == "" || o.Sequence == 0 {
		return "", 0, 0, errors.New(
			"transport observation lacks source identity",
		)
	}
	var connection string
	if err := nativeValue(o.Attributes, "peer.connection_id", &connection); err != nil {
		return "", 0, 0, err
	}
	session, err := nativeUnsignedValue(o.Attributes, "peer.session")
	if err != nil || session == 0 {
		return "", 0, 0, errors.New(
			"transport observation lacks its peer incarnation",
		)
	}
	request, err := nativeUnsignedValue(o.Attributes, "request.id")
	return connection, session, request, err
}

// ReduceNativeTransport joins by exporter source, full connection identity,
// block-fetch peer incarnation and request ID. Export completion order is not
// request order, and matching just a hash or a slot cannot establish membership.
func ReduceNativeTransport(
	observations []experiment.NativeObservation,
) (*NativeTransportAnalysis, error) {
	result := &NativeTransportAnalysis{}
	attempts := map[string][]int{}
	seen := map[string]bool{}
	key := func(source, connection string, session, request uint64) string {
		return fmt.Sprintf("%s/%s/%d/%d", source, connection, session, request)
	}
	for _, o := range observations {
		if !slices.Contains(
			[]string{
				"blockfetch.request.transport",
				"blockfetch.body.transport",
				"blockfetch.frame.transport",
			},
			o.Name,
		) {
			continue
		}
		connection, session, request, err := transportIdentity(o)
		if err != nil {
			return nil, err
		}
		observationKey := fmt.Sprintf("%s/%d", o.Source, o.Sequence)
		if seen[observationKey] {
			return nil, errors.New("duplicate native transport source sequence")
		}
		seen[observationKey] = true
		if o.Name == "blockfetch.request.transport" {
			row := NativeRequestWrite{
				Observation: o,
				Connection:  connection,
				Session:     session,
				Request:     request,
			}
			if row.Attempt, err = nativeUnsignedValue(o.Attributes, "write.attempt"); err != nil ||
				row.Attempt == 0 {
				return nil, errors.New(
					"native request write lacks its attempt identity",
				)
			}
			if err = nativeValue(o.Attributes, "write.failure", &row.Failure); err != nil ||
				row.Failure > 4 {
				return nil, errors.New("unknown native request-write failure")
			}
			if request == 0 {
				if row.Failure != uint64(muxer.WriteFailureCanceled) &&
					row.Failure != uint64(muxer.WriteFailureEnqueue) {
					return nil, errors.New(
						"unassigned native request lacks a pre-admission failure",
					)
				}
				failures := 0
				for _, event := range o.Events {
					switch event.Name {
					case "write_failed":
						failures++
					case "enqueue_started",
						"dequeued",
						"write_started",
						"write_completed":
						return nil, errors.New(
							"unassigned native request claims queue or write activity",
						)
					}
				}
				if failures != 1 {
					return nil, errors.New(
						"unassigned native request lacks one terminal failure boundary",
					)
				}
			}
			if row.Start, err = nativeRangePoint(o.Attributes, "request.start"); err != nil {
				return nil, err
			}
			if row.End, err = nativeRangePoint(o.Attributes, "request.end"); err != nil {
				return nil, err
			}
			phaseSpec := [][3]string{
				{"enqueue", "enqueue_started", "dequeued"},
				{"dequeue_to_write", "dequeued", "write_started"},
				{"transport_write", "write_started", "write_completed"},
				{"transport_write_failure", "write_started", "write_failed"},
			}
			row.Phases, err = transportPhases(o, phaseSpec)
			if err != nil {
				return nil, err
			}
			if request != 0 {
				k := key(o.Source, connection, session, request)
				attempts[k] = append(attempts[k], len(result.Requests))
			}
			result.Requests = append(result.Requests, row)
			continue
		}
		row := NativeBodyReceive{
			Observation:     o,
			Connection:      connection,
			Session:         session,
			Request:         request,
			CompressedFrame: o.Name == "blockfetch.frame.transport",
		}
		for _, field := range []struct {
			name   string
			target *uint64
		}{
			{"receive.id", &row.Receive},
			{"receive.frame_id", &row.Frame},
			{"receive.frame_index", &row.FrameIndex},
			{"receive.frame.blocks", &row.FrameBlocks},
			{"request.block_index", &row.RangeIndex},
		} {
			if *field.target, err = nativeUnsignedValue(o.Attributes, field.name); err != nil {
				return nil, err
			}
		}
		if err = nativeValue(o.Attributes, "receive.failure", &row.Failure); err != nil {
			return nil, err
		}
		if row.Receive == 0 || row.Failure > 9 {
			return nil, errors.New(
				"native receive lacks identity or has unknown failure",
			)
		}
		if err = nativeValue(o.Attributes, "receive.outcome", &row.Outcome); err != nil {
			return nil, err
		}
		if !slices.Contains(
			[]string{
				"completed",
				"rejected",
				"interrupted",
				"abandoned_before_handler",
				"unfinished",
			},
			row.Outcome,
		) {
			return nil, errors.New("unknown native receive outcome")
		}
		var hasPoint bool
		if err = nativeValue(o.Attributes, "receive.has_point", &hasPoint); err != nil {
			return nil, err
		}
		if hasPoint {
			point, err := nativeRangePoint(o.Attributes, "block")
			if err != nil || point.Genesis {
				return nil, errors.New(
					"body receive lacks its full non-origin block point",
				)
			}
			row.Point = &point
		}
		phaseSpec := [][3]string{
			{"ingress_queue", "received", "handling_started"},
			{"wrapper_decode", "wrapper_started", "wrapper_completed"},
			{"body_decode", "decode_started", "decode_completed"},
			{"consumer_callback", "callback_started", "callback_completed"},
			{"handler", "handling_started", "handler_completed"},
		}
		row.Phases, err = transportPhases(o, phaseSpec)
		if err != nil {
			return nil, err
		}
		if row.CompressedFrame {
			result.Frames = append(result.Frames, row)
		} else {
			result.Bodies = append(result.Bodies, row)
		}
	}
	for _, population := range [][]NativeBodyReceive{result.Bodies, result.Frames} {
		for i := range population {
			row := &population[i]
			if row.Request == 0 {
				row.RequestUnavailable = "receive had no correlated request"
				continue
			}
			candidates := attempts[key(row.Observation.Source, row.Connection, row.Session, row.Request)]
			if len(candidates) != 1 {
				row.RequestUnavailable = "receive has no unique native request attempt"
				continue
			}
			request := result.Requests[candidates[0]]
			failure := request.Failure
			row.RequestFailure = &failure
			var start, end ReferencePoint
			var err error
			if start, err = nativeRangePoint(row.Observation.Attributes, "request.start"); err != nil {
				return nil, err
			}
			if end, err = nativeRangePoint(row.Observation.Attributes, "request.end"); err != nil {
				return nil, err
			}
			if start != request.Start || end != request.End {
				return nil, errors.New(
					"body receive differs from its native requested range",
				)
			}
			attempt := request.Attempt
			row.RequestAttempt = &attempt
		}
	}
	return result, nil
}
