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
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func transportFixture(t *testing.T) []experiment.NativeObservation {
	t.Helper()
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pointer := func(n int64) *int64 { return &n }
	row := func(name string, sequence uint64, start, end int64, events map[string]int64) experiment.NativeObservation {
		attrs := map[string]json.RawMessage{}
		for k, v := range map[string]any{"peer.connection_id": "127.0.0.1:5101<->127.0.0.1:5102", "peer.session": "5", "request.id": "7", "request.start.slot": "0", "request.start.hash": strings.Repeat("a", 64), "request.end.slot": "20", "request.end.hash": strings.Repeat("b", 64)} {
			attrs[k], _ = json.Marshal(v)
		}
		o := experiment.NativeObservation{
			Name:     name,
			Source:   "source",
			Sequence: sequence,
			StartUTC: origin.Add(time.Duration(start)),
			EndUTC:   origin.Add(time.Duration(end)),
			Clock: experiment.NativeClock{
				Recorded:  true,
				Monotonic: true,
				OriginUTC: &origin,
				StartNS:   pointer(start),
				EndNS:     pointer(end),
			},
			Attributes: attrs,
		}
		for name, offset := range events {
			o.Events = append(
				o.Events,
				experiment.NativeEvent{
					Name:          name,
					UTC:           origin.Add(time.Duration(offset)),
					ClockRecorded: true,
					Monotonic:     true,
					OffsetNS:      pointer(offset),
				},
			)
		}
		return o
	}
	request := row(
		"blockfetch.request.transport",
		1,
		100,
		200,
		map[string]int64{
			"enqueue_started": 100,
			"dequeued":        150,
			"write_started":   170,
			"write_completed": 200,
		},
	)
	request.Attributes["write.attempt"] = json.RawMessage(`"1"`)
	request.Attributes["write.failure"] = json.RawMessage(`0`)
	body := row(
		"blockfetch.body.transport",
		2,
		210,
		350,
		map[string]int64{
			"received":           210,
			"handling_started":   230,
			"wrapper_started":    240,
			"wrapper_completed":  250,
			"decode_started":     260,
			"decode_completed":   300,
			"callback_started":   320,
			"callback_completed": 340,
			"handler_completed":  350,
		},
	)
	for k, v := range map[string]any{"receive.id": "10", "receive.frame_id": "0", "receive.frame_index": "0", "receive.frame.blocks": "0", "receive.failure": uint64(0), "request.block_index": "0", "receive.outcome": "completed", "receive.has_point": true, "block.slot": "20", "block.hash": strings.Repeat("b", 64)} {
		body.Attributes[k], _ = json.Marshal(v)
	}
	return []experiment.NativeObservation{request, body}
}

func TestNativeTransportRetainsNativeQueueDecodeAndCallbackPhases(
	t *testing.T,
) {
	t.Parallel()
	rows := transportFixture(t)
	slices.Reverse(rows)
	got, err := ReduceNativeTransport(rows)
	require.NoError(t, err)
	require.Len(t, got.Requests, 1)
	require.Len(t, got.Bodies, 1)
	require.Empty(t, got.Frames)
	for i, want := range []int64{50, 20, 30} {
		require.Equal(t, want, *got.Requests[0].Phases[i].DurationNS)
	}
	require.Nil(t, got.Requests[0].Phases[3].DurationNS)
	require.NotEmpty(t, got.Requests[0].Phases[3].Unavailable)
	for i, want := range []int64{20, 10, 40, 20, 120} {
		require.Equal(t, want, *got.Bodies[0].Phases[i].DurationNS)
	}
	require.EqualValues(t, 1, *got.Bodies[0].RequestAttempt)
	require.Zero(t, *got.Bodies[0].RequestFailure)
	require.EqualValues(t, 20, got.Bodies[0].Point.Slot)
	require.Empty(t, got.Bodies[0].RequestUnavailable)
}

func TestNativeTransportCannotSubstituteWallTimeOrCrossRequestIncarnations(
	t *testing.T,
) {
	t.Parallel()
	for _, name := range []string{"wall-only", "missing-offset", "missing-clock-contract", "source", "session", "connection", "ambiguous-attempt"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := transportFixture(t)
			switch name {
			case "wall-only":
				rows[1].Clock.Monotonic = false
			case "missing-offset":
				for i := range rows[1].Events {
					rows[1].Events[i].OffsetNS = nil
				}
			case "missing-clock-contract":
				rows[1].Clock.Recorded = false
			case "source":
				rows[1].Source = "other-source"
			case "session":
				rows[1].Attributes["peer.session"] = json.RawMessage(`"6"`)
			case "connection":
				rows[1].Attributes["peer.connection_id"] = json.RawMessage(
					`"127.0.0.1:5101<->127.0.0.1:5103"`,
				)
			case "ambiguous-attempt":
				duplicate := rows[0]
				duplicate.Sequence = 3
				rows = append(rows, duplicate)
			}
			got, err := ReduceNativeTransport(rows)
			require.NoError(t, err)
			if name == "wall-only" || name == "missing-offset" ||
				name == "missing-clock-contract" {
				for _, p := range got.Bodies[0].Phases {
					require.Nil(t, p.DurationNS)
					require.NotEmpty(t, p.Unavailable)
				}
			} else {
				require.Nil(t, got.Bodies[0].RequestAttempt)
				require.NotEmpty(t, got.Bodies[0].RequestUnavailable)
			}
		})
	}
}

func TestNativeTransportRetainsFailedWriteReceiptsAndAbandonedCompressedPopulations(
	t *testing.T,
) {
	t.Parallel()
	rows := transportFixture(t)
	rows[0].Attributes["write.failure"] = json.RawMessage(`1`)
	for i := range rows[0].Events {
		if rows[0].Events[i].Name == "write_completed" {
			rows[0].Events[i].Name = "write_failed"
		}
	}
	got, err := ReduceNativeTransport(rows)
	require.NoError(t, err)
	require.EqualValues(t, 1, *got.Bodies[0].RequestFailure)
	require.Nil(t, got.Requests[0].Phases[2].DurationNS)
	require.EqualValues(t, 30, *got.Requests[0].Phases[3].DurationNS)
	for _, outcome := range []string{"abandoned_before_handler", "interrupted", "rejected"} {
		rows := transportFixture(t)
		rows[1].Attributes["receive.outcome"], _ = json.Marshal(outcome)
		rows[1].Events = nil
		got, err := ReduceNativeTransport(rows)
		require.NoError(t, err)
		require.Equal(t, outcome, got.Bodies[0].Outcome)
		for _, p := range got.Bodies[0].Phases {
			require.Nil(t, p.DurationNS)
		}
	}
	rows = transportFixture(t)
	rows[1].Name = "blockfetch.frame.transport"
	rows[1].Attributes["receive.has_point"] = json.RawMessage(`false`)
	got, err = ReduceNativeTransport(rows)
	require.NoError(t, err)
	require.Empty(t, got.Bodies)
	require.Len(t, got.Frames, 1)
	require.True(t, got.Frames[0].CompressedFrame)
}

func TestNativeTransportRejectsRangeSubstitutionDuplicateAndNegativePhase(
	t *testing.T,
) {
	t.Parallel()
	for _, name := range []string{"range-hash", "duplicate-record", "negative-phase", "duplicate-event", "unknown-outcome", "unknown-failure"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := transportFixture(t)
			switch name {
			case "range-hash":
				rows[1].Attributes["request.end.hash"] = json.RawMessage(
					`"` + strings.Repeat("c", 64) + `"`,
				)
			case "duplicate-record":
				rows = append(rows, rows[1])
			case "negative-phase":
				for i := range rows[1].Events {
					if rows[1].Events[i].Name == "decode_completed" {
						v := int64(250)
						rows[1].Events[i].OffsetNS = &v
					}
				}
			case "duplicate-event":
				rows[1].Events = append(rows[1].Events, rows[1].Events[0])
			case "unknown-outcome":
				rows[1].Attributes["receive.outcome"] = json.RawMessage(
					`"unknown"`,
				)
			case "unknown-failure":
				rows[0].Attributes["write.failure"] = json.RawMessage(`5`)
			}
			got, err := ReduceNativeTransport(rows)
			require.Error(t, err)
			require.Nil(t, got)
		})
	}
}

func TestNativeTransportElapsedTimesSurviveARecordedWallClockStep(
	t *testing.T,
) {
	t.Parallel()
	rows := transportFixture(t)
	for i := range rows[1].Events {
		if rows[1].Events[i].Name == "callback_completed" {
			rows[1].Events[i].UTC = rows[1].Events[i].UTC.Add(10 * time.Second)
		}
	}
	got, err := ReduceNativeTransport(rows)
	require.NoError(t, err)
	require.Equal(t, int64(20), *got.Bodies[0].Phases[3].DurationNS)
}

func TestNativeTransportRetainsAttemptsRejectedBeforeProtocolAdmission(t *testing.T) {
	t.Parallel()
	rows := transportFixture(t)
	for i, failure := range []uint64{2, 4} {
		attempt := rows[0]
		attempt.Sequence = uint64(3 + i)
		attempt.Attributes = maps.Clone(attempt.Attributes)
		attempt.Attributes["request.id"] = json.RawMessage(`"0"`)
		attempt.Attributes["write.attempt"], _ = json.Marshal(fmt.Sprint(i + 2))
		attempt.Attributes["write.failure"], _ = json.Marshal(failure)
		attempt.Events = nil
		for _, event := range rows[0].Events {
			if event.Name == "write_completed" {
				event.Name = "write_failed"
				attempt.Events = append(attempt.Events, event)
			}
		}
		rows = append(rows, attempt)
	}
	result, err := ReduceNativeTransport(rows)
	require.NoError(t, err)
	require.Len(t, result.Requests, 3)
	for index, request := range result.Requests[1:] {
		require.Zero(t, request.Request)
		require.EqualValues(t, index+2, request.Attempt)
		require.EqualValues(t, []uint64{2, 4}[index], request.Failure)
		require.Len(t, request.Observation.Events, 1)
		require.Equal(t, "write_failed", request.Observation.Events[0].Name)
		for _, phase := range request.Phases {
			require.Nil(t, phase.DurationNS)
			require.NotEmpty(t, phase.Unavailable)
		}
	}
	require.EqualValues(t, 1, *result.Bodies[0].RequestAttempt)
	require.Zero(t, *result.Bodies[0].RequestFailure)
	require.Empty(t, result.Bodies[0].RequestUnavailable)
}

func TestNativeTransportRejectsUnassignedRequestContradictions(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"success", "transport failure", "abandoned", "enqueue", "dequeue", "write start", "write completed", "missing terminal", "duplicate terminal"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			row := transportFixture(t)[0]
			row.Attributes["request.id"] = json.RawMessage(`"0"`)
			row.Attributes["write.failure"] = json.RawMessage(`4`)
			var terminal experiment.NativeEvent
			for _, event := range row.Events {
				if event.Name == "write_completed" {
					terminal = event
					terminal.Name = "write_failed"
				}
			}
			row.Events = []experiment.NativeEvent{terminal}
			switch cause {
			case "success":
				row.Attributes["write.failure"] = json.RawMessage(`0`)
			case "transport failure":
				row.Attributes["write.failure"] = json.RawMessage(`1`)
			case "abandoned":
				row.Attributes["write.failure"] = json.RawMessage(`3`)
			case "enqueue", "dequeue", "write start", "write completed":
				extra := terminal
				extra.Name = map[string]string{"enqueue": "enqueue_started", "dequeue": "dequeued", "write start": "write_started", "write completed": "write_completed"}[cause]
				row.Events = append(row.Events, extra)
			case "missing terminal":
				row.Events = nil
			case "duplicate terminal":
				row.Events = append(row.Events, terminal)
			}
			_, err := ReduceNativeTransport([]experiment.NativeObservation{row})
			require.Error(t, err)
		})
	}
}
