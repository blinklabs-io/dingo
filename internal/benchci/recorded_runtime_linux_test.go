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
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestRecordedGoRuntimePreservesNullExpositionForAbsentEndpoint(
	t *testing.T,
) {
	t.Parallel()
	for _, variant := range []string{"absent", "missing field", "claimed complete"} {
		t.Run(variant, func(t *testing.T) {
			plan := &experiment.GoRuntimeSampling{
				Address:       "127.0.0.1:12798",
				PeriodNS:      1_000_000_000,
				ReadTimeoutNS: 500_000_000,
				MaximumBytes:  2097152,
			}
			n := resourceNodeCapture{
				plan: resourceNodePlan{GoRuntimeSampling: plan},
				result: NodeResources{
					Identity: experiment.ProcessIdentity{PID: 28},
				},
			}
			n.plan.Endpoint.IsDingo = true
			start := int64(1_000_000_000)
			n.goRuntimeStart = &start
			sample := experiment.GoRuntimeSample{
				Identity:          n.result.Identity,
				Sequence:          1,
				Address:           plan.Address,
				ScheduledNS:       start,
				ReadStartNS:       start + 1,
				ReadEndNS:         start + 2,
				Complete:          false,
				Error:             "dial tcp4 127.0.0.1:12798: connect: connection refused",
				UnavailableAction: "restart-loaded",
				UnavailableKind:   "endpoint_absent",
			}
			raw, err := json.Marshal(sample)
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &fields))
			require.JSONEq(t, "null", string(fields["exposition"]))
			if variant == "missing field" {
				delete(fields, "exposition")
			}
			if variant == "claimed complete" {
				fields["complete"] = json.RawMessage("true")
			}
			raw, err = json.Marshal(fields)
			require.NoError(t, err)
			err = n.observeGoRuntime(
				experiment.Record{
					Kind:      "go_runtime.sample",
					ElapsedNS: start + 3,
					Data:      raw,
				},
			)
			if variant != "absent" {
				require.Error(t, err)
				require.Empty(t, n.goRuntimeSamples)
				return
			}
			require.NoError(t, err)
			require.Equal(
				t,
				[]experiment.GoRuntimeSample{sample},
				n.goRuntimeSamples,
			)
			require.Empty(t, n.result.GoRuntime)
		})
	}
}

func recordedRuntimeRows(
	t *testing.T,
	rows []experiment.Record,
) []experiment.Record {
	t.Helper()
	var plan resourcePlan
	require.NoError(t, json.Unmarshal(rows[0].Data, &plan))
	plan.Nodes[0].GoRuntimeSampling = &experiment.GoRuntimeSampling{
		Address:       "127.0.0.1:12798",
		PeriodNS:      1_000_000_000,
		ReadTimeoutNS: 100_000_000,
		MaximumBytes:  100000,
	}
	var err error
	rows[0].Data, err = json.Marshal(plan)
	require.NoError(t, err)
	var declaration struct {
		Identity experiment.ProcessIdentity `json:"identity"`
	}
	require.NoError(t, json.Unmarshal(rows[1].Data, &declaration))
	add := func(kind string, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(
			rows,
			experiment.Record{
				Source:  "node",
				Session: 1,
				Kind:    kind,
				Data:    raw,
			},
		)
	}
	add(
		"go_runtime.sampler.start",
		map[string]any{
			"plan":                  plan.Nodes[0].GoRuntimeSampling,
			"controller_elapsed_ns": 1_000_000_000,
		},
	)
	add(
		"go_runtime.sample",
		experiment.GoRuntimeSample{
			Identity:    declaration.Identity,
			Sequence:    1,
			Address:     "127.0.0.1:12798",
			ScheduledNS: 1_000_000_000,
			ReadStartNS: 1_000_000_010,
			ReadEndNS:   1_000_000_020,
			Complete:    true,
			Exposition:  []byte(goRuntimeVector),
		},
	)
	add(
		"go_runtime.sampler.final",
		map[string]any{"samples": 1, "complete": true},
	)
	return rows
}

func TestRecordedGoRuntimeUsesDeclaredOwnedSourceAndWindow(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		true,
		func(rows []experiment.Record) []experiment.Record { return recordedRuntimeRows(t, rows) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes[0].GoRuntime, 1)
	require.Equal(t, "inside", result.Nodes[0].GoRuntime[0].Location)
	require.Equal(
		t,
		float64(1234),
		result.Nodes[0].GoRuntime[0].Diagnostics.HeapAllocatedBytes,
	)
	require.Equal(
		t,
		uint64(7),
		result.Nodes[0].GoRuntime[0].Diagnostics.GCCount,
	)
	require.Equal(
		t,
		[]byte(goRuntimeVector),
		result.Nodes[0].GoRuntime[0].Sample.Exposition,
	)
}

func TestRecordedGoRuntimeRejectsLostSamplesAndSourceSubstitution(
	t *testing.T,
) {
	t.Parallel()
	for _, target := range []string{"go_runtime.sampler.start", "go_runtime.sample", "go_runtime.sampler.final", "identity", "sequence", "deadline", "address", "missing exposition", "final population", "final error"} {
		t.Run(target, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				true,
				func(rows []experiment.Record) []experiment.Record {
					rows = recordedRuntimeRows(t, rows)
					for i, row := range rows {
						if row.Kind == target {
							return append(rows[:i], rows[i+1:]...)
						}
						if row.Kind == "go_runtime.sample" {
							var data map[string]any
							require.NoError(t, json.Unmarshal(row.Data, &data))
							switch target {
							case "identity":
								data["identity"].(map[string]any)["pid"] = 11
							case "sequence":
								data["sequence"] = 2
							case "deadline":
								data["read_end_ns"] = 2_000_000_000
							case "address":
								data["address"] = "127.0.0.1:1"
							case "missing exposition":
								delete(data, "exposition")
							}
							var err error
							rows[i].Data, err = json.Marshal(data)
							require.NoError(t, err)
						}
						if row.Kind == "go_runtime.sampler.final" {
							if target == "final population" {
								rows[i].Data = json.RawMessage(
									`{"samples":2,"complete":true}`,
								)
							}
							if target == "final error" {
								rows[i].Data = json.RawMessage(
									`{"samples":1,"complete":true,"error":"lost"}`,
								)
							}
						}
					}
					return rows
				},
			)
			result, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestRecordedGoRuntimeChecksNativeHistoryWithoutPlannedActions(
	t *testing.T,
) {
	t.Parallel()
	n := unavailableReadFixture(t)
	n.runtimeActions = nil
	n.runtimeActionRows = nil
	n.plan.GoRuntimeSampling = &experiment.GoRuntimeSampling{}
	n.goRuntimeFinal = true
	n.goRuntimeSamples = []experiment.GoRuntimeSample{
		{
			Sequence:    1,
			ScheduledNS: 2_000_000_000,
			ReadStartNS: 2_000_000_001,
			ReadEndNS:   2_000_000_002,
			Complete:    true,
			Exposition:  []byte(goRuntimeVector),
		},
	}
	window := MeasurementWindow{StartNS: 1_000_000_000, EndNS: 121_000_000_000}
	require.NoError(t, n.finishGoRuntime(window))
	require.Len(t, n.native.SourceIDs(), 1)
	decoder := json.NewDecoder(bytes.NewReader(resourceNativeStream(t)))
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.NoError(t, n.native.Observe(raw))
	}
	require.NoError(t, n.native.Verify())
	require.Len(t, n.native.SourceIDs(), 2)
	n.result.GoRuntime = nil
	require.ErrorContains(
		t,
		n.finishGoRuntime(window),
		"unaccounted runtime restart history",
	)
	require.Empty(t, n.result.GoRuntime)
}
