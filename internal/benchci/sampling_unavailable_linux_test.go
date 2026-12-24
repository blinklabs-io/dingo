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

func unavailableReadFixture(t *testing.T) resourceNodeCapture {
	t.Helper()
	native := &experiment.NativeCapture{}
	decoder := json.NewDecoder(bytes.NewReader(resourceNativeStream(t)))
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		require.NoError(t, native.Observe(raw))
	}
	require.NoError(t, native.Verify())
	a, rows, identity, _ := runtimeRestartFixture(t)
	a.Kind = "restore"
	a.SnapshotFrom = "snapshot"
	raw, err := json.Marshal(map[string]any{"action": a, "lateness_ns": 0})
	require.NoError(t, err)
	rows[0].Data = raw
	rows = []experiment.Record{rows[0], rows[len(rows)-1]}
	return resourceNodeCapture{
		plan: resourceNodePlan{
			Process:       experiment.ProcessSpec{Name: "dingo", Generation: 1},
			Mode:          "managed",
			RequireNative: true,
		},
		result:            NodeResources{Identity: identity},
		native:            native,
		runtimeActions:    []runtimeAction{a},
		runtimeActionRows: rows,
	}
}

func TestUnavailableSamplerReadRequiresSuccessfulOwnedAction(t *testing.T) {
	t.Parallel()
	n := unavailableReadFixture(t)
	w := MeasurementWindow{StartNS: 1_000_000_000, EndNS: 121_000_000_000}
	read := ReadBracket{StartNS: 62_000_000_000, EndNS: 62_001_000_000}
	result, err := n.unavailableRead(
		"mempool",
		"restart",
		"endpoint_absent",
		"dial: no such file",
		62,
		read.StartNS,
		read,
		w,
	)
	require.NoError(t, err)
	require.Equal(t, "inside", result.Location)
	require.Equal(t, "restart", result.ActionID)
	require.EqualValues(t, 62, result.Sequence)
	for _, change := range []string{"no native", "no plan", "attach", "no end", "failed action", "wrong action", "wrong source", "outside interval", "wrong kind"} {
		t.Run(change, func(t *testing.T) {
			n := unavailableReadFixture(t)
			kind, action := "endpoint_absent", "restart"
			r := read
			switch change {
			case "no native":
				n.native = nil
			case "no plan":
				n.runtimeActions = nil
			case "attach":
				n.plan.Mode = "attach"
			case "no end":
				n.runtimeActionRows = n.runtimeActionRows[:1]
			case "failed action":
				n.runtimeActionRows[1].Data = json.RawMessage(
					`{"id":"restart","complete":false,"error":"failed","duration_ns":1}`,
				)
			case "wrong action":
				action = "other"
			case "wrong source":
				n.runtimeActionRows[1].Source = "other"
			case "outside interval":
				r.EndNS = 70_000_000_000
			case "wrong kind":
				kind = "timeout"
			}
			_, err := n.unavailableRead(
				"mempool",
				action,
				kind,
				"absent",
				62,
				r.StartNS,
				r,
				w,
			)
			require.Error(t, err)
		})
	}
}

func TestUnavailableSamplerReadsNeverBecomeEmptyMeasurements(t *testing.T) {
	t.Parallel()
	for _, sampler := range []string{"mempool", "go_runtime"} {
		t.Run(sampler, func(t *testing.T) {
			t.Parallel()
			n := unavailableReadFixture(t)
			n.result.Identity.Attestation = "running-image"
			window := MeasurementWindow{
				StartNS: 1_000_000_000,
				EndNS:   121_000_000_000,
			}
			if sampler == "mempool" {
				n.plan.MempoolSampling = &experiment.MempoolSampling{
					PeriodNS:      1_000_000_000,
					ReadTimeoutNS: 500_000_000,
				}
				n.mempoolFinal = true
				n.mempoolSamples = []experiment.MempoolSample{
					{
						Identity:        n.result.Identity,
						Sequence:        1,
						Endpoint:        "/node.socket",
						ScheduledNS:     2_000_000_000,
						ReadStartNS:     2_000_000_001,
						AcquireStartNS:  2_000_000_002,
						AcquireEndNS:    2_000_000_003,
						ReadEndNS:       2_000_000_004,
						Complete:        true,
						SlotUnavailable: "not exposed",
					},
					{
						Identity:          n.result.Identity,
						Sequence:          62,
						Endpoint:          "/node.socket",
						ScheduledNS:       62_000_000_000,
						ReadStartNS:       62_000_000_001,
						ReadEndNS:         62_001_000_000,
						Complete:          false,
						Error:             "dial: absent",
						UnavailableAction: "restart",
						UnavailableKind:   "endpoint_absent",
					},
				}
				require.NoError(t, n.finishMempool(window))
				require.Len(t, n.result.MempoolSamples, 1)
				n.mempoolSamples[1].Count = 1
				require.ErrorContains(
					t,
					n.finishMempool(window),
					"unexpected acquired mempool state",
				)
			} else {
				n.plan.GoRuntimeSampling = &experiment.GoRuntimeSampling{}
				n.goRuntimeFinal = true
				n.goRuntimeSamples = []experiment.GoRuntimeSample{{Sequence: 1, ScheduledNS: 2_000_000_000, ReadStartNS: 2_000_000_001, ReadEndNS: 2_000_000_002, Complete: true, Exposition: []byte(goRuntimeVector)}, {Sequence: 62, ScheduledNS: 62_000_000_000, ReadStartNS: 62_000_000_001, ReadEndNS: 62_001_000_000, Complete: false, Error: "dial: absent", UnavailableAction: "restart", UnavailableKind: "endpoint_absent"}}
				require.NoError(t, n.finishGoRuntime(window))
				require.Len(t, n.result.GoRuntime, 1)
				n.goRuntimeSamples[1].Exposition = []byte("unexpected")
				require.ErrorContains(t, n.finishGoRuntime(window), "unexpected metrics payload")
			}
			require.Len(t, n.result.UnavailableSamplerReads, 1)
			require.Equal(
				t,
				sampler,
				n.result.UnavailableSamplerReads[0].Sampler,
			)
		})
	}
}

func TestUnavailableRestoreReadRejectsUnqualifiedSchedule(t *testing.T) {
	t.Parallel()
	window := MeasurementWindow{StartNS: 1_000_000_000, EndNS: 121_000_000_000}
	read := ReadBracket{StartNS: 62_000_000_000, EndNS: 62_001_000_000}
	for _, change := range []string{"missing lateness", "negative lateness", "late", "early start", "outside window", "negative declaration", "no lateness bound", "timeout outside window"} {
		t.Run(change, func(t *testing.T) {
			node := unavailableReadFixture(t)
			start := &node.runtimeActionRows[0]
			var data map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(start.Data, &data))
			switch change {
			case "missing lateness":
				delete(data, "lateness_ns")
			case "negative lateness":
				data["lateness_ns"] = json.RawMessage(`-1`)
			case "late":
				raw, err := json.Marshal(
					node.runtimeActions[0].MaximumLatenessNS + 1,
				)
				require.NoError(t, err)
				data["lateness_ns"] = raw
			case "early start":
				start.ElapsedNS = window.StartNS + node.runtimeActions[0].AtNS - 1
			case "outside window":
				start.ElapsedNS = window.EndNS
			case "negative declaration":
				node.runtimeActions[0].AtNS = -1
			case "no lateness bound":
				node.runtimeActions[0].MaximumLatenessNS = 0
			case "timeout outside window":
				node.runtimeActions[0].TimeoutNS = window.EndNS - window.StartNS + 1
			}
			action, err := json.Marshal(node.runtimeActions[0])
			require.NoError(t, err)
			data["action"] = action
			start.Data, err = json.Marshal(data)
			require.NoError(t, err)
			_, err = node.unavailableRead(
				"go_runtime",
				"restart",
				"endpoint_absent",
				"dial absent",
				62,
				read.StartNS,
				read,
				window,
			)
			require.Error(t, err)
		})
	}
}
