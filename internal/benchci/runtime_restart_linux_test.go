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
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func runtimeRestartFixture(
	t *testing.T,
) (runtimeAction, []experiment.Record, experiment.ProcessIdentity, MeasurementWindow) {
	t.Helper()
	a := runtimeAction{
		ID:                "restart",
		Node:              "dingo",
		Kind:              "restart",
		AtNS:              60_000_000_000,
		TimeoutNS:         30_000_000_000,
		MaximumLatenessNS: 1_000_000_000,
		BarkURL:           "http://127.0.0.1:5199",
		MinimumMempool:    1,
	}
	identity := experiment.ProcessIdentity{
		PID:        27,
		BootID:     "boot",
		StartTicks: 20,
		SHA256:     strings.Repeat("a", 64),
	}
	var rows []experiment.Record
	add := func(kind string, elapsed int64, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(
			rows,
			experiment.Record{
				Source:    a.Node,
				Kind:      kind,
				Sequence:  uint64(len(rows)) + 1,
				ElapsedNS: elapsed,
				Data:      raw,
			},
		)
	}
	add(
		"action.start",
		61_000_000_000,
		map[string]any{"action": a, "lateness_ns": 0},
	)
	add(
		"restart.accepted",
		61_001_000_000,
		map[string]any{
			"effectiveTimeout": "30s",
			"deadline":         "2026-12-01T16:26:09Z",
		},
	)
	add(
		"restart.ready",
		66_000_000_000,
		map[string]any{"state": "LIFECYCLE_STATE_RUNNING"},
	)
	add(
		"restart.native_lifetimes",
		66_001_000_000,
		map[string]any{
			"before":           []string{"old"},
			"after":            []string{"new", "old"},
			"process_identity": identity,
		},
	)
	add(
		"action.end",
		66_002_000_000,
		map[string]any{
			"id":          a.ID,
			"complete":    true,
			"error":       "",
			"duration_ns": int64(5_002_000_000),
		},
	)
	return a, rows, identity, MeasurementWindow{
		StartNS: 1_000_000_000,
		EndNS:   121_000_000_000,
	}
}

func TestRuntimeRestartSeparatesReexecFromKernelProcessIdentity(t *testing.T) {
	t.Parallel()
	a, rows, identity, window := runtimeRestartFixture(t)
	result, err := qualifyRuntimeRestarts(
		[]runtimeAction{a},
		rows,
		identity,
		[]string{"new", "old"},
		window,
	)
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, a.ID, result[0].ActionID)
	require.Equal(t, rows[0].ElapsedNS, result[0].StartNS)
	require.Equal(t, rows[4].ElapsedNS, result[0].EndNS)
	require.Equal(t, []string{"old"}, result[0].BeforeSources)
	require.Equal(t, []string{"new", "old"}, result[0].AfterSources)
	for _, tc := range []struct {
		start, end int64
		epoch      uint64
		action     string
	}{
		{60_999_999_998, 60_999_999_999, 1, ""},
		{60_999_999_999, 61_000_000_000, 0, "restart"},
		{62_000_000_000, 62_001_000_000, 0, "restart"},
		{66_002_000_000, 66_002_000_001, 0, "restart"},
		{66_002_000_001, 66_002_000_002, 2, ""},
	} {
		epoch, action := runtimeSampleLifetime(
			experiment.GoRuntimeSample{
				ReadStartNS: tc.start,
				ReadEndNS:   tc.end,
			},
			result,
		)
		require.Equal(t, tc.action, action)
		if tc.epoch == 0 {
			require.Nil(t, epoch)
		} else {
			require.NotNil(t, epoch)
			require.Equal(t, tc.epoch, *epoch)
		}
	}
}

func TestRuntimeRestartRejectsUnverifiedBoundaries(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"no plan", "wrong plan", "no start", "no acceptance", "no ready", "no source witness", "no end", "failed end", "wrong identity", "unknown SDK", "missing SDK", "duplicate SDK", "missing lateness", "noncontroller", "wrong source", "late action", "wrong state", "bad acceptance", "duplicate start", "duplicate end"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			a, rows, identity, window := runtimeRestartFixture(t)
			actions := []runtimeAction{a}
			sources := []string{"new", "old"}
			edit := func(index int, key string, value any) {
				var d map[string]any
				require.NoError(t, json.Unmarshal(rows[index].Data, &d))
				if value == nil {
					delete(d, key)
				} else {
					d[key] = value
				}
				raw, err := json.Marshal(d)
				require.NoError(t, err)
				rows[index].Data = raw
			}
			switch change {
			case "no plan":
				actions = nil
			case "wrong plan":
				actions[0].MinimumMempool = 2
			case "no start":
				rows = rows[1:]
			case "no acceptance":
				rows = append(rows[:1], rows[2:]...)
			case "no ready":
				rows = append(rows[:2], rows[3:]...)
			case "no source witness":
				rows = append(rows[:3], rows[4:]...)
			case "no end":
				rows = rows[:4]
			case "failed end":
				edit(4, "complete", false)
			case "wrong identity":
				identity.PID++
			case "unknown SDK":
				sources = []string{"old"}
			case "missing SDK":
				edit(3, "before", []string{})
			case "duplicate SDK":
				edit(3, "after", []string{"old", "old"})
			case "missing lateness":
				edit(0, "lateness_ns", nil)
			case "noncontroller":
				rows[3].Session = 1
			case "wrong source":
				rows[3].Source = "other"
			case "late action":
				edit(0, "lateness_ns", a.MaximumLatenessNS+1)
			case "wrong state":
				edit(2, "state", "LIFECYCLE_STATE_STOPPED")
			case "bad acceptance":
				edit(1, "effectiveTimeout", "invalid")
			case "duplicate start":
				rows = append([]experiment.Record{rows[0]}, rows...)
			case "duplicate end":
				rows = append(rows, rows[4])
			}
			result, err := qualifyRuntimeRestarts(
				actions,
				rows,
				identity,
				sources,
				window,
			)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestRecordedRuntimeRejectsAnUnplannedCounterReset(t *testing.T) {
	t.Parallel()
	first := experiment.GoRuntimeSample{
		Complete:    true,
		ReadStartNS: 1,
		ReadEndNS:   2,
		Exposition:  []byte(goRuntimeVector),
	}
	second := first
	second.ReadStartNS = 3
	second.ReadEndNS = 4
	second.Exposition = []byte(
		strings.Replace(goRuntimeVector, "9876", "9875", 1),
	)
	capture := resourceNodeCapture{
		plan: resourceNodePlan{
			GoRuntimeSampling: &experiment.GoRuntimeSampling{},
		},
		goRuntimeFinal:   true,
		goRuntimeSamples: []experiment.GoRuntimeSample{first, second},
	}
	require.ErrorContains(
		t,
		capture.finishGoRuntime(MeasurementWindow{StartNS: 0, EndNS: 10}),
		"counter decreased",
	)
}

func TestRuntimeRestartRejectsUnplannedNativeLifetime(t *testing.T) {
	t.Parallel()
	_, _, identity, window := runtimeRestartFixture(t)
	result, err := qualifyRuntimeRestarts(
		nil,
		nil,
		identity,
		[]string{"first"},
		window,
	)
	require.NoError(t, err)
	require.Empty(t, result)
	_, err = qualifyRuntimeRestarts(
		nil,
		nil,
		identity,
		[]string{"first", "second"},
		window,
	)
	require.ErrorContains(t, err, "unaccounted runtime restart history")
}
