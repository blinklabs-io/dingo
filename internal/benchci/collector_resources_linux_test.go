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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func withRecordedCollector(
	t *testing.T,
	rows []experiment.Record,
	sameProcess bool,
) []experiment.Record {
	t.Helper()
	var process struct {
		Identity experiment.ProcessIdentity `json:"identity"`
		Spec     experiment.ProcessSpec     `json:"spec"`
	}
	require.NoError(t, json.Unmarshal(rows[1].Data, &process))
	process.Spec.Name = "benchmark-collector"
	if !sameProcess {
		process.Identity.PID++
	}
	declaration, err := json.Marshal(
		map[string]any{"process": process.Spec, "pid": process.Identity.PID},
	)
	require.NoError(t, err)
	attachment, err := json.Marshal(process)
	require.NoError(t, err)
	result := []experiment.Record{
		rows[0],
		{
			Source: "controller",
			Kind:   "collector.declaration",
			Data:   declaration,
		},
		{
			Source:  process.Spec.Name,
			Session: 1,
			Kind:    "process.attach",
			Data:    attachment,
		},
	}
	for _, row := range rows[1:] {
		result = append(result, row)
		if row.Source != "node" ||
			(row.Kind != "resource.sampler.start" && row.Kind != "resource.sample" && row.Kind != "resource.sampler.final") {
			continue
		}
		row.Source = process.Spec.Name
		if row.Kind == "resource.sample" {
			var sample experiment.ResourceSample
			require.NoError(t, json.Unmarshal(row.Data, &sample))
			sample.Identity = process.Identity
			sample.CPUSeconds = 100 + sample.CPUSeconds*2
			row.Data, err = json.Marshal(sample)
			require.NoError(t, err)
		}
		result = append(result, row)
	}
	return result
}

func TestCollectorResourcesKeepControllerOutOfNodePopulation(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record { return withRecordedCollector(t, rows, false) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes, 1)
	require.NotNil(t, result.Collector)
	require.False(t, result.Collector.Eligible)
	require.Equal(t, "collector", result.Collector.Implementation)
	require.Equal(t, "collector", result.Collector.Role)
	require.Equal(t, "producer", result.Nodes[0].Role)
	require.NotEqual(
		t,
		result.Nodes[0].Identity.PID,
		result.Collector.Identity.PID,
	)
	require.Len(t, result.Collector.Samples, 5)
	require.Len(t, result.Collector.Intervals, 4)
	require.Equal(t, float64(1), result.Collector.Intervals[1].CPUSeconds)
	require.Equal(t, float64(0.5), result.Nodes[0].Intervals[1].CPUSeconds)
	require.Equal(t, "inside", result.Collector.Intervals[1].Location)
}

func TestCollectorResourcesRejectDaemonAliasingAndLostSamples(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"daemon alias", "missing declaration", "missing attachment", "missing sample", "duplicate declaration", "foreign generation"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					rows = withRecordedCollector(
						t,
						rows,
						name == "daemon alias",
					)
					switch name {
					case "missing declaration":
						rows = append(rows[:1], rows[2:]...)
					case "missing attachment":
						rows = append(rows[:2], rows[3:]...)
					case "duplicate declaration":
						rows = append(rows, rows[1])
					case "foreign generation":
						rows[2].Session = 2
					case "missing sample":
						for i, row := range rows {
							if row.Source == "benchmark-collector" &&
								row.Kind == "resource.sample" {
								rows = append(rows[:i], rows[i+1:]...)
								break
							}
						}
					}
					return rows
				},
			)
			_, err := ReadResourceRecording(directory)
			require.Error(t, err)
		})
	}
}

func pairedResourceFixture(
	t *testing.T,
	rows []experiment.Record,
) []experiment.Record {
	t.Helper()
	for i := range rows {
		switch rows[i].Kind {
		case "process.start":
			var v map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(rows[i].Data, &v))
			var id experiment.ProcessIdentity
			require.NoError(t, json.Unmarshal(v["identity"], &id))
			id.TimeNamespace = "time:[1]"
			v["identity"], _ = json.Marshal(id)
			rows[i].Data, _ = json.Marshal(v)
		case "resource.sample":
			var v experiment.ResourceSample
			require.NoError(t, json.Unmarshal(rows[i].Data, &v))
			v.Identity.TimeNamespace = "time:[1]"
			rows[i].Data, _ = json.Marshal(v)
		}
	}
	rows = withRecordedCollector(t, rows, false)
	var attached struct {
		Identity experiment.ProcessIdentity `json:"identity"`
	}
	require.NoError(t, json.Unmarshal(rows[2].Data, &attached))
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pair := func(wall time.Time) experiment.HostClockPair {
		mono := int64(2*time.Second) + wall.Sub(base).Nanoseconds()
		return experiment.HostClockPair{
			BeforeNS: mono - 2,
			AfterNS:  mono + 2,
			WallUTC:  wall,
		}
	}
	boundary := func(phase string, wall time.Time) experiment.Record {
		data, err := json.Marshal(
			map[string]any{"identity": attached.Identity, "clock": pair(wall)},
		)
		require.NoError(t, err)
		return experiment.Record{
			Source:  "benchmark-collector",
			Session: 1,
			Kind:    "host.clock." + phase,
			Data:    data,
		}
	}
	result := append([]experiment.Record{}, rows[:3]...)
	result = append(result, boundary("start", base.Add(-time.Second)))
	for _, row := range rows[3:] {
		if row.Source == "benchmark-collector" &&
			row.Kind == "resource.sample" {
			var sample experiment.ResourceSample
			require.NoError(t, json.Unmarshal(row.Data, &sample))
			measured := pair(sample.At)
			sample.HostClock = &measured
			var err error
			row.Data, err = json.Marshal(sample)
			require.NoError(t, err)
		}
		result = append(result, row)
	}
	return append(result, boundary("final", base.Add(5*time.Second)))
}

func TestRecordedHostClockRetainsLocalBoundsWithoutUTCQualification(
	t *testing.T,
) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record { return pairedResourceFixture(t, rows) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.NotNil(t, result.HostClock)
	require.NotNil(t, result.HostWindow)
	require.Empty(t, result.HostClockUnavailable)
	require.False(t, result.UTCWindow.Clock.Synchronized)
	require.Len(t, result.HostClock.Pairs, 7)
	require.EqualValues(
		t,
		int64(2_149_999_998),
		result.HostWindow.Start.EarliestNS,
	)
	require.EqualValues(t, int64(5_150_000_002), result.HostWindow.End.LatestNS)
}

func TestRecordedHostClockRejectsLostPairsStepsAndIdentityChanges(
	t *testing.T,
) {
	t.Parallel()
	for _, name := range []string{"missing start", "missing final", "lost sample pair", "clock step", "wrong collector"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					rows = pairedResourceFixture(t, rows)
					for i, row := range rows {
						switch {
						case name == "missing start" && row.Kind == "host.clock.start",
							name == "missing final" &&
								row.Kind == "host.clock.final":
							return append(rows[:i], rows[i+1:]...)
						case name == "wrong collector" && row.Kind == "host.clock.start":
							rows[i].Source = "node"
							return rows
						case (name == "lost sample pair" || name == "clock step") && row.Source == "benchmark-collector" && row.Kind == "resource.sample":
							var sample experiment.ResourceSample
							require.NoError(
								t,
								json.Unmarshal(row.Data, &sample),
							)
							if name == "lost sample pair" {
								sample.HostClock = nil
							} else {
								sample.HostClock.WallUTC = sample.HostClock.WallUTC.Add(time.Millisecond)
							}
							rows[i].Data, _ = json.Marshal(sample)
							return rows
						}
					}
					t.Fatal("mutation did not reach source")
					return rows
				},
			)
			result, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
}

func TestRecordedHostClockCannotJoinAnotherTimeNamespace(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		true,
		func(rows []experiment.Record) []experiment.Record {
			rows = pairedResourceFixture(t, rows)
			for i, row := range rows {
				if row.Source != "node" {
					continue
				}
				if row.Kind == "process.start" {
					var data struct {
						Identity experiment.ProcessIdentity `json:"identity"`
						Spec     experiment.ProcessSpec     `json:"spec"`
					}
					require.NoError(t, json.Unmarshal(row.Data, &data))
					data.Identity.TimeNamespace = "time:[2]"
					rows[i].Data, _ = json.Marshal(data)
				} else if row.Kind == "resource.sample" {
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(row.Data, &sample))
					sample.Identity.TimeNamespace = "time:[2]"
					rows[i].Data, _ = json.Marshal(sample)
				}
			}
			return rows
		},
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.NotNil(t, result.HostClock)
	require.Contains(
		t,
		result.Nodes[0].HostClockUnavailable,
		"same boot and time namespace",
	)
	require.Nil(t, result.Nodes[0].AdmissionWindow)
}
