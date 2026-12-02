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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestNativeHostForgeKeepsPrecomputationAndNativeDurations(t *testing.T) {
	t.Parallel()
	_, raw := forgeSourceFixture(t)
	analysis, err := analyzeForge(raw)
	require.NoError(t, err)
	at := analysis.Attempts[0].Observation.StartUTC
	model, window, _ := admissionHostFixture(t, at)
	result, err := QualifyNativeHostForge(analysis, *model, window)
	require.NoError(t, err)
	attempts, candidates, precompute := 0, 0, 0
	var leaderDurations []int64
	for _, row := range result {
		require.True(t, row.Inside)
		require.NotNil(t, row.NativeDurationNS)
		switch row.Observation.Name {
		case "block.forge.attempt":
			attempts++
		case "block.forge.signed":
			candidates++
		case "block.forge.leios.precompute":
			precompute++
		case "block.forge.leader_check":
			leaderDurations = append(leaderDurations, *row.NativeDurationNS)
		}
	}
	require.Equal(t, 3, attempts)
	require.Equal(t, []int64{20, 15}, leaderDurations)
	require.Equal(t, 2, candidates)
	require.Equal(t, 1, precompute)
	for i := range raw {
		raw[i].Clock = experiment.NativeClock{}
	}
	analysis, err = analyzeForge(raw)
	require.NoError(t, err)
	result, err = QualifyNativeHostForge(analysis, *model, window)
	require.NoError(t, err)
	for _, row := range result {
		require.Nil(t, row.NativeDurationNS)
		require.NotEmpty(t, row.NativeUnavailable)
	}
}

func TestRecordedNativeHostForgeReachesComponentOutput(t *testing.T) {
	t.Parallel()
	stream, observations := forgeSourceFixture(t)
	var at time.Time
	for _, o := range observations {
		if o.Name == "block.forge.attempt" &&
			(at.IsZero() || o.StartUTC.Before(at)) {
			at = o.StartUTC
		}
	}
	require.False(t, at.IsZero())
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	shift := at.Sub(base.Add(time.Second))
	directory := resourceRecordingFixture(
		t,
		true,
		func(rows []experiment.Record) []experiment.Record {
			rows = pairedResourceFixture(t, rows)
			for i, row := range rows {
				if !row.Occurrence.Before(base) &&
					row.Occurrence.Before(base.Add(10*time.Second)) {
					rows[i].Occurrence = row.Occurrence.Add(shift)
				}
				switch row.Kind {
				case "resource.sample":
					var sample experiment.ResourceSample
					require.NoError(t, json.Unmarshal(row.Data, &sample))
					sample.Scheduled = sample.Scheduled.Add(shift)
					sample.At = sample.At.Add(shift)
					sample.Clock.At = sample.Clock.At.Add(shift)
					if sample.HostClock != nil {
						sample.HostClock.WallUTC = sample.HostClock.WallUTC.Add(
							shift,
						)
					}
					rows[i].Data, _ = json.Marshal(sample)
				case "host.clock.start", "host.clock.final":
					var data struct {
						Identity experiment.ProcessIdentity `json:"identity"`
						Clock    experiment.HostClockPair   `json:"clock"`
					}
					require.NoError(t, json.Unmarshal(row.Data, &data))
					data.Clock.WallUTC = data.Clock.WallUTC.Add(shift)
					rows[i].Data, _ = json.Marshal(data)
				case "trial.measurement.start", "trial.measurement.end":
					var boundary experiment.MeasurementBoundary
					require.NoError(t, json.Unmarshal(row.Data, &boundary))
					boundary.Scheduled = boundary.Scheduled.Add(shift)
					rows[i].Data, _ = json.Marshal(boundary)
				}
			}
			return rows
		},
		stream,
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.NotEmpty(t, result.Nodes[0].NativeForgeHostTimings)
	attempts := 0
	for _, row := range result.Nodes[0].NativeForgeHostTimings {
		require.True(t, row.Inside)
		if row.Observation.Name == "block.forge.attempt" {
			attempts++
		}
	}
	require.Equal(t, 3, attempts)
}

func TestRecordedReferenceHostForgeReachesComponentOutput(t *testing.T) {
	t.Parallel()
	var stream bytes.Buffer
	for i, row := range referenceForgeRows(t, "AdoptedBlock") {
		raw, err := json.Marshal(
			map[string]any{
				"at":     time.Date(2026, 1, 1, 0, 0, 1, i*100, time.UTC),
				"ns":     row.Namespace,
				"thread": row.Thread,
				"data":   row.Fields,
			},
		)
		require.NoError(t, err)
		stream.Write(raw)
		stream.WriteByte('\n')
	}
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record { return pairedResourceFixture(t, rows) },
		stream.Bytes(),
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	timings := result.Nodes[0].ReferenceForgeHostTimings
	require.Len(t, timings, 9)
	for _, timing := range timings {
		require.True(t, timing.Inside)
		require.Equal(t, "node", timing.Source)
		if timing.Edge.Name == "leadership_to_signed" {
			require.Equal(
				t,
				HostDurationBounds{
					LowerNS:    296,
					UpperNS:    304,
					OrderKnown: true,
				},
				timing.Duration,
			)
		} else {
			require.Equal(t, HostDurationBounds{LowerNS: 96, UpperNS: 104, OrderKnown: true}, timing.Duration)
		}
	}
}
