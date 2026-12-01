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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeDiffusionRetainsRequestCorrelationReasons(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"unassigned", "missing", "ambiguous"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, transport := diffusionFixture(t)
			want := "receive has no unique native request attempt"
			switch kind {
			case "unassigned":
				transport.Bodies[0].RequestAttempt = nil
				transport.Bodies[0].RequestUnavailable = "receive had no correlated request"
				want = transport.Bodies[0].RequestUnavailable
			case "missing":
				transport.Requests = nil
			case "ambiguous":
				request := transport.Requests[0]
				request.Observation.Sequence = 100
				transport.Requests = append(transport.Requests, request)
			}
			got, err := ReduceNativeDiffusion(rows, transport)
			require.NoError(t, err)
			require.Len(t, got.Fetches, 1)
			require.Nil(t, got.Fetches[0].RequestSequence)
			require.Equal(t, want, got.Fetches[0].RequestUnavailable)
			require.Nil(t, got.Fetches[0].Timings[0].DurationNS)
			require.NotNil(t, got.Fetches[0].Decoded)
		})
	}
}

func TestNativeHostForgeRetainsUnqualifiedOccurrenceAndDuration(t *testing.T) {
	t.Parallel()
	_, raw := forgeSourceFixture(t)
	parsed, err := analyzeForge(raw)
	require.NoError(t, err)
	first := parsed.Attempts[0].Observation
	outside := first
	outside.Sequence = 1000
	outside.StartUTC = first.StartUTC.Add(10 * time.Second)
	outside.EndUTC = first.EndUTC.Add(10 * time.Second)
	analysis := &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{
		{Observation: first, Outcome: "not_leader"},
		{Observation: outside, Outcome: "not_leader"},
	}}
	model, window, _ := admissionHostFixture(t, first.StartUTC)
	rows, err := QualifyNativeHostForge(analysis, *model, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.True(t, rows[0].Inside)
	require.False(t, rows[1].Inside)
	require.Empty(t, rows[0].EndUnavailable)
	require.Contains(t, rows[1].StartUnavailable, "coverage")
	require.Contains(t, rows[1].EndUnavailable, "coverage")
	require.Equal(t, "unqualified", rows[1].End.Location)
	require.NotNil(t, rows[0].NativeDurationNS)
	require.Equal(t, rows[0].NativeDurationNS, rows[1].NativeDurationNS)
	groups, err := ReduceForgePhaseDistributions(NodeResources{
		Name: "node", Forge: analysis, NativeForgeHostTimings: rows,
	}, 1)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Len(t, groups[0].Samples, 2)
	samples := map[uint64]ForgePhaseSample{}
	for _, sample := range groups[0].Samples {
		require.Equal(t, first.Source, sample.Source)
		require.NotContains(t, samples, sample.Sequence)
		samples[sample.Sequence] = sample
	}
	covered, ok := samples[first.Sequence]
	require.True(
		t,
		ok,
		"covered source occurrence must remain in the population",
	)
	unqualified, ok := samples[outside.Sequence]
	require.True(
		t,
		ok,
		"unqualified source occurrence must remain in the population",
	)
	require.Equal(t, "inside", covered.Value.Membership)
	require.Equal(t, "unqualified", unqualified.Value.Membership)
	require.Contains(t, unqualified.WindowUnavailable, "coverage")
	require.NotNil(t, unqualified.Value.LowerNS)
	require.Len(t, groups[0].Quantiles, len(ioStandardCentiles()))
	for _, quantile := range groups[0].Quantiles {
		require.EqualValues(t, 1, quantile.MinimumPopulation)
		require.EqualValues(t, 2, quantile.MaximumPopulation)
		require.EqualValues(t, 1, quantile.Memberships["inside"])
		require.EqualValues(t, 1, quantile.Memberships["unqualified"])
	}
}

func TestForgeTardinessRejectsInvalidCoveredCalendar(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"corrupt", "overflow"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, bound, window, _ := tardinessFixture(t)
			want := "invalid slot-clock system start"
			node.SlotClocks[0].Schedule.SystemStartPicoseconds = "invalid"
			if kind == "overflow" {
				node.SlotClocks[0].Schedule.SystemStartPicoseconds = "9999999999999999999999999999"
				want = "exceeds nanosecond range"
			}
			_, err := ReduceForgeTardiness(node, 3, bound, window)
			require.ErrorContains(t, err, want)
		})
	}
}

func TestNativeHostForgeRejectsInvalidClockEvidence(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{
		"zero start", "zero end", "overflow start", "overflow end",
		"foreign domain", "reversed window", "reversed model", "offset overflow",
	} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			_, raw := forgeSourceFixture(t)
			parsed, err := analyzeForge(raw)
			require.NoError(t, err)
			observation := parsed.Attempts[0].Observation
			model, window, _ := admissionHostFixture(t, observation.StartUTC)
			want := "invalid paired clock model or wall interval"
			switch kind {
			case "zero start":
				observation.StartUTC = time.Time{}
			case "zero end":
				observation.EndUTC = time.Time{}
			case "overflow start":
				observation.StartUTC = time.Date(
					3000,
					1,
					1,
					0,
					0,
					0,
					0,
					time.UTC,
				)
			case "overflow end":
				observation.EndUTC = time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
			case "foreign domain":
				window.BootID = "other"
				want = "different or invalid host clock domains"
			case "reversed window":
				window.End = window.Start
				want = "different or invalid host clock domains"
			case "reversed model":
				model.OffsetLowerNS = model.OffsetUpperNS + 1
			case "offset overflow":
				model.OffsetLowerNS = math.MinInt64
				model.OffsetUpperNS = math.MinInt64
				want = "coordinate overflows"
			}
			analysis := &NativeForgeAnalysis{
				Attempts: []NativeForgeAttempt{{Observation: observation}},
			}
			_, err = QualifyNativeHostForge(analysis, *model, window)
			require.ErrorContains(t, err, want)
		})
	}
}
