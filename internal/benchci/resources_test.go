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
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func resourceCounterPair() (ResourceCounters, ResourceCounters) {
	id := ResourceIdentity{
		Source: "node", Session: 1, BootID: "boot",
		PID: 10, StartTicks: 20, ImageSHA256: strings.Repeat("a", 64),
	}
	return ResourceCounters{
			Identity: id, Sequence: 1, Read: ReadBracket{StartNS: 0, EndNS: 10_000_000},
			CPUSeconds: 10, ReadBytes: 100, WriteBytes: 200, ReadChars: 300, WriteChars: 400,
			RSSBytes: 1000, OSThreads: 2,
		}, ResourceCounters{
			Identity: id, Sequence: 2, Read: ReadBracket{StartNS: 1_000_000_000, EndNS: 1_010_000_000},
			CPUSeconds: 10.5, ReadBytes: 1100, WriteBytes: 2200, ReadChars: 3300, WriteChars: 4400,
			RSSBytes: 2000, OSThreads: 3,
		}
}

func TestResourceRatesUseReadBracketsAndPreserveCounterUnits(t *testing.T) {
	t.Parallel()
	before, after := resourceCounterPair()
	result, err := ReduceResourceInterval(
		before,
		after,
		MeasurementWindow{StartNS: 0, EndNS: 2_000_000_000},
	)
	require.NoError(t, err)
	require.Equal(t, "inside", result.Location)
	require.EqualValues(t, 990_000_000, result.MinimumElapsedNS)
	require.EqualValues(t, 1_010_000_000, result.MaximumElapsedNS)
	require.Equal(t, 0.5, result.CPUSeconds)
	require.InDelta(t, 0.49504950495049505, result.CPUCoreLower, 1e-14)
	require.InDelta(t, 0.5050505050505051, result.CPUCoreUpper, 1e-14)
	require.EqualValues(t, 1000, result.ReadBytes.Delta)
	require.InDelta(
		t,
		990.0990099009902,
		result.ReadBytes.PerSecondLower,
		1e-10,
	)
	require.InDelta(
		t,
		1010.1010101010102,
		result.ReadBytes.PerSecondUpper,
		1e-10,
	)
	require.EqualValues(t, 2000, result.WriteBytes.Delta)
	require.EqualValues(t, 3000, result.ReadChars.Delta)
	require.EqualValues(t, 4000, result.WriteChars.Delta)
	require.EqualValues(t, 2000, result.After.RSSBytes)
	require.Equal(t, 3, result.After.OSThreads)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded ResourceInterval
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, result, decoded)
}

func TestResourceWindowBoundariesAreRetainedWithoutProration(t *testing.T) {
	t.Parallel()
	before, after := resourceCounterPair()
	for _, tc := range []struct {
		start, end int64
		location   string
	}{
		{0, 1_010_000_000, "inside"},
		{1, 1_010_000_000, "boundary"},
		{0, 1_009_999_999, "boundary"},
		{100_000_000, 900_000_000, "boundary"},
		{1_010_000_000, 2_000_000_000, "before"},
	} {
		result, err := ReduceResourceInterval(
			before,
			after,
			MeasurementWindow{StartNS: tc.start, EndNS: tc.end},
		)
		require.NoError(t, err)
		require.Equal(t, tc.location, result.Location)
		require.Equal(
			t,
			0.5,
			result.CPUSeconds,
			"a partial overlap cannot manufacture a smaller CPU delta",
		)
	}
	before.Read.StartNS += 2_000_000_000
	before.Read.EndNS += 2_000_000_000
	after.Read.StartNS += 2_000_000_000
	after.Read.EndNS += 2_000_000_000
	result, err := ReduceResourceInterval(
		before,
		after,
		MeasurementWindow{StartNS: 0, EndNS: 2_000_000_000},
	)
	require.NoError(t, err)
	require.Equal(t, "after", result.Location)
}

func TestResourceZeroWorkAndFullWidthCounterDeltasRemainMeasurable(
	t *testing.T,
) {
	t.Parallel()
	before, after := resourceCounterPair()
	after.CPUSeconds = before.CPUSeconds
	before.ReadBytes, after.ReadBytes = 0, math.MaxUint64
	result, err := ReduceResourceInterval(
		before,
		after,
		MeasurementWindow{StartNS: 0, EndNS: math.MaxInt64},
	)
	require.NoError(t, err)
	require.Zero(t, result.CPUCoreLower)
	require.Zero(t, result.CPUCoreUpper)
	require.Equal(t, uint64(math.MaxUint64), result.ReadBytes.Delta)
	before.Read = ReadBracket{StartNS: 0, EndNS: 100_000_000}
	after.Read = ReadBracket{StartNS: 1_000_000_000, EndNS: 1_100_000_000}
	_, err = ReduceResourceInterval(
		before,
		after,
		MeasurementWindow{StartNS: 0, EndNS: math.MaxInt64},
	)
	require.NoError(
		t,
		err,
		"the exact cadence and read-time bounds are inclusive",
	)
}

func TestResourceRatesRejectGapsResetsAndMixedGenerations(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*ResourceCounters){
		"PID reuse":            func(s *ResourceCounters) { s.Identity.StartTicks++ },
		"different source":     func(s *ResourceCounters) { s.Identity.Source = "collector" },
		"different boot":       func(s *ResourceCounters) { s.Identity.BootID = "other" },
		"different generation": func(s *ResourceCounters) { s.Identity.Session++ },
		"duplicate sample":     func(s *ResourceCounters) { s.Sequence = 1 },
		"CPU reset":            func(s *ResourceCounters) { s.CPUSeconds = 9 },
		"I/O reset":            func(s *ResourceCounters) { s.ReadBytes = 99 },
		"missing sample":       func(s *ResourceCounters) { s.Read.StartNS += 1_000_000_000; s.Read.EndNS += 1_000_000_000 },
		"early read":           func(s *ResourceCounters) { s.Read.StartNS = 899_999_999 },
		"late read":            func(s *ResourceCounters) { s.Read.EndNS = 1_100_000_001 },
		"reversed bracket":     func(s *ResourceCounters) { s.Read.EndNS = s.Read.StartNS - 1 },
		"slow read":            func(s *ResourceCounters) { s.Read.EndNS = s.Read.StartNS + 100_000_001 },
		"NaN":                  func(s *ResourceCounters) { s.CPUSeconds = math.NaN() },
		"infinite":             func(s *ResourceCounters) { s.CPUSeconds = math.Inf(1) },
		"overflow":             func(s *ResourceCounters) { s.CPUSeconds = math.MaxFloat64 },
		"missing RSS":          func(s *ResourceCounters) { s.RSSBytes = 0 },
		"missing threads":      func(s *ResourceCounters) { s.OSThreads = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			before, after := resourceCounterPair()
			edit(&after)
			_, err := ReduceResourceInterval(
				before,
				after,
				MeasurementWindow{StartNS: 0, EndNS: 2_000_000_000},
			)
			require.Error(t, err)
		})
	}
}

func TestResourceReadDiagnosticsIdentifySourceSequenceAndCondition(
	t *testing.T,
) {
	before, after := resourceCounterPair()
	after.RSSBytes = 0
	_, err := ReduceResourceInterval(
		before,
		after,
		MeasurementWindow{StartNS: 0, EndNS: 2_000_000_000},
	)
	require.ErrorContains(t, err, `source "node" sequence 2`)
	require.ErrorContains(t, err, "RSS bytes are zero")
}
