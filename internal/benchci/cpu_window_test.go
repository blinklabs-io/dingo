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

	"github.com/stretchr/testify/require"
)

func cpuWindowFixture() []ResourceCounters {
	before, _ := resourceCounterPair()
	var samples []ResourceCounters
	for i, cpu := range []float64{2, 4, 7, 8} {
		sample := before
		sample.Sequence = uint64(i) + 1
		sample.Read = ReadBracket{
			StartNS: int64(i) * 1_000_000_000,
			EndNS:   int64(i)*1_000_000_000 + 10_000_000,
		}
		sample.CPUSeconds = cpu
		samples = append(samples, sample)
	}
	return samples
}

func TestWholeNodeCPUUsesActualBoundaryCounters(t *testing.T) {
	t.Parallel()
	samples := cpuWindowFixture()
	window := MeasurementWindow{StartNS: 500_000_000, EndNS: 2_500_000_000}
	result, err := BoundWholeNodeCPU(samples, window)
	require.NoError(t, err)
	require.Equal(t, window, result.Window)
	require.Equal(t, 3.0, result.LowerSeconds)
	require.Equal(t, 6.0, result.UpperSeconds)
	require.Equal(t, samples[0], result.Start.Lower)
	require.Equal(t, samples[1], result.Start.Upper)
	require.Equal(t, samples[2], result.End.Lower)
	require.Equal(t, samples[3], result.End.Upper)
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	var decoded WholeNodeCPUWindow
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, *result, decoded)
	for i := range samples {
		samples[i].Read.EndNS = samples[i].Read.StartNS
	}
	result, err = BoundWholeNodeCPU(
		samples,
		MeasurementWindow{StartNS: 1_000_000_000, EndNS: 2_000_000_000},
	)
	require.NoError(t, err)
	require.Equal(t, 3.0, result.LowerSeconds)
	require.Equal(t, 3.0, result.UpperSeconds)
}

func TestWholeNodeCPURetainsReadOverlapAndRejectsMissingOrResetCounters(
	t *testing.T,
) {
	t.Parallel()
	window := MeasurementWindow{StartNS: 1_005_000_000, EndNS: 2_005_000_000}
	samples := cpuWindowFixture()
	result, err := BoundWholeNodeCPU(samples, window)
	require.NoError(t, err)
	require.Equal(t, 0.0, result.LowerSeconds)
	require.Equal(t, 6.0, result.UpperSeconds)
	require.Equal(t, samples[0], result.Start.Lower)
	require.Equal(t, samples[2], result.Start.Upper)
	require.Equal(t, samples[1], result.End.Lower)
	require.Equal(t, samples[3], result.End.Upper)
	for _, change := range []func([]ResourceCounters) []ResourceCounters{
		func(s []ResourceCounters) []ResourceCounters { return s[1:] },
		func(s []ResourceCounters) []ResourceCounters { return s[:3] },
		func(s []ResourceCounters) []ResourceCounters { s[2].CPUSeconds = 1; return s },
		func(s []ResourceCounters) []ResourceCounters { s[2].Identity.StartTicks++; return s },
		func(s []ResourceCounters) []ResourceCounters { s[2].Sequence = s[1].Sequence; return s },
	} {
		result, err = BoundWholeNodeCPU(change(cpuWindowFixture()), window)
		require.Error(t, err)
		require.Nil(t, result)
	}
}
