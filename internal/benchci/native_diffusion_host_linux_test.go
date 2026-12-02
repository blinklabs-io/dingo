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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNativeDiffusionHostWindowPreservesNativeOffsetsAndBoundaryRows(t *testing.T) {
	t.Parallel()
	rows, transport := diffusionFixture(t)
	analysis, err := ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	at := *rows[0].Clock.OriginUTC
	model, _, _ := admissionHostFixture(t, at)
	window, err := model.Window(at.Add(100), at.Add(400))
	require.NoError(t, err)
	timings := QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, window)
	require.Len(t, timings, 5)
	inside := map[string]int64{}
	for _, row := range timings {
		if row.Inside {
			inside[row.Name] = *row.DurationNS
		}
	}
	require.Equal(
		t,
		map[string]int64{
			"request_write_start_to_consumer_decode":      155,
			"request_write_completion_to_consumer_decode": 125,
		},
		inside,
	)
	require.Equal(t, "before", timings[0].FromHost.Location)
	require.False(
		t,
		analysis.Fetches[0].Timings[2].Inside,
		"qualification must not mutate the input",
	)
	boundaryWindow, err := model.Window(at.Add(50), at.Add(400))
	require.NoError(t, err)
	boundary := QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, boundaryWindow)
	require.Equal(t, "boundary", boundary[0].FromHost.Location)
	require.False(t, boundary[0].Inside)
	// A serialized wall read can differ from its native clock projection.
	// It cannot change the actual monotonic elapsed-time measurement.
	rows[0].EndUTC = at.Add(326)
	analysis, err = ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	timings = QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, window)
	require.EqualValues(t, 155, *timings[2].DurationNS)
	require.True(t, timings[2].Inside)
	rows[0].EndUTC = at.Add(800)
	analysis, err = ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	timings = QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, window)
	require.EqualValues(t, 155, *timings[2].DurationNS)
	require.Equal(t, "after", timings[2].ToHost.Location)
	require.False(t, timings[2].Inside)
	rows[0].EndUTC = at.Add(10 * time.Second)
	analysis, err = ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	timings = QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, window)
	require.EqualValues(t, 155, *timings[2].DurationNS)
	require.Nil(t, timings[2].ToHost)
	require.NotEmpty(t, timings[2].ToHostUnavailable)
	require.False(t, timings[2].Inside)
	window.BootID = "foreign"
	timings = QualifyNativeDiffusionHost(analysis.Fetches[0].Timings, *model, window)
	require.Nil(t, timings[2].FromHost)
	require.NotEmpty(t, timings[2].FromHostUnavailable)
	require.EqualValues(t, 155, *timings[2].DurationNS)
}

func TestNativeBlockWindowKeepsDiffusionBeforeAdoptionAndMissingPairs(t *testing.T) {
	t.Parallel()
	rows, diffusion := blockLifecycleFixture(t)
	analysis, err := ReduceNativeBlocks(rows, diffusion)
	require.NoError(t, err)
	at := *rows[0].Clock.OriginUTC
	model, _, _ := admissionHostFixture(t, at)
	window, err := model.Window(at, at.Add(700))
	require.NoError(t, err)
	timings := QualifyNativeDiffusionHost(analysis.Blocks[0].Timings, *model, window)
	require.Len(t, timings, 14)
	require.True(t, timings[0].Inside)
	require.EqualValues(t, -25, *timings[0].DurationNS)
	require.False(t, timings[0].Forward)
	timings[0].From = nil
	missing := QualifyNativeDiffusionHost(timings, *model, window)
	require.False(t, missing[0].Inside)
	require.Nil(t, missing[0].FromHost)
	require.NotEmpty(t, missing[0].FromHostUnavailable)
	require.NotNil(t, missing[0].ToHost)
	require.EqualValues(t, -25, *missing[0].DurationNS)
}
