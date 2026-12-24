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

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func admissionHostFixture(
	t *testing.T,
	at time.Time,
) (*HostClockModel, HostWindow, *WholeNodeCPUWindow) {
	t.Helper()
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: 999_999_998,
				AfterNS:  1_000_000_002,
				WallUTC:  at.Add(-time.Second),
			},
			{
				BeforeNS: 2_999_999_998,
				AfterNS:  3_000_000_002,
				WallUTC:  at.Add(time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(
		at.Add(-500*time.Millisecond),
		at.Add(500*time.Millisecond),
	)
	require.NoError(t, err)
	return model, window, &WholeNodeCPUWindow{
		Window:       MeasurementWindow{StartNS: 1, EndNS: 1_000_000_001},
		LowerSeconds: 1,
		UpperSeconds: 2,
	}
}

func TestNativeAdmissionWindowCountsRetriesAndBoundsCPU(t *testing.T) {
	_, observations := admissionSourceFixture(t)
	var reducer NativeAdmissionReducer
	for _, observation := range observations {
		require.NoError(t, reducer.Observe(observation))
	}
	analysis, err := reducer.Finish()
	require.NoError(t, err)
	var first time.Time
	for _, event := range analysis.Events {
		if event.Name == "tx.admission.attempt" &&
			(first.IsZero() || event.EndUTC.Before(first)) {
			first = event.EndUTC
		}
	}
	require.False(
		t,
		first.IsZero(),
		"raw exporter timestamps must reach window reduction",
	)
	model, window, cpu := admissionHostFixture(t, first)
	result, err := ReduceAdmissionWindow(
		analysis,
		nil,
		*model,
		window,
		cpu,
		cpu.Window,
	)
	require.NoError(t, err)
	require.Len(t, result.Rows, 5)
	require.True(t, result.Complete)
	require.Equal(
		t,
		AdmissionWindowCounts{
			Processed:   5,
			Accepted:    1,
			NotAccepted: 4,
			Outcomes: map[string]uint64{
				"capacity":  1,
				"admitted":  1,
				"duplicate": 2,
				"invalid":   1,
			},
		},
		result.Counts["inside"],
	)
	require.Equal(t, 0.8, *result.NotAcceptedRatio)
	require.NotNil(t, result.NotAcceptedRatioBounds)
	require.EqualValues(t, 4, result.NotAcceptedRatioBounds.Lower.NotAccepted)
	require.EqualValues(t, 5, result.NotAcceptedRatioBounds.Lower.Processed)
	require.Equal(
		t,
		result.NotAcceptedRatioBounds.Lower,
		result.NotAcceptedRatioBounds.Upper,
	)
	require.Equal(t, 0.2, *result.CPUPerProcessed.LowerSeconds)
	require.Equal(t, 0.4, *result.CPUPerProcessed.UpperSeconds)
	window, err = model.Window(first, first.Add(500*time.Millisecond))
	require.NoError(t, err)
	result, err = ReduceAdmissionWindow(
		analysis,
		nil,
		*model,
		window,
		cpu,
		cpu.Window,
	)
	require.NoError(t, err)
	require.EqualValues(t, 1, result.Counts["boundary"].Processed)
	require.EqualValues(t, 4, result.CPUPerProcessed.ProcessedLower)
	require.EqualValues(t, 5, result.CPUPerProcessed.ProcessedUpper)
	require.Equal(t, 0.2, *result.CPUPerProcessed.LowerSeconds)
	require.Equal(t, 0.5, *result.CPUPerProcessed.UpperSeconds)
	require.Nil(t, result.NotAcceptedRatio)
	require.Contains(t, result.RatioUnavailable, "boundary")
	require.NotNil(t, result.NotAcceptedRatioBounds.Lower)
	require.NotNil(t, result.NotAcceptedRatioBounds.Upper)
	wrong := cpu.Window
	wrong.EndNS++
	result, err = ReduceAdmissionWindow(
		analysis,
		nil,
		*model,
		window,
		cpu,
		wrong,
	)
	require.ErrorContains(t, err, "different windows")
	require.Nil(t, result)
}

func TestReferenceAdmissionWindowUsesSubmittedMembershipAndPreservesIncomplete(
	t *testing.T,
) {
	t.Parallel()
	raw := referenceBufferedAdmissionRows(t)
	analysis, err := ReduceReferenceAdmissionsV1(raw)
	require.NoError(t, err)
	model, window, cpu := admissionHostFixture(t, raw[0].UTC)
	result, err := ReduceAdmissionWindow(
		nil,
		analysis,
		*model,
		window,
		cpu,
		cpu.Window,
	)
	require.NoError(t, err)
	require.Len(t, result.Rows, 2)
	require.EqualValues(t, 0, result.Rows[0].Processed)
	require.EqualValues(t, 4, result.Rows[1].Processed)
	require.EqualValues(t, 4, result.Counts["inside"].Processed)
	require.EqualValues(t, 2, result.Counts["inside"].NotAccepted)
	require.Equal(t, 0.5, *result.NotAcceptedRatio)
	require.Equal(t, 0.25, *result.CPUPerProcessed.LowerSeconds)
	require.Equal(t, 0.5, *result.CPUPerProcessed.UpperSeconds)
	incomplete, err := ReduceReferenceAdmissionsV1(raw[:1])
	require.NoError(t, err)
	result, err = ReduceAdmissionWindow(
		nil,
		incomplete,
		*model,
		window,
		cpu,
		cpu.Window,
	)
	require.NoError(t, err)
	require.False(t, result.Complete)
	require.Len(t, result.Rows, 1)
	require.Equal(t, "unqualified", result.Rows[0].Membership.Location)
	require.NotEmpty(t, result.Rows[0].Unavailable)
	require.Nil(t, result.CPUPerProcessed.LowerSeconds)
	require.Nil(t, result.NotAcceptedRatio)
	empty := &ReferenceAdmissionAnalysis{
		Totals: ReferenceAdmissionTotals{Complete: true},
	}
	result, err = ReduceAdmissionWindow(
		nil,
		empty,
		*model,
		window,
		cpu,
		cpu.Window,
	)
	require.NoError(t, err)
	require.Nil(t, result.CPUPerProcessed.LowerSeconds)
	require.Contains(t, result.RatioUnavailable, "zero processed")
}

func TestRecordedNativeAdmissionWindowReachesComponentOutput(t *testing.T) {
	directory := resourceRecordingFixture(
		t,
		true,
		func(rows []experiment.Record) []experiment.Record { return pairedResourceFixture(t, rows) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, result.Nodes, 1)
	require.NotNil(t, result.Nodes[0].AdmissionWindow)
	require.Equal(t, *result.HostWindow, result.Nodes[0].AdmissionWindow.Window)
	require.Equal(
		t,
		result.Window,
		result.Nodes[0].AdmissionWindow.WholeNodeCPU.Window,
	)
	require.Contains(
		t,
		result.Nodes[0].AdmissionWindow.RatioUnavailable,
		"zero processed",
	)
}
