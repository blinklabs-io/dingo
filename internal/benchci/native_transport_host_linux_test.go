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

func TestNativeTransportHostWindowKeepsNativeDurationAndBoundaryCensoring(
	t *testing.T,
) {
	t.Parallel()
	input := transportFixture(t)
	analysis, err := ReduceNativeTransport(input)
	require.NoError(t, err)
	origin := *input[0].Clock.OriginUTC
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: 999999998,
				AfterNS:  1000000002,
				WallUTC:  origin.Add(-time.Second),
			},
			{
				BeforeNS: 2999999998,
				AfterNS:  3000000002,
				WallUTC:  origin.Add(time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(origin.Add(225), origin.Add(345))
	require.NoError(t, err)
	rows, err := QualifyNativeTransportHost(analysis, *model, window)
	require.NoError(t, err)
	require.Len(t, rows, 9)
	inside := map[string]int64{}
	for _, row := range rows {
		if row.Inside {
			inside[row.Phase.Name] = *row.Phase.DurationNS
		}
		if row.Phase.Name == "transport_write_failure" {
			require.Nil(t, row.To)
			require.NotEmpty(t, row.ToUnavailable)
			require.Nil(t, row.Phase.DurationNS)
		}
	}
	require.Equal(
		t,
		map[string]int64{
			"wrapper_decode":    10,
			"body_decode":       40,
			"consumer_callback": 20,
		},
		inside,
	)
	for i := range analysis.Bodies[0].Observation.Events {
		if analysis.Bodies[0].Observation.Events[i].Name == "callback_completed" {
			analysis.Bodies[0].Observation.Events[i].UTC = origin.Add(
				10 * time.Second,
			)
		}
	}
	rows, err = QualifyNativeTransportHost(analysis, *model, window)
	require.NoError(t, err)
	for _, row := range rows {
		if row.Phase.Name == "consumer_callback" {
			require.EqualValues(t, 20, *row.Phase.DurationNS)
			require.Nil(t, row.To)
			require.NotEmpty(t, row.ToUnavailable)
			require.False(t, row.Inside)
		}
	}
}
