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

func hostClockFixture() []experiment.HostClockPair {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return []experiment.HostClockPair{
		{BeforeNS: 100, AfterNS: 104, WallUTC: at.Add(102)},
		{BeforeNS: 200, AfterNS: 204, WallUTC: at.Add(202)},
		{BeforeNS: 300, AfterNS: 304, WallUTC: at.Add(302)},
	}
}

func TestHostClockUsesPairedBoundsWithoutClaimingUTCAccuracy(t *testing.T) {
	t.Parallel()
	pairs := hostClockFixture()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	model, err := ReduceHostClockPairs("boot", "time:[1]", pairs)
	require.NoError(t, err)
	require.Equal(t, at.UnixNano()-2, model.OffsetLowerNS)
	require.Equal(t, at.UnixNano()+2, model.OffsetUpperNS)
	require.EqualValues(t, 104, model.FirstNS)
	require.EqualValues(t, 300, model.LastNS)
	window, err := model.Window(at.Add(150), at.Add(250))
	require.NoError(t, err)
	require.EqualValues(t, 148, window.Start.EarliestNS)
	require.EqualValues(t, 152, window.Start.LatestNS)
	for _, tc := range []struct {
		at       int64
		location string
	}{{140, "before"}, {150, "boundary"}, {160, "inside"}, {250, "boundary"}, {260, "after"}} {
		occurrence, err := model.Occurrence(
			at.Add(time.Duration(tc.at)),
			at.Add(time.Duration(tc.at)),
			window,
		)
		require.NoError(t, err)
		require.Equal(t, tc.location, occurrence.Location)
		require.EqualValues(t, tc.at-2, occurrence.EarliestNS)
		require.EqualValues(t, tc.at+2, occurrence.LatestNS)
	}
	window.TimeNamespace = "time:[2]"
	_, err = model.Occurrence(at.Add(200), at.Add(200), window)
	require.ErrorContains(t, err, "domains")
	_, err = model.Window(at.Add(100), at.Add(250))
	require.ErrorContains(t, err, "coverage")
}

func TestHostClockRejectsStepsFailedReadsAndMissingDomains(t *testing.T) {
	t.Parallel()
	for _, change := range []func([]experiment.HostClockPair) []experiment.HostClockPair{
		func(p []experiment.HostClockPair) []experiment.HostClockPair {
			p[1].WallUTC = p[1].WallUTC.Add(time.Millisecond)
			return p
		},
		func(p []experiment.HostClockPair) []experiment.HostClockPair { p[1].Error = "read failed"; return p },
		func(p []experiment.HostClockPair) []experiment.HostClockPair {
			p[1].AfterNS = p[1].BeforeNS - 1
			return p
		},
		func(p []experiment.HostClockPair) []experiment.HostClockPair {
			return []experiment.HostClockPair{p[1], p[0]}
		},
		func(p []experiment.HostClockPair) []experiment.HostClockPair { return p[:1] },
	} {
		model, err := ReduceHostClockPairs(
			"boot",
			"time:[1]",
			change(hostClockFixture()),
		)
		require.Error(t, err)
		require.Nil(t, model)
	}
	for _, domain := range [][2]string{{"", "time:[1]"}, {"boot", ""}} {
		model, err := ReduceHostClockPairs(
			domain[0],
			domain[1],
			hostClockFixture(),
		)
		require.Error(t, err)
		require.Nil(t, model)
	}
}

func TestHostClockWindowDistinguishesOverlappingBoundariesFromCoverage(
	t *testing.T,
) {
	model, err := ReduceHostClockPairs("boot", "time:[1]", hostClockFixture())
	require.NoError(t, err)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err = model.Window(at.Add(150), at.Add(153))
	require.ErrorContains(t, err, "boundaries are not ordered")
	_, err = model.Window(at.Add(100), at.Add(250))
	require.ErrorContains(t, err, "coverage")
}
