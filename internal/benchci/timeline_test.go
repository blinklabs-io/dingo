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

func TestUTCMembershipRetainsBothClockBoundsAtWindowEdges(t *testing.T) {
	t.Parallel()
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	source := UTCBound{Synchronized: true, UncertaintyNS: 2}
	window := UTCWindow{
		Start: origin.Add(10),
		End:   origin.Add(30),
		Clock: UTCBound{Synchronized: true, UncertaintyNS: 3},
	}
	for _, tc := range []struct {
		offset   int64
		location string
	}{
		{4, "before"},
		{5, "boundary"},
		{10, "boundary"},
		{14, "boundary"},
		{15, "inside"},
		{24, "inside"},
		{25, "boundary"},
		{30, "boundary"},
		{34, "boundary"},
		{35, "after"},
	} {
		result, err := QualifyUTCOccurrence(origin.Add(time.Duration(tc.offset)), source, window)
		require.NoError(t, err)
		require.Equal(t, tc.location, result.Location, "offset %d", tc.offset)
		require.Equal(t, origin.Add(time.Duration(tc.offset-2)), result.Earliest)
		require.Equal(t, origin.Add(time.Duration(tc.offset+2)), result.Latest)
	}
	for _, bad := range []UTCBound{{}, {Synchronized: true}, {Synchronized: true, UncertaintyNS: -1}, {UncertaintyNS: 2}} {
		_, err := QualifyUTCOccurrence(origin.Add(20), bad, window)
		require.Error(t, err)
		invalid := window
		invalid.Clock = bad
		_, err = QualifyUTCOccurrence(origin.Add(20), source, invalid)
		require.Error(t, err)
	}
}

func TestUTCDurationsPreserveUncertainOrderingAndRejectContradictions(t *testing.T) {
	t.Parallel()
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := UTCBound{Synchronized: true, UncertaintyNS: 2}
	second := UTCBound{Synchronized: true, UncertaintyNS: 3}
	for _, tc := range []struct {
		delta, lower, upper int64
		known               bool
	}{
		{10, 5, 15, true}, {5, 0, 10, true}, {0, -5, 5, false}, {-4, -9, 1, false},
	} {
		result, err := BoundUTCDuration(origin, first, origin.Add(time.Duration(tc.delta)), second)
		require.NoError(t, err)
		require.Equal(
			t,
			UTCDurationBounds{LowerNS: tc.lower, UpperNS: tc.upper, OrderKnown: tc.known},
			result,
		)
	}
	_, err := BoundUTCDuration(origin, first, origin.Add(-6), second)
	require.ErrorContains(t, err, "contradicts")
	_, err = BoundUTCDuration(
		origin,
		first,
		origin.Add(10),
		UTCBound{Synchronized: true, UncertaintyNS: math.MaxInt64},
	)
	require.Error(t, err)
	_, err = BoundUTCDuration(origin, first, origin.AddDate(1000, 0, 0), second)
	require.Error(t, err)
}
