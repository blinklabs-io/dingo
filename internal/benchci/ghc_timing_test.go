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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGHCWindowPreservesReadSkewAndNativeDuration(t *testing.T) {
	t.Parallel()
	log, err := ReadGHCEventLog(bytes.NewReader(ghcNativeFixture(42)))
	require.NoError(t, err)
	analysis, err := ReduceGHCCollections(log, 42)
	require.NoError(t, err)
	at := analysis.WallAnchors[0].WallUTC
	clock := UTCBound{Synchronized: true, UncertaintyNS: 5}
	coverage := GHCClockCoverage{
		Start: at.Add(-time.Second),
		End:   at.Add(time.Second),
		Clock: clock,
	}
	window := UTCWindow{Start: at.Add(50), End: at.Add(300), Clock: clock}
	rows, err := QualifyGHCCollections(analysis, coverage, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.True(t, rows[0].Inside)
	require.EqualValues(t, 40, rows[0].NativeDurationNS)
	require.Equal(t, at.Add(75), rows[0].Start.Earliest)
	require.Equal(t, at.Add(105), rows[0].Start.Latest)
	require.Equal(t, at.Add(135), rows[0].Live.Earliest)
	require.Equal(t, at.Add(165), rows[0].Live.Latest)
	require.Nil(t, rows[1].Live)
	window.Start = at.Add(90)
	rows, err = QualifyGHCCollections(analysis, coverage, window)
	require.NoError(t, err)
	require.Equal(t, "boundary", rows[0].Start.Location)
	require.False(t, rows[0].Inside)
	coverage.Clock.Synchronized = false
	rows, err = QualifyGHCCollections(analysis, coverage, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Nil(t, rows[0].Start)
	require.NotEmpty(t, rows[0].Unavailable)
	require.EqualValues(t, 40, rows[0].NativeDurationNS)
	coverage.Clock = clock
	coverage.Start = at.Add(1)
	rows, err = QualifyGHCCollections(analysis, coverage, window)
	require.NoError(t, err)
	require.Nil(t, rows[0].Live)
	require.Contains(t, rows[0].Unavailable, "coverage")
}

func TestGHCWindowRejectsContradictoryAnchorsAndOverflow(t *testing.T) {
	t.Parallel()
	log, err := ReadGHCEventLog(bytes.NewReader(ghcNativeFixture(42)))
	require.NoError(t, err)
	analysis, err := ReduceGHCCollections(log, 42)
	require.NoError(t, err)
	at := analysis.WallAnchors[0].WallUTC
	clock := UTCBound{Synchronized: true, UncertaintyNS: 5}
	coverage := GHCClockCoverage{
		Start: at.Add(-time.Second),
		End:   at.Add(time.Second),
		Clock: clock,
	}
	window := UTCWindow{Start: at.Add(50), End: at.Add(300), Clock: clock}
	anchor := analysis.WallAnchors[0]
	anchor.WallUTC = anchor.WallUTC.Add(time.Millisecond)
	analysis.WallAnchors = append(analysis.WallAnchors, anchor)
	rows, err := QualifyGHCCollections(analysis, coverage, window)
	require.ErrorContains(t, err, "contradict")
	require.Nil(t, rows)
	analysis.WallAnchors = analysis.WallAnchors[:1]
	coverage.Clock.UncertaintyNS = math.MaxInt64
	rows, err = QualifyGHCCollections(analysis, coverage, window)
	require.ErrorContains(t, err, "overflows")
	require.Nil(t, rows)
}
