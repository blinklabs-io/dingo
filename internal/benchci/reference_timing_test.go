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

func TestReferenceForgeTimingUsesQualifiedWindowAndOriginalAttempt(t *testing.T) {
	t.Parallel()
	rows := referenceForgeRows(t, "AdoptedBlock")
	analysis, err := ReduceReferenceForge(rows)
	require.NoError(t, err)
	clock := UTCBound{Synchronized: true, UncertaintyNS: 10}
	origin := rows[0].UTC
	window := UTCWindow{Start: origin.Add(50), End: origin.Add(750), Clock: clock}
	timings, err := QualifyReferenceForge(analysis, clock, window)
	require.NoError(t, err)
	require.Len(t, timings, 9)
	inside := 0
	for _, row := range timings {
		require.Equal(t, "reference", row.Source)
		require.Equal(t, uint64(1), row.Attempt)
		require.Equal(t, uint64(12), row.Slot)
		require.Equal(t, "self_adopted", row.Outcome)
		require.True(t, row.AttemptComplete)
		require.NotNil(t, row.From)
		require.NotNil(t, row.To)
		require.NotNil(t, row.Duration)
		require.Empty(t, row.Unavailable)
		if row.Edge.Name == "leadership_to_signed" {
			require.Equal(
				t,
				UTCDurationBounds{LowerNS: 280, UpperNS: 320, OrderKnown: true},
				*row.Duration,
			)
		} else {
			require.Equal(t, UTCDurationBounds{LowerNS: 80, UpperNS: 120, OrderKnown: true}, *row.Duration)
		}
		if row.Inside {
			inside++
		}
	}
	require.Equal(t, 7, inside)
	require.Equal(t, "before", timings[0].From.Location)
	unqualified, err := QualifyReferenceForge(analysis, UTCBound{}, window)
	require.NoError(t, err)
	require.Len(t, unqualified, 9)
	for _, row := range unqualified {
		require.Nil(t, row.Duration)
		require.Nil(t, row.From)
		require.Nil(t, row.To)
		require.False(t, row.Inside)
		require.NotEmpty(t, row.Unavailable)
	}
}

func TestReferenceForgeTimingRejectsSourceSubstitutionAndClockContradictions(t *testing.T) {
	t.Parallel()
	for _, change := range []func(*ReferenceForgeAnalysis){
		func(a *ReferenceForgeAnalysis) { a.Attempts[0].Edges[0].To.Source = "other" },
		func(a *ReferenceForgeAnalysis) { a.Attempts[0].Edges[0].To.Generation++ },
		func(a *ReferenceForgeAnalysis) { a.Attempts[0].Edges[0].To.Thread = "other" },
		func(a *ReferenceForgeAnalysis) {
			a.Attempts[0].Edges[0].To.UTC = a.Attempts[0].Edges[0].From.UTC.Add(-time.Second)
		},
	} {
		rows := referenceForgeRows(t, "AdoptedBlock")
		analysis, err := ReduceReferenceForge(rows)
		require.NoError(t, err)
		change(analysis)
		clock := UTCBound{Synchronized: true, UncertaintyNS: 10}
		_, err = QualifyReferenceForge(
			analysis,
			clock,
			UTCWindow{
				Start: rows[0].UTC.Add(-time.Second),
				End:   rows[0].UTC.Add(time.Second),
				Clock: clock,
			},
		)
		require.Error(t, err)
	}
}
