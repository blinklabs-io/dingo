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

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestReferenceHostForgeKeepsQualifiedEdgesAndAllOutcomes(t *testing.T) {
	t.Parallel()
	for _, terminal := range []string{"AdoptedBlock", "DidntAdoptBlock", "ForgedInvalidBlock", "AdoptionThreadDied"} {
		t.Run(terminal, func(t *testing.T) {
			raw := referenceForgeRows(t, terminal)
			analysis, err := ReduceReferenceForge(raw)
			require.NoError(t, err)
			at := raw[0].UTC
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
			window, err := model.Window(at.Add(50), at.Add(750))
			require.NoError(t, err)
			result, err := QualifyReferenceHostForge(analysis, *model, window)
			require.NoError(t, err)
			require.NotEmpty(t, result)
			inside := 0
			for _, row := range result {
				require.True(t, row.AttemptComplete)
				require.EqualValues(t, 1, row.Attempt)
				require.EqualValues(t, 12, row.Slot)
				if row.Edge.Name == "leadership_to_signed" {
					require.Equal(
						t,
						HostDurationBounds{
							LowerNS:    296,
							UpperNS:    304,
							OrderKnown: true,
						},
						row.Duration,
					)
				} else {
					require.Equal(t, HostDurationBounds{LowerNS: 96, UpperNS: 104, OrderKnown: true}, row.Duration)
				}
				if row.Inside {
					inside++
				}
			}
			if terminal == "AdoptedBlock" {
				require.Len(t, result, 9)
				require.Equal(t, 7, inside)
			}
			analysis.Attempts[0].Edges[0].To.Generation++
			_, err = QualifyReferenceHostForge(analysis, *model, window)
			require.ErrorContains(t, err, "source identities")
		})
	}
}

func TestHostDurationKeepsAmbiguousOrderingAndRejectsOverflow(t *testing.T) {
	t.Parallel()
	result, err := BoundHostDuration(
		HostMembership{EarliestNS: 10, LatestNS: 20},
		HostMembership{EarliestNS: 15, LatestNS: 25},
	)
	require.NoError(t, err)
	require.Equal(t, HostDurationBounds{LowerNS: -5, UpperNS: 15}, result)
	_, err = BoundHostDuration(
		HostMembership{EarliestNS: 30, LatestNS: 40},
		HostMembership{EarliestNS: 15, LatestNS: 25},
	)
	require.ErrorContains(t, err, "negative")
	_, err = BoundHostDuration(
		HostMembership{EarliestNS: math.MinInt64, LatestNS: math.MinInt64},
		HostMembership{EarliestNS: 1, LatestNS: 2},
	)
	require.ErrorContains(t, err, "overflows")
}
