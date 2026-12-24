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
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

//go:fix inline
func propagationBound(v int64) *int64 { return new(v) }

func TestPropagationIntervalsKeepUnknownSeparateFromProvenNonarrival(t *testing.T) {
	t.Parallel()
	population := []string{"d", "c", "b", "a"}
	rows := []PropagationInterval{
		{Node: "a", State: "bounded", LowerNS: propagationBound(10), UpperNS: propagationBound(10)},
		{Node: "b", State: "bounded", LowerNS: propagationBound(20), UpperNS: propagationBound(20)},
		{Node: "c", State: "bounded", LowerNS: propagationBound(30), UpperNS: propagationBound(30)},
		{Node: "d", State: "unknown", Reason: "follower can coalesce transient selections"},
	}
	result, err := BoundPropagationFraction(population, rows, 3, 4)
	require.NoError(t, err)
	require.EqualValues(t, 3, result.Required)
	require.EqualValues(t, 20, *result.LowerNS)
	require.EqualValues(t, 30, *result.UpperNS)
	require.Len(t, result.Members, 4)
	require.Len(t, result.Population, 4)
	require.Equal(t, uint64(1), result.States["unknown"])
	require.Equal(t, []string{"a", "b", "c", "d"}, result.Population)
	require.Equal(t, []string{"d", "c", "b", "a"}, population)
	result, err = BoundPropagationFraction(population, rows, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 4, result.Required)
	require.EqualValues(t, 30, *result.LowerNS)
	require.Nil(t, result.UpperNS)
	rows[3] = PropagationInterval{
		Node:    "d",
		State:   "right_censored",
		LowerNS: propagationBound(40),
		Reason:  "complete native source has no adoption through the qualified horizon",
	}
	result, err = BoundPropagationFraction(population, rows, 3, 4)
	require.NoError(t, err)
	require.EqualValues(t, 30, *result.LowerNS)
	require.EqualValues(t, 30, *result.UpperNS)
	require.Equal(t, uint64(1), result.States["right_censored"])
	result, err = BoundPropagationFraction(population, rows, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 40, *result.LowerNS)
	require.Nil(t, result.UpperNS)
}

func TestPropagationIntervalEndpointsEncloseIndependentEnumeratedOutcomes(t *testing.T) {
	t.Parallel()
	ranges := [][2]int64{{-3, -1}, {0, 4}, {2, 6}}
	rows := []PropagationInterval{}
	names := []string{"a", "b", "c"}
	for i, r := range ranges {
		rows = append(
			rows,
			PropagationInterval{
				Node:    names[i],
				State:   "bounded",
				LowerNS: new(r[0]),
				UpperNS: new(r[1]),
			},
		)
	}
	for rank := 1; rank <= 3; rank++ {
		minimum, maximum := int64(math.MaxInt64), int64(math.MinInt64)
		for a := ranges[0][0]; a <= ranges[0][1]; a++ {
			for b := ranges[1][0]; b <= ranges[1][1]; b++ {
				for c := ranges[2][0]; c <= ranges[2][1]; c++ {
					actual := []int64{a, b, c}
					slices.Sort(actual)
					minimum = min(minimum, actual[rank-1])
					maximum = max(maximum, actual[rank-1])
				}
			}
		}
		result, err := BoundPropagationFraction(names, rows, uint64(rank), 3)
		require.NoError(t, err)
		require.Equal(t, minimum, *result.LowerNS)
		require.Equal(t, maximum, *result.UpperNS)
	}
	// Unknown arrival may precede every observed arrival or occur after them all.
	for rank := 1; rank <= 4; rank++ {
		minimum, maximum := int64(math.MaxInt64), int64(math.MinInt64)
		for _, unknown := range []int64{-100, 0, 15, 25, 35, 100} {
			actual := []int64{10, 20, 30, unknown}
			slices.Sort(actual)
			minimum = min(minimum, actual[rank-1])
			maximum = max(maximum, actual[rank-1])
		}
		input := []PropagationInterval{
			{
				Node:    "a",
				State:   "bounded",
				LowerNS: propagationBound(10),
				UpperNS: propagationBound(10),
			},
			{
				Node:    "b",
				State:   "bounded",
				LowerNS: propagationBound(20),
				UpperNS: propagationBound(20),
			},
			{
				Node:    "c",
				State:   "bounded",
				LowerNS: propagationBound(30),
				UpperNS: propagationBound(30),
			},
			{Node: "d", State: "unknown", Reason: "missing qualified adoption evidence"},
		}
		result, err := BoundPropagationFraction(
			[]string{"a", "b", "c", "d"},
			input,
			uint64(rank),
			4,
		)
		require.NoError(t, err)
		if rank == 1 {
			require.Nil(t, result.LowerNS)
		} else {
			require.Equal(t, minimum, *result.LowerNS)
		}
		if rank == 4 {
			require.Nil(t, result.UpperNS)
		} else {
			require.Equal(t, maximum, *result.UpperNS)
		}
	}
}

func TestPropagationIntervalJSONPreservesFiniteZeroAndUnboundedEndpoints(t *testing.T) {
	t.Parallel()
	for _, row := range []PropagationInterval{
		{Node: "a", State: "bounded", LowerNS: propagationBound(0), UpperNS: propagationBound(0)},
		{Node: "a", State: "unknown", Reason: "not observed"},
		{Node: "a", State: "left_censored", UpperNS: propagationBound(0), Reason: "selected before baseline"},
		{Node: "a", State: "right_censored", LowerNS: propagationBound(0), Reason: "complete source horizon"},
	} {
		result, err := BoundPropagationFraction(
			[]string{"a"},
			[]PropagationInterval{row},
			math.MaxUint64-1,
			math.MaxUint64,
		)
		require.NoError(t, err)
		require.EqualValues(t, 1, result.Required)
		raw, err := json.Marshal(result)
		require.NoError(t, err)
		var decoded PropagationQuantile
		require.NoError(t, json.Unmarshal(raw, &decoded))
		require.Equal(t, result, decoded)
		require.Equal(t, row.LowerNS, result.LowerNS)
		require.Equal(t, row.UpperNS, result.UpperNS)
	}
}

func TestPropagationIntervalResultOwnsItsRetainedBounds(t *testing.T) {
	t.Parallel()
	lower, upper := int64(1), int64(2)
	input := []PropagationInterval{{Node: "a", State: "bounded", LowerNS: &lower, UpperNS: &upper}}
	result, err := BoundPropagationFraction([]string{"a"}, input, 1, 1)
	require.NoError(t, err)
	lower, upper = 8, 9
	require.EqualValues(t, 1, *result.Members[0].LowerNS)
	require.EqualValues(t, 2, *result.Members[0].UpperNS)
	*result.Members[0].LowerNS = 10
	require.EqualValues(t, 1, *result.LowerNS)
	require.EqualValues(t, 2, *result.UpperNS)
}

func TestPropagationIntervalsRejectMissingPopulationAndInventedBounds(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"empty-population", "duplicate-node", "empty-node", "missing-member", "foreign-member", "duplicate-arrival", "zero-numerator", "zero-denominator", "overfull-fraction", "reversed-bounds", "missing-lower", "missing-upper", "false-unknown", "false-right-censor", "false-left-censor", "missing-provenance", "unknown-state"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			population := []string{"a"}
			input := []PropagationInterval{
				{
					Node:    "a",
					State:   "bounded",
					LowerNS: propagationBound(0),
					UpperNS: propagationBound(10),
				},
			}
			numerator, denominator := uint64(1), uint64(1)
			switch kind {
			case "empty-population":
				population = nil
			case "duplicate-node":
				population = append(population, "a")
			case "empty-node":
				population = []string{""}
			case "missing-member":
				population = append(population, "b")
			case "foreign-member":
				input[0].Node = "b"
			case "duplicate-arrival":
				input = append(input, input[0])
			case "zero-numerator":
				numerator = 0
			case "zero-denominator":
				denominator = 0
			case "overfull-fraction":
				numerator = 2
			case "reversed-bounds":
				input[0].LowerNS = propagationBound(20)
			case "missing-lower":
				input[0].LowerNS = nil
			case "missing-upper":
				input[0].UpperNS = nil
			case "false-unknown":
				input[0].State = "unknown"
				input[0].Reason = "unavailable"
			case "false-right-censor":
				input[0].State = "right_censored"
				input[0].Reason = "incomplete source"
			case "false-left-censor":
				input[0].State = "left_censored"
				input[0].Reason = "incomplete source"
			case "missing-provenance":
				input[0] = PropagationInterval{Node: "a", State: "unknown"}
			case "unknown-state":
				input[0].State = "absent"
			}
			_, err := BoundPropagationFraction(population, input, numerator, denominator)
			require.Error(t, err)
		})
	}
}
