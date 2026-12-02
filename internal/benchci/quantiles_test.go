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

func TestLatencyQuantileBoundsCompatibleCompletedPopulations(t *testing.T) {
	t.Parallel()
	one, four := int64(1), int64(4)
	population := []LatencyObservation{
		{Item: "a", DurationNS: &one, HorizonNS: 10},
		{Item: "b", DurationNS: &four, HorizonNS: 10},
		{Item: "unknown", HorizonNS: 2},
	}
	for _, fraction := range [][2]uint64{{1, 3}, {1, 2}, {1, 1}} {
		bounds, err := LatencyQuantile(population, fraction[0], fraction[1])
		require.NoError(t, err)
		for _, completion := range []int64{3, 4, 5, 100} {
			values := []int64{one, four, completion}
			slices.Sort(values)
			// Independent nearest ranks for the three explicitly requested fractions.
			index := map[[2]uint64]int{{1, 3}: 0, {1, 2}: 1, {1, 1}: 2}[fraction]
			value := values[index]
			if bounds.LowerExclusive {
				require.Greater(t, value, bounds.LowerNS)
			} else {
				require.GreaterOrEqual(t, value, bounds.LowerNS)
			}
			if bounds.UpperNS != nil {
				require.LessOrEqual(t, value, *bounds.UpperNS)
			}
			if bounds.ValueNS != nil {
				require.Equal(t, value, *bounds.ValueNS)
			}
		}
	}
}

func TestLatencyQuantileRetainsCensoredMembers(t *testing.T) {
	t.Parallel()
	one, five := int64(1), int64(5)
	population := []LatencyObservation{
		{Item: "a", DurationNS: &one, HorizonNS: 10},
		{Item: "b", DurationNS: &five, HorizonNS: 10},
		{Item: "c", HorizonNS: 10},
	}
	median, err := LatencyQuantile(population, 1, 2)
	require.NoError(t, err)
	require.EqualValues(t, 3, median.Population)
	require.EqualValues(t, 2, median.Rank)
	require.EqualValues(t, 2, median.Observed)
	require.Equal(t, []string{"c"}, median.Censored)
	require.NotNil(t, median.ValueNS)
	require.EqualValues(t, 5, *median.ValueNS)
	tail, err := LatencyQuantile(population, 9, 10)
	require.NoError(t, err)
	require.EqualValues(t, 3, tail.Rank)
	require.EqualValues(t, 10, tail.LowerNS)
	require.True(t, tail.LowerExclusive)
	require.Nil(t, tail.UpperNS)
	require.Nil(t, tail.ValueNS)
	raw, err := json.Marshal(tail)
	require.NoError(t, err)
	var decoded QuantileBounds
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, tail, decoded)
}

func TestLatencyQuantileUnequalHorizonsProduceBounds(t *testing.T) {
	t.Parallel()
	five, nine := int64(5), int64(9)
	result, err := LatencyQuantile(
		[]LatencyObservation{
			{Item: "short", HorizonNS: 3},
			{Item: "a", DurationNS: &five, HorizonNS: 10},
			{Item: "b", DurationNS: &nine, HorizonNS: 10},
		},
		1,
		2,
	)
	require.NoError(t, err)
	require.EqualValues(t, 5, result.LowerNS)
	require.False(t, result.LowerExclusive)
	require.NotNil(t, result.UpperNS)
	require.EqualValues(t, 9, *result.UpperNS)
	require.Nil(t, result.ValueNS)
	// A later censoring horizon makes the median identifiable again.
	result, err = LatencyQuantile(
		[]LatencyObservation{
			{Item: "long", HorizonNS: 10},
			{Item: "a", DurationNS: &five, HorizonNS: 10},
			{Item: "b", DurationNS: &nine, HorizonNS: 10},
		},
		1,
		2,
	)
	require.NoError(t, err)
	require.EqualValues(t, 9, *result.ValueNS)
}

func TestLatencyQuantileDistinguishesExactZeroAndUnknown(t *testing.T) {
	t.Parallel()
	zero := int64(0)
	result, err := LatencyQuantile(
		[]LatencyObservation{
			{Item: "observed", DurationNS: &zero, HorizonNS: 0},
		},
		math.MaxUint64-1,
		math.MaxUint64,
	)
	require.NoError(t, err)
	require.NotNil(t, result.ValueNS)
	require.Zero(t, *result.ValueNS)
	result, err = LatencyQuantile(
		[]LatencyObservation{{Item: "unknown", HorizonNS: math.MaxInt64}},
		1,
		1,
	)
	require.NoError(t, err)
	require.EqualValues(t, int64(math.MaxInt64), result.LowerNS)
	require.True(t, result.LowerExclusive)
	require.Nil(t, result.UpperNS)
	require.Nil(t, result.ValueNS)
}

func TestLatencyQuantileRejectsIncompleteAndContradictoryPopulations(
	t *testing.T,
) {
	t.Parallel()
	negative, beyond := int64(-1), int64(11)
	for _, population := range [][]LatencyObservation{nil, {{Item: ""}}, {{Item: "a"}, {Item: "a"}}, {{Item: "a", HorizonNS: -1}}, {{Item: "a", DurationNS: &negative, HorizonNS: 10}}, {{Item: "a", DurationNS: &beyond, HorizonNS: 10}}} {
		_, err := LatencyQuantile(population, 1, 2)
		require.Error(t, err)
	}
	for _, fraction := range [][2]uint64{{0, 1}, {1, 0}, {2, 1}} {
		_, err := LatencyQuantile(
			[]LatencyObservation{{Item: "a", HorizonNS: 1}},
			fraction[0],
			fraction[1],
		)
		require.Error(t, err)
	}
}
