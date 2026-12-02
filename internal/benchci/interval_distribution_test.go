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
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWindowIntervalQuantileMatchesIndependentSubsetAndEndpointEnumeration(t *testing.T) {
	t.Parallel()
	for mandatory := 1; mandatory <= 3; mandatory++ {
		for optional := 0; optional <= 4; optional++ {
			var samples []WindowIntervalSample
			for index := 0; index < mandatory+optional; index++ {
				lower := int64((index*7+mandatory)%17 - 8)
				upper := lower + int64(index%4)
				membership := "inside"
				if index >= mandatory {
					membership = "boundary"
				}
				samples = append(
					samples,
					WindowIntervalSample{
						Item:       fmt.Sprint(index),
						Membership: membership,
						LowerNS:    &lower,
						UpperNS:    &upper,
					},
				)
			}
			for _, fraction := range [][2]uint64{{0, 1}, {1, 10}, {1, 2}, {3, 4}, {1, 1}} {
				first := true
				var wantLower, wantUpper int64
				for subset := 0; subset < 1<<optional; subset++ {
					selected := slices.Clone(samples[:mandatory])
					for index := 0; index < optional; index++ {
						if subset&(1<<index) != 0 {
							selected = append(selected, samples[mandatory+index])
						}
					}
					for endpoints := 0; endpoints < 1<<len(selected); endpoints++ {
						values := make([]int64, len(selected))
						for index, sample := range selected {
							values[index] = *sample.LowerNS
							if endpoints&(1<<index) != 0 {
								values[index] = *sample.UpperNS
							}
						}
						slices.Sort(values)
						index := min(
							uint64(len(values))*fraction[0]/fraction[1],
							uint64(len(values)-1),
						)
						value := values[index]
						if first {
							wantLower, wantUpper = value, value
							first = false
						} else {
							wantLower = min(wantLower, value)
							wantUpper = max(wantUpper, value)
						}
					}
				}
				got, err := BoundWindowIntervalQuantile(samples, fraction[0], fraction[1])
				require.NoError(t, err)
				require.Empty(t, got.Unavailable)
				require.EqualValues(t, mandatory, got.MinimumPopulation)
				require.EqualValues(t, mandatory+optional, got.MaximumPopulation)
				require.NotNil(t, got.LowerNS)
				require.NotNil(t, got.UpperNS)
				require.Equal(t, wantLower, *got.LowerNS)
				require.Equal(t, wantUpper, *got.UpperNS)
			}
		}
	}
}

func TestWindowIntervalQuantileRetainsUnknownOptionalAndExcludedMembers(t *testing.T) {
	t.Parallel()
	got, err := BoundWindowIntervalQuantile([]WindowIntervalSample{
		{Item: "known", Membership: "inside", LowerNS: new(int64(10)), UpperNS: new(int64(10))},
		{
			Item:        "unknown",
			Membership:  "unqualified",
			Unavailable: "source clock cannot establish membership or value",
		},
		{Item: "before", Membership: "before", LowerNS: new(int64(-100)), UpperNS: new(int64(-90))},
		{Item: "after", Membership: "after", LowerNS: new(int64(200)), UpperNS: new(int64(210))},
	}, 1, 1)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.MinimumPopulation)
	require.EqualValues(t, 2, got.MaximumPopulation)
	require.EqualValues(t, 10, *got.LowerNS)
	require.Nil(t, got.UpperNS)
	require.Equal(t, []string{"known"}, got.Mandatory)
	require.Equal(t, []string{"unknown"}, got.Optional)
	require.Equal(t, []string{"after", "before"}, got.Excluded)
	require.Equal(t, []string{"unknown"}, got.Unbounded)
	require.EqualValues(t, 1, got.Memberships["unqualified"])
	got, err = BoundWindowIntervalQuantile([]WindowIntervalSample{
		{Item: "unknown", Membership: "inside", Unavailable: "no usable timestamp"},
		{Item: "known", Membership: "inside", LowerNS: new(int64(10)), UpperNS: new(int64(20))},
	}, 1, 2)
	require.NoError(t, err)
	require.EqualValues(t, 10, *got.LowerNS)
	require.Nil(t, got.UpperNS)
	got, err = BoundWindowIntervalQuantile(
		[]WindowIntervalSample{
			{Item: "maybe", Membership: "boundary", LowerNS: new(int64(0)), UpperNS: new(int64(0))},
		},
		1,
		1,
	)
	require.NoError(t, err)
	require.NotEmpty(t, got.Unavailable)
	require.Nil(t, got.LowerNS)
	require.Nil(t, got.UpperNS)
	require.EqualValues(t, 0, got.MinimumPopulation)
	require.EqualValues(t, 1, got.MaximumPopulation)
}

func TestWindowIntervalQuantilePreservesExactZeroAndOwnsBounds(t *testing.T) {
	t.Parallel()
	zero := int64(0)
	got, err := BoundWindowIntervalQuantile(
		[]WindowIntervalSample{
			{Item: "zero", Membership: "inside", LowerNS: &zero, UpperNS: &zero},
		},
		1,
		1,
	)
	require.NoError(t, err)
	require.NotNil(t, got.LowerNS)
	require.NotNil(t, got.UpperNS)
	require.Zero(t, *got.LowerNS)
	*got.LowerNS = 100
	require.Zero(t, zero)
	require.Zero(t, *got.UpperNS)
}

func TestWindowIntervalQuantileRejectsInvalidMembersAndFractions(t *testing.T) {
	t.Parallel()
	for _, samples := range [][]WindowIntervalSample{
		{{Item: "", Membership: "inside", LowerNS: new(int64(0)), UpperNS: new(int64(0))}},
		{{Item: "a", Membership: "inside", LowerNS: new(int64(2)), UpperNS: new(int64(1))}},
		{{Item: "a", Membership: "inside"}},
		{{Item: "a", Membership: "inside", LowerNS: new(int64(0)), UpperNS: new(int64(1)), Unavailable: "contradiction"}},
		{{Item: "a", Membership: "unknown", Unavailable: "unknown value"}},
		{{Item: "a", Membership: "inside", Unavailable: "unknown value"}, {Item: "a", Membership: "inside", Unavailable: "duplicate"}},
	} {
		_, err := BoundWindowIntervalQuantile(samples, 1, 2)
		require.Error(t, err)
	}
	for _, fraction := range [][2]uint64{{1, 0}, {2, 1}} {
		_, err := BoundWindowIntervalQuantile(nil, fraction[0], fraction[1])
		require.Error(t, err)
	}
	got, err := BoundWindowIntervalQuantile(nil, 1, 2)
	require.NoError(t, err)
	require.NotEmpty(t, got.Unavailable)
}

func TestWindowIntervalQuantileUsesIOCentileIndex(t *testing.T) {
	t.Parallel()
	got, err := BoundWindowIntervalQuantile(
		[]WindowIntervalSample{
			{Item: "first", Membership: "inside", LowerNS: new(int64(10)), UpperNS: new(int64(10))},
			{Item: "second", Membership: "inside", LowerNS: new(int64(20)), UpperNS: new(int64(20))},
		},
		1,
		2,
	)
	require.NoError(t, err)
	require.EqualValues(t, 20, *got.LowerNS)
	require.EqualValues(t, 20, *got.UpperNS)

	samples := make([]WindowIntervalSample, 90)
	for i := range samples {
		lower, upper := int64(i), int64(i)
		samples[i] = WindowIntervalSample{
			Item: fmt.Sprintf("sample-%d", i), Membership: "inside",
			LowerNS: &lower, UpperNS: &upper,
		}
	}
	got, err = BoundWindowIntervalQuantile(samples, 7, 10)
	require.NoError(t, err)
	require.EqualValues(t, 62, *got.LowerNS)
	require.EqualValues(t, 62, *got.UpperNS)

	ten, twenty := int64(10), int64(20)
	got, err = BoundWindowIntervalQuantile(
		[]WindowIntervalSample{
			{Item: "a", Membership: "inside", LowerNS: &ten, UpperNS: &ten},
			{Item: "b", Membership: "inside", LowerNS: &ten, UpperNS: &ten},
			{Item: "c", Membership: "inside", LowerNS: &twenty, UpperNS: &twenty},
			{Item: "d", Membership: "inside", LowerNS: &twenty, UpperNS: &twenty},
		},
		1,
		2,
	)
	require.NoError(t, err)
	require.EqualValues(t, 20, *got.LowerNS)
	require.EqualValues(t, 20, *got.UpperNS)
}
