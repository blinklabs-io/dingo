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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPropagationKeepsNonadoptingMembersInTheDenominator(t *testing.T) {
	t.Parallel()
	population := []string{"e", "d", "c", "b", "a"}
	arrivals := []PropagationArrival{
		{Node: "c", AfterNS: 5},
		{Node: "a", AfterNS: 4},
		{Node: "b", AfterNS: 3},
		{Node: "a", AfterNS: 1},
		{Node: "d", AfterNS: 12},
	}
	three, err := PropagationFraction(population, arrivals, 10, 1, 2)
	require.NoError(t, err)
	require.Equal(t, uint64(3), three.Required)
	require.NotNil(t, three.ReachedAfterNS)
	require.EqualValues(t, 5, *three.ReachedAfterNS)
	require.Equal(t, []PropagationArrival{
		{
			Node:    "a",
			AfterNS: 1,
		}, {Node: "b", AfterNS: 3}, {Node: "c", AfterNS: 5},
	}, three.FirstAdoptions)
	require.Equal(t, []string{"d", "e"}, three.NotObserved)
	four, err := PropagationFraction(population, arrivals, 10, 4, 5)
	require.NoError(t, err)
	require.Equal(t, uint64(4), four.Required)
	require.Nil(t, four.ReachedAfterNS)
	require.EqualValues(t, 10, four.HorizonNS)
	require.Len(t, four.Population, 5)
	require.Equal(t, []string{"e", "d", "c", "b", "a"}, population)
}

func TestPropagationDistinguishesZeroLatencyFromCensoring(t *testing.T) {
	t.Parallel()
	zero, err := PropagationFraction(
		[]string{"a"},
		[]PropagationArrival{{Node: "a"}},
		10,
		1,
		1,
	)
	require.NoError(t, err)
	require.NotNil(t, zero.ReachedAfterNS)
	require.Zero(t, *zero.ReachedAfterNS)
	missing, err := PropagationFraction([]string{"a"}, nil, 10, 1, 1)
	require.NoError(t, err)
	require.Nil(t, missing.ReachedAfterNS)
	require.Equal(t, []string{"a"}, missing.NotObserved)
}

func TestPropagationFractionRoundingCannotOverflow(t *testing.T) {
	t.Parallel()
	result, err := PropagationFraction(
		[]string{"a", "b", "c"},
		[]PropagationArrival{
			{
				Node:    "a",
				AfterNS: 1,
			}, {Node: "b", AfterNS: 2}, {Node: "c", AfterNS: 3},
		},
		10,
		math.MaxUint64-1,
		math.MaxUint64,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(3), result.Required)
	require.NotNil(t, result.ReachedAfterNS)
	require.EqualValues(t, 3, *result.ReachedAfterNS)
}

func TestPropagationTiesAtTheHorizonAndSmallFractions(t *testing.T) {
	t.Parallel()
	arrivals := []PropagationArrival{
		{Node: "b", AfterNS: 10}, {Node: "a", AfterNS: 10},
	}
	result, err := PropagationFraction(
		[]string{"c", "b", "a"},
		arrivals,
		10,
		1,
		math.MaxUint64,
	)
	require.NoError(t, err)
	require.Equal(t, uint64(1), result.Required)
	require.NotNil(t, result.ReachedAfterNS)
	require.EqualValues(t, 10, *result.ReachedAfterNS)
	require.Equal(t, []PropagationArrival{
		{Node: "a", AfterNS: 10}, {Node: "b", AfterNS: 10},
	}, result.FirstAdoptions)
}

func TestPropagationJSONPreservesZeroAndCensoredResults(t *testing.T) {
	t.Parallel()
	for name, arrivals := range map[string][]PropagationArrival{
		"zero":     {{Node: "a"}},
		"censored": nil,
	} {
		t.Run(name, func(t *testing.T) {
			original, err := PropagationFraction(
				[]string{"a"},
				arrivals,
				10,
				1,
				1,
			)
			require.NoError(t, err)
			raw, err := json.Marshal(original)
			require.NoError(t, err)
			var decoded PropagationSample
			require.NoError(t, json.Unmarshal(raw, &decoded))
			require.Equal(t, original, decoded)
			if name == "censored" {
				require.Contains(t, string(raw), `"reached_after_ns":null`)
			} else {
				require.Contains(t, string(raw), `"reached_after_ns":0`)
			}
		})
	}
}

func TestPropagationRejectsUnknownMembersAndInvalidIntervals(t *testing.T) {
	t.Parallel()
	for name, arrivals := range map[string][]PropagationArrival{
		"collector": {{Node: "observer", AfterNS: 1}},
		"negative":  {{Node: "a", AfterNS: -1}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := PropagationFraction([]string{"a"}, arrivals, 10, 1, 1)
			require.Error(t, err)
		})
	}
	for _, population := range [][]string{nil, {"a", "a"}, {""}} {
		_, err := PropagationFraction(population, nil, 10, 1, 1)
		require.Error(t, err)
	}
	for _, fraction := range [][2]uint64{{0, 1}, {1, 0}, {2, 1}} {
		_, err := PropagationFraction(
			[]string{"a"},
			nil,
			10,
			fraction[0],
			fraction[1],
		)
		require.Error(t, err)
	}
	_, err := PropagationFraction([]string{"a"}, nil, 0, 1, 1)
	require.Error(t, err)
}
