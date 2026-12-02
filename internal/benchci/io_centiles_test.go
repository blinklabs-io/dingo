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

	"github.com/stretchr/testify/require"
)

func TestIOAnalysisCentileSets(t *testing.T) {
	t.Parallel()
	require.Equal(t, [29]centileFraction{
		{0, 1},
		{1, 100},
		{1, 20},
		{1, 10},
		{1, 5},
		{3, 10},
		{2, 5},
		{1, 2},
		{3, 5},
		{7, 10},
		{3, 4},
		{4, 5},
		{17, 20},
		{7, 8},
		{9, 10},
		{37, 40},
		{19, 20},
		{97, 100},
		{49, 50},
		{99, 100},
		{199, 200},
		{997, 1000},
		{499, 500},
		{999, 1000},
		{1999, 2000},
		{9997, 10000},
		{4999, 5000},
		{9999, 10000},
		{1, 1},
	}, ioStandardCentiles())
	require.Equal(t, [8]centileFraction{
		{1, 2},
		{4, 5},
		{9, 10},
		{23, 25},
		{47, 50},
		{24, 25},
		{49, 50},
		{1, 1},
	}, ioAdoptionCentiles())
}

func TestIOCentileRankUsesZeroBasedIndexWithoutOverflow(t *testing.T) {
	t.Parallel()
	require.EqualValues(t, 1, ioCentileRank(2, 0, 1))
	require.EqualValues(t, 2, ioCentileRank(2, 1, 2))
	require.EqualValues(t, 2, ioCentileRank(2, 1, 1))
	// locli's binary64 0.7 times 90 lies just below 63.
	require.EqualValues(t, 63, ioCentileRank(90, 7, 10))
	require.Equal(t, uint64(math.MaxUint64), ioCentileRank(
		math.MaxUint64,
		math.MaxUint64-1,
		math.MaxUint64,
	))
}
