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

func TestSignedHostDifferencePreservesForwardReverseOverlapAndZero(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		from, to HostMembership
		want     SignedHostDifference
	}{
		{HostMembership{EarliestNS: 10, LatestNS: 20}, HostMembership{EarliestNS: 30, LatestNS: 40}, SignedHostDifference{10, 30, "forward"}},
		{HostMembership{EarliestNS: 30, LatestNS: 40}, HostMembership{EarliestNS: 10, LatestNS: 20}, SignedHostDifference{-30, -10, "reverse"}},
		{HostMembership{EarliestNS: 10, LatestNS: 20}, HostMembership{EarliestNS: 15, LatestNS: 25}, SignedHostDifference{-5, 15, "overlap"}},
		{HostMembership{EarliestNS: 0, LatestNS: 0}, HostMembership{EarliestNS: 0, LatestNS: 0}, SignedHostDifference{0, 0, "forward"}},
	} {
		result, err := BoundSignedHostDifference(tc.from, tc.to)
		require.NoError(t, err)
		require.Equal(t, tc.want, result)
	}
	for _, tc := range []struct{ from, to HostMembership }{
		{HostMembership{EarliestNS: 2, LatestNS: 1}, HostMembership{}},
		{HostMembership{}, HostMembership{EarliestNS: 2, LatestNS: 1}},
		{HostMembership{EarliestNS: math.MinInt64, LatestNS: math.MinInt64}, HostMembership{EarliestNS: math.MaxInt64, LatestNS: math.MaxInt64}},
		{HostMembership{EarliestNS: math.MaxInt64, LatestNS: math.MaxInt64}, HostMembership{EarliestNS: math.MinInt64, LatestNS: math.MinInt64}},
	} {
		_, err := BoundSignedHostDifference(tc.from, tc.to)
		require.Error(t, err)
	}
}
