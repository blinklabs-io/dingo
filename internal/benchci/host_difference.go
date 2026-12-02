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

import "errors"

// SignedHostDifference preserves either ordering of two common-host boundaries.
// It does not assert that the second event is causally downstream of the first.
type SignedHostDifference struct {
	LowerNS  int64  `json:"lower_ns"`
	UpperNS  int64  `json:"upper_ns"`
	Ordering string `json:"ordering"`
}

// BoundSignedHostDifference propagates both endpoints without clamping reverse
// or overlapping intervals. The caller verifies their shared clock domain.
func BoundSignedHostDifference(from, to HostMembership) (SignedHostDifference, error) {
	var result SignedHostDifference
	if from.EarliestNS > from.LatestNS || to.EarliestNS > to.LatestNS {
		return result, errors.New("invalid signed host difference boundaries")
	}
	var err error
	result.LowerNS, err = hostClockSubtract(to.EarliestNS, from.LatestNS)
	if err != nil {
		return SignedHostDifference{}, err
	}
	result.UpperNS, err = hostClockSubtract(to.LatestNS, from.EarliestNS)
	if err != nil {
		return SignedHostDifference{}, err
	}
	switch {
	case result.LowerNS >= 0:
		result.Ordering = "forward"
	case result.UpperNS < 0:
		result.Ordering = "reverse"
	default:
		result.Ordering = "overlap"
	}
	return result, nil
}
