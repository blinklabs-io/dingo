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
	"cmp"
	"errors"
	"slices"
)

// WindowIntervalSample retains both value uncertainty and window membership.
// Inside is mandatory; boundary and unqualified memberships are optional.
// Before/after samples stay accounted for without entering the window's rank.
// Nil endpoints mean negative/positive infinity, never a finite zero.
type WindowIntervalSample struct {
	Item        string `json:"item"`
	Membership  string `json:"membership"`
	LowerNS     *int64 `json:"lower_ns"`
	UpperNS     *int64 `json:"upper_ns"`
	Unavailable string `json:"unavailable"`
}

// WindowIntervalQuantile encloses the nearest-rank quantile for every permitted
// nonempty window population. A possibly empty population has no quantile.
// Unknown values and optional members cannot disappear from its denominator.
type WindowIntervalQuantile struct {
	Numerator         uint64            `json:"numerator"`
	Denominator       uint64            `json:"denominator"`
	MinimumPopulation uint64            `json:"minimum_population"`
	MaximumPopulation uint64            `json:"maximum_population"`
	Mandatory         []string          `json:"mandatory"`
	Optional          []string          `json:"optional"`
	Excluded          []string          `json:"excluded"`
	Unbounded         []string          `json:"unbounded"`
	Memberships       map[string]uint64 `json:"memberships"`
	LowerNS           *int64            `json:"lower_ns"`
	UpperNS           *int64            `json:"upper_ns"`
	Unavailable       string            `json:"unavailable"`
}

func intervalEndpointOrder(a, b *int64, negativeInfinity bool) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		if negativeInfinity {
			return -1
		}
		return 1
	}
	if b == nil {
		if negativeInfinity {
			return 1
		}
		return -1
	}
	return cmp.Compare(*a, *b)
}

type intervalRankEndpoint struct {
	Value *int64
}

func intervalRank(
	a, b []*int64,
	rank uint64,
	negativeInfinity bool,
) (intervalRankEndpoint, error) {
	if rank == 0 || rank > uint64(len(a)+len(b)) {
		return intervalRankEndpoint{}, errors.New(
			"interval rank exceeds its population",
		)
	}
	low := uint64(0)
	if rank > uint64(len(b)) {
		low = rank - uint64(len(b))
	}
	high := min(rank, uint64(len(a)))
	for low <= high {
		left := low + (high-low)/2
		right := rank - left
		if left > 0 && right < uint64(len(b)) &&
			intervalEndpointOrder(a[left-1], b[right], negativeInfinity) > 0 {
			high = left - 1
		} else if right > 0 && left < uint64(len(a)) && intervalEndpointOrder(b[right-1], a[left], negativeInfinity) > 0 {
			low = left + 1
		} else {
			if left == 0 {
				return intervalRankEndpoint{Value: b[right-1]}, nil
			}
			if right == 0 {
				return intervalRankEndpoint{Value: a[left-1]}, nil
			}
			if intervalEndpointOrder(a[left-1], b[right-1], negativeInfinity) >= 0 {
				return intervalRankEndpoint{Value: a[left-1]}, nil
			}
			return intervalRankEndpoint{Value: b[right-1]}, nil
		}
	}
	return intervalRankEndpoint{}, errors.New(
		"sorted interval populations have no rank partition",
	)
}

// BoundWindowIntervalQuantile considers every optional-member count without
// enumerating subsets. For a fixed count, its smallest possible lower rank
// uses the smallest optional lower endpoints, and its largest upper rank uses
// the largest optional upper endpoints. Binary rank selection keeps this
// O(n log n) even when most memberships are ambiguous.
func BoundWindowIntervalQuantile(
	samples []WindowIntervalSample,
	numerator, denominator uint64,
) (WindowIntervalQuantile, error) {
	result := WindowIntervalQuantile{
		Numerator:   numerator,
		Denominator: denominator,
		Memberships: map[string]uint64{
			"inside":      0,
			"boundary":    0,
			"unqualified": 0,
			"before":      0,
			"after":       0,
		},
	}
	if numerator == 0 || denominator == 0 || numerator > denominator {
		return result, errors.New("invalid interval quantile fraction")
	}
	insideLower := make([]*int64, 0, len(samples))
	insideUpper := make([]*int64, 0, len(samples))
	optionalLower := make([]*int64, 0, len(samples))
	optionalUpper := make([]*int64, 0, len(samples))
	seen := map[string]bool{}
	copyBound := func(value *int64) *int64 {
		if value == nil {
			return nil
		}
		copyValue := *value
		return &copyValue
	}
	for _, sample := range samples {
		if sample.Item == "" || seen[sample.Item] {
			return result, errors.New(
				"empty or duplicate interval sample identity",
			)
		}
		seen[sample.Item] = true
		if sample.LowerNS != nil && sample.UpperNS != nil {
			if *sample.LowerNS > *sample.UpperNS || sample.Unavailable != "" {
				return result, errors.New("invalid finite interval sample")
			}
		} else if sample.Unavailable == "" {
			return result, errors.New("unbounded interval sample lacks provenance")
		}
		if _, ok := result.Memberships[sample.Membership]; !ok {
			return result, errors.New("unknown interval window membership")
		}
		result.Memberships[sample.Membership]++
		if sample.LowerNS == nil || sample.UpperNS == nil {
			result.Unbounded = append(result.Unbounded, sample.Item)
		}
		switch sample.Membership {
		case "inside":
			result.Mandatory = append(result.Mandatory, sample.Item)
			insideLower = append(insideLower, copyBound(sample.LowerNS))
			insideUpper = append(insideUpper, copyBound(sample.UpperNS))
		case "boundary", "unqualified":
			result.Optional = append(result.Optional, sample.Item)
			optionalLower = append(optionalLower, copyBound(sample.LowerNS))
			optionalUpper = append(optionalUpper, copyBound(sample.UpperNS))
		case "before", "after":
			result.Excluded = append(result.Excluded, sample.Item)
		}
	}
	result.MinimumPopulation = uint64(len(insideLower))
	result.MaximumPopulation = uint64(len(insideLower) + len(optionalLower))
	for _, ids := range [][]string{result.Mandatory, result.Optional, result.Excluded, result.Unbounded} {
		slices.Sort(ids)
	}
	if result.MinimumPopulation == 0 {
		result.Unavailable = "window membership permits an empty population"
		return result, nil
	}
	for _, values := range [][]*int64{insideLower, optionalLower} {
		slices.SortFunc(
			values,
			func(a, b *int64) int { return intervalEndpointOrder(a, b, true) },
		)
	}
	for _, values := range [][]*int64{insideUpper, optionalUpper} {
		slices.SortFunc(
			values,
			func(a, b *int64) int { return intervalEndpointOrder(a, b, false) },
		)
	}
	for count := 0; count <= len(optionalLower); count++ {
		rank := populationFraction(
			uint64(len(insideLower)+count),
			numerator,
			denominator,
		)
		lower, err := intervalRank(
			insideLower,
			optionalLower[:count],
			rank,
			true,
		)
		if err != nil {
			return result, err
		}
		upper, err := intervalRank(
			insideUpper,
			optionalUpper[len(optionalUpper)-count:],
			rank,
			false,
		)
		if err != nil {
			return result, err
		}
		if count == 0 ||
			intervalEndpointOrder(lower.Value, result.LowerNS, true) < 0 {
			result.LowerNS = copyBound(lower.Value)
		}
		if count == 0 ||
			intervalEndpointOrder(upper.Value, result.UpperNS, false) > 0 {
			result.UpperNS = copyBound(upper.Value)
		}
	}
	return result, nil
}
