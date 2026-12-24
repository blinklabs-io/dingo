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

// PropagationInterval bounds one declared member's arrival. An unknown arrival
// may already have occurred; it is not a right-censored nonarrival. The caller
// establishes source completeness and clock qualification before using bounds.
// Nil lower/upper endpoints mean negative/positive infinity, respectively.
type PropagationInterval struct {
	Node    string `json:"node"`
	State   string `json:"state"`
	LowerNS *int64 `json:"lower_ns"`
	UpperNS *int64 `json:"upper_ns"`
	Reason  string `json:"reason"`
}

// PropagationQuantile bounds the required order statistic across the entire
// declared population, without fitting a distribution or removing censored nodes.
// Null endpoints remain unbounded; zero is an actual finite endpoint.
type PropagationQuantile struct {
	Population  []string              `json:"population"`
	Members     []PropagationInterval `json:"members"`
	Numerator   uint64                `json:"numerator"`
	Denominator uint64                `json:"denominator"`
	Required    uint64                `json:"required"`
	States      map[string]uint64     `json:"states"`
	LowerNS     *int64                `json:"lower_ns"`
	UpperNS     *int64                `json:"upper_ns"`
}

// BoundPropagationFraction uses ceil(numerator/denominator * population) and
// separate endpoint order statistics. Every declared node needs one explicit
// bounded, left_censored, right_censored or unknown interval. Missing evidence
// must be supplied as unknown, never silently turned into a horizon bound.
func BoundPropagationFraction(
	population []string,
	intervals []PropagationInterval,
	numerator, denominator uint64,
) (PropagationQuantile, error) {
	var result PropagationQuantile
	if len(population) == 0 || numerator == 0 || denominator == 0 || numerator > denominator {
		return result, errors.New("invalid interval propagation population or fraction")
	}
	declared := map[string]bool{}
	for _, node := range population {
		if node == "" || declared[node] {
			return result, errors.New("empty or duplicate interval propagation member")
		}
		declared[node] = true
	}
	states := map[string]uint64{"bounded": 0, "left_censored": 0, "right_censored": 0, "unknown": 0}
	seen := map[string]bool{}
	copyBound := func(value *int64) *int64 {
		if value == nil {
			return nil
		}
		copyValue := *value
		return &copyValue
	}
	members := make([]PropagationInterval, 0, len(intervals))
	lower, upper := make([]*int64, 0, len(intervals)), make([]*int64, 0, len(intervals))
	for _, row := range intervals {
		if !declared[row.Node] || seen[row.Node] {
			return result, errors.New("foreign or duplicate interval propagation arrival")
		}
		seen[row.Node] = true
		switch row.State {
		case "bounded":
			if row.LowerNS == nil || row.UpperNS == nil || *row.LowerNS > *row.UpperNS {
				return result, errors.New(
					"bounded propagation arrival lacks ordered finite endpoints",
				)
			}
		case "left_censored":
			if row.LowerNS != nil || row.UpperNS == nil || row.Reason == "" {
				return result, errors.New(
					"left-censored propagation arrival lacks its upper bound or provenance",
				)
			}
		case "right_censored":
			if row.LowerNS == nil || row.UpperNS != nil || row.Reason == "" {
				return result, errors.New(
					"right-censored propagation arrival lacks its lower bound or provenance",
				)
			}
		case "unknown":
			if row.LowerNS != nil || row.UpperNS != nil || row.Reason == "" {
				return result, errors.New(
					"unknown propagation arrival cannot fabricate a finite endpoint",
				)
			}
		default:
			return result, errors.New("unknown propagation censoring state")
		}
		row.LowerNS, row.UpperNS = copyBound(row.LowerNS), copyBound(row.UpperNS)
		states[row.State]++
		members = append(members, row)
		lower = append(lower, row.LowerNS)
		upper = append(upper, row.UpperNS)
	}
	if len(seen) != len(declared) {
		return result, errors.New("interval propagation omits a declared member")
	}
	slices.SortFunc(lower, func(a, b *int64) int {
		if a == nil {
			if b == nil {
				return 0
			}
			return -1
		}
		if b == nil {
			return 1
		}
		return cmp.Compare(*a, *b)
	})
	slices.SortFunc(upper, func(a, b *int64) int {
		if a == nil {
			if b == nil {
				return 0
			}
			return 1
		}
		if b == nil {
			return -1
		}
		return cmp.Compare(*a, *b)
	})
	required := populationFraction(uint64(len(population)), numerator, denominator)
	result = PropagationQuantile{
		Population:  slices.Clone(population),
		Members:     members,
		Numerator:   numerator,
		Denominator: denominator,
		Required:    required,
		States:      states,
		LowerNS:     copyBound(lower[required-1]),
		UpperNS:     copyBound(upper[required-1]),
	}
	slices.Sort(result.Population)
	slices.SortFunc(
		result.Members,
		func(a, b PropagationInterval) int { return cmp.Compare(a.Node, b.Node) },
	)
	return result, nil
}
