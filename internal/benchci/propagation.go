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
	"fmt"
	"slices"
)

// PropagationArrival is one adoption of a single full block identity. AfterNS
// is relative to that block's slot start. Source adapters must qualify the
// timestamps before deriving offsets; this arithmetic does not certify clocks.
type PropagationArrival struct {
	Node    string `json:"node"`
	AfterNS int64  `json:"after_ns"`
}

// PropagationSample retains the entire declared population, including members
// that did not adopt by the observation horizon. A nil ReachedAfterNS means
// the requested fraction was not reached; HorizonNS is a censoring boundary,
// not a substitute latency.
type PropagationSample struct {
	Population     []string             `json:"population"`
	Numerator      uint64               `json:"numerator"`
	Denominator    uint64               `json:"denominator"`
	Required       uint64               `json:"required"`
	HorizonNS      int64                `json:"horizon_ns"`
	FirstAdoptions []PropagationArrival `json:"first_adoptions"`
	NotObserved    []string             `json:"not_observed"`
	ReachedAfterNS *int64               `json:"reached_after_ns"`
}

// PropagationFraction computes when ceil(numerator/denominator * population)
// distinct declared members first adopted one block. Duplicate adoptions count
// once, using their earliest occurrence. Later and absent members remain in the
// denominator. Call separately for each full block hash after chain filtering.
func PropagationFraction(
	population []string,
	arrivals []PropagationArrival,
	horizonNS int64,
	numerator, denominator uint64,
) (PropagationSample, error) {
	var result PropagationSample
	if len(population) == 0 || horizonNS <= 0 || numerator == 0 ||
		denominator == 0 || numerator > denominator {
		return result, errors.New(
			"invalid propagation population, horizon or fraction",
		)
	}
	declared := make(map[string]bool, len(population))
	for _, node := range population {
		if node == "" || declared[node] {
			return result, errors.New("empty or duplicate propagation member")
		}
		declared[node] = true
	}
	first := make(map[string]int64, len(population))
	for _, arrival := range arrivals {
		if !declared[arrival.Node] || arrival.AfterNS < 0 {
			return result, fmt.Errorf(
				"invalid adoption for member %q",
				arrival.Node,
			)
		}
		if arrival.AfterNS > horizonNS {
			continue
		}
		if previous, found := first[arrival.Node]; !found ||
			arrival.AfterNS < previous {
			first[arrival.Node] = arrival.AfterNS
		}
	}
	count := populationFraction(uint64(len(population)), numerator, denominator)
	result = PropagationSample{
		Population: slices.Clone(population), Numerator: numerator,
		Denominator: denominator, Required: count, HorizonNS: horizonNS,
		FirstAdoptions: make([]PropagationArrival, 0, len(first)),
		NotObserved:    make([]string, 0, len(population)-len(first)),
	}
	slices.Sort(result.Population)
	for _, node := range result.Population {
		if after, found := first[node]; found {
			result.FirstAdoptions = append(
				result.FirstAdoptions,
				PropagationArrival{Node: node, AfterNS: after},
			)
		} else {
			result.NotObserved = append(result.NotObserved, node)
		}
	}
	slices.SortFunc(result.FirstAdoptions, func(a, b PropagationArrival) int {
		if order := cmp.Compare(a.AfterNS, b.AfterNS); order != 0 {
			return order
		}
		return cmp.Compare(a.Node, b.Node)
	})
	var adopted uint64
	for _, arrival := range result.FirstAdoptions {
		adopted++
		if adopted == result.Required {
			after := arrival.AfterNS
			result.ReachedAfterNS = &after
			break
		}
	}
	return result, nil
}
