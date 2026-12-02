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
	"math/bits"
	"slices"
)

// LatencyObservation identifies one member of a declared latency population.
// Nil DurationNS means no event was observed by the inclusive HorizonNS, so
// its latency is strictly greater than that horizon, or the event never occurs.
// Callers must verify source completeness, clocks and population membership.
type LatencyObservation struct {
	Item       string `json:"item"`
	DurationNS *int64 `json:"duration_ns"`
	HorizonNS  int64  `json:"horizon_ns"`
}

// QuantileBounds describes a nearest-rank population quantile without dropping
// censored members. Nil UpperNS means no finite upper bound is established.
// ValueNS is present only when the observations identify the quantile exactly.
type QuantileBounds struct {
	Population     uint64   `json:"population"`
	Observed       uint64   `json:"observed"`
	Censored       []string `json:"censored"`
	Numerator      uint64   `json:"numerator"`
	Denominator    uint64   `json:"denominator"`
	Rank           uint64   `json:"rank"`
	LowerNS        int64    `json:"lower_ns"`
	LowerExclusive bool     `json:"lower_exclusive"`
	UpperNS        *int64   `json:"upper_ns"`
	ValueNS        *int64   `json:"value_ns"`
}

type latencyBound struct {
	after     int64
	exclusive bool
}

// LatencyQuantile retains the full population in ceil(fraction * population).
// For unequal observation horizons it reports the possible quantile interval;
// neither an observation horizon nor an uncensored-only quantile substitutes
// for an unknown value. All observations describe the same metric and units.
func LatencyQuantile(
	observations []LatencyObservation,
	numerator, denominator uint64,
) (QuantileBounds, error) {
	var result QuantileBounds
	if len(observations) == 0 || numerator == 0 || denominator == 0 ||
		numerator > denominator {
		return result, errors.New(
			"invalid latency population or quantile fraction",
		)
	}
	seen := make(map[string]bool, len(observations))
	lower := make([]latencyBound, 0, len(observations))
	known := make([]int64, 0, len(observations))
	censored := make([]string, 0)
	for _, observation := range observations {
		if observation.Item == "" || seen[observation.Item] ||
			observation.HorizonNS < 0 {
			return result, errors.New(
				"invalid or duplicate latency population member",
			)
		}
		seen[observation.Item] = true
		if observation.DurationNS == nil {
			censored = append(censored, observation.Item)
			lower = append(
				lower,
				latencyBound{after: observation.HorizonNS, exclusive: true},
			)
			continue
		}
		value := *observation.DurationNS
		if value < 0 || value > observation.HorizonNS {
			return result, errors.New(
				"observed latency is outside its declared horizon",
			)
		}
		lower = append(lower, latencyBound{after: value})
		known = append(known, value)
	}
	slices.Sort(known)
	slices.Sort(censored)
	slices.SortFunc(lower, func(a, b latencyBound) int {
		if order := cmp.Compare(a.after, b.after); order != 0 {
			return order
		}
		if a.exclusive == b.exclusive {
			return 0
		}
		if a.exclusive {
			return 1
		}
		return -1
	})
	rank := populationFraction(
		uint64(len(observations)),
		numerator,
		denominator,
	)
	bound := lower[rank-1]
	result = QuantileBounds{
		Population:     uint64(len(observations)),
		Observed:       uint64(len(known)),
		Censored:       censored,
		Numerator:      numerator,
		Denominator:    denominator,
		Rank:           rank,
		LowerNS:        bound.after,
		LowerExclusive: bound.exclusive,
	}
	if rank <= uint64(len(known)) {
		upper := known[rank-1]
		result.UpperNS = &upper
		if upper == bound.after && !bound.exclusive {
			value := upper
			result.ValueNS = &value
		}
	}
	return result, nil
}

// populationFraction requires a positive population and 0 < numerator <=
// denominator. That bounds Div64's high word and the result by population.
func populationFraction(population, numerator, denominator uint64) uint64 {
	hi, lo := bits.Mul64(population, numerator)
	count, remainder := bits.Div64(hi, lo, denominator)
	if remainder != 0 {
		count++
	}
	return count
}
