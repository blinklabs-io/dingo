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
	"errors"
	"math/big"
	"slices"
)

// ScalarWindowQuantile encloses a nearest-rank scalar percentile for every
// admitted nonempty window population. Bounds are canonical exact rationals in
// the distribution's unit; nil denotes an unbounded endpoint, never zero.
type ScalarWindowQuantile struct {
	Numerator         uint64            `json:"numerator"`
	Denominator       uint64            `json:"denominator"`
	MinimumPopulation uint64            `json:"minimum_population"`
	MaximumPopulation uint64            `json:"maximum_population"`
	Lower             *string           `json:"lower"`
	Upper             *string           `json:"upper"`
	Mandatory         []string          `json:"mandatory"`
	Optional          []string          `json:"optional"`
	Excluded          []string          `json:"excluded"`
	Unbounded         []string          `json:"unbounded"`
	Memberships       map[string]uint64 `json:"memberships"`
	Unavailable       string            `json:"unavailable"`
}

func scalarNumber(v *string) (*big.Rat, error) {
	if v == nil {
		return nil, nil
	}
	if len(*v) > 4096 {
		return nil, errors.New("scalar rational exceeds reader budget")
	}
	r, ok := new(big.Rat).SetString(*v)
	if !ok || r.RatString() != *v {
		return nil, errors.New("noncanonical scalar rational")
	}
	return r, nil
}

func scalarOrder(a, b *big.Rat, lower bool) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		if lower {
			return -1
		}
		return 1
	}
	if b == nil {
		if lower {
			return 1
		}
		return -1
	}
	return a.Cmp(b)
}

// An infinite endpoint remains a present member of its ranked population.
type scalarEndpoint struct {
	Value *big.Rat
}

func scalarRank(
	a, b []scalarEndpoint,
	rank uint64,
	lower bool,
) (scalarEndpoint, error) {
	if rank == 0 || rank > uint64(len(a)+len(b)) {
		return scalarEndpoint{}, errors.New(
			"scalar rank exceeds its population",
		)
	}
	lo := uint64(0)
	if rank > uint64(len(b)) {
		lo = rank - uint64(len(b))
	}
	hi := min(rank, uint64(len(a)))
	for lo <= hi {
		left := lo + (hi-lo)/2
		right := rank - left
		if left > 0 && right < uint64(len(b)) &&
			scalarOrder(a[left-1].Value, b[right].Value, lower) > 0 {
			hi = left - 1
		} else if right > 0 && left < uint64(len(a)) && scalarOrder(b[right-1].Value, a[left].Value, lower) > 0 {
			lo = left + 1
		} else {
			if left == 0 {
				return b[right-1], nil
			}
			if right == 0 {
				return a[left-1], nil
			}
			if scalarOrder(a[left-1].Value, b[right-1].Value, lower) >= 0 {
				return a[left-1], nil
			}
			return b[right-1], nil
		}
	}
	return scalarEndpoint{}, errors.New(
		"scalar sorted populations have no rank partition",
	)
}

func scalarText(r *big.Rat) *string {
	if r == nil {
		return nil
	}
	s := r.RatString()
	return &s
}

// BoundScalarWindowQuantile preserves exact integer and binary64 source values.
// Optional memberships are considered at every cardinality using sorted endpoint
// ranks, so missing reads cannot disappear from a percentile denominator.
func BoundScalarWindowQuantile(
	samples []ResourceDistributionSample,
	numerator, denominator uint64,
) (ScalarWindowQuantile, error) {
	q := ScalarWindowQuantile{
		Numerator:   numerator,
		Denominator: denominator,
		Memberships: map[string]uint64{
			"inside":      0,
			"boundary":    0,
			"unqualified": 0,
			"before":      0,
			"after":       0,
			"excluded":    0,
		},
	}
	if numerator == 0 || denominator == 0 || numerator > denominator {
		return q, errors.New("invalid scalar percentile fraction")
	}
	mandatoryLower := make([]scalarEndpoint, 0, len(samples))
	mandatoryUpper := make([]scalarEndpoint, 0, len(samples))
	optionalLower := make([]scalarEndpoint, 0, len(samples))
	optionalUpper := make([]scalarEndpoint, 0, len(samples))
	seen := map[string]bool{}
	for _, s := range samples {
		if s.Item == "" || seen[s.Item] {
			return q, errors.New("duplicate or empty scalar sample identity")
		}
		seen[s.Item] = true
		if _, ok := q.Memberships[s.Membership]; !ok {
			return q, errors.New("unknown scalar membership")
		}
		q.Memberships[s.Membership]++
		lo, err := scalarNumber(s.Lower)
		if err != nil {
			return q, err
		}
		hi, err := scalarNumber(s.Upper)
		if err != nil {
			return q, err
		}
		if lo != nil && hi != nil {
			if lo.Cmp(hi) > 0 || s.Unavailable != "" {
				return q, errors.New("invalid finite scalar bounds")
			}
		} else if s.Unavailable == "" {
			return q, errors.New("unbounded scalar lacks availability provenance")
		}
		if lo == nil || hi == nil {
			q.Unbounded = append(q.Unbounded, s.Item)
		}
		switch s.Membership {
		case "inside":
			q.Mandatory = append(q.Mandatory, s.Item)
			mandatoryLower = append(mandatoryLower, scalarEndpoint{Value: lo})
			mandatoryUpper = append(mandatoryUpper, scalarEndpoint{Value: hi})
		case "boundary", "unqualified":
			q.Optional = append(q.Optional, s.Item)
			optionalLower = append(optionalLower, scalarEndpoint{Value: lo})
			optionalUpper = append(optionalUpper, scalarEndpoint{Value: hi})
		default:
			q.Excluded = append(q.Excluded, s.Item)
		}
	}
	q.MinimumPopulation = uint64(len(mandatoryLower))
	q.MaximumPopulation = q.MinimumPopulation + uint64(len(optionalLower))
	for _, v := range [][]string{q.Mandatory, q.Optional, q.Excluded, q.Unbounded} {
		slices.Sort(v)
	}
	if q.MinimumPopulation == 0 {
		q.Unavailable = "window population may be empty"
		return q, nil
	}
	for _, v := range []struct {
		values []scalarEndpoint
		lower  bool
	}{{mandatoryLower, true}, {mandatoryUpper, false}, {optionalLower, true}, {optionalUpper, false}} {
		slices.SortFunc(
			v.values,
			func(a, b scalarEndpoint) int { return scalarOrder(a.Value, b.Value, v.lower) },
		)
	}
	var minimum, maximum *big.Rat
	for k := 0; k <= len(optionalLower); k++ {
		population := q.MinimumPopulation + uint64(k)
		product := new(
			big.Int,
		).Mul(new(big.Int).SetUint64(population), new(big.Int).SetUint64(numerator))
		product.Add(product, new(big.Int).SetUint64(denominator-1))
		product.Quo(product, new(big.Int).SetUint64(denominator))
		rank := product.Uint64()
		lo, err := scalarRank(mandatoryLower, optionalLower[:k], rank, true)
		if err != nil {
			return q, err
		}
		hi, err := scalarRank(
			mandatoryUpper,
			optionalUpper[len(optionalUpper)-k:],
			rank,
			false,
		)
		if err != nil {
			return q, err
		}
		if k == 0 || scalarOrder(lo.Value, minimum, true) < 0 {
			minimum = lo.Value
		}
		if k == 0 || scalarOrder(hi.Value, maximum, false) > 0 {
			maximum = hi.Value
		}
	}
	q.Lower, q.Upper = scalarText(minimum), scalarText(maximum)
	return q, nil
}
