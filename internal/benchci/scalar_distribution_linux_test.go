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
	"math"
	"math/big"
	"slices"
	"testing"
)

func TestScalarDistributionExhaustiveOptionalPopulation(t *testing.T) {
	// Enumerate every inclusion and endpoint assignment independently of the reducer.
	samples := []ResourceDistributionSample{
		{
			Item:       "a",
			Membership: "inside",
			Lower:      scalarInt(3),
			Upper:      scalarInt(9),
		},
		{
			Item:       "b",
			Membership: "inside",
			Lower:      scalarInt(7),
			Upper:      scalarInt(8),
		},
		{
			Item:       "c",
			Membership: "boundary",
			Lower:      scalarInt(-5),
			Upper:      scalarInt(30),
		},
		{
			Item:       "d",
			Membership: "unqualified",
			Lower:      scalarInt(1),
			Upper:      scalarInt(12),
		},
		{
			Item:       "e",
			Membership: "boundary",
			Lower:      scalarInt(10),
			Upper:      scalarInt(40),
		},
		{
			Item:       "f",
			Membership: "before",
			Lower:      scalarInt(-999),
			Upper:      scalarInt(-999),
		},
	}
	for denominator := uint64(1); denominator <= 9; denominator++ {
		for numerator := uint64(0); numerator <= denominator; numerator++ {
			q, err := BoundScalarWindowQuantile(samples, numerator, denominator)
			if err != nil {
				t.Fatal(err)
			}
			var wantLo, wantHi *big.Rat
			for inclusion := range 8 {
				for endpoints := range 32 {
					var values []*big.Rat
					for i, s := range samples[:5] {
						if i >= 2 && inclusion&(1<<(i-2)) == 0 {
							continue
						}
						text := s.Lower
						if endpoints&(1<<i) != 0 {
							text = s.Upper
						}
						v, ok := new(big.Rat).SetString(*text)
						if !ok {
							t.Fatal(text)
						}
						values = append(values, v)
					}
					slices.SortFunc(
						values,
						func(a, b *big.Rat) int { return a.Cmp(b) },
					)
					index := min(
						uint64(len(values))*numerator/denominator,
						uint64(len(values)-1),
					)
					value := values[index]
					if wantLo == nil || value.Cmp(wantLo) < 0 {
						wantLo = new(big.Rat).Set(value)
					}
					if wantHi == nil || value.Cmp(wantHi) > 0 {
						wantHi = new(big.Rat).Set(value)
					}
				}
			}
			if q.Lower == nil || q.Upper == nil ||
				*q.Lower != wantLo.RatString() ||
				*q.Upper != wantHi.RatString() {
				t.Fatalf(
					"%d/%d: got %+v want [%s,%s]",
					numerator,
					denominator,
					q,
					wantLo,
					wantHi,
				)
			}
			if q.MinimumPopulation != 2 || q.MaximumPopulation != 5 ||
				len(q.Excluded) != 1 {
				t.Fatalf("lost memberships: %+v", q)
			}
		}
	}
}

func TestScalarDistributionPrecisionUnknownAndInvalid(t *testing.T) {
	wide := scalarUint(math.MaxUint64)
	q, err := BoundScalarWindowQuantile(
		[]ResourceDistributionSample{
			{Item: "wide", Membership: "inside", Lower: wide, Upper: wide},
		},
		math.MaxUint64,
		math.MaxUint64,
	)
	if err != nil || q.Lower == nil || *q.Lower != "18446744073709551615" {
		t.Fatalf("integer precision: %+v %v", q, err)
	}
	*wide = "0"
	if *q.Lower != "18446744073709551615" {
		t.Fatal("quantile aliases source")
	}
	q, err = BoundScalarWindowQuantile(
		[]ResourceDistributionSample{
			{
				Item:       "known",
				Membership: "inside",
				Lower:      scalarInt(4),
				Upper:      scalarInt(4),
			},
			{
				Item:        "missing",
				Membership:  "inside",
				Unavailable: "endpoint absent",
			},
		},
		1,
		1,
	)
	if err != nil || q.MaximumPopulation != 2 || q.Upper != nil ||
		q.Lower == nil ||
		*q.Lower != "4" {
		t.Fatalf("missing read omitted: %+v %v", q, err)
	}
	q, err = BoundScalarWindowQuantile(
		[]ResourceDistributionSample{
			{
				Item:       "maybe",
				Membership: "boundary",
				Lower:      scalarInt(1),
				Upper:      scalarInt(1),
			},
		},
		1,
		2,
	)
	if err != nil || q.Unavailable == "" || q.Lower != nil || q.Upper != nil {
		t.Fatalf("optional empty population: %+v %v", q, err)
	}
	noncanonical := "2/2"
	invalid := [][]ResourceDistributionSample{
		{
			{
				Item:       "",
				Membership: "inside",
				Lower:      scalarInt(1),
				Upper:      scalarInt(1),
			},
		},
		{
			{
				Item:       "x",
				Membership: "inside",
				Lower:      &noncanonical,
				Upper:      scalarInt(1),
			},
		},
		{
			{
				Item:       "x",
				Membership: "inside",
				Lower:      scalarInt(2),
				Upper:      scalarInt(1),
			},
		},
		{{Item: "x", Membership: "inside"}},
		{
			{
				Item:        "x",
				Membership:  "inside",
				Lower:       scalarInt(1),
				Upper:       scalarInt(1),
				Unavailable: "missing",
			},
		},
		{
			{
				Item:       "x",
				Membership: "bogus",
				Lower:      scalarInt(1),
				Upper:      scalarInt(1),
			},
		},
	}
	for i, s := range invalid {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			if _, err := BoundScalarWindowQuantile(s, 1, 2); err == nil {
				t.Fatal("accepted invalid scalar")
			}
		})
	}
	if _, err := BoundScalarWindowQuantile(nil, 1, 0); err == nil {
		t.Fatal("accepted zero denominator")
	}
	if _, err := scalarFloat(math.Inf(1)); err == nil {
		t.Fatal("accepted nonfinite source")
	}
}
