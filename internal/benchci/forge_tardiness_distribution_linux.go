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

// ForgeTardinessDistribution retains every loop entry in a native boundary
// group. Samples with uncertain window membership remain possible members of
// each rank, and missing values remain unbounded rather than being discarded.
type ForgeTardinessDistribution struct {
	Boundary  string                   `json:"boundary"`
	Unit      string                   `json:"unit"`
	Samples   []WindowIntervalSample   `json:"samples"`
	Quantiles []WindowIntervalQuantile `json:"quantiles"`
}

// ReduceForgeTardinessDistributions produces explicit nearest-rank bounds for
// p50, p90, p95, p99 and p100. Retained raw intervals support other CDF queries.
// Native boundary groups stay separate even if a caller supplies both runtimes.
func ReduceForgeTardinessDistributions(
	rows []ForgeTardiness,
) ([]ForgeTardinessDistribution, error) {
	groups := map[string][]WindowIntervalSample{}
	seen := map[string]bool{}
	copyBound := func(value *int64) *int64 {
		if value == nil {
			return nil
		}
		copyValue := *value
		return &copyValue
	}
	for _, row := range rows {
		if row.Source == "" || row.Generation == 0 || row.Sequence == 0 || row.Boundary == "" {
			return nil, errors.New("tardiness distribution lacks native sample identity")
		}
		if row.Inside != (row.Occurrence != nil && row.Occurrence.Location == "inside") {
			return nil, errors.New("tardiness window classification contradicts its occurrence")
		}
		if row.Occurrence == nil && row.LowerNS != nil && row.UpperNS != nil {
			return nil, errors.New("finite UTC tardiness lacks qualified window evidence")
		}
		item := fmt.Sprintf("%q/%d/%d", row.Source, row.Generation, row.Sequence)
		if seen[item] {
			return nil, errors.New("tardiness distribution repeats a native sample")
		}
		seen[item] = true
		membership := "unqualified"
		if row.Occurrence != nil {
			membership = row.Occurrence.Location
		}
		groups[row.Boundary] = append(
			groups[row.Boundary],
			WindowIntervalSample{
				Item:        item,
				Membership:  membership,
				LowerNS:     copyBound(row.LowerNS),
				UpperNS:     copyBound(row.UpperNS),
				Unavailable: row.Unavailable,
			},
		)
	}
	names := make([]string, 0, len(groups))
	for name := range groups {
		names = append(names, name)
	}
	slices.Sort(names)
	var result []ForgeTardinessDistribution
	for _, name := range names {
		samples := groups[name]
		slices.SortFunc(
			samples,
			func(a, b WindowIntervalSample) int { return cmp.Compare(a.Item, b.Item) },
		)
		group := ForgeTardinessDistribution{Boundary: name, Unit: "ns", Samples: samples}
		for _, fraction := range [][2]uint64{{1, 2}, {9, 10}, {19, 20}, {99, 100}, {1, 1}} {
			quantile, err := BoundWindowIntervalQuantile(samples, fraction[0], fraction[1])
			if err != nil {
				return nil, err
			}
			group.Quantiles = append(group.Quantiles, quantile)
		}
		result = append(result, group)
	}
	return result, nil
}
