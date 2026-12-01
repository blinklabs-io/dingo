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
	"reflect"
	"slices"
)

// ClusterPublicationSample retains the entire declared node denominator for one
// block's cluster-fraction bound, including nonadopters and unknown members.
type ClusterPublicationSample struct {
	Value                 WindowIntervalSample  `json:"value"`
	Population            []string              `json:"population"`
	Members               []PropagationInterval `json:"members"`
	CanonicalNodes        []string              `json:"final_canonical_nodes"`
	NonCanonicalNodes     []string              `json:"final_noncanonical_nodes"`
	CanonicalUnknownNodes []string              `json:"final_canonical_unknown_nodes"`
}

// ClusterPublicationDistribution aggregates per-block propagation fractions.
// The inner rank is across the declared nodes; Quantiles rank those per-block
// bounds across the block-slot window. The two denominators remain distinct.
type ClusterPublicationDistribution struct {
	Numerator        uint64                     `json:"numerator"`
	Denominator      uint64                     `json:"denominator"`
	Unit             string                     `json:"unit"`
	WindowPopulation string                     `json:"window_population"`
	Samples          []ClusterPublicationSample `json:"samples"`
	Quantiles        []WindowIntervalQuantile   `json:"quantiles"`
}

// ReduceClusterPublicationDistributions preserves unknown slot memberships and
// censored adoption intervals rather than dropping them from either rank.
func ReduceClusterPublicationDistributions(
	rows []ClusterPublicationPropagation,
) ([]ClusterPublicationDistribution, error) {
	adoptionCentiles := ioAdoptionCentiles()
	groups := make(
		[]ClusterPublicationDistribution,
		len(adoptionCentiles),
	)
	for i, f := range adoptionCentiles {
		groups[i] = ClusterPublicationDistribution{
			Numerator:        f.Numerator,
			Denominator:      f.Denominator,
			Unit:             "ns",
			WindowPopulation: "block_slot_start",
		}
	}
	seen := map[string]bool{}
	var population []string
	copyBound := func(p *int64) *int64 {
		if p == nil {
			return nil
		}
		v := *p
		return &v
	}
	for _, row := range rows {
		if !referenceHash(row.Hash) || seen[row.Hash] {
			return nil, errors.New(
				"cluster distribution repeats or omits a full block identity",
			)
		}
		seen[row.Hash] = true
		if len(row.Quantiles) != len(adoptionCentiles) {
			return nil, errors.New(
				"cluster block is missing a required fraction",
			)
		}
		byFraction := map[string]PropagationQuantile{}
		for _, q := range row.Quantiles {
			key := fmt.Sprintf("%d/%d", q.Numerator, q.Denominator)
			if _, ok := byFraction[key]; ok {
				return nil, errors.New("duplicate block propagation fraction")
			}
			byFraction[key] = q
			checked, err := BoundPropagationFraction(
				q.Population,
				q.Members,
				q.Numerator,
				q.Denominator,
			)
			if err != nil {
				return nil, err
			}
			if !reflect.DeepEqual(q, checked) {
				return nil, errors.New(
					"cluster fraction differs from its complete member population",
				)
			}
			if population == nil {
				population = slices.Clone(q.Population)
			} else if !slices.Equal(population, q.Population) {
				return nil, errors.New("cluster distribution changed its declared node denominator")
			}
		}
		for i, f := range adoptionCentiles {
			q, ok := byFraction[fmt.Sprintf(
				"%d/%d",
				f.Numerator,
				f.Denominator,
			)]
			if !ok {
				return nil, errors.New(
					"cluster block omitted a required fraction",
				)
			}
			membership := "unqualified"
			if row.SlotOccurrence != nil {
				membership = row.SlotOccurrence.Location
			}
			sample := ClusterPublicationSample{
				Value: WindowIntervalSample{
					Item:       row.Hash,
					Membership: membership,
					LowerNS:    copyBound(q.LowerNS),
					UpperNS:    copyBound(q.UpperNS),
				},
				Population:            slices.Clone(q.Population),
				Members:               slices.Clone(q.Members),
				CanonicalNodes:        slices.Clone(row.CanonicalNodes),
				NonCanonicalNodes:     slices.Clone(row.NonCanonicalNodes),
				CanonicalUnknownNodes: slices.Clone(row.CanonicalUnknownNodes),
			}
			for j := range sample.Members {
				sample.Members[j].LowerNS = copyBound(sample.Members[j].LowerNS)
				sample.Members[j].UpperNS = copyBound(sample.Members[j].UpperNS)
			}
			if sample.Value.LowerNS == nil || sample.Value.UpperNS == nil {
				sample.Value.Unavailable = "cluster fraction includes censored or unknown node arrivals"
			}
			groups[i].Samples = append(groups[i].Samples, sample)
		}
	}
	if len(rows) == 0 {
		return nil, nil
	}
	for i := range groups {
		g := &groups[i]
		slices.SortFunc(
			g.Samples,
			func(a, b ClusterPublicationSample) int { return cmp.Compare(a.Value.Item, b.Value.Item) },
		)
		values := make([]WindowIntervalSample, len(g.Samples))
		for j, s := range g.Samples {
			values[j] = s.Value
		}
		for _, f := range ioStandardCentiles() {
			q, err := BoundWindowIntervalQuantile(
				values,
				f.Numerator,
				f.Denominator,
			)
			if err != nil {
				return nil, err
			}
			g.Quantiles = append(g.Quantiles, q)
		}
	}
	return groups, nil
}
