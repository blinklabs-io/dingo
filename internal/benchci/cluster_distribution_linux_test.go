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
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func clusterDistributionBlock(
	t *testing.T,
	hash, membership string,
	upper int64,
) ClusterPublicationPropagation {
	t.Helper()
	population := []string{"a", "b", "missing"}
	members := []PropagationInterval{
		{
			Node:    "a",
			State:   "left_censored",
			UpperNS: &upper,
			Reason:  "post-publication witness",
		},
		{
			Node:    "b",
			State:   "right_censored",
			LowerNS: &upper,
			Reason:  "verified horizon",
		},
		{Node: "missing", State: "unknown", Reason: "no witness"},
	}
	row := ClusterPublicationPropagation{
		Hash:                  hash,
		SlotOccurrence:        &UTCMembership{Location: membership},
		CanonicalNodes:        []string{"a"},
		CanonicalUnknownNodes: []string{"missing"},
	}
	for _, f := range ioAdoptionCentiles() {
		q, err := BoundPropagationFraction(population, members, f.Numerator, f.Denominator)
		require.NoError(t, err)
		row.Quantiles = append(row.Quantiles, q)
	}
	return row
}

func TestClusterDistributionsKeepNodeAndBlockDenominatorsSeparate(
	t *testing.T,
) {
	t.Parallel()
	rows := []ClusterPublicationPropagation{
		clusterDistributionBlock(t, strings.Repeat("a", 64), "inside", 10),
		clusterDistributionBlock(t, strings.Repeat("b", 64), "boundary", 20),
		clusterDistributionBlock(t, strings.Repeat("c", 64), "before", 30),
	}
	groups, err := ReduceClusterPublicationDistributions(rows)
	require.NoError(t, err)
	require.Len(t, groups, len(ioAdoptionCentiles()))
	for _, g := range groups {
		require.Len(t, g.Samples, 3)
		require.Len(t, g.Quantiles, len(ioStandardCentiles()))
		require.Equal(t, "block_slot_start", g.WindowPopulation)
		for _, s := range g.Samples {
			require.Len(t, s.Population, 3)
			require.Len(t, s.Members, 3)
			require.Equal(t, "unknown", s.Members[2].State)
		}
		for _, q := range g.Quantiles {
			require.EqualValues(t, 1, q.MinimumPopulation)
			require.EqualValues(t, 2, q.MaximumPopulation)
			require.Len(t, q.Optional, 1)
			require.Len(t, q.Excluded, 1)
		}
	}
	*groups[0].Samples[0].Members[0].UpperNS = 999
	require.EqualValues(t, 10, *rows[0].Quantiles[0].Members[0].UpperNS)
	raw, err := json.Marshal(groups)
	require.NoError(t, err)
	var decoded []ClusterPublicationDistribution
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, groups, decoded)
}

func TestClusterDistributionsRejectDroppedMembersAndFractions(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"member", "fraction", "duplicate", "denominator", "value"} {
		t.Run(change, func(t *testing.T) {
			t.Parallel()
			row := clusterDistributionBlock(
				t,
				strings.Repeat("a", 64),
				"inside",
				10,
			)
			switch change {
			case "member":
				row.Quantiles[0].Members = row.Quantiles[0].Members[:2]
			case "fraction":
				row.Quantiles = row.Quantiles[:len(row.Quantiles)-1]
			case "duplicate":
				row.Quantiles[1] = row.Quantiles[0]
			case "denominator":
				row.Quantiles[0].Population = []string{"a", "b"}
			case "value":
				v := int64(5)
				row.Quantiles[0].LowerNS = &v
			}
			_, err := ReduceClusterPublicationDistributions(
				[]ClusterPublicationPropagation{row},
			)
			require.Error(t, err)
		})
	}
}
