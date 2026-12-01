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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestForgeTardinessDistributionRetainsInsideMissingValues(t *testing.T) {
	t.Parallel()
	node, bound, window, _ := tardinessFixture(t)
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	groups, err := ReduceForgeTardinessDistributions(rows)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	group := groups[0]
	require.Equal(t, "native_forge_attempt_start", group.Boundary)
	require.Equal(t, "ns", group.Unit)
	require.Len(t, group.Samples, 3)
	require.Len(t, group.Quantiles, len(ioStandardCentiles()))
	median := group.Quantiles[7]
	require.EqualValues(t, 3, median.MinimumPopulation)
	require.EqualValues(t, 3, median.MaximumPopulation)
	require.Len(t, median.Unbounded, 1)
	require.EqualValues(t, -111, *median.LowerNS)
	require.EqualValues(t, 110, *median.UpperNS)
	require.Nil(t, group.Quantiles[len(group.Quantiles)-1].UpperNS)
	*group.Samples[0].LowerNS = 999
	require.EqualValues(t, 89, *rows[0].LowerNS)
	raw, err := json.Marshal(groups)
	require.NoError(t, err)
	var decoded []ForgeTardinessDistribution
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, groups, decoded)
}

func TestForgeTardinessDistributionSeparatesNativeBoundariesAndKeepsOptionalMembers(t *testing.T) {
	t.Parallel()
	node, bound, window, _ := tardinessFixture(t)
	node.Forge.Attempts[0].Observation.StartUTC = window.Start
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	other := rows[1]
	other.Source = "reference"
	other.Boundary = "reference_start_leadership_check_trace"
	rows = append(rows, other)
	groups, err := ReduceForgeTardinessDistributions(rows)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	require.Equal(t, "native_forge_attempt_start", groups[0].Boundary)
	require.Equal(t, "reference_start_leadership_check_trace", groups[1].Boundary)
	require.Len(t, groups[0].Samples, 3)
	require.Len(t, groups[1].Samples, 1)
	for _, quantile := range groups[0].Quantiles {
		require.EqualValues(t, 2, quantile.MinimumPopulation)
		require.EqualValues(t, 3, quantile.MaximumPopulation)
		require.Len(t, quantile.Optional, 1)
		require.EqualValues(t, 1, quantile.Memberships["boundary"])
	}
}

func TestForgeTardinessDistributionRejectsInconsistentIdentityOrWindowEvidence(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"duplicate", "missing source", "missing generation", "missing boundary", "inside contradiction", "finite unqualified"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			node, bound, window, _ := tardinessFixture(t)
			rows, err := ReduceForgeTardiness(node, 3, bound, window)
			require.NoError(t, err)
			switch cause {
			case "duplicate":
				rows = append(rows, rows[0])
			case "missing source":
				rows[0].Source = ""
			case "missing generation":
				rows[0].Generation = 0
			case "missing boundary":
				rows[0].Boundary = ""
			case "inside contradiction":
				rows[0].Inside = false
			case "finite unqualified":
				rows[0].Occurrence = nil
				rows[0].Inside = false
			}
			_, err = ReduceForgeTardinessDistributions(rows)
			require.Error(t, err)
		})
	}
}
