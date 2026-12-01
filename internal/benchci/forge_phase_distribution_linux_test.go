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

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func nativePhaseDistributionFixture(t *testing.T) NodeResources {
	t.Helper()
	_, raw := forgeSourceFixture(t)
	analysis, err := analyzeForge(raw)
	require.NoError(t, err)
	model, window, _ := admissionHostFixture(
		t,
		analysis.Attempts[0].Observation.StartUTC,
	)
	host, err := QualifyNativeHostForge(analysis, *model, window)
	require.NoError(t, err)
	return NodeResources{
		Name:                   "node",
		Forge:                  analysis,
		NativeForgeHostTimings: host,
	}
}

func phaseGroup(
	t *testing.T,
	rows []ForgePhaseDistribution,
	kind, boundary string,
) ForgePhaseDistribution {
	t.Helper()
	for _, row := range rows {
		if row.Kind == kind && row.Boundary == boundary {
			return row
		}
	}
	t.Fatalf("missing phase group %s/%s", kind, boundary)
	return ForgePhaseDistribution{}
}

func TestForgePhaseDistributionsRetainNativeWorkAndIndependentPreparation(
	t *testing.T,
) {
	t.Parallel()
	node := nativePhaseDistributionFixture(t)
	rows, err := ReduceForgePhaseDistributions(node, 3)
	require.NoError(t, err)
	leader := phaseGroup(t, rows, "native_span", "block.forge.leader_check")
	require.Equal(t, "phase_completion", leader.WindowPopulation)
	require.Equal(t, "ns", leader.Unit)
	require.Len(t, leader.Samples, 2)
	require.Len(t, leader.Quantiles, len(ioStandardCentiles()))
	require.EqualValues(t, 20, *leader.Quantiles[7].LowerNS)
	require.EqualValues(t, 20, *leader.Quantiles[7].UpperNS)
	require.EqualValues(t, 20, *leader.Quantiles[len(leader.Quantiles)-1].UpperNS)
	root := phaseGroup(t, rows, "native_span", "block.forge.attempt")
	require.Len(t, root.Samples, 3)
	for _, sample := range root.Samples {
		require.NotEmpty(t, sample.Outcome)
		require.Equal(t, sample.Sequence, sample.ParentSequence)
	}
	prep := phaseGroup(t, rows, "native_span", "block.forge.leios.precompute")
	require.Equal(t, "precomputation", prep.Scope)
	require.Len(t, prep.Samples, 1)
	for _, row := range rows {
		require.NotEqual(t, "block.forge.signed", row.Boundary)
		require.NotEqual(t, "block.forge.self_adopted", row.Boundary)
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	var decoded []ForgePhaseDistribution
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, rows, decoded)
	sample := leader.Samples[0]
	var original experiment.NativeObservation
	for _, host := range node.NativeForgeHostTimings {
		if host.Observation.Source == sample.Source &&
			host.Observation.Sequence == sample.Sequence {
			original = host.Observation
		}
	}
	duration, err := original.Clock.DurationNS()
	require.NoError(t, err)
	*sample.Value.LowerNS = -1
	after, err := original.Clock.DurationNS()
	require.NoError(t, err)
	require.Equal(t, duration, after)
}

func TestForgePhaseDistributionsUseCompletionCohortAndRetainMissingClocks(
	t *testing.T,
) {
	t.Parallel()
	node := nativePhaseDistributionFixture(t)
	for i := range node.NativeForgeHostTimings {
		node.NativeForgeHostTimings[i].Start.Location = "before"
		node.NativeForgeHostTimings[i].End.Location = "inside"
	}
	rows, err := ReduceForgePhaseDistributions(node, 3)
	require.NoError(t, err)
	leader := phaseGroup(t, rows, "native_span", "block.forge.leader_check")
	require.EqualValues(t, 2, leader.Quantiles[0].MinimumPopulation)
	node.NativeForgeHostTimings = nil
	rows, err = ReduceForgePhaseDistributions(node, 3)
	require.NoError(t, err)
	leader = phaseGroup(t, rows, "native_span", "block.forge.leader_check")
	require.EqualValues(t, 0, leader.Quantiles[0].MinimumPopulation)
	require.EqualValues(t, 2, leader.Quantiles[0].MaximumPopulation)
	require.Nil(t, leader.Quantiles[0].LowerNS)
	require.NotEmpty(t, leader.Samples[0].WindowUnavailable)
	for i := range node.Forge.Attempts {
		for j := range node.Forge.Attempts[i].Phases {
			node.Forge.Attempts[i].Phases[j].Observation.Clock = experiment.NativeClock{}
		}
	}
	rows, err = ReduceForgePhaseDistributions(node, 3)
	require.NoError(t, err)
	leader = phaseGroup(t, rows, "native_span", "block.forge.leader_check")
	for _, s := range leader.Samples {
		require.Nil(t, s.Value.LowerNS)
		require.Nil(t, s.Value.UpperNS)
		require.NotEmpty(t, s.Value.Unavailable)
	}
}

func TestForgePhaseDistributionsRetainReferenceEdgesAndAllPossibleOpenTails(
	t *testing.T,
) {
	t.Parallel()
	raw := referenceForgeRows(t, "AdoptedBlock")
	analysis, err := ReduceReferenceForge(raw)
	require.NoError(t, err)
	model, window, _ := admissionHostFixture(t, raw[0].UTC)
	host, err := QualifyReferenceHostForge(analysis, *model, window)
	require.NoError(t, err)
	node := NodeResources{
		Name:                      raw[0].Source,
		ReferenceForge:            analysis,
		ReferenceForgeHostTimings: host,
	}
	rows, err := ReduceForgePhaseDistributions(node, raw[0].Generation)
	require.NoError(t, err)
	require.NotEmpty(t, rows)
	for _, row := range rows {
		require.Equal(t, "reference_trace_edge", row.Kind)
		require.Len(t, row.Samples, 1)
		sample := row.Samples[0]
		require.NotNil(t, sample.Value.LowerNS)
		require.NotNil(t, sample.Value.UpperNS)
		require.Equal(t, "inside", sample.Value.Membership)
	}
	analysis, err = ReduceReferenceForge(raw[:4])
	require.NoError(t, err)
	node.ReferenceForge = analysis
	node.ReferenceForgeHostTimings = nil
	rows, err = ReduceForgePhaseDistributions(node, raw[0].Generation)
	require.NoError(t, err)
	for _, name := range []string{"leadership_check", "forge_state_update_failure", "forge_eligibility_failure"} {
		group := phaseGroup(t, rows, "reference_trace_edge", name)
		require.Len(t, group.Samples, 1)
		require.Nil(t, group.Samples[0].Value.LowerNS)
		require.Nil(t, group.Samples[0].Value.UpperNS)
		require.Equal(t, "unqualified", group.Samples[0].Value.Membership)
		require.EqualValues(t, 0, group.Quantiles[0].MinimumPopulation)
		require.EqualValues(t, 1, group.Quantiles[0].MaximumPopulation)
		require.NotEmpty(t, group.Samples[0].Value.Unavailable)
	}
}

func TestForgePhaseDistributionsRejectConflictingSourceQualifications(
	t *testing.T,
) {
	t.Parallel()
	for _, mutate := range []func(*NodeResources){
		func(n *NodeResources) {
			n.NativeForgeHostTimings = append(n.NativeForgeHostTimings, n.NativeForgeHostTimings[0])
		},
		func(n *NodeResources) { n.NativeForgeHostTimings[0].Observation.Name = "foreign" },
		func(n *NodeResources) { n.Forge.Attempts[0].Phases[0].Observation.Source = "foreign" },
		func(n *NodeResources) { n.Forge.Attempts = append(n.Forge.Attempts, n.Forge.Attempts[0]) },
	} {
		node := nativePhaseDistributionFixture(t)
		mutate(&node)
		_, err := ReduceForgePhaseDistributions(node, 3)
		require.Error(t, err)
	}
}

func TestForgePhaseDistributionsRetainEveryCandidateAndUnknownSigningDuration(
	t *testing.T,
) {
	t.Parallel()
	node := nativePhaseDistributionFixture(t)
	for i := range node.Forge.Attempts {
		for j := range node.Forge.Attempts[i].Candidates {
			for k := range node.Forge.Attempts[i].Candidates[j].Timings {
				interval := &node.Forge.Attempts[i].Candidates[j].Timings[k]
				interval.DurationNS = nil
				interval.Unavailable = "signing instant unavailable"
			}
		}
	}
	rows, err := ReduceForgePhaseDistributions(node, 3)
	require.NoError(t, err)
	for _, name := range []string{"attempt_start_to_signed", "leadership_check_end_to_signed", "mempool_snapshot_end_to_signed"} {
		group := phaseGroup(t, rows, "native_candidate_interval", name)
		require.Equal(t, "endpoint_observation", group.WindowPopulation)
		require.Len(t, group.Samples, 2)
		for _, sample := range group.Samples {
			require.Nil(t, sample.Value.LowerNS)
			require.Nil(t, sample.Value.UpperNS)
			require.NotEmpty(t, sample.Value.Unavailable)
		}
		require.EqualValues(t, 2, group.Quantiles[0].MinimumPopulation)
		require.Nil(t, group.Quantiles[0].LowerNS)
		require.Nil(t, group.Quantiles[0].UpperNS)
	}
}
