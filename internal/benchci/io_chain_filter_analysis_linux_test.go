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
	"os"
	"path/filepath"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestDecodeIOChainFiltersUsesPinnedTaggedSchema(t *testing.T) {
	t.Parallel()

	filters, err := decodeIOChainFilters([]byte(`[
  {"tag":"CSlot","contents":{"tag":"EpochGEq","contents":2}},
  {"tag":"CSlot","contents":{"tag":"SlotHasLeaders","contents":true}},
  {"tag":"CBlock","contents":{"tag":"BFullnessGEq","contents":0.9}},
  {"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":10}},
  {"tag":"CBlock","contents":{"tag":"BUnitaryChainDelta","contents":true}},
  {"tag":"CBlock","contents":{"tag":"BNonNegatives","contents":true}}
]`))
	require.NoError(t, err)
	require.Equal(t, []IOChainFilter{
		{Kind: IOFilterEpochGEq, Value: 2},
		{Kind: IOFilterSlotHasLeaders},
		{Kind: IOFilterByteFullnessGEq, Fraction: 0.9},
		{Kind: IOFilterMinimumAdoptions, Value: 10},
		{Kind: IOFilterUnitaryChain},
		{Kind: IOFilterNonNegatives},
	}, filters)

	_, err = decodeIOChainFilters([]byte(
		`[{"tag":"CBlock","contents":` +
			`{"tag":"BUnitaryChainDelta","contents":false}}]`,
	))
	require.EqualError(t, err,
		"decode IO chain filter 0: BUnitaryChainDelta contents must be true",
	)
	_, err = decodeIOChainFilters([]byte(
		`[{"tag":"CBlock","contents":` +
			`{"tag":"BSizeGEq","contents":1},"extra":true}]`,
	))
	require.ErrorContains(t, err, "must contain only tag and contents")
}

func TestReduceIOChainFiltersBindsProfileInputToRecordedPopulations(
	t *testing.T,
) {
	t.Parallel()

	profile := ioChainFilterProfile(t, `[
  {"tag":"CSlot","contents":{"tag":"EpochGEq","contents":2}},
  {"tag":"CBlock","contents":{"tag":"BFullnessGEq","contents":0.8}},
  {"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":1}},
  {"tag":"CBlock","contents":{"tag":"BUnitaryChainDelta","contents":true}}
]`)
	recording := ioChainFilterRecording()
	result, err := reduceIOChainFilterAnalysis(&profile, &profile, &recording)
	require.NoError(t, err)
	require.Equal(t, profile.Inputs["filters"], result.FilterInput)
	require.Len(t, result.Slots.Accepted, 1)
	require.Empty(t, result.Slots.Excluded)
	require.Len(t, result.Blocks.Accepted, 1)
	require.Empty(t, result.Blocks.Excluded)
	require.Len(t, result.Blocks.Accepted[0].Decisions, 4)
	require.Equal(t, "block", result.Blocks.Accepted[0].Row.ID)
	require.EqualValues(t, 81, result.Blocks.Accepted[0].Row.BodySize)
	require.EqualValues(t, 100, result.Blocks.Accepted[0].Row.MaxBlockBodySize)
	require.Len(t, result.Observers, 1)
	require.Empty(t, result.Observers[0].Population.Accepted)
	require.Len(t, result.Observers[0].Population.Excluded, 1)
	require.Equal(
		t,
		"observer",
		result.Observers[0].Population.Excluded[0].Observer.ID,
	)
	require.True(t, result.Observers[0].Population.Excluded[0].Observer.Adopted)
	require.Contains(
		t,
		result.Observers[0].Population.Excluded[0].Reasons,
		"observer chain delta is unavailable",
	)
}

func TestReduceIOChainFiltersRejectsEmptyRecordedPopulations(t *testing.T) {
	t.Parallel()

	profile := ioChainFilterProfile(t,
		`[{"tag":"CSlot","contents":{"tag":"EpochGEq","contents":3}}]`,
	)
	recording := ioChainFilterRecording()
	_, err := reduceIOChainFilterAnalysis(&profile, &profile, &recording)
	require.ErrorIs(t, err, ErrIOEmptySlotPopulation)

	profile = ioChainFilterProfile(t,
		`[{"tag":"CBlock","contents":{"tag":"BSizeGEq","contents":82}}]`,
	)
	_, err = reduceIOChainFilterAnalysis(&profile, &profile, &recording)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
}

func TestReduceIOChainFiltersRetainsExplicitNonApplicability(t *testing.T) {
	t.Parallel()

	profile := ioChainFilterProfile(t, `[]`)
	profile.Inputs["filters"] = experiment.IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "profile declares no chain filters",
	}
	result, err := reduceIOChainFilterAnalysis(
		&profile,
		&profile,
		&ResourceRecording{},
	)
	require.NoError(t, err)
	require.Equal(t, "not-applicable", result.Applicability)
	require.Equal(t, "profile declares no chain filters", result.Unavailable)
}

func TestReduceIOChainFiltersUsesRelocatedAttestedInputs(t *testing.T) {
	t.Parallel()

	profile := ioChainFilterProfile(t, `[
  {"tag":"CSlot","contents":{"tag":"EpochGEq","contents":2}},
  {"tag":"CBlock","contents":{"tag":"BSizeGEq","contents":80}}
]`)
	originalRoot := filepath.Dir(profile.Inputs["filters"].Path)
	relocatedRoot := t.TempDir()
	declared := map[string]string{}
	for _, input := range profile.Inputs {
		declared[input.Path] = input.SHA256
		raw, err := os.ReadFile(input.Path)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(
			filepath.Join(relocatedRoot, filepath.Base(input.Path)),
			raw,
			0o600,
		))
	}
	plan := resourcePlan{Nodes: []resourceNodePlan{{
		Process: experiment.ProcessSpec{
			Directory:  originalRoot,
			InputFiles: declared,
		},
	}}}
	resolved, relocated, err := relocatedIOProfile(
		profile,
		declared,
		plan,
		relocatedRoot,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		filepath.Join(relocatedRoot, "filters.json"),
		resolved.Inputs["filters"].Path,
	)
	require.Equal(
		t,
		profile.Inputs["filters"].SHA256,
		relocated[resolved.Inputs["filters"].Path],
	)
	require.NoError(t, os.WriteFile(
		profile.Inputs["filters"].Path,
		[]byte(`{"invalid":"original"}`),
		0o600,
	))
	recording := ioChainFilterRecording()
	result, err := reduceIOChainFilterAnalysis(
		&profile,
		&resolved,
		&recording,
	)
	require.NoError(t, err)
	require.Equal(t, profile.Inputs["filters"], result.FilterInput)
}

func ioChainFilterProfile(
	t *testing.T,
	filters string,
) experiment.IOProfileResolution {
	t.Helper()
	directory := t.TempDir()
	write := func(name, value string) experiment.IOProfileInput {
		t.Helper()
		path := filepath.Join(directory, name)
		require.NoError(t, os.WriteFile(path, []byte(value), 0o600))
		digest, err := experiment.FileSHA256(path)
		require.NoError(t, err)
		return experiment.IOProfileInput{
			Disposition: "artifact",
			Path:        path,
			SHA256:      digest,
		}
	}
	genesis := write("genesis.json", `{
  "epochLength":10,
  "securityParam":2,
  "activeSlotsCoeff":0.5,
  "protocolParams":{"maxBlockBodySize":100}
}`)
	return experiment.IOProfileResolution{
		SourceRevision: experiment.IOProfileSourceRevision,
		Name:           "fast",
		Inputs: map[string]experiment.IOProfileInput{
			"filters":             write("filters.json", filters),
			"genesis":             genesis,
			"protocol-parameters": genesis,
		},
	}
}

func ioChainFilterRecording() ResourceRecording {
	schedule := SlotClockSchedule{Eras: []EraSlotClock{{
		BeginSlot:   0,
		BeginEpoch:  0,
		EpochLength: 10,
	}}}
	slot := uint64(20)
	return ResourceRecording{
		Nodes: []NodeResources{
			{
				Name:     "forger",
				Eligible: true,
				SlotClocks: []RecordedSlotClock{{
					Schedule: schedule,
				}},
				Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{{
					Slot:   &slot,
					Leader: true,
					Candidates: []NativeForgeCandidate{{
						Hash:        "block",
						SelfAdopted: &experiment.NativeObservation{},
					}},
				}}},
				NativeBlocks: &NativeBlockAnalysis{
					Blocks: []NativeBlockLifecycle{{
						Hash:            "block",
						SignedSequences: []uint64{1},
					}},
				},
			},
			{
				Name:     "observer",
				Eligible: true,
				SlotClocks: []RecordedSlotClock{{
					Schedule: schedule,
				}},
				Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{{
					Slot: &slot,
				}}},
			},
		},
		ClusterPublications: []ClusterPublicationPropagation{{
			Hash: "block",
			Header: &experiment.RecordedBodyHeader{
				Slot:     20,
				BodySize: 81,
			},
			Evidence: []ClusterPublicationEvidence{
				{Node: "forger"},
				{Node: "observer"},
			},
		}},
	}
}
