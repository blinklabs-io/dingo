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
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

func TestIORecordedBlockRowsUseFirstReferenceAdoptionDelta(t *testing.T) {
	t.Parallel()

	recording := ioReferenceChainDeltaRecording(
		15,
		[]ReferencePublication{
			ioReferenceChainPublication(12, 2, false),
		},
	)
	rows, err := ioRecordedBlockRows(&recording, ioProfileGeometry{
		EpochLength:            10,
		SecurityParam:          2,
		ActiveSlotsCoefficient: 0.5,
		MaxBlockBodySize:       100,
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.EqualValues(t, 2, rows[0].ForgeChainDelta)
	_, err = ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterUnitaryChain}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
}

func TestIORecordedBlockForgerUsesReferenceAdoptionChronology(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		selfAdoption uint64
		publication  ReferencePublication
		wantDelta    int64
	}{
		"self-adoption first": {
			selfAdoption: 12,
			publication:  ioReferenceChainPublication(15, 2, false),
			wantDelta:    1,
		},
		"publication only": {
			publication: ioReferenceChainPublication(12, 2, false),
			wantDelta:   2,
		},
		"missing delta defaults to one": {
			publication: func() ReferencePublication {
				publication := ioReferenceChainPublication(12, 0, true)
				publication.Members = make([]ReferenceSelectedHeader, 3)
				return publication
			}(),
			wantDelta: 1,
		},
		"null delta defaults to one": {
			publication: func() ReferencePublication {
				publication := ioReferenceChainPublication(12, 0, false)
				publication.Observation.Fields["chainLengthDelta"] =
					json.RawMessage(`null`)
				return publication
			}(),
			wantDelta: 1,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioReferenceChainDeltaRecording(
				test.selfAdoption,
				[]ReferencePublication{test.publication},
			)
			forger, delta, known, err := ioRecordedBlockForger(
				recording.Nodes,
				recording.ClusterPublications[0].Hash,
			)
			require.NoError(t, err)
			require.Equal(t, "forger", forger)
			require.True(t, known)
			require.Equal(t, test.wantDelta, delta)
		})
	}
}

func TestIORecordedBlockForgerIgnoresUnrelatedReferencePublications(
	t *testing.T,
) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	tests := map[string]func(*ReferencePublication){
		"fork": func(publication *ReferencePublication) {
			publication.Fork = true
			publication.Observation.Namespace =
				"ChainDB.AddBlockEvent.SwitchedToAFork"
		},
		"other source": func(publication *ReferencePublication) {
			publication.Observation.Source = "other"
		},
		"other generation": func(publication *ReferencePublication) {
			publication.Observation.Generation = 2
		},
		"other tip": func(publication *ReferencePublication) {
			publication.Tip.Hash = strings.Repeat("cd", 32)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			publication := ioReferenceChainPublication(12, 2, false)
			mutate(&publication)
			recording := ioReferenceChainDeltaRecording(
				0,
				[]ReferencePublication{publication},
			)
			forger, delta, known, err := ioRecordedBlockForger(
				recording.Nodes,
				hash,
			)
			require.NoError(t, err)
			require.Equal(t, "forger", forger)
			require.False(t, known)
			require.Zero(t, delta)
		})
	}
}

func TestIORecordedBlockForgerRejectsInvalidReferenceAdoptions(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		selfAdoption uint64
		publication  ReferencePublication
		want         string
	}{
		"malformed delta": {
			publication: func() ReferencePublication {
				publication := ioReferenceChainPublication(12, 2, false)
				publication.Observation.Fields["chainLengthDelta"] =
					json.RawMessage(`1.5`)
				return publication
			}(),
			want: "chainLengthDelta is not an integer",
		},
		"repeated identity": {
			selfAdoption: 12,
			publication:  ioReferenceChainPublication(12, 2, false),
			want:         "identity is repeated",
		},
		"publication before forge": {
			publication: ioReferenceChainPublication(9, 2, false),
			want:        "does not follow its forge observation",
		},
		"malformed publication identity": {
			publication: func() ReferencePublication {
				publication := ioReferenceChainPublication(12, 2, false)
				publication.Observation.Source = ""
				return publication
			}(),
			want: "publication lacks its source identity",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioReferenceChainDeltaRecording(
				test.selfAdoption,
				[]ReferencePublication{test.publication},
			)
			_, _, _, err := ioRecordedBlockForger(
				recording.Nodes,
				recording.ClusterPublications[0].Hash,
			)
			require.ErrorContains(t, err, test.want)
		})
	}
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

func ioReferenceChainDeltaRecording(
	selfAdoptionSequence uint64,
	publications []ReferencePublication,
) ResourceRecording {
	recording := ioChainFilterRecording()
	hash := strings.Repeat("ab", 32)
	forger := &recording.Nodes[0]
	forger.Forge = nil
	forger.NativeBlocks = nil
	forger.ReferenceForge = &ReferenceForgeAnalysis{
		Attempts: []ReferenceForgeAttempt{{
			Source:     forger.Name,
			Generation: 1,
			Slot:       20,
			Candidate: &ReferenceForgeCandidate{
				Hash: hash,
				Observation: ReferenceObservation{
					Source:     forger.Name,
					Generation: 1,
					Sequence:   10,
					Namespace:  "Forge.Loop.ForgedBlock",
				},
			},
		}},
	}
	if selfAdoptionSequence != 0 {
		forger.ReferenceForge.Attempts[0].Candidate.Adopted =
			&ReferenceObservation{
				Source:     forger.Name,
				Generation: 1,
				Sequence:   selfAdoptionSequence,
				Namespace:  "Forge.Loop.AdoptedBlock",
			}
	}
	forger.ReferencePublications = publications
	recording.ClusterPublications[0].Hash = hash
	return recording
}

func ioReferenceChainPublication(
	sequence uint64,
	delta int64,
	omitDelta bool,
) ReferencePublication {
	hash := strings.Repeat("ab", 32)
	fields := map[string]json.RawMessage{}
	if !omitDelta {
		fields["chainLengthDelta"] = json.RawMessage(
			[]byte(strconv.FormatInt(delta, 10)),
		)
	}
	return ReferencePublication{
		Observation: ReferenceObservation{
			Source:     "forger",
			Generation: 1,
			Sequence:   sequence,
			Namespace:  "ChainDB.AddBlockEvent.AddedToCurrentChain",
			Fields:     fields,
		},
		Tip: ReferencePoint{Hash: hash, Slot: 20},
	}
}
