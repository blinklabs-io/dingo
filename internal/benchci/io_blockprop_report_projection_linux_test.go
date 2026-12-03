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
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

const (
	ioBlockPropHashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ioBlockPropHashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	ioBlockPropHashC = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	ioBlockPropHashD = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	ioBlockPropHashE = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	ioBlockPropHashF = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
)

func ioBlockPropPointForTest(hash string, slot uint64) ReferencePoint {
	return ReferencePoint{Hash: hash, Slot: slot}
}

func ioBlockPropNativeCandidateForTest(
	point ReferencePoint,
	header uint64,
	body uint64,
) NativeForgeCandidate {
	return NativeForgeCandidate{
		Hash:        point.Hash,
		Slot:        point.Slot,
		BlockNumber: point.Slot / 10,
		Observation: experiment.NativeObservation{
			Name: "block.forge.signed",
			Attributes: map[string]json.RawMessage{
				"block.header_size": json.RawMessage(
					`"` + fmt.Sprint(header) + `"`,
				),
				"block.body_size": json.RawMessage(
					`"` + fmt.Sprint(body) + `"`,
				),
			},
		},
	}
}

func ioBlockPropReferenceAttemptForTest(
	point ReferencePoint,
	size uint64,
) ReferenceForgeAttempt {
	hash, _ := json.Marshal(point.Hash)
	blockSize, _ := json.Marshal(size)
	return ReferenceForgeAttempt{
		Source:     "reference",
		Generation: 1,
		Thread:     "forge",
		Slot:       point.Slot,
		Complete:   true,
		Outcome:    "self_adopted",
		Candidate: &ReferenceForgeCandidate{
			Hash:   point.Hash,
			Number: point.Slot / 10,
			Observation: ReferenceObservation{
				Source:     "reference",
				Generation: 1,
				Thread:     "forge",
				Namespace:  "Forge.Loop.ForgedBlock",
			},
			Adopted: &ReferenceObservation{
				Source:     "reference",
				Generation: 1,
				Thread:     "forge",
				Namespace:  "Forge.Loop.AdoptedBlock",
				Fields: map[string]json.RawMessage{
					"blockHash": hash,
					"blockSize": blockSize,
				},
			},
		},
	}
}

func ioBlockPropSlotDecisionForTest(
	t *testing.T,
	slot uint64,
	filters []IOChainFilter,
) IOSlotFilterDecision {
	t.Helper()
	row := IOSlotFilterRow{ID: strconv.FormatUint(slot, 10), Slot: slot}
	result := IOSlotFilterDecision{Row: row, Accepted: true}
	for _, filter := range filters {
		decision := ioSlotDecision(row, filter, false)
		result.Decisions = append(result.Decisions, decision)
		result.Accepted = result.Accepted && decision.Accepted
	}
	return result
}

func ioBlockPropDecisionForTest(
	t *testing.T,
	point ReferencePoint,
	body uint64,
	filters []IOChainFilter,
) IOBlockFilterDecision {
	t.Helper()
	result := IOBlockFilterDecision{Row: IOBlockFilterRow{
		IOSlotFilterRow:  IOSlotFilterRow{ID: point.Hash, Slot: point.Slot},
		BodySize:         body,
		MaxBlockBodySize: 1000,
	}}
	result.Accepted = true
	for _, filter := range filters {
		decision, err := ioBlockDecision(result.Row, filter)
		require.NoError(t, err)
		result.Decisions = append(result.Decisions, decision)
		result.Accepted = result.Accepted && decision.Accepted
	}
	return result
}

func ioBlockPropRecordingForTest(t *testing.T) *ResourceRecording {
	t.Helper()
	a := ioBlockPropPointForTest(ioBlockPropHashA, 10)
	b := ioBlockPropPointForTest(ioBlockPropHashB, 20)
	tip := ioBlockPropPointForTest(ioBlockPropHashC, 30)
	decisions := []IOBlockFilterDecision{
		ioBlockPropDecisionForTest(t, a, 100, nil),
		ioBlockPropDecisionForTest(t, b, 200, nil),
	}
	return &ResourceRecording{
		IOChainFilters: &IOChainFilterAnalysis{
			SourceRevision: experiment.IOProfileSourceRevision,
			Slots: IOSlotFilterResult{Accepted: []IOSlotFilterDecision{
				ioBlockPropSlotDecisionForTest(t, a.Slot, nil),
				ioBlockPropSlotDecisionForTest(t, b.Slot, nil),
				ioBlockPropSlotDecisionForTest(t, tip.Slot, nil),
			}},
			Blocks: IOBlockFilterResult{Accepted: decisions},
		},
		Nodes: []NodeResources{{
			Name:           "native",
			Role:           "producer",
			Implementation: "dingo",
			Eligible:       true,
			SelectedChain: &SelectedChainRecording{FinalCanonical: []ReferencePoint{
				a, b, tip,
			}},
			Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{{
				Candidates: []NativeForgeCandidate{
					ioBlockPropNativeCandidateForTest(a, 10, 100),
					ioBlockPropNativeCandidateForTest(b, 20, 200),
				},
			}}},
		}},
	}
}

func ioBlockPropBattleRecordingForTest(t *testing.T) *ResourceRecording {
	t.Helper()
	recording := ioBlockPropRecordingForTest(t)
	a := recording.Nodes[0].SelectedChain.FinalCanonical[0]
	rivals := []NativeForgeCandidate{
		ioBlockPropNativeCandidateForTest(
			ioBlockPropPointForTest(ioBlockPropHashD, a.Slot), 1, 1,
		),
		ioBlockPropNativeCandidateForTest(
			ioBlockPropPointForTest(ioBlockPropHashE, a.Slot), 1, 1,
		),
		ioBlockPropNativeCandidateForTest(
			ioBlockPropPointForTest(ioBlockPropHashF, a.Slot+1), 1, 1,
		),
	}
	rivals[0].BlockNumber = 9
	rivals[1].BlockNumber = a.Slot / 10
	rivals[2].BlockNumber = a.Slot / 10
	recording.Nodes[0].Forge.Attempts[0].Candidates = append(
		recording.Nodes[0].Forge.Attempts[0].Candidates,
		rivals...,
	)
	return recording
}

func ioBlockPropHostRecordingForTest(t *testing.T) *ResourceRecording {
	t.Helper()
	recording := ioBlockPropRecordingForTest(t)
	producer := &recording.Nodes[0]
	tip := producer.SelectedChain.FinalCanonical[2]
	fork := ioBlockPropPointForTest(ioBlockPropHashD, 15)
	producer.Forge.Attempts[0].Candidates = append(
		producer.Forge.Attempts[0].Candidates,
		ioBlockPropNativeCandidateForTest(tip, 30, 300),
		ioBlockPropNativeCandidateForTest(fork, 40, 400),
	)
	for i := range producer.Forge.Attempts[0].Candidates {
		candidate := &producer.Forge.Attempts[0].Candidates[i]
		candidate.Observation.Source = producer.Name
		candidate.Observation.Sequence = uint64(i + 10)
	}
	producer.NativeDiffusion = &NativeDiffusionAnalysis{}
	producer.NativeTransport = &NativeTransportAnalysis{}
	relay := *producer
	relay.Name = "relay"
	relay.Role = "relay"
	relay.Forge = nil
	recording.Nodes = append(recording.Nodes, relay)
	ioBlockPropSetFiltersForTest(
		t,
		recording,
		[]IOChainFilter{{Kind: IOFilterBlockSizeLEq, Value: 150}},
	)
	return recording
}

func ioBlockPropUseReferenceForgeForTest(
	t *testing.T,
	recording *ResourceRecording,
) {
	t.Helper()
	node := &recording.Nodes[0]
	var attempts []ReferenceForgeAttempt
	for _, nativeAttempt := range node.Forge.Attempts {
		for _, candidate := range nativeAttempt.Candidates {
			point := ioBlockPropPointForTest(candidate.Hash, candidate.Slot)
			attempt := ioBlockPropReferenceAttemptForTest(point, 8)
			attempt.Candidate.Number = candidate.BlockNumber
			attempts = append(attempts, attempt)
		}
	}
	node.Implementation = "reference"
	node.ReferenceForge = &ReferenceForgeAnalysis{Attempts: attempts}
	node.Forge = nil
	node.NativeDiffusion = nil
	node.NativeTransport = nil
}

func ioBlockPropSetFiltersForTest(
	t *testing.T,
	recording *ResourceRecording,
	filters []IOChainFilter,
) {
	t.Helper()
	analysis := recording.IOChainFilters
	analysis.Filters = slices.Clone(filters)
	slotFilters := slices.DeleteFunc(
		slices.Clone(filters),
		func(filter IOChainFilter) bool { return !ioSlotFilterKind(filter.Kind) },
	)
	analysis.Slots = IOSlotFilterResult{}
	seenSlots := make(map[uint64]bool)
	for _, node := range recording.Nodes {
		if node.Forge != nil {
			for _, attempt := range node.Forge.Attempts {
				for _, candidate := range attempt.Candidates {
					seenSlots[candidate.Slot] = true
				}
			}
		}
		if node.ReferenceForge != nil {
			for _, attempt := range node.ReferenceForge.Attempts {
				if attempt.Candidate != nil {
					seenSlots[attempt.Slot] = true
				}
			}
		}
	}
	for _, point := range recording.Nodes[0].SelectedChain.FinalCanonical {
		seenSlots[point.Slot] = true
	}
	slots := slices.Sorted(maps.Keys(seenSlots))
	for _, slot := range slots {
		decision := ioBlockPropSlotDecisionForTest(t, slot, slotFilters)
		if decision.Accepted {
			analysis.Slots.Accepted = append(analysis.Slots.Accepted, decision)
		} else {
			analysis.Slots.Excluded = append(analysis.Slots.Excluded, decision)
		}
	}
	analysis.Blocks = IOBlockFilterResult{}
	for i, point := range recording.Nodes[0].SelectedChain.FinalCanonical[:2] {
		decision := ioBlockPropDecisionForTest(
			t, point, uint64((i+1)*100), filters,
		)
		if decision.Accepted {
			analysis.Blocks.Accepted = append(analysis.Blocks.Accepted, decision)
		} else {
			analysis.Blocks.Excluded = append(analysis.Blocks.Excluded, decision)
		}
	}
}

func ioBlockPropReferenceForTest(t *testing.T, nested bool) IOAnalysisReport {
	t.Helper()
	raw := ioBlockPropReferenceFixture(t)
	if nested {
		var root map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(raw, &root))
		for _, path := range []string{
			"cdfBlockSize",
			"cdfBlocksChainedRatio",
			"cdfBlocksFilteredRatio",
			"cdfBlocksPerHost",
			"cdfHeightBattle",
			"cdfSlotBattle",
		} {
			root[path] = json.RawMessage(ioNestedCDFFixture)
		}
		var err error
		raw, err = json.Marshal(root)
		require.NoError(t, err)
	}
	reference, err := DecodeIOStockAnalysisReport(raw)
	require.NoError(t, err)
	return reference
}

func TestIOBlockPropReportManifestPinsCompleteCDFInterface(t *testing.T) {
	t.Parallel()

	manifest := IOBlockPropReportManifest()
	require.Len(t, manifest, 33)
	supported := make([]string, 0, 1)
	for _, field := range manifest {
		if field.Supported {
			supported = append(supported, field.Path)
		}
	}
	require.Equal(
		t,
		[]string{
			"/cdfBlockSize",
			"/cdfBlocksChainedRatio",
			"/cdfBlocksFilteredRatio",
			"/cdfBlocksPerHost",
			"/cdfHeightBattle",
			"/cdfSlotBattle",
		},
		supported,
	)
}

func TestProjectIOBlockPropAnalysisReportProjectsExactBattles(t *testing.T) {
	t.Parallel()
	recording := ioBlockPropBattleRecordingForTest(t)

	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false), recording,
	)
	require.NoError(t, err)
	require.Len(t, projected.Report.Metrics, 3)
	for path, expectedRange := range map[string][2]string{
		"/cdfSlotBattle":   {"0", "2"},
		"/cdfHeightBattle": {"0", "1"},
	} {
		field := ioProjectionFieldForTest(t, projected, path)
		require.True(t, field.Available)
		metric := ioBlockPropMetricForTest(t, projected, path)
		require.Equal(t, uint64(2), metric.CDF.Size)
		require.Equal(t, expectedRange, metric.CDF.Range)
	}
}

func ioBlockPropMetricForTest(
	t *testing.T,
	projected IOProjectedAnalysisReport,
	path string,
) IOReportMetric {
	t.Helper()
	for _, metric := range projected.Report.Metrics {
		if metric.Path == path {
			return metric
		}
	}
	require.FailNow(t, "projected metric is missing", path)
	return IOReportMetric{}
}

func TestProjectIOBlockPropAnalysisReportBattleNativeReferenceMatch(
	t *testing.T,
) {
	t.Parallel()
	native := ioBlockPropBattleRecordingForTest(t)
	referenceRecording := ioBlockPropBattleRecordingForTest(t)
	ioBlockPropUseReferenceForgeForTest(t, referenceRecording)
	// A forged identity remains exact even if no later terminal event was
	// observed; locli's maps are populated at the forged-block boundary.
	referenceRecording.Nodes[0].ReferenceForge.Attempts[2].Complete = false
	referenceRecording.Nodes[0].ReferenceForge.Attempts[2].Outcome = ""
	referenceRecording.Nodes[0].ReferenceForge.Attempts[2].Unavailable =
		"source tail lacks an observed terminal outcome"

	reference := ioBlockPropReferenceForTest(t, false)
	nativeProjected, err := ProjectIOBlockPropAnalysisReport(reference, native)
	require.NoError(t, err)
	referenceProjected, err := ProjectIOBlockPropAnalysisReport(
		reference,
		referenceRecording,
	)
	require.NoError(t, err)
	for _, path := range []string{"/cdfHeightBattle", "/cdfSlotBattle"} {
		require.Equal(
			t,
			ioBlockPropMetricForTest(t, nativeProjected, path).CDF,
			ioBlockPropMetricForTest(t, referenceProjected, path).CDF,
		)
	}
}

func TestProjectIOBlockPropAnalysisReportBattleFilterSemantics(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		filter       IOChainFilter
		slotSize     uint64
		slotRange    [2]string
		heightRange  [2]string
		blockSizeCDF bool
	}{
		"slot predicate applies": {
			filter:       IOChainFilter{Kind: IOFilterSlotGEq, Value: 20},
			slotSize:     1,
			slotRange:    [2]string{"0", "0"},
			heightRange:  [2]string{"0", "0"},
			blockSizeCDF: true,
		},
		"block predicate is ignored": {
			filter:       IOChainFilter{Kind: IOFilterBlockSizeGEq, Value: 1000},
			slotSize:     2,
			slotRange:    [2]string{"0", "2"},
			heightRange:  [2]string{"0", "1"},
			blockSizeCDF: false,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropBattleRecordingForTest(t)
			ioBlockPropSetFiltersForTest(t, recording, []IOChainFilter{test.filter})
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			slot := ioBlockPropMetricForTest(t, projected, "/cdfSlotBattle")
			height := ioBlockPropMetricForTest(t, projected, "/cdfHeightBattle")
			require.Equal(t, test.slotSize, slot.CDF.Size)
			require.Equal(t, test.slotRange, slot.CDF.Range)
			require.Equal(t, test.heightRange, height.CDF.Range)
			blockSize := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
			require.Equal(t, test.blockSizeCDF, blockSize.Available)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportBattleIdentityEvidence(t *testing.T) {
	t.Parallel()
	t.Run("identical duplicate deduplicates", func(t *testing.T) {
		t.Parallel()
		recording := ioBlockPropBattleRecordingForTest(t)
		duplicate := recording.Nodes[0].Forge.Attempts[0].Candidates[2]
		recording.Nodes[0].Forge.Attempts[0].Candidates = append(
			recording.Nodes[0].Forge.Attempts[0].Candidates,
			duplicate,
		)
		projected, err := ProjectIOBlockPropAnalysisReport(
			ioBlockPropReferenceForTest(t, false), recording,
		)
		require.NoError(t, err)
		require.Equal(
			t,
			[2]string{"0", "2"},
			ioBlockPropMetricForTest(t, projected, "/cdfSlotBattle").CDF.Range,
		)
	})

	tests := map[string]func(*ResourceRecording){
		"conflicting hash metadata": func(recording *ResourceRecording) {
			candidate := recording.Nodes[0].Forge.Attempts[0].Candidates[2]
			candidate.BlockNumber++
			recording.Nodes[0].Forge.Attempts[0].Candidates = append(
				recording.Nodes[0].Forge.Attempts[0].Candidates,
				candidate,
			)
		},
		"missing producer forge graph": func(recording *ResourceRecording) {
			recording.Nodes[0].Forge = nil
		},
		"canonical identity missing": func(recording *ResourceRecording) {
			recording.Nodes[0].Forge.Attempts[0].Candidates = slices.DeleteFunc(
				recording.Nodes[0].Forge.Attempts[0].Candidates,
				func(candidate NativeForgeCandidate) bool {
					return candidate.Hash == ioBlockPropHashA
				},
			)
		},
		"ineligible producer forged": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			producer.Eligible = false
			relay := *producer
			relay.Name = "relay"
			relay.Role = "relay"
			relay.Eligible = true
			relay.Forge = nil
			recording.Nodes = append(recording.Nodes, relay)
		},
		"non-producer forged": func(recording *ResourceRecording) {
			recording.Nodes[0].Role = "relay"
		},
		"unknown producer implementation": func(recording *ResourceRecording) {
			recording.Nodes[0].Implementation = "unknown"
		},
		"canonical slot decision missing": func(recording *ResourceRecording) {
			recording.IOChainFilters.Slots.Accepted =
				recording.IOChainFilters.Slots.Accepted[1:]
		},
		"slot filter excludes every canonical block": func(recording *ResourceRecording) {
			ioBlockPropSetFiltersForTest(
				t,
				recording,
				[]IOChainFilter{{Kind: IOFilterSlotGEq, Value: 100}},
			)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropBattleRecordingForTest(t)
			mutate(recording)
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			for _, path := range []string{
				"/cdfHeightBattle",
				"/cdfSlotBattle",
			} {
				field := ioProjectionFieldForTest(t, projected, path)
				require.False(t, field.Available)
				require.NotEmpty(t, field.Unavailable)
			}
		})
	}
}

func TestProjectIOBlockPropAnalysisReportAllowsRelayWithoutForgeGraph(
	t *testing.T,
) {
	t.Parallel()
	recording := ioBlockPropBattleRecordingForTest(t)
	relay := recording.Nodes[0]
	relay.Name = "relay"
	relay.Role = "relay"
	relay.Forge = nil
	recording.Nodes = append(recording.Nodes, relay)
	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false), recording,
	)
	require.NoError(t, err)
	require.True(
		t,
		ioProjectionFieldForTest(t, projected, "/cdfSlotBattle").Available,
	)
}

func TestProjectIOBlockPropAnalysisReportProjectsExactHostStatistics(
	t *testing.T,
) {
	t.Parallel()
	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		ioBlockPropHostRecordingForTest(t),
	)
	require.NoError(t, err)
	require.Len(t, projected.Report.Metrics, 6)

	tests := map[string]struct {
		size   uint64
		range_ [2]string
	}{
		"/cdfBlocksPerHost":       {size: 2, range_: [2]string{"0", "4"}},
		"/cdfBlocksFilteredRatio": {size: 1, range_: [2]string{"1/2", "1/2"}},
		"/cdfBlocksChainedRatio":  {size: 1, range_: [2]string{"1/2", "1/2"}},
	}
	for path, test := range tests {
		field := ioProjectionFieldForTest(t, projected, path)
		require.True(t, field.Available, path)
		require.Empty(t, field.Unavailable, path)
		metric := ioBlockPropMetricForTest(t, projected, path)
		require.Equal(t, test.size, metric.CDF.Size, path)
		require.Equal(t, test.range_, metric.CDF.Range, path)
	}
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsNativeReferenceMatch(
	t *testing.T,
) {
	t.Parallel()
	native := ioBlockPropHostRecordingForTest(t)
	referenceRecording := ioBlockPropHostRecordingForTest(t)
	ioBlockPropUseReferenceForgeForTest(t, referenceRecording)
	for i := range referenceRecording.Nodes[0].ReferenceForge.Attempts {
		attempt := &referenceRecording.Nodes[0].ReferenceForge.Attempts[i]
		attempt.Candidate.Observation.Sequence = uint64(i + 10)
		size, err := json.Marshal(uint64((i + 1) * 110))
		require.NoError(t, err)
		attempt.Candidate.Adopted.Fields["blockSize"] = size
	}

	reference := ioBlockPropReferenceForTest(t, false)
	nativeProjected, err := ProjectIOBlockPropAnalysisReport(reference, native)
	require.NoError(t, err)
	referenceProjected, err := ProjectIOBlockPropAnalysisReport(
		reference,
		referenceRecording,
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfBlocksPerHost",
		"/cdfBlocksFilteredRatio",
		"/cdfBlocksChainedRatio",
	} {
		require.Equal(
			t,
			ioBlockPropMetricForTest(t, nativeProjected, path).CDF,
			ioBlockPropMetricForTest(t, referenceProjected, path).CDF,
			path,
		)
	}
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsDuplicateForge(
	t *testing.T,
) {
	t.Parallel()
	recording := ioBlockPropHostRecordingForTest(t)
	producer := &recording.Nodes[0]
	duplicate := producer.Forge.Attempts[0].Candidates[3]
	producer.Forge.Attempts[0].Candidates = append(
		producer.Forge.Attempts[0].Candidates,
		duplicate,
	)

	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		recording,
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(t, projected, "/cdfBlocksPerHost")
	require.True(t, field.Available, field.Unavailable)
	require.Equal(
		t,
		[2]string{"0", "3"},
		ioBlockPropMetricForTest(
			t,
			projected,
			"/cdfBlocksPerHost",
		).CDF.Range,
	)
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsCountsSameHashPerHost(
	t *testing.T,
) {
	t.Parallel()
	recording := ioBlockPropHostRecordingForTest(t)
	producer := recording.Nodes[0]
	producer.Name = "second-producer"
	forge := *producer.Forge
	forge.Attempts = slices.Clone(forge.Attempts)
	forge.Attempts[0].Candidates = slices.Clone(
		forge.Attempts[0].Candidates[3:],
	)
	producer.Forge = &forge
	for i := range producer.Forge.Attempts[0].Candidates {
		producer.Forge.Attempts[0].Candidates[i].Observation.Source = producer.Name
	}
	recording.Nodes = append(recording.Nodes, producer)

	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		recording,
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(t, projected, "/cdfBlocksPerHost")
	require.True(t, field.Available, field.Unavailable)
	require.Equal(
		t,
		uint64(3),
		ioBlockPropMetricForTest(
			t,
			projected,
			"/cdfBlocksPerHost",
		).CDF.Size,
	)
	require.Equal(
		t,
		uint64(1),
		ioBlockPropMetricForTest(
			t,
			projected,
			"/cdfBlocksFilteredRatio",
		).CDF.Size,
	)
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsRejectsAllCanonical(
	t *testing.T,
) {
	t.Parallel()
	recording := ioBlockPropHostRecordingForTest(t)
	ioBlockPropSetFiltersForTest(
		t,
		recording,
		[]IOChainFilter{{Kind: IOFilterBlockSizeLEq, Value: 1}},
	)

	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		recording,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[2]string{"0", "0"},
		ioBlockPropMetricForTest(
			t,
			projected,
			"/cdfBlocksFilteredRatio",
		).CDF.Range,
	)
	require.Equal(
		t,
		[2]string{"1/2", "1/2"},
		ioBlockPropMetricForTest(
			t,
			projected,
			"/cdfBlocksChainedRatio",
		).CDF.Range,
	)
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsIgnoresLaterNotice(
	t *testing.T,
) {
	t.Parallel()
	for _, implementation := range []string{"dingo", "reference"} {
		t.Run(implementation, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropHostRecordingForTest(t)
			producer := &recording.Nodes[0]
			candidate := producer.Forge.Attempts[0].Candidates[0]
			if implementation == "dingo" {
				producer.NativeDiffusion = &NativeDiffusionAnalysis{
					Notices: []NativeHeaderNotice{{
						Hash: candidate.Hash,
						Observation: experiment.NativeObservation{
							Source: candidate.Observation.Source,
							Sequence: candidate.Observation.Sequence +
								1,
						},
					}},
				}
			} else {
				ioBlockPropUseReferenceForgeForTest(t, recording)
				for i := range producer.ReferenceForge.Attempts {
					producer.ReferenceForge.Attempts[i].Candidate.Observation.Sequence = uint64(i + 10)
				}
				forged := producer.ReferenceForge.Attempts[0].Candidate.Observation
				producer.ReferenceHeaderNotices = []ReferenceHeaderNotice{{
					Point: ReferencePoint{
						Hash: candidate.Hash,
						Slot: candidate.Slot,
					},
					Observation: ReferenceObservation{
						Source:     forged.Source,
						Generation: forged.Generation,
						Sequence:   forged.Sequence + 1,
					},
				}}
			}

			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false),
				recording,
			)
			require.NoError(t, err)
			require.Equal(
				t,
				[2]string{"0", "4"},
				ioBlockPropMetricForTest(
					t,
					projected,
					"/cdfBlocksPerHost",
				).CDF.Range,
			)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsOmitsFetchCollision(
	t *testing.T,
) {
	t.Parallel()
	for _, implementation := range []string{"dingo", "reference"} {
		t.Run(implementation, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropHostRecordingForTest(t)
			producer := &recording.Nodes[0]
			fork := producer.Forge.Attempts[0].Candidates[3]
			if implementation == "dingo" {
				point := ReferencePoint{Hash: fork.Hash, Slot: fork.Slot}
				producer.NativeDiffusion = &NativeDiffusionAnalysis{
					Fetches: []NativeFetchLifecycle{{Point: &point}},
				}
			} else {
				ioBlockPropUseReferenceForgeForTest(t, recording)
				for i := range producer.ReferenceForge.Attempts {
					producer.ReferenceForge.Attempts[i].Candidate.Observation.Sequence = uint64(i + 10)
				}
				producer.ReferenceFetchRequests = []ReferenceFetchRequest{{
					Head: fork.Hash,
				}}
			}

			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false),
				recording,
			)
			require.NoError(t, err)
			field := ioProjectionFieldForTest(t, projected, "/cdfBlocksPerHost")
			require.True(t, field.Available, field.Unavailable)
			require.Equal(
				t,
				[2]string{"0", "3"},
				ioBlockPropMetricForTest(
					t,
					projected,
					"/cdfBlocksPerHost",
				).CDF.Range,
			)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsOmitsRequestOnlyCollision(
	t *testing.T,
) {
	t.Parallel()
	for _, order := range []struct {
		name     string
		sequence func(uint64) uint64
	}{
		{name: "before forge", sequence: func(value uint64) uint64 { return value - 1 }},
		{name: "after forge", sequence: func(value uint64) uint64 { return value + 1 }},
	} {
		t.Run(order.name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropHostRecordingForTest(t)
			producer := &recording.Nodes[0]
			fork := producer.Forge.Attempts[0].Candidates[3]
			producer.NativeDiffusion = &NativeDiffusionAnalysis{}
			producer.NativeTransport.Requests = []NativeRequestWrite{{
				Observation: experiment.NativeObservation{
					Source:   fork.Observation.Source,
					Sequence: order.sequence(fork.Observation.Sequence),
				},
				End: ReferencePoint{Hash: fork.Hash, Slot: fork.Slot},
			}}

			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false),
				recording,
			)
			require.NoError(t, err)
			field := ioProjectionFieldForTest(t, projected, "/cdfBlocksPerHost")
			require.True(t, field.Available, field.Unavailable)
			require.Equal(
				t,
				[2]string{"0", "3"},
				ioBlockPropMetricForTest(
					t,
					projected,
					"/cdfBlocksPerHost",
				).CDF.Range,
			)
		})
	}
}

func TestIOBlockPropRatioPreservesLocliBinary64ConversionOrder(t *testing.T) {
	t.Parallel()
	require.Equal(
		t,
		"4503599627370495/4503599627370496",
		ioBlockPropRatio(9007199254740993, 9007199254740994).RatString(),
	)
}

func TestProjectIOBlockPropAnalysisReportHostStatisticsFailClosed(
	t *testing.T,
) {
	t.Parallel()
	tests := map[string]func(*ResourceRecording){
		"canonical duplicate has no valid forger": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			duplicate := producer.Forge.Attempts[0].Candidates[0]
			producer.Forge.Attempts[0].Candidates = append(
				producer.Forge.Attempts[0].Candidates,
				duplicate,
			)
		},
		"header notice precedes local forge": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			candidate := producer.Forge.Attempts[0].Candidates[0]
			producer.NativeDiffusion = &NativeDiffusionAnalysis{
				Notices: []NativeHeaderNotice{{
					Hash: candidate.Hash,
					Observation: experiment.NativeObservation{
						Source:   candidate.Observation.Source,
						Sequence: candidate.Observation.Sequence - 1,
					},
				}},
			}
		},
		"header notice has incomparable source": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			candidate := producer.Forge.Attempts[0].Candidates[0]
			producer.NativeDiffusion = &NativeDiffusionAnalysis{
				Notices: []NativeHeaderNotice{{
					Hash: candidate.Hash,
					Observation: experiment.NativeObservation{
						Source:   "other-source",
						Sequence: 1,
					},
				}},
			}
		},
		"local forge is fetched": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			candidate := producer.Forge.Attempts[0].Candidates[0]
			point := ReferencePoint{Hash: candidate.Hash, Slot: candidate.Slot}
			producer.NativeDiffusion = &NativeDiffusionAnalysis{
				Fetches: []NativeFetchLifecycle{{Point: &point}},
			}
		},
		"reference header notice precedes local forge": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			ioBlockPropUseReferenceForgeForTest(t, recording)
			for i := range producer.ReferenceForge.Attempts {
				producer.ReferenceForge.Attempts[i].Candidate.Observation.Sequence = uint64(
					i + 10,
				)
			}
			candidate := producer.ReferenceForge.Attempts[0].Candidate
			producer.ReferenceHeaderNotices = []ReferenceHeaderNotice{{
				Point: ReferencePoint{
					Hash: candidate.Hash,
					Slot: producer.ReferenceForge.Attempts[0].Slot,
				},
				Observation: ReferenceObservation{
					Source:     candidate.Observation.Source,
					Generation: candidate.Observation.Generation,
					Sequence:   candidate.Observation.Sequence - 1,
				},
			}}
		},
		"reference local forge is requested": func(recording *ResourceRecording) {
			producer := &recording.Nodes[0]
			ioBlockPropUseReferenceForgeForTest(t, recording)
			for i := range producer.ReferenceForge.Attempts {
				producer.ReferenceForge.Attempts[i].Candidate.Observation.Sequence = uint64(
					i + 10,
				)
			}
			producer.ReferenceFetchRequests = []ReferenceFetchRequest{{
				Head: producer.ReferenceForge.Attempts[0].Candidate.Hash,
			}}
		},
		"missing producer forge graph": func(recording *ResourceRecording) {
			recording.Nodes[0].Forge = nil
		},
		"missing producer transport graph": func(recording *ResourceRecording) {
			recording.Nodes[0].NativeTransport = nil
		},
		"missing producer diffusion graph": func(recording *ResourceRecording) {
			recording.Nodes[0].NativeDiffusion = nil
		},
		"incomplete native request identity": func(recording *ResourceRecording) {
			recording.Nodes[0].NativeTransport.Requests = []NativeRequestWrite{{}}
		},
		"unknown eligible role": func(recording *ResourceRecording) {
			recording.Nodes[1].Role = "unknown"
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropHostRecordingForTest(t)
			mutate(recording)
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false),
				recording,
			)
			require.NoError(t, err)
			for _, path := range []string{
				"/cdfBlocksPerHost",
				"/cdfBlocksFilteredRatio",
				"/cdfBlocksChainedRatio",
			} {
				field := ioProjectionFieldForTest(t, projected, path)
				require.False(t, field.Available, path)
				require.NotEmpty(t, field.Unavailable, path)
			}
		})
	}
}

func TestProjectIOBlockPropAnalysisReportExcludesForkAndFinalTip(t *testing.T) {
	t.Parallel()
	recording := ioBlockPropRecordingForTest(t)
	fork := ioBlockPropPointForTest(ioBlockPropHashD, 15)
	tip := recording.Nodes[0].SelectedChain.FinalCanonical[2]
	recording.Nodes[0].Forge.Attempts[0].Candidates = append(
		recording.Nodes[0].Forge.Attempts[0].Candidates,
		ioBlockPropNativeCandidateForTest(fork, 100, 900),
		ioBlockPropNativeCandidateForTest(tip, 200, 900),
	)
	recording.IOChainFilters.Blocks.Accepted = append(
		recording.IOChainFilters.Blocks.Accepted,
		ioBlockPropDecisionForTest(t, fork, 900, nil),
		ioBlockPropDecisionForTest(t, tip, 900, nil),
	)

	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		recording,
	)
	require.NoError(t, err)
	require.Len(t, projected.Fields, 33)
	require.Len(t, projected.Report.Metrics, 3)
	blockSizeMetric := ioBlockPropMetricForTest(t, projected, "/cdfBlockSize")
	require.Equal(t, uint64(2), blockSizeMetric.CDF.Size)
	require.Equal(t, [2]string{"118", "228"}, blockSizeMetric.CDF.Range)
	require.Equal(
		t,
		uint64(2),
		ioBlockPropMetricForTest(t, projected, "/cdfHeightBattle").CDF.Size,
	)
	blockSize := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
	require.True(t, blockSize.Available)
	require.Empty(t, blockSize.Unavailable)
	propagation := ioProjectionFieldForTest(
		t,
		projected,
		"/cdfPeerNoticeFirst",
	)
	require.Contains(t, propagation.Unavailable, "censored")

	encoded, err := EncodeIOBlockPropAnalysisReport(projected.Report)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"cdfBlockSize"`)
	require.Contains(t, string(encoded), `"cdfHeightBattle"`)
	require.Contains(t, string(encoded), `"cdfSlotBattle"`)
}

func TestProjectIOBlockPropAnalysisReportNativeAndReferenceSizesMatch(t *testing.T) {
	t.Parallel()
	native := ioBlockPropRecordingForTest(t)
	referenceRecording := ioBlockPropRecordingForTest(t)
	a := referenceRecording.Nodes[0].SelectedChain.FinalCanonical[0]
	b := referenceRecording.Nodes[0].SelectedChain.FinalCanonical[1]
	referenceRecording.Nodes[0].Forge = nil
	referenceRecording.Nodes[0].Implementation = "reference"
	referenceRecording.Nodes[0].ReferenceForge = &ReferenceForgeAnalysis{
		Attempts: []ReferenceForgeAttempt{
			ioBlockPropReferenceAttemptForTest(a, 118),
			ioBlockPropReferenceAttemptForTest(b, 228),
		},
	}
	reference := ioBlockPropReferenceForTest(t, false)
	nativeProjected, err := ProjectIOBlockPropAnalysisReport(reference, native)
	require.NoError(t, err)
	referenceProjected, err := ProjectIOBlockPropAnalysisReport(reference, referenceRecording)
	require.NoError(t, err)
	require.Equal(t, nativeProjected.Report.Metrics, referenceProjected.Report.Metrics)
}

func TestProjectIOBlockPropAnalysisReportLocliIntSizeBoundary(t *testing.T) {
	t.Parallel()
	maxLocliInt := uint64(math.MaxInt64)
	tests := map[string]struct {
		reference bool
		size      uint64
		available bool
	}{
		"native maximum":          {size: maxLocliInt, available: true},
		"native above maximum":    {size: maxLocliInt + 1},
		"reference maximum":       {reference: true, size: maxLocliInt, available: true},
		"reference above maximum": {reference: true, size: maxLocliInt + 1},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropRecordingForTest(t)
			point := recording.Nodes[0].SelectedChain.FinalCanonical[0]
			if test.reference {
				recording.Nodes[0].Forge = nil
				recording.Nodes[0].Implementation = "reference"
				recording.Nodes[0].ReferenceForge = &ReferenceForgeAnalysis{
					Attempts: []ReferenceForgeAttempt{
						ioBlockPropReferenceAttemptForTest(point, test.size),
						ioBlockPropReferenceAttemptForTest(
							recording.Nodes[0].SelectedChain.FinalCanonical[1],
							228,
						),
					},
				}
			} else {
				candidate := &recording.Nodes[0].Forge.Attempts[0].Candidates[0]
				candidate.Observation.Attributes["block.header_size"] =
					json.RawMessage(`"` + fmt.Sprint(test.size-8) + `"`)
				candidate.Observation.Attributes["block.body_size"] =
					json.RawMessage(`"0"`)
			}

			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			field := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
			require.Equal(t, test.available, field.Available)
			if test.available {
				require.Len(t, projected.Report.Metrics, 3)
				require.Equal(
					t,
					fmt.Sprint(maxLocliInt),
					ioBlockPropMetricForTest(
						t,
						projected,
						"/cdfBlockSize",
					).CDF.Range[1],
				)
			} else {
				require.Len(t, projected.Report.Metrics, 2)
				require.Contains(t, field.Unavailable, "locli Int range")
			}
		})
	}
}

func TestProjectIOBlockPropAnalysisReportRejectsOversizedSizeFilter(
	t *testing.T,
) {
	t.Parallel()
	maxLocliInt := uint64(math.MaxInt64)
	tests := map[string]IOChainFilter{
		"maximum accepted": {
			Kind:  IOFilterBlockSizeLEq,
			Value: maxLocliInt,
		},
		"greater-than-or-equal above maximum": {
			Kind:  IOFilterBlockSizeGEq,
			Value: maxLocliInt + 1,
		},
		"less-than-or-equal above maximum": {
			Kind:  IOFilterBlockSizeLEq,
			Value: maxLocliInt + 1,
		},
	}
	for name, filter := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropRecordingForTest(t)
			recording.IOChainFilters.Filters = []IOChainFilter{filter}
			recording.IOChainFilters.Blocks = IOBlockFilterResult{}
			for i, point := range recording.Nodes[0].SelectedChain.FinalCanonical[:2] {
				decision := ioBlockPropDecisionForTest(
					t,
					point,
					uint64((i+1)*100),
					[]IOChainFilter{filter},
				)
				if decision.Accepted {
					recording.IOChainFilters.Blocks.Accepted = append(
						recording.IOChainFilters.Blocks.Accepted,
						decision,
					)
				} else {
					recording.IOChainFilters.Blocks.Excluded = append(
						recording.IOChainFilters.Blocks.Excluded,
						decision,
					)
				}
			}

			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			field := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
			if filter.Value == maxLocliInt {
				require.True(t, field.Available)
				require.Len(t, projected.Report.Metrics, 3)
			} else {
				require.False(t, field.Available)
				require.Len(t, projected.Report.Metrics, 2)
				require.Contains(t, field.Unavailable, "filter threshold")
			}
		})
	}
}

func TestProjectIOBlockPropAnalysisReportReappliesWholeBlockThreshold(t *testing.T) {
	t.Parallel()
	tests := map[string]IOChainFilter{
		"size":     {Kind: IOFilterBlockSizeGEq, Value: 110},
		"fullness": {Kind: IOFilterByteFullnessGEq, Fraction: 0.11},
	}
	for name, filter := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropRecordingForTest(t)
			recording.IOChainFilters.Filters = []IOChainFilter{filter}
			recording.IOChainFilters.Blocks.Accepted = nil
			for i, point := range recording.Nodes[0].SelectedChain.FinalCanonical[:2] {
				decision := ioBlockPropDecisionForTest(t, point, uint64((i+1)*100), []IOChainFilter{filter})
				if decision.Accepted {
					recording.IOChainFilters.Blocks.Accepted = append(recording.IOChainFilters.Blocks.Accepted, decision)
				} else {
					recording.IOChainFilters.Blocks.Excluded = append(recording.IOChainFilters.Blocks.Excluded, decision)
				}
			}
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			blockSize := ioBlockPropMetricForTest(t, projected, "/cdfBlockSize")
			require.Equal(t, uint64(2), blockSize.CDF.Size)
			require.Equal(t, [2]string{"118", "228"}, blockSize.CDF.Range)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportPreservesUnavailableOnEvidenceGap(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*ResourceRecording){
		"divergent paths": func(recording *ResourceRecording) {
			other := recording.Nodes[0]
			other.Name = "other"
			other.SelectedChain = &SelectedChainRecording{FinalCanonical: slices.Clone(other.SelectedChain.FinalCanonical)}
			other.SelectedChain.FinalCanonical[1] = ioBlockPropPointForTest(ioBlockPropHashD, 20)
			other.Forge = nil
			recording.Nodes = append(recording.Nodes, other)
		},
		"missing size": func(recording *ResourceRecording) {
			recording.Nodes[0].Forge.Attempts[0].Candidates = recording.Nodes[0].Forge.Attempts[0].Candidates[1:]
		},
		"custom builder only": func(recording *ResourceRecording) {
			attrs := recording.Nodes[0].Forge.Attempts[0].Candidates[0].Observation.Attributes
			delete(attrs, "block.header_size")
			delete(attrs, "block.body_size")
			attrs["block.size"] = json.RawMessage(`"118"`)
		},
		"uint64 overflow": func(recording *ResourceRecording) {
			candidate := &recording.Nodes[0].Forge.Attempts[0].Candidates[0]
			candidate.Observation.Attributes["block.header_size"] = json.RawMessage(`"18446744073709551615"`)
		},
		"duplicate": func(recording *ResourceRecording) {
			candidate := recording.Nodes[0].Forge.Attempts[0].Candidates[0]
			recording.Nodes[0].Forge.Attempts[0].Candidates = append(recording.Nodes[0].Forge.Attempts[0].Candidates, candidate)
		},
		"conflicting": func(recording *ResourceRecording) {
			candidate := recording.Nodes[0].Forge.Attempts[0].Candidates[0]
			candidate.Observation.Attributes = maps.Clone(candidate.Observation.Attributes)
			candidate.Observation.Attributes["block.body_size"] = json.RawMessage(`"101"`)
			recording.Nodes[0].Forge.Attempts[0].Candidates = append(recording.Nodes[0].Forge.Attempts[0].Candidates, candidate)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording := ioBlockPropRecordingForTest(t)
			mutate(recording)
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, false), recording,
			)
			require.NoError(t, err)
			field := ioProjectionFieldForTest(t, projected, "/cdfBlockSize")
			require.False(t, field.Available)
			require.NotEmpty(t, field.Unavailable)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportPreservesReferenceCDFShape(t *testing.T) {
	t.Parallel()
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprintf("nested=%t", nested), func(t *testing.T) {
			t.Parallel()
			projected, err := ProjectIOBlockPropAnalysisReport(
				ioBlockPropReferenceForTest(t, nested),
				ioBlockPropHostRecordingForTest(t),
			)
			require.NoError(t, err)
			require.Len(t, projected.Report.Metrics, 6)
			for _, metric := range projected.Report.Metrics {
				cdf := metric.CDF
				if nested {
					require.Nil(t, cdf.Average.Number)
					require.NotNil(t, cdf.Average.CDF)
					require.NotNil(t, cdf.Samples[0].Value.CDF)
				} else {
					require.NotNil(t, cdf.Average.Number)
					require.Nil(t, cdf.Average.CDF)
				}
			}
		})
	}
}

func TestEncodeIOBlockPropAnalysisReportRejectsOtherMetric(t *testing.T) {
	t.Parallel()
	projected, err := ProjectIOBlockPropAnalysisReport(
		ioBlockPropReferenceForTest(t, false),
		ioBlockPropRecordingForTest(t),
	)
	require.NoError(t, err)
	projected.Report.Metrics[0].Path = "/cdfPeerFetch"

	_, err = EncodeIOBlockPropAnalysisReport(projected.Report)
	require.ErrorContains(t, err, "unsupported")
}

func TestDecodeIOStockAnalysisReportRejectsInvalidBlockPropContract(
	t *testing.T,
) {
	t.Parallel()
	valid := ioBlockPropReferenceFixture(t)
	var root map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(valid, &root))

	missingPath := func() []byte {
		copyRoot := make(map[string]json.RawMessage, len(root))
		require.NoError(t, json.Unmarshal(valid, &copyRoot))
		delete(copyRoot, "cdfPeerSend")
		raw, err := json.Marshal(copyRoot)
		require.NoError(t, err)
		return raw
	}
	tests := map[string][]byte{
		"missing path": missingPath(),
		"both report kinds": []byte(`{
          "mpVersion":{"gitRev":"revision","version":"3.0"},
          "bpVersion":{"gitRev":"revision","version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"missing revision": []byte(`{
          "bpVersion":{"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"empty version": []byte(`{
          "bpVersion":{"gitRev":"revision","version":""},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"non-string revision": []byte(`{
          "bpVersion":{"gitRev":1,"version":"3.0"},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
		"unknown version field": []byte(`{
          "bpVersion":{"gitRev":"revision","version":"3.0","other":true},
          "cdfMetric":` + ioScalarCDFFixture + `}`),
	}
	for name, raw := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeIOStockAnalysisReport(raw)
			require.Error(t, err)
		})
	}
}

func TestProjectIOBlockPropAnalysisReportRejectsDuplicatePaths(t *testing.T) {
	t.Parallel()
	reference, err := DecodeIOStockAnalysisReport(ioBlockPropReferenceFixture(t))
	require.NoError(t, err)
	reference.Metrics[1].Path = reference.Metrics[0].Path

	_, err = ProjectIOBlockPropAnalysisReport(reference, nil)
	require.ErrorContains(t, err, "duplicate metric path")
}

func TestIOBlockPropCanonicalPathRejectsNoEligibleNodes(t *testing.T) {
	t.Parallel()
	recording := ioBlockPropRecordingForTest(t)
	recording.Nodes[0].Eligible = false

	path, unavailable := ioBlockPropCanonicalPath(recording)
	require.Nil(t, path)
	require.Equal(t, "resource recording has no eligible nodes", unavailable)
}

func TestBuildIOAnalysisArtifactDiscriminatesBlockProp(t *testing.T) {
	t.Parallel()
	directory := t.TempDir()
	path := filepath.Join(directory, "blockprop.json")
	require.NoError(t, os.WriteFile(path, ioBlockPropReferenceFixture(t), 0o600))
	digest, err := experiment.FileSHA256(path)
	require.NoError(t, err)
	plan := experiment.IOAnalysisPlan{
		SourceRevision:        experiment.IOProfileSourceRevision,
		ReferenceReport:       path,
		ReferenceReportSHA256: digest,
	}

	artifact, err := buildIOAnalysisArtifact(plan, ioBlockPropHostRecordingForTest(t))
	require.NoError(t, err)
	require.Equal(t, IOReportKindBlockPropagation, artifact.ReportKind)
	require.Equal(t, IOReportKindBlockPropagation, artifact.Reference.Kind)
	require.Len(t, artifact.Projected.Report.Metrics, 6)
	require.Contains(t, string(artifact.ProjectedReport), `"cdfBlockSize"`)
	require.Contains(
		t,
		string(artifact.ProjectedReport),
		`"cdfBlocksChainedRatio"`,
	)
	require.Contains(
		t,
		string(artifact.ProjectedReport),
		`"cdfBlocksFilteredRatio"`,
	)
	require.Contains(t, string(artifact.ProjectedReport), `"cdfBlocksPerHost"`)
	require.Contains(t, string(artifact.ProjectedReport), `"cdfHeightBattle"`)
	require.Contains(t, string(artifact.ProjectedReport), `"cdfSlotBattle"`)
}
