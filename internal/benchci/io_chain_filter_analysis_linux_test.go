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

func TestValidateIOChainFilterObserverCapacity(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		filters   string
		processes int
		want      string
	}{
		"impossible adoption threshold": {
			filters:   `[{"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":9}}]`,
			processes: 1,
			want:      "threshold 9 exceeds 0 possible non-forging observers",
		},
		"capacity includes every non-forger": {
			filters:   `[{"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":2}}]`,
			processes: 3,
		},
		"zero threshold": {
			filters:   `[{"tag":"CBlock","contents":{"tag":"BMinimumAdoptions","contents":0}}]`,
			processes: 1,
		},
		"other filters": {
			filters:   `[{"tag":"CBlock","contents":{"tag":"BSizeGEq","contents":1}}]`,
			processes: 1,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			profile := ioChainFilterProfile(t, test.filters)
			err := ValidateIOChainFilterObserverCapacity(
				profile.Inputs["filters"],
				test.processes,
			)
			if test.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestValidateIOChainFilterObserverCapacityRetainsInputAttestation(
	t *testing.T,
) {
	t.Parallel()

	input := experiment.IOProfileInput{
		Disposition: "not-applicable",
		Reason:      "profile declares no chain filters",
	}
	require.NoError(t, ValidateIOChainFilterObserverCapacity(input, 1))
	input.Reason = ""
	require.ErrorContains(
		t,
		ValidateIOChainFilterObserverCapacity(input, 1),
		"lacks an explicit reason",
	)

	profile := ioChainFilterProfile(t, `[]`)
	input = profile.Inputs["filters"]
	input.SHA256 = strings.Repeat("0", 64)
	require.ErrorContains(
		t,
		ValidateIOChainFilterObserverCapacity(input, 1),
		"digest mismatch",
	)
	require.ErrorContains(
		t,
		ValidateIOChainFilterObserverCapacity(profile.Inputs["filters"], 0),
		"require an eligible measured process",
	)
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
	if len(result.Observers[0].Population.Accepted) != 1 ||
		len(result.Observers[0].Population.Excluded) != 0 {
		t.Fatalf(
			"observer chain delta classification = %d accepted, %d excluded; want 1 accepted, 0 excluded",
			len(result.Observers[0].Population.Accepted),
			len(result.Observers[0].Population.Excluded),
		)
	}
	require.Equal(
		t,
		"observer",
		result.Observers[0].Population.Accepted[0].Observer.ID,
	)
	require.True(
		t,
		result.Observers[0].Population.Accepted[0].Observer.
			ObservationComplete,
	)
	require.True(
		t,
		result.Observers[0].Population.Accepted[0].Observer.Adopted,
	)
	require.True(
		t,
		result.Observers[0].Population.Accepted[0].Observer.ChainDeltaKnown,
	)
	require.EqualValues(
		t,
		1,
		result.Observers[0].Population.Accepted[0].Observer.ChainDelta,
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

func TestIORecordedBlockRowsRetainIncompleteAdoptedObserver(t *testing.T) {
	t.Parallel()

	recording := ioChainFilterRecording()
	recording.Nodes[1].NativeDiffusion.Fetches[0].RequestSequence = nil
	rows, err := ioRecordedBlockRows(&recording, ioProfileGeometry{
		EpochLength:            10,
		SecurityParam:          2,
		ActiveSlotsCoefficient: 0.5,
		MaxBlockBodySize:       100,
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Observers, 1)
	require.False(t, rows[0].Observers[0].ObservationComplete)
	require.True(t, rows[0].Observers[0].Adopted)

	result, err := ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 1}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
	require.Equal(
		t,
		"adopted_observers=0 is less than 1",
		result.Excluded[0].Decisions[0].Reason,
	)
}

func TestIORecordedObserverCountsFetchBeforeRequestWithTimingError(
	t *testing.T,
) {
	t.Parallel()

	recording := ioChainFilterRecording()
	fetch := &recording.Nodes[1].NativeDiffusion.Fetches[0]
	fetch.NoticeSequences = []uint64{10}
	fetch.BodySequence = 20
	fetch.RequestSequence = ioUint64(30)
	recording.Nodes[1].NativeBlocks.AppliedBatches[0].
		Publication.Observation.Sequence = 40
	rows, err := ioRecordedBlockRows(&recording, ioFilterGeometry())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Observers, 1)
	observer := rows[0].Observers[0]
	require.True(t, observer.ObservationComplete)
	require.True(t, observer.Adopted)
	require.Contains(
		t,
		observer.CriticalErrors,
		"observer fetch precedes request",
	)

	filtered, err := ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 1}},
	)
	require.NoError(t, err)
	require.Len(t, filtered.Accepted, 1)
	population := ClassifyIOBlockObservers(rows[0].Observers)
	require.Empty(t, population.Accepted)
	require.Len(t, population.Excluded, 1)
	require.Contains(
		t,
		population.Excluded[0].Reasons,
		"critical observation errors are present",
	)
}

func TestIORecordedObserverCountsAdoptionBeforeFetchWithTimingError(
	t *testing.T,
) {
	t.Parallel()

	recording := ioChainFilterRecording()
	fetch := &recording.Nodes[1].NativeDiffusion.Fetches[0]
	fetch.NoticeSequences = []uint64{10}
	fetch.RequestSequence = ioUint64(20)
	fetch.BodySequence = 40
	recording.Nodes[1].NativeBlocks.AppliedBatches[0].
		Publication.Observation.Sequence = 30
	rows, err := ioRecordedBlockRows(&recording, ioFilterGeometry())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Observers, 1)
	observer := rows[0].Observers[0]
	require.True(t, observer.ObservationComplete)
	require.True(t, observer.Adopted)
	require.Contains(
		t,
		observer.CriticalErrors,
		"observer adoption precedes fetch",
	)

	filtered, err := ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 1}},
	)
	require.NoError(t, err)
	require.Len(t, filtered.Accepted, 1)
	population := ClassifyIOBlockObservers(rows[0].Observers)
	require.Empty(t, population.Accepted)
	require.Len(t, population.Excluded, 1)
	require.Contains(
		t,
		population.Excluded[0].Reasons,
		"critical observation errors are present",
	)
}

func TestIORecordedObserverCannotRecoverFromRequestBeforeNotice(t *testing.T) {
	t.Parallel()

	recording := ioChainFilterRecording()
	first := &recording.Nodes[1].NativeDiffusion.Fetches[0]
	first.NoticeSequences = []uint64{10}
	first.RequestSequence = ioUint64(5)
	first.BodySequence = 30
	second := *first
	second.RequestSequence = ioUint64(20)
	second.BodySequence = 31
	recording.Nodes[1].NativeDiffusion.Fetches = append(
		recording.Nodes[1].NativeDiffusion.Fetches,
		second,
	)
	recording.Nodes[1].NativeBlocks.AppliedBatches[0].
		Publication.Observation.Sequence = 40
	rows, err := ioRecordedBlockRows(&recording, ioFilterGeometry())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Observers, 1)
	observer := rows[0].Observers[0]
	require.False(t, observer.ObservationComplete)
	require.False(t, observer.Adopted)

	_, err = ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 1}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
}

func TestIORecordedCompleteObserverRequiresAdoptionForTiming(t *testing.T) {
	t.Parallel()

	recording := ioChainFilterRecording()
	recording.Nodes[1].NativeBlocks.AppliedBatches = nil
	rows, err := ioRecordedBlockRows(&recording, ioFilterGeometry())
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Observers, 1)
	observer := rows[0].Observers[0]
	require.True(t, observer.ObservationComplete)
	require.False(t, observer.Adopted)
	require.Contains(
		t,
		observer.CriticalErrors,
		"missing recorded observer adoption",
	)

	_, err = ApplyIOBlockFilters(
		rows,
		[]IOChainFilter{{Kind: IOFilterMinimumAdoptions, Value: 1}},
	)
	require.ErrorIs(t, err, ErrIOEmptyBlockPopulation)
	population := ClassifyIOBlockObservers(rows[0].Observers)
	require.Empty(t, population.Accepted)
	require.Len(t, population.Excluded, 1)
	require.Contains(
		t,
		population.Excluded[0].Reasons,
		"observer adoption is missing",
	)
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

func TestIORecordedReferenceObserverRequiresCompletePhases(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	node := ioReferenceObserverNode(hash)
	observation, err := ioRecordedReferenceObserver(node, hash)
	require.NoError(t, err)
	require.True(t, observation.Complete)
	require.True(t, observation.Adopted)

	node.ReferenceFetchRequests[0].Head = strings.Repeat("cd", 32)
	observation, err = ioRecordedReferenceObserver(node, hash)
	require.NoError(t, err)
	require.False(t, observation.Complete)
	require.True(t, observation.Adopted)

	node = ioReferenceObserverNode(hash)
	node.ReferencePublications = nil
	observation, err = ioRecordedReferenceObserver(node, hash)
	require.NoError(t, err)
	require.True(t, observation.Complete)
	require.False(t, observation.Adopted)
}

func TestIORecordedReferenceObserverUsesOnlyExactTipAdoption(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	other := strings.Repeat("cd", 32)
	tests := map[string]func(*ReferencePublication){
		"selected suffix member": func(publication *ReferencePublication) {
			publication.Tip.Hash = other
			publication.Members = []ReferenceSelectedHeader{{
				Point: ReferencePoint{Hash: hash, Slot: 20},
			}}
		},
		"switched to a fork": func(publication *ReferencePublication) {
			publication.Fork = true
			publication.Observation.Namespace =
				"ChainDB.AddBlockEvent.SwitchedToAFork"
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node := ioReferenceObserverNode(hash)
			mutate(&node.ReferencePublications[0])
			observation, err := ioRecordedReferenceObserver(node, hash)
			require.NoError(t, err)
			require.True(t, observation.Complete)
			require.False(t, observation.Adopted)
		})
	}
}

func TestIORecordedReferenceObserverClassifiesExactAdoptionDelta(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	tests := map[string]struct {
		configure    func(*NodeResources)
		wantDelta    int64
		wantAccepted bool
	}{
		"unitary": {
			configure: func(node *NodeResources) {
				node.ReferencePublications[0].Observation.Fields =
					map[string]json.RawMessage{
						"chainLengthDelta": json.RawMessage(`1`),
					}
			},
			wantDelta:    1,
			wantAccepted: true,
		},
		"non-unitary": {
			configure: func(node *NodeResources) {
				node.ReferencePublications[0].Observation.Fields =
					map[string]json.RawMessage{
						"chainLengthDelta": json.RawMessage(`2`),
					}
			},
			wantDelta: 2,
		},
		"absent defaults to one": {
			configure:    func(*NodeResources) {},
			wantDelta:    1,
			wantAccepted: true,
		},
		"null defaults to one": {
			configure: func(node *NodeResources) {
				node.ReferencePublications[0].Observation.Fields =
					map[string]json.RawMessage{
						"chainLengthDelta": json.RawMessage(`null`),
					}
			},
			wantDelta:    1,
			wantAccepted: true,
		},
		"later adoption cannot replace first": {
			configure: func(node *NodeResources) {
				first := node.ReferencePublications[0]
				first.Observation.Fields = map[string]json.RawMessage{
					"chainLengthDelta": json.RawMessage(`1`),
				}
				later := first
				later.Observation.Sequence++
				later.Observation.Fields = map[string]json.RawMessage{
					"chainLengthDelta": json.RawMessage(`2`),
				}
				node.ReferencePublications = []ReferencePublication{later, first}
			},
			wantDelta:    1,
			wantAccepted: true,
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node := ioReferenceObserverNode(hash)
			test.configure(&node)
			observation, err := ioRecordedReferenceObserver(node, hash)
			require.NoError(t, err)
			require.True(t, observation.Complete)
			require.True(t, observation.Adopted)
			require.True(t, observation.ChainDeltaKnown)
			require.Equal(t, test.wantDelta, observation.ChainDelta)

			population := ClassifyIOBlockObservers([]IOBlockObserver{{
				ID:                  node.Name,
				ObservationComplete: observation.Complete,
				Adopted:             observation.Adopted,
				ChainDeltaKnown:     observation.ChainDeltaKnown,
				ChainDelta:          observation.ChainDelta,
				CriticalErrors:      observation.CriticalErrors,
			}})
			if test.wantAccepted {
				require.Len(t, population.Accepted, 1)
				require.Empty(t, population.Excluded)
				return
			}
			require.Empty(t, population.Accepted)
			require.Len(t, population.Excluded, 1)
			require.Contains(
				t,
				population.Excluded[0].Reasons,
				"observer_chain_delta=2, want 1",
			)
		})
	}
}

func TestIORecordedReferenceObserverSelectsCompleteGenerationAdoption(
	t *testing.T,
) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	node := ioReferenceObserverNode(hash)
	first := &node.ReferencePublications[0]
	first.Observation.Fields = map[string]json.RawMessage{
		"chainLengthDelta": json.RawMessage(`2`),
	}
	second := *first
	second.Observation.Generation = 2
	second.Observation.Fields = map[string]json.RawMessage{
		"chainLengthDelta": json.RawMessage(`1`),
	}
	node.ReferencePublications = append(node.ReferencePublications, second)
	node.ReferenceHeaderNotices[0].Observation.Generation = 2
	node.ReferenceFetchRequests[0].Observation.Generation = 2
	node.ReferenceFetchTimings[0].Observation.Generation = 2

	observation, err := ioRecordedReferenceObserver(node, hash)
	require.NoError(t, err)
	require.True(t, observation.Complete)
	require.True(t, observation.Adopted)
	require.True(t, observation.ChainDeltaKnown)
	require.EqualValues(t, 1, observation.ChainDelta)
}

func TestIORecordedReferenceObserverRejectsMalformedAdoptionDelta(
	t *testing.T,
) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	node := ioReferenceObserverNode(hash)
	node.ReferencePublications[0].Observation.Fields =
		map[string]json.RawMessage{
			"chainLengthDelta": json.RawMessage(`1.5`),
		}
	_, err := ioRecordedObserver([]NodeResources{node}, node.Name, hash)
	require.ErrorContains(t, err, "chainLengthDelta is not an integer")
}

func TestIORecordedNativeObserverUsesBoundBatchMemberCount(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	tests := map[string]struct {
		configure      func(*NodeResources)
		wantAdopted    bool
		wantDeltaKnown bool
		wantDelta      int64
		wantAccepted   bool
	}{
		"one member": {
			configure:      func(*NodeResources) {},
			wantAdopted:    true,
			wantDeltaKnown: true,
			wantDelta:      1,
			wantAccepted:   true,
		},
		"two members": {
			configure: func(node *NodeResources) {
				batch := &node.NativeBlocks.AppliedBatches[0]
				batch.Members = append(batch.Members, NativeBlockStage{})
			},
			wantAdopted:    true,
			wantDeltaKnown: true,
			wantDelta:      2,
		},
		"adoption without member evidence": {
			configure: func(node *NodeResources) {
				node.NativeBlocks.AppliedBatches[0].Members = nil
			},
			wantAdopted: true,
		},
		"missing batch": {
			configure: func(node *NodeResources) {
				node.NativeBlocks.AppliedBatches = nil
			},
		},
		"unbound batch": {
			configure: func(node *NodeResources) {
				node.NativeBlocks.AppliedBatches[0].Publication = nil
			},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			node := ioNativeObserverNode(hash)
			test.configure(&node)
			observation := ioRecordedNativeObserver(node, hash)
			require.True(t, observation.Complete)
			require.Equal(t, test.wantAdopted, observation.Adopted)
			require.Equal(
				t,
				test.wantDeltaKnown,
				observation.ChainDeltaKnown,
			)
			require.Equal(t, test.wantDelta, observation.ChainDelta)

			population := ClassifyIOBlockObservers([]IOBlockObserver{{
				ID:                  node.Name,
				ObservationComplete: observation.Complete,
				Adopted:             observation.Adopted,
				ChainDeltaKnown:     observation.ChainDeltaKnown,
				ChainDelta:          observation.ChainDelta,
			}})
			if test.wantAccepted {
				require.Len(t, population.Accepted, 1)
				require.Empty(t, population.Excluded)
				return
			}
			require.Empty(t, population.Accepted)
			require.Len(t, population.Excluded, 1)
		})
	}
}

func TestIORecordedObserverRejectsPreNoticePhases(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	reference := ioReferenceObserverNode(hash)
	reference.ReferenceFetchRequests[0].Observation.Sequence = 5
	laterRequest := reference.ReferenceFetchRequests[0]
	laterRequest.Observation.Sequence = 20
	reference.ReferenceFetchRequests = append(
		reference.ReferenceFetchRequests,
		laterRequest,
	)
	reference.ReferenceFetchTimings[0].Observation.Sequence = 30
	reference.ReferencePublications[0].Observation.Sequence = 40
	observation, err := ioRecordedReferenceObserver(reference, hash)
	require.NoError(t, err)
	require.False(t, observation.Complete)
	require.False(t, observation.Adopted)

	native := ioNativeObserverNode(hash)
	*native.NativeDiffusion.Fetches[0].RequestSequence = 5
	native.NativeDiffusion.Fetches[0].BodySequence = 30
	laterFetch := native.NativeDiffusion.Fetches[0]
	laterFetch.RequestSequence = ioUint64(20)
	laterFetch.BodySequence = 31
	native.NativeDiffusion.Fetches = append(
		native.NativeDiffusion.Fetches,
		laterFetch,
	)
	native.NativeBlocks.AppliedBatches[0].Publication.Observation.Sequence = 40
	observation = ioRecordedNativeObserver(native, hash)
	require.False(t, observation.Complete)
	require.False(t, observation.Adopted)
}

func TestIORecordedReferenceObserverAllowsFetchBeforeRequest(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	node := ioReferenceObserverNode(hash)
	node.ReferenceFetchTimings[0].Observation.Sequence = 20
	node.ReferenceFetchRequests[0].Observation.Sequence = 30
	observation, err := ioRecordedReferenceObserver(node, hash)
	require.NoError(t, err)
	require.True(t, observation.Complete)
	require.True(t, observation.Adopted)
	require.Contains(
		t,
		observation.CriticalErrors,
		"observer fetch precedes request",
	)
}

func TestIORecordedNativeObserverIgnoresNonTipBatchMember(t *testing.T) {
	t.Parallel()

	hash := strings.Repeat("ab", 32)
	node := ioNativeObserverNode(hash)
	node.NativeBlocks.AppliedBatches[0].Publication.NewTip.Hash =
		strings.Repeat("cd", 32)
	node.NativeBlocks.AppliedBatches[0].Members = []NativeBlockStage{{
		Observation: experiment.NativeObservation{
			Name:       "block.applied",
			Source:     node.Name,
			Sequence:   35,
			Attributes: map[string]json.RawMessage{"block.hash": json.RawMessage(`"` + hash + `"`)},
		},
	}}
	observation := ioRecordedNativeObserver(node, hash)
	require.True(t, observation.Complete)
	require.False(t, observation.Adopted)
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
	relocated, relocate, err := verifiedResourceInputs(
		resourcePlanProcesses(&plan),
		relocatedRoot,
	)
	require.NoError(t, err)
	resolved, relocated, err := relocatedIOProfile(
		profile,
		relocated,
		relocate,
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

func TestAttachIOChainFilterAnalysisFiltersRecordedDistributions(t *testing.T) {
	t.Parallel()

	recording, analysis, generations, acceptedHash, rejectedHash :=
		ioFilteredDistributionFixture(t)
	var unfilteredFirst []FirstReceptionDistribution
	raw, err := json.Marshal(recording.ClusterFirstReceptionDistributions)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &unfilteredFirst))
	var unfilteredPublications []ClusterPublicationDistribution
	raw, err = json.Marshal(recording.ClusterPublicationDistributions)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &unfilteredPublications))
	require.NoError(t, attachIOChainFilterAnalysis(
		&recording,
		analysis,
		generations,
	))
	require.Same(t, analysis, recording.IOChainFilters)
	require.Equal(
		t,
		unfilteredFirst,
		recording.ClusterFirstReceptionDistributions,
	)
	require.Equal(
		t,
		unfilteredPublications,
		recording.ClusterPublicationDistributions,
	)

	require.Len(
		t,
		analysis.FilteredClusterFirstReceptionDistributions,
		2,
	)
	for _, distribution := range analysis.
		FilteredClusterFirstReceptionDistributions {
		require.Equal(t, "fastest_observer_per_block", distribution.Aggregation)
		require.Len(t, distribution.Samples, 1)
		sample := distribution.Samples[0]
		require.Equal(t, acceptedHash, sample.Item)
		require.NotEqual(t, rejectedHash, sample.Item)
		switch distribution.Kind {
		case "first_peer_notice":
			require.Nil(t, sample.LowerNS)
			require.EqualValues(t, 120, *sample.UpperNS)
			require.NotEmpty(t, sample.Unavailable)
		case "first_decoded_fetch":
			require.EqualValues(t, 200, *sample.LowerNS)
			require.EqualValues(t, 220, *sample.UpperNS)
			require.Empty(t, sample.Unavailable)
		default:
			t.Fatalf("unexpected first-reception kind %q", distribution.Kind)
		}
	}

	require.Len(
		t,
		analysis.FilteredClusterPublicationDistributions,
		len(ioAdoptionCentiles()),
	)
	for _, distribution := range analysis.
		FilteredClusterPublicationDistributions {
		require.Len(t, distribution.Samples, 1)
		sample := distribution.Samples[0]
		require.Equal(t, acceptedHash, sample.Value.Item)
		require.Equal(t, []string{"fast", "forger", "slow"}, sample.Population)
		require.Len(t, sample.Members, 3)
		require.Equal(t, "fast", sample.Members[0].Node)
		require.Equal(t, "unknown", sample.Members[0].State)
		require.Equal(t, "forger", sample.Members[1].Node)
		require.Equal(t, "left_censored", sample.Members[1].State)
		require.Equal(t, "slow", sample.Members[2].Node)
		require.Equal(t, "left_censored", sample.Members[2].State)
	}
	raw, err = json.Marshal(analysis)
	require.NoError(t, err)
	var decoded IOChainFilterAnalysis
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, *analysis, decoded)
}

func TestAttachIOChainFilterAnalysisAllowsNoAcceptedObservers(t *testing.T) {
	t.Parallel()

	recording, analysis, generations, acceptedHash, _ :=
		ioFilteredDistributionFixture(t)
	analysis.Observers[0].Population.Excluded = append(
		analysis.Observers[0].Population.Excluded,
		IOObserverDecision{
			Observer: IOBlockObserver{ID: "slow"},
			Accepted: false,
			Reasons:  []string{"observer timing is unavailable"},
		},
	)
	analysis.Observers[0].Population.Accepted = nil
	require.NoError(t, attachIOChainFilterAnalysis(
		&recording,
		analysis,
		generations,
	))
	require.Empty(
		t,
		analysis.FilteredClusterFirstReceptionDistributions,
	)
	require.Len(
		t,
		analysis.FilteredClusterPublicationDistributions,
		len(ioAdoptionCentiles()),
	)
	for _, distribution := range analysis.
		FilteredClusterPublicationDistributions {
		require.Len(t, distribution.Samples, 1)
		require.Equal(t, acceptedHash, distribution.Samples[0].Value.Item)
	}
}

func TestAttachIOChainFilterAnalysisRejectsInconsistentJoins(t *testing.T) {
	t.Parallel()

	tests := map[string]func(
		*ResourceRecording,
		*IOChainFilterAnalysis,
		map[string]uint64,
		string,
	){
		"missing observer population": func(
			_ *ResourceRecording,
			analysis *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			analysis.Observers = analysis.Observers[1:]
		},
		"duplicate accepted block": func(
			_ *ResourceRecording,
			analysis *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			analysis.Blocks.Accepted = append(
				analysis.Blocks.Accepted,
				analysis.Blocks.Accepted[0],
			)
		},
		"missing accepted observer node": func(
			_ *ResourceRecording,
			analysis *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			analysis.Observers[0].Population.Accepted[0].Observer.ID = "missing"
		},
		"missing accepted observer generation": func(
			_ *ResourceRecording,
			_ *IOChainFilterAnalysis,
			generations map[string]uint64,
			_ string,
		) {
			delete(generations, "slow")
		},
		"missing accepted observer timing kind": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			acceptedHash string,
		) {
			rows := recording.Nodes[0].FirstReceptions[:0]
			for _, row := range recording.Nodes[0].FirstReceptions {
				if row.Hash == acceptedHash &&
					row.Kind == "first_decoded_fetch" {
					continue
				}
				rows = append(rows, row)
			}
			recording.Nodes[0].FirstReceptions = rows
		},
		"duplicate accepted observer timing kind": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			acceptedHash string,
		) {
			for _, row := range recording.Nodes[0].FirstReceptions {
				if row.Hash == acceptedHash &&
					row.Kind == "first_peer_notice" {
					recording.Nodes[0].FirstReceptions = append(
						recording.Nodes[0].FirstReceptions,
						row,
					)
					return
				}
			}
		},
		"inconsistent accepted observer identity": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			acceptedHash string,
		) {
			for index := range recording.Nodes[0].FirstReceptions {
				row := &recording.Nodes[0].FirstReceptions[index]
				if row.Hash == acceptedHash &&
					row.Kind == "first_peer_notice" {
					row.Generation = 2
					return
				}
			}
		},
		"accepted observer marked local": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			acceptedHash string,
		) {
			for index := range recording.Nodes[0].FirstReceptions {
				row := &recording.Nodes[0].FirstReceptions[index]
				if row.Hash == acceptedHash {
					row.ExpectedPeerReception = false
				}
			}
		},
		"duplicate observer node": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			recording.Nodes = append(recording.Nodes, recording.Nodes[0])
		},
		"missing accepted publication": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			recording.ClusterPublications = recording.ClusterPublications[1:]
		},
		"duplicate accepted publication": func(
			recording *ResourceRecording,
			_ *IOChainFilterAnalysis,
			_ map[string]uint64,
			_ string,
		) {
			recording.ClusterPublications = append(
				recording.ClusterPublications,
				recording.ClusterPublications[0],
			)
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			recording, analysis, generations, acceptedHash, _ :=
				ioFilteredDistributionFixture(t)
			change(&recording, analysis, generations, acceptedHash)
			require.Error(t, attachIOChainFilterAnalysis(
				&recording,
				analysis,
				generations,
			))
		})
	}
}

func ioFilteredDistributionFixture(
	t *testing.T,
) (
	ResourceRecording,
	*IOChainFilterAnalysis,
	map[string]uint64,
	string,
	string,
) {
	t.Helper()
	acceptedHash := strings.Repeat("a", 64)
	rejectedHash := strings.Repeat("b", 64)
	bound := func(value int64) *int64 {
		return &value
	}
	reception := func(
		node, hash, kind, boundary string,
		lower, upper *int64,
		unavailable string,
	) FirstReception {
		return FirstReception{
			Node: node, Generation: 1, Hash: hash,
			Kind: kind, Boundary: boundary,
			ExpectedPeerReception: true,
			SlotOccurrence: &UTCMembership{
				Location: "inside",
			},
			LowerNS: lower, UpperNS: upper,
			Unavailable: unavailable,
		}
	}
	slow := NodeResources{
		Name: "slow", Eligible: true,
		FirstReceptions: []FirstReception{
			reception(
				"slow",
				acceptedHash,
				"first_peer_notice",
				"native_header_callback",
				nil,
				bound(120),
				"notice lower bound is unavailable",
			),
			reception(
				"slow",
				acceptedHash,
				"first_decoded_fetch",
				"native_consumer_decode",
				bound(200),
				bound(220),
				"",
			),
			reception(
				"slow",
				rejectedHash,
				"first_peer_notice",
				"native_header_callback",
				bound(300),
				bound(320),
				"",
			),
			reception(
				"slow",
				rejectedHash,
				"first_decoded_fetch",
				"native_consumer_decode",
				bound(400),
				bound(420),
				"",
			),
		},
	}
	fast := NodeResources{
		Name: "fast", Eligible: true,
		FirstReceptions: []FirstReception{
			reception(
				"fast",
				acceptedHash,
				"first_peer_notice",
				"native_header_callback",
				bound(10),
				bound(20),
				"",
			),
			reception(
				"fast",
				acceptedHash,
				"first_decoded_fetch",
				"native_consumer_decode",
				bound(30),
				bound(40),
				"",
			),
		},
	}
	publication := func(hash string, upper int64) ClusterPublicationPropagation {
		forgerUpper := upper
		slowUpper := upper + 10
		population := []string{"forger", "slow", "fast"}
		members := []PropagationInterval{
			{
				Node: "forger", State: "left_censored",
				UpperNS: &forgerUpper, Reason: "forger adoption witness",
			},
			{
				Node: "slow", State: "left_censored",
				UpperNS: &slowUpper, Reason: "observer adoption witness",
			},
			{
				Node: "fast", State: "unknown",
				Reason: "no clock-qualified adoption witness",
			},
		}
		row := ClusterPublicationPropagation{
			Hash:           hash,
			SlotOccurrence: &UTCMembership{Location: "inside"},
			CanonicalNodes: []string{"forger", "slow"},
			CanonicalUnknownNodes: []string{
				"fast",
			},
		}
		for _, fraction := range ioAdoptionCentiles() {
			quantile, err := BoundPropagationFraction(
				population,
				members,
				fraction.Numerator,
				fraction.Denominator,
			)
			require.NoError(t, err)
			row.Quantiles = append(row.Quantiles, quantile)
		}
		return row
	}
	recording := ResourceRecording{
		Nodes: []NodeResources{slow, fast},
		ClusterPublications: []ClusterPublicationPropagation{
			publication(acceptedHash, 50),
			publication(rejectedHash, 500),
		},
		ClusterFirstReceptionDistributions: []FirstReceptionDistribution{{
			Aggregation: "unfiltered_first_reception",
		}},
		ClusterPublicationDistributions: []ClusterPublicationDistribution{{
			Numerator: 99,
		}},
	}
	blockDecision := func(hash string, accepted bool) IOBlockFilterDecision {
		return IOBlockFilterDecision{
			Row: IOBlockFilterRow{
				IOSlotFilterRow: IOSlotFilterRow{ID: hash},
			},
			Accepted: accepted,
		}
	}
	observerDecision := func(
		id string,
		accepted bool,
	) IOObserverDecision {
		decision := IOObserverDecision{
			Observer: IOBlockObserver{ID: id},
			Accepted: accepted,
		}
		if !accepted {
			decision.Reasons = []string{"observer_chain_delta=2, want 1"}
		}
		return decision
	}
	analysis := &IOChainFilterAnalysis{
		Applicability: "artifact",
		Blocks: IOBlockFilterResult{
			Accepted: []IOBlockFilterDecision{
				blockDecision(acceptedHash, true),
			},
			Excluded: []IOBlockFilterDecision{
				blockDecision(rejectedHash, false),
			},
		},
		Observers: []IOBlockObserverPopulation{
			{
				Block: acceptedHash,
				Population: IOObserverPopulation{
					Accepted: []IOObserverDecision{
						observerDecision("slow", true),
					},
					Excluded: []IOObserverDecision{
						observerDecision("fast", false),
					},
				},
			},
			{
				Block: rejectedHash,
				Population: IOObserverPopulation{
					Accepted: []IOObserverDecision{
						observerDecision("slow", true),
					},
				},
			},
		},
	}
	return recording, analysis, map[string]uint64{
		"slow": 1,
		"fast": 1,
	}, acceptedHash, rejectedHash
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
				Name:           "forger",
				Eligible:       true,
				Implementation: "dingo",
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
				Name:           "observer",
				Eligible:       true,
				Implementation: "dingo",
				SlotClocks: []RecordedSlotClock{{
					Schedule: schedule,
				}},
				Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{{
					Slot: &slot,
				}}},
				NativeDiffusion: &NativeDiffusionAnalysis{
					Fetches: []NativeFetchLifecycle{{
						BodySequence: 3,
						Source:       "observer",
						Point: &ReferencePoint{
							Hash: "block",
							Slot: 20,
						},
						RequestSequence: ioUint64(2),
						NoticeSequences: []uint64{1},
					}},
				},
				NativeBlocks: &NativeBlockAnalysis{
					AppliedBatches: []NativeAppliedBatch{{
						Source:     "observer",
						Generation: 1,
						Members: []NativeBlockStage{{
							Observation: experiment.NativeObservation{
								Source:   "observer",
								Sequence: 4,
							},
						}},
						Publication: &NativeLedgerView{
							Observation: experiment.NativeObservation{
								Source:   "observer",
								Sequence: 4,
							},
							NewTip: SnapshotPoint{
								Hash: "block",
								Slot: 20,
							},
							SnapshotGeneration: 1,
						},
					}},
				},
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

func ioFilterGeometry() ioProfileGeometry {
	return ioProfileGeometry{
		EpochLength:            10,
		SecurityParam:          2,
		ActiveSlotsCoefficient: 0.5,
		MaxBlockBodySize:       100,
	}
}

func ioUint64(value uint64) *uint64 {
	return new(value)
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

func ioReferenceObserverNode(hash string) NodeResources {
	return NodeResources{
		Name:           "observer",
		Implementation: "reference",
		ReferenceHeaderNotices: []ReferenceHeaderNotice{{
			Observation: ReferenceObservation{
				Source:     "observer",
				Generation: 1,
				Sequence:   10,
				Namespace:  "ChainSync.Client.DownloadedHeader",
			},
			Point: ReferencePoint{Hash: hash, Slot: 20},
		}},
		ReferenceFetchRequests: []ReferenceFetchRequest{{
			Observation: ReferenceObservation{
				Source:     "observer",
				Generation: 1,
				Sequence:   20,
				Namespace:  "BlockFetch.Client.SendFetchRequest",
			},
			Head: hash,
		}},
		ReferenceFetchTimings: []ReferenceFetchTiming{{
			Observation: ReferenceObservation{
				Source:     "observer",
				Generation: 1,
				Sequence:   30,
				Namespace:  "BlockFetch.Client.CompletedBlockFetch",
			},
			Hash: hash,
		}},
		ReferencePublications: []ReferencePublication{{
			Observation: ReferenceObservation{
				Source:     "observer",
				Generation: 1,
				Sequence:   40,
				Namespace:  "ChainDB.AddBlockEvent.AddedToCurrentChain",
			},
			Tip: ReferencePoint{Hash: hash, Slot: 20},
		}},
	}
}

func ioNativeObserverNode(hash string) NodeResources {
	return NodeResources{
		Name:           "observer",
		Implementation: "dingo",
		NativeDiffusion: &NativeDiffusionAnalysis{
			Fetches: []NativeFetchLifecycle{{
				BodySequence:    30,
				Source:          "observer",
				Point:           &ReferencePoint{Hash: hash, Slot: 20},
				RequestSequence: ioUint64(20),
				NoticeSequences: []uint64{10},
			}},
		},
		NativeBlocks: &NativeBlockAnalysis{
			AppliedBatches: []NativeAppliedBatch{{
				Source:     "observer",
				Generation: 1,
				Members: []NativeBlockStage{{
					Observation: experiment.NativeObservation{
						Source:   "observer",
						Sequence: 40,
					},
				}},
				Publication: &NativeLedgerView{
					Observation: experiment.NativeObservation{
						Source:   "observer",
						Sequence: 40,
					},
					NewTip:             SnapshotPoint{Hash: hash, Slot: 20},
					SnapshotGeneration: 1,
				},
			}},
		},
	}
}
