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
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioCadenceAccepted(slots ...uint64) IOSlotFilterResult {
	result := IOSlotFilterResult{}
	for _, slot := range slots {
		result.Accepted = append(result.Accepted, IOSlotFilterDecision{
			Row: IOSlotFilterRow{
				ID: "slot-" + fmtUint(slot), Slot: slot,
			},
			Accepted: true,
		})
	}
	return result
}

func ioCadenceResource(
	sequence uint64,
	at time.Time,
	centiCPU uint64,
) ReferenceObservation {
	return ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: "Resources", UTC: at,
		Fields: map[string]json.RawMessage{
			"CentiCpu": json.RawMessage(fmtUint(centiCPU)),
		},
	}
}

func ioCadenceCompleteResource(
	sequence uint64,
	at time.Time,
	values map[string]uint64,
) ReferenceObservation {
	fields := make(map[string]json.RawMessage, len(values)+1)
	fields["CentiCpu"] = json.RawMessage("0")
	for name, value := range values {
		fields[name] = json.RawMessage(fmtUint(value))
	}
	return ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: "Resources", UTC: at, Fields: fields,
	}
}

func ioResourceValue(
	t *testing.T,
	slot IOSlotCadenceSlot,
	field string,
) IOResourceValue {
	t.Helper()
	for _, value := range slot.ResourceValues {
		if value.Field == field {
			return value
		}
	}
	require.FailNow(t, "missing IO resource value", field)
	return IOResourceValue{}
}

func ioResourceCDF(
	t *testing.T,
	result *IOSlotCadenceAnalysis,
	field string,
) IOResourceCDF {
	t.Helper()
	for _, cdf := range result.ResourceCDFs {
		if cdf.Field == field {
			return cdf
		}
	}
	require.FailNow(t, "missing IO resource CDF", field)
	return IOResourceCDF{}
}

func TestIOSlotCadenceCountsWinningForgeDecisions(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	one, three := uint64(1), uint64(3)
	referenceStarts := []ReferenceObservation{
		ioReferenceSlotObservation(
			1, "Forge.Loop.StartLeadershipCheck", 1, 0,
			base.Add(time.Second),
		),
		ioReferenceSlotObservation(
			2, "Forge.Loop.StartLeadershipCheck", 1, 0,
			base.Add(time.Second),
		),
		ioReferenceSlotObservation(
			3, "Forge.Loop.StartLeadershipCheck", 3, 0,
			base.Add(3*time.Second),
		),
	}
	tests := []struct {
		name        string
		node        NodeResources
		source      string
		startSource string
	}{
		{
			name: "reference",
			node: NodeResources{
				Name: "reference", Implementation: "reference",
				Reference: referenceStarts,
				ReferenceForge: &ReferenceForgeAnalysis{
					Attempts: []ReferenceForgeAttempt{
						{
							Source: "reference", Generation: 1,
							Thread: "forge", Ordinal: 1, Slot: 1,
							Observations: []ReferenceObservation{
								referenceStarts[0],
								{
									Source: "reference", Generation: 1,
									Namespace: "Forge.Loop.NodeIsLeader",
								},
							},
						},
						{
							Source: "reference", Generation: 1,
							Thread: "forge", Ordinal: 2, Slot: 1,
							Observations: []ReferenceObservation{
								referenceStarts[1],
								{
									Source: "reference", Generation: 1,
									Namespace: "Forge.Loop.NodeIsLeader",
								},
							},
						},
						{
							Source: "reference", Generation: 1,
							Thread: "forge", Ordinal: 3, Slot: 3,
							Observations: []ReferenceObservation{
								referenceStarts[2],
								{
									Source: "reference", Generation: 1,
									Namespace: "Forge.Loop.NodeIsLeader",
								},
							},
						},
					},
				},
			},
			source:      "reference_forge_decisions",
			startSource: "reference_forge_attempts",
		},
		{
			name: "dingo",
			node: NodeResources{
				Name: "dingo", Implementation: "dingo",
				Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{
					{
						Observation: experiment.NativeObservation{
							Name: "block.forge.attempt", Source: "dingo", Sequence: 1,
						},
						ID: "1", Slot: &one, LeaderChecked: true, Leader: true,
					},
					{
						Observation: experiment.NativeObservation{
							Name: "block.forge.attempt", Source: "dingo", Sequence: 2,
						},
						ID: "2", Slot: &one, LeaderChecked: true, Leader: true,
					},
					{
						Observation: experiment.NativeObservation{
							Name: "block.forge.attempt", Source: "dingo", Sequence: 3,
						},
						ID: "3", Slot: &three, LeaderChecked: true, Leader: true,
					},
					{
						Observation: experiment.NativeObservation{
							Name: "block.forge.attempt", Source: "dingo", Sequence: 4,
						},
						ID: "4",
					},
				}},
			},
			source:      "native_forge_decisions",
			startSource: "native_forge_attempts",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			result, err := ReduceIOSlotCadence(
				tc.node,
				ioCadenceAccepted(1, 2, 3),
				ioProjectionSchedule(base),
				nil,
				nil,
			)
			require.NoError(t, err)
			require.Equal(t, tc.source, result.LeadershipSource)
			require.Empty(t, result.LeadershipUnavailable)
			require.Equal(
				t, tc.startSource, result.LeadershipStartsSource,
			)
			require.Empty(t, result.LeadershipStartsUnavailable)
			require.Equal(t, []uint64{2, 0, 1}, []uint64{
				result.Slots[0].LeadershipWins,
				result.Slots[1].LeadershipWins,
				result.Slots[2].LeadershipWins,
			})
			require.Equal(t, []uint64{2, 0, 1}, []uint64{
				result.Slots[0].LeadershipStarts,
				result.Slots[1].LeadershipStarts,
				result.Slots[2].LeadershipStarts,
			})
		})
	}
}

func TestIOSlotCadenceLeadershipPopulationFailsClosed(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	missing, err := ReduceIOSlotCadence(
		NodeResources{Name: "dingo", Implementation: "dingo"},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Empty(t, missing.LeadershipSource)
	require.Contains(
		t,
		missing.LeadershipUnavailable,
		"not recorded",
	)
	require.Empty(t, missing.LeadershipStartsSource)
	require.Contains(
		t,
		missing.LeadershipStartsUnavailable,
		"not recorded",
	)

	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "mixed", Implementation: "dingo",
			Forge:          &NativeForgeAnalysis{},
			ReferenceForge: &ReferenceForgeAnalysis{},
		},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "mixes native and reference evidence")

	one := uint64(1)
	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "dingo", Implementation: "dingo",
			Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{
				{
					Observation: experiment.NativeObservation{
						Name: "block.forge.attempt", Source: "dingo", Sequence: 1,
					},
					ID: "one", Slot: &one,
				},
				{
					Observation: experiment.NativeObservation{
						Name: "block.forge.attempt", Source: "dingo", Sequence: 1,
					},
					ID: "two", Slot: &one,
				},
			}},
		},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "crosses native source identity")

	first := ioReferenceSlotObservation(
		1, "Forge.Loop.StartLeadershipCheck", 1, 0,
		base.Add(time.Second),
	)
	second := ioReferenceSlotObservation(
		2, "Forge.Loop.StartLeadershipCheck", 1, 0,
		base.Add(time.Second),
	)
	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: []ReferenceObservation{first, second},
			ReferenceForge: &ReferenceForgeAnalysis{
				Attempts: []ReferenceForgeAttempt{
					{
						Source: "reference", Generation: 1,
						Thread: "forge", Ordinal: 1, Slot: 1,
						Observations: []ReferenceObservation{first},
					},
					{
						Source: "reference", Generation: 1,
						Thread: "forge", Ordinal: 1, Slot: 1,
						Observations: []ReferenceObservation{second},
					},
				},
			},
		},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "does not reconcile")
}

func TestIOSlotCadenceReconcilesCompleteReferenceStartPopulation(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	startOne := ioReferenceSlotObservation(
		1, "Forge.Loop.StartLeadershipCheck", 1, 0,
		base.Add(time.Second),
	)
	startTwo := ioReferenceSlotObservation(
		1, "Forge.Loop.StartLeadershipCheck", 2, 0,
		base.Add(2*time.Second),
	)
	resource := ioReferenceSlotObservation(
		1, "Resources", 0, 0, base.Add(time.Second),
	)
	attempt := func(observation ReferenceObservation) ReferenceForgeAttempt {
		return ReferenceForgeAttempt{
			Source: observation.Source, Generation: observation.Generation,
			Thread: observation.Thread, Ordinal: 1,
			Slot: 1, Observations: []ReferenceObservation{observation},
		}
	}
	tests := []struct {
		name       string
		raw        []ReferenceObservation
		attempts   []ReferenceForgeAttempt
		acceptedAt uint64
	}{
		{
			name: "missing raw start", raw: []ReferenceObservation{resource},
			attempts: []ReferenceForgeAttempt{attempt(startOne)}, acceptedAt: 1,
		},
		{
			name: "extra raw start", raw: []ReferenceObservation{startOne},
			acceptedAt: 1,
		},
		{
			name: "mismatched raw slot", raw: []ReferenceObservation{startTwo},
			attempts: []ReferenceForgeAttempt{attempt(startOne)}, acceptedAt: 1,
		},
		{
			name: "duplicated raw start",
			raw:  []ReferenceObservation{startOne, startOne},
			attempts: []ReferenceForgeAttempt{
				attempt(startOne),
			},
			acceptedAt: 1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := ReduceIOSlotCadence(
				NodeResources{
					Name: "reference", Implementation: "reference",
					Reference: tc.raw,
					ReferenceForge: &ReferenceForgeAnalysis{
						Attempts: tc.attempts,
					},
				},
				ioCadenceAccepted(tc.acceptedAt),
				ioProjectionSchedule(base),
				nil,
				nil,
			)
			require.ErrorContains(t, err, "does not reconcile")
		})
	}
}

func TestIOSlotCadenceMatchesPinnedResourceAccumulators(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := ioCadenceCompleteResource(
		1,
		base.Add(time.Second),
		map[string]uint64{
			"CentiGC": 10, "CentiMut": 20,
			"GcsMajor": 4, "GcsMinor": 7,
			"RSS": 5 * 1_048_576, "Heap": 6 * 1_048_576,
			"Live": 2 * 1_048_576, "Alloc": 10 * 1_048_576,
			"CentiBlkIO": 100,
			"NetRd":      1024, "NetWr": 2048,
			"FsRd": 3072, "FsWr": 4096, "Threads": 4,
		},
	)
	second := ioCadenceCompleteResource(
		2,
		base.Add(2*time.Second),
		map[string]uint64{
			"CentiGC": 11, "CentiMut": 170,
			"GcsMajor": 6, "GcsMinor": 10,
			"RSS": 7 * 1_048_576, "Heap": 8 * 1_048_576,
			"Live": 3 * 1_048_576, "Alloc": 13 * 1_048_576,
			"CentiBlkIO": 125,
			"NetRd":      3072,
			// NetWr is intentionally absent: absence must not become zero.
			"FsRd": 5120, "FsWr": 7168, "Threads": 5,
		},
	)
	model, window := ioProjectionHostClock(t, base)
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{
				{Observation: first}, {Observation: second},
			},
		},
		ioCadenceAccepted(1, 2, 3),
		ioProjectionSchedule(base),
		&model,
		&window,
	)
	require.NoError(t, err)
	require.Len(t, result.ResourceCDFs, 14)

	require.Equal(t, "0", *ioResourceValue(t, result.Slots[0], "rAlloc").Lower)
	require.Equal(t, "3", *ioResourceValue(t, result.Slots[1], "rAlloc").Lower)
	gapAlloc := ioResourceValue(t, result.Slots[2], "rAlloc")
	require.True(t, gapAlloc.Gap)
	require.Equal(t, "0", *gapAlloc.Lower)
	require.Equal(t, "7", *ioResourceValue(t, result.Slots[2], "rRSS").Lower)
	require.Equal(
		t,
		"5",
		*ioResourceValue(t, result.Slots[2], "rThreads").Lower,
	)
	require.Equal(
		t,
		"25",
		*ioResourceValue(t, result.Slots[1], "rCentiBlkIO").Lower,
	)
	require.Equal(
		t,
		"25",
		*ioResourceValue(t, result.Slots[2], "rCentiBlkIO").Lower,
	)
	require.Equal(
		t,
		"1",
		*ioResourceValue(t, result.Slots[1], "rCentiGC").Lower,
	)
	require.Equal(
		t,
		"1",
		*ioResourceValue(t, result.Slots[2], "rCentiGC").Lower,
	)
	require.Equal(
		t,
		"150",
		*ioResourceValue(t, result.Slots[1], "rCentiMut").Lower,
	)
	require.Equal(
		t,
		"2",
		*ioResourceValue(t, result.Slots[1], "rGcsMajor").Lower,
	)
	require.Equal(
		t,
		"0",
		*ioResourceValue(t, result.Slots[2], "rGcsMajor").Lower,
	)

	allocation := ioResourceCDF(t, result, "rAlloc")
	require.Len(t, allocation.Samples, 3)
	require.Len(t, allocation.Centiles, len(ioStandardCentiles()))
	require.EqualValues(t, 3, allocation.Centiles[0].MinimumPopulation)
	require.Equal(t, "0", *allocation.Centiles[0].Lower)
	require.Equal(
		t,
		"3",
		*allocation.Centiles[len(allocation.Centiles)-1].Upper,
	)

	missing := ioResourceCDF(t, result, "rNetWr")
	require.Nil(t, missing.Samples[1].Lower)
	require.Contains(t, missing.Samples[1].Unavailable, "absent")
	require.True(t, missing.Samples[2].Context["gap"] == "true")
	require.Len(t, missing.Centiles[0].Unbounded, 2)
}

func TestIOSlotCadenceGHCTickSharesFailClosed(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resource := func(sequence uint64, at time.Time) ReferenceObservation {
		return ioCadenceCompleteResource(
			sequence,
			at,
			map[string]uint64{"CentiGC": sequence, "CentiMut": sequence},
		)
	}
	model, window := ioProjectionHostClock(t, base)

	missing := resource(2, base.Add(2*time.Second))
	delete(missing.Fields, "CentiGC")
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{
				{Observation: resource(1, base.Add(time.Second))},
				{Observation: missing},
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		&model,
		&window,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		ioResourceValue(t, result.Slots[1], "rCentiGC").Unavailable,
		"absent",
	)

	result, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{
				{Observation: resource(1, base.Add(time.Second))},
				{Observation: resource(2, base.Add(2*time.Second))},
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		ioResourceValue(t, result.Slots[1], "rCentiMut").Unavailable,
		"clock coverage",
	)

	changed := resource(2, base.Add(2*time.Second))
	changed.Generation = 2
	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{
				{Observation: resource(1, base.Add(time.Second))},
				{Observation: changed},
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		&model,
		&window,
	)
	require.ErrorContains(t, err, "crosses daemon generations")
}

func TestIOSlotCadenceUsesFiveSecondSnapshotAnalysisWindow(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const sequence = uint64(9)
	slots := []IOSlotCadenceSlot{
		{ID: "slot-1", Slot: 1},
		{
			ID: "slot-2", Slot: 2,
			Snapshot: &IOSlotSnapshotCompletion{
				Count: 1, SourceSequence: sequence,
				DurationSeconds: json.RawMessage(`0.5`),
			},
		},
		{ID: "slot-7", Slot: 7},
		{ID: "slot-8", Slot: 8},
	}
	snapshots := []ReferenceSnapshot{{
		Observation: ReferenceObservation{
			Source: "reference", Generation: 1, Sequence: sequence,
			UTC: base.Add(2250 * time.Millisecond),
		},
		Completed:       true,
		Seconds:         json.RawMessage(`0.5`),
		DurationLowerNS: int64(500 * time.Millisecond),
		DurationUpperNS: int64(500 * time.Millisecond),
		Start: &UTCMembership{
			Earliest: base.Add(1750 * time.Millisecond),
			Latest:   base.Add(1750 * time.Millisecond),
		},
		End: &UTCMembership{
			Earliest: base.Add(2250 * time.Millisecond),
			Latest:   base.Add(2250 * time.Millisecond),
		},
	}}

	require.NoError(t, classifyIOSnapshotSlots(
		slots,
		snapshots,
		ioProjectionSchedule(base),
	))
	for _, index := range []int{0, 1, 2} {
		require.Equal(t, "during", slots[index].IOSnapshotRelation)
		require.Equal(t, []uint64{sequence}, slots[index].IOSnapshotCompletions)
	}
	require.Equal(t, "outside", slots[3].IOSnapshotRelation)
	require.Empty(t, slots[3].IOSnapshotCompletions)
}

func TestIOSlotCadenceSnapshotWindowDoesNotIncludeTouchingEndpoints(
	t *testing.T,
) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name     string
		slot     uint64
		start    time.Time
		complete time.Time
	}{
		{
			name: "slot end touches snapshot start", slot: 1,
			start:    base.Add(2 * time.Second),
			complete: base.Add(3 * time.Second),
		},
		{
			name: "slot start touches extended snapshot end", slot: 8,
			start:    base.Add(2 * time.Second),
			complete: base.Add(3 * time.Second),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			slots := []IOSlotCadenceSlot{{ID: "slot", Slot: test.slot}}
			slots[0].Snapshot = &IOSlotSnapshotCompletion{
				Count: 1, SourceSequence: 9,
				DurationSeconds: json.RawMessage(`1`),
			}
			snapshot := ReferenceSnapshot{
				Observation: ReferenceObservation{
					Source: "reference", Generation: 1, Sequence: 9,
				},
				Completed: true, Seconds: json.RawMessage(`1`),
				DurationLowerNS: int64(time.Second),
				DurationUpperNS: int64(time.Second),
				Start: &UTCMembership{
					Earliest: test.start, Latest: test.start,
				},
				End: &UTCMembership{
					Earliest: test.complete, Latest: test.complete,
				},
			}
			require.NoError(t, classifyIOSnapshotSlots(
				slots,
				[]ReferenceSnapshot{snapshot},
				ioProjectionSchedule(base),
			))
			require.Equal(t, "outside", slots[0].IOSnapshotRelation)
			require.Empty(t, slots[0].IOSnapshotCompletions)
		})
	}
}

func TestIOSlotCadenceRejectsDecreasingNonCPUResourceCounter(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := ioCadenceCompleteResource(
		1, base.Add(time.Second),
		map[string]uint64{"Alloc": 2, "RSS": 1, "Threads": 1},
	)
	second := ioCadenceCompleteResource(
		2, base.Add(2*time.Second),
		map[string]uint64{"Alloc": 1, "RSS": 1, "Threads": 1},
	)
	_, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{
				{Observation: first}, {Observation: second},
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "cumulative counter decreased")
}

func ioCadenceMempool(
	sequence uint64,
	namespace string,
	count uint64,
) ReferenceObservation {
	raw, _ := json.Marshal(
		map[string]uint64{"numTxs": count, "bytes": count * 10},
	)
	return ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: namespace,
		Fields: map[string]json.RawMessage{
			"mempoolSize": raw,
		},
	}
}

func ioCadenceSnapshot(
	sequence uint64,
	at time.Time,
	seconds string,
) (ReferenceObservation, ReferenceSnapshot) {
	observation := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: "ChainDB.LedgerEvent.Snapshot.TookSnapshot", UTC: at,
	}
	result := ReferenceSnapshot{
		Observation: observation,
		Completed:   seconds != "",
		Seconds:     json.RawMessage(seconds),
	}
	if seconds != "" {
		duration, err := time.ParseDuration(seconds + "s")
		if err != nil {
			panic(err)
		}
		result.DurationLowerNS = int64(duration)
		result.DurationUpperNS = int64(duration)
		result.Start = &UTCMembership{
			Earliest: at.Add(-duration),
			Latest:   at.Add(-duration),
		}
		result.End = &UTCMembership{Earliest: at, Latest: at}
	}
	return observation, result
}

func TestIOSlotCadenceKeepsUnqualifiedSnapshotAnalysisUnavailable(
	t *testing.T,
) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resource := ioCadenceCompleteResource(
		1,
		base.Add(time.Second),
		map[string]uint64{
			"GcsMajor": 1,
			"Live":     2 * 1_048_576,
		},
	)
	observation, snapshot := ioCadenceSnapshot(
		2,
		base.Add(1500*time.Millisecond),
		"0.5",
	)
	snapshot.Start, snapshot.End = nil, nil

	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: []ReferenceObservation{resource, observation},
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{{
				Observation: resource,
			}},
			ReferenceSnapshots: []ReferenceSnapshot{snapshot},
		},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, result.Slots[0].Snapshot)
	require.Equal(t, "unqualified", result.Slots[0].IOSnapshotRelation)
	require.Contains(
		t,
		result.MajorGCLiveUnavailable,
		"lacks qualified UTC window bounds",
	)
	_, reason, err := ioProjectionMajorGCLiveValues(result, true)
	require.NoError(t, err)
	require.Equal(t, result.MajorGCLiveUnavailable, reason)
}

func TestIOSlotCadenceAttributesCompletedSnapshotsToTimelineHead(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resource := ioCadenceResource(1, base.Add(time.Second), 0)
	startObservation, start := ioCadenceSnapshot(
		2, base.Add(1100*time.Millisecond), "",
	)
	firstObservation, first := ioCadenceSnapshot(
		3, base.Add(1250*time.Millisecond), "0.25",
	)
	leadership := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: 4,
		Namespace: "Forge.Loop.StartLeadershipCheck",
		Fields:    map[string]json.RawMessage{"slot": json.RawMessage("3")},
	}
	secondObservation, second := ioCadenceSnapshot(
		5, base.Add(3500*time.Millisecond), "0.5",
	)
	thirdObservation, third := ioCadenceSnapshot(
		6, base.Add(3750*time.Millisecond), "0.75",
	)
	excludedResource := ioCadenceResource(7, base.Add(4*time.Second), 0)
	excludedObservation, excluded := ioCadenceSnapshot(
		8, base.Add(4900*time.Millisecond), "0.9",
	)
	node := NodeResources{
		Name: "reference", Implementation: "reference",
		Reference: []ReferenceObservation{
			resource,
			startObservation,
			firstObservation,
			leadership,
			secondObservation,
			thirdObservation,
			excludedResource,
			excludedObservation,
		},
		ReferenceRuntime: []ReferenceRuntimeDiagnostics{
			{Observation: resource},
		},
		ReferenceSnapshots: []ReferenceSnapshot{
			start,
			first,
			second,
			third,
			excluded,
		},
	}

	result, err := ReduceIOSlotCadence(
		node,
		ioCadenceAccepted(1, 3),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, "reference_closed_files", result.SnapshotSource)
	require.Empty(t, result.SnapshotUnavailable)
	require.EqualValues(t, 1, result.Slots[0].Snapshot.Count)
	require.EqualValues(t, 3, result.Slots[0].Snapshot.SourceSequence)
	require.JSONEq(
		t,
		"0.25",
		string(result.Slots[0].Snapshot.DurationSeconds),
	)
	require.Equal(t, "during", result.Slots[0].IOSnapshotRelation)
	require.Equal(
		t,
		[]uint64{3},
		result.Slots[0].IOSnapshotCompletions,
	)
	require.EqualValues(t, 2, result.Slots[1].Snapshot.Count)
	require.EqualValues(t, 6, result.Slots[1].Snapshot.SourceSequence)
	require.JSONEq(
		t,
		"0.75",
		string(result.Slots[1].Snapshot.DurationSeconds),
	)
	require.Equal(t, "during", result.Slots[1].IOSnapshotRelation)
	require.Equal(
		t,
		[]uint64{3, 6},
		result.Slots[1].IOSnapshotCompletions,
	)
}

func TestIOSlotCadenceCarriesPinnedResourceAndMempoolState(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resources := []ReferenceObservation{
		ioCadenceResource(1, base.Add(time.Second), 0),
		ioCadenceResource(3, base.Add(2*time.Second), 50),
		ioCadenceResource(6, base.Add(3*time.Second), 150),
	}
	node := NodeResources{
		Name: "reference", Implementation: "reference",
		Reference: []ReferenceObservation{
			resources[0],
			ioCadenceMempool(2, "Mempool.AddedTx", 3),
			resources[1],
			ioCadenceMempool(4, "Mempool.RemoveTxs", 1),
			{
				Source: "reference", Generation: 1, Sequence: 5,
				Namespace: "Mempool.RejectedTx",
			},
			resources[2],
		},
	}
	for _, observation := range resources {
		node.ReferenceRuntime = append(
			node.ReferenceRuntime,
			ReferenceRuntimeDiagnostics{Observation: observation},
		)
	}
	model, window := ioProjectionHostClock(t, base)
	result, err := ReduceIOSlotCadence(
		node,
		ioCadenceAccepted(2, 4),
		ioProjectionSchedule(base),
		&model,
		&window,
	)
	require.NoError(t, err)
	require.Equal(t, experiment.IOProfileSourceRevision, result.SourceRevision)
	require.Len(t, result.Slots, 2)
	require.NotNil(t, result.Slots[0].ResourceCPU)
	require.NotNil(t, result.Slots[1].ResourceCPU)
	require.Equal(t, "1/2", *result.Slots[0].ResourceCPU.LowerCores)
	require.Equal(t, "1", *result.Slots[1].ResourceCPU.LowerCores)
	require.EqualValues(t, 1, *result.Slots[0].MempoolTransactions)
	require.EqualValues(t, 1, *result.Slots[1].MempoolTransactions)
	require.EqualValues(t, 4, *result.Slots[1].MempoolSourceSequence)
	require.Contains(
		t,
		result.Slots[0].LedgerDensityUnavailable,
		"omits selected-fragment window endpoints",
	)
}

func TestIOSlotCadenceDoesNotAssignUnanchoredMempoolState(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: []ReferenceObservation{
				ioCadenceMempool(1, "Mempool.AddedTx", 3),
				ioCadenceResource(2, base.Add(2*time.Second), 0),
			},
		},
		ioCadenceAccepted(1, 2),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	for _, slot := range result.Slots {
		require.Nil(t, slot.MempoolTransactions)
		require.Contains(t, slot.MempoolUnavailable, "no AddedTx")
	}
}

func TestIOSlotCadenceRetainsSamePublicationDensityWindow(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := SnapshotPoint{
		Hash: strings.Repeat("a", 64), Slot: 10, Number: 2,
	}
	end := SnapshotPoint{
		Hash: strings.Repeat("b", 64), Slot: 30, Number: 5,
	}
	selected := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source: "dingo", Sequence: 7,
			EndUTC: base.Add(3 * time.Second),
		},
		NewTip: end, SnapshotGeneration: 9,
		Density: &NativeLedgerDensity{
			Value: 3.0 / 20.0, Source: "selected_fragment",
			RequestedWindowBlocks: 3, Start: start, End: end,
		},
	}
	unavailable := NativeLedgerView{
		Observation: experiment.NativeObservation{
			Source: "dingo", Sequence: 8,
			EndUTC: base.Add(5 * time.Second),
		},
		DensityUnavailable: "native selected-fragment diagnostics unavailable at this published position",
	}
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "dingo", Implementation: "dingo",
			LedgerViews: []NativeLedgerView{selected, unavailable},
		},
		ioCadenceAccepted(3, 4, 5),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	for _, slot := range result.Slots[:2] {
		require.NotNil(t, slot.SelectedFragmentDensity)
		require.Equal(t, start, slot.SelectedFragmentDensity.Start)
		require.Equal(t, end, slot.SelectedFragmentDensity.End)
		require.EqualValues(
			t,
			7,
			slot.SelectedFragmentDensity.PublicationSequence,
		)
		require.Empty(t, slot.LedgerDensityUnavailable)
	}
	require.Nil(t, result.Slots[2].SelectedFragmentDensity)
	require.Contains(t, result.Slots[2].LedgerDensityUnavailable, "unavailable")
	require.Contains(
		t,
		result.Slots[0].ResourceUnavailable,
		"native counter-interval",
	)
	require.Contains(t, result.MajorGCLiveUnavailable, "Go runtime")
	require.Contains(t, result.MajorGCLiveUnavailable, "remain separate")
	require.Len(t, result.Slots[0].ResourceValues, 14)
	for _, value := range result.Slots[0].ResourceValues {
		require.Nil(t, value.Lower)
		if value.Field == "rCentiGC" || value.Field == "rCentiMut" {
			require.Contains(t, value.Unavailable, "Go runtime")
			require.Contains(t, value.Unavailable, "remain separate")
		} else {
			require.Contains(t, value.Unavailable, "native counter-interval")
		}
	}
	require.Len(t, result.ResourceCDFs, 14)
	require.Contains(
		t,
		result.Slots[0].MempoolUnavailable,
		"atomic acquisition",
	)
}

func TestIOSlotCadenceRejectsDensityFromAnotherPublishedPoint(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	node := NodeResources{
		Name: "dingo", Implementation: "dingo",
		LedgerViews: []NativeLedgerView{{
			Observation: experiment.NativeObservation{
				Source: "dingo", Sequence: 1,
				EndUTC: base.Add(time.Second),
			},
			NewTip: SnapshotPoint{
				Hash: strings.Repeat("a", 64), Slot: 1, Number: 1,
			},
			Density: &NativeLedgerDensity{
				Source: "selected_fragment", RequestedWindowBlocks: 1,
				Start: SnapshotPoint{
					Hash: strings.Repeat("a", 64), Slot: 1, Number: 1,
				},
				End: SnapshotPoint{
					Hash: strings.Repeat("b", 64), Slot: 2, Number: 2,
				},
			},
		}},
	}
	_, err := ReduceIOSlotCadence(
		node,
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.ErrorContains(t, err, "published fragment")
}
