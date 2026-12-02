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

func TestIOSlotCadenceMatchesPinnedNonCPUResourceAccumulators(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	first := ioCadenceCompleteResource(
		1,
		base.Add(time.Second),
		map[string]uint64{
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
	require.Len(t, result.ResourceCDFs, 12)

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
	seconds string,
) (ReferenceObservation, ReferenceSnapshot) {
	observation := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: "ChainDB.LedgerEvent.Snapshot.TookSnapshot",
	}
	return observation, ReferenceSnapshot{
		Observation: observation,
		Completed:   seconds != "",
		Seconds:     json.RawMessage(seconds),
	}
}

func TestIOSlotCadenceAttributesCompletedSnapshotsToTimelineHead(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	resource := ioCadenceResource(1, base.Add(time.Second), 0)
	startObservation, start := ioCadenceSnapshot(2, "")
	firstObservation, first := ioCadenceSnapshot(3, "0.25")
	leadership := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: 4,
		Namespace: "Forge.Loop.StartLeadershipCheck",
		Fields:    map[string]json.RawMessage{"slot": json.RawMessage("3")},
	}
	secondObservation, second := ioCadenceSnapshot(5, "0.5")
	thirdObservation, third := ioCadenceSnapshot(6, "0.75")
	excludedResource := ioCadenceResource(7, base.Add(4*time.Second), 0)
	excludedObservation, excluded := ioCadenceSnapshot(8, "0.9")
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
	require.EqualValues(t, 2, result.Slots[1].Snapshot.Count)
	require.EqualValues(t, 6, result.Slots[1].Snapshot.SourceSequence)
	require.JSONEq(
		t,
		"0.75",
		string(result.Slots[1].Snapshot.DurationSeconds),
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
	require.Len(t, result.Slots[0].ResourceValues, 12)
	for _, value := range result.Slots[0].ResourceValues {
		require.Nil(t, value.Lower)
		require.Contains(t, value.Unavailable, "native counter-interval")
	}
	require.Len(t, result.ResourceCDFs, 12)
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
