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
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func snapshotScheduleSelected(slot uint64) *SelectedChainRecording {
	return &SelectedChainRecording{Events: []SelectedChainEvent{
		{Kind: "chain.connect_attempt", ElapsedNS: 1},
		{Kind: "chain.connected", ElapsedNS: 2},
		{
			Kind: "chain.roll_forward", ElapsedNS: 5,
			Point: &ReferencePoint{Slot: slot, Hash: strings.Repeat("01", 32)},
		},
	}}
}

func snapshotScheduleJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(value)
	require.NoError(t, err)
	return raw
}

func snapshotScheduleSettings() experiment.IOProfileNodeSettings {
	return experiment.IOProfileNodeSettings{
		SnapshotPolicy:        experiment.IOProfileSnapshotsScheduled,
		SnapshotIntervalSlots: 10,
		SnapshotOffsetSlots:   5,
		SnapshotRetention:     2,
	}
}

func snapshotScheduleReferencePoint(slot uint64) *ReferencePoint {
	return &ReferencePoint{
		Slot: slot,
		Hash: strings.Repeat("02", 32),
	}
}

func scheduledDingoSnapshotRow(
	t *testing.T,
	actionID string,
	scheduled uint64,
	trigger uint64,
	manifestTip uint64,
	sequence uint64,
) experiment.Record {
	t.Helper()
	return experiment.Record{
		Sequence: sequence, SourceSequence: sequence, Source: "dingo",
		Kind: "snapshot.verified", ElapsedNS: int64(sequence),
		Data: snapshotScheduleJSON(t, map[string]any{
			"id":                   fmt.Sprintf("%s-slot-%d", actionID, scheduled),
			"manifest_sha256":      strings.Repeat("01", 32),
			"scheduled_chain_slot": scheduled,
			"trigger_chain_slot":   trigger,
			"completion_boundary":  "dingo_durable_manifest_verified",
			"manifest": map[string]any{
				"tipSlot": manifestTip, "tipHash": make([]byte, 32),
				"tipBlockNumber": 1,
			},
		}),
	}
}

func TestIOSnapshotScheduleAllowsHomogeneousDingoRecording(t *testing.T) {
	t.Parallel()
	settings := snapshotScheduleSettings()
	profile := &experiment.IOProfileResolution{
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"dingo": settings,
		},
	}
	first := uint64(5)
	plan := resourcePlan{Actions: []runtimeAction{{
		ID: "profile-snapshot", Node: "dingo", Kind: "snapshot",
		AtSlot: &first, EverySlots: 10,
	}}}
	recording := &ResourceRecording{
		Window: MeasurementWindow{StartNS: 3, EndNS: 100},
		Nodes: []NodeResources{
			{
				Name: "dingo", Eligible: true, Implementation: "dingo",
				SelectedChain: snapshotScheduleSelected(7),
			},
			{
				Name: "reference-verifier", Eligible: false,
				Implementation: "reference",
			},
		},
	}
	captures := map[string]*resourceNodeCapture{
		"dingo": {snapshotRows: []experiment.Record{
			scheduledDingoSnapshotRow(t, "profile-snapshot", 5, 7, 7, 8),
		}},
	}

	evidence, err := reduceIOSnapshotSchedule(plan, profile, recording, captures)
	require.NoError(t, err)
	require.Len(t, evidence.Slots, 1)
	require.Len(t, evidence.Slots[0].Dingo, 1)
	require.Empty(t, evidence.Slots[0].Reference)
	require.EqualValues(t, 5, evidence.Slots[0].Dingo[0].ScheduledSlot)
	require.EqualValues(t, 7, evidence.Slots[0].Dingo[0].TriggerSlot)
}

func TestIOSnapshotScheduleAllowsHomogeneousReferenceRecording(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	start := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: 1,
		Namespace: "ChainDB.LedgerEvent.Snapshot.TookSnapshot",
		UTC:       base.Add(6 * time.Second),
	}
	completed := start
	completed.Sequence = 2
	reference := NodeResources{
		Name: "reference", Eligible: true, Implementation: "reference",
		SelectedChain: snapshotScheduleSelected(6),
		Reference:     []ReferenceObservation{start, completed},
		ReferenceSnapshots: []ReferenceSnapshot{
			{Observation: start, Point: snapshotScheduleReferencePoint(4)},
			{
				Observation: completed, Point: snapshotScheduleReferencePoint(4),
				Completed: true, Seconds: json.RawMessage("0.25"),
			},
		},
		SlotClocks: []RecordedSlotClock{{Schedule: ioProjectionSchedule(base)}},
	}
	profile := &experiment.IOProfileResolution{
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"reference": snapshotScheduleSettings(),
		},
	}
	recording := &ResourceRecording{
		Window: MeasurementWindow{StartNS: 3, EndNS: 100},
		Nodes:  []NodeResources{reference},
	}
	captures := map[string]*resourceNodeCapture{
		"reference": {
			referenceRows: map[uint64]experiment.Record{
				1: {Sequence: 10, ElapsedNS: 6},
				2: {Sequence: 11, ElapsedNS: 7},
			},
		},
	}

	evidence, err := reduceIOSnapshotSchedule(resourcePlan{}, profile, recording, captures)
	require.NoError(t, err)
	require.Len(t, evidence.Slots, 1)
	require.Empty(t, evidence.Slots[0].Dingo)
	require.Len(t, evidence.Slots[0].Reference, 1)
	require.Equal(t, "reference_snapshot_files_closed", evidence.Slots[0].Reference[0].Boundary)
	require.EqualValues(t, 5, evidence.Slots[0].Reference[0].ScheduledSlot)
	require.EqualValues(t, 6, evidence.Slots[0].Reference[0].TriggerSlot)
	require.EqualValues(t, 4, evidence.Slots[0].Reference[0].TipSlot)
}

func TestIOSnapshotScheduleUsesEachNodesOwnFinalTip(t *testing.T) {
	t.Parallel()
	settings := snapshotScheduleSettings()
	profile := &experiment.IOProfileResolution{
		NodeSettings: map[string]experiment.IOProfileNodeSettings{
			"dingo-a": settings,
			"dingo-b": settings,
		},
	}
	first := uint64(5)
	plan := resourcePlan{Actions: []runtimeAction{
		{ID: "a-snapshot", Node: "dingo-a", Kind: "snapshot", AtSlot: &first, EverySlots: 10},
		{ID: "b-snapshot", Node: "dingo-b", Kind: "snapshot", AtSlot: &first, EverySlots: 10},
	}}
	recording := &ResourceRecording{
		Window: MeasurementWindow{StartNS: 3, EndNS: 100},
		Nodes: []NodeResources{
			{Name: "dingo-a", Eligible: true, Implementation: "dingo", SelectedChain: snapshotScheduleSelected(7)},
			{Name: "dingo-b", Eligible: true, Implementation: "dingo", SelectedChain: snapshotScheduleSelected(15)},
		},
	}
	captures := map[string]*resourceNodeCapture{
		"dingo-a": {snapshotRows: []experiment.Record{
			scheduledDingoSnapshotRow(t, "a-snapshot", 5, 5, 5, 8),
		}},
		"dingo-b": {snapshotRows: []experiment.Record{
			scheduledDingoSnapshotRow(t, "b-snapshot", 5, 5, 5, 8),
			scheduledDingoSnapshotRow(t, "b-snapshot", 15, 15, 15, 9),
		}},
	}

	evidence, err := reduceIOSnapshotSchedule(plan, profile, recording, captures)
	require.NoError(t, err)
	require.Len(t, evidence.Slots, 2)
	require.EqualValues(t, 5, evidence.Slots[0].Slot)
	require.Len(t, evidence.Slots[0].Dingo, 2)
	require.EqualValues(t, 15, evidence.Slots[1].Slot)
	require.Len(t, evidence.Slots[1].Dingo, 1)
	require.Equal(t, "dingo-b", evidence.Slots[1].Dingo[0].Node)
}

func TestIOSnapshotScheduleRetainsIndependentTriggerSlots(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	settings := snapshotScheduleSettings()
	profile := &experiment.IOProfileResolution{NodeSettings: map[string]experiment.IOProfileNodeSettings{
		"dingo": settings, "reference": settings,
	}}
	first := uint64(5)
	plan := resourcePlan{Actions: []runtimeAction{{
		ID: "profile-snapshot", Node: "dingo", Kind: "snapshot",
		AtSlot: &first, EverySlots: 10,
	}}}
	start := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: 1,
		Namespace: "ChainDB.LedgerEvent.Snapshot.TookSnapshot",
		UTC:       base.Add(6 * time.Second),
	}
	completed := start
	completed.Sequence = 2
	reference := NodeResources{
		Name: "reference", Eligible: true, Implementation: "reference",
		SelectedChain: snapshotScheduleSelected(6),
		Reference:     []ReferenceObservation{start, completed},
		ReferenceSnapshots: []ReferenceSnapshot{
			{Observation: start, Point: snapshotScheduleReferencePoint(4)},
			{
				Observation: completed, Point: snapshotScheduleReferencePoint(4),
				Completed: true, Seconds: json.RawMessage("0.25"),
			},
		},
		SlotClocks: []RecordedSlotClock{{Schedule: ioProjectionSchedule(base)}},
	}
	recording := &ResourceRecording{
		Window: MeasurementWindow{StartNS: 3, EndNS: 100},
		Nodes: []NodeResources{
			{Name: "dingo", Eligible: true, Implementation: "dingo", SelectedChain: snapshotScheduleSelected(7)},
			reference,
		},
	}
	captures := map[string]*resourceNodeCapture{
		"dingo": {snapshotRows: []experiment.Record{
			scheduledDingoSnapshotRow(t, "profile-snapshot", 5, 7, 7, 8),
		}},
		"reference": {referenceRows: map[uint64]experiment.Record{
			1: {Sequence: 10, ElapsedNS: 6},
			2: {Sequence: 11, ElapsedNS: 7},
		}},
	}

	evidence, err := reduceIOSnapshotSchedule(plan, profile, recording, captures)
	require.NoError(t, err)
	require.EqualValues(t, 7, evidence.Slots[0].Dingo[0].TriggerSlot)
	require.EqualValues(t, 6, evidence.Slots[0].Reference[0].TriggerSlot)

	reference.ReferenceSnapshots = reference.ReferenceSnapshots[:1]
	reference.Reference = reference.Reference[:1]
	recording.Nodes[1] = reference
	_, err = reduceIOSnapshotSchedule(plan, profile, recording, captures)
	require.ErrorContains(t, err, "closed-file population")
}

func TestDingoSnapshotScheduleRejectsInvalidSlotEvidence(t *testing.T) {
	t.Parallel()
	action := runtimeAction{ID: "profile-snapshot"}
	window := MeasurementWindow{StartNS: 3, EndNS: 100}
	tests := []struct {
		name string
		rows []experiment.Record
		want string
	}{
		{
			name: "duplicate scheduled slot",
			rows: []experiment.Record{
				scheduledDingoSnapshotRow(t, action.ID, 5, 5, 5, 8),
				scheduledDingoSnapshotRow(t, action.ID, 5, 6, 6, 9),
			},
			want: "duplicate or out-of-order",
		},
		{
			name: "out-of-order scheduled slot",
			rows: []experiment.Record{
				scheduledDingoSnapshotRow(t, action.ID, 15, 15, 15, 8),
				scheduledDingoSnapshotRow(t, action.ID, 5, 5, 5, 9),
			},
			want: "duplicate or out-of-order",
		},
		{
			name: "trigger before schedule",
			rows: []experiment.Record{
				scheduledDingoSnapshotRow(t, action.ID, 5, 4, 5, 8),
			},
			want: "triggered before its resolved slot",
		},
		{
			name: "manifest before schedule",
			rows: []experiment.Record{
				scheduledDingoSnapshotRow(t, action.ID, 5, 5, 4, 8),
			},
			want: "manifest precedes its resolved slot",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := dingoSnapshotBoundaries("dingo", test.rows, action, window)
			require.ErrorContains(t, err, test.want)
		})
	}
}

func TestReferenceSnapshotScheduleRejectsStartOutsideTargetInterval(t *testing.T) {
	t.Parallel()
	boundaries := []referenceSnapshotBoundary{
		{slot: 15},
		{slot: 15, completed: true},
	}
	_, err := pairReferenceSnapshots(boundaries, []uint64{5}, 10)
	require.ErrorContains(t, err, "resolved chain slot")
}

func TestReferenceSnapshotScheduleRejectsInvalidNativePoints(t *testing.T) {
	t.Parallel()
	point := *snapshotScheduleReferencePoint(4)
	other := point
	other.Hash = strings.Repeat("03", 32)
	tests := map[string]struct {
		startPoint      *ReferencePoint
		completionPoint *ReferencePoint
		want            string
	}{
		"missing start point": {
			completionPoint: &point,
			want:            "lacks its native point",
		},
		"missing completion point": {
			startPoint: &point,
			want:       "lacks its native point",
		},
		"different points": {
			startPoint: &point, completionPoint: &other,
			want: "native points differ",
		},
		"point at schedule": {
			startPoint:      snapshotScheduleReferencePoint(5),
			completionPoint: snapshotScheduleReferencePoint(5),
			want:            "does not precede its resolved chain slot",
		},
		"point after schedule": {
			startPoint:      snapshotScheduleReferencePoint(6),
			completionPoint: snapshotScheduleReferencePoint(6),
			want:            "does not precede its resolved chain slot",
		},
		"genesis point": {
			startPoint:      &ReferencePoint{Genesis: true},
			completionPoint: &ReferencePoint{Genesis: true},
			want:            "uses a genesis point",
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			boundaries := []referenceSnapshotBoundary{
				{slot: 6, point: test.startPoint},
				{slot: 6, point: test.completionPoint, completed: true},
			}
			_, err := pairReferenceSnapshots(boundaries, []uint64{5}, 10)
			if err == nil {
				t.Fatal("accepted invalid reference snapshot native point evidence")
			}
			require.ErrorContains(t, err, test.want)
		})
	}
}
