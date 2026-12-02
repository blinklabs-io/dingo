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
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ioHighCPUForgeFixture(
	slots []uint64,
	blockNumbers []uint64,
) *ReferenceForgeAnalysis {
	result := &ReferenceForgeAnalysis{}
	for i, slot := range slots {
		result.Attempts = append(result.Attempts, ReferenceForgeAttempt{
			Slot: slot,
			Observations: []ReferenceObservation{{
				Namespace: "Forge.Loop.BlockContext",
				ForgeContext: &ReferenceForgeContext{
					Slot: slot, BlockNumber: blockNumbers[i],
				},
			}},
		})
	}
	return result
}

func ioHighCPUClockFixture(
	base time.Time,
) (SlotClockSchedule, HostClockModel, HostWindow) {
	schedule := ioProjectionSchedule(base)
	offset := base.UnixNano()
	model := HostClockModel{
		BootID: "boot", TimeNamespace: "time:[1]",
		FirstNS: 0, LastNS: int64(40 * time.Second),
		OffsetLowerNS: offset, OffsetUpperNS: offset,
	}
	window := HostWindow{
		BootID: "boot", TimeNamespace: "time:[1]",
		Start: HostMembership{EarliestNS: 0, LatestNS: 0},
		End: HostMembership{
			EarliestNS: int64(40 * time.Second),
			LatestNS:   int64(40 * time.Second),
		},
	}
	return schedule, model, window
}

func TestIOHighCPUSpansMatchPinnedSlotAndCauseSemantics(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	slots := []uint64{9, 10, 12, 13, 16, 17, 19, 25, 26}
	epochSlots := []uint64{99, 0, 2, 3, 6, 7, 9, 15, 16}
	blockNumbers := []uint64{1, 1, 1, 2, 2, 2, 2, 2, 2}
	states := []*IOSampledCPUShare{
		ioCPUFixture(1, "17/20"),
		ioCPUFixture(2, "1"),
		ioCPUFixture(3, "1"),
		ioCPUFixture(4, "4/5"),
		nil,
		ioCPUFixture(6, "9/10"),
		ioCPUFixture(7, "9/10"),
		ioCPUFixture(8, "9/10"),
		ioCPUFixture(9, "4/5"),
	}
	filtered := IOSlotFilterResult{}
	projection := &IOTransactionProjection{
		SourceRevision: experiment.IOProfileSourceRevision,
	}
	for i, slot := range slots {
		epoch := uint64(1)
		if i == 0 {
			epoch = 0
		}
		id := "slot-" + fmtUint(slot)
		filtered.Accepted = append(filtered.Accepted, IOSlotFilterDecision{
			Row: IOSlotFilterRow{
				ID: id, Slot: slot, Epoch: epoch, EpochSlot: epochSlots[i],
			},
			Accepted: true,
		})
		projection.Slots = append(projection.Slots, IOTransactionProjectionSlot{
			ID: id, Slot: slot, CPU: states[i],
		})
	}
	schedule, model, window := ioHighCPUClockFixture(base)
	snapshots := []ReferenceSnapshotHostTiming{
		{
			Sequence: 7,
			Start: HostMembership{
				EarliestNS: int64(9*time.Second + 200*time.Millisecond),
				LatestNS:   int64(9*time.Second + 200*time.Millisecond),
			},
			End: HostMembership{
				EarliestNS: int64(9*time.Second + 300*time.Millisecond),
				LatestNS:   int64(9*time.Second + 300*time.Millisecond),
			},
		},
		{
			Sequence: 8,
			Start: HostMembership{
				EarliestNS: int64(16*time.Second + 500*time.Millisecond),
				LatestNS:   int64(16*time.Second + 500*time.Millisecond),
			},
			End: HostMembership{
				EarliestNS: int64(16*time.Second + 750*time.Millisecond),
				LatestNS:   int64(16*time.Second + 750*time.Millisecond),
			},
		},
	}
	result, err := ReduceIOHighCPUSpans(
		projection,
		filtered,
		ioHighCPUForgeFixture(slots, blockNumbers),
		snapshots,
		schedule,
		model,
		window,
	)
	require.NoError(t, err)
	require.Equal(t, []uint64{2, 1, 2, 1, 1}, result.SpanSlotCounts)
	require.Equal(t, []uint64{1, 1}, result.EpochTransitionSlotCounts)
	require.Equal(t, []uint64{2, 1}, result.ExtendedSnapshotSlotCounts)
	require.Equal(t, []uint64{1}, result.OtherSlotCounts)
	require.Equal(t, "missing_high", result.Slots[4].CPUState)
	require.Equal(t, "epoch_transition", result.Spans[0].Cause)
	require.EqualValues(t, 2, result.Spans[0].SlotCount)
	require.EqualValues(t, 1, result.Spans[0].ReportedSlotCount)
	require.EqualValues(t, 13, *result.Spans[0].FirstAdoptionSlot)
	require.Equal(t, "epoch_transition", result.Spans[1].Cause)
	require.Equal(t, "extended_snapshot_window", result.Spans[2].Cause)
	require.Equal(t, []uint64{8}, result.Spans[2].SnapshotSequences)
	require.Equal(t, "extended_snapshot_window", result.Spans[3].Cause)
	require.Equal(t, "other", result.Spans[4].Cause)
}

func TestIOHighCPUSpansRejectAmbiguousCPUThreshold(t *testing.T) {
	t.Parallel()
	lower, upper := "21/25", "43/50"
	projection := &IOTransactionProjection{
		SourceRevision: experiment.IOProfileSourceRevision,
		Slots: []IOTransactionProjectionSlot{{
			ID: "slot", Slot: 1,
			CPU: &IOSampledCPUShare{
				Source: "reference", Generation: 1, Sequence: 1,
				LowerCores: &lower, UpperCores: &upper,
			},
		}},
	}
	filtered := IOSlotFilterResult{Accepted: []IOSlotFilterDecision{{
		Row: IOSlotFilterRow{ID: "slot", Slot: 1}, Accepted: true,
	}}}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	schedule, model, window := ioHighCPUClockFixture(base)
	_, err := ReduceIOHighCPUSpans(
		projection,
		filtered,
		ioHighCPUForgeFixture([]uint64{1}, []uint64{1}),
		nil,
		schedule,
		model,
		window,
	)
	require.ErrorIs(t, err, errIOHighCPUUnqualified)
}

func TestPopulateIOHighCPUSpansUsesIntegratedFilterProjection(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	schedule, model, window := ioHighCPUClockFixture(base)
	filtered := IOSlotFilterResult{Accepted: []IOSlotFilterDecision{{
		Row: IOSlotFilterRow{ID: "slot", Slot: 1}, Accepted: true,
	}}}
	recording := ResourceRecording{
		IOChainFilters: &IOChainFilterAnalysis{Slots: filtered},
		HostClock:      &model,
		HostWindow:     &window,
		Nodes: []NodeResources{{
			Name: "reference", Eligible: true, Implementation: "reference",
			IOTransactionProjection: &IOTransactionProjection{
				SourceRevision: experiment.IOProfileSourceRevision,
				Slots: []IOTransactionProjectionSlot{{
					ID: "slot", Slot: 1, CPU: ioCPUFixture(1, "1"),
				}},
			},
			ReferenceRuntime: []ReferenceRuntimeDiagnostics{{
				Observation: ReferenceObservation{
					Source: "reference", Generation: 1,
				},
			}},
			ReferenceForge: ioHighCPUForgeFixture(
				[]uint64{1},
				[]uint64{1},
			),
			SlotClocks: []RecordedSlotClock{{
				Source: "reference", Generation: 1, Schedule: schedule,
			}},
		}},
	}
	require.NoError(t, populateIOHighCPUSpans(&recording))
	require.Empty(t, recording.Nodes[0].IOHighCPUUnavailable)
	require.NotNil(t, recording.Nodes[0].IOHighCPUSpans)
	require.Equal(
		t,
		[]uint64{1},
		recording.Nodes[0].IOHighCPUSpans.OtherSlotCounts,
	)
}
