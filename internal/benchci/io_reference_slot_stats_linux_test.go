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
	"time"

	"github.com/stretchr/testify/require"
)

func ioReferenceSlotObservation(
	sequence uint64,
	namespace string,
	slot uint64,
	blockNumber uint64,
	at time.Time,
) ReferenceObservation {
	fields := map[string]json.RawMessage{}
	if namespace != "Resources" {
		fields["slot"] = json.RawMessage(fmtUint(slot))
	}
	result := ReferenceObservation{
		Source: "reference", Generation: 1, Sequence: sequence,
		Namespace: namespace, UTC: at, Thread: "forge", Fields: fields,
	}
	if namespace == "Forge.Loop.BlockContext" {
		result.ForgeContext = &ReferenceForgeContext{
			Slot: slot, BlockNumber: blockNumber,
			Format: "observable_spec",
		}
	}
	return result
}

func ioReferenceSlotTimeline(base time.Time) []ReferenceObservation {
	row := func(
		sequence uint64,
		namespace string,
		slot uint64,
		blockNumber uint64,
		offset time.Duration,
	) ReferenceObservation {
		return ioReferenceSlotObservation(
			sequence,
			namespace,
			slot,
			blockNumber,
			base.Add(offset),
		)
	}
	rows := []ReferenceObservation{
		row(1, "Resources", 0, 0, 1050*time.Millisecond),
		row(2, "Forge.Loop.StartLeadershipCheck", 1, 0, 1100*time.Millisecond),
		// The final start wins inside SlotStats before deltification.
		row(3, "Forge.Loop.StartLeadershipCheck", 1, 0, 1200*time.Millisecond),
		row(4, "Forge.Loop.BlockContext", 1, 5, 1300*time.Millisecond),
		// The duplicate context overwrites the retained timestamp.
		row(5, "Forge.Loop.BlockContext", 1, 5, 1350*time.Millisecond),
		row(5, "Forge.Loop.LedgerState", 1, 0, 1500*time.Millisecond),
		row(6, "Forge.Loop.LedgerView", 1, 0, 1700*time.Millisecond),
		row(7, "Forge.Loop.NodeIsLeader", 1, 0, 1900*time.Millisecond),
		// The final decision wins too.
		row(8, "Forge.Loop.NodeNotLeader", 1, 0, 1950*time.Millisecond),
		row(9, "Resources", 0, 0, 2050*time.Millisecond),
		row(10, "Forge.Loop.StartLeadershipCheck", 2, 0, 2100*time.Millisecond),
		row(11, "Forge.Loop.BlockContext", 2, 5, 2200*time.Millisecond),
		row(12, "Forge.Loop.LedgerState", 2, 0, 2300*time.Millisecond),
		row(13, "Forge.Loop.LedgerView", 2, 0, 2500*time.Millisecond),
		row(14, "Forge.Loop.NodeNotLeader", 2, 0, 2600*time.Millisecond),
		row(15, "Resources", 0, 0, 3050*time.Millisecond),
		row(16, "Forge.Loop.StartLeadershipCheck", 3, 0, 3100*time.Millisecond),
		row(17, "Forge.Loop.BlockContext", 3, 6, 3200*time.Millisecond),
		row(18, "Forge.Loop.LedgerState", 3, 0, 3300*time.Millisecond),
		// No ledger view: pinned slLeading falls back to slStarted.
		row(19, "Forge.Loop.NodeNotLeader", 3, 0, 3500*time.Millisecond),
		row(20, "Resources", 0, 0, 4050*time.Millisecond),
	}
	for i := range rows {
		rows[i].Sequence = uint64(i + 1)
	}
	return rows
}

func TestIOSlotCadenceReplaysReferenceSlotStats(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: ioReferenceSlotTimeline(base),
		},
		ioCadenceAccepted(1, 2, 3, 4),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		"reference_slot_stats_timeline",
		result.ReferenceSlotSource,
	)
	require.Empty(t, result.ReferenceSlotUnavailable)
	stats := func(index int) *IOReferenceSlotStats {
		t.Helper()
		require.NotNil(t, result.Slots[index].ReferenceSlotStats)
		return result.Slots[index].ReferenceSlotStats
	}
	require.Equal(t, "1/5", *stats(0).StartedSeconds)
	require.Equal(t, "1/10", *stats(1).StartedSeconds)
	require.Equal(t, "1/10", *stats(2).StartedSeconds)
	require.Nil(t, stats(3).StartedSeconds)
	require.Equal(t, "3/20", *stats(0).BlockContextSeconds)
	require.Equal(t, "3/20", *stats(0).LedgerStateSeconds)
	require.Equal(t, "1/5", *stats(0).LedgerViewSeconds)
	require.Equal(t, "1/4", *stats(0).LeadingSeconds)
	require.Equal(t, "2/5", *stats(2).LeadingSeconds)
	require.Nil(t, stats(2).LedgerViewSeconds)
	require.Nil(t, stats(3).BlockContextSeconds)
	require.Equal(t, []uint64{0, 1, 0, 1}, []uint64{
		*stats(0).BlockGap,
		*stats(1).BlockGap,
		*stats(2).BlockGap,
		*stats(3).BlockGap,
	})
}

func TestIOReferenceBlockGapResetsAtTimelineHead(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []ReferenceObservation{
		ioReferenceSlotObservation(
			1, "Resources", 0, 0, base.Add(time.Second),
		),
		ioReferenceSlotObservation(
			2, "Forge.Loop.BlockContext", 1, 5,
			base.Add(1100*time.Millisecond),
		),
		ioReferenceSlotObservation(
			3, "Resources", 0, 0, base.Add(2*time.Second),
		),
		ioReferenceSlotObservation(
			4, "Resources", 0, 0, base.Add(3*time.Second),
		),
		// The changed context belongs to a past slot. locli advances
		// aLastBlockSlot to the current timeline head, not the event slot.
		ioReferenceSlotObservation(
			5, "Forge.Loop.BlockContext", 2, 6,
			base.Add(3100*time.Millisecond),
		),
		ioReferenceSlotObservation(
			6, "Resources", 0, 0, base.Add(4*time.Second),
		),
	}
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference", Reference: rows,
		},
		ioCadenceAccepted(1, 2, 3, 4),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, []uint64{0, 0, 2, 1}, []uint64{
		*result.Slots[0].ReferenceSlotStats.BlockGap,
		*result.Slots[1].ReferenceSlotStats.BlockGap,
		*result.Slots[2].ReferenceSlotStats.BlockGap,
		*result.Slots[3].ReferenceSlotStats.BlockGap,
	})
}

func TestProjectIOClusterAnalysisReportMapsReferenceSlotStats(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cadence, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: ioReferenceSlotTimeline(base),
		},
		ioCadenceAccepted(1, 2, 3, 4),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	projected, err := ProjectIOClusterAnalysisReport(
		ioProjectionTestReference(t),
		[]IOReportProjectionNode{{Name: "reference", SlotCadence: cadence}},
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfStarted",
		"/cdfBlkCtx",
		"/cdfBlockGap",
		"/cdfLeading",
		"/cdfLgrState",
		"/cdfLgrView",
	} {
		require.True(t, ioProjectionFieldForTest(t, projected, path).Available)
	}
	blockContext := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfBlkCtx",
	)
	require.EqualValues(t, 3, blockContext.Size)
	require.Equal(t, [2]string{"1/10", "3/20"}, blockContext.Range)
	blockGap := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfBlockGap",
	)
	require.EqualValues(t, 4, blockGap.Size)
	require.Equal(t, [2]string{"0", "1"}, blockGap.Range)
	ledgerView := ioProjectionMetricForTest(
		t,
		projected.Report,
		"/cdfLgrView",
	)
	require.EqualValues(t, 2, ledgerView.Size)
	leading := ioProjectionMetricForTest(t, projected.Report, "/cdfLeading")
	require.EqualValues(t, 3, leading.Size)
	require.Equal(t, [2]string{"1/10", "2/5"}, leading.Range)
	started := ioProjectionMetricForTest(t, projected.Report, "/cdfStarted")
	require.EqualValues(t, 3, started.Size)
	require.Equal(t, [2]string{"1/10", "1/5"}, started.Range)
}

func TestProjectIOClusterAnalysisReportKeepsNativeSlotBoundariesDistinct(
	t *testing.T,
) {
	t.Parallel()
	reference := ioProjectionTestReference(t)
	referenceNode := ioProjectionTestNode(
		"reference", []uint64{1}, []string{"1"}, 4,
	)
	zero := uint64(0)
	referenceNode.SlotCadence.ReferenceSlotSource = "reference_slot_stats_timeline"
	referenceNode.SlotCadence.Slots[0].ReferenceSlotStats = &IOReferenceSlotStats{
		StartedSeconds:      new("1/10"),
		BlockContextSeconds: new("1/10"),
		LedgerStateSeconds:  new("1/10"),
		LedgerViewSeconds:   new("1/10"),
		LeadingSeconds:      new("1/10"),
		BlockGap:            &zero,
	}
	dingo := ioProjectionTestNode(
		"dingo", []uint64{1}, []string{"1"}, 4,
	)
	dingo.SlotCadence.ReferenceSlotUnavailable = "pinned locli sequential slot boundaries and carried block-gap state are unavailable for Dingo; native forge spans and precomputation remain separate"
	for _, nodes := range [][]IOReportProjectionNode{
		{dingo},
		{referenceNode, dingo},
	} {
		projected, err := ProjectIOClusterAnalysisReport(reference, nodes)
		require.NoError(t, err)
		for _, path := range []string{
			"/cdfStarted",
			"/cdfBlkCtx",
			"/cdfBlockGap",
			"/cdfLeading",
			"/cdfLgrState",
			"/cdfLgrView",
		} {
			field := ioProjectionFieldForTest(t, projected, path)
			require.False(t, field.Available)
			require.Contains(t, field.Unavailable, "native")
		}
	}
}

func TestIOReferenceSlotStartLatenessPreservesNegativeValue(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := []ReferenceObservation{
		ioReferenceSlotObservation(
			1, "Resources", 0, 0, base.Add(100*time.Millisecond),
		),
		ioReferenceSlotObservation(
			2, "Forge.Loop.StartLeadershipCheck", 1, 0,
			base.Add(900*time.Millisecond),
		),
	}
	result, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference", Reference: rows,
		},
		ioCadenceAccepted(1),
		ioProjectionSchedule(base),
		nil,
		nil,
	)
	require.NoError(t, err)
	stats := result.Slots[0].ReferenceSlotStats
	require.NotNil(t, stats)
	require.Equal(t, "-1/10", *stats.StartedSeconds)
	require.Empty(t, stats.StartedUnavailable)
	projected, err := ProjectIOClusterAnalysisReport(
		ioProjectionTestReference(t),
		[]IOReportProjectionNode{{Name: "reference", SlotCadence: result}},
	)
	require.NoError(t, err)
	field := ioProjectionFieldForTest(t, projected, "/cdfStarted")
	require.True(t, field.Available)
	cdf := ioProjectionMetricForTest(t, projected.Report, "/cdfStarted")
	require.Equal(t, [2]string{"-1/10", "-1/10"}, cdf.Range)

	zero, unavailable, err := ioReferenceSlotStartLateness(
		ioProjectionSchedule(base),
		1,
		base.Add(time.Second),
	)
	require.NoError(t, err)
	require.Empty(t, unavailable)
	require.Equal(t, "0", *zero)

	changed := ioProjectionSchedule(base)
	end := uint64(2)
	changed.Eras[0].EndSlot = &end
	changed.Eras = append(changed.Eras, EraSlotClock{
		Index: 1, BeginSlot: 2, BeginEpoch: 1,
		BeginPicoseconds: "2000000000000",
		EpochLength:      100,
		SlotLengthMS:     2000,
	})
	value, unavailable, err := ioReferenceSlotStartLateness(
		changed,
		2,
		base.Add(2*time.Second),
	)
	require.NoError(t, err)
	require.Nil(t, value)
	require.Contains(t, unavailable, "pinned locli fixed slot geometry")
}

func TestIOReferenceSlotStatsFailClosed(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	schedule := ioProjectionSchedule(base)

	missing, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: ioReferenceSlotTimeline(base),
		},
		ioCadenceAccepted(1, 2, 3, 4, 5),
		schedule,
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		missing.ReferenceSlotUnavailable,
		"does not contain accepted slot 5",
	)

	reversedRows := []ReferenceObservation{
		ioReferenceSlotObservation(
			1, "Resources", 0, 0, base.Add(time.Second),
		),
		ioReferenceSlotObservation(
			2, "Forge.Loop.BlockContext", 1, 1,
			base.Add(1100*time.Millisecond),
		),
		ioReferenceSlotObservation(
			3, "Forge.Loop.StartLeadershipCheck", 1, 0,
			base.Add(1200*time.Millisecond),
		),
	}
	reversed, err := ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: reversedRows,
		},
		ioCadenceAccepted(1),
		schedule,
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Contains(
		t,
		reversed.Slots[0].ReferenceSlotStats.BlockContextUnavailable,
		"reversed",
	)

	changed := ioReferenceSlotTimeline(base)
	changed[1].Generation = 2
	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: changed,
		},
		ioCadenceAccepted(1, 2, 3, 4),
		schedule,
		nil,
		nil,
	)
	require.ErrorContains(t, err, "crosses source order or generation")

	duplicate := ioReferenceSlotTimeline(base)
	duplicate[1].Sequence = duplicate[0].Sequence
	_, err = ReduceIOSlotCadence(
		NodeResources{
			Name: "reference", Implementation: "reference",
			Reference: duplicate,
		},
		ioCadenceAccepted(1, 2, 3, 4),
		schedule,
		nil,
		nil,
	)
	require.ErrorContains(t, err, "crosses source order or generation")
}

func TestProjectIOClusterAnalysisReportRejectsEmptyReferencePhasePopulation(
	t *testing.T,
) {
	t.Parallel()
	zero := uint64(0)
	node := ioProjectionTestNode(
		"reference", []uint64{1}, []string{"1"}, 4,
	)
	node.SlotCadence.ReferenceSlotSource = "reference_slot_stats_timeline"
	node.SlotCadence.Slots[0].ReferenceSlotStats = &IOReferenceSlotStats{
		BlockGap: &zero,
	}
	projected, err := ProjectIOClusterAnalysisReport(
		ioProjectionTestReference(t),
		[]IOReportProjectionNode{node},
	)
	require.NoError(t, err)
	for _, path := range []string{
		"/cdfStarted",
		"/cdfBlkCtx",
		"/cdfLeading",
		"/cdfLgrState",
		"/cdfLgrView",
	} {
		field := ioProjectionFieldForTest(t, projected, path)
		require.False(t, field.Available)
		require.Contains(t, field.Unavailable, "population is empty")
	}
	require.True(t, ioProjectionFieldForTest(
		t,
		projected,
		"/cdfBlockGap",
	).Available)
}
