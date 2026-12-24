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
	"bytes"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func tardinessFixture(t *testing.T) (NodeResources, UTCBound, UTCWindow, time.Time) {
	t.Helper()
	wire, _ := slotClockFixture(t)
	schedule, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	at := time.Date(2026, 1, 11, 0, 0, 5, 0, time.UTC)
	slot := uint64(43205)
	node := NodeResources{
		Name: "oracle",
		SlotClocks: []RecordedSlotClock{
			{
				Source:          "oracle",
				Generation:      3,
				JournalSequence: 17,
				Point:           pcommon.NewPoint(43205, bytes.Repeat([]byte{1}, 32)),
				Schedule:        *schedule,
			},
		},
		Forge: &NativeForgeAnalysis{Attempts: []NativeForgeAttempt{
			{
				Observation: experiment.NativeObservation{
					Source:   "exporter",
					Sequence: 1,
					StartUTC: at.Add(100 * time.Nanosecond),
				},
				Slot:    &slot,
				Outcome: "not_leader",
			},
			{
				Observation: experiment.NativeObservation{
					Source:   "exporter",
					Sequence: 2,
					StartUTC: at.Add(-100 * time.Nanosecond),
				},
				Slot:    &slot,
				Outcome: "refused",
			},
			{
				Observation: experiment.NativeObservation{
					Source:   "exporter",
					Sequence: 3,
					StartUTC: at,
				},
				Outcome: "refused",
			},
		}},
	}
	return node, UTCBound{
			Synchronized:  true,
			UncertaintyNS: 10,
		}, UTCWindow{
			Start: at.Add(-time.Second),
			End:   at.Add(time.Second),
			Clock: UTCBound{Synchronized: true, UncertaintyNS: 7},
		}, at
}

func TestForgeTardinessPreservesEarlyOffsetsUncertaintyAndAllAttempts(t *testing.T) {
	t.Parallel()
	node, bound, window, _ := tardinessFixture(t)
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.EqualValues(t, 89, *rows[0].LowerNS)
	require.EqualValues(t, 110, *rows[0].UpperNS)
	require.EqualValues(t, -111, *rows[1].LowerNS)
	require.EqualValues(t, -90, *rows[1].UpperNS)
	for i := range 2 {
		require.True(t, rows[i].Inside)
		require.Empty(t, rows[i].Unavailable)
		require.Equal(t, "native_forge_attempt_start", rows[i].Boundary)
		require.Len(t, rows[i].Calendars, 1)
		require.EqualValues(t, 17, rows[i].Calendars[0].JournalSequence)
	}
	require.Nil(t, rows[2].Slot)
	require.Nil(t, rows[2].LowerNS)
	require.NotEmpty(t, rows[2].Unavailable)
	*rows[0].Slot = 0
	rows[0].Calendars[0].Point.Hash[0] = 2
	require.EqualValues(t, 43205, *node.Forge.Attempts[0].Slot)
	require.Equal(t, byte(1), node.SlotClocks[0].Point.Hash[0])
}

func TestForgeTardinessReferenceUsesLoopEntryRatherThanLaterPhase(t *testing.T) {
	t.Parallel()
	node, bound, window, at := tardinessFixture(t)
	node.Forge = nil
	node.ReferenceForge = &ReferenceForgeAnalysis{
		Attempts: []ReferenceForgeAttempt{
			{
				Source:     "oracle",
				Generation: 3,
				Slot:       43205,
				Outcome:    "not_leader",
				Observations: []ReferenceObservation{
					{
						Source:     "oracle",
						Generation: 3,
						Sequence:   11,
						Namespace:  "Forge.Loop.StartLeadershipCheck",
						UTC:        at.Add(100 * time.Nanosecond),
					},
					{
						Source:     "oracle",
						Generation: 3,
						Sequence:   12,
						Namespace:  "Forge.Loop.BlockContext",
						UTC:        at.Add(900 * time.Nanosecond),
					},
				},
			},
		},
	}
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.EqualValues(t, 89, *rows[0].LowerNS)
	require.EqualValues(t, 110, *rows[0].UpperNS)
	require.EqualValues(t, 11, rows[0].Sequence)
	require.Equal(t, "reference_start_leadership_check_trace", rows[0].Boundary)
	node.ReferenceForge.Attempts[0].Observations[0].Namespace = "Forge.Loop.LedgerView"
	_, err = ReduceForgeTardiness(node, 3, bound, window)
	require.Error(t, err)
}

func TestForgeTardinessRetainsUnavailableClocksAndHorizon(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"unsynchronized", "no calendar", "horizon", "missing timestamp"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			node, bound, window, _ := tardinessFixture(t)
			switch cause {
			case "unsynchronized":
				bound.Synchronized = false
			case "no calendar":
				node.SlotClocks = nil
			case "horizon":
				slot := uint64(43210)
				node.Forge.Attempts[0].Slot = &slot
			case "missing timestamp":
				node.Forge.Attempts[0].Observation.StartUTC = time.Time{}
			}
			rows, err := ReduceForgeTardiness(node, 3, bound, window)
			require.NoError(t, err)
			require.Len(t, rows, 3)
			require.Nil(t, rows[0].LowerNS)
			require.Nil(t, rows[0].UpperNS)
			require.Equal(t, cause == "no calendar" || cause == "horizon", rows[0].Inside)
			require.NotEmpty(t, rows[0].Unavailable)
		})
	}
}

func TestForgeTardinessRejectsContradictoryCalendarIdentityAndOverflow(t *testing.T) {
	t.Parallel()
	for _, cause := range []string{"foreign source", "foreign generation", "conflicting calendar", "overflow", "missing sequence", "missing daemon"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			node, bound, window, _ := tardinessFixture(t)
			switch cause {
			case "foreign source":
				node.SlotClocks[0].Source = "other"
			case "foreign generation":
				node.SlotClocks[0].Generation = 4
			case "conflicting calendar":
				other := node.SlotClocks[0]
				value, ok := new(big.Int).SetString(other.Schedule.SystemStartPicoseconds, 10)
				require.True(t, ok)
				other.Schedule.SystemStartPicoseconds = value.Add(value, big.NewInt(1000)).String()
				node.SlotClocks = append(node.SlotClocks, other)
			case "overflow":
				at := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)
				node.Forge.Attempts[0].Observation.StartUTC = at
				window.Start, window.End = at.Add(-time.Second), at.Add(time.Second)
			case "missing sequence":
				node.Forge.Attempts[0].Observation.Sequence = 0
			case "missing daemon":
				node.Name = ""
			}
			_, err := ReduceForgeTardiness(node, 3, bound, window)
			require.Error(t, err)
		})
	}
}

func TestForgeTardinessKeepsWindowBoundaryOccurrences(t *testing.T) {
	t.Parallel()
	node, bound, window, _ := tardinessFixture(t)
	node.Forge.Attempts[0].Observation.StartUTC = window.Start
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.NotNil(t, rows[0].Occurrence)
	require.Equal(t, "boundary", rows[0].Occurrence.Location)
	require.False(t, rows[0].Inside)
	require.NotNil(t, rows[0].LowerNS)
	require.NotNil(t, rows[0].UpperNS)
	require.Empty(t, rows[0].Unavailable)
}

func TestForgeTardinessWindowPopulationSurvivesMissingSlotOrCalendar(t *testing.T) {
	t.Parallel()
	node, bound, window, _ := tardinessFixture(t)
	node.SlotClocks = nil
	rows, err := ReduceForgeTardiness(node, 3, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 3)
	for _, row := range rows {
		require.NotNil(t, row.Occurrence)
		require.Equal(t, "inside", row.Occurrence.Location)
		require.True(t, row.Inside)
		require.Nil(t, row.LowerNS)
		require.Nil(t, row.UpperNS)
		require.NotEmpty(t, row.Unavailable)
	}
}
