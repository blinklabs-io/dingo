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
	"encoding/json"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/cbor"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func withRecordedSlotClock(
	t *testing.T,
	rows []experiment.Record,
	edit func(*experiment.Record),
) []experiment.Record {
	t.Helper()
	wire, _ := slotClockFixture(t)
	data, err := json.Marshal(
		map[string]any{
			"point": pcommon.NewPoint(
				43205,
				bytes.Repeat([]byte{0xaa}, 32),
			),
			"epoch":      2,
			"era":        1,
			"slot_clock": wire,
		},
	)
	require.NoError(t, err)
	row := experiment.Record{
		Source:  "node",
		Session: 1,
		Kind:    "epoch.baseline",
		Data:    data,
	}
	if edit != nil {
		edit(&row)
	}
	result := append([]experiment.Record{}, rows[:2]...)
	result = append(result, row)
	return append(result, rows[2:]...)
}

func TestRecordedSlotClockRetainsAcquiredSourceAndExactReplies(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record { return withRecordedSlotClock(t, rows, nil) },
	)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	clocks := result.Nodes[0].SlotClocks
	require.Len(t, clocks, 1)
	require.Empty(t, result.Nodes[0].SlotClockUnavailable)
	require.Equal(t, "node", clocks[0].Source)
	require.EqualValues(t, 1, clocks[0].Generation)
	require.EqualValues(t, 2, clocks[0].Epoch)
	require.EqualValues(t, 1, clocks[0].Era)
	require.EqualValues(t, 43205, clocks[0].Point.Slot)
	require.Greater(t, clocks[0].JournalSequence, uint64(0))
	wire, _ := slotClockFixture(t)
	require.Equal(t, wire, clocks[0].Schedule.Wire)
	require.False(
		t,
		result.UTCWindow.Clock.Synchronized,
		"calendar geometry cannot establish UTC accuracy",
	)
}

func TestRecordedSlotClockRejectsChangedAcquisitionAndSource(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"generation", "unknown source", "era", "epoch", "point", "corrupt history", "duplicate baseline"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			directory := resourceRecordingFixture(
				t,
				false,
				func(rows []experiment.Record) []experiment.Record {
					rows = withRecordedSlotClock(
						t,
						rows,
						func(row *experiment.Record) {
							if name == "generation" {
								row.Session = 2
								return
							}
							if name == "unknown source" {
								row.Source = "other"
								return
							}
							var data map[string]json.RawMessage
							require.NoError(t, json.Unmarshal(row.Data, &data))
							switch name {
							case "era":
								data["era"] = json.RawMessage(`0`)
							case "epoch":
								data["epoch"] = json.RawMessage(`3`)
							case "point":
								data["point"] = json.RawMessage(
									`{"Slot":43205,"Hash":null}`,
								)
							case "corrupt history":
								data["slot_clock"] = json.RawMessage(
									`{"system_start_cbor":"AA==","era_history_cbor":"AA=="}`,
								)
							}
							row.Data, _ = json.Marshal(data)
						},
					)
					if name == "duplicate baseline" {
						rows = append(rows, rows[2])
					}
					return rows
				},
			)
			result, err := ReadResourceRecording(directory)
			require.Error(t, err)
			require.Nil(t, result)
		})
	}
	directory := resourceRecordingFixture(t, false, nil)
	result, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Empty(t, result.Nodes[0].SlotClocks)
	require.Contains(t, result.Nodes[0].SlotClockUnavailable, "not recorded")
}

func TestRecordedSlotClockAcceptsMandatoryFinalLedgerCheckpoint(t *testing.T) {
	t.Parallel()
	directory := resourceRecordingFixture(
		t,
		false,
		func(rows []experiment.Record) []experiment.Record {
			return withRecordedSlotClock(
				t,
				rows,
				func(row *experiment.Record) { row.Kind = "ledger.snapshot" },
			)
		},
	)
	got, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	require.Len(t, got.Nodes[0].SlotClocks, 1)
	require.Equal(t, "ledger.snapshot", got.Nodes[0].SlotClocks[0].Phase)
	require.EqualValues(t, 43205, got.Nodes[0].SlotClocks[0].Point.Slot)
}

func compactClockNodes(t *testing.T) []NodeResources {
	t.Helper()
	wire, _ := slotClockFixture(t)
	empty := []any{
		[]any{uint64(0), uint64(0), uint64(0)},
		[]any{uint64(0), uint64(0), uint64(0)},
		[]any{uint64(21600), uint64(20000), []any{uint64(1)}, uint64(40)},
	}
	active := []any{
		[]any{uint64(0), uint64(0), uint64(0)},
		nil,
		[]any{uint64(500), uint64(1000), []any{uint64(1)}, uint64(40)},
	}
	var err error
	wire.EraHistoryCBOR, err = cbor.Encode([]any{empty, empty, active})
	require.NoError(t, err)
	reference, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	wire.EraHistoryCBOR, err = cbor.Encode([]any{active})
	require.NoError(t, err)
	native, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	point := pcommon.NewPoint(7, bytes.Repeat([]byte{0xaa}, 32))
	return []NodeResources{
		{
			Implementation: "dingo",
			SlotClocks: []RecordedSlotClock{
				{
					Source:          "native",
					Generation:      1,
					JournalSequence: 10,
					Era:             2,
					Point:           point,
					Schedule:        *native,
				},
			},
		},
		{
			Implementation: "reference",
			SlotClocks: []RecordedSlotClock{
				{
					Source:          "reference",
					Generation:      1,
					JournalSequence: 11,
					Era:             2,
					Point:           point,
					Schedule:        *reference,
				},
			},
		},
	}
}

func TestCompactNativeClockRequiresIndependentAcquisitionAtTheSamePoint(
	t *testing.T,
) {
	t.Parallel()
	nodes := compactClockNodes(t)
	require.NoError(t, verifyRecordedClockCorrespondence(nodes))
	clock := nodes[0].SlotClocks[0]
	require.EqualValues(t, 2, clock.Era)
	boundary, err := clock.Schedule.SlotStart(7)
	require.NoError(t, err)
	require.EqualValues(t, 0, boundary.SummaryIndex)
	require.Equal(t, "reference", clock.ReferenceSource)
	require.EqualValues(t, 11, clock.ReferenceJournalSequence)
	require.Len(
		t,
		clock.Schedule.Eras,
		1,
		"the native reply must not gain synthetic eras",
	)
	for _, name := range []string{"missing-reference", "different-hash", "different-slot", "era", "epoch", "system-start", "slot-length", "epoch-length", "finite-horizon"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			nodes := compactClockNodes(t)
			switch name {
			case "missing-reference":
				nodes = nodes[:1]
			case "different-hash":
				nodes[1].SlotClocks[0].Point.Hash = bytes.Repeat(
					[]byte{0xbb},
					32,
				)
			case "different-slot":
				nodes[1].SlotClocks[0].Point.Slot++
			case "era":
				nodes[0].SlotClocks[0].Era--
			case "epoch":
				nodes[0].SlotClocks[0].Epoch++
			case "system-start":
				nodes[0].SlotClocks[0].Schedule.SystemStartPicoseconds = "0"
			case "slot-length":
				nodes[0].SlotClocks[0].Schedule.Eras[0].SlotLengthMS = 2000
			case "epoch-length":
				nodes[0].SlotClocks[0].Schedule.Eras[0].EpochLength = 1000
			case "finite-horizon":
				end := uint64(100)
				nodes[1].SlotClocks[0].Schedule.Eras[2].EndSlot = &end
			}
			require.Error(t, verifyRecordedClockCorrespondence(nodes))
			require.Empty(t, nodes[0].SlotClocks[0].ReferenceSource)
		})
	}
}

func TestRecordedSlotClockHorizonRequiresReferenceIdentity(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{false, true} {
		directory := resourceRecordingFixture(
			t,
			native,
			func(rows []experiment.Record) []experiment.Record {
				return withRecordedSlotClock(
					t,
					rows,
					func(row *experiment.Record) { row.Kind = "epoch.clock_horizon" },
				)
			},
		)
		got, err := ReadResourceRecording(directory)
		if native {
			require.ErrorContains(t, err, "horizon has no reference node")
			continue
		}
		require.NoError(t, err)
		require.Len(t, got.Nodes[0].SlotClocks, 1)
		require.Equal(
			t,
			"epoch.clock_horizon",
			got.Nodes[0].SlotClocks[0].Phase,
		)
	}
}
