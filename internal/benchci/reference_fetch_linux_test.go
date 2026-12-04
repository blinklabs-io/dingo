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
	"encoding/hex"
	"encoding/json"
	"math/big"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func referenceFetchFixture(
	t *testing.T,
) (ReferenceObservation, []RecordedSlotClock, FetchBodyGraph) {
	t.Helper()
	wire, _ := slotClockFixture(t)
	schedule, err := DecodeSlotClock(wire)
	require.NoError(t, err)
	a, b := bytes.Repeat([]byte{0xaa}, 32), bytes.Repeat([]byte{0xbb}, 32)
	var graph FetchBodyGraph
	require.NoError(
		t,
		graph.Add(
			experiment.RecordedBodyHeader{
				Hash:   a,
				Parent: make([]byte, 32),
				Slot:   43205,
				Number: 10,
				Era:    "Shelley",
			},
		),
	)
	// Equal block numbers do not collapse an epoch-boundary block.
	require.NoError(
		t,
		graph.Add(
			experiment.RecordedBodyHeader{
				Hash:   b,
				Parent: a,
				Slot:   43206,
				Number: 10,
				Era:    "Shelley",
			},
		),
	)
	hash, _ := json.Marshal(hex.EncodeToString(a))
	return ReferenceObservation{
		Namespace: "BlockFetch.Client.CompletedBlockFetch", Source: "node", Generation: 1, Sequence: 10,
		UTC: time.Date(2026, 1, 11, 0, 0, 8, 0, time.UTC),
		Fields: map[string]json.RawMessage{
			"block": hash,
			"delay": json.RawMessage(`1.25`),
		},
	}, []RecordedSlotClock{{Source: "node", Generation: 1, JournalSequence: 70, Point: pcommon.NewPoint(43206, b), Schedule: *schedule}}, graph
}

func TestReferenceFetchReceiptRecoversHandlerEntryBeforeMatchingAndStorage(
	t *testing.T,
) {
	t.Parallel()
	observation, clocks, graph := referenceFetchFixture(t)
	base := time.Date(2026, 1, 11, 0, 0, 5, 0, time.UTC)
	model, err := ReduceHostClockPairs(
		"boot",
		"time:[1]",
		[]experiment.HostClockPair{
			{
				BeforeNS: 999999998,
				AfterNS:  1000000002,
				WallUTC:  base.Add(-time.Second),
			},
			{
				BeforeNS: 6999999998,
				AfterNS:  7000000002,
				WallUTC:  base.Add(5 * time.Second),
			},
		},
	)
	require.NoError(t, err)
	window, err := model.Window(base, base.Add(4*time.Second))
	require.NoError(t, err)
	got, err := ReduceReferenceFetchReceipts(
		[]ReferenceObservation{observation},
		clocks,
		graph,
		model,
		&window,
	)
	require.NoError(t, err)
	require.Len(t, got, 1)
	row := got[0]
	require.Empty(t, row.Unavailable)
	require.Empty(t, row.HostUnavailable)
	require.Equal(t, "typed_block_handler_entry", row.Boundary)
	require.EqualValues(t, 70, row.ClockJournalSequence)
	require.EqualValues(t, 43205, row.Header.Slot)
	require.Equal(t, int64(1249999999), *row.DelayLowerNS)
	require.Equal(t, int64(1250000001), *row.DelayUpperNS)
	require.Equal(t, base.Add(1249999999), *row.WallEarliest)
	require.Equal(t, base.Add(1250000002), *row.WallLatest)
	require.Equal(
		t,
		&HostMembership{
			EarliestNS: 3249999997,
			LatestNS:   3250000004,
			Location:   "inside",
		},
		row.Host,
	)
	require.True(
		t,
		row.WallLatest.Before(row.Observation.UTC),
		"completion log is after matching/storage; it cannot become the receipt boundary",
	)
}

func TestReferenceFetchReceiptRetainsUnavailableAndRejectsSubstitution(
	t *testing.T,
) {
	t.Parallel()
	for _, name := range []string{"missing-delay", "missing-body", "foreign-clock", "different-fork", "same-slot-foreign-point", "broken-parent", "source-order", "after-completion", "conflicting-calendar"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			observation, clocks, graph := referenceFetchFixture(t)
			rows := []ReferenceObservation{observation}
			expected := ""
			fail := false
			switch name {
			case "missing-delay":
				delete(observation.Fields, "delay")
				expected = "delay was not reported"
			case "missing-body":
				graph = FetchBodyGraph{}
				expected = "verified body"
			case "foreign-clock":
				clocks[0].Generation++
				expected = "verified block ancestry"
			case "different-fork":
				clocks[0].Point.Hash = bytes.Repeat([]byte{0xcc}, 32)
				expected = "verified block ancestry"
			case "same-slot-foreign-point":
				clocks[0].Point.Slot = 43205
				expected = "verified block ancestry"
			case "broken-parent":
				h := graph.headers[hex.EncodeToString(clocks[0].Point.Hash)]
				h.Parent = bytes.Repeat([]byte{0xcc}, 32)
				graph.headers[hex.EncodeToString(h.Hash)] = h
				expected = "verified block ancestry"
			case "source-order":
				rows = append(rows, observation)
				fail = true
			case "after-completion":
				observation.UTC = observation.UTC.Add(-5 * time.Second)
				rows[0] = observation
				fail = true
			case "conflicting-calendar":
				other := clocks[0]
				other.Schedule = clocks[0].Schedule
				origin, _ := new(
					big.Int,
				).SetString(other.Schedule.SystemStartPicoseconds, 10)
				origin.Add(origin, big.NewInt(1000))
				other.Schedule.SystemStartPicoseconds = origin.String()
				clocks = append(clocks, other)
				fail = true
			}
			got, err := ReduceReferenceFetchReceipts(
				rows,
				clocks,
				graph,
				nil,
				nil,
			)
			if fail {
				require.Error(t, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Contains(t, got[0].Unavailable, expected)
			require.Nil(t, got[0].WallEarliest)
			require.Nil(t, got[0].Host)
		})
	}
}

func TestReferenceFetchBinary64BoundsPreserveRoundingAndNumericLimits(
	t *testing.T,
) {
	t.Parallel()
	low, high, err := roundedReferenceSeconds(json.RawMessage(`0.1`))
	require.NoError(t, err)
	require.Negative(t, low.Cmp(big.NewRat(1, 10)))
	require.Positive(t, high.Cmp(big.NewRat(1, 10)))
	lo, hi, err := fetchNanosecondsBounds(low, high)
	require.NoError(t, err)
	require.Equal(t, int64(99999999), lo)
	require.Equal(t, int64(100000001), hi)
	for _, raw := range []string{"null", "-1", "1e999", "1e-999", "NaN", "+Inf"} {
		_, _, err := roundedReferenceSeconds(json.RawMessage(raw))
		require.Error(t, err, raw)
	}
	observation, clocks, graph := referenceFetchFixture(t)
	observation.Fields["delay"] = json.RawMessage(`1e100`)
	_, err = ReduceReferenceFetchReceipts(
		[]ReferenceObservation{observation},
		clocks,
		graph,
		nil,
		nil,
	)
	require.ErrorContains(t, err, "nanosecond range")
}

func TestRecordedReferenceFetchRetainsNativeDelayAndUnobservedAncestry(
	t *testing.T,
) {
	t.Parallel()
	observation, _, _ := referenceFetchFixture(t)
	raw, err := json.Marshal(
		map[string]any{
			"at":     time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC),
			"ns":     observation.Namespace,
			"thread": "17",
			"data":   observation.Fields,
		},
	)
	require.NoError(t, err)
	directory := resourceRecordingFixture(t, false, nil, append(raw, '\n'))
	got, err := ReadResourceRecording(directory)
	require.NoError(t, err)
	rows := got.Nodes[0].ReferenceFetchReceipts
	require.Len(t, rows, 1)
	require.Equal(t, "node", rows[0].Observation.Source)
	require.EqualValues(t, 1, rows[0].Observation.Generation)
	require.Equal(t, json.RawMessage(`1.25`), rows[0].DelaySeconds)
	require.Equal(t, int64(1249999999), *rows[0].DelayLowerNS)
	require.Equal(t, int64(1250000001), *rows[0].DelayUpperNS)
	require.Contains(t, rows[0].Unavailable, "verified body")
	require.Nil(t, rows[0].Host)
}

func TestReferenceFetchReceiptUsesVerifiedAppliedClockBeyondStableCheckpoint(
	t *testing.T,
) {
	t.Parallel()
	observation, clocks, graph := referenceFetchFixture(t)
	observation.Fields["block"], _ = json.Marshal(
		hex.EncodeToString(clocks[0].Point.Hash),
	)
	stable := clocks[0]
	stable.Point = pcommon.NewPoint(43205, bytes.Repeat([]byte{0xaa}, 32))
	stable.JournalSequence = 69
	rows, err := ReduceReferenceFetchReceipts(
		[]ReferenceObservation{observation},
		[]RecordedSlotClock{stable},
		graph,
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Contains(t, rows[0].Unavailable, "verified block ancestry")
	clocks[0].Phase = "epoch.clock_horizon"
	rows, err = ReduceReferenceFetchReceipts(
		[]ReferenceObservation{observation},
		append([]RecordedSlotClock{stable}, clocks...),
		graph,
		nil,
		nil,
	)
	require.NoError(t, err)
	require.Empty(t, rows[0].Unavailable)
	require.EqualValues(t, 70, rows[0].ClockJournalSequence)
	require.Equal(
		t,
		time.Date(2026, 1, 11, 0, 0, 7, 249999999, time.UTC),
		*rows[0].WallEarliest,
	)
	require.Equal(
		t,
		time.Date(2026, 1, 11, 0, 0, 7, 250000002, time.UTC),
		*rows[0].WallLatest,
	)
}
