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

	"github.com/stretchr/testify/require"
)

func TestReferenceSnapshotsDecodeNativeRealPointThroughReduction(t *testing.T) {
	t.Parallel()
	hash := "75bfc4b620fb058023eb769e98783eaed1aba6f1f715a49b928386e939675ea7"
	raw := referenceFixture(
		t,
		"ChainDB.LedgerEvent.Snapshot.TookSnapshot",
		`{"kind":"TookSnapshot","enclosedTime":{"edge":0.048579429},"tip":"RealPoint (SlotNo 9) `+hash+`"}`,
	)
	observation, err := DecodeReferenceObservation("reference", 1, 7, raw)
	require.NoError(t, err)
	require.NotNil(t, observation)
	rows, err := ReduceReferenceSnapshots(
		[]ReferenceObservation{*observation},
		UTCBound{},
		UTCWindow{},
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, &ReferencePoint{Hash: hash, Slot: 9}, rows[0].Point)
	require.EqualValues(t, 48_579_429, rows[0].DurationLowerNS)
	require.EqualValues(t, 48_579_429, rows[0].DurationUpperNS)
	require.True(t, rows[0].Completed)
	point, err := ParseReferenceSnapshotPoint("RealPoint (SlotNo 0) " + hash)
	require.NoError(t, err)
	require.Equal(t, ReferencePoint{Hash: hash}, point)
	point, err = ParseReferenceSnapshotPoint(hash + "@9")
	require.NoError(t, err)
	require.Equal(t, ReferencePoint{Hash: hash, Slot: 9}, point)
	for _, text := range []string{
		"RealPoint (SlotNo 09) " + hash,
		"RealPoint (SlotNo -1) " + hash,
		"RealPoint (SlotNo 18446744073709551616) " + hash,
		"RealPoint (SlotNo 9) " + hash[:16],
		"RealPoint (SlotNo 9) " + strings.ToUpper(hash),
		"RealPoint (SlotNo 9) " + hash + " ",
	} {
		_, err := ParseReferenceSnapshotPoint(text)
		require.Error(t, err, text)
	}
}

func TestReferenceSnapshotsRetainCompletedWritesAndExactDuration(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	observation := func(sequence uint64, edge string) ReferenceObservation {
		return ReferenceObservation{
			Source:     "reference",
			Generation: 1,
			Sequence:   sequence,
			Namespace:  "ChainDB.LedgerEvent.Snapshot.TookSnapshot",
			UTC:        at.Add(time.Second),
			Fields: map[string]json.RawMessage{
				"enclosedTime": json.RawMessage(`{"edge":` + edge + `}`),
			},
		}
	}
	clock := UTCBound{Synchronized: true, UncertaintyNS: 5}
	window := UTCWindow{Start: at, End: at.Add(2 * time.Second), Clock: clock}
	rows, err := ReduceReferenceSnapshots(
		[]ReferenceObservation{
			observation(1, `"Starting"`),
			observation(2, "0.100000000001"),
		},
		clock,
		window,
	)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.False(t, rows[0].Completed)
	require.Nil(t, rows[0].End)
	require.True(t, rows[1].Completed)
	require.Equal(t, "0.100000000001", string(rows[1].Seconds))
	require.EqualValues(t, 100000000, rows[1].DurationLowerNS)
	require.EqualValues(t, 100000001, rows[1].DurationUpperNS)
	require.Equal(t, at.Add(899999994), rows[1].Start.Earliest)
	require.Equal(t, at.Add(900000005), rows[1].Start.Latest)
	require.Equal(t, at.Add(time.Second-5), rows[1].End.Earliest)
	require.True(t, rows[1].CompletionInside)
	clock.Synchronized = false
	rows, err = ReduceReferenceSnapshots(
		[]ReferenceObservation{observation(2, "0.1")},
		clock,
		window,
	)
	require.NoError(t, err)
	require.True(t, rows[0].Completed)
	require.Nil(t, rows[0].Start)
	require.NotEmpty(t, rows[0].Unavailable)
	for _, edge := range []string{`"Finished"`, `null`, `-1`, `1e100`, `1e-1000000000`, `"0.1"`} {
		rows, err = ReduceReferenceSnapshots(
			[]ReferenceObservation{observation(2, edge)},
			clock,
			window,
		)
		require.Error(t, err, "edge %s", edge)
		require.Nil(t, rows)
	}
	first, second := observation(1, "0.1"), observation(2, "0.1")
	second.Generation = 2
	rows, err = ReduceReferenceSnapshots(
		[]ReferenceObservation{first, second},
		clock,
		window,
	)
	require.Error(t, err)
	require.Nil(t, rows)
}

func TestGHCLiveSnapshotCorrelationRetainsBoundaryAndUnqualifiedRows(
	t *testing.T,
) {
	t.Parallel()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	live := uint64(4096)
	analysis := &GHCCollections{Collections: []GHCCollection{
		{
			Major:      true,
			LiveBytes:  &live,
			LiveEvent:  &GHCEvent{Type: 51},
			DurationNS: 40,
		},
		{Major: false, DurationNS: 20},
	}}
	timings := []GHCCollectionTiming{
		{
			Collection:       0,
			NativeDurationNS: 40,
			Live: &UTCMembership{
				Earliest: at.Add(500),
				Latest:   at.Add(550),
			},
		},
		{Collection: 1, NativeDurationNS: 20},
	}
	snapshot := ReferenceSnapshot{
		Completed:   true,
		Observation: ReferenceObservation{Sequence: 77},
		Start:       &UTCMembership{Earliest: at.Add(100), Latest: at.Add(110)},
		End:         &UTCMembership{Earliest: at.Add(900), Latest: at.Add(910)},
	}
	rows, err := correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.EqualValues(t, 4096, rows[0].LiveBytes)
	require.Equal(t, "during", rows[0].SnapshotRelation)
	require.Equal(t, []uint64{77}, rows[0].SnapshotCompletions)
	require.Equal(t, "during", rows[0].IOSnapshotRelation)
	require.Equal(t, []uint64{77}, rows[0].IOSnapshotCompletions)
	timings[0].Live.Earliest = at.Add(895)
	timings[0].Live.Latest = at.Add(905)
	rows, err = correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Equal(t, "boundary", rows[0].SnapshotRelation)
	timings[0].Live.Earliest = at.Add(910)
	timings[0].Live.Latest = at.Add(920)
	rows, err = correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Equal(t, "outside", rows[0].SnapshotRelation)
	require.Equal(t, "during", rows[0].IOSnapshotRelation)
	require.Equal(t, []uint64{77}, rows[0].IOSnapshotCompletions)
	extendedEnd := snapshot.End.Latest.Add(ioSnapshotAnalysisExtension)
	timings[0].Live.Earliest = extendedEnd
	timings[0].Live.Latest = extendedEnd
	rows, err = correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Equal(t, "outside", rows[0].IOSnapshotRelation)
	require.Empty(t, rows[0].IOSnapshotCompletions)
	definitelyInside := snapshot.End.Earliest.Add(
		ioSnapshotAnalysisExtension - time.Nanosecond,
	)
	timings[0].Live.Earliest = definitelyInside
	timings[0].Live.Latest = definitelyInside
	rows, err = correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Equal(t, "during", rows[0].IOSnapshotRelation)
	timings[0].Live = nil
	timings[0].Unavailable = "clock unavailable"
	rows, err = correlateGHCLiveWithSnapshots(
		analysis,
		timings,
		[]ReferenceSnapshot{snapshot},
	)
	require.NoError(t, err)
	require.Equal(t, "unqualified", rows[0].SnapshotRelation)
	require.Equal(t, "unqualified", rows[0].IOSnapshotRelation)
	require.EqualValues(t, 4096, rows[0].LiveBytes)
	require.EqualValues(t, 40, rows[0].Timing.NativeDurationNS)
	rows, err = correlateGHCLiveWithSnapshots(analysis, timings[:1], nil)
	require.Error(t, err)
	require.Nil(t, rows)
}
