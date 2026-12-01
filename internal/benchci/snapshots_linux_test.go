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
	"io"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func snapshotObservationFixture(t *testing.T) experiment.NativeObservation {
	t.Helper()
	var observation experiment.NativeObservation
	err := experiment.CaptureStream(
		bytes.NewReader(resourceNativeStream(t)),
		io.Discard,
		experiment.NewJournal(io.Discard),
		"node.stdout",
		1,
		func(row experiment.JSONRecord) error {
			values, err := experiment.NativeObservations(row.Raw)
			if err != nil {
				return err
			}
			for _, value := range values {
				if value.Name == "snapshot.local" {
					observation = value
				}
			}
			return nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, "snapshot.local", observation.Name)
	return observation
}

func TestLocalSnapshotOutcomesKeepTheirOwnNativeDurations(t *testing.T) {
	t.Parallel()
	for _, outcome := range []string{"completed", "failed", "cancelled"} {
		observation := snapshotObservationFixture(t)
		observation.Attributes["snapshot.outcome"], _ = json.Marshal(outcome)
		observation.Attributes["snapshot.finalized"], _ = json.Marshal(
			outcome == "completed",
		)
		snapshot, err := ReduceNativeSnapshot(observation)
		require.NoError(t, err)
		require.Equal(t, outcome, snapshot.Outcome)
		require.Equal(t, outcome == "completed", snapshot.Finalized)
		require.EqualValues(t, 5_000_000, snapshot.DurationNS)
		observation.EndUTC = observation.StartUTC.Add(-time.Hour)
		snapshot, err = ReduceNativeSnapshot(observation)
		require.NoError(t, err)
		require.EqualValues(
			t,
			5_000_000,
			snapshot.DurationNS,
			"a UTC correction cannot replace local monotonic timing",
		)
		raw, err := json.Marshal(snapshot)
		require.NoError(t, err)
		var decoded NativeSnapshot
		require.NoError(t, json.Unmarshal(raw, &decoded))
		require.Equal(t, snapshot, decoded)
	}
}

func TestLocalSnapshotCannotBorrowSuccessTimingOrLedgerPoint(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*experiment.NativeObservation){
		"RPC acceptance":   func(o *experiment.NativeObservation) { o.Name = "snapshot.accepted" },
		"missing duration": func(o *experiment.NativeObservation) { delete(o.Attributes, "snapshot.duration_ns") },
		"null duration":    func(o *experiment.NativeObservation) { o.Attributes["snapshot.duration_ns"] = json.RawMessage(`null`) },
		"mismatched duration": func(o *experiment.NativeObservation) {
			o.Attributes["snapshot.duration_ns"] = json.RawMessage(`5000001`)
		},
		"wall-only timing":             func(o *experiment.NativeObservation) { o.Clock.Monotonic = false },
		"success without finalization": func(o *experiment.NativeObservation) { o.Attributes["snapshot.finalized"] = json.RawMessage(`false`) },
		"failed durable flag":          func(o *experiment.NativeObservation) { o.Attributes["snapshot.outcome"] = json.RawMessage(`"failed"`) },
		"unknown outcome": func(o *experiment.NativeObservation) {
			o.Attributes["snapshot.outcome"] = json.RawMessage(`"accepted"`)
		},
		"borrowed tip":      func(o *experiment.NativeObservation) { o.Attributes["snapshot.tip_known"] = json.RawMessage(`false`) },
		"missing full hash": func(o *experiment.NativeObservation) { delete(o.Attributes, "snapshot.tip_hash") },
		"abbreviated hash":  func(o *experiment.NativeObservation) { o.Attributes["snapshot.tip_hash"] = json.RawMessage(`"abcdef"`) },
		"noncanonical slot": func(o *experiment.NativeObservation) { o.Attributes["snapshot.tip_slot"] = json.RawMessage(`"042"`) },
	} {
		t.Run(name, func(t *testing.T) {
			observation := snapshotObservationFixture(t)
			edit(&observation)
			_, err := ReduceNativeSnapshot(observation)
			require.Error(t, err)
		})
	}
	observation := snapshotObservationFixture(t)
	observation.Attributes["snapshot.tip_known"] = json.RawMessage(`false`)
	for _, key := range []string{"snapshot.tip_slot", "snapshot.tip_block_number", "snapshot.tip_hash"} {
		delete(observation.Attributes, key)
	}
	snapshot, err := ReduceNativeSnapshot(observation)
	require.NoError(t, err)
	require.Nil(t, snapshot.Point)
	observation = snapshotObservationFixture(t)
	observation.Attributes["snapshot.tip_slot"] = json.RawMessage(`"0"`)
	observation.Attributes["snapshot.tip_block_number"] = json.RawMessage(`"0"`)
	observation.Attributes["snapshot.tip_hash"] = json.RawMessage(`""`)
	observation.Attributes["snapshot.duration_ns"] = json.RawMessage(`0`)
	end := *observation.Clock.StartNS
	observation.Clock.EndNS = &end
	observation.EndUTC = observation.StartUTC
	snapshot, err = ReduceNativeSnapshot(observation)
	require.NoError(t, err)
	require.Zero(t, snapshot.DurationNS)
	require.Equal(t, &SnapshotPoint{}, snapshot.Point)
}

func TestNativeAttributeTypeErrorRetainsItsKeyAndCause(t *testing.T) {
	observation := snapshotObservationFixture(t)
	observation.Attributes["snapshot.duration_ns"] = json.RawMessage(
		`"5000000"`,
	)
	_, err := ReduceNativeSnapshot(observation)
	require.ErrorContains(t, err, "snapshot.duration_ns")
	var cause *json.UnmarshalTypeError
	require.ErrorAs(t, err, &cause)
}
