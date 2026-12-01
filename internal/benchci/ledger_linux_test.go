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

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func ledgerViewFixture(t *testing.T) experiment.NativeObservation {
	t.Helper()
	o := snapshotObservationFixture(t)
	o.Name = "ledger.view.published"
	end := *o.Clock.StartNS
	o.Clock.EndNS = &end
	fields := map[string]any{
		"ledger.old_tip.hash": strings.Repeat(
			"a",
			64,
		), "ledger.old_tip.slot": "190", "ledger.old_tip.number": "4",
		"ledger.new_tip.hash": strings.Repeat(
			"b",
			64,
		), "ledger.new_tip.slot": "210", "ledger.new_tip.number": "5",
		"ledger.epoch": "2", "ledger.previous_generation": "7", "ledger.snapshot_generation": "8", "ledger.context_generation": "6",
		"ledger.rollback_generation": "1", "ledger.chain_generation": "1", "ledger.tip_changed": true,
		"ledger.diagnostics.capture_ns": int64(
			1234,
		), "ledger.utxo_count.available": true, "ledger.utxo_count.source": "live_set_snapshot", "ledger.utxo_count": "37",
		"ledger.density.available": true, "ledger.density": 3.0 / 190.0, "ledger.density.source": "selected_fragment", "ledger.density.requested_window_blocks": 3,
		"ledger.density.window_start.hash": strings.Repeat(
			"c",
			64,
		), "ledger.density.window_start.slot": "20", "ledger.density.window_start.number": "2",
		"ledger.density.window_end.hash": strings.Repeat(
			"b",
			64,
		), "ledger.density.window_end.slot": "210", "ledger.density.window_end.number": "5",
	}
	o.Attributes = make(map[string]json.RawMessage)
	for key, value := range fields {
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		o.Attributes[key] = raw
	}
	return o
}

func TestLedgerViewRetainsItsOwnPointAndPublicationContext(t *testing.T) {
	t.Parallel()
	o := ledgerViewFixture(t)
	got, err := ReduceNativeLedgerView(o)
	require.NoError(t, err)
	require.Equal(t, uint64(37), *got.UTxOCount)
	require.Equal(t, uint64(2), got.Epoch)
	require.Equal(t, uint64(8), got.SnapshotGeneration)
	require.Equal(t, uint64(6), got.ContextGeneration)
	require.Equal(t, int64(1234), got.CaptureNS)
	require.Equal(t, SnapshotPoint{Slot: 210, Number: 5, Hash: strings.Repeat("b", 64)}, got.NewTip)
	require.Equal(t, 3.0/190.0, got.Density.Value)
	require.Equal(t, got.NewTip, got.Density.End)
	require.Equal(t, uint64(20), got.Density.Start.Slot)
	o.Attributes["ledger.old_tip.hash"] = o.Attributes["ledger.new_tip.hash"]
	o.Attributes["ledger.old_tip.slot"] = o.Attributes["ledger.new_tip.slot"]
	o.Attributes["ledger.old_tip.number"] = o.Attributes["ledger.new_tip.number"]
	o.Attributes["ledger.tip_changed"] = json.RawMessage(`false`)
	got, err = ReduceNativeLedgerView(o)
	require.NoError(t, err)
	require.False(t, got.TipChanged)
	require.Equal(t, uint64(8), got.SnapshotGeneration)
	require.Equal(t, uint64(2), got.Epoch)
}

func TestLedgerViewPreservesUnavailableAndFallbackProvenance(t *testing.T) {
	t.Parallel()
	o := ledgerViewFixture(t)
	o.Attributes["ledger.utxo_count.available"] = json.RawMessage(`false`)
	o.Attributes["ledger.utxo_count.source"] = json.RawMessage(`"different_point"`)
	delete(o.Attributes, "ledger.utxo_count")
	o.Attributes["ledger.density.available"] = json.RawMessage(`false`)
	for key := range o.Attributes {
		if key == "ledger.density" ||
			strings.HasPrefix(key, "ledger.density.") && key != "ledger.density.available" {
			delete(o.Attributes, key)
		}
	}
	got, err := ReduceNativeLedgerView(o)
	require.NoError(t, err)
	require.Nil(t, got.UTxOCount)
	require.Equal(t, "different_point", got.CardinalitySource)
	require.Nil(t, got.Density)
	require.NotEmpty(t, got.DensityUnavailable)
	for _, source := range []string{"total_chain_missing_database", "total_chain_no_security_param", "total_chain_tip_unavailable", "total_chain_window_unavailable"} {
		o = ledgerViewFixture(t)
		raw, err := json.Marshal(source)
		require.NoError(t, err)
		o.Attributes["ledger.density.source"] = raw
		o.Attributes["ledger.density"] = json.RawMessage(`0.023809523809523808`)
		o.Attributes["ledger.density.window_start.hash"] = json.RawMessage(`""`)
		o.Attributes["ledger.density.window_start.slot"] = json.RawMessage(`"0"`)
		o.Attributes["ledger.density.window_start.number"] = json.RawMessage(`"0"`)
		got, err = ReduceNativeLedgerView(o)
		require.NoError(t, err)
		require.Equal(t, source, got.Density.Source)
		require.Equal(t, 5.0/210.0, got.Density.Value)
	}
}

func TestLedgerViewRejectsBorrowedOrContradictoryState(t *testing.T) {
	t.Parallel()
	for name, edit := range map[string]func(*experiment.NativeObservation){
		"point":  func(o *experiment.NativeObservation) { o.Attributes["ledger.new_tip.hash"] = json.RawMessage(`"abc"`) },
		"origin": func(o *experiment.NativeObservation) { o.Attributes["ledger.new_tip.hash"] = json.RawMessage(`""`) },
		"generation": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.snapshot_generation"] = json.RawMessage(`"7"`)
		},
		"context": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.context_generation"] = json.RawMessage(`"9"`)
		},
		"tip flag": func(o *experiment.NativeObservation) { o.Attributes["ledger.tip_changed"] = json.RawMessage(`false`) },
		"capture": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.diagnostics.capture_ns"] = json.RawMessage(`-1`)
		},
		"missing count": func(o *experiment.NativeObservation) { delete(o.Attributes, "ledger.utxo_count") },
		"borrowed count": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.utxo_count.available"] = json.RawMessage(`false`)
		},
		"count reason": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.utxo_count.source"] = json.RawMessage(`"different_point"`)
		},
		"density tip": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.density.window_end.hash"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `"`)
		},
		"density value": func(o *experiment.NativeObservation) { o.Attributes["ledger.density"] = json.RawMessage(`0.5`) },
		"density availability": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.density.available"] = json.RawMessage(`false`)
		},
		"density source": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.density.source"] = json.RawMessage(`"guessed"`)
		},
		"density window": func(o *experiment.NativeObservation) {
			o.Attributes["ledger.density.requested_window_blocks"] = json.RawMessage(`0`)
		},
		"wall only": func(o *experiment.NativeObservation) { o.Clock.Monotonic = false },
		"interval":  func(o *experiment.NativeObservation) { end := *o.Clock.EndNS + 1; o.Clock.EndNS = &end },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o := ledgerViewFixture(t)
			edit(&o)
			_, err := ReduceNativeLedgerView(o)
			require.Error(t, err)
		})
	}
}
