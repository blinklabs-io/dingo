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
	"errors"
	"math"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeLedgerDensity retains the selected fragment or the actual total-chain
// fallback, including the requested window and both full endpoint positions.
type NativeLedgerDensity struct {
	Value                 float64       `json:"value"`
	Source                string        `json:"source"`
	RequestedWindowBlocks int           `json:"requested_window_blocks"`
	Start                 SnapshotPoint `json:"start"`
	End                   SnapshotPoint `json:"end"`
}

// NativeLedgerView is one immutable publication, including same-tip epoch or
// context changes. It does not turn a selected tip into an applied block event.
type NativeLedgerView struct {
	Observation        experiment.NativeObservation `json:"observation"`
	OldTip             SnapshotPoint                `json:"old_tip"`
	NewTip             SnapshotPoint                `json:"new_tip"`
	Epoch              uint64                       `json:"epoch,string"`
	PreviousGeneration uint64                       `json:"previous_generation,string"`
	SnapshotGeneration uint64                       `json:"snapshot_generation,string"`
	ContextGeneration  uint64                       `json:"context_generation,string"`
	RollbackGeneration uint64                       `json:"rollback_generation,string"`
	ChainGeneration    uint64                       `json:"chain_generation,string"`
	TipChanged         bool                         `json:"tip_changed"`
	CaptureNS          int64                        `json:"capture_ns"`
	UTxOCount          *uint64                      `json:"utxo_count"`
	CardinalitySource  string                       `json:"cardinality_source"`
	Density            *NativeLedgerDensity         `json:"density"`
	DensityUnavailable string                       `json:"density_unavailable"`
}

func nativeLedgerPoint(o experiment.NativeObservation, prefix string) (SnapshotPoint, error) {
	var p SnapshotPoint
	attrs := o.Attributes
	if err := nativeValue(attrs, prefix+".hash", &p.Hash); err != nil {
		return p, err
	}
	var err error
	if p.Slot, err = nativeUnsignedValue(attrs, prefix+".slot"); err != nil {
		return p, err
	}
	if p.Number, err = nativeUnsignedValue(attrs, prefix+".number"); err != nil {
		return p, err
	}
	if p.Hash == "" {
		if p.Slot != 0 || p.Number != 0 {
			return p, errors.New("native ledger origin has a nonzero position")
		}
	} else if !referenceHash(p.Hash) {
		return p, errors.New("native ledger position lacks a full hash")
	}
	return p, nil
}

// ReduceNativeLedgerView binds cardinality and density to the publication's own
// full position and generation. Unavailable values cannot borrow a later view.
func ReduceNativeLedgerView(o experiment.NativeObservation) (NativeLedgerView, error) {
	var r NativeLedgerView
	if o.Name != "ledger.view.published" || o.Source == "" || o.Sequence == 0 {
		return r, errors.New("invalid native ledger publication identity")
	}
	duration, err := o.Clock.DurationNS()
	if err != nil || duration != 0 {
		return r, errors.New("ledger publication lacks its native instantaneous boundary")
	}
	r.Observation = o
	if r.OldTip, err = nativeLedgerPoint(o, "ledger.old_tip"); err != nil {
		return r, err
	}
	if r.NewTip, err = nativeLedgerPoint(o, "ledger.new_tip"); err != nil {
		return r, err
	}
	for key, into := range map[string]*uint64{
		"ledger.epoch": &r.Epoch, "ledger.previous_generation": &r.PreviousGeneration,
		"ledger.snapshot_generation": &r.SnapshotGeneration, "ledger.context_generation": &r.ContextGeneration,
		"ledger.rollback_generation": &r.RollbackGeneration, "ledger.chain_generation": &r.ChainGeneration,
	} {
		value, err := nativeUnsignedValue(o.Attributes, key)
		if err != nil {
			return r, err
		}
		*into = value
	}
	if r.SnapshotGeneration == 0 || r.PreviousGeneration >= r.SnapshotGeneration ||
		r.ContextGeneration == 0 ||
		r.ContextGeneration > r.SnapshotGeneration {
		return r, errors.New("contradictory native ledger publication generations")
	}
	if err := nativeValue(o.Attributes, "ledger.tip_changed", &r.TipChanged); err != nil {
		return r, err
	}
	if r.TipChanged != (r.OldTip != r.NewTip) {
		return r, errors.New("native ledger tip change disagrees with full positions")
	}
	if err := nativeValue(o.Attributes, "ledger.diagnostics.capture_ns", &r.CaptureNS); err != nil {
		return r, err
	}
	if r.CaptureNS < 0 {
		return r, errors.New("negative native ledger diagnostics capture duration")
	}
	var countKnown, densityKnown bool
	if err := nativeValue(o.Attributes, "ledger.utxo_count.available", &countKnown); err != nil {
		return r, err
	}
	if err := nativeValue(o.Attributes, "ledger.utxo_count.source", &r.CardinalitySource); err != nil {
		return r, err
	}
	if r.CardinalitySource == "" || countKnown != (r.CardinalitySource == "live_set_snapshot") {
		return r, errors.New("contradictory native ledger cardinality provenance")
	}
	if countKnown {
		value, err := nativeUnsignedValue(o.Attributes, "ledger.utxo_count")
		if err != nil {
			return r, err
		}
		r.UTxOCount = &value
	} else if _, ok := o.Attributes["ledger.utxo_count"]; ok {
		return r, errors.New("unavailable native ledger cardinality carries a value")
	}
	if err := nativeValue(o.Attributes, "ledger.density.available", &densityKnown); err != nil {
		return r, err
	}
	if !densityKnown {
		for key := range o.Attributes {
			if strings.HasPrefix(key, "ledger.density.") && key != "ledger.density.available" ||
				key == "ledger.density" {
				return r, errors.New("unavailable native density carries borrowed fields")
			}
		}
		r.DensityUnavailable = "native selected-fragment diagnostics unavailable at this published position"
		return r, nil
	}
	d := &NativeLedgerDensity{}
	if err := nativeValue(o.Attributes, "ledger.density", &d.Value); err != nil {
		return r, err
	}
	if err := nativeValue(o.Attributes, "ledger.density.source", &d.Source); err != nil {
		return r, err
	}
	if err := nativeValue(o.Attributes, "ledger.density.requested_window_blocks", &d.RequestedWindowBlocks); err != nil {
		return r, err
	}
	if d.Start, err = nativeLedgerPoint(o, "ledger.density.window_start"); err != nil {
		return r, err
	}
	if d.End, err = nativeLedgerPoint(o, "ledger.density.window_end"); err != nil {
		return r, err
	}
	if d.End != r.NewTip || d.RequestedWindowBlocks < 0 || d.Value < 0 || math.IsInf(d.Value, 0) ||
		math.IsNaN(d.Value) {
		return r, errors.New("native density differs from its full published position or window")
	}
	var expected float64
	switch d.Source {
	case "selected_fragment":
		if d.RequestedWindowBlocks == 0 || d.Start.Hash == "" || d.Start.Slot > d.End.Slot ||
			d.Start.Number > d.End.Number {
			return r, errors.New("invalid native selected density fragment")
		}
		first := max(d.Start.Number, uint64(1))
		if d.End.Slot > d.Start.Slot && d.End.Number > first {
			expected = float64(d.End.Number-first) / float64(d.End.Slot-d.Start.Slot)
		}
	case "genesis":
		if r.NewTip != (SnapshotPoint{}) || d.Start != (SnapshotPoint{}) {
			return r, errors.New("native genesis density carries a block position")
		}
	case "zero_height":
		if d.End.Slot != 0 && d.End.Number != 0 {
			return r, errors.New("native zero-height density is not at zero height")
		}
	case "total_chain_missing_database",
		"total_chain_no_security_param",
		"total_chain_tip_unavailable",
		"total_chain_window_unavailable":
		if d.Start != (SnapshotPoint{}) {
			return r, errors.New("native total-chain fallback carries a fragment start")
		}
		if d.End.Slot != 0 {
			expected = float64(d.End.Number) / float64(d.End.Slot)
		}
	default:
		return r, errors.New("unknown native density source")
	}
	if d.Value != expected {
		return r, errors.New(
			"native density value disagrees with its declared fragment or fallback",
		)
	}
	r.Density = d
	return r, nil
}
