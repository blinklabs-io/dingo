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
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
)

// IOResourceValue is one field of locli's Resources accumulator projected onto
// an accepted IO slot. Field retains the pinned Resources record label. A gap
// slot carries gauges and tick shares, while obsolete counter deltas become 0.
type IOResourceValue struct {
	Field       string  `json:"field"`
	Unit        string  `json:"unit"`
	Source      string  `json:"source"`
	Generation  uint64  `json:"generation"`
	Sequence    uint64  `json:"sequence"`
	Gap         bool    `json:"gap"`
	Lower       *string `json:"lower"`
	Upper       *string `json:"upper"`
	Unavailable string  `json:"unavailable"`
}

// IOResourceCDF reproduces locli's standard-centile CDF population for one
// Resources field. Samples retain missing fields in the denominator.
type IOResourceCDF struct {
	Field    string                       `json:"field"`
	Unit     string                       `json:"unit"`
	Samples  []ResourceDistributionSample `json:"samples"`
	Centiles []ScalarWindowQuantile       `json:"centiles"`
}

type ioResourceAccumulatorKind uint8

const (
	ioResourceGauge ioResourceAccumulatorKind = iota
	ioResourceDelta
	ioResourceTickShareKind
)

type ioResourceSpec struct {
	field   string
	input   string
	unit    string
	kind    ioResourceAccumulatorKind
	divisor uint64
}

// This is the IO report subset of Cardano.Unlog.Resources.mkResAccums at the
// pinned source revision. CentiCpu is projected separately through the
// qualified CPU-share join; the GHC-specific mutator and GC tick shares retain
// their original reference Resources population here.
var ioResourceSpecs = []ioResourceSpec{
	{"rCentiGC", "CentiGC", "percent", ioResourceTickShareKind, 1},
	{"rCentiMut", "CentiMut", "percent", ioResourceTickShareKind, 1},
	{"rGcsMajor", "GcsMajor", "collections", ioResourceDelta, 1},
	{"rGcsMinor", "GcsMinor", "collections", ioResourceDelta, 1},
	{"rRSS", "RSS", "MiB", ioResourceGauge, 1_048_576},
	{"rHeap", "Heap", "MiB", ioResourceGauge, 1_048_576},
	{"rLive", "Live", "MiB", ioResourceGauge, 1_048_576},
	{"rAlloc", "Alloc", "MiB", ioResourceDelta, 1_048_576},
	{"rCentiBlkIO", "CentiBlkIO", "percent", ioResourceTickShareKind, 1},
	{"rNetRd", "NetRd", "KiB", ioResourceDelta, 1024},
	{"rNetWr", "NetWr", "KiB", ioResourceDelta, 1024},
	{"rFsRd", "FsRd", "KiB", ioResourceDelta, 1024},
	{"rFsWr", "FsWr", "KiB", ioResourceDelta, 1024},
	{"rThreads", "Threads", "threads", ioResourceGauge, 1},
}

type ioSlotResourceEvent struct {
	slot   uint64
	values []IOResourceValue
}

func optionalReferenceResource(
	observation ReferenceObservation,
	field string,
) (*uint64, error) {
	raw, ok := observation.Fields[field]
	if !ok {
		return nil, nil
	}
	if err := validateReferenceValue(raw, "uint"); err != nil {
		return nil, err
	}
	var value uint64
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	return &value, nil
}

func ioResourceTickShare(
	before, after ReferenceObservation,
	field string,
	model *HostClockModel,
	window *HostWindow,
) (*string, *string, string, error) {
	a, err := optionalReferenceResource(before, field)
	if err != nil {
		return nil, nil, "", err
	}
	b, err := optionalReferenceResource(after, field)
	if err != nil {
		return nil, nil, "", err
	}
	if a == nil || b == nil {
		return nil, nil,
			"optional reference counter absent at an interval endpoint", nil
	}
	if *b < *a {
		return nil, nil, "", errors.New(
			"IO resource cumulative counter decreased",
		)
	}
	if model == nil || window == nil {
		return nil, nil,
			"qualified paired-host clock coverage was not recorded", nil
	}
	from, err := model.Occurrence(before.UTC, before.UTC, *window)
	if err != nil {
		return nil, nil, "", err
	}
	to, err := model.Occurrence(after.UTC, after.UTC, *window)
	if err != nil {
		return nil, nil, "", err
	}
	duration, err := BoundHostDuration(from, to)
	if err != nil {
		return nil, nil, "", err
	}
	if !duration.OrderKnown || duration.LowerNS <= 0 ||
		duration.UpperNS < duration.LowerNS {
		return nil, nil,
			"resource sample lacks qualified positive elapsed bounds", nil
	}
	delta := new(big.Int).SetUint64(*b - *a)
	numerator := new(big.Int).Mul(delta, big.NewInt(1_000_000_000))
	lower := new(big.Rat).SetFrac(numerator, big.NewInt(duration.UpperNS))
	upper := new(big.Rat).SetFrac(numerator, big.NewInt(duration.LowerNS))
	return scalarText(new(big.Rat).SetInt(ceilRat(lower))),
		scalarText(new(big.Rat).SetInt(ceilRat(upper))), "", nil
}

func ioReferenceResourceValue(
	spec ioResourceSpec,
	before *ReferenceObservation,
	after ReferenceObservation,
	model *HostClockModel,
	window *HostWindow,
) (IOResourceValue, error) {
	result := IOResourceValue{
		Field: spec.field, Unit: spec.unit,
		Source: after.Source, Generation: after.Generation, Sequence: after.Sequence,
	}
	current, err := optionalReferenceResource(after, spec.input)
	if err != nil {
		return IOResourceValue{}, err
	}
	if current == nil {
		result.Unavailable = "optional reference Resources field absent"
		return result, nil
	}
	var value uint64
	switch spec.kind {
	case ioResourceGauge:
		value = *current / spec.divisor
	case ioResourceDelta:
		if before == nil {
			value = 0
			break
		}
		previous, err := optionalReferenceResource(*before, spec.input)
		if err != nil {
			return IOResourceValue{}, err
		}
		if previous == nil {
			result.Unavailable = "optional reference counter absent at an interval endpoint"
			return result, nil
		}
		if *current < *previous {
			return IOResourceValue{}, errors.New(
				"IO resource cumulative counter decreased",
			)
		}
		value = (*current - *previous) / spec.divisor
	case ioResourceTickShareKind:
		if before == nil {
			result.Lower, result.Upper = scalarUint(0), scalarUint(0)
			return result, nil
		}
		result.Lower, result.Upper, result.Unavailable, err = ioResourceTickShare(*before, after, spec.input, model, window)
		return result, err
	default:
		return IOResourceValue{}, errors.New("unknown IO resource accumulator")
	}
	result.Lower, result.Upper = scalarUint(value), scalarUint(value)
	return result, nil
}

func ioReferenceResourceEvents(
	node NodeResources,
	schedule SlotClockSchedule,
	model *HostClockModel,
	window *HostWindow,
) ([]ioSlotResourceEvent, error) {
	runtime := slices.Clone(node.ReferenceRuntime)
	slices.SortFunc(runtime, cmpReferenceRuntime)
	var previous *ReferenceObservation
	var generation uint64
	result := make([]ioSlotResourceEvent, 0, len(runtime))
	for _, sample := range runtime {
		o := sample.Observation
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 {
			return nil, errors.New("IO resource CDF crosses source identity")
		}
		if generation != 0 && generation != o.Generation {
			return nil, errors.New("IO resource CDF crosses daemon generations")
		}
		if previous != nil && (previous.Sequence >= o.Sequence ||
			previous.UTC.After(o.UTC)) {
			return nil, errors.New("IO resource CDF crosses source order")
		}
		generation = o.Generation
		slot, err := ioSlotAt(schedule, o.UTC)
		if err != nil {
			return nil, err
		}
		event := ioSlotResourceEvent{slot: slot}
		for _, spec := range ioResourceSpecs {
			value, err := ioReferenceResourceValue(
				spec, previous, o, model, window,
			)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", spec.field, err)
			}
			event.values = append(event.values, value)
		}
		result = append(result, event)
		copy := o
		previous = &copy
	}
	return result, nil
}

func unavailableIOResourceValues(reason string) []IOResourceValue {
	result := make([]IOResourceValue, 0, len(ioResourceSpecs))
	for _, spec := range ioResourceSpecs {
		result = append(result, IOResourceValue{
			Field: spec.field, Unit: spec.unit, Unavailable: reason,
		})
	}
	return result
}

func unavailableIODingoResourceValues() []IOResourceValue {
	result := unavailableIOResourceValues(
		"Dingo process resources retain native counter-interval cadence",
	)
	for i := range result {
		if result[i].Field == "rCentiGC" ||
			result[i].Field == "rCentiMut" {
			result[i].Unavailable = "pinned locli GHC CPU tick shares are unavailable for the Go runtime; Go runtime diagnostics remain separate"
		}
	}
	return result
}

func ioResourceValuesAtSlot(
	event *ioSlotResourceEvent,
	slot uint64,
) []IOResourceValue {
	if event == nil {
		return unavailableIOResourceValues(
			"no resource observation precedes this accepted slot",
		)
	}
	result := make([]IOResourceValue, len(event.values))
	copy(result, event.values)
	if event.slot == slot {
		return result
	}
	for i, spec := range ioResourceSpecs {
		result[i].Gap = true
		if spec.kind == ioResourceDelta && result[i].Unavailable == "" {
			result[i].Lower, result[i].Upper = scalarUint(0), scalarUint(0)
		}
	}
	return result
}

func buildIOResourceCDFs(
	slots []IOSlotCadenceSlot,
) ([]IOResourceCDF, error) {
	result := make([]IOResourceCDF, 0, len(ioResourceSpecs))
	for specIndex, spec := range ioResourceSpecs {
		cdf := IOResourceCDF{Field: spec.field, Unit: spec.unit}
		for _, slot := range slots {
			if len(slot.ResourceValues) != len(ioResourceSpecs) ||
				slot.ResourceValues[specIndex].Field != spec.field {
				return nil, errors.New(
					"IO resource slot has an invalid field set",
				)
			}
			value := slot.ResourceValues[specIndex]
			sample := ResourceDistributionSample{
				Item:   fmt.Sprintf("io_resource/%s/%s", spec.field, slot.ID),
				Source: value.Source, Generation: value.Generation,
				Sequence: value.Sequence, Membership: "inside",
				Lower: value.Lower, Upper: value.Upper,
				Unavailable: value.Unavailable,
				Provenance:  "pinned_io_slot_resource_accumulator",
				Context: map[string]string{
					"field": spec.field,
					"slot":  strconv.FormatUint(slot.Slot, 10),
					"gap":   strconv.FormatBool(value.Gap),
				},
			}
			cdf.Samples = append(cdf.Samples, sample)
		}
		for _, fraction := range ioStandardCentiles() {
			centile, err := BoundScalarWindowQuantile(
				cdf.Samples, fraction.Numerator, fraction.Denominator,
			)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", spec.field, err)
			}
			cdf.Centiles = append(cdf.Centiles, centile)
		}
		result = append(result, cdf)
	}
	return result, nil
}
