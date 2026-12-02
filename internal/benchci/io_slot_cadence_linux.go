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
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// IOSlotLedgerDensity retains the selected fragment that produced one density
// value. End is the same full point as the immutable ledger publication.
type IOSlotLedgerDensity struct {
	Source                string        `json:"source"`
	PublicationSequence   uint64        `json:"publication_sequence"`
	SnapshotGeneration    uint64        `json:"snapshot_generation"`
	RequestedWindowBlocks int           `json:"requested_window_blocks"`
	Value                 float64       `json:"value"`
	Start                 SnapshotPoint `json:"start"`
	End                   SnapshotPoint `json:"end"`
}

// IOSlotSnapshotCompletion retains locli's per-slot snapshot summary. Count
// includes every completed write attributed to the slot; DurationSeconds and
// SourceSequence identify the final completion because SlotStats.slSnapshot is
// overwritten when several completions occur in one slot.
type IOSlotSnapshotCompletion struct {
	Count           uint64          `json:"count,string"`
	SourceSequence  uint64          `json:"source_sequence,string"`
	DurationSeconds json.RawMessage `json:"duration_seconds"`
}

// IOSlotCadenceSlot is one accepted IO slot. ResourceCPU follows locli's
// carried per-slot resource cadence. MempoolTransactions follows only the
// reference AddedTx/RemoveTxs population; the external atomic sampler remains
// a separate result. Density requires a same-publication selected fragment.
type IOSlotCadenceSlot struct {
	ID                       string                    `json:"id"`
	Slot                     uint64                    `json:"slot,string"`
	ResourceCPU              *IOSampledCPUShare        `json:"resource_cpu"`
	ResourceUnavailable      string                    `json:"resource_unavailable"`
	ResourceValues           []IOResourceValue         `json:"resource_values"`
	MempoolTransactions      *uint64                   `json:"mempool_transactions"`
	MempoolSourceSequence    *uint64                   `json:"mempool_source_sequence"`
	MempoolUnavailable       string                    `json:"mempool_unavailable"`
	SelectedFragmentDensity  *IOSlotLedgerDensity      `json:"selected_fragment_density"`
	LedgerDensityUnavailable string                    `json:"ledger_density_unavailable"`
	Snapshot                 *IOSlotSnapshotCompletion `json:"snapshot"`
}

// IOSlotCadenceAnalysis projects only IO-compatible cadence onto the integrated
// accepted slot population. Native process, runtime, mempool and ledger
// distributions retain their existing names and populations.
type IOSlotCadenceAnalysis struct {
	SourceRevision      string              `json:"source_revision"`
	Slots               []IOSlotCadenceSlot `json:"slots"`
	ResourceCDFs        []IOResourceCDF     `json:"resource_cdfs"`
	SnapshotSource      string              `json:"snapshot_source"`
	SnapshotUnavailable string              `json:"snapshot_unavailable"`
}

type ioSlotCPUEvent struct {
	slot   uint64
	sample *IOSampledCPUShare
}

type ioSlotMempoolEvent struct {
	slot     uint64
	sequence uint64
	count    uint64
}

type ioSlotDensityEvent struct {
	slot        uint64
	density     *IOSlotLedgerDensity
	unavailable string
}

type ioSlotSnapshotEvent struct {
	slot     uint64
	sequence uint64
	duration json.RawMessage
}

func cloneIOSampledCPUShare(value *IOSampledCPUShare) *IOSampledCPUShare {
	if value == nil {
		return nil
	}
	result := *value
	if value.LowerCores != nil {
		lower := *value.LowerCores
		result.LowerCores = &lower
	}
	if value.UpperCores != nil {
		upper := *value.UpperCores
		result.UpperCores = &upper
	}
	return &result
}

func ioAcceptedCadenceSlots(
	filtered IOSlotFilterResult,
) ([]IOSlotCadenceSlot, error) {
	if len(filtered.Accepted) == 0 {
		return nil, errors.New("IO slot cadence has no accepted slots")
	}
	result := make([]IOSlotCadenceSlot, 0, len(filtered.Accepted))
	for i, decision := range filtered.Accepted {
		if !decision.Accepted || decision.Row.ID == "" ||
			i > 0 && decision.Row.Slot <= filtered.Accepted[i-1].Row.Slot {
			return nil, errors.New(
				"IO slot cadence received reordered or invalid accepted slots",
			)
		}
		result = append(result, IOSlotCadenceSlot{
			ID: decision.Row.ID, Slot: decision.Row.Slot,
		})
	}
	return result, nil
}

func ioReferenceCPUEventsQualified(
	node NodeResources,
	schedule SlotClockSchedule,
	model HostClockModel,
	window HostWindow,
) ([]ioSlotCPUEvent, error) {
	runtime := slices.Clone(node.ReferenceRuntime)
	slices.SortFunc(runtime, cmpReferenceRuntime)
	type sourceGeneration struct {
		source     string
		generation uint64
	}
	previous := make(map[sourceGeneration]ReferenceObservation)
	var generation uint64
	var result []ioSlotCPUEvent
	for _, sample := range runtime {
		o := sample.Observation
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 {
			return nil, errors.New(
				"IO resource cadence crosses source identity",
			)
		}
		if generation != 0 && generation != o.Generation {
			return nil, errors.New(
				"IO resource cadence crosses daemon generations",
			)
		}
		generation = o.Generation
		slot, err := ioSlotAt(schedule, o.UTC)
		if err != nil {
			return nil, err
		}
		key := sourceGeneration{o.Source, o.Generation}
		before, ok := previous[key]
		previous[key] = o
		current := &IOSampledCPUShare{
			Source: o.Source, Generation: o.Generation, Sequence: o.Sequence,
			Unavailable: "first cumulative resource observation is only a baseline",
		}
		if ok {
			current, err = ioReferenceCPUShare(before, o, model, window)
			if err != nil {
				return nil, err
			}
		}
		result = append(result, ioSlotCPUEvent{slot: slot, sample: current})
	}
	return result, nil
}

func referenceMempoolCount(o ReferenceObservation) (uint64, error) {
	if o.Namespace != "Mempool.AddedTx" &&
		o.Namespace != "Mempool.RemoveTxs" {
		return 0, errors.New(
			"reference observation is not a mempool size update",
		)
	}
	var size struct {
		NumTxs uint64 `json:"numTxs"`
	}
	if err := json.Unmarshal(o.Fields["mempoolSize"], &size); err != nil {
		return 0, err
	}
	return size.NumTxs, nil
}

func ioReferenceMempoolEvents(
	node NodeResources,
	schedule SlotClockSchedule,
) ([]ioSlotMempoolEvent, error) {
	rows := slices.Clone(node.Reference)
	slices.SortFunc(rows, func(a, b ReferenceObservation) int {
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	currentSlot := uint64(0)
	hasCurrentSlot := false
	var generation uint64
	var previousSequence uint64
	var result []ioSlotMempoolEvent
	for _, o := range rows {
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 ||
			o.Sequence <= previousSequence {
			return nil, errors.New("IO mempool cadence crosses source order")
		}
		if generation != 0 && generation != o.Generation {
			return nil, errors.New(
				"IO mempool cadence crosses daemon generations",
			)
		}
		generation = o.Generation
		previousSequence = o.Sequence
		switch o.Namespace {
		case "Resources":
			slot, err := ioSlotAt(schedule, o.UTC)
			if err != nil {
				return nil, err
			}
			if slot >= currentSlot {
				currentSlot = slot
				hasCurrentSlot = true
			}
		case "Forge.Loop.StartLeadershipCheck":
			var slot uint64
			if err := json.Unmarshal(o.Fields["slot"], &slot); err != nil {
				return nil, err
			}
			if slot >= currentSlot {
				currentSlot = slot
				hasCurrentSlot = true
			}
		case "Mempool.AddedTx", "Mempool.RemoveTxs":
			if !hasCurrentSlot {
				continue
			}
			count, err := referenceMempoolCount(o)
			if err != nil {
				return nil, err
			}
			result = append(result, ioSlotMempoolEvent{
				slot: currentSlot, sequence: o.Sequence, count: count,
			})
		}
	}
	return result, nil
}

func ioReferenceSnapshotEvents(
	node NodeResources,
	schedule SlotClockSchedule,
) ([]ioSlotSnapshotEvent, error) {
	snapshots := make(
		map[uint64]ReferenceSnapshot,
		len(node.ReferenceSnapshots),
	)
	for _, snapshot := range node.ReferenceSnapshots {
		o := snapshot.Observation
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 {
			return nil, errors.New(
				"IO snapshot cadence crosses source identity",
			)
		}
		if _, exists := snapshots[o.Sequence]; exists {
			return nil, errors.New(
				"IO snapshot cadence has duplicate source sequence",
			)
		}
		snapshots[o.Sequence] = snapshot
	}
	rows := slices.Clone(node.Reference)
	slices.SortFunc(rows, func(a, b ReferenceObservation) int {
		return cmp.Compare(a.Sequence, b.Sequence)
	})
	currentSlot := uint64(0)
	hasCurrentSlot := false
	var generation uint64
	var previousSequence uint64
	var result []ioSlotSnapshotEvent
	for _, o := range rows {
		if o.Source != node.Name || o.Generation == 0 || o.Sequence == 0 ||
			o.Sequence <= previousSequence {
			return nil, errors.New("IO snapshot cadence crosses source order")
		}
		if generation != 0 && generation != o.Generation {
			return nil, errors.New(
				"IO snapshot cadence crosses daemon generations",
			)
		}
		generation = o.Generation
		previousSequence = o.Sequence
		switch o.Namespace {
		case "Resources":
			slot, err := ioSlotAt(schedule, o.UTC)
			if err != nil {
				return nil, err
			}
			if slot >= currentSlot {
				currentSlot = slot
				hasCurrentSlot = true
			}
		case "Forge.Loop.StartLeadershipCheck":
			var slot uint64
			if err := json.Unmarshal(o.Fields["slot"], &slot); err != nil {
				return nil, err
			}
			if slot >= currentSlot {
				currentSlot = slot
				hasCurrentSlot = true
			}
		case "ChainDB.LedgerEvent.Snapshot.TookSnapshot":
			snapshot, ok := snapshots[o.Sequence]
			if !ok {
				return nil, errors.New(
					"IO snapshot cadence lacks reduced source observation",
				)
			}
			if snapshot.Completed && len(snapshot.Seconds) == 0 {
				return nil, errors.New(
					"IO snapshot cadence has a completed write without duration",
				)
			}
			if !snapshot.Completed || !hasCurrentSlot {
				continue
			}
			result = append(result, ioSlotSnapshotEvent{
				slot: currentSlot, sequence: o.Sequence,
				duration: slices.Clone(snapshot.Seconds),
			})
		}
	}
	return result, nil
}

func ioNativeDensityEvents(
	node NodeResources,
	schedule SlotClockSchedule,
) ([]ioSlotDensityEvent, error) {
	views := slices.Clone(node.LedgerViews)
	slices.SortFunc(views, func(a, b NativeLedgerView) int {
		if order := a.Observation.EndUTC.Compare(b.Observation.EndUTC); order != 0 {
			return order
		}
		return cmp.Compare(a.Observation.Sequence, b.Observation.Sequence)
	})
	var result []ioSlotDensityEvent
	for _, view := range views {
		o := view.Observation
		if o.Source != node.Name || o.Sequence == 0 {
			return nil, errors.New("IO ledger cadence crosses source identity")
		}
		slot, err := ioSlotAt(schedule, o.EndUTC)
		if err != nil {
			return nil, err
		}
		event := ioSlotDensityEvent{
			slot:        slot,
			unavailable: view.DensityUnavailable,
		}
		if view.Density == nil {
			if event.unavailable == "" {
				event.unavailable = "ledger publication has no density evidence"
			}
		} else if view.Density.Source != "selected_fragment" {
			event.unavailable = "ledger density is not a selected-fragment window: " +
				view.Density.Source
		} else if view.Density.End != view.NewTip ||
			view.Density.RequestedWindowBlocks <= 0 ||
			view.Density.Start.Hash == "" {
			return nil, errors.New(
				"IO ledger density is not bound to its published fragment",
			)
		} else {
			event.density = &IOSlotLedgerDensity{
				Source:                view.Density.Source,
				PublicationSequence:   o.Sequence,
				SnapshotGeneration:    view.SnapshotGeneration,
				RequestedWindowBlocks: view.Density.RequestedWindowBlocks,
				Value:                 view.Density.Value,
				Start:                 view.Density.Start,
				End:                   view.Density.End,
			}
		}
		result = append(result, event)
	}
	return result, nil
}

func ReduceIOSlotCadence(
	node NodeResources,
	filtered IOSlotFilterResult,
	schedule SlotClockSchedule,
	model *HostClockModel,
	window *HostWindow,
) (*IOSlotCadenceAnalysis, error) {
	slots, err := ioAcceptedCadenceSlots(filtered)
	if err != nil {
		return nil, err
	}
	result := &IOSlotCadenceAnalysis{
		SourceRevision: experiment.IOProfileSourceRevision,
		Slots:          slots,
	}
	for _, slot := range slots {
		if _, err := ioSlotLength(schedule, slot.Slot); err != nil {
			return nil, err
		}
	}
	var cpuEvents []ioSlotCPUEvent
	var resourceEvents []ioSlotResourceEvent
	var mempoolEvents []ioSlotMempoolEvent
	var densityEvents []ioSlotDensityEvent
	var snapshotEvents []ioSlotSnapshotEvent
	switch node.Implementation {
	case "reference":
		resourceEvents, err = ioReferenceResourceEvents(
			node, schedule, model, window,
		)
		if err != nil {
			return nil, err
		}
		if model != nil && window != nil {
			cpuEvents, err = ioReferenceCPUEventsQualified(
				node, schedule, *model, *window,
			)
			if err != nil {
				return nil, err
			}
		}
		mempoolEvents, err = ioReferenceMempoolEvents(node, schedule)
		if err != nil {
			return nil, err
		}
		snapshotEvents, err = ioReferenceSnapshotEvents(node, schedule)
		if err != nil {
			return nil, err
		}
		result.SnapshotSource = "reference_closed_files"
	case "dingo":
		densityEvents, err = ioNativeDensityEvents(node, schedule)
		if err != nil {
			return nil, err
		}
		result.SnapshotUnavailable = "Dingo durable snapshot completions retain native semantics"
	default:
		return nil, errors.New("IO slot cadence has an unknown implementation")
	}

	var cpu *IOSampledCPUShare
	var resources *ioSlotResourceEvent
	var mempool *ioSlotMempoolEvent
	var density *ioSlotDensityEvent
	cpuIndex, resourceIndex, mempoolIndex, densityIndex, snapshotIndex := 0, 0, 0, 0, 0
	for i := range result.Slots {
		slot := &result.Slots[i]
		for cpuIndex < len(cpuEvents) && cpuEvents[cpuIndex].slot <= slot.Slot {
			cpu = cpuEvents[cpuIndex].sample
			cpuIndex++
		}
		for resourceIndex < len(resourceEvents) &&
			resourceEvents[resourceIndex].slot <= slot.Slot {
			event := resourceEvents[resourceIndex]
			resources = &event
			resourceIndex++
		}
		for mempoolIndex < len(mempoolEvents) &&
			mempoolEvents[mempoolIndex].slot <= slot.Slot {
			event := mempoolEvents[mempoolIndex]
			mempool = &event
			mempoolIndex++
		}
		for densityIndex < len(densityEvents) &&
			densityEvents[densityIndex].slot <= slot.Slot {
			event := densityEvents[densityIndex]
			density = &event
			densityIndex++
		}
		for snapshotIndex < len(snapshotEvents) &&
			snapshotEvents[snapshotIndex].slot < slot.Slot {
			snapshotIndex++
		}
		for snapshotIndex < len(snapshotEvents) &&
			snapshotEvents[snapshotIndex].slot == slot.Slot {
			event := snapshotEvents[snapshotIndex]
			if slot.Snapshot == nil {
				slot.Snapshot = &IOSlotSnapshotCompletion{}
			}
			slot.Snapshot.Count++
			slot.Snapshot.SourceSequence = event.sequence
			slot.Snapshot.DurationSeconds = slices.Clone(event.duration)
			snapshotIndex++
		}
		if node.Implementation == "reference" {
			slot.ResourceValues = ioResourceValuesAtSlot(resources, slot.Slot)
			if model == nil || window == nil {
				slot.ResourceUnavailable = "qualified paired-host clock coverage was not recorded"
			} else if cpu == nil {
				slot.ResourceUnavailable = "no resource observation precedes this accepted slot"
			} else {
				slot.ResourceCPU = cloneIOSampledCPUShare(cpu)
				slot.ResourceUnavailable = cpu.Unavailable
			}
			if mempool == nil {
				slot.MempoolUnavailable = "no AddedTx or RemoveTxs state precedes this accepted slot"
			} else {
				count, sequence := mempool.count, mempool.sequence
				slot.MempoolTransactions = &count
				slot.MempoolSourceSequence = &sequence
			}
			slot.LedgerDensityUnavailable = "reference LedgerMetrics omits selected-fragment window endpoints"
		} else {
			slot.ResourceValues = unavailableIOResourceValues(
				"Dingo process resources retain native counter-interval cadence",
			)
			slot.ResourceUnavailable = "Dingo process resources retain native counter-interval cadence"
			slot.MempoolUnavailable = "Dingo mempool observations retain atomic acquisition cadence"
			if density == nil {
				slot.LedgerDensityUnavailable = "no ledger publication precedes this accepted slot"
			} else if density.density == nil {
				slot.LedgerDensityUnavailable = density.unavailable
			} else {
				copy := *density.density
				slot.SelectedFragmentDensity = &copy
			}
		}
	}
	result.ResourceCDFs, err = buildIOResourceCDFs(result.Slots)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func populateIOSlotCadence(recording *ResourceRecording) error {
	if recording.IOChainFilters == nil {
		return nil
	}
	for i := range recording.Nodes {
		node := &recording.Nodes[i]
		if !node.Eligible {
			continue
		}
		node.IOSlotCadence = nil
		node.IOSlotCadenceUnavailable = ""
		if recording.IOChainFilters.Unavailable != "" {
			node.IOSlotCadenceUnavailable = "IO chain filters are unavailable: " +
				recording.IOChainFilters.Unavailable
			continue
		}
		var analysis *IOSlotCadenceAnalysis
		for _, clock := range node.SlotClocks {
			candidate, err := ReduceIOSlotCadence(
				*node,
				recording.IOChainFilters.Slots,
				clock.Schedule,
				recording.HostClock,
				recording.HostWindow,
			)
			if errors.Is(err, errSlotClockCoverage) ||
				errors.Is(err, errHostClockCoverage) {
				continue
			}
			if err != nil {
				return fmt.Errorf("node %s: %w", node.Name, err)
			}
			if analysis != nil && !reflect.DeepEqual(analysis, candidate) {
				return fmt.Errorf(
					"node %s has contradictory acquired IO cadence clocks",
					node.Name,
				)
			}
			analysis = candidate
		}
		if analysis == nil {
			node.IOSlotCadenceUnavailable = "no attested slot clock covers the accepted IO cadence population"
			continue
		}
		node.IOSlotCadence = analysis
	}
	return nil
}
