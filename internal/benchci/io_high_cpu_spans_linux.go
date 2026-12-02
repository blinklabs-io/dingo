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
	"fmt"
	"math"
	"math/big"
	"reflect"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

const ioHighCPUThresholdCentiCPU = 85

var errIOHighCPUUnqualified = errors.New("IO high-CPU span is unqualified")

// IOHighCPUSlot retains the already filtered slot and the pinned high-CPU
// predicate. Missing includes absent and explicitly unqualified resource
// samples; the pinned analyzer counts both as high rather than as zero CPU.
type IOHighCPUSlot struct {
	ID        string `json:"id"`
	Slot      uint64 `json:"slot,string"`
	Epoch     uint64 `json:"epoch,string"`
	EpochSlot uint64 `json:"epoch_slot,string"`
	CPUState  string `json:"cpu_state"`
}

// IOHighCPUSpan is one maximal run of high-CPU accepted slots. SlotCount is
// the full run. ReportedSlotCount differs only for epoch transitions, where
// locli counts the run's slots from that epoch's first slot.
type IOHighCPUSpan struct {
	FirstSlot         uint64   `json:"first_slot,string"`
	LastSlot          uint64   `json:"last_slot,string"`
	SlotCount         uint64   `json:"slot_count"`
	Cause             string   `json:"cause"`
	ReportedSlotCount uint64   `json:"reported_slot_count"`
	FirstAdoptionSlot *uint64  `json:"first_adoption_slot,string"`
	SnapshotSequences []uint64 `json:"snapshot_sequences"`
}

// IOHighCPUSpanAnalysis is the slot-based MachPerf result. It is deliberately
// separate from ResourceDistributionResult.HighCPUSpans, whose spans are
// qualified process-accounting intervals with nanosecond durations.
type IOHighCPUSpanAnalysis struct {
	SourceRevision             string          `json:"source_revision"`
	ThresholdCentiCPU          uint64          `json:"threshold_centi_cpu"`
	Slots                      []IOHighCPUSlot `json:"slots"`
	Spans                      []IOHighCPUSpan `json:"spans"`
	SpanSlotCounts             []uint64        `json:"span_slot_counts"`
	EpochTransitionSlotCounts  []uint64        `json:"epoch_transition_slot_counts"`
	ExtendedSnapshotSlotCounts []uint64        `json:"extended_snapshot_slot_counts"`
	OtherSlotCounts            []uint64        `json:"other_slot_counts"`
}

type ioFirstAdoption struct {
	epoch uint64
	slot  uint64
}

func ioHighCPUState(slot IOTransactionProjectionSlot) (string, error) {
	if slot.CPU == nil || slot.CPU.Unavailable != "" {
		return "missing_high", nil
	}
	lower, err := parseNonnegativeRat(slot.CPU.LowerCores)
	if err != nil {
		return "", err
	}
	upper, err := parseNonnegativeRat(slot.CPU.UpperCores)
	if err != nil {
		return "", err
	}
	if lower.Cmp(upper) > 0 {
		return "", errors.New("IO high-CPU sample bounds are reversed")
	}
	threshold := big.NewRat(ioHighCPUThresholdCentiCPU, 100)
	switch {
	case lower.Cmp(threshold) >= 0:
		return "sampled_high", nil
	case upper.Cmp(threshold) < 0:
		return "sampled_low", nil
	default:
		return "", fmt.Errorf(
			"%w: sampled CPU bounds cross the 85-centi-CPU threshold",
			errIOHighCPUUnqualified,
		)
	}
}

func ioHighCPUBlockNumbers(
	forge *ReferenceForgeAnalysis,
) (map[uint64]uint64, error) {
	if forge == nil {
		return nil, fmt.Errorf(
			"%w: reference forge observations were not recorded",
			errIOHighCPUUnqualified,
		)
	}
	result := make(map[uint64]uint64)
	for _, attempt := range forge.Attempts {
		var number *uint64
		for _, observation := range attempt.Observations {
			if observation.Namespace != "Forge.Loop.BlockContext" ||
				observation.ForgeContext == nil {
				continue
			}
			candidate := observation.ForgeContext.BlockNumber
			if observation.ForgeContext.Slot != attempt.Slot {
				return nil, errors.New(
					"IO high-CPU forge context crosses iteration slots",
				)
			}
			if number != nil && *number != candidate {
				return nil, errors.New(
					"IO high-CPU slot has contradictory block contexts",
				)
			}
			number = &candidate
		}
		if number == nil {
			continue
		}
		if prior, exists := result[attempt.Slot]; exists && prior != *number {
			return nil, errors.New(
				"IO high-CPU slot repeats with contradictory block contexts",
			)
		}
		result[attempt.Slot] = *number
	}
	return result, nil
}

func ioHighCPUFirstAdoptions(
	slots []IOHighCPUSlot,
	blockNumbers map[uint64]uint64,
) ([]ioFirstAdoption, error) {
	epochsFromStart := make(map[uint64]bool)
	for _, slot := range slots {
		if slot.EpochSlot == 0 {
			epochsFromStart[slot.Epoch] = true
		}
		if _, exists := blockNumbers[slot.Slot]; !exists {
			return nil, fmt.Errorf(
				"%w: accepted slot %d lacks a reference block context",
				errIOHighCPUUnqualified,
				slot.Slot,
			)
		}
	}
	seen := make(map[uint64]bool)
	var result []ioFirstAdoption
	for i := 1; i < len(slots); i++ {
		current := slots[i]
		if blockNumbers[current.Slot] == blockNumbers[slots[i-1].Slot] ||
			!epochsFromStart[current.Epoch] || seen[current.Epoch] {
			continue
		}
		seen[current.Epoch] = true
		result = append(result, ioFirstAdoption{
			epoch: current.Epoch,
			slot:  current.Slot,
		})
	}
	return result, nil
}

func addInt64(value, delta int64) (int64, error) {
	if delta > 0 && value > math.MaxInt64-delta ||
		delta < 0 && value < math.MinInt64-delta {
		return 0, errors.New("IO high-CPU host coordinate overflows")
	}
	return value + delta, nil
}

func ioHighCPUSpanHostBounds(
	span []IOHighCPUSlot,
	schedule SlotClockSchedule,
	model HostClockModel,
	window HostWindow,
) (HostMembership, HostMembership, error) {
	start, err := schedule.SlotStart(span[0].Slot)
	if err != nil {
		return HostMembership{}, HostMembership{}, err
	}
	last := span[len(span)-1].Slot
	length, err := ioSlotLength(schedule, last)
	if err != nil {
		return HostMembership{}, HostMembership{}, err
	}
	if length > math.MaxInt64 {
		return HostMembership{}, HostMembership{}, errors.New(
			"IO high-CPU slot length exceeds duration range",
		)
	}
	lastStart, err := schedule.SlotStart(last)
	if err != nil {
		return HostMembership{}, HostMembership{}, err
	}
	endEarliest := lastStart.Earliest.Add(time.Duration(length))
	endLatest := lastStart.Latest.Add(time.Duration(length))
	from, err := model.Occurrence(start.Earliest, start.Latest, window)
	if err != nil {
		return HostMembership{}, HostMembership{}, err
	}
	to, err := model.Occurrence(endEarliest, endLatest, window)
	if err != nil {
		return HostMembership{}, HostMembership{}, err
	}
	return from, to, nil
}

func ioHighCPUSnapshotRelation(
	spanStart, spanEnd HostMembership,
	snapshots []ReferenceSnapshotHostTiming,
) (string, []uint64, error) {
	relation := "outside"
	var sequences []uint64
	for _, snapshot := range snapshots {
		extendedEarliest, err := addInt64(
			snapshot.End.EarliestNS,
			int64(ioSnapshotAnalysisExtension),
		)
		if err != nil {
			return "", nil, err
		}
		extendedLatest, err := addInt64(
			snapshot.End.LatestNS,
			int64(ioSnapshotAnalysisExtension),
		)
		if err != nil {
			return "", nil, err
		}
		possible := spanEnd.LatestNS > snapshot.Start.EarliestNS &&
			spanStart.EarliestNS < extendedLatest
		if !possible {
			continue
		}
		sequences = append(sequences, snapshot.Sequence)
		definite := spanEnd.EarliestNS > snapshot.Start.LatestNS &&
			spanStart.LatestNS < extendedEarliest
		if definite {
			relation = "during"
		} else if relation != "during" {
			relation = "boundary"
		}
	}
	return relation, sequences, nil
}

// ReduceIOHighCPUSpans implements the pinned MachPerf slot-run and ordered
// cause classification over the integrated IO chain-filter population.
func ReduceIOHighCPUSpans(
	projection *IOTransactionProjection,
	filtered IOSlotFilterResult,
	forge *ReferenceForgeAnalysis,
	snapshots []ReferenceSnapshotHostTiming,
	schedule SlotClockSchedule,
	model HostClockModel,
	window HostWindow,
) (*IOHighCPUSpanAnalysis, error) {
	if projection == nil || len(filtered.Accepted) == 0 ||
		len(projection.Slots) != len(filtered.Accepted) {
		return nil, errors.New(
			"IO high-CPU spans lack the complete filtered projection",
		)
	}
	if projection.SourceRevision != experiment.IOProfileSourceRevision {
		return nil, errors.New(
			"IO high-CPU spans use an unpinned transaction projection",
		)
	}
	result := &IOHighCPUSpanAnalysis{
		SourceRevision:    experiment.IOProfileSourceRevision,
		ThresholdCentiCPU: ioHighCPUThresholdCentiCPU,
	}
	for i, decision := range filtered.Accepted {
		projected := projection.Slots[i]
		if !decision.Accepted || decision.Row.ID == "" ||
			projected.ID != decision.Row.ID ||
			projected.Slot != decision.Row.Slot ||
			i > 0 && decision.Row.Slot <= filtered.Accepted[i-1].Row.Slot {
			return nil, errors.New(
				"IO high-CPU spans received a reordered or invalid filtered slot",
			)
		}
		state, err := ioHighCPUState(projected)
		if err != nil {
			return nil, err
		}
		result.Slots = append(result.Slots, IOHighCPUSlot{
			ID: decision.Row.ID, Slot: decision.Row.Slot,
			Epoch: decision.Row.Epoch, EpochSlot: decision.Row.EpochSlot,
			CPUState: state,
		})
	}
	blockNumbers, err := ioHighCPUBlockNumbers(forge)
	if err != nil {
		return nil, err
	}
	adoptions, err := ioHighCPUFirstAdoptions(result.Slots, blockNumbers)
	if err != nil {
		return nil, err
	}
	var spans [][]IOHighCPUSlot
	for i := 0; i < len(result.Slots); {
		if result.Slots[i].CPUState == "sampled_low" {
			i++
			continue
		}
		end := i + 1
		for end < len(result.Slots) &&
			result.Slots[end].CPUState != "sampled_low" &&
			result.Slots[end].Slot == result.Slots[end-1].Slot+1 {
			end++
		}
		spans = append(spans, slices.Clone(result.Slots[i:end]))
		i = end
	}
	for _, slots := range spans {
		span := IOHighCPUSpan{
			FirstSlot: slots[0].Slot,
			LastSlot:  slots[len(slots)-1].Slot,
			SlotCount: uint64(len(slots)),
		}
		for _, adoption := range adoptions {
			if span.LastSlot > adoption.slot ||
				adoption.slot-span.LastSlot > 3 {
				continue
			}
			var count uint64
			for _, slot := range slots {
				if slot.Epoch == adoption.epoch {
					count++
				}
			}
			if count == 0 {
				continue
			}
			adoptionSlot := adoption.slot
			span.Cause = "epoch_transition"
			span.ReportedSlotCount = count
			span.FirstAdoptionSlot = &adoptionSlot
			result.EpochTransitionSlotCounts = append(
				result.EpochTransitionSlotCounts,
				count,
			)
			break
		}
		if span.Cause == "" {
			from, to, err := ioHighCPUSpanHostBounds(
				slots,
				schedule,
				model,
				window,
			)
			if err != nil {
				return nil, err
			}
			relation, sequences, err := ioHighCPUSnapshotRelation(
				from,
				to,
				snapshots,
			)
			if err != nil {
				return nil, err
			}
			if relation == "boundary" {
				return nil, fmt.Errorf(
					"%w: high-CPU span has an ambiguous extended snapshot boundary",
					errIOHighCPUUnqualified,
				)
			}
			span.ReportedSlotCount = span.SlotCount
			span.SnapshotSequences = sequences
			if relation == "during" {
				span.Cause = "extended_snapshot_window"
				result.ExtendedSnapshotSlotCounts = append(
					result.ExtendedSnapshotSlotCounts,
					span.SlotCount,
				)
			} else {
				span.Cause = "other"
				result.OtherSlotCounts = append(
					result.OtherSlotCounts,
					span.SlotCount,
				)
			}
		}
		result.SpanSlotCounts = append(result.SpanSlotCounts, span.SlotCount)
		result.Spans = append(result.Spans, span)
	}
	return result, nil
}

func populateIOHighCPUSpans(recording *ResourceRecording) error {
	if recording.IOChainFilters == nil {
		return nil
	}
	for i := range recording.Nodes {
		node := &recording.Nodes[i]
		if !node.Eligible || node.Implementation != "reference" {
			continue
		}
		node.IOHighCPUSpans = nil
		node.IOHighCPUUnavailable = ""
		if node.IOTransactionProjection == nil {
			reason := node.IOProjectionUnavailable
			if reason == "" {
				reason = "IO transaction projection was not produced"
			}
			node.IOHighCPUUnavailable = reason
			continue
		}
		if recording.HostClock == nil || recording.HostWindow == nil {
			return errors.New(
				"IO high-CPU projection lacks its qualified host clock",
			)
		}
		generation, err := ioProjectionSourceGeneration(*node)
		if err != nil {
			return fmt.Errorf("node %s: %w", node.Name, err)
		}
		var analysis *IOHighCPUSpanAnalysis
		var unqualified error
		for _, clock := range node.SlotClocks {
			if clock.Generation != generation {
				continue
			}
			candidate, err := ReduceIOHighCPUSpans(
				node.IOTransactionProjection,
				recording.IOChainFilters.Slots,
				node.ReferenceForge,
				node.ReferenceHostSnapshots,
				clock.Schedule,
				*recording.HostClock,
				*recording.HostWindow,
			)
			if errors.Is(err, errSlotClockCoverage) ||
				errors.Is(err, errHostClockCoverage) ||
				errors.Is(err, errIOHighCPUUnqualified) {
				unqualified = err
				continue
			}
			if err != nil {
				return fmt.Errorf("node %s: %w", node.Name, err)
			}
			if analysis != nil && !reflect.DeepEqual(analysis, candidate) {
				return fmt.Errorf(
					"node %s has contradictory acquired IO high-CPU slot clocks",
					node.Name,
				)
			}
			analysis = candidate
		}
		if analysis == nil {
			if unqualified != nil {
				node.IOHighCPUUnavailable = unqualified.Error()
			} else {
				node.IOHighCPUUnavailable = "no attested slot clock covers the filtered IO high-CPU population"
			}
			continue
		}
		node.IOHighCPUSpans = analysis
	}
	return nil
}
