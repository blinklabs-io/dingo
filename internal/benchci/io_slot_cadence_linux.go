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
	"math"
	"reflect"
	"slices"
	"time"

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
	IOSnapshotRelation       string                    `json:"io_snapshot_relation"`
	IOSnapshotCompletions    []uint64                  `json:"io_snapshot_completions"`
	LeadershipWins           uint64                    `json:"leadership_wins"`
	LeadershipStarts         uint64                    `json:"leadership_starts"`
	ReferenceSlotStats       *IOReferenceSlotStats     `json:"reference_slot_stats"`
}

// IOSlotCadenceAnalysis projects only IO-compatible cadence onto the integrated
// accepted slot population. Native process, runtime, mempool and ledger
// distributions retain their existing names and populations.
type IOSlotCadenceAnalysis struct {
	SourceRevision              string              `json:"source_revision"`
	Slots                       []IOSlotCadenceSlot `json:"slots"`
	ResourceCDFs                []IOResourceCDF     `json:"resource_cdfs"`
	SnapshotSource              string              `json:"snapshot_source"`
	SnapshotUnavailable         string              `json:"snapshot_unavailable"`
	MajorGCLiveUnavailable      string              `json:"major_gc_live_unavailable"`
	LeadershipSource            string              `json:"leadership_source"`
	LeadershipUnavailable       string              `json:"leadership_unavailable"`
	LeadershipStartsSource      string              `json:"leadership_starts_source"`
	LeadershipStartsUnavailable string              `json:"leadership_starts_unavailable"`
	ReferenceSlotSource         string              `json:"reference_slot_source"`
	ReferenceSlotUnavailable    string              `json:"reference_slot_unavailable"`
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

func ioSlotLeadershipWins(
	node NodeResources,
	slots []IOSlotCadenceSlot,
) (string, string, error) {
	accepted := make(map[uint64]*IOSlotCadenceSlot, len(slots))
	for i := range slots {
		slot := &slots[i]
		if _, exists := accepted[slot.Slot]; exists {
			return "", "", errors.New(
				"IO leadership population repeats an accepted slot",
			)
		}
		accepted[slot.Slot] = slot
	}
	if node.Forge != nil && node.ReferenceForge != nil {
		return "", "", errors.New(
			"IO leadership population mixes native and reference evidence",
		)
	}
	add := func(slot uint64) error {
		acceptedSlot := accepted[slot]
		if acceptedSlot == nil {
			return nil
		}
		if acceptedSlot.LeadershipWins == math.MaxUint64 {
			return errors.New("IO leadership win count overflows uint64")
		}
		acceptedSlot.LeadershipWins++
		return nil
	}
	switch node.Implementation {
	case "reference":
		if node.ReferenceForge == nil {
			return "", "reference forge decisions were not recorded", nil
		}
		for _, attempt := range node.ReferenceForge.Attempts {
			if attempt.Source != node.Name || attempt.Generation == 0 ||
				attempt.Thread == "" || attempt.Ordinal == 0 {
				return "", "", errors.New(
					"IO leadership population crosses reference source identity",
				)
			}
			for _, observation := range attempt.Observations {
				if observation.Source != attempt.Source ||
					observation.Generation != attempt.Generation {
					return "", "", errors.New(
						"IO leadership verdict crosses reference source lifetime",
					)
				}
				if observation.Namespace == "Forge.Loop.NodeIsLeader" {
					if err := add(attempt.Slot); err != nil {
						return "", "", err
					}
				}
			}
		}
		return "reference_forge_decisions", "", nil
	case "dingo":
		if node.Forge == nil {
			return "", "native forge decisions were not recorded", nil
		}
		for _, attempt := range node.Forge.Attempts {
			if attempt.Observation.Source != node.Name ||
				attempt.Observation.Sequence == 0 {
				return "", "", errors.New(
					"IO leadership population crosses native source identity",
				)
			}
			if !attempt.Leader {
				continue
			}
			if !attempt.LeaderChecked || attempt.Slot == nil {
				return "", "", errors.New(
					"IO native leadership win lacks its checked slot",
				)
			}
			if err := add(*attempt.Slot); err != nil {
				return "", "", err
			}
		}
		return "native_forge_decisions", "", nil
	default:
		return "", "", errors.New(
			"IO leadership population has an unknown implementation",
		)
	}
}

func ioSlotLeadershipStarts(
	node NodeResources,
	slots []IOSlotCadenceSlot,
) (string, string, error) {
	accepted := make(map[uint64]*IOSlotCadenceSlot, len(slots))
	for i := range slots {
		slot := &slots[i]
		if _, exists := accepted[slot.Slot]; exists {
			return "", "", errors.New(
				"IO leadership-start population repeats an accepted slot",
			)
		}
		accepted[slot.Slot] = slot
	}
	if node.Forge != nil && node.ReferenceForge != nil {
		return "", "", errors.New(
			"IO leadership-start population mixes native and reference evidence",
		)
	}
	add := func(slot uint64) error {
		acceptedSlot := accepted[slot]
		if acceptedSlot == nil {
			return nil
		}
		if acceptedSlot.LeadershipStarts == math.MaxUint64 {
			return errors.New("IO leadership-start count overflows uint64")
		}
		acceptedSlot.LeadershipStarts++
		return nil
	}
	switch node.Implementation {
	case "reference":
		if node.ReferenceForge == nil {
			return "", "reference leadership-loop starts were not recorded", nil
		}
		if len(node.Reference) == 0 {
			return "", "complete raw reference leadership-loop starts were not recorded", nil
		}
		type startIdentity struct {
			source     string
			generation uint64
			thread     string
			sequence   uint64
			slot       uint64
		}
		rawStarts := make(map[startIdentity]bool)
		for _, observation := range node.Reference {
			if observation.Namespace != "Forge.Loop.StartLeadershipCheck" {
				continue
			}
			slot, err := ioReferenceObservationSlot(observation)
			identity := startIdentity{
				observation.Source,
				observation.Generation,
				observation.Thread,
				observation.Sequence,
				slot,
			}
			if err != nil || identity.source != node.Name ||
				identity.generation == 0 || identity.thread == "" ||
				identity.sequence == 0 {
				return "", "", errors.New(
					"raw reference leadership-loop starts cross source identity",
				)
			}
			if rawStarts[identity] {
				return "", "", errors.New(
					"IO leadership-start population does not reconcile the complete raw reference starts",
				)
			}
			rawStarts[identity] = true
		}
		identities := make(map[string]bool, len(node.ReferenceForge.Attempts))
		lastSequence := make(map[uint64]uint64)
		for _, attempt := range node.ReferenceForge.Attempts {
			first := ReferenceObservation{}
			if len(attempt.Observations) != 0 {
				first = attempt.Observations[0]
			}
			observedSlot, slotErr := ioReferenceObservationSlot(first)
			identity := fmt.Sprintf(
				"%s/%d/%s/%d",
				attempt.Source,
				attempt.Generation,
				attempt.Thread,
				attempt.Ordinal,
			)
			rawIdentity := startIdentity{
				first.Source,
				first.Generation,
				first.Thread,
				first.Sequence,
				observedSlot,
			}
			if attempt.Source != node.Name || attempt.Generation == 0 ||
				attempt.Thread == "" || attempt.Ordinal == 0 ||
				len(attempt.Observations) == 0 ||
				first.Namespace != "Forge.Loop.StartLeadershipCheck" ||
				first.Source != attempt.Source ||
				first.Generation != attempt.Generation ||
				first.Thread != attempt.Thread || first.Sequence == 0 ||
				first.Sequence <= lastSequence[attempt.Generation] || slotErr != nil ||
				observedSlot != attempt.Slot || identities[identity] ||
				!rawStarts[rawIdentity] {
				return "", "", errors.New(
					"IO leadership-start population does not reconcile the complete raw reference starts",
				)
			}
			identities[identity] = true
			lastSequence[attempt.Generation] = first.Sequence
			delete(rawStarts, rawIdentity)
			if err := add(attempt.Slot); err != nil {
				return "", "", err
			}
		}
		if len(rawStarts) != 0 {
			return "", "", errors.New(
				"IO leadership-start population does not reconcile the complete raw reference starts",
			)
		}
		return "reference_forge_attempts", "", nil
	case "dingo":
		if node.Forge == nil {
			return "", "native forge attempt entries were not recorded", nil
		}
		identities := make(map[string]bool, len(node.Forge.Attempts))
		var previousSequence uint64
		for _, attempt := range node.Forge.Attempts {
			if attempt.Observation.Source != node.Name ||
				attempt.Observation.Sequence == 0 ||
				attempt.Observation.Sequence <= previousSequence ||
				attempt.Observation.Name != "block.forge.attempt" ||
				attempt.ID == "" || identities[attempt.ID] {
				return "", "", errors.New(
					"IO leadership-start population crosses native source identity",
				)
			}
			identities[attempt.ID] = true
			previousSequence = attempt.Observation.Sequence
			if attempt.Slot == nil {
				continue
			}
			if err := add(*attempt.Slot); err != nil {
				return "", "", err
			}
		}
		return "native_forge_attempts", "", nil
	default:
		return "", "", errors.New(
			"IO leadership-start population has an unknown implementation",
		)
	}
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

type ioSnapshotAnalysisWindow struct {
	sequence      uint64
	startEarliest time.Time
	startLatest   time.Time
	endEarliest   time.Time
	endLatest     time.Time
}

var errIOSnapshotAnalysisUnqualified = errors.New(
	"IO snapshot analysis lacks qualified UTC window bounds",
)

func ioSnapshotAnalysisWindows(
	slots []IOSlotCadenceSlot,
	snapshots []ReferenceSnapshot,
) ([]ioSnapshotAnalysisWindow, error) {
	bySequence := make(map[uint64]ReferenceSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		sequence := snapshot.Observation.Sequence
		if sequence == 0 {
			return nil, errors.New(
				"IO snapshot analysis lacks a source sequence",
			)
		}
		if _, exists := bySequence[sequence]; exists {
			return nil, errors.New(
				"IO snapshot analysis has duplicate source sequences",
			)
		}
		bySequence[sequence] = snapshot
	}
	result := make([]ioSnapshotAnalysisWindow, 0)
	for _, slot := range slots {
		if slot.Snapshot == nil {
			continue
		}
		snapshot, ok := bySequence[slot.Snapshot.SourceSequence]
		if !ok || !snapshot.Completed ||
			snapshot.DurationLowerNS < 0 ||
			snapshot.DurationUpperNS < snapshot.DurationLowerNS {
			return nil, errors.New(
				"IO snapshot analysis lacks its final completed write",
			)
		}
		if snapshot.Start == nil || snapshot.End == nil {
			return nil, fmt.Errorf(
				"%w for completion %d",
				errIOSnapshotAnalysisUnqualified,
				snapshot.Observation.Sequence,
			)
		}
		if snapshot.Start.Earliest.IsZero() ||
			snapshot.Start.Latest.Before(snapshot.Start.Earliest) ||
			snapshot.End.Earliest.IsZero() ||
			snapshot.End.Latest.Before(snapshot.End.Earliest) {
			return nil, errors.New(
				"IO snapshot analysis has invalid qualified UTC bounds",
			)
		}
		result = append(result, ioSnapshotAnalysisWindow{
			sequence:      snapshot.Observation.Sequence,
			startEarliest: snapshot.Start.Earliest,
			startLatest:   snapshot.Start.Latest,
			endEarliest: snapshot.End.Earliest.Add(
				ioSnapshotAnalysisExtension,
			),
			endLatest: snapshot.End.Latest.Add(
				ioSnapshotAnalysisExtension,
			),
		})
	}
	return result, nil
}

func classifyIOSnapshotSlots(
	slots []IOSlotCadenceSlot,
	snapshots []ReferenceSnapshot,
	schedule SlotClockSchedule,
) error {
	windows, err := ioSnapshotAnalysisWindows(slots, snapshots)
	if err != nil {
		return err
	}
	for i := range slots {
		slot := &slots[i]
		start, err := schedule.SlotStart(slot.Slot)
		if err != nil {
			return err
		}
		length, err := ioSlotLength(schedule, slot.Slot)
		if err != nil {
			return err
		}
		if length > math.MaxInt64 {
			return errors.New(
				"IO snapshot analysis slot length exceeds duration range",
			)
		}
		endEarliest := start.Earliest.Add(time.Duration(length))
		endLatest := start.Latest.Add(time.Duration(length))
		slot.IOSnapshotRelation = "outside"
		for _, window := range windows {
			possible := endLatest.After(window.startEarliest) &&
				start.Earliest.Before(window.endLatest)
			if !possible {
				continue
			}
			slot.IOSnapshotCompletions = append(
				slot.IOSnapshotCompletions,
				window.sequence,
			)
			definite := endEarliest.After(window.startLatest) &&
				start.Latest.Before(window.endEarliest)
			if definite {
				slot.IOSnapshotRelation = "during"
			} else if slot.IOSnapshotRelation != "during" {
				slot.IOSnapshotRelation = "boundary"
			}
		}
	}
	return nil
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
	result.LeadershipSource, result.LeadershipUnavailable, err = ioSlotLeadershipWins(node, result.Slots)
	if err != nil {
		return nil, err
	}
	result.LeadershipStartsSource, result.LeadershipStartsUnavailable, err = ioSlotLeadershipStarts(node, result.Slots)
	if err != nil {
		return nil, err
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
		result.ReferenceSlotSource, result.ReferenceSlotUnavailable, err = ioReferenceSlotStats(node, result.Slots, schedule)
		if err != nil {
			return nil, err
		}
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
		result.ReferenceSlotUnavailable = "pinned locli leadership-loop slot-start and sequential slot boundaries plus carried block-gap state are unavailable for Dingo; the broader native attempt entry, native forge spans, and precomputation remain separate"
		densityEvents, err = ioNativeDensityEvents(node, schedule)
		if err != nil {
			return nil, err
		}
		result.SnapshotUnavailable = "Dingo durable snapshot completions retain native semantics"
		result.MajorGCLiveUnavailable = "pinned locli sampled GHC Live after major GC is unavailable for the Go runtime; Go runtime diagnostics remain separate"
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
			slot.ResourceValues = unavailableIODingoResourceValues()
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
	if node.Implementation == "reference" {
		err := classifyIOSnapshotSlots(
			result.Slots,
			node.ReferenceSnapshots,
			schedule,
		)
		if err != nil {
			if !errors.Is(err, errIOSnapshotAnalysisUnqualified) {
				return nil, err
			}
			result.MajorGCLiveUnavailable = err.Error()
			for i := range result.Slots {
				result.Slots[i].IOSnapshotRelation = "unqualified"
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
