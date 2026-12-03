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
)

// IOChainFilterKind identifies one locli chain-filter predicate. Slot and block
// predicates are applied to distinct populations.
type IOChainFilterKind string

const (
	IOFilterSlotGEq          IOChainFilterKind = "slot_gte"
	IOFilterSlotLEq          IOChainFilterKind = "slot_lte"
	IOFilterEpochGEq         IOChainFilterKind = "epoch_gte"
	IOFilterEpochLEq         IOChainFilterKind = "epoch_lte"
	IOFilterEpochSafeIntGEq  IOChainFilterKind = "epoch_safe_int_gte"
	IOFilterEpochSafeIntLEq  IOChainFilterKind = "epoch_safe_int_lte"
	IOFilterEpochSlotGEq     IOChainFilterKind = "epoch_slot_gte"
	IOFilterEpochSlotLEq     IOChainFilterKind = "epoch_slot_lte"
	IOFilterSlotHasLeaders   IOChainFilterKind = "slot_has_leaders"
	IOFilterUnitaryChain     IOChainFilterKind = "unitary_chain_delta"
	IOFilterByteFullnessGEq  IOChainFilterKind = "byte_fullness_gte"
	IOFilterByteFullnessLEq  IOChainFilterKind = "byte_fullness_lte"
	IOFilterBlockSizeGEq     IOChainFilterKind = "block_size_gte"
	IOFilterBlockSizeLEq     IOChainFilterKind = "block_size_lte"
	IOFilterMinimumAdoptions IOChainFilterKind = "minimum_adoptions"
	IOFilterNonNegatives     IOChainFilterKind = "nonnegative_timings"
)

// IOChainFilter carries the threshold for one predicate. Fraction is used only
// by byte-fullness predicates; Value is used by integer predicates.
type IOChainFilter struct {
	Kind     IOChainFilterKind `json:"kind"`
	Value    uint64            `json:"value,omitempty"`
	Fraction float64           `json:"fraction,omitempty"`
}

// IOSlotFilterRow is one slot-only analysis subject. Epoch and EpochSlot are
// zero-based protocol coordinates, not display ordinals.
type IOSlotFilterRow struct {
	ID           string `json:"id"`
	Slot         uint64 `json:"slot,string"`
	Epoch        uint64 `json:"epoch,string"`
	EpochSlot    uint64 `json:"epoch_slot,string"`
	EpochSafeInt uint64 `json:"epoch_safe_int,string"`
	HasLeaders   bool   `json:"has_leaders"`
}

// IOBlockObserver is one declared observer already joined to a full block
// identity. ObservationComplete records the notice/request/fetch prerequisite
// independently from an exact adoption event.
type IOBlockObserver struct {
	ID                  string   `json:"id"`
	ObservationComplete bool     `json:"observation_complete"`
	Adopted             bool     `json:"adopted"`
	ChainDeltaKnown     bool     `json:"chain_delta_known"`
	ChainDelta          int64    `json:"chain_delta"`
	CriticalErrors      []string `json:"critical_errors,omitempty"`
}

// IOBlockFilterRow is one block-dependent analysis subject. BodySize and
// MaxBlockBodySize are bytes; ExUnit fullness is deliberately not represented.
type IOBlockFilterRow struct {
	IOSlotFilterRow
	BodySize             uint64            `json:"body_size,string"`
	MaxBlockBodySize     uint64            `json:"max_block_body_size,string"`
	ForgeChainDeltaKnown bool              `json:"forge_chain_delta_known"`
	ForgeChainDelta      int64             `json:"forge_chain_delta"`
	Observers            []IOBlockObserver `json:"observers"`
}

// IOFilterDecision retains every predicate result, including the reason for a
// rejected subject.
type IOFilterDecision struct {
	Filter   IOChainFilter `json:"filter"`
	Accepted bool          `json:"accepted"`
	Reason   string        `json:"reason,omitempty"`
}

// IOSlotFilterDecision retains one slot row and all of its predicate results.
type IOSlotFilterDecision struct {
	Row       IOSlotFilterRow    `json:"row"`
	Accepted  bool               `json:"accepted"`
	Decisions []IOFilterDecision `json:"decisions"`
}

// IOBlockFilterDecision retains one block row and all of its predicate results.
type IOBlockFilterDecision struct {
	Row       IOBlockFilterRow   `json:"row"`
	Accepted  bool               `json:"accepted"`
	Decisions []IOFilterDecision `json:"decisions"`
}

// IOSlotFilterResult partitions a required slot population without discarding
// rejected rows.
type IOSlotFilterResult struct {
	Accepted []IOSlotFilterDecision `json:"accepted"`
	Excluded []IOSlotFilterDecision `json:"excluded"`
}

// IOBlockFilterResult partitions a required block population without discarding
// rejected rows.
type IOBlockFilterResult struct {
	Accepted []IOBlockFilterDecision `json:"accepted"`
	Excluded []IOBlockFilterDecision `json:"excluded"`
}

// IOObserverDecision records the separate timing-distribution population.
type IOObserverDecision struct {
	Observer IOBlockObserver `json:"observer"`
	Accepted bool            `json:"accepted"`
	Reasons  []string        `json:"reasons,omitempty"`
}

// IOObserverPopulation partitions observer timing rows independently of the
// block-level filter population.
type IOObserverPopulation struct {
	Accepted []IOObserverDecision `json:"accepted"`
	Excluded []IOObserverDecision `json:"excluded"`
}

var (
	// ErrIOEmptySlotPopulation reports that no required slot subject passed.
	ErrIOEmptySlotPopulation = errors.New(
		"IO slot filter produced an empty required population",
	)
	// ErrIOEmptyBlockPopulation reports that no required block subject passed.
	ErrIOEmptyBlockPopulation = errors.New(
		"IO block filter produced an empty required population",
	)
)

// IOSlotCoordinates converts an absolute slot with locli's fixed genesis epoch
// length. The queried era history establishes coverage only; later-era epoch
// geometry must not change the zero-based slot divMod result.
func IOSlotCoordinates(
	schedule SlotClockSchedule,
	slot uint64,
) (epoch, epochSlot uint64, err error) {
	if len(schedule.Eras) == 0 ||
		schedule.Eras[0].BeginSlot != 0 ||
		schedule.Eras[0].BeginEpoch != 0 ||
		schedule.Eras[0].EpochLength == 0 {
		return 0, 0, errors.New(
			"IO slot filter has invalid genesis epoch geometry",
		)
	}
	for _, era := range schedule.Eras {
		if slot < era.BeginSlot || era.EndSlot != nil && slot >= *era.EndSlot {
			continue
		}
		genesisEpochLength := schedule.Eras[0].EpochLength
		return slot / genesisEpochLength, slot % genesisEpochLength, nil
	}
	return 0, 0, fmt.Errorf(
		"IO slot filter: slot %d is %w",
		slot,
		errSlotClockCoverage,
	)
}

// IOEpochSafeInt matches locli's floor(epochSlot / securityParam * f).
func IOEpochSafeInt(
	epochSlot, securityParam uint64,
	activeSlotsCoefficient float64,
) (uint64, error) {
	if securityParam == 0 || math.IsNaN(activeSlotsCoefficient) ||
		math.IsInf(activeSlotsCoefficient, 0) || activeSlotsCoefficient < 0 {
		return 0, errors.New("invalid IO epoch-safe-index geometry")
	}
	return uint64(
		math.Floor(
			float64(epochSlot) /
				float64(securityParam) *
				activeSlotsCoefficient,
		),
	), nil
}

// NewIOSlotFilterRow derives one slot subject from verified clock geometry.
func NewIOSlotFilterRow(
	id string,
	schedule SlotClockSchedule,
	slot, securityParam uint64,
	activeSlotsCoefficient float64,
	hasLeaders bool,
) (IOSlotFilterRow, error) {
	if id == "" {
		return IOSlotFilterRow{}, errors.New(
			"IO slot filter row lacks identity",
		)
	}
	epoch, epochSlot, err := IOSlotCoordinates(schedule, slot)
	if err != nil {
		return IOSlotFilterRow{}, err
	}
	safe, err := IOEpochSafeInt(
		epochSlot,
		securityParam,
		activeSlotsCoefficient,
	)
	if err != nil {
		return IOSlotFilterRow{}, err
	}
	return IOSlotFilterRow{
		ID:           id,
		Slot:         slot,
		Epoch:        epoch,
		EpochSlot:    epochSlot,
		EpochSafeInt: safe,
		HasLeaders:   hasLeaders,
	}, nil
}

func validateIOFilters(filters []IOChainFilter, block bool) error {
	for _, filter := range filters {
		valid := false
		switch filter.Kind {
		case IOFilterSlotGEq,
			IOFilterSlotLEq,
			IOFilterEpochGEq,
			IOFilterEpochLEq,
			IOFilterEpochSafeIntGEq,
			IOFilterEpochSafeIntLEq,
			IOFilterEpochSlotGEq,
			IOFilterEpochSlotLEq,
			IOFilterSlotHasLeaders:
			valid = true
		case IOFilterUnitaryChain,
			IOFilterByteFullnessGEq,
			IOFilterByteFullnessLEq,
			IOFilterBlockSizeGEq,
			IOFilterBlockSizeLEq,
			IOFilterMinimumAdoptions,
			IOFilterNonNegatives:
			valid = block
		default:
			return fmt.Errorf("unknown IO chain filter %q", filter.Kind)
		}
		if !valid {
			return fmt.Errorf(
				"IO block predicate %q applied to slot population",
				filter.Kind,
			)
		}
		if (filter.Kind == IOFilterByteFullnessGEq ||
			filter.Kind == IOFilterByteFullnessLEq) &&
			(math.IsNaN(filter.Fraction) || math.IsInf(filter.Fraction, 0)) {
			return fmt.Errorf(
				"IO byte-fullness filter %q has a non-finite fraction",
				filter.Kind,
			)
		}
	}
	return nil
}

func ioSlotDecision(
	row IOSlotFilterRow,
	filter IOChainFilter,
	block bool,
) IOFilterDecision {
	decision := IOFilterDecision{Filter: filter, Accepted: true}
	switch filter.Kind {
	case IOFilterSlotGEq:
		decision.Accepted = row.Slot >= filter.Value
		decision.Reason = fmt.Sprintf(
			"slot=%d is less than %d",
			row.Slot,
			filter.Value,
		)
	case IOFilterSlotLEq:
		decision.Accepted = row.Slot <= filter.Value
		decision.Reason = fmt.Sprintf(
			"slot=%d is greater than %d",
			row.Slot,
			filter.Value,
		)
	case IOFilterEpochGEq:
		decision.Accepted = row.Epoch >= filter.Value
		decision.Reason = fmt.Sprintf(
			"zero-based epoch=%d is less than %d",
			row.Epoch,
			filter.Value,
		)
	case IOFilterEpochLEq:
		decision.Accepted = row.Epoch <= filter.Value
		decision.Reason = fmt.Sprintf(
			"zero-based epoch=%d is greater than %d",
			row.Epoch,
			filter.Value,
		)
	case IOFilterEpochSafeIntGEq:
		decision.Accepted = row.EpochSafeInt >= filter.Value
		decision.Reason = fmt.Sprintf(
			"epoch_safe_int=%d is less than %d",
			row.EpochSafeInt,
			filter.Value,
		)
	case IOFilterEpochSafeIntLEq:
		decision.Accepted = row.EpochSafeInt <= filter.Value
		decision.Reason = fmt.Sprintf(
			"epoch_safe_int=%d is greater than %d",
			row.EpochSafeInt,
			filter.Value,
		)
	case IOFilterEpochSlotGEq:
		decision.Accepted = row.EpochSlot >= filter.Value
		decision.Reason = fmt.Sprintf(
			"epoch_slot=%d is less than %d",
			row.EpochSlot,
			filter.Value,
		)
	case IOFilterEpochSlotLEq:
		decision.Accepted = row.EpochSlot <= filter.Value
		decision.Reason = fmt.Sprintf(
			"epoch_slot=%d is greater than %d",
			row.EpochSlot,
			filter.Value,
		)
	case IOFilterSlotHasLeaders:
		decision.Accepted = block || row.HasLeaders
		decision.Reason = "slot has no leadership checks"
	case IOFilterUnitaryChain,
		IOFilterByteFullnessGEq,
		IOFilterByteFullnessLEq,
		IOFilterBlockSizeGEq,
		IOFilterBlockSizeLEq,
		IOFilterMinimumAdoptions,
		IOFilterNonNegatives:
	}
	if decision.Accepted {
		decision.Reason = ""
	}
	return decision
}

func ioBlockDecision(
	row IOBlockFilterRow,
	filter IOChainFilter,
) (IOFilterDecision, error) {
	decision := ioSlotDecision(row.IOSlotFilterRow, filter, true)
	switch filter.Kind {
	case IOFilterUnitaryChain:
		decision.Accepted = row.ForgeChainDeltaKnown &&
			row.ForgeChainDelta == 1
		if row.ForgeChainDeltaKnown {
			decision.Reason = fmt.Sprintf(
				"forge_chain_delta=%d, want 1",
				row.ForgeChainDelta,
			)
		} else {
			decision.Reason = "forge chain delta is unavailable"
		}
	case IOFilterByteFullnessGEq, IOFilterByteFullnessLEq:
		if row.MaxBlockBodySize == 0 {
			return decision, errors.New(
				"IO byte-fullness filter lacks max block body size",
			)
		}
		if row.MaxBlockBodySize > 1<<53 {
			return decision, errors.New(
				"IO max block body size exceeds exact Double integer range",
			)
		}
		thresholdFloat := math.Floor(
			float64(row.MaxBlockBodySize) * filter.Fraction,
		)
		var passes bool
		switch {
		case thresholdFloat < 0:
			passes = filter.Kind == IOFilterByteFullnessGEq
		case thresholdFloat >= math.MaxUint64:
			passes = filter.Kind == IOFilterByteFullnessLEq
		default:
			threshold := uint64(thresholdFloat)
			if filter.Kind == IOFilterByteFullnessGEq {
				passes = row.BodySize > threshold
			} else {
				passes = row.BodySize < threshold
			}
		}
		decision.Accepted = passes
		if filter.Kind == IOFilterByteFullnessGEq {
			decision.Reason = fmt.Sprintf(
				"body_size=%d is not greater than floor(%d*%g)=%g",
				row.BodySize,
				row.MaxBlockBodySize,
				filter.Fraction,
				thresholdFloat,
			)
		} else {
			decision.Reason = fmt.Sprintf(
				"body_size=%d is not less than floor(%d*%g)=%g",
				row.BodySize,
				row.MaxBlockBodySize,
				filter.Fraction,
				thresholdFloat,
			)
		}
	case IOFilterBlockSizeGEq:
		decision.Accepted = row.BodySize >= filter.Value
		decision.Reason = fmt.Sprintf(
			"body_size=%d is less than %d",
			row.BodySize,
			filter.Value,
		)
	case IOFilterBlockSizeLEq:
		decision.Accepted = row.BodySize <= filter.Value
		decision.Reason = fmt.Sprintf(
			"body_size=%d is greater than %d",
			row.BodySize,
			filter.Value,
		)
	case IOFilterMinimumAdoptions:
		var adopted uint64
		for _, observer := range row.Observers {
			if observer.ObservationComplete && observer.Adopted {
				adopted++
			}
		}
		decision.Accepted = adopted >= filter.Value
		decision.Reason = fmt.Sprintf(
			"adopted_observers=%d is less than %d",
			adopted,
			filter.Value,
		)
	case IOFilterNonNegatives:
		return decision, errors.New(
			"IO non-negative timing filter lacks an exact recorded field mapping",
		)
	case IOFilterSlotGEq,
		IOFilterSlotLEq,
		IOFilterEpochGEq,
		IOFilterEpochLEq,
		IOFilterEpochSafeIntGEq,
		IOFilterEpochSafeIntLEq,
		IOFilterEpochSlotGEq,
		IOFilterEpochSlotLEq,
		IOFilterSlotHasLeaders:
	}
	if decision.Accepted {
		decision.Reason = ""
	}
	return decision, nil
}

// ApplyIOSlotFilters applies only slot predicates and retains every excluded
// row. An empty result is returned with ErrIOEmptySlotPopulation.
func ApplyIOSlotFilters(
	rows []IOSlotFilterRow,
	filters []IOChainFilter,
) (IOSlotFilterResult, error) {
	var result IOSlotFilterResult
	if err := validateIOFilters(filters, false); err != nil {
		return result, err
	}
	seen := map[string]bool{}
	for _, row := range rows {
		if row.ID == "" || seen[row.ID] {
			return result, errors.New(
				"IO slot filter row has missing or duplicate identity",
			)
		}
		seen[row.ID] = true
		classified := IOSlotFilterDecision{Row: row, Accepted: true}
		for _, filter := range filters {
			decision := ioSlotDecision(row, filter, false)
			classified.Decisions = append(classified.Decisions, decision)
			classified.Accepted = classified.Accepted && decision.Accepted
		}
		if classified.Accepted {
			result.Accepted = append(result.Accepted, classified)
		} else {
			result.Excluded = append(result.Excluded, classified)
		}
	}
	if len(result.Accepted) == 0 {
		return result, ErrIOEmptySlotPopulation
	}
	return result, nil
}

// ApplyIOBlockFilters applies slot and block predicates to block-dependent
// subjects and retains every excluded row. SlotHasLeaders is unconditional for
// block subjects, matching locli's block-event predicate.
func ApplyIOBlockFilters(
	rows []IOBlockFilterRow,
	filters []IOChainFilter,
) (IOBlockFilterResult, error) {
	var result IOBlockFilterResult
	if err := validateIOFilters(filters, true); err != nil {
		return result, err
	}
	seen := map[string]bool{}
	for _, row := range rows {
		if row.ID == "" || seen[row.ID] {
			return result, errors.New(
				"IO block filter row has missing or duplicate identity",
			)
		}
		seen[row.ID] = true
		classified := IOBlockFilterDecision{Row: row, Accepted: true}
		for _, filter := range filters {
			decision, err := ioBlockDecision(row, filter)
			if err != nil {
				return result, err
			}
			classified.Decisions = append(classified.Decisions, decision)
			classified.Accepted = classified.Accepted && decision.Accepted
		}
		if classified.Accepted {
			result.Accepted = append(result.Accepted, classified)
		} else {
			result.Excluded = append(result.Excluded, classified)
		}
	}
	if len(result.Accepted) == 0 {
		return result, ErrIOEmptyBlockPopulation
	}
	return result, nil
}

// ClassifyIOBlockObservers forms the observer timing population independently
// of the block predicate population. It requires a unit chain delta and no
// critical errors. Incomplete declared observers remain in the excluded
// denominator and cannot enter this timing population.
func ClassifyIOBlockObservers(
	observers []IOBlockObserver,
) IOObserverPopulation {
	var result IOObserverPopulation
	for _, observer := range observers {
		decision := IOObserverDecision{Observer: observer, Accepted: true}
		if !observer.ObservationComplete {
			decision.Accepted = false
			decision.Reasons = append(
				decision.Reasons,
				"observer notice/request/fetch is incomplete",
			)
		}
		if observer.ObservationComplete && !observer.Adopted {
			decision.Accepted = false
			decision.Reasons = append(
				decision.Reasons,
				"observer adoption is missing",
			)
		}
		if len(observer.CriticalErrors) > 0 {
			decision.Accepted = false
			decision.Reasons = append(
				decision.Reasons,
				"critical observation errors are present",
			)
		}
		if !observer.ChainDeltaKnown {
			decision.Accepted = false
			decision.Reasons = append(
				decision.Reasons,
				"observer chain delta is unavailable",
			)
		} else if observer.ChainDelta != 1 {
			decision.Accepted = false
			decision.Reasons = append(
				decision.Reasons,
				fmt.Sprintf(
					"observer_chain_delta=%d, want 1",
					observer.ChainDelta,
				),
			)
		}
		if decision.Accepted {
			result.Accepted = append(result.Accepted, decision)
		} else {
			result.Excluded = append(result.Excluded, decision)
		}
	}
	return result
}
