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
	"math"
	"math/big"
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// IOProjectionRatio retains the exact integer population behind a rendered
// ratio. Value is an exact rational string, not a rounded binary64 value.
type IOProjectionRatio struct {
	Numerator   uint64 `json:"numerator"`
	Denominator uint64 `json:"denominator"`
	Value       string `json:"value"`
}

// IOSampledCPUShare is the CPU-core share attributed to one analysed slot.
// Bounds retain the uncertainty in the two resource-counter read times.
type IOSampledCPUShare struct {
	Source      string  `json:"source"`
	Generation  uint64  `json:"generation"`
	Sequence    uint64  `json:"sequence"`
	LowerCores  *string `json:"lower_cores"`
	UpperCores  *string `json:"upper_cores"`
	Unavailable string  `json:"unavailable"`
}

// IOTransactionProjectionSlot retains the filtered slot population used by
// the IO projection. Collected and Accepted deliberately remain separate from
// Dingo's submitted verdict and admission-effect populations.
type IOTransactionProjectionSlot struct {
	ID               string             `json:"id"`
	Slot             uint64             `json:"slot,string"`
	Collected        uint64             `json:"collected"`
	Accepted         uint64             `json:"accepted"`
	AcceptedComplete bool               `json:"accepted_complete"`
	CPU              *IOSampledCPUShare `json:"sampled_cpu"`
	CPUUnavailable   string             `json:"sampled_cpu_unavailable"`
}

// IOSampledCPUPerCollected is locli's mean sampled CPU-share projection over
// the analysed slot duration. It is not the cumulative whole-window CPU index.
type IOSampledCPUPerCollected struct {
	CollectedDenominator uint64  `json:"collected_denominator"`
	SampleDenominator    uint64  `json:"sample_denominator"`
	MissingSamples       uint64  `json:"missing_samples"`
	AnalysedNanoseconds  uint64  `json:"analysed_nanoseconds"`
	MeanCoresLower       *string `json:"mean_cores_lower"`
	MeanCoresUpper       *string `json:"mean_cores_upper"`
	CPUSecondsLower      *string `json:"cpu_seconds_lower"`
	CPUSecondsUpper      *string `json:"cpu_seconds_upper"`
	MillisecondsLower    *string `json:"milliseconds_per_collected_lower"`
	MillisecondsUpper    *string `json:"milliseconds_per_collected_upper"`
	Unavailable          string  `json:"unavailable"`
}

// IOTransactionProjection retains the pinned locli transaction estimator and
// sampled CPU projection under explicitly IO-named fields. Actual admission
// populations and cumulative CPU counters remain independent results.
type IOTransactionProjection struct {
	SourceRevision         string                        `json:"source_revision"`
	Slots                  []IOTransactionProjectionSlot `json:"slots"`
	AnalysedSlots          uint64                        `json:"analysed_slots"`
	SlotLengthNS           uint64                        `json:"slot_length_ns"`
	Collected              uint64                        `json:"io_collected_total"`
	Accepted               uint64                        `json:"io_accepted_total"`
	Rejected               *uint64                       `json:"io_rejected_projection"`
	RejectionRatio         *IOProjectionRatio            `json:"io_rejection_ratio"`
	RejectionUnavailable   string                        `json:"io_rejection_unavailable"`
	SampledCPUPerCollected IOSampledCPUPerCollected      `json:"io_sampled_cpu_per_collected"`
}

func parseNonnegativeRat(value *string) (*big.Rat, error) {
	if value == nil {
		return nil, errors.New("missing rational bound")
	}
	result, ok := new(big.Rat).SetString(*value)
	if !ok || result.Sign() < 0 {
		return nil, errors.New("invalid nonnegative rational bound")
	}
	return result, nil
}

func ratText(value *big.Rat) *string {
	text := value.RatString()
	return &text
}

func ceilRat(value *big.Rat) *big.Int {
	quotient, remainder := new(big.Int), new(big.Int)
	quotient.QuoRem(value.Num(), value.Denom(), remainder)
	if remainder.Sign() > 0 {
		quotient.Add(quotient, big.NewInt(1))
	}
	return quotient
}

// SummarizeIOTransactionProjection applies the pinned MachPerf equations to an
// already filtered slot population. A missing CPU sample invalidates the CPU
// projection rather than contributing zero or silently shrinking its sample
// denominator.
func SummarizeIOTransactionProjection(
	slots []IOTransactionProjectionSlot,
	slotLengthNS uint64,
) (*IOTransactionProjection, error) {
	if len(slots) == 0 || slotLengthNS == 0 {
		return nil, errors.New(
			"IO transaction projection needs analysed slots and a slot length",
		)
	}
	result := &IOTransactionProjection{
		SourceRevision: experiment.IOProfileSourceRevision,
		Slots:          slices.Clone(slots),
		AnalysedSlots:  uint64(len(slots)),
		SlotLengthNS:   slotLengthNS,
	}
	if result.AnalysedSlots > math.MaxUint64/slotLengthNS {
		return nil, errors.New("IO analysed slot duration overflows")
	}
	result.SampledCPUPerCollected.AnalysedNanoseconds = result.AnalysedSlots * slotLengthNS
	seen := make(map[string]bool, len(slots))
	acceptedComplete := true
	shareLower, shareUpper := new(big.Rat), new(big.Rat)
	for i := range slots {
		slot := &result.Slots[i]
		if slot.ID == "" || seen[slot.ID] {
			return nil, errors.New(
				"IO projection slot identity is missing or repeated",
			)
		}
		seen[slot.ID] = true
		if slot.Collected > math.MaxUint64-result.Collected ||
			slot.Accepted > math.MaxUint64-result.Accepted {
			return nil, errors.New("IO transaction projection count overflows")
		}
		result.Collected += slot.Collected
		result.Accepted += slot.Accepted
		acceptedComplete = acceptedComplete && slot.AcceptedComplete
		if slot.CPU == nil {
			result.SampledCPUPerCollected.MissingSamples++
			if slot.CPUUnavailable == "" {
				slot.CPUUnavailable = "slot has no attributed resource sample"
			}
			continue
		}
		cpu := slot.CPU
		if cpu.Source == "" || cpu.Generation == 0 || cpu.Sequence == 0 {
			return nil, errors.New("IO CPU sample lacks source identity")
		}
		if cpu.Unavailable != "" {
			if cpu.LowerCores != nil || cpu.UpperCores != nil {
				return nil, errors.New(
					"unavailable IO CPU sample contains numeric bounds",
				)
			}
			result.SampledCPUPerCollected.MissingSamples++
			continue
		}
		lower, err := parseNonnegativeRat(cpu.LowerCores)
		if err != nil {
			return nil, err
		}
		upper, err := parseNonnegativeRat(cpu.UpperCores)
		if err != nil {
			return nil, err
		}
		if lower.Cmp(upper) > 0 {
			return nil, errors.New("IO CPU sample bounds are reversed")
		}
		shareLower.Add(shareLower, lower)
		shareUpper.Add(shareUpper, upper)
		result.SampledCPUPerCollected.SampleDenominator++
	}
	if acceptedComplete {
		rejected := result.Collected - min(result.Collected, result.Accepted)
		result.Rejected = &rejected
		if result.Collected > 0 {
			result.RejectionRatio = &IOProjectionRatio{
				Numerator:   rejected,
				Denominator: result.Collected,
				Value: new(big.Rat).SetFrac(
					new(big.Int).SetUint64(rejected),
					new(big.Int).SetUint64(result.Collected),
				).RatString(),
			}
		} else {
			result.RejectionUnavailable = "zero IO collected population"
		}
	} else {
		result.RejectionUnavailable = "incomplete IO accepted population"
	}
	cpu := &result.SampledCPUPerCollected
	cpu.CollectedDenominator = result.Collected
	switch {
	case result.Collected == 0:
		cpu.Unavailable = "zero IO collected population"
	case cpu.MissingSamples > 0:
		cpu.Unavailable = "analysed slots contain missing or unqualified CPU samples"
	case cpu.SampleDenominator != result.AnalysedSlots:
		return nil, errors.New(
			"IO CPU sample denominator does not match analysed slots",
		)
	default:
		denominator := new(big.Rat).SetUint64(cpu.SampleDenominator)
		meanLower := new(big.Rat).Quo(shareLower, denominator)
		meanUpper := new(big.Rat).Quo(shareUpper, denominator)
		seconds := new(big.Rat).SetFrac(
			new(big.Int).SetUint64(cpu.AnalysedNanoseconds),
			big.NewInt(1_000_000_000),
		)
		cpuLower := new(big.Rat).Mul(meanLower, seconds)
		cpuUpper := new(big.Rat).Mul(meanUpper, seconds)
		transactions := new(big.Rat).SetUint64(result.Collected)
		milliseconds := big.NewRat(1000, 1)
		perLower := new(big.Rat).Mul(
			new(big.Rat).Quo(cpuLower, transactions),
			milliseconds,
		)
		perUpper := new(big.Rat).Mul(
			new(big.Rat).Quo(cpuUpper, transactions),
			milliseconds,
		)
		cpu.MeanCoresLower, cpu.MeanCoresUpper = ratText(
			meanLower,
		), ratText(
			meanUpper,
		)
		cpu.CPUSecondsLower, cpu.CPUSecondsUpper = ratText(
			cpuLower,
		), ratText(
			cpuUpper,
		)
		cpu.MillisecondsLower, cpu.MillisecondsUpper = ratText(
			perLower,
		), ratText(
			perUpper,
		)
	}
	return result, nil
}

func ioSlotAt(
	schedule SlotClockSchedule,
	at time.Time,
) (uint64, error) {
	system, ok := new(big.Int).SetString(schedule.SystemStartPicoseconds, 10)
	if !ok || at.IsZero() ||
		!time.Unix(0, at.UnixNano()).Equal(at) ||
		len(schedule.Eras) == 0 {
		return 0, errors.New("invalid IO slot attribution clock")
	}
	absolute := new(big.Int).Mul(big.NewInt(at.UnixNano()), big.NewInt(1000))
	relative := new(big.Int).Sub(absolute, system)
	for _, era := range schedule.Eras {
		begin, ok := new(big.Int).SetString(era.BeginPicoseconds, 10)
		if !ok || era.SlotLengthMS == 0 ||
			era.SlotLengthMS > math.MaxUint64/1_000_000 ||
			relative.Cmp(begin) < 0 {
			continue
		}
		if era.EndPicoseconds != nil {
			end, ok := new(big.Int).SetString(*era.EndPicoseconds, 10)
			if !ok {
				return 0, errors.New("invalid IO era end time")
			}
			if relative.Cmp(end) >= 0 {
				continue
			}
		}
		length := new(big.Int).Mul(
			new(big.Int).SetUint64(era.SlotLengthMS),
			big.NewInt(1_000_000_000),
		)
		offset := new(big.Int).Quo(new(big.Int).Sub(relative, begin), length)
		if !offset.IsUint64() ||
			offset.Uint64() > math.MaxUint64-era.BeginSlot {
			return 0, errors.New("IO slot attribution overflows")
		}
		return era.BeginSlot + offset.Uint64(), nil
	}
	return 0, errors.New("IO observation lies outside slot-clock coverage")
}

func ioSlotLength(schedule SlotClockSchedule, slot uint64) (uint64, error) {
	for _, era := range schedule.Eras {
		if slot < era.BeginSlot || era.EndSlot != nil && slot >= *era.EndSlot {
			continue
		}
		if era.SlotLengthMS == 0 ||
			era.SlotLengthMS > math.MaxUint64/1_000_000 {
			return 0, errors.New("invalid IO slot length")
		}
		return era.SlotLengthMS * 1_000_000, nil
	}
	return 0, errors.New("IO slot lies outside slot-clock coverage")
}

func referenceCPUCounter(observation ReferenceObservation) (uint64, error) {
	raw, ok := observation.Fields["CentiCpu"]
	if !ok {
		return 0, errors.New("reference Resources observation lacks CentiCpu")
	}
	var value uint64
	if err := json.Unmarshal(raw, &value); err != nil {
		return 0, err
	}
	return value, nil
}

func ioReferenceCPUShare(
	before, after ReferenceObservation,
	model HostClockModel,
	window HostWindow,
) (*IOSampledCPUShare, error) {
	result := &IOSampledCPUShare{
		Source: after.Source, Generation: after.Generation, Sequence: after.Sequence,
	}
	if before.Source != after.Source || before.Generation != after.Generation ||
		before.Sequence >= after.Sequence || before.UTC.After(after.UTC) {
		return nil, errors.New("IO CPU sample crosses source order or lifetime")
	}
	a, err := referenceCPUCounter(before)
	if err != nil {
		return nil, err
	}
	b, err := referenceCPUCounter(after)
	if err != nil {
		return nil, err
	}
	if b < a {
		return nil, errors.New("IO CPU cumulative counter decreased")
	}
	from, err := model.Occurrence(before.UTC, before.UTC, window)
	if err != nil {
		return nil, err
	}
	to, err := model.Occurrence(after.UTC, after.UTC, window)
	if err != nil {
		return nil, err
	}
	duration, err := BoundHostDuration(from, to)
	if err != nil {
		return nil, err
	}
	if !duration.OrderKnown || duration.LowerNS <= 0 ||
		duration.UpperNS < duration.LowerNS {
		result.Unavailable = "resource sample lacks qualified positive elapsed bounds"
		return result, nil
	}
	delta := new(big.Int).SetUint64(b - a)
	// Data.Accum.mkAccumTicksShare rounds the percentage of one core up to
	// the next integer. Preserve that operation before converting to cores.
	percentNumerator := new(big.Int).Mul(delta, big.NewInt(1_000_000_000))
	lowerPercent := new(big.Rat).SetFrac(
		percentNumerator,
		big.NewInt(duration.UpperNS),
	)
	upperPercent := new(big.Rat).SetFrac(
		percentNumerator,
		big.NewInt(duration.LowerNS),
	)
	lower := new(big.Rat).SetFrac(ceilRat(lowerPercent), big.NewInt(100))
	upper := new(big.Rat).SetFrac(ceilRat(upperPercent), big.NewInt(100))
	result.LowerCores, result.UpperCores = ratText(lower), ratText(upper)
	return result, nil
}

// ReduceReferenceIOTransactionProjection attributes the pinned reference
// Collected, Processed and Resources observations to the already accepted IO
// slot-filter population, then applies the MachPerf projection equations.
func ReduceReferenceIOTransactionProjection(
	reference *ReferenceAdmissionAnalysis,
	runtime []ReferenceRuntimeDiagnostics,
	schedule SlotClockSchedule,
	filtered IOSlotFilterResult,
	model HostClockModel,
	window HostWindow,
) (*IOTransactionProjection, error) {
	if reference == nil || len(filtered.Accepted) == 0 {
		return nil, errors.New(
			"reference IO projection lacks admissions or filtered slots",
		)
	}
	rows := make(
		map[uint64]*IOTransactionProjectionSlot,
		len(filtered.Accepted),
	)
	var slotLengthNS uint64
	for _, decision := range filtered.Accepted {
		if !decision.Accepted || decision.Row.ID == "" {
			return nil, errors.New(
				"IO projection received an invalid accepted slot",
			)
		}
		if rows[decision.Row.Slot] != nil {
			return nil, errors.New("IO projection repeats an accepted slot")
		}
		length, err := ioSlotLength(schedule, decision.Row.Slot)
		if err != nil {
			return nil, err
		}
		if slotLengthNS == 0 {
			slotLengthNS = length
		} else if length != slotLengthNS {
			return nil, errors.New("pinned IO projection spans different slot lengths")
		}
		rows[decision.Row.Slot] = &IOTransactionProjectionSlot{
			ID: decision.Row.ID, Slot: decision.Row.Slot, AcceptedComplete: reference.Totals.Complete,
		}
	}
	for _, session := range reference.Sessions {
		for i := range session.Batches {
			batch := &session.Batches[i]
			slot, err := ioSlotAt(schedule, batch.Collected.UTC)
			if err != nil {
				return nil, err
			}
			if row := rows[slot]; row != nil {
				if uint64(len(batch.Received)) > math.MaxUint64-row.Collected {
					return nil, errors.New("IO collected slot count overflows")
				}
				row.Collected += uint64(len(batch.Received))
			}
			if batch.Processed == nil {
				continue
			}
			slot, err = ioSlotAt(schedule, batch.Processed.UTC)
			if err != nil {
				return nil, err
			}
			if row := rows[slot]; row != nil {
				if uint64(len(batch.Accepted)) > math.MaxUint64-row.Accepted {
					return nil, errors.New("IO accepted slot count overflows")
				}
				row.Accepted += uint64(len(batch.Accepted))
				row.AcceptedComplete = row.AcceptedComplete && batch.Complete
			}
		}
	}
	runtime = slices.Clone(runtime)
	slices.SortFunc(runtime, func(a, b ReferenceRuntimeDiagnostics) int {
		return cmpReferenceRuntime(a, b)
	})
	type runtimeSource struct {
		source     string
		generation uint64
	}
	previous := make(map[runtimeSource]ReferenceObservation)
	for i := range runtime {
		observation := runtime[i].Observation
		key := runtimeSource{observation.Source, observation.Generation}
		before, hasBefore := previous[key]
		previous[key] = observation
		slot, err := ioSlotAt(schedule, observation.UTC)
		if err != nil {
			return nil, err
		}
		row := rows[slot]
		if row == nil {
			continue
		}
		if !hasBefore {
			row.CPU = &IOSampledCPUShare{
				Source: observation.Source, Generation: observation.Generation,
				Sequence:    observation.Sequence,
				Unavailable: "first cumulative resource observation is only a baseline",
			}
			continue
		}
		share, err := ioReferenceCPUShare(before, observation, model, window)
		if err != nil {
			return nil, err
		}
		row.CPU = share
	}
	ordered := make([]IOTransactionProjectionSlot, 0, len(rows))
	for _, decision := range filtered.Accepted {
		row := rows[decision.Row.Slot]
		if row == nil {
			return nil, errors.New("IO projection lost an accepted slot")
		}
		ordered = append(ordered, *row)
	}
	return SummarizeIOTransactionProjection(ordered, slotLengthNS)
}

func cmpReferenceRuntime(a, b ReferenceRuntimeDiagnostics) int {
	if order := a.Observation.UTC.Compare(b.Observation.UTC); order != 0 {
		return order
	}
	if a.Observation.Source != b.Observation.Source {
		return cmp.Compare(a.Observation.Source, b.Observation.Source)
	}
	if a.Observation.Generation != b.Observation.Generation {
		return cmp.Compare(a.Observation.Generation, b.Observation.Generation)
	}
	return cmp.Compare(a.Observation.Sequence, b.Observation.Sequence)
}
