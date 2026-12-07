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
	"strconv"
	"time"
)

// HighCPUInterval classifies the average CPU use of an entire accounting interval against
// 85 percent of one core. It does not assert CPU behavior within that interval.
type HighCPUInterval struct {
	Before         uint64      `json:"before"`
	After          uint64      `json:"after"`
	Read           ReadBracket `json:"read"`
	Membership     string      `json:"membership"`
	Classification string      `json:"classification"`
	Lower          *string     `json:"lower_cores"`
	Upper          *string     `json:"upper_cores"`
}

// HighCPUSpan is an adjacent run of definitely or possibly high measured
// intervals. Censoring and the constituent observations remain explicit;
// duration is nanoseconds, not the reference report's slot count.
type HighCPUSpan struct {
	Item          string  `json:"item"`
	Kind          string  `json:"kind"`
	First         uint64  `json:"first"`
	Last          uint64  `json:"last"`
	Intervals     uint64  `json:"intervals"`
	LeftCensored  bool    `json:"left_censored"`
	RightCensored bool    `json:"right_censored"`
	Lower         *string `json:"lower_duration_ns"`
	Upper         *string `json:"upper_duration_ns"`
	Membership    string  `json:"membership"`
	Unavailable   string  `json:"unavailable"`
}

func runtimeScalarRate(
	delta *big.Rat,
	minimum, maximum int64,
) (*string, *string, error) {
	if delta.Sign() < 0 || minimum <= 0 || maximum < minimum {
		return nil, nil, errors.New("invalid native runtime rate interval")
	}
	numerator := new(big.Rat).Mul(delta, new(big.Rat).SetInt64(1_000_000_000))
	return scalarText(
			new(big.Rat).Quo(numerator, new(big.Rat).SetInt64(maximum)),
		), scalarText(
			new(big.Rat).Quo(numerator, new(big.Rat).SetInt64(minimum)),
		), nil
}

func reduceRuntimeAndSustainedDistributions(
	node NodeResources,
	generation uint64,
	window MeasurementWindow,
	wall func(time.Time, time.Time) (*HostMembership, error),
	controller func(ReadBracket) (*HostMembership, error),
	add func(string, string, string, ResourceDistributionSample, *HostMembership) error,
	result *ResourceDistributionResult,
) error {
	optionalCounter := func(o ReferenceObservation, key string) (*uint64, error) {
		raw, ok := o.Fields[key]
		if !ok {
			return nil, nil
		}
		if err := validateReferenceValue(raw, "uint"); err != nil {
			return nil, err
		}
		var v uint64
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return &v, nil
	}
	for i, r := range node.ReferenceRuntime {
		o := r.Observation
		if o.Source != node.Name || o.Generation != generation ||
			o.Sequence == 0 {
			return errors.New("reference scalar crosses source generation")
		}
		at, err := wall(o.UTC, o.UTC)
		if err != nil {
			return err
		}
		membership := "unqualified"
		if at != nil {
			membership = at.Location
		}
		for _, g := range []struct {
			name, unit, key string
		}{
			{"reference_heap_bytes", "bytes", "Heap"},
			{"reference_live_latest_gc_bytes", "bytes", "Live"},
			{"reference_allocated_bytes_total", "bytes", "Alloc"},
			{"reference_major_gc_count", "collections", "GcsMajor"},
			{"reference_minor_gc_count", "collections", "GcsMinor"},
		} {
			v, err := optionalCounter(o, g.key)
			if err != nil {
				return err
			}
			s := ResourceDistributionSample{
				Item:       fmt.Sprintf("reference_resource/%d", o.Sequence),
				Source:     o.Source,
				Sequence:   o.Sequence,
				Membership: membership,
				Provenance: "reference_resources_sample",
				Context: map[string]string{
					"field":          g.key,
					"latest_gc_kind": r.LatestGCKind,
					"live_refresh":   r.LiveRefresh,
				},
			}
			if v == nil {
				s.Unavailable = "optional reference Resources field absent"
			} else {
				s.Lower = scalarUint(*v)
				s.Upper = s.Lower
			}
			if err := add(g.name, g.unit, "reference_resources_sample", s, at); err != nil {
				return err
			}
		}
		for _, g := range []struct {
			name, unit, key string
			centiseconds    bool
		}{
			{"reference_cpu_cores", "cores", "CentiCpu", true},
			{"reference_mutator_cpu_cores", "cores", "CentiMut", true},
			{"reference_gc_cpu_cores", "cores", "CentiGC", true},
			{"reference_allocation_bytes_per_second", "bytes/second", "Alloc", false},
			{"reference_major_gc_per_second", "collections/second", "GcsMajor", false},
			{"reference_minor_gc_per_second", "collections/second", "GcsMinor", false},
			{"reference_storage_read_bytes_per_second", "bytes/second", "FsRd", false},
			{"reference_storage_write_bytes_per_second", "bytes/second", "FsWr", false},
			{"reference_network_read_bytes_per_second", "bytes/second", "NetRd", false},
			{"reference_network_write_bytes_per_second", "bytes/second", "NetWr", false},
			{"reference_block_io_wait_cores", "seconds/second", "CentiBlkIO", true},
		} {
			s := ResourceDistributionSample{
				Item: fmt.Sprintf(
					"reference_resource_interval/%d",
					o.Sequence,
				),
				Source:     o.Source,
				Sequence:   o.Sequence,
				Membership: membership,
				Provenance: "adjacent_reference_resources_counter_interval",
				Context:    map[string]string{"field": g.key},
			}
			s.Unavailable = "counter interval has no preceding source sample"
			intervalAt := at
			if i > 0 {
				before := node.ReferenceRuntime[i-1].Observation
				if before.Source != o.Source ||
					before.Generation != generation ||
					before.Sequence >= o.Sequence ||
					before.UTC.After(o.UTC) {
					return errors.New(
						"reference runtime rate crosses source order",
					)
				}
				intervalAt, err = wall(before.UTC, o.UTC)
				if err != nil {
					return err
				}
				s.Membership = "unqualified"
				if intervalAt != nil {
					s.Membership = intervalAt.Location
				}
				s.Context["before_sequence"] = strconv.FormatUint(
					before.Sequence,
					10,
				)
				a, err := optionalCounter(before, g.key)
				if err != nil {
					return err
				}
				b, err := optionalCounter(o, g.key)
				if err != nil {
					return err
				}
				s.Unavailable = "optional reference counter absent at an interval endpoint"
				if a != nil && b != nil {
					if *b < *a {
						return errors.New("reference runtime counter decreased")
					}
					start, err := wall(before.UTC, before.UTC)
					if err != nil {
						return err
					}
					end, err := wall(o.UTC, o.UTC)
					if err != nil {
						return err
					}
					s.Unavailable = "counter interval lacks qualified positive elapsed bounds"
					if start != nil && end != nil {
						minimum, err := hostClockSubtract(
							end.EarliestNS,
							start.LatestNS,
						)
						if err != nil {
							return err
						}
						maximum, err := hostClockSubtract(
							end.LatestNS,
							start.EarliestNS,
						)
						if err != nil {
							return err
						}
						if minimum > 0 && maximum >= minimum {
							delta := new(big.Rat).SetUint64(*b - *a)
							s.Context["native_delta"] = delta.RatString()
							if g.centiseconds {
								delta.Quo(delta, new(big.Rat).SetInt64(100))
							}
							s.Lower, s.Upper, err = runtimeScalarRate(
								delta,
								minimum,
								maximum,
							)
							if err != nil {
								return err
							}
							s.Unavailable = ""
							s.Context["minimum_elapsed_ns"] = strconv.FormatInt(
								minimum,
								10,
							)
							s.Context["maximum_elapsed_ns"] = strconv.FormatInt(
								maximum,
								10,
							)
						}
					}
				}
			}
			if err := add(g.name, g.unit, "adjacent_reference_resources_interval", s, intervalAt); err != nil {
				return err
			}
		}
	}
	for i, r := range node.GoRuntime {
		read := ReadBracket{
			StartNS: r.Sample.ReadStartNS,
			EndNS:   r.Sample.ReadEndNS,
		}
		s := ResourceDistributionSample{
			Item: fmt.Sprintf(
				"go_allocation_interval/%d",
				r.Sample.Sequence,
			),
			Source:      node.Name,
			Sequence:    r.Sample.Sequence,
			Membership:  r.Location,
			Provenance:  "same_go_runtime_lifetime_allocation_counter_interval",
			Unavailable: "counter interval has no preceding source sample",
		}
		if i > 0 {
			before := node.GoRuntime[i-1]
			read.StartNS = before.Sample.ReadStartNS
			s.Membership = distributionMembership(read, window)
			s.Unavailable = "allocation interval crosses an unqualified or changed Go runtime lifetime"
			if before.RuntimeLifetime != nil && r.RuntimeLifetime != nil &&
				*before.RuntimeLifetime == *r.RuntimeLifetime {
				a, b := new(
					big.Rat,
				).SetFloat64(before.Diagnostics.AllocatedBytesTotal),
					new(
						big.Rat,
					).SetFloat64(r.Diagnostics.AllocatedBytesTotal)
				if a == nil || b == nil {
					return errors.New("nonfinite Go allocation source")
				}
				minimum, err := hostClockSubtract(
					r.Sample.ReadStartNS,
					before.Sample.ReadEndNS,
				)
				if err != nil {
					return err
				}
				maximum, err := hostClockSubtract(
					r.Sample.ReadEndNS,
					before.Sample.ReadStartNS,
				)
				if err != nil {
					return err
				}
				s.Unavailable = "Go allocation interval lacks positive elapsed bounds"
				if minimum > 0 && maximum >= minimum {
					s.Lower, s.Upper, err = runtimeScalarRate(
						new(big.Rat).Sub(b, a),
						minimum,
						maximum,
					)
					if err != nil {
						return err
					}
					s.Unavailable = ""
					s.Context = map[string]string{
						"runtime_lifetime": strconv.FormatUint(
							*r.RuntimeLifetime,
							10,
						),
						"before_sequence": strconv.FormatUint(
							before.Sample.Sequence,
							10,
						),
					}
				}
			}
		}
		at, err := controller(read)
		if err != nil {
			return err
		}
		if err := add("go_allocation_bytes_per_second", "bytes/second", "same_go_runtime_lifetime_interval", s, at); err != nil {
			return err
		}
	}
	for _, missing := range node.UnavailableSamplerReads {
		if missing.Sampler != "go_runtime" {
			continue
		}
		s := ResourceDistributionSample{
			Item: fmt.Sprintf(
				"go_allocation_interval/%d",
				missing.Sequence,
			),
			Source:      missing.Source,
			Sequence:    missing.Sequence,
			Membership:  missing.Location,
			Provenance:  "verified_planned_endpoint_unavailable",
			Unavailable: missing.Reason,
			Context:     map[string]string{"action_id": missing.ActionID},
		}
		at, err := controller(missing.Read)
		if err != nil {
			return err
		}
		if err := add("go_allocation_bytes_per_second", "bytes/second", "same_go_runtime_lifetime_interval", s, at); err != nil {
			return err
		}
	}
	threshold := big.NewRat(17, 20)
	for _, r := range node.Intervals {
		a, b := new(
			big.Rat,
		).SetFloat64(r.Before.CPUSeconds),
			new(
				big.Rat,
			).SetFloat64(r.After.CPUSeconds)
		if a == nil || b == nil {
			return errors.New("nonfinite high CPU source")
		}
		lower, upper, err := runtimeScalarRate(
			new(big.Rat).Sub(b, a),
			r.MinimumElapsedNS,
			r.MaximumElapsedNS,
		)
		if err != nil {
			return err
		}
		lo, _ := scalarNumber(lower)
		hi, _ := scalarNumber(upper)
		classification := "uncertain"
		if lo.Cmp(threshold) >= 0 {
			classification = "high"
		} else if hi.Cmp(threshold) < 0 {
			classification = "low"
		}
		result.HighCPUIntervals = append(
			result.HighCPUIntervals,
			HighCPUInterval{
				Before: r.Before.Sequence,
				After:  r.After.Sequence,
				Read: ReadBracket{
					StartNS: r.Before.Read.StartNS,
					EndNS:   r.After.Read.EndNS,
				},
				Membership:     r.Location,
				Classification: classification,
				Lower:          lower,
				Upper:          upper,
			},
		)
	}
	for _, kind := range []string{"definite", "possible"} {
		matches := func(i int) bool {
			return result.HighCPUIntervals[i].Classification == "high" ||
				kind == "possible" &&
					result.HighCPUIntervals[i].Classification == "uncertain"
		}
		for first := 0; first < len(result.HighCPUIntervals); {
			if !matches(first) {
				first++
				continue
			}
			last := first
			intervalCount := uint64(1)
			for last+1 < len(result.HighCPUIntervals) && matches(last+1) && result.HighCPUIntervals[last].After == result.HighCPUIntervals[last+1].Before {
				last++
				intervalCount++
			}
			start, end := node.Intervals[first].Before.Read, node.Intervals[last].After.Read
			lo, err := hostClockSubtract(end.StartNS, start.EndNS)
			if err != nil {
				return err
			}
			hi, err := hostClockSubtract(end.EndNS, start.StartNS)
			if err != nil {
				return err
			}
			read := ReadBracket{StartNS: start.StartNS, EndNS: end.EndNS}
			span := HighCPUSpan{
				Item: fmt.Sprintf(
					"proc_high_cpu_%s/%d/%d",
					kind,
					result.HighCPUIntervals[first].Before,
					result.HighCPUIntervals[last].After,
				),
				Kind:      kind,
				First:     result.HighCPUIntervals[first].Before,
				Last:      result.HighCPUIntervals[last].After,
				Intervals: intervalCount,
				LeftCensored: first == 0 ||
					kind == "definite" &&
						result.HighCPUIntervals[first-1].Classification == "uncertain",
				RightCensored: last == len(result.HighCPUIntervals)-1 ||
					kind == "definite" &&
						result.HighCPUIntervals[last+1].Classification == "uncertain",
				Lower:      scalarInt(lo),
				Upper:      scalarInt(hi),
				Membership: distributionMembership(read, window),
			}
			if span.LeftCensored || span.RightCensored {
				span.Upper = nil
				span.Unavailable = "high CPU accounting run is censored at an unobserved or uncertain boundary"
			}
			result.HighCPUSpans = append(result.HighCPUSpans, span)
			s := ResourceDistributionSample{
				Item:        span.Item,
				Source:      node.Name,
				Sequence:    span.Last,
				Membership:  span.Membership,
				Lower:       span.Lower,
				Upper:       span.Upper,
				Unavailable: span.Unavailable,
				Provenance:  "adjacent_counter_intervals_at_85_percent_one_core",
				Context: map[string]string{
					"kind":            kind,
					"intervals":       strconv.FormatUint(span.Intervals, 10),
					"left_censored":   strconv.FormatBool(span.LeftCensored),
					"right_censored":  strconv.FormatBool(span.RightCensored),
					"threshold_cores": "17/20",
				},
			}
			at, err := controller(read)
			if err != nil {
				return err
			}
			if err := add("proc_high_cpu_"+kind+"_span_duration", "ns", "adjacent_counter_interval_runs", s, at); err != nil {
				return err
			}
			first = last + 1
		}
	}
	return nil
}
