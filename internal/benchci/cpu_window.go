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
	"time"
)

// CPUCounterBoundary keeps the nearest actual counter observations on either
// side of one controller-clock boundary. A read straddling that boundary
// cannot supply either bound.
type CPUCounterBoundary struct {
	Lower ResourceCounters `json:"lower"`
	Upper ResourceCounters `json:"upper"`
}

// WholeNodeCPUWindow bounds the procfs counter delta over exactly the declared
// half-open window. It does not prorate read intervals or substitute only the
// wholly contained intervals for the complete window. Units are CPU seconds.
type WholeNodeCPUWindow struct {
	Window       MeasurementWindow  `json:"window"`
	Start        CPUCounterBoundary `json:"start"`
	End          CPUCounterBoundary `json:"end"`
	LowerSeconds float64            `json:"lower_seconds"`
	UpperSeconds float64            `json:"upper_seconds"`
}

// BoundWholeNodeCPU uses cumulative-counter monotonicity and every read bracket
// to bound the full-window numerator. Its caller verifies source completeness
// and node eligibility before aligning it with a processed population.
func BoundWholeNodeCPU(
	samples []ResourceCounters,
	window MeasurementWindow,
) (*WholeNodeCPUWindow, error) {
	return boundWholeNodeCPU(samples, window, false)
}

func boundWholeNodeCPU(
	samples []ResourceCounters,
	window MeasurementWindow,
	finalCounter bool,
) (*WholeNodeCPUWindow, error) {
	if !window.valid() || len(samples) < 2 {
		return nil, errors.New("whole-node CPU needs a complete counter window")
	}
	regular := len(samples)
	if finalCounter {
		regular--
		before, after := samples[regular-1], samples[regular]
		if before.Identity != after.Identity ||
			after.Sequence <= before.Sequence ||
			after.Read.StartNS < before.Read.EndNS ||
			after.Read.EndNS < after.Read.StartNS ||
			after.Read.EndNS-after.Read.StartNS > int64(100*time.Millisecond) ||
			math.IsNaN(after.CPUSeconds) || math.IsInf(after.CPUSeconds, 0) ||
			after.CPUSeconds < before.CPUSeconds || after.RSSBytes == 0 ||
			after.OSThreads <= 0 || after.ReadBytes < before.ReadBytes ||
			after.WriteBytes < before.WriteBytes ||
			after.ReadChars < before.ReadChars ||
			after.WriteChars < before.WriteChars {
			return nil, errors.New(
				"whole-node final counter is invalid or decreased",
			)
		}
	}
	for i := 1; i < regular; i++ {
		if _, err := ReduceResourceInterval(samples[i-1], samples[i], window); err != nil {
			return nil, err
		}
	}
	boundary := func(at int64) (CPUCounterBoundary, error) {
		var result CPUCounterBoundary
		lower, upper := false, false
		for _, sample := range samples {
			if sample.Read.EndNS <= at {
				result.Lower = sample
				lower = true
			}
			if !upper && sample.Read.StartNS >= at {
				result.Upper = sample
				upper = true
			}
		}
		if !lower || !upper {
			return result, errors.New(
				"whole-node CPU counters do not bracket both window boundaries",
			)
		}
		return result, nil
	}
	start, err := boundary(window.StartNS)
	if err != nil {
		return nil, err
	}
	end, err := boundary(window.EndNS)
	if err != nil {
		return nil, err
	}
	return &WholeNodeCPUWindow{
		Window: window, Start: start, End: end,
		LowerSeconds: max(0, end.Lower.CPUSeconds-start.Upper.CPUSeconds),
		UpperSeconds: end.Upper.CPUSeconds - start.Lower.CPUSeconds,
	}, nil
}
