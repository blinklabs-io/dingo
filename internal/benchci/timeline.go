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

// UTCBound retains a synchronized clock's measured uncertainty. Its caller
// must verify the recorded clock samples cover the source and measurement
// period; a configured tolerance is not a measured bound.
type UTCBound struct {
	Synchronized  bool  `json:"synchronized"`
	UncertaintyNS int64 `json:"uncertainty_ns"`
}

func (b UTCBound) valid() bool { return b.Synchronized && b.UncertaintyNS > 0 }

// UTCWindow keeps the controller's half-open measurement window and clock
// uncertainty separate from its monotonic accounting window.
type UTCWindow struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Clock UTCBound  `json:"clock"`
}

// UTCMembership bounds an occurrence instead of substituting journal arrival
// time. Boundary membership remains ambiguous even for an exact window edge.
type UTCMembership struct {
	Earliest time.Time `json:"earliest"`
	Latest   time.Time `json:"latest"`
	Location string    `json:"location"`
}

// QualifyUTCOccurrence classifies a source occurrence against both clocks'
// measured uncertainty. Unsynchronized timestamps cannot qualify a window.
func QualifyUTCOccurrence(
	at time.Time,
	source UTCBound,
	window UTCWindow,
) (UTCMembership, error) {
	var result UTCMembership
	at, window.Start, window.End = at.UTC(), window.Start.UTC(), window.End.UTC()
	if at.IsZero() || window.Start.IsZero() || window.End.IsZero() ||
		!window.End.After(window.Start) ||
		!source.valid() ||
		!window.Clock.valid() {
		return result, errors.New(
			"UTC membership requires measured synchronized clocks and a nonempty window",
		)
	}
	uncertainty := time.Duration(source.UncertaintyNS)
	controller := time.Duration(window.Clock.UncertaintyNS)
	result.Earliest, result.Latest = at.Add(-uncertainty), at.Add(uncertainty)
	result.Location = "boundary"
	switch {
	case result.Latest.Before(window.Start.Add(-controller)):
		result.Location = "before"
	case !result.Earliest.Before(window.End.Add(controller)):
		result.Location = "after"
	case !result.Earliest.Before(window.Start.Add(controller)) && result.Latest.Before(window.End.Add(-controller)):
		result.Location = "inside"
	}
	return result, nil
}

// UTCDurationBounds is a UTC-derived interval, never a native monotonic
// duration. A negative lower bound preserves unresolved clock ordering.
type UTCDurationBounds struct {
	LowerNS    int64 `json:"lower_ns"`
	UpperNS    int64 `json:"upper_ns"`
	OrderKnown bool  `json:"order_known"`
}

// BoundUTCDuration propagates both endpoint bounds. A wholly negative causal
// interval is contradictory; an interval crossing zero remains ambiguous.
func BoundUTCDuration(
	from time.Time,
	fromClock UTCBound,
	to time.Time,
	toClock UTCBound,
) (UTCDurationBounds, error) {
	var result UTCDurationBounds
	from, to = from.UTC(), to.UTC()
	if from.IsZero() || to.IsZero() || !fromClock.valid() || !toClock.valid() ||
		fromClock.UncertaintyNS > math.MaxInt64-toClock.UncertaintyNS {
		return result, errors.New(
			"UTC duration requires finite measured synchronized endpoint bounds",
		)
	}
	delta := to.Sub(from)
	if !from.Add(delta).Equal(to) {
		return result, errors.New("UTC duration exceeds the nanosecond range")
	}
	uncertainty := fromClock.UncertaintyNS + toClock.UncertaintyNS
	nominal := delta.Nanoseconds()
	if nominal < math.MinInt64+uncertainty ||
		nominal > math.MaxInt64-uncertainty {
		return result, errors.New("UTC duration bound overflows")
	}
	result.LowerNS, result.UpperNS = nominal-uncertainty, nominal+uncertainty
	if result.UpperNS < 0 {
		return UTCDurationBounds{}, errors.New(
			"UTC causal order contradicts both measured clock bounds",
		)
	}
	result.OrderKnown = result.LowerNS >= 0
	return result, nil
}

func classifyUTCInterval(occurrence UTCMembership, window UTCWindow) string {
	controller := time.Duration(window.Clock.UncertaintyNS)
	switch {
	case occurrence.Latest.Before(window.Start.Add(-controller)):
		return "before"
	case !occurrence.Earliest.Before(window.End.Add(controller)):
		return "after"
	case !occurrence.Earliest.Before(window.Start.Add(controller)) && occurrence.Latest.Before(window.End.Add(-controller)):
		return "inside"
	default:
		return "boundary"
	}
}
