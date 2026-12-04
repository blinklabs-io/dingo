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
	"slices"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// HostClockModel establishes one measured Linux wall/monotonic relationship.
// Its UTC-formatted wall readings do not establish absolute UTC accuracy.
// Participants must share both the attested boot and time namespace.
type HostClockModel struct {
	BootID        string                     `json:"boot_id"`
	TimeNamespace string                     `json:"time_namespace"`
	FirstNS       int64                      `json:"first_monotonic_ns,string"`
	LastNS        int64                      `json:"last_monotonic_ns,string"`
	OffsetLowerNS int64                      `json:"wall_minus_monotonic_lower_ns,string"`
	OffsetUpperNS int64                      `json:"wall_minus_monotonic_upper_ns,string"`
	Pairs         []experiment.HostClockPair `json:"pairs"`
}

// HostMembership retains an occurrence in the shared kernel monotonic domain.
// It is distinct from an absolute UTC bound or a process-native elapsed time.
type HostMembership struct {
	EarliestNS int64  `json:"earliest_ns,string"`
	LatestNS   int64  `json:"latest_ns,string"`
	Location   string `json:"location"`
}

// HostWindow keeps both uncertain boundaries of a half-open local window.
type HostWindow struct {
	BootID        string         `json:"boot_id"`
	TimeNamespace string         `json:"time_namespace"`
	Start         HostMembership `json:"start"`
	End           HostMembership `json:"end"`
}

// ReduceHostClockPairs requires every observed pair to admit a common offset.
// Clock steps, changed domains, failed reads and missing coverage cannot be
// silently replaced by an NTP accuracy estimate or a configured tolerance.
func ReduceHostClockPairs(
	bootID, timeNamespace string,
	pairs []experiment.HostClockPair,
) (*HostClockModel, error) {
	if bootID == "" || timeNamespace == "" || len(pairs) < 2 {
		return nil, errors.New(
			"host clock needs attested boot/time namespace and complete paired coverage",
		)
	}
	model := &HostClockModel{
		BootID:        bootID,
		TimeNamespace: timeNamespace,
		Pairs:         slices.Clone(pairs),
	}
	for i, pair := range pairs {
		low, high, err := pair.OffsetBounds()
		if err != nil {
			return nil, err
		}
		if i > 0 && pair.BeforeNS < pairs[i-1].AfterNS {
			return nil, errors.New(
				"host clock pairs overlap or reverse their observed order",
			)
		}
		if i == 0 {
			model.OffsetLowerNS, model.OffsetUpperNS = low, high
		} else {
			model.OffsetLowerNS = max(model.OffsetLowerNS, low)
			model.OffsetUpperNS = min(model.OffsetUpperNS, high)
		}
		if model.OffsetLowerNS > model.OffsetUpperNS {
			return nil, errors.New(
				"host wall/monotonic offset changed during capture",
			)
		}
	}
	model.FirstNS, model.LastNS = pairs[0].AfterNS, pairs[len(pairs)-1].BeforeNS
	if model.LastNS <= model.FirstNS {
		return nil, errors.New("empty paired host clock coverage")
	}
	return model, nil
}

func hostClockSubtract(a, b int64) (int64, error) {
	if b > 0 && a < math.MinInt64+b || b < 0 && a > math.MaxInt64+b {
		return 0, errors.New("host clock coordinate overflows")
	}
	return a - b, nil
}

func (m HostClockModel) wallInterval(
	earliest, latest time.Time,
) (HostMembership, error) {
	var result HostMembership
	if m.BootID == "" || m.TimeNamespace == "" || m.LastNS <= m.FirstNS ||
		m.OffsetLowerNS > m.OffsetUpperNS ||
		earliest.IsZero() ||
		latest.Before(earliest) ||
		!time.Unix(0, earliest.UnixNano()).Equal(earliest) ||
		!time.Unix(0, latest.UnixNano()).Equal(latest) {
		return result, errors.New("invalid paired clock model or wall interval")
	}
	var err error
	result.EarliestNS, err = hostClockSubtract(
		earliest.UnixNano(),
		m.OffsetUpperNS,
	)
	if err != nil {
		return HostMembership{}, err
	}
	result.LatestNS, err = hostClockSubtract(latest.UnixNano(), m.OffsetLowerNS)
	return result, err
}

// Window maps the controller's recorded wall coordinates to the shared host
// clock. Its absolute UTC synchronization status is deliberately not used.
func (m HostClockModel) Window(start, end time.Time) (HostWindow, error) {
	result := HostWindow{BootID: m.BootID, TimeNamespace: m.TimeNamespace}
	if !end.After(start) {
		return result, errors.New("empty common-host measurement window")
	}
	var err error
	result.Start, err = m.wallInterval(start, start)
	if err != nil {
		return HostWindow{}, err
	}
	result.End, err = m.wallInterval(end, end)
	if err != nil {
		return HostWindow{}, err
	}
	if result.Start.EarliestNS < m.FirstNS || result.End.LatestNS > m.LastNS {
		return HostWindow{}, errors.New(
			"common-host measurement window exceeds paired clock coverage",
		)
	}
	if result.End.EarliestNS <= result.Start.LatestNS {
		return HostWindow{}, errors.New(
			"common-host measurement window boundaries are not ordered",
		)
	}
	return result, nil
}

var errHostClockCoverage = errors.New(
	"occurrence exceeds paired host clock coverage",
)

// Occurrence preserves the wall read's own uncertainty and kernel-domain
// mapping. A source outside the recorded capture cannot qualify a local join.
func (m HostClockModel) Occurrence(
	earliest, latest time.Time,
	window HostWindow,
) (HostMembership, error) {
	if window.BootID != m.BootID || window.TimeNamespace != m.TimeNamespace ||
		window.Start.EarliestNS > window.Start.LatestNS ||
		window.End.EarliestNS > window.End.LatestNS ||
		window.Start.LatestNS >= window.End.EarliestNS ||
		window.Start.EarliestNS < m.FirstNS ||
		window.End.LatestNS > m.LastNS {
		return HostMembership{}, errors.New(
			"occurrence and window use different or invalid host clock domains",
		)
	}
	result, err := m.wallInterval(earliest, latest)
	if err != nil {
		return HostMembership{}, err
	}
	if result.EarliestNS < m.FirstNS || result.LatestNS > m.LastNS {
		return HostMembership{}, errHostClockCoverage
	}
	result.Location = classifyHostInterval(result, window)
	return result, nil
}

// HostDurationBounds is an interval derived from two qualified occurrences in
// one kernel clock. It is separate from a process-native monotonic duration.
type HostDurationBounds struct {
	LowerNS    int64 `json:"lower_ns"`
	UpperNS    int64 `json:"upper_ns"`
	OrderKnown bool  `json:"order_known"`
}

// BoundHostDuration propagates both occurrence bounds. Its caller establishes
// their common domain; causal ordering remains uncertain when the lower bound
// is negative, and a wholly negative causal duration is rejected.
func BoundHostDuration(from, to HostMembership) (HostDurationBounds, error) {
	var result HostDurationBounds
	if from.EarliestNS > from.LatestNS || to.EarliestNS > to.LatestNS {
		return result, errors.New("invalid host duration occurrence bounds")
	}
	lower, err := hostClockSubtract(to.EarliestNS, from.LatestNS)
	if err != nil {
		return result, err
	}
	upper, err := hostClockSubtract(to.LatestNS, from.EarliestNS)
	if err != nil {
		return result, err
	}
	if upper < 0 {
		return result, errors.New("causal host duration is wholly negative")
	}
	return HostDurationBounds{
		LowerNS:    lower,
		UpperNS:    upper,
		OrderKnown: lower >= 0,
	}, nil
}

func classifyHostInterval(result HostMembership, window HostWindow) string {
	location := "boundary"
	switch {
	case result.LatestNS < window.Start.EarliestNS:
		location = "before"
	case result.EarliestNS >= window.End.LatestNS:
		location = "after"
	case result.EarliestNS >= window.Start.LatestNS && result.LatestNS < window.End.EarliestNS:
		location = "inside"
	}
	return location
}
