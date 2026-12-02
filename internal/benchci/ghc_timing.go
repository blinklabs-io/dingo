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

// GHCClockCoverage bounds the host-clock observations bracketing the native
// runtime anchor and occurrence. It belongs to the same attested Linux boot.
type GHCClockCoverage struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Clock UTCBound  `json:"clock"`
}

// GHCCollectionTiming retains each process collection, its native duration,
// and uncertain window membership. Worker intervals are not collections.
type GHCCollectionTiming struct {
	Collection       uint64         `json:"collection"`
	NativeDurationNS uint64         `json:"native_duration_ns,string"`
	Start            *UTCMembership `json:"start"`
	End              *UTCMembership `json:"end"`
	Live             *UTCMembership `json:"live"`
	Inside           bool           `json:"inside"`
	Unavailable      string         `json:"unavailable"`
}

// QualifyGHCCollections maps the runtime's native clock through its own wall
// anchors. The separate wall/native reads contribute their full skew bound;
// neither receipt time nor a configured UTC tolerance supplies an anchor.
func QualifyGHCCollections(
	analysis *GHCCollections,
	coverage GHCClockCoverage,
	window UTCWindow,
) ([]GHCCollectionTiming, error) {
	if analysis == nil || analysis.PID == 0 || len(analysis.WallAnchors) == 0 {
		return nil, errors.New("missing native GHC process or clock anchors")
	}
	var rows []GHCCollectionTiming
	for i, collection := range analysis.Collections {
		row := GHCCollectionTiming{
			Collection:       uint64(i),
			NativeDurationNS: collection.DurationNS,
		}
		if !coverage.Clock.valid() || !window.Clock.valid() {
			row.Unavailable = "UTC clock not qualified for the GHC measurement window"
			rows = append(rows, row)
			continue
		}
		events := []GHCEvent{collection.Start, collection.End}
		if collection.LiveEvent != nil {
			events = append(events, *collection.LiveEvent)
		}
		occurrences := make([]UTCMembership, 0, len(events))
		for _, event := range events {
			occurrence, available, err := boundGHCEvent(
				event,
				analysis.WallAnchors,
				coverage,
				window,
			)
			if err != nil {
				return nil, err
			}
			if !available {
				row.Unavailable = "native GHC anchor or occurrence lies outside recorded host-clock coverage"
				break
			}
			occurrences = append(occurrences, occurrence)
		}
		if row.Unavailable == "" {
			if len(occurrences) != len(events) || len(occurrences) < 2 {
				return nil, errors.New(
					"GHC timing lacks the complete qualified occurrence population",
				)
			}
			row.Start, row.End = &occurrences[0], &occurrences[1]
			row.Inside = row.Start.Location == "inside" &&
				row.End.Location == "inside"
			if len(occurrences) == 3 {
				row.Live = &occurrences[2]
			}
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func boundGHCEvent(
	event GHCEvent,
	anchors []GHCWallAnchor,
	coverage GHCClockCoverage,
	window UTCWindow,
) (UTCMembership, bool, error) {
	var result UTCMembership
	if coverage.Start.IsZero() || !coverage.End.After(coverage.Start) ||
		window.Start.IsZero() || !window.End.After(window.Start) {
		return result, false, errors.New(
			"invalid GHC clock coverage or measurement window",
		)
	}
	if event.TimestampNS > math.MaxInt64 {
		return result, false, errors.New(
			"native GHC event exceeds nanosecond range",
		)
	}
	count := 0
	for _, anchor := range anchors {
		if anchor.Event.TimestampNS > math.MaxInt64 ||
			anchor.ReadSkewUpperNS > math.MaxInt64 ||
			anchor.ReadSkewUpperNS != anchor.Event.TimestampNS ||
			anchor.WallUTC.IsZero() {
			return result, false, errors.New(
				"invalid native GHC clock anchor or read-skew bound",
			)
		}
		skew := time.Duration(anchor.ReadSkewUpperNS)
		uncertainty := time.Duration(coverage.Clock.UncertaintyNS)
		if uncertainty > time.Duration(math.MaxInt64)-skew {
			return result, false, errors.New("GHC clock uncertainty overflows")
		}
		if anchor.WallUTC.Add(-uncertainty).Before(coverage.Start) ||
			anchor.WallUTC.Add(uncertainty+skew).After(coverage.End) {
			continue
		}
		nominal := anchor.WallUTC.Add(
			time.Duration(
				int64(event.TimestampNS) - int64(anchor.Event.TimestampNS),
			),
		)
		earliest, latest := nominal.Add(
			-uncertainty,
		), nominal.Add(
			uncertainty+skew,
		)
		if count == 0 || earliest.After(result.Earliest) {
			result.Earliest = earliest
		}
		if count == 0 || latest.Before(result.Latest) {
			result.Latest = latest
		}
		count++
	}
	if count == 0 {
		return result, false, nil
	}
	if result.Latest.Before(result.Earliest) {
		return result, false, errors.New(
			"GHC wall anchors contradict their measured clock bounds",
		)
	}
	if result.Earliest.Before(coverage.Start) ||
		result.Latest.After(coverage.End) {
		return UTCMembership{}, false, nil
	}
	result.Location = classifyUTCInterval(result, window)
	return result, true, nil
}
