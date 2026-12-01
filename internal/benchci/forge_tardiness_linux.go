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
	"time"

	pcommon "github.com/blinklabs-io/gouroboros/protocol/common"
)

// ForgeSlotCalendar retains each acquired calendar covering an attempt's slot.
// SummaryIndex is a native history position, not an inferred network era ID.
type ForgeSlotCalendar struct {
	Source                   string          `json:"source"`
	Generation               uint64          `json:"generation"`
	JournalSequence          uint64          `json:"journal_sequence"`
	Point                    pcommon.Point   `json:"point"`
	Boundary                 SlotStartBounds `json:"boundary"`
	ReferenceSource          string          `json:"reference_source"`
	ReferenceJournalSequence uint64          `json:"reference_journal_sequence"`
}

// ForgeTardiness measures the declared calendar slot start to the actual native
// loop entry. Negative offsets remain finite; UTC uncertainty is propagated
// once for the observed clock, never assigned to the calendar as a second clock.
// This is not a monotonic phase duration or the start of leadership evaluation.
type ForgeTardiness struct {
	Source      string              `json:"source"`
	Generation  uint64              `json:"generation"`
	Sequence    uint64              `json:"sequence"`
	Boundary    string              `json:"boundary"`
	Slot        *uint64             `json:"slot"`
	At          time.Time           `json:"at"`
	Outcome     string              `json:"outcome"`
	Calendars   []ForgeSlotCalendar `json:"calendars"`
	Occurrence  *UTCMembership      `json:"occurrence"`
	LowerNS     *int64              `json:"lower_ns"`
	UpperNS     *int64              `json:"upper_ns"`
	Inside      bool                `json:"inside"`
	Unavailable string              `json:"unavailable"`
}

// ReduceForgeTardiness preserves every native attempt and refusal. Its caller
// verifies source completeness, acquired calendar correspondence and coverage
// by the measured absolute clock bound. Missing slots, horizons or UTC quality
// retain a row with no invented finite delay.
func ReduceForgeTardiness(
	node NodeResources,
	generation uint64,
	bound UTCBound,
	window UTCWindow,
) ([]ForgeTardiness, error) {
	if node.Name == "" || generation == 0 {
		return nil, errors.New("forge tardiness lacks daemon identity")
	}
	var rows []ForgeTardiness
	if node.Forge != nil {
		for _, attempt := range node.Forge.Attempts {
			rows = append(
				rows,
				ForgeTardiness{
					Source:     attempt.Observation.Source,
					Generation: generation,
					Sequence:   attempt.Observation.Sequence,
					Boundary:   "native_forge_attempt_start",
					Slot:       attempt.Slot,
					At:         attempt.Observation.StartUTC,
					Outcome:    attempt.Outcome,
				},
			)
		}
	}
	if node.ReferenceForge != nil {
		for _, attempt := range node.ReferenceForge.Attempts {
			if attempt.Source != node.Name ||
				attempt.Generation != generation ||
				len(attempt.Observations) == 0 {
				return nil, errors.New(
					"reference forge tardiness crosses source lifetimes or lacks its loop entry",
				)
			}
			start := attempt.Observations[0]
			if start.Namespace != "Forge.Loop.StartLeadershipCheck" ||
				start.Source != attempt.Source ||
				start.Generation != attempt.Generation {
				return nil, errors.New(
					"reference forge tardiness does not begin at its native loop trace",
				)
			}
			slot := attempt.Slot
			rows = append(
				rows,
				ForgeTardiness{
					Source:     start.Source,
					Generation: generation,
					Sequence:   start.Sequence,
					Boundary:   "reference_start_leadership_check_trace",
					Slot:       &slot,
					At:         start.UTC,
					Outcome:    attempt.Outcome,
				},
			)
		}
	}
	for index := range rows {
		row := &rows[index]
		if row.Source == "" || row.Sequence == 0 {
			return nil, errors.New(
				"forge tardiness lacks native record identity",
			)
		}
		occurrence, qualificationErr := QualifyUTCOccurrence(
			row.At,
			bound,
			window,
		)
		if qualificationErr == nil {
			row.Occurrence = &occurrence
			row.Inside = occurrence.Location == "inside"
		}
		if row.Slot == nil {
			row.Unavailable = "native attempt did not establish a slot"
			continue
		}
		// The output owns the slot rather than aliasing the native analysis.
		slot := *row.Slot
		row.Slot = &slot
		var chosen *SlotStartBounds
		for _, clock := range node.SlotClocks {
			if clock.Source != node.Name || clock.Generation != generation {
				return nil, errors.New(
					"forge calendar crosses daemon generations",
				)
			}
			start, err := clock.Schedule.SlotStart(slot)
			if errors.Is(err, errSlotClockCoverage) {
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("forge slot calendar: %w", err)
			}
			if chosen != nil &&
				(!chosen.Earliest.Equal(start.Earliest) || !chosen.Latest.Equal(start.Latest)) {
				return nil, errors.New(
					"forge slot has contradictory acquired calendar boundaries",
				)
			}
			chosen = &start
			row.Calendars = append(
				row.Calendars,
				ForgeSlotCalendar{
					Source:                   clock.Source,
					Generation:               clock.Generation,
					JournalSequence:          clock.JournalSequence,
					Point:                    clock.Point,
					Boundary:                 start,
					ReferenceSource:          clock.ReferenceSource,
					ReferenceJournalSequence: clock.ReferenceJournalSequence,
				},
			)
			row.Calendars[len(row.Calendars)-1].Point.Hash = append(
				[]byte(nil),
				clock.Point.Hash...)
		}
		if chosen == nil {
			row.Unavailable = "no acquired calendar covers the native attempt slot"
			continue
		}
		if qualificationErr != nil {
			row.Unavailable = qualificationErr.Error()
			continue
		}
		difference := func(from, to time.Time) (int64, error) {
			delta := to.Sub(from)
			if !from.Add(delta).Equal(to) {
				return 0, errors.New("forge tardiness exceeds nanosecond range")
			}
			return delta.Nanoseconds(), nil
		}
		lower, err := difference(chosen.Latest, occurrence.Earliest)
		if err != nil {
			return nil, err
		}
		upper, err := difference(chosen.Earliest, occurrence.Latest)
		if err != nil {
			return nil, err
		}
		row.LowerNS, row.UpperNS = &lower, &upper
	}
	return rows, nil
}
