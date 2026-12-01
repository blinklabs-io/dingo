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

package experiment

import (
	"errors"
	"time"
)

// MeasurementBoundary preserves the planned window separately from controller
// wakeup and journal collection. Both offsets share Record.ElapsedNS's origin.
type MeasurementBoundary struct {
	Scheduled      time.Time `json:"scheduled"`
	ScheduledNS    int64     `json:"scheduled_elapsed_ns"`
	OccurredNS     int64     `json:"occurred_elapsed_ns"`
	DurationNS     int64     `json:"duration_ns"`
	WakeLatenessNS int64     `json:"wake_lateness_ns"`
}

// MeasureBoundary records a start or end using the controller's native clock.
// Analysis uses scheduled offsets for the half-open declared window; collection
// latency or a late wakeup must not silently extend that window.
func (j *Journal) MeasureBoundary(
	kind string,
	scheduled time.Time,
	duration time.Duration,
) error {
	if kind != "start" && kind != "end" || duration <= 0 {
		return errors.New("invalid measurement boundary kind or duration")
	}
	if !nativeMonotonicTime(scheduled) {
		return errors.New("measurement boundary lacks native monotonic time")
	}
	now := time.Now()
	if scheduled.Before(j.start) || now.Before(scheduled) {
		return errors.New(
			"measurement boundary precedes recording or has not occurred",
		)
	}
	return j.Append(
		"controller",
		0,
		"trial.measurement."+kind,
		now,
		MeasurementBoundary{
			Scheduled: scheduled.UTC(), ScheduledNS: scheduled.Sub(j.start).Nanoseconds(),
			OccurredNS: now.Sub(j.start).
				Nanoseconds(),
			DurationNS:     int64(duration),
			WakeLatenessNS: now.Sub(scheduled).Nanoseconds(),
		},
	)
}

// nativeMonotonicTime detects the monotonic component removed by Round(0).
func nativeMonotonicTime(at time.Time) bool { return at != at.Round(0) }
