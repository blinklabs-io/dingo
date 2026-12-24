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
	"slices"
	"time"
)

func diffusionBoundaryWall(b *NativeDiffusionBoundary) (time.Time, string) {
	if b == nil {
		return time.Time{}, "native boundary was not correlated"
	}
	o := b.Observation
	switch b.Event {
	case "span.start":
		return o.StartUTC, ""
	case "span.end":
		return o.EndUTC, ""
	default:
		var at time.Time
		count := 0
		for _, event := range o.Events {
			if event.Name == b.Event {
				at = event.UTC
				count++
			}
		}
		if count != 1 {
			return time.Time{}, "native event boundary is missing or ambiguous"
		}
		return at, ""
	}
}

// QualifyNativeDiffusionHost maps each recorded wall read into a shared-host
// window whose boot/time namespace the caller attested. Native durations retain
// their independent monotonic offsets; wall reads never replace elapsed time.
func QualifyNativeDiffusionHost(
	rows []NativeDiffusionDelta,
	model HostClockModel,
	window HostWindow,
) []NativeDiffusionDelta {
	result := slices.Clone(rows)
	occurrence := func(b *NativeDiffusionBoundary) (*HostMembership, string) {
		at, reason := diffusionBoundaryWall(b)
		if reason != "" {
			return nil, reason
		}
		occurrence, err := model.Occurrence(at, at, window)
		if err != nil {
			return nil, err.Error()
		}
		return &occurrence, ""
	}
	for i := range result {
		row := &result[i]
		row.FromHost, row.FromHostUnavailable = occurrence(row.From)
		row.ToHost, row.ToHostUnavailable = occurrence(row.To)
		row.Inside = row.FromHost != nil && row.ToHost != nil &&
			row.FromHost.Location == "inside" &&
			row.ToHost.Location == "inside"
	}
	return result
}
