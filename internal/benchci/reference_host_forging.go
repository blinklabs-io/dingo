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

// ReferenceForgeHostTiming retains each real forge edge and its qualification
// in the shared Linux clock. These are bounded log-emission intervals, not
// invented runtime-monotonic spans or relabeled native acquisition phases.
type ReferenceForgeHostTiming struct {
	Source          string             `json:"source"`
	Generation      uint64             `json:"generation"`
	Thread          string             `json:"thread"`
	Attempt         uint64             `json:"attempt"`
	Slot            uint64             `json:"slot,string"`
	AttemptComplete bool               `json:"attempt_complete"`
	Outcome         string             `json:"outcome"`
	Edge            ReferenceForgeEdge `json:"edge"`
	From            HostMembership     `json:"from_membership"`
	To              HostMembership     `json:"to_membership"`
	Duration        HostDurationBounds `json:"duration"`
	Inside          bool               `json:"inside"`
}

// QualifyReferenceHostForge uses the same source/attempt identity checks as
// UTC qualification while requiring a recorded common-host model instead.
func QualifyReferenceHostForge(
	analysis *ReferenceForgeAnalysis,
	model HostClockModel,
	window HostWindow,
) ([]ReferenceForgeHostTiming, error) {
	checked, err := QualifyReferenceForge(analysis, UTCBound{}, UTCWindow{})
	if err != nil {
		return nil, err
	}
	var rows []ReferenceForgeHostTiming
	for _, row := range checked {
		from, err := model.Occurrence(
			row.Edge.From.UTC,
			row.Edge.From.UTC,
			window,
		)
		if err != nil {
			return nil, err
		}
		to, err := model.Occurrence(row.Edge.To.UTC, row.Edge.To.UTC, window)
		if err != nil {
			return nil, err
		}
		duration, err := BoundHostDuration(from, to)
		if err != nil {
			return nil, err
		}
		rows = append(
			rows,
			ReferenceForgeHostTiming{
				Source:          row.Source,
				Generation:      row.Generation,
				Thread:          row.Thread,
				Attempt:         row.Attempt,
				Slot:            row.Slot,
				AttemptComplete: row.AttemptComplete,
				Outcome:         row.Outcome,
				Edge:            row.Edge,
				From:            from,
				To:              to,
				Duration:        duration,
				Inside: from.Location == "inside" &&
					to.Location == "inside",
			},
		)
	}
	return rows, nil
}
