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

import "errors"

// ReferenceForgeTiming retains the attempt and original endpoints of each
// measured edge. Durations remain UTC bounds with explicit window membership.
type ReferenceForgeTiming struct {
	Source          string             `json:"source"`
	Generation      uint64             `json:"generation"`
	Thread          string             `json:"thread"`
	Attempt         uint64             `json:"attempt"`
	Slot            uint64             `json:"slot,string"`
	AttemptComplete bool               `json:"attempt_complete"`
	Outcome         string             `json:"outcome"`
	Edge            ReferenceForgeEdge `json:"edge"`
	From            *UTCMembership     `json:"from_membership"`
	To              *UTCMembership     `json:"to_membership"`
	Duration        *UTCDurationBounds `json:"duration"`
	Inside          bool               `json:"inside"`
	Unavailable     string             `json:"unavailable"`
}

// QualifyReferenceForge keeps unqualified edges visible without fabricating
// durations. A required UTC trial must establish its clock bound before calling.
func QualifyReferenceForge(
	analysis *ReferenceForgeAnalysis,
	source UTCBound,
	window UTCWindow,
) ([]ReferenceForgeTiming, error) {
	if analysis == nil {
		return nil, errors.New("missing reference forge analysis")
	}
	var results []ReferenceForgeTiming
	for _, attempt := range analysis.Attempts {
		if attempt.Source == "" || attempt.Generation == 0 || attempt.Ordinal == 0 ||
			attempt.Thread == "" {
			return nil, errors.New("reference forge timing lacks attempt identity")
		}
		for _, edge := range attempt.Edges {
			for _, endpoint := range []ReferenceObservation{edge.From, edge.To} {
				if endpoint.Source != attempt.Source || endpoint.Generation != attempt.Generation ||
					endpoint.Thread != attempt.Thread ||
					endpoint.UTC.IsZero() {
					return nil, errors.New(
						"reference forge timing crosses attempt source identities",
					)
				}
			}
			result := ReferenceForgeTiming{
				Source:          attempt.Source,
				Generation:      attempt.Generation,
				Thread:          attempt.Thread,
				Attempt:         attempt.Ordinal,
				Slot:            attempt.Slot,
				Outcome:         attempt.Outcome,
				AttemptComplete: attempt.Complete,
				Edge:            edge,
			}
			if !source.valid() || !window.Clock.valid() {
				result.Unavailable = "UTC clock not qualified for the measurement window"
				results = append(results, result)
				continue
			}
			from, err := QualifyUTCOccurrence(edge.From.UTC, source, window)
			if err != nil {
				return nil, err
			}
			to, err := QualifyUTCOccurrence(edge.To.UTC, source, window)
			if err != nil {
				return nil, err
			}
			duration, err := BoundUTCDuration(edge.From.UTC, source, edge.To.UTC, source)
			if err != nil {
				return nil, err
			}
			result.From, result.To, result.Duration = &from, &to, &duration
			result.Inside = from.Location == "inside" && to.Location == "inside"
			results = append(results, result)
		}
	}
	return results, nil
}
