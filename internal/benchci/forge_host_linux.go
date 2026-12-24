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
	"reflect"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// NativeForgeHostTiming retains native intervals and their common-host window
// membership separately. A wall-clock interval cannot replace a missing native
// duration; counts, outcomes and precomputation remain in NativeForgeAnalysis.
type NativeForgeHostTiming struct {
	Observation       experiment.NativeObservation `json:"observation"`
	Start             HostMembership               `json:"start"`
	End               HostMembership               `json:"end"`
	NativeDurationNS  *int64                       `json:"native_duration_ns"`
	Inside            bool                         `json:"inside"`
	NativeUnavailable string                       `json:"native_unavailable"`
	StartUnavailable  string                       `json:"start_unavailable"`
	EndUnavailable    string                       `json:"end_unavailable"`
}

// QualifyNativeHostForge qualifies all attempts, phases, candidates, adoption
// and independent precomputation records. Shared observations appear once,
// keyed by the exporter lifetime and sequence, without collapsing attempts
// that happened to sign the same header hash.
func QualifyNativeHostForge(
	analysis *NativeForgeAnalysis,
	model HostClockModel,
	window HostWindow,
) ([]NativeForgeHostTiming, error) {
	if analysis == nil {
		return nil, errors.New("missing native forge analysis")
	}
	seen := map[string]map[uint64]experiment.NativeObservation{}
	var rows []NativeForgeHostTiming
	add := func(observation experiment.NativeObservation) error {
		if observation.Source == "" || observation.Sequence == 0 {
			return errors.New("native forge host timing lacks source identity")
		}
		if seen[observation.Source] == nil {
			seen[observation.Source] = map[uint64]experiment.NativeObservation{}
		}
		if previous, exists := seen[observation.Source][observation.Sequence]; exists {
			if !reflect.DeepEqual(previous, observation) {
				return errors.New(
					"native forge host timing has contradictory source records",
				)
			}
			return nil
		}
		seen[observation.Source][observation.Sequence] = observation
		start, err := model.Occurrence(
			observation.StartUTC,
			observation.StartUTC,
			window,
		)
		startErr := err
		if startErr != nil && !errors.Is(startErr, errHostClockCoverage) {
			return startErr
		}
		end, endErr := model.Occurrence(
			observation.EndUTC,
			observation.EndUTC,
			window,
		)
		if endErr != nil && !errors.Is(endErr, errHostClockCoverage) {
			return endErr
		}
		row := NativeForgeHostTiming{
			Observation: observation,
			Start:       start,
			End:         end,
			Inside: startErr == nil && endErr == nil &&
				start.Location == "inside" && end.Location == "inside",
		}
		if startErr != nil {
			row.Start.Location = "unqualified"
			row.StartUnavailable = startErr.Error()
		}
		if endErr != nil {
			row.End.Location = "unqualified"
			row.EndUnavailable = endErr.Error()
		}
		duration, err := observation.Clock.DurationNS()
		if err == nil {
			row.NativeDurationNS = &duration
		} else {
			row.NativeUnavailable = err.Error()
		}
		rows = append(rows, row)
		return nil
	}
	for _, attempt := range analysis.Attempts {
		if err := add(attempt.Observation); err != nil {
			return nil, err
		}
		for _, phase := range attempt.Phases {
			if err := add(phase.Observation); err != nil {
				return nil, err
			}
		}
		for _, candidate := range attempt.Candidates {
			if err := add(candidate.Observation); err != nil {
				return nil, err
			}
			if candidate.SelfAdopted != nil {
				if err := add(*candidate.SelfAdopted); err != nil {
					return nil, err
				}
			}
		}
		if attempt.SelfAdoption != nil {
			if err := add(attempt.SelfAdoption.Observation); err != nil {
				return nil, err
			}
		}
	}
	for _, precompute := range analysis.Precomputations {
		if err := add(precompute.Observation); err != nil {
			return nil, err
		}
		for _, phase := range precompute.Phases {
			if err := add(phase.Observation); err != nil {
				return nil, err
			}
		}
	}
	return rows, nil
}
