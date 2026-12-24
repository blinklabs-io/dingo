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
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// ForgePhaseSample preserves phase, parent and terminal-outcome provenance.
// Window membership selects phase completion or a candidate endpoint observation,
// independently of the start boundary. Open reference tails remain optional.
type ForgePhaseSample struct {
	Value             WindowIntervalSample `json:"value"`
	Source            string               `json:"source"`
	Generation        uint64               `json:"generation"`
	Sequence          uint64               `json:"sequence"`
	ParentSequence    uint64               `json:"parent_sequence"`
	Outcome           string               `json:"outcome"`
	WindowUnavailable string               `json:"window_unavailable"`
}

// ForgePhaseDistribution keeps native spans and reference trace edges in
// distinct populations. Attempt work and independent precomputation are not
// mixed, and shared preparation is counted once rather than once per consumer.
type ForgePhaseDistribution struct {
	Kind             string                   `json:"kind"`
	Scope            string                   `json:"scope"`
	Boundary         string                   `json:"boundary"`
	Unit             string                   `json:"unit"`
	WindowPopulation string                   `json:"window_population"`
	Samples          []ForgePhaseSample       `json:"samples"`
	Quantiles        []WindowIntervalQuantile `json:"quantiles"`
}

// ReduceForgePhaseDistributions retains failed work, refusals and incomplete
// reference iterations. Possible successors of an open trace remain optional
// unbounded samples in each affected edge population. No absent tail is made
// into a successful completion or a zero-duration phase.
func ReduceForgePhaseDistributions(
	node NodeResources,
	generation uint64,
) ([]ForgePhaseDistribution, error) {
	if node.Name == "" || generation == 0 {
		return nil, errors.New("forge phase distributions lack daemon identity")
	}
	groups := map[string]*ForgePhaseDistribution{}
	seen := map[string]bool{}
	add := func(kind, scope, boundary string, sample ForgePhaseSample) error {
		if sample.Source == "" || sample.Sequence == 0 ||
			sample.ParentSequence == 0 ||
			boundary == "" ||
			seen[sample.Value.Item] {
			return errors.New(
				"forge phase distribution lacks a distinct source or parent identity",
			)
		}
		seen[sample.Value.Item] = true
		key := kind + "/" + scope + "/" + boundary
		if groups[key] == nil {
			population := "phase_completion"
			if kind == "native_candidate_interval" {
				population = "endpoint_observation"
			}
			groups[key] = &ForgePhaseDistribution{
				Kind:             kind,
				Scope:            scope,
				Boundary:         boundary,
				Unit:             "ns",
				WindowPopulation: population,
			}
		}
		groups[key].Samples = append(groups[key].Samples, sample)
		return nil
	}
	nativeHost := map[string]NativeForgeHostTiming{}
	nativeKey := func(source string, sequence uint64) string { return fmt.Sprintf("%q/%d", source, sequence) }
	for _, row := range node.NativeForgeHostTimings {
		key := nativeKey(row.Observation.Source, row.Observation.Sequence)
		if _, ok := nativeHost[key]; ok {
			return nil, errors.New("duplicate native forge host qualification")
		}
		nativeHost[key] = row
	}
	native := func(o experiment.NativeObservation, parent experiment.NativeObservation, scope, outcome string) error {
		if o.Source != parent.Source {
			return errors.New("native phase crosses its parent source lifetime")
		}
		key := nativeKey(o.Source, o.Sequence)
		sample := ForgePhaseSample{
			Source:         o.Source,
			Generation:     generation,
			Sequence:       o.Sequence,
			ParentSequence: parent.Sequence,
			Outcome:        outcome,
			Value: WindowIntervalSample{
				Item:       "native/" + key,
				Membership: "unqualified",
			},
		}
		if host, ok := nativeHost[key]; ok {
			if host.Observation.Name != o.Name ||
				!host.Observation.StartUTC.Equal(o.StartUTC) ||
				!host.Observation.EndUTC.Equal(o.EndUTC) {
				return errors.New(
					"native phase host qualification describes a different source occurrence",
				)
			}
			sample.Value.Membership = host.End.Location
			sample.WindowUnavailable = host.EndUnavailable
		} else {
			sample.WindowUnavailable = "common-host phase completion was not qualified"
		}
		duration, err := o.Clock.DurationNS()
		if err != nil {
			sample.Value.Unavailable = err.Error()
		} else {
			low, high := duration, duration
			sample.Value.LowerNS = &low
			sample.Value.UpperNS = &high
		}
		return add("native_span", scope, o.Name, sample)
	}
	if node.Forge != nil {
		for _, attempt := range node.Forge.Attempts {
			if err := native(attempt.Observation, attempt.Observation, "attempt", attempt.Outcome); err != nil {
				return nil, err
			}
			for _, phase := range attempt.Phases {
				if err := native(phase.Observation, attempt.Observation, "attempt", attempt.Outcome); err != nil {
					return nil, err
				}
			}
			for _, candidate := range attempt.Candidates {
				if candidate.Observation.Source != attempt.Observation.Source {
					return nil, errors.New(
						"candidate interval crosses its parent source lifetime",
					)
				}
				for _, interval := range candidate.Timings {
					key := nativeKey(
						candidate.Observation.Source,
						interval.ToSequence,
					)
					sample := ForgePhaseSample{
						Source:         candidate.Observation.Source,
						Generation:     generation,
						Sequence:       interval.ToSequence,
						ParentSequence: attempt.Observation.Sequence,
						Outcome:        attempt.Outcome,
						Value: WindowIntervalSample{
							Item:        "native_candidate/" + key + "/" + interval.Name,
							Membership:  "unqualified",
							Unavailable: interval.Unavailable,
						},
					}
					if host, ok := nativeHost[key]; ok {
						sample.Value.Membership = host.End.Location
						sample.WindowUnavailable = host.EndUnavailable
					} else {
						sample.WindowUnavailable = "candidate interval endpoint observation was not qualified"
					}
					if interval.DurationNS != nil {
						low, high := *interval.DurationNS, *interval.DurationNS
						sample.Value.LowerNS, sample.Value.UpperNS = &low, &high
					}
					if err := add("native_candidate_interval", "attempt", interval.Name, sample); err != nil {
						return nil, err
					}
				}
			}
		}
		for _, preparation := range node.Forge.Precomputations {
			if err := native(preparation.Observation, preparation.Observation, "precomputation", preparation.Outcome); err != nil {
				return nil, err
			}
			for _, phase := range preparation.Phases {
				if err := native(phase.Observation, preparation.Observation, "precomputation", preparation.Outcome); err != nil {
					return nil, err
				}
			}
		}
	}
	referenceKey := func(source, thread string, attempt, from, to uint64) string {
		return fmt.Sprintf(
			"%q/%d/%q/%d/%d/%d",
			source,
			generation,
			thread,
			attempt,
			from,
			to,
		)
	}
	referenceHost := map[string]ReferenceForgeHostTiming{}
	for _, row := range node.ReferenceForgeHostTimings {
		if row.Generation != generation {
			return nil, errors.New(
				"reference phase qualification crosses daemon generations",
			)
		}
		key := referenceKey(
			row.Source,
			row.Thread,
			row.Attempt,
			row.Edge.From.Sequence,
			row.Edge.To.Sequence,
		)
		if _, ok := referenceHost[key]; ok {
			return nil, errors.New(
				"duplicate reference forge host qualification",
			)
		}
		referenceHost[key] = row
	}
	if node.ReferenceForge != nil {
		for _, attempt := range node.ReferenceForge.Attempts {
			if attempt.Source != node.Name ||
				attempt.Generation != generation ||
				len(attempt.Observations) == 0 {
				return nil, errors.New(
					"reference phase distribution crosses source lifetimes or lacks its loop entry",
				)
			}
			parent := attempt.Observations[0]
			for _, edge := range attempt.Edges {
				key := referenceKey(
					attempt.Source,
					attempt.Thread,
					attempt.Ordinal,
					edge.From.Sequence,
					edge.To.Sequence,
				)
				sample := ForgePhaseSample{
					Source:         attempt.Source,
					Generation:     generation,
					Sequence:       edge.To.Sequence,
					ParentSequence: parent.Sequence,
					Outcome:        attempt.Outcome,
					Value: WindowIntervalSample{
						Item:       "reference/" + key,
						Membership: "unqualified",
					},
				}
				if host, ok := referenceHost[key]; ok {
					if host.Edge.Name != edge.Name ||
						!host.Edge.From.UTC.Equal(edge.From.UTC) ||
						!host.Edge.To.UTC.Equal(edge.To.UTC) {
						return nil, errors.New(
							"reference phase qualification describes a different source edge",
						)
					}
					sample.Value.Membership = host.To.Location
					low, high := host.Duration.LowerNS, host.Duration.UpperNS
					sample.Value.LowerNS, sample.Value.UpperNS = &low, &high
				} else {
					sample.Value.Unavailable = "qualified reference trace interval was not recorded"
					sample.WindowUnavailable = "common-host phase completion was not qualified"
				}
				if err := add("reference_trace_edge", "attempt", edge.Name, sample); err != nil {
					return nil, err
				}
			}
			if !attempt.Complete {
				last := attempt.Observations[len(attempt.Observations)-1]
				options := map[string]bool{}
				for _, name := range referenceForgeTransitions[strings.TrimPrefix(last.Namespace, "Forge.Loop.")] {
					options[name] = true
				}
				if len(options) == 0 {
					return nil, errors.New(
						"open reference forge tail has no verified successor semantics",
					)
				}
				names := make([]string, 0, len(options))
				for name := range options {
					names = append(names, name)
				}
				slices.Sort(names)
				for _, name := range names {
					key := referenceKey(
						attempt.Source,
						attempt.Thread,
						attempt.Ordinal,
						last.Sequence,
						0,
					) + "/open/" + name
					sample := ForgePhaseSample{
						Source:            attempt.Source,
						Generation:        generation,
						Sequence:          last.Sequence,
						ParentSequence:    parent.Sequence,
						Outcome:           attempt.Outcome,
						WindowUnavailable: "open trace has no observed completion or unique successor",
						Value: WindowIntervalSample{
							Item:        "reference/" + key,
							Membership:  "unqualified",
							Unavailable: "open native iteration may reach this edge; completion duration is unknown",
						},
					}
					if err := add("reference_trace_edge", "attempt", name, sample); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	result := make([]ForgePhaseDistribution, 0, len(keys))
	for _, key := range keys {
		group := groups[key]
		if group == nil {
			return nil, errors.New(
				"forge phase is missing its distribution population",
			)
		}
		slices.SortFunc(
			group.Samples,
			func(a, b ForgePhaseSample) int { return cmp.Compare(a.Value.Item, b.Value.Item) },
		)
		values := make([]WindowIntervalSample, len(group.Samples))
		for i, sample := range group.Samples {
			values[i] = sample.Value
		}
		for _, fraction := range [][2]uint64{{1, 2}, {9, 10}, {19, 20}, {99, 100}, {1, 1}} {
			quantile, err := BoundWindowIntervalQuantile(
				values,
				fraction[0],
				fraction[1],
			)
			if err != nil {
				return nil, err
			}
			group.Quantiles = append(group.Quantiles, quantile)
		}
		result = append(result, *group)
	}
	return result, nil
}
