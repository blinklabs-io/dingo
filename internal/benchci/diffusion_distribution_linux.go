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
	"reflect"
	"slices"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
)

// DiffusionIntervalSample identifies one native timing, preserving peer retries
// and unknown endpoints. Hash may be absent for an undecoded transport frame.
type DiffusionIntervalSample struct {
	Value             WindowIntervalSample `json:"value"`
	Source            string               `json:"source"`
	Generation        uint64               `json:"generation"`
	Sequence          uint64               `json:"sequence"`
	Hash              string               `json:"hash"`
	WindowUnavailable string               `json:"window_unavailable"`
}

// DiffusionDistribution keeps block, receive and transport populations separate.
// Membership selects the destination observation, including pre-adoption sends.
// It does not require the entire elapsed interval to fit inside the window.
type DiffusionDistribution struct {
	Kind             string                    `json:"kind"`
	Scope            string                    `json:"scope"`
	Boundary         string                    `json:"boundary"`
	Unit             string                    `json:"unit"`
	WindowPopulation string                    `json:"window_population"`
	Samples          []DiffusionIntervalSample `json:"samples"`
	Quantiles        []WindowIntervalQuantile  `json:"quantiles"`
}

// ReduceDiffusionDistributions retains every existing per-item timing, including
// missing pairs, signed reverse ordering and transport failures. Native measured
// offsets and reference causal bounds remain different populations.
func ReduceDiffusionDistributions(
	node NodeResources,
	generation uint64,
) ([]DiffusionDistribution, error) {
	if node.Name == "" || generation == 0 {
		return nil, errors.New("diffusion distributions lack daemon identity")
	}
	groups := map[string]*DiffusionDistribution{}
	add := func(kind, scope, boundary string, sample DiffusionIntervalSample, to *HostMembership) error {
		if sample.Source == "" || sample.Sequence == 0 || boundary == "" {
			return errors.New(
				"diffusion distribution lacks its original source identity",
			)
		}
		sample.Generation = generation
		sample.Value.Membership = "unqualified"
		if to != nil {
			sample.Value.Membership = to.Location
		} else {
			sample.WindowUnavailable = "destination occurrence has no qualified common-host window"
		}
		copyBound := func(v *int64) *int64 {
			if v == nil {
				return nil
			}
			copyValue := *v
			return &copyValue
		}
		sample.Value.LowerNS = copyBound(sample.Value.LowerNS)
		sample.Value.UpperNS = copyBound(sample.Value.UpperNS)
		key := kind + "/" + scope + "/" + boundary
		if groups[key] == nil {
			groups[key] = &DiffusionDistribution{
				Kind:             kind,
				Scope:            scope,
				Boundary:         boundary,
				Unit:             "ns",
				WindowPopulation: "destination_observation",
			}
		}
		groups[key].Samples = append(groups[key].Samples, sample)
		return nil
	}
	native := func(kind, scope, hash, source string, sequence uint64, index int, delta NativeDiffusionDelta) error {
		sample := DiffusionIntervalSample{
			Source:   source,
			Sequence: sequence,
			Hash:     hash,
			Value: WindowIntervalSample{
				Item: fmt.Sprintf(
					"%q/%q/%q/%d/%d",
					kind,
					source,
					hash,
					sequence,
					index,
				),
				LowerNS:     delta.DurationNS,
				UpperNS:     delta.DurationNS,
				Unavailable: delta.Unavailable,
			},
		}
		return add(kind, scope, delta.Name, sample, delta.ToHost)
	}
	if node.NativeDiffusion != nil {
		for _, fetch := range node.NativeDiffusion.Fetches {
			hash := ""
			if fetch.Point != nil {
				hash = fetch.Point.Hash
			}
			for i, delta := range fetch.Timings {
				if err := native("native_fetch", "body_receive", hash, fetch.Source, fetch.BodySequence, i, delta); err != nil {
					return nil, err
				}
			}
		}
	}
	if node.NativeBlocks != nil {
		for _, block := range node.NativeBlocks.Blocks {
			for i, delta := range block.Timings {
				sequence := uint64(0)
				if delta.To != nil {
					sequence = delta.To.Observation.Sequence
				}
				if err := native("native_block", "block_lifetime", block.Hash, block.Source, sequence, i, delta); err != nil {
					return nil, err
				}
			}
		}
	}
	if node.NativeTransport != nil {
		hosts := map[string]NativeTransportHostTiming{}
		key := func(kind, source string, seq uint64, phase string) string {
			return fmt.Sprintf("%q/%q/%d/%q", kind, source, seq, phase)
		}
		for _, h := range node.NativeTransport.Timings {
			k := key(h.Kind, h.Source, h.Sequence, h.Phase.Name)
			if _, exists := hosts[k]; exists {
				return nil, errors.New(
					"duplicate native transport window qualification",
				)
			}
			hosts[k] = h
		}
		transport := func(kind, hash string, o experiment.NativeObservation, phases []NativeTransportPhase) error {
			for i, phase := range phases {
				var to *HostMembership
				if h, ok := hosts[key(kind, o.Source, o.Sequence, phase.Name)]; ok {
					if !reflect.DeepEqual(h.Phase, phase) {
						return errors.New(
							"transport qualification changed native duration",
						)
					}
					to = h.To
				}
				sample := DiffusionIntervalSample{
					Source:   o.Source,
					Sequence: o.Sequence,
					Hash:     hash,
					Value: WindowIntervalSample{
						Item: fmt.Sprintf(
							"%q/%q/%d/%d",
							kind,
							o.Source,
							o.Sequence,
							i,
						),
						LowerNS:     phase.DurationNS,
						UpperNS:     phase.DurationNS,
						Unavailable: phase.Unavailable,
					},
				}
				if err := add("native_transport", kind, phase.Name, sample, to); err != nil {
					return err
				}
			}
			return nil
		}
		for _, request := range node.NativeTransport.Requests {
			if err := transport("request", "", request.Observation, request.Phases); err != nil {
				return nil, err
			}
		}
		for _, population := range [][]NativeBodyReceive{node.NativeTransport.Bodies, node.NativeTransport.Frames} {
			for _, receive := range population {
				kind := "body"
				if receive.CompressedFrame {
					kind = "compressed_frame"
				}
				hash := ""
				if receive.Point != nil {
					hash = receive.Point.Hash
				}
				if err := transport(kind, hash, receive.Observation, receive.Phases); err != nil {
					return nil, err
				}
			}
		}
	}
	for _, fetch := range node.ReferenceFetchTimings {
		o := fetch.Observation
		if o.Source != node.Name || o.Generation != generation {
			return nil, errors.New(
				"reference fetch distribution crosses daemon generations",
			)
		}
		for i, delta := range fetch.Timings {
			sample := DiffusionIntervalSample{
				Source:   o.Source,
				Sequence: o.Sequence,
				Hash:     fetch.Hash,
				Value: WindowIntervalSample{
					Item: fmt.Sprintf(
						"reference_fetch/%q/%d/%d",
						o.Source,
						o.Sequence,
						i,
					),
					Unavailable: delta.Unavailable,
				},
			}
			if delta.Duration != nil {
				sample.Value.LowerNS = &delta.Duration.LowerNS
				sample.Value.UpperNS = &delta.Duration.UpperNS
			}
			if err := add("reference_fetch", "body_receive", delta.Name, sample, delta.To); err != nil {
				return nil, err
			}
		}
	}
	for _, block := range node.ReferenceBlocks {
		if block.Source != node.Name || block.Generation != generation {
			return nil, errors.New(
				"reference block distribution crosses daemon generations",
			)
		}
		for i, delta := range block.Timings {
			sample := DiffusionIntervalSample{
				Source:   block.Source,
				Sequence: delta.ToSequence,
				Hash:     block.Hash,
				Value: WindowIntervalSample{
					Item: fmt.Sprintf(
						"reference_block/%q/%q/%d/%d",
						block.Source,
						block.Hash,
						delta.ToSequence,
						i,
					),
					Unavailable: delta.Unavailable,
				},
			}
			if delta.Difference != nil {
				sample.Value.LowerNS = &delta.Difference.LowerNS
				sample.Value.UpperNS = &delta.Difference.UpperNS
			}
			if err := add("reference_block", "block_lifetime", delta.Name, sample, delta.To); err != nil {
				return nil, err
			}
		}
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	result := make([]DiffusionDistribution, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		if g == nil {
			return nil, errors.New("diffusion is missing its distribution population")
		}
		slices.SortFunc(
			g.Samples,
			func(a, b DiffusionIntervalSample) int { return cmp.Compare(a.Value.Item, b.Value.Item) },
		)
		values := make([]WindowIntervalSample, len(g.Samples))
		for i, s := range g.Samples {
			values[i] = s.Value
		}
		for _, f := range [][2]uint64{{1, 2}, {9, 10}, {19, 20}, {99, 100}, {1, 1}} {
			q, err := BoundWindowIntervalQuantile(values, f[0], f[1])
			if err != nil {
				return nil, err
			}
			g.Quantiles = append(g.Quantiles, q)
		}
		result = append(result, *g)
	}
	return result, nil
}
