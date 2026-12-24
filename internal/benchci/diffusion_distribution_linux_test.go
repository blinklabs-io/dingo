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
	"encoding/json"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func TestDiffusionDistributionsKeepReverseUnknownAndBoundaryPopulations(
	t *testing.T,
) {
	t.Parallel()
	inside := &HostMembership{Location: "inside"}
	before := &HostMembership{Location: "before"}
	boundary := &HostMembership{Location: "boundary"}
	duration := int64(-5)
	tail := int64(2)
	node := NodeResources{
		Name: "node",
		NativeDiffusion: &NativeDiffusionAnalysis{
			Fetches: []NativeFetchLifecycle{
				{
					Source:       "sdk",
					BodySequence: 1,
					Timings: []NativeDiffusionDelta{
						{
							Name:       "first_notice_to_consumer_decode",
							DurationNS: &duration,
							FromHost:   before,
							ToHost:     inside,
						},
					},
				},
				{
					Source:       "sdk",
					BodySequence: 2,
					Timings: []NativeDiffusionDelta{
						{
							Name:        "first_notice_to_consumer_decode",
							Unavailable: "no correlated notice",
							ToHost:      inside,
						},
					},
				},
				{
					Source:       "sdk",
					BodySequence: 3,
					Timings: []NativeDiffusionDelta{
						{
							Name:       "first_notice_to_consumer_decode",
							DurationNS: &tail,
							ToHost:     before,
						},
					},
				},
				{
					Source:       "sdk",
					BodySequence: 4,
					Timings: []NativeDiffusionDelta{
						{
							Name:       "first_notice_to_consumer_decode",
							DurationNS: &tail,
							ToHost:     boundary,
						},
					},
				},
			},
		},
	}
	groups, err := ReduceDiffusionDistributions(node, 1)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	g := groups[0]
	require.Equal(t, "body_receive", g.Scope)
	require.Equal(t, "destination_observation", g.WindowPopulation)
	require.Len(t, g.Samples, 4)
	require.Equal(t, "inside", g.Samples[0].Value.Membership)
	require.EqualValues(t, -5, *g.Samples[0].Value.LowerNS)
	for _, q := range g.Quantiles {
		require.EqualValues(t, 2, q.MinimumPopulation)
		require.EqualValues(t, 3, q.MaximumPopulation)
		require.Len(t, q.Unbounded, 1)
		require.Len(t, q.Optional, 1)
		require.Len(t, q.Excluded, 1)
	}
	*g.Samples[0].Value.LowerNS = 500
	require.EqualValues(t, -5, duration)
	encoded, err := json.Marshal(groups)
	require.NoError(t, err)
	var decoded []DiffusionDistribution
	require.NoError(t, json.Unmarshal(encoded, &decoded))
	require.Equal(t, groups, decoded)
}

func TestDiffusionDistributionsPreserveTransportFramesAndMissingQualifications(
	t *testing.T,
) {
	t.Parallel()
	duration := int64(7)
	phase := NativeTransportPhase{Name: "decode", DurationNS: &duration}
	node := NodeResources{
		Name: "node",
		NativeTransport: &NativeTransportAnalysis{
			Requests: []NativeRequestWrite{
				{
					Observation: experiment.NativeObservation{
						Source:   "sdk",
						Sequence: 1,
					},
					Failure: 4,
					Phases: []NativeTransportPhase{
						{
							Name:        "write",
							Unavailable: "enqueue failed before request identity",
						},
					},
				},
			},
			Bodies: []NativeBodyReceive{
				{
					Observation: experiment.NativeObservation{
						Source:   "sdk",
						Sequence: 2,
					},
					Phases: []NativeTransportPhase{phase},
				},
			},
			Frames: []NativeBodyReceive{
				{
					Observation: experiment.NativeObservation{
						Source:   "sdk",
						Sequence: 3,
					},
					CompressedFrame: true,
					Phases:          []NativeTransportPhase{phase},
				},
			},
			Timings: []NativeTransportHostTiming{
				{
					Kind:     "compressed_frame",
					Source:   "sdk",
					Sequence: 3,
					Phase:    phase,
					To:       &HostMembership{Location: "inside"},
				},
			},
		},
	}
	groups, err := ReduceDiffusionDistributions(node, 1)
	require.NoError(t, err)
	require.Len(t, groups, 3)
	for _, g := range groups {
		require.Len(t, g.Samples, 1)
		sample := g.Samples[0]
		if g.Scope == "compressed_frame" {
			require.Equal(t, "inside", sample.Value.Membership)
			require.EqualValues(t, 7, *g.Quantiles[0].LowerNS)
		} else {
			require.Equal(t, "unqualified", sample.Value.Membership)
			require.NotEmpty(t, sample.WindowUnavailable)
			require.EqualValues(t, 0, g.Quantiles[0].MinimumPopulation)
			require.EqualValues(t, 1, g.Quantiles[0].MaximumPopulation)
		}
		if g.Scope == "request" {
			require.Nil(t, sample.Value.LowerNS)
			require.NotEmpty(t, sample.Value.Unavailable)
		}
	}
	node.NativeTransport.Timings = append(
		node.NativeTransport.Timings,
		node.NativeTransport.Timings[0],
	)
	_, err = ReduceDiffusionDistributions(node, 1)
	require.ErrorContains(t, err, "duplicate native transport")
}

func TestDiffusionDistributionsKeepReferenceCausalBoundsAndGeneration(
	t *testing.T,
) {
	t.Parallel()
	hash := strings.Repeat("a", 64)
	host := &HostMembership{Location: "inside"}
	bounds := &HostDurationBounds{LowerNS: -1, UpperNS: 3}
	signed := &SignedHostDifference{LowerNS: -20, UpperNS: -10}
	node := NodeResources{
		Name: "reference",
		ReferenceFetchTimings: []ReferenceFetchTiming{
			{
				Observation: ReferenceObservation{
					Source:     "reference",
					Generation: 3,
					Sequence:   7,
				},
				Hash: hash,
				Timings: []ReferenceDiffusionDelta{
					{Name: "notice_to_request", To: host, Duration: bounds},
				},
			},
		},
		ReferenceBlocks: []ReferenceBlockLifecycle{
			{
				Source:     "reference",
				Generation: 3,
				Hash:       hash,
				Timings: []ReferenceBlockTiming{
					{
						Name:       "first_protocol_decode_to_header_send",
						ToSequence: 8,
						To:         host,
						Difference: signed,
					},
				},
			},
		},
	}
	groups, err := ReduceDiffusionDistributions(node, 3)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	for _, g := range groups {
		require.Equal(t, hash, g.Samples[0].Hash)
		require.EqualValues(t, 3, g.Samples[0].Generation)
		if g.Kind == "reference_block" {
			require.EqualValues(t, -20, *g.Quantiles[0].LowerNS)
			require.EqualValues(t, -10, *g.Quantiles[0].UpperNS)
		} else {
			require.EqualValues(t, -1, *g.Quantiles[0].LowerNS)
			require.EqualValues(t, 3, *g.Quantiles[0].UpperNS)
		}
		*g.Samples[0].Value.LowerNS = 999
	}
	require.EqualValues(t, -1, bounds.LowerNS)
	require.EqualValues(t, -20, signed.LowerNS)
	_, err = ReduceDiffusionDistributions(node, 4)
	require.ErrorContains(t, err, "crosses daemon generations")
}
