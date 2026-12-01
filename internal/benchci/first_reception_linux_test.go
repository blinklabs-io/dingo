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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func receptionFixture(
	t *testing.T,
) (NodeResources, FetchBodyGraph, UTCBound, UTCWindow, time.Time, string) {
	t.Helper()
	node, bound, window, at := tardinessFixture(t)
	node.Forge = nil
	graph := FetchBodyGraph{}
	header := experiment.RecordedBodyHeader{
		Hash:   bytes.Repeat([]byte{1}, 32),
		Parent: make([]byte, 32),
		Slot:   43205,
		Number: 1,
		Era:    "Conway",
	}
	require.NoError(t, graph.Add(header))
	return node, graph, bound, window, at, hex.EncodeToString(header.Hash)
}

func receptionNativeBoundary(
	source string,
	seq uint64,
	at time.Time,
) *NativeDiffusionBoundary {
	return &NativeDiffusionBoundary{
		Observation: experiment.NativeObservation{
			Source:   source,
			Sequence: seq,
			StartUTC: at,
			EndUTC:   at,
		},
		Event: "span.end",
	}
}

func TestFirstReceptionUsesFirstAcrossPeersAndSDKLifetimes(t *testing.T) {
	t.Parallel()
	node, graph, bound, window, at, hash := receptionFixture(t)
	notice := func(source string, seq uint64, when time.Time) NativeHeaderNotice {
		b := receptionNativeBoundary(source, seq, when)
		return NativeHeaderNotice{
			Observation: b.Observation,
			Hash:        hash,
			Raw:         *b,
		}
	}
	node.NativeDiffusion = &NativeDiffusionAnalysis{
		Notices: []NativeHeaderNotice{
			notice("sdk-old", 1, at.Add(300*time.Nanosecond)),
			notice("sdk-new", 2, at.Add(100*time.Nanosecond)),
		},
		Fetches: []NativeFetchLifecycle{
			{
				Source:       "sdk-new",
				BodySequence: 3,
				Point:        &ReferencePoint{Hash: hash, Slot: 43205},
				Decoded: receptionNativeBoundary(
					"sdk-new",
					4,
					at.Add(500*time.Nanosecond),
				),
			},
		},
	}
	rows, err := ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.True(t, row.ExpectedPeerReception)
		require.Equal(t, "inside", row.SlotOccurrence.Location)
		if row.Kind == "first_peer_notice" {
			require.Len(t, row.Candidates, 2)
			require.EqualValues(t, 89, *row.LowerNS)
			require.EqualValues(t, 110, *row.UpperNS)
		} else {
			require.EqualValues(t, 489, *row.LowerNS)
			require.EqualValues(t, 510, *row.UpperNS)
		}
	}
	groups, err := ReduceFirstReceptionDistributions(rows)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	for _, g := range groups {
		require.Equal(t, "block_slot_start", g.WindowPopulation)
		require.Len(t, g.Samples, 1)
		require.EqualValues(t, 1, g.Quantiles[0].MinimumPopulation)
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	var decoded []FirstReception
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, rows, decoded)
	rows[0].Header.Hash[0] = 7
	rows[0].Calendars[0].Point.Hash[0] = 8
	require.Equal(t, byte(1), graph.headers[hash].Hash[0])
	require.Equal(t, byte(1), node.SlotClocks[0].Point.Hash[0])
}

func TestFirstReceptionRetainsUnknownEarlierCandidatesAndAbsentBlocks(
	t *testing.T,
) {
	t.Parallel()
	node, graph, bound, window, at, hash := receptionFixture(t)
	node.NativeDiffusion = &NativeDiffusionAnalysis{
		Fetches: []NativeFetchLifecycle{
			{
				Source:       "sdk",
				BodySequence: 1,
				Point:        &ReferencePoint{Hash: hash, Slot: 43205},
				Decoded: receptionNativeBoundary(
					"sdk",
					2,
					at.Add(-100*time.Nanosecond),
				),
			},
			{
				Source:       "sdk",
				BodySequence: 3,
				Point:        &ReferencePoint{Hash: hash, Slot: 43205},
			},
		},
	}
	rows, err := ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for _, row := range rows {
		require.Nil(t, row.LowerNS)
		require.NotEmpty(t, row.Unavailable)
		if row.Kind == "first_decoded_fetch" {
			require.Len(t, row.Candidates, 2)
			require.EqualValues(t, -90, *row.UpperNS)
		} else {
			require.Nil(t, row.UpperNS)
			require.Empty(t, row.Candidates)
		}
	}
	groups, err := ReduceFirstReceptionDistributions(rows)
	require.NoError(t, err)
	require.Len(t, groups, 2)
	for _, g := range groups {
		require.EqualValues(t, 1, g.Quantiles[0].MinimumPopulation)
		require.Len(t, g.Quantiles[0].Unbounded, 1)
	}
	bound.Synchronized = false
	rows, err = ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.NoError(t, err)
	for _, row := range rows {
		require.Nil(t, row.LowerNS)
		require.Nil(t, row.UpperNS)
		require.Nil(t, row.SlotOccurrence)
	}
}

func TestFirstReceptionMapsReferenceBoundsAndExcludesLocalProduction(
	t *testing.T,
) {
	t.Parallel()
	node, graph, bound, window, at, hash := receptionFixture(t)
	node.Implementation = "reference"
	node.Identity.BootID = "boot"
	node.Identity.TimeNamespace = "ns"
	model := &HostClockModel{
		BootID:        "boot",
		TimeNamespace: "ns",
		FirstNS:       at.Add(-time.Second).UnixNano(),
		LastNS:        at.Add(time.Second).UnixNano(),
	}
	host := &HostMembership{
		EarliestNS: at.UnixNano() + 95,
		LatestNS:   at.UnixNano() + 105,
		Location:   "inside",
	}
	node.ReferenceHeaderNotices = []ReferenceHeaderNotice{
		{
			Observation: ReferenceObservation{
				Source:     node.Name,
				Generation: 3,
				Sequence:   1,
			},
			Point:       ReferencePoint{Hash: hash, Slot: 43205},
			RawCallback: host,
		},
	}
	node.ReferenceFetchTimings = []ReferenceFetchTiming{
		{
			Observation: ReferenceObservation{
				Source:     node.Name,
				Generation: 3,
				Sequence:   2,
			},
			Hash:           hash,
			ProtocolDecode: host,
		},
	}
	rows, err := ReduceFirstReceptions(node, 3, graph, model, bound, window)
	require.NoError(t, err)
	for _, row := range rows {
		require.EqualValues(t, 84, *row.LowerNS)
		require.EqualValues(t, 115, *row.UpperNS)
	}
	node.ReferenceBlocks = []ReferenceBlockLifecycle{
		{Hash: hash, ForgeSequences: []uint64{5}},
	}
	rows, err = ReduceFirstReceptions(node, 3, graph, model, bound, window)
	require.NoError(t, err)
	groups, err := ReduceFirstReceptionDistributions(rows)
	require.NoError(t, err)
	for _, g := range groups {
		require.Empty(t, g.Samples)
		require.Len(t, g.ExcludedLocalBlocks, 1)
	}
	node.ReferenceBlocks = nil
	node.Identity.TimeNamespace = "other"
	rows, err = ReduceFirstReceptions(node, 3, graph, model, bound, window)
	require.NoError(t, err)
	for _, row := range rows {
		require.Nil(t, row.UpperNS)
		require.NotEmpty(t, row.Candidates[0].Unavailable)
	}
}

func TestFirstReceptionRejectsForeignOrRepeatedSources(t *testing.T) {
	t.Parallel()
	node, graph, bound, window, at, hash := receptionFixture(t)
	b := receptionNativeBoundary("sdk", 1, at)
	notice := NativeHeaderNotice{
		Observation: b.Observation,
		Hash:        hash,
		Raw:         *b,
	}
	node.NativeDiffusion = &NativeDiffusionAnalysis{
		Notices: []NativeHeaderNotice{notice, notice},
	}
	_, err := ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.ErrorContains(t, err, "duplicate")
	node.NativeDiffusion.Notices = node.NativeDiffusion.Notices[:1]
	node.NativeDiffusion.Notices[0].Raw.Observation.Source = "foreign"
	_, err = ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.ErrorContains(t, err, "crosses SDK")
	node.NativeDiffusion = nil
	node.ReferenceFetchTimings = []ReferenceFetchTiming{
		{
			Observation: ReferenceObservation{
				Source:     node.Name,
				Generation: 4,
				Sequence:   1,
			},
			Hash: hash,
		},
	}
	_, err = ReduceFirstReceptions(node, 3, graph, nil, bound, window)
	require.ErrorContains(t, err, "crosses daemon")
}
