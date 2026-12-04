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
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func referenceBlockFixture(t *testing.T) (NodeResources, *HostClockModel, *HostWindow) {
	t.Helper()
	node, model, window := referenceDispatchFixture(t)
	rising, falling := node.Reference[0], node.Reference[1]
	rising.Sequence, falling.Sequence = 20, 21
	rising.Fields["blockingRead"] = json.RawMessage(`true`)
	falling.Fields["blockingRead"] = json.RawMessage(`true`)
	node.Reference = []ReferenceObservation{rising, falling}
	dispatches, err := ReduceReferenceHeaderDispatches(node, model, window)
	require.NoError(t, err)
	node.ReferenceHeaderDispatches = dispatches
	origin := rising.UTC.Add(-100 * time.Nanosecond)
	hash := strings.Repeat("a", 64)
	observation := func(ns string, seq uint64, offset int64, field string) ReferenceObservation {
		return ReferenceObservation{
			Source:     node.Name,
			Generation: 1,
			Sequence:   seq,
			Namespace:  ns,
			UTC:        origin.Add(time.Duration(offset)),
			Fields:     map[string]json.RawMessage{field: json.RawMessage(`"` + hash + `"`)},
		}
	}
	forge := observation("Forge.Loop.ForgedBlock", 10, 50, "block")
	send := observation("BlockFetch.Server.SendBlock", 40, 120, "block")
	adopted := observation("Forge.Loop.AdoptedBlock", 60, 180, "blockHash")
	node.Reference = []ReferenceObservation{forge, rising, falling, send, adopted}
	publication := observation("ChainDB.AddBlockEvent.AddedToCurrentChain", 50, 160, "newtip")
	published, err := model.Occurrence(publication.UTC, publication.UTC, *window)
	require.NoError(t, err)
	node.ReferencePublications = []ReferencePublication{
		{
			Observation: publication,
			LogHost:     &published,
			Members:     []ReferenceSelectedHeader{{Point: ReferencePoint{Hash: hash, Slot: 10}}},
		},
	}
	received := observation("BlockFetch.Client.CompletedBlockFetch", 15, 80, "block")
	decoded, err := model.Occurrence(received.UTC, received.UTC, *window)
	require.NoError(t, err)
	node.ReferenceFetchTimings = []ReferenceFetchTiming{
		{Observation: received, Hash: hash, ProtocolDecode: &decoded},
	}
	return node, model, window
}

func TestReferenceBlocksJoinExactNativeStagesAndSignedDifferences(t *testing.T) {
	t.Parallel()
	node, model, window := referenceBlockFixture(t)
	rows, err := ReduceReferenceBlocks(node, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.Len(t, row.Stages, 6)
	require.Len(t, row.Timings, 10)
	require.Equal(t, []uint64{10}, row.ForgeSequences)
	require.Equal(t, []uint64{15}, row.FetchSequences)
	require.NotNil(t, row.Forge)
	require.NotNil(t, row.FirstDecode)
	found := map[string]SignedHostDifference{}
	for _, timing := range row.Timings {
		require.NotNil(t, timing.Difference)
		require.True(t, timing.Inside)
		require.Empty(t, timing.Unavailable)
		found[timing.Name] = *timing.Difference
	}
	require.Equal(t, SignedHostDifference{46, 54, "forward"}, found["forged_trace_to_announcement"])
	require.Equal(
		t,
		SignedHostDifference{16, 24, "forward"},
		found["first_protocol_decode_to_announcement"],
	)
	require.Equal(
		t,
		SignedHostDifference{46, 104, "forward"},
		found["forged_trace_to_header_driver_handoff"],
	)
	require.Equal(
		t,
		SignedHostDifference{106, 114, "forward"},
		found["forged_trace_to_post_publication_trace"],
	)
	for _, stage := range row.Stages {
		if stage.Name == "post_publication_trace" {
			require.True(t, stage.UpperBoundOnly)
			require.EqualValues(t, 0, *stage.MemberIndex)
		}
	}
}

func TestReferenceBlocksPreserveReverseForwardingAndCatchupSemantics(t *testing.T) {
	t.Parallel()
	node, model, window := referenceBlockFixture(t)
	node.ReferenceHeaderDispatches[0].Blocking = false
	node.ReferenceHeaderDispatches[0].Rising.Fields["blockingRead"] = json.RawMessage(`false`)
	node.ReferenceHeaderDispatches[0].Falling.Fields["blockingRead"] = json.RawMessage(`false`)
	decoded := *node.ReferenceFetchTimings[0].ProtocolDecode
	decoded.EarliestNS += 120
	decoded.LatestNS += 120
	node.ReferenceFetchTimings[0].ProtocolDecode = &decoded
	rows, err := ReduceReferenceBlocks(node, model, window)
	require.NoError(t, err)
	found := false
	for _, timing := range rows[0].Timings {
		require.NotContains(t, timing.Name, "announcement")
		if timing.Name == "first_protocol_decode_to_catchup_header_send_start" {
			found = true
			require.Equal(t, SignedHostDifference{-104, -96, "reverse"}, *timing.Difference)
		}
	}
	require.True(t, found)
}

func TestReferenceBlocksRetainAmbiguousAndUnqualifiedOrigins(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"duplicate-forge", "unknown-first-decode", "missing-clock", "foreign-boot", "foreign-time-namespace", "missing-rising", "different-generation"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, model, window := referenceBlockFixture(t)
			switch kind {
			case "duplicate-forge":
				o := node.Reference[0]
				o.Sequence = 11
				node.Reference = append(node.Reference, o)
			case "unknown-first-decode":
				r := node.ReferenceFetchTimings[0]
				r.Observation.Sequence = 16
				r.ProtocolDecode = nil
				node.ReferenceFetchTimings = append(node.ReferenceFetchTimings, r)
			case "missing-clock":
				model = nil
			case "foreign-boot":
				node.Identity.BootID = "other"
			case "foreign-time-namespace":
				node.Identity.TimeNamespace = "other"
			case "missing-rising":
				node.ReferenceHeaderDispatches[0].Rising = nil
			case "different-generation":
				node.Reference[0].Generation = 2
			}
			rows, err := ReduceReferenceBlocks(node, model, window)
			require.NoError(t, err)
			if kind == "different-generation" {
				require.Len(t, rows, 2)
				for _, row := range rows {
					if row.Generation == 1 {
						require.Nil(t, row.Forge)
						require.Empty(t, row.ForgeSequences)
					}
				}
				return
			}
			require.Len(t, rows, 1)
			row := rows[0]
			for _, timing := range row.Timings {
				if kind == "duplicate-forge" && strings.HasPrefix(timing.Name, "forged_trace_to_") {
					require.Nil(t, timing.Difference)
					require.NotEmpty(t, timing.Unavailable)
				}
				if kind == "unknown-first-decode" &&
					strings.HasPrefix(timing.Name, "first_protocol_decode_to_") {
					require.Nil(t, timing.Difference)
					require.NotEmpty(t, timing.Unavailable)
				}
				if kind == "missing-clock" || kind == "foreign-boot" ||
					kind == "foreign-time-namespace" {
					require.Nil(t, timing.Difference)
					require.NotEmpty(t, timing.Unavailable)
				}
				if kind == "missing-rising" {
					require.NotContains(t, timing.Name, "announcement")
					if strings.HasSuffix(timing.Name, "header_driver_handoff") {
						require.Nil(t, timing.Difference)
						require.NotEmpty(t, timing.Unavailable)
					}
				}
			}
		})
	}
}

func TestReferenceBlocksRejectDuplicateAndForeignStages(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"duplicate", "foreign-source", "short-hash", "foreign-receive"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, model, window := referenceBlockFixture(t)
			switch kind {
			case "duplicate":
				node.Reference = append(node.Reference, node.Reference[0])
			case "foreign-source":
				node.Reference[0].Source = "other"
			case "short-hash":
				node.Reference[0].Fields = maps.Clone(node.Reference[0].Fields)
				node.Reference[0].Fields["block"] = json.RawMessage(`"abcd"`)
			case "foreign-receive":
				node.ReferenceFetchTimings[0].Observation.Source = "other"
			}
			_, err := ReduceReferenceBlocks(node, model, window)
			require.Error(t, err)
		})
	}
}
