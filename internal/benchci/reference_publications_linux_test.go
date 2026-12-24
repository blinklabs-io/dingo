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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func referencePublicationFixture(
	t *testing.T,
) (NodeResources, FetchBodyGraph, *HostClockModel, *HostWindow) {
	t.Helper()
	node, _, model, window := referenceHeaderFixture(t)
	blocks, err := fixtures.GenerateConwayChainWithTransactions(0, common.Blake2b256{}, 0, 10, 3)
	require.NoError(t, err)
	var graph FetchBodyGraph
	var headers []map[string]string
	for _, block := range blocks {
		hash := hex.EncodeToString(block.Hash().Bytes())
		headers = append(
			headers,
			map[string]string{
				"hash":    strconv.Quote(hash),
				"slotNo":  strconv.FormatUint(block.SlotNumber(), 10),
				"blockNo": strconv.FormatUint(block.BlockNumber(), 10),
				"kind":    "ShelleyBlock",
			},
		)
		require.NoError(
			t,
			graph.Add(
				experiment.RecordedBodyHeader{
					Hash:     block.Hash().Bytes(),
					Parent:   block.PrevHash().Bytes(),
					Slot:     block.SlotNumber(),
					Number:   block.BlockNumber(),
					Era:      block.Era().Name,
					BodySize: block.BlockBodySize(),
				},
			),
		)
	}
	raw, err := json.Marshal(headers)
	require.NoError(t, err)
	observation := node.Reference[0]
	observation.Namespace = "ChainDB.AddBlockEvent.AddedToCurrentChain"
	last := blocks[len(blocks)-1]
	tip, err := json.Marshal(
		fmt.Sprintf("%s@%d", hex.EncodeToString(last.Hash().Bytes()), last.SlotNumber()),
	)
	require.NoError(t, err)
	observation.Fields = map[string]json.RawMessage{"newtip": tip, "headers": raw}
	node.Reference = []ReferenceObservation{observation}
	return node, graph, model, window
}

func TestReferencePublicationRetainsEveryNativeSuffixMemberAndRealOriginBlock(t *testing.T) {
	t.Parallel()
	node, graph, model, window := referencePublicationFixture(t)
	rows, err := ReduceReferencePublications(node, graph, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	row := rows[0]
	require.Len(t, row.Members, 3)
	require.True(t, row.Anchor.Genesis)
	require.False(t, row.Members[0].Point.Genesis)
	require.EqualValues(t, 0, row.Members[0].Point.Slot)
	require.NotNil(t, row.LogHost)
	require.Empty(t, row.AncestryUnavailable)
	require.Empty(t, row.Unavailable)
	for i, member := range row.Members {
		require.NotNil(t, member.VerifiedHeader)
		require.EqualValues(t, i, member.Number)
		require.EqualValues(t, i*10, member.Point.Slot)
	}
	require.Equal(t, row.Tip, row.Members[2].Point)
}

func TestReferencePublicationKeepsForkSuffixAndTraceGapsDistinct(t *testing.T) {
	t.Parallel()
	node, graph, model, window := referencePublicationFixture(t)
	var headers []json.RawMessage
	require.NoError(t, json.Unmarshal(node.Reference[0].Fields["headers"], &headers))
	first := node.Reference[0]
	first.Fields = maps.Clone(first.Fields)
	first.Fields["headers"], _ = json.Marshal(headers[:1])
	var h struct {
		Hash string `json:"hash"`
	}
	require.NoError(t, json.Unmarshal(headers[0], &h))
	var hash string
	require.NoError(t, json.Unmarshal([]byte(h.Hash), &hash))
	first.Fields["newtip"], _ = json.Marshal(hash + "@0")
	second := node.Reference[0]
	second.Sequence++
	second.Fields = maps.Clone(second.Fields)
	second.Namespace = "ChainDB.AddBlockEvent.SwitchedToAFork"
	second.Fields["headers"], _ = json.Marshal(headers[2:])
	node.Reference = []ReferenceObservation{first, second}
	rows, err := ReduceReferencePublications(node, graph, model, window)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Len(t, rows[0].Members, 1)
	require.Len(t, rows[1].Members, 1)
	require.True(t, rows[1].Fork)
	require.NotEqual(
		t,
		rows[0].Tip.Hash,
		rows[1].Anchor.Hash,
		"a missing extension cannot be silently attached to the later native chunk",
	)
}

func TestReferencePublicationRetainsUnavailableBodiesSuffixesAndClocks(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"missing-bodies", "missing-suffix", "no-intersection", "missing-clock", "foreign-boot", "foreign-time-namespace"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, graph, model, window := referencePublicationFixture(t)
			switch kind {
			case "missing-bodies":
				graph = FetchBodyGraph{}
			case "missing-suffix":
				delete(node.Reference[0].Fields, "headers")
			case "no-intersection":
				node.Reference[0].Fields["headers"] = json.RawMessage(`[]`)
			case "missing-clock":
				model = nil
			case "foreign-boot":
				node.Identity.BootID = "other"
			case "foreign-time-namespace":
				node.Identity.TimeNamespace = "other"
			}
			rows, err := ReduceReferencePublications(node, graph, model, window)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			if strings.Contains(kind, "suffix") || kind == "missing-bodies" ||
				kind == "no-intersection" {
				require.NotEmpty(t, rows[0].AncestryUnavailable)
			} else {
				require.Nil(t, rows[0].LogHost)
				require.NotEmpty(t, rows[0].Unavailable)
			}
			if kind == "missing-bodies" {
				require.Len(t, rows[0].Members, 3)
				for _, member := range rows[0].Members {
					require.Nil(t, member.VerifiedHeader)
					require.NotEmpty(t, member.Unavailable)
				}
			}
		})
	}
}

func TestReferencePublicationRejectsContradictoryNativeSuffixAndCBOR(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"short-hash", "missing-number", "wrong-slot", "wrong-number", "wrong-tip", "wrong-parent", "duplicate-member", "reverse-chain", "null-suffix", "foreign-source", "duplicate-observation"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			node, graph, model, window := referencePublicationFixture(t)
			var headers []map[string]string
			require.NoError(t, json.Unmarshal(node.Reference[0].Fields["headers"], &headers))
			switch kind {
			case "short-hash":
				headers[0]["hash"] = "abcd"
			case "missing-number":
				delete(headers[0], "blockNo")
			case "wrong-slot":
				headers[0]["slotNo"] = "1"
			case "wrong-number":
				headers[0]["blockNo"] = "1"
			case "wrong-tip":
				node.Reference[0].Fields["newtip"] = json.RawMessage(
					`"` + strings.Repeat("f", 64) + `@20"`,
				)
			case "wrong-parent":
				var hash string
				require.NoError(t, json.Unmarshal([]byte(headers[1]["hash"]), &hash))
				body := graph.headers[hash]
				body.Parent = make([]byte, 32)
				graph.headers[hash] = body
			case "duplicate-member":
				headers[1] = maps.Clone(headers[0])
				graph = FetchBodyGraph{}
			case "reverse-chain":
				headers[0], headers[1] = headers[1], headers[0]
			case "foreign-source":
				node.Reference[0].Source = "other"
			case "duplicate-observation":
				node.Reference = append(node.Reference, node.Reference[0])
			}
			node.Reference[0].Fields["headers"], _ = json.Marshal(headers)
			if kind == "null-suffix" {
				node.Reference[0].Fields["headers"] = json.RawMessage(`null`)
			}
			_, err := ReduceReferencePublications(node, graph, model, window)
			require.Error(t, err)
		})
	}
}
