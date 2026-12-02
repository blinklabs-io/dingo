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
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	"github.com/stretchr/testify/require"
)

func blockLifecycleFixture(
	t *testing.T,
) ([]experiment.NativeObservation, *NativeDiffusionAnalysis) {
	t.Helper()
	rows, transport := diffusionFixture(t)
	diffusion, err := ReduceNativeDiffusion(rows, transport)
	require.NoError(t, err)
	var stages []experiment.NativeObservation
	for i, spec := range []struct {
		name       string
		start, end int64
	}{
		{"block.header.send_call", 300, 305},
		{"block.body.send_call", 360, 365},
		{"block.selected", 400, 400},
		{"block.commit", 410, 450},
		{"block.applied", 500, 500},
		{"block.rolled_back", 600, 610},
		{"block.forge.signed", 100, 100},
		{"block.forge.self_adopted", 460, 460},
		{"block.forge.publish", 470, 480},
	} {
		o := rows[0]
		o.Attributes = maps.Clone(o.Attributes)
		o.Name = spec.name
		o.Sequence = uint64(10 + i)
		start, end := spec.start, spec.end
		o.Clock.StartNS = &start
		o.Clock.EndNS = &end
		o.StartUTC = o.Clock.OriginUTC.Add(time.Duration(start))
		o.EndUTC = o.Clock.OriginUTC.Add(time.Duration(end))
		o.Attributes["batch.size"] = json.RawMessage(`2`)
		o.Attributes["batch.index"] = json.RawMessage(`0`)
		o.Attributes["ledger.snapshot_generation"] = json.RawMessage(`"9"`)
		o.Attributes["forge.signing_time_known"] = json.RawMessage(`true`)
		stages = append(stages, o)
	}
	second := stages[4]
	second.Attributes = maps.Clone(second.Attributes)
	second.Sequence = 30
	second.Attributes["batch.index"] = json.RawMessage(`1`)
	second.Attributes["block.hash"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `"`)
	stages = append(stages, second)
	return stages, diffusion
}

func TestNativeBlocksKeepSelectionAppliedRollbackAndEarlyDiffusionDistinct(t *testing.T) {
	t.Parallel()
	rows, diffusion := blockLifecycleFixture(t)
	got, err := ReduceNativeBlocks(rows, diffusion)
	require.NoError(t, err)
	require.Len(t, got.Blocks, 2)
	b := got.Blocks[0]
	require.Len(t, b.Stages, 9)
	require.Equal(t, []uint64{2}, b.FetchSequences)
	require.EqualValues(t, 325, *b.FirstDecode.OffsetNS)
	require.Equal(t, []uint64{16}, b.SignedSequences)
	timings := map[string]int64{}
	for _, d := range b.Timings {
		require.NotNil(t, d.DurationNS)
		timings[d.Name] = *d.DurationNS
	}
	require.Equal(t, map[string]int64{
		"first_decode_to_block.header.send_call": -25, "signed_to_block.header.send_call": 200,
		"first_decode_to_block.body.send_call": 35, "signed_to_block.body.send_call": 260,
		"first_decode_to_block.selected": 75, "signed_to_block.selected": 300,
		"first_decode_to_block.applied": 175, "signed_to_block.applied": 400,
		"first_decode_to_block.rolled_back": 275, "signed_to_block.rolled_back": 500,
		"first_decode_to_block.forge.self_adopted": 135, "signed_to_block.forge.self_adopted": 360,
		"first_decode_to_block.forge.publish": 145, "signed_to_block.forge.publish": 370,
	}, timings)
	require.Len(t, got.AppliedBatches, 1)
	require.EqualValues(t, 9, got.AppliedBatches[0].Generation)
	require.Len(t, got.AppliedBatches[0].Members, 2)
	require.EqualValues(t, 14, got.AppliedBatches[0].Members[0].Observation.Sequence)
	require.EqualValues(t, 30, got.AppliedBatches[0].Members[1].Observation.Sequence)
}

func TestNativeBlocksKeepAmbiguousSigningAndUnknownFirstDecode(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"repeat-signing", "unknown-signing", "unclocked-decode", "earlier-decode", "foreign-source"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, diffusion := blockLifecycleFixture(t)
			switch kind {
			case "repeat-signing":
				duplicate := rows[6]
				duplicate.Sequence = 31
				rows = append(rows, duplicate)
			case "unknown-signing":
				rows[6].Attributes["forge.signing_time_known"] = json.RawMessage(`false`)
			case "unclocked-decode", "earlier-decode":
				f := diffusion.Fetches[0]
				f.BodySequence = 100
				copy := *f.Decoded
				f.Decoded = &copy
				if kind == "unclocked-decode" {
					f.Decoded.OffsetNS = nil
				} else {
					v := int64(315)
					f.Decoded.OffsetNS = &v
				}
				diffusion.Fetches = append(diffusion.Fetches, f)
			case "foreign-source":
				for i := range rows {
					rows[i].Source = "other"
				}
			}
			got, err := ReduceNativeBlocks(rows, diffusion)
			require.NoError(t, err)
			var b *NativeBlockLifecycle
			for i := range got.Blocks {
				if got.Blocks[i].Source == rows[0].Source &&
					got.Blocks[i].Hash == strings.Repeat("b", 64) {
					b = &got.Blocks[i]
				}
			}
			require.NotNil(t, b)
			switch kind {
			case "repeat-signing", "unknown-signing":
				require.NotEmpty(t, b.SigningUnavailable)
				for _, d := range b.Timings {
					if strings.HasPrefix(d.Name, "signed_to_") {
						require.Nil(t, d.DurationNS)
						require.NotEmpty(t, d.Unavailable)
					}
				}
			case "earlier-decode":
				require.EqualValues(t, 315, *b.FirstDecode.OffsetNS)
			default:
				require.Nil(t, b.FirstDecode)
				require.NotEmpty(t, b.FirstDecodeUnavailable)
			}
		})
	}
}

func TestNativeBlocksRejectIncompleteOrContradictoryAppliedBatches(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"missing", "index", "size", "boundary", "duplicate-observation"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, diffusion := blockLifecycleFixture(t)
			switch kind {
			case "missing":
				rows = rows[:len(rows)-1]
			case "index":
				rows[9].Attributes["batch.index"] = json.RawMessage(`0`)
			case "size":
				rows[9].Attributes["batch.size"] = json.RawMessage(`3`)
			case "boundary":
				rows[9].StartUTC = rows[9].StartUTC.Add(time.Second)
			case "duplicate-observation":
				rows = append(rows, rows[0])
			}
			_, err := ReduceNativeBlocks(rows, diffusion)
			require.Error(t, err)
		})
	}
}

func TestNativeBlocksVerifyCorpusAncestryAndPublishedBatchContext(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"positive", "missing-body", "slot", "parent", "same-slot-other-hash", "generation", "source", "boundary", "duplicate-publication"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows, diffusion := blockLifecycleFixture(t)
			result, err := ReduceNativeBlocks(rows, diffusion)
			require.NoError(t, err)
			hash, err := hex.DecodeString(strings.Repeat("b", 64))
			require.NoError(t, err)
			parent := make([]byte, 32)
			parent[0] = 1
			graph := FetchBodyGraph{}
			if kind != "missing-body" {
				require.NoError(
					t,
					graph.Add(
						experiment.RecordedBodyHeader{
							Hash:   hash,
							Parent: parent,
							Slot:   20,
							Number: 10,
						},
					),
				)
			}
			view := ledgerViewFixture(t)
			view.Source = "source"
			view.StartUTC = rows[4].StartUTC
			view.EndUTC = rows[4].EndUTC
			published := NativeLedgerView{
				Observation:        view,
				SnapshotGeneration: 9,
				NewTip:             SnapshotPoint{Hash: strings.Repeat("c", 64), Slot: 20},
			}
			views := []NativeLedgerView{published}
			switch kind {
			case "slot":
				result.Blocks[0].Stages[0].Observation.Attributes["block.slot"] = json.RawMessage(
					`"21"`,
				)
			case "parent":
				result.Blocks[0].Stages[0].Observation.Attributes["block.parent"] = json.RawMessage(
					`"` + strings.Repeat("a", 64) + `"`,
				)
			case "same-slot-other-hash":
				views[0].NewTip.Hash = strings.Repeat("a", 64)
			case "generation":
				views[0].SnapshotGeneration = 10
			case "source":
				views[0].Observation.Source = "foreign"
			case "boundary":
				views[0].Observation.StartUTC = view.StartUTC.Add(time.Second)
			case "duplicate-publication":
				views = append(views, published)
			}
			err = VerifyNativeBlockContext(result, graph, views)
			if kind == "positive" || kind == "missing-body" {
				require.NoError(t, err)
				require.NotNil(t, result.AppliedBatches[0].Publication)
				if kind == "positive" {
					require.NotNil(t, result.Blocks[0].VerifiedHeader)
					require.EqualValues(t, 20, result.Blocks[0].VerifiedHeader.Slot)
				} else {
					require.Nil(t, result.Blocks[0].VerifiedHeader)
					require.NotEmpty(t, result.Blocks[0].HeaderUnavailable)
				}
				require.Nil(t, result.Blocks[1].VerifiedHeader)
				require.NotEmpty(t, result.Blocks[1].HeaderUnavailable)
			} else {
				require.Error(t, err)
			}
		})
	}
}
