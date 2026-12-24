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
	"encoding/json"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/internal/test/devnet/experiment"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func selectedChainFixture(t *testing.T) []experiment.Record {
	t.Helper()
	blocks, err := fixtures.GenerateConwayChainWithTransactions(0, common.Blake2b256{}, 0, 10, 3)
	require.NoError(t, err)
	fork, err := fixtures.GenerateConwayChainWithTransactions(2, blocks[1].Hash(), 21, 10, 1)
	require.NoError(t, err)
	var rows []experiment.Record
	add := func(kind string, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		rows = append(
			rows,
			experiment.Record{
				Source:         "reference.selected_chain",
				Session:        1,
				Sequence:       uint64(len(rows) + 1),
				SourceSequence: uint64(len(rows) + 1),
				Kind:           kind,
				Occurrence:     time.Date(2026, 1, 1, 0, 0, 0, len(rows), time.UTC),
				Data:           raw,
			},
		)
	}
	point := func(slot uint64, hash []byte) any {
		return map[string]any{
			"point": map[string]any{"slot": slot, "hash": hash},
			"tip":   map[string]any{},
		}
	}
	add("chain.connect_attempt", map[string]any{})
	add("chain.intersect", point(0, nil))
	block := func(b gledger.Block) {
		add(
			"chain.roll_forward",
			map[string]any{
				"header": experiment.RecordedBodyHeader{
					Slot:     b.SlotNumber(),
					Number:   b.BlockNumber(),
					Era:      b.Era().Name,
					Hash:     b.Hash().Bytes(),
					Parent:   b.PrevHash().Bytes(),
					BodySize: b.BlockBodySize(),
				},
				"tip":        map[string]any{},
				"block_type": b.Type(),
				"block_cbor": b.Cbor(),
			},
		)
	}
	for _, b := range blocks {
		block(b)
	}
	add("chain.await_reply", map[string]any{})
	add("chain.roll_backward", point(blocks[1].SlotNumber(), blocks[1].Hash().Bytes()))
	block(fork[0])
	add("chain.await_reply", map[string]any{})
	add("chain.disconnect", map[string]any{})
	return rows
}

func TestSelectedChainReplaysCBORAndFullHashRollbackWithoutNodeTimestamps(t *testing.T) {
	t.Parallel()
	rows := selectedChainFixture(t)
	var reducer selectedChainReducer
	for _, row := range rows {
		require.NoError(t, reducer.observe(row))
	}
	result, err := reducer.finish()
	require.NoError(t, err)
	require.Len(t, result.Events, 10)
	require.EqualValues(t, 6, *result.FirstAwaitSequence)
	require.EqualValues(t, 4, result.RollForwards)
	require.EqualValues(t, 1, result.RollBackwards)
	require.Len(t, result.FinalCanonical, 3)
	require.EqualValues(t, 21, result.FinalCanonical[2].Slot)
	require.True(t, result.Events[2].InitialBacklog)
	require.False(t, result.Events[7].InitialBacklog)
	for _, i := range []int{2, 3, 4, 7} {
		require.NotNil(t, result.Events[i].Header)
		require.Len(t, result.Events[i].BodySHA256, 64)
		require.Positive(t, result.Events[i].BodyBytes)
	}
	require.NotEqual(t, result.Events[4].Point.Hash, result.FinalCanonical[2].Hash)
}

func TestSelectedChainRejectsMissingOrCorruptedProtocolEvidence(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"missing-cbor", "corrupted-cbor", "header-substitution", "missing-origin-hash", "foreign-session", "missing-final", "missing-ready", "unknown-rollback"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			rows := selectedChainFixture(t)
			switch kind {
			case "missing-cbor", "corrupted-cbor", "header-substitution":
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(rows[2].Data, &fields))
				switch kind {
				case "missing-cbor":
					delete(fields, "block_cbor")
				case "corrupted-cbor":
					fields["block_cbor"] = json.RawMessage(`"/w=="`)
				case "header-substitution":
					var h experiment.RecordedBodyHeader
					require.NoError(t, json.Unmarshal(fields["header"], &h))
					h.Hash = bytes.Repeat([]byte{0xff}, 32)
					fields["header"], _ = json.Marshal(h)
				}
				rows[2].Data, _ = json.Marshal(fields)
			case "missing-origin-hash":
				rows[1].Data = json.RawMessage(`{"point":{"slot":0},"tip":{}}`)
			case "foreign-session":
				rows[2].Session = 2
			case "missing-final":
				rows = rows[:9]
			case "missing-ready":
				var filtered []experiment.Record
				for _, r := range rows {
					if r.Kind != "chain.await_reply" {
						filtered = append(filtered, r)
					}
				}
				rows = filtered
			case "unknown-rollback":
				rows[6].Data = json.RawMessage(
					`{"point":{"slot":10,"hash":"` + "//////////////////////////////////////////8=" + `"},"tip":{}}`,
				)
			}
			var reducer selectedChainReducer
			var err error
			for _, row := range rows {
				if err = reducer.observe(row); err != nil {
					break
				}
			}
			if err == nil {
				_, err = reducer.finish()
			}
			require.Error(t, err)
		})
	}
}
