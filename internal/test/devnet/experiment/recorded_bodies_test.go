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

package experiment

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

func bodyRecordingFixture(
	t *testing.T,
	count int,
	edit func(*[]Record, *[]byte),
) (string, [][]byte) {
	t.Helper()
	directory := t.TempDir()
	blocks, err := fixtures.GenerateConwayChainWithTransactions(
		1,
		common.Blake2b256{},
		100,
		10,
		count,
	)
	require.NoError(t, err)
	var stored bytes.Buffer
	z := gzip.NewWriter(&stored)
	var records []Record
	var original [][]byte
	var offset uint64
	at := time.Now().UTC()
	appendRecord := func(kind string, data any) {
		raw, err := json.Marshal(data)
		require.NoError(t, err)
		records = append(
			records,
			Record{Source: "node.blockfetch", Session: 1, Kind: kind, Occurrence: at, Data: raw},
		)
	}
	for i, block := range blocks {
		raw := block.Cbor()
		original = append(original, bytes.Clone(raw))
		var length [8]byte
		binary.BigEndian.PutUint64(length[:], uint64(len(raw)))
		_, err = z.Write(length[:])
		require.NoError(t, err)
		_, err = z.Write(raw)
		require.NoError(t, err)
		txs := make([]BodyTransaction, 0, len(block.Transactions()))
		for _, tx := range block.Transactions() {
			txs = append(
				txs,
				BodyTransaction{Hash: tx.Hash().String(), DeclaredValid: tx.IsValid()},
			)
		}
		b := RecordedBody{
			Source: "measured-node", BlockType: uint(block.Type()), Node: "node", FetchSession: 1, HeaderSession: 1, Request: uint64(i + 1),
			Header: RecordedBodyHeader{
				Slot:     block.SlotNumber(),
				Number:   block.BlockNumber(),
				Era:      block.Era().Name,
				Hash:     block.Hash().Bytes(),
				Parent:   block.PrevHash().Bytes(),
				BodySize: block.BlockBodySize(),
			},
			Transactions: txs, Artifact: "node.bodies.cbor.gz", Offset: offset + 8, Bytes: uint64(len(raw)), SHA256: fixtureDigest(raw),
			HeaderAt: at, FetchStart: at.Add(time.Millisecond), FetchEnd: at.Add(2 * time.Millisecond), FetchNS: 1_000_000, HeaderToFetchNS: 1_000_000,
		}
		appendRecord("body.fetched", b)
		offset += 8 + uint64(len(raw))
	}
	require.NoError(t, z.Close())
	appendRecord(
		"body.final",
		recordedBodyFinal{
			Records:  uint64(count),
			Bytes:    offset,
			Artifact: "node.bodies.cbor.gz",
			SHA256:   fixtureDigest(stored.Bytes()),
			Complete: true,
		},
	)
	raw := bytes.Clone(stored.Bytes())
	if edit != nil {
		edit(&records, &raw)
	}
	require.NoError(t, os.WriteFile(filepath.Join(directory, "node.bodies.cbor.gz"), raw, 0o600))
	j, file, err := OpenJournal(filepath.Join(directory, "execution.jsonl"))
	require.NoError(t, err)
	for _, r := range records {
		require.NoError(t, j.Append(r.Source, r.Session, r.Kind, r.Occurrence, r.Data))
	}
	require.NoError(t, FinishRecording(j, file, directory, nil, nil))
	return directory, original
}

func TestRecordedBodiesVerifyExactBytesAndIndependentMembership(t *testing.T) {
	t.Parallel()
	directory, original := bodyRecordingFixture(t, 2, nil)
	var actual [][]byte
	var members []int
	require.NoError(t, ReadCompletedBodies(directory, func(row Record, e BodyEvidence) error {
		require.Equal(t, "node.blockfetch", row.Source)
		require.Equal(t, "measured-node", e.Body.Source)
		actual = append(actual, e.CBOR)
		members = append(members, len(e.Body.Transactions))
		return nil
	}))
	require.Equal(t, original, actual)
	require.Equal(t, []int{1, 1}, members)
	want := errors.New("visitor refused")
	require.ErrorIs(
		t,
		ReadCompletedBodies(directory, func(Record, BodyEvidence) error { return want }),
		want,
	)
}

func TestRecordedBodiesRejectCorruptOrContradictoryEvidence(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		edit func(*[]Record, *[]byte)
	}{
		{"missing final", func(rows *[]Record, _ *[]byte) { *rows = (*rows)[:len(*rows)-1] }},
		{
			"duplicate final",
			func(rows *[]Record, _ *[]byte) { *rows = append(*rows, (*rows)[len(*rows)-1]) },
		},
		{"late body", func(rows *[]Record, _ *[]byte) { *rows = append(*rows, (*rows)[0]) }},
		{"corrupt gzip", func(_ *[]Record, raw *[]byte) { (*raw)[len(*raw)-1] ^= 1 }},
		{"unindexed tail", func(_ *[]Record, raw *[]byte) { *raw = append(*raw, 0) }},
	}
	changes := map[string]func(map[string]json.RawMessage){
		"missing block type":   func(f map[string]json.RawMessage) { delete(f, "block_type") },
		"wrong type":           func(f map[string]json.RawMessage) { f["block_type"] = json.RawMessage(`999`) },
		"missing bytes":        func(f map[string]json.RawMessage) { delete(f, "bytes") },
		"missing source":       func(f map[string]json.RawMessage) { delete(f, "source") },
		"wrong source":         func(f map[string]json.RawMessage) { f["source"] = json.RawMessage(`"rpc-success"`) },
		"wrong daemon":         func(f map[string]json.RawMessage) { f["node"] = json.RawMessage(`"other"`) },
		"wrong generation":     func(f map[string]json.RawMessage) { f["fetch_session"] = json.RawMessage(`2`) },
		"zero request":         func(f map[string]json.RawMessage) { f["request"] = json.RawMessage(`0`) },
		"offset gap":           func(f map[string]json.RawMessage) { f["offset"] = json.RawMessage(`9`) },
		"zero extent":          func(f map[string]json.RawMessage) { f["bytes"] = json.RawMessage(`0`) },
		"wrong digest":         func(f map[string]json.RawMessage) { f["sha256"] = json.RawMessage(`"` + strings.Repeat("f", 64) + `"`) },
		"missing transactions": func(f map[string]json.RawMessage) { delete(f, "transactions") },
		"invented membership":  func(f map[string]json.RawMessage) { f["transactions"] = json.RawMessage(`[]`) },
		"wrong validity": func(f map[string]json.RawMessage) {
			var txs []BodyTransaction
			require.NoError(t, json.Unmarshal(f["transactions"], &txs))
			txs[0].DeclaredValid = false
			f["transactions"], _ = json.Marshal(txs)
		},
		"wrong header": func(f map[string]json.RawMessage) {
			var h RecordedBodyHeader
			require.NoError(t, json.Unmarshal(f["header"], &h))
			h.Slot++
			f["header"], _ = json.Marshal(h)
		},
		"wrong era": func(f map[string]json.RawMessage) {
			var h RecordedBodyHeader
			require.NoError(t, json.Unmarshal(f["header"], &h))
			h.Era = "Babbage"
			f["header"], _ = json.Marshal(h)
		},
	}
	for name, change := range changes {
		cases = append(cases, struct {
			name string
			edit func(*[]Record, *[]byte)
		}{name, func(rows *[]Record, _ *[]byte) {
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal((*rows)[0].Data, &fields))
			change(fields)
			(*rows)[0].Data, _ = json.Marshal(fields)
		}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			directory, _ := bodyRecordingFixture(t, 1, tc.edit)
			err := ReadCompletedBodies(directory, nil)
			require.Error(t, err)
			if tc.name == "missing block type" {
				require.ErrorContains(t, err, "body recording lacks block_type")
			}
		})
	}
}

func TestRecordedBodiesEmptyAndArchivedSourcesRemainExplicit(t *testing.T) {
	t.Parallel()
	directory, _ := bodyRecordingFixture(t, 0, nil)
	seen := 0
	require.NoError(
		t,
		ReadCompletedBodies(directory, func(Record, BodyEvidence) error { seen++; return nil }),
	)
	require.Zero(t, seen)
	directory, original := bodyRecordingFixture(t, 1, func(rows *[]Record, _ *[]byte) {
		var b RecordedBody
		require.NoError(t, json.Unmarshal((*rows)[0].Data, &b))
		b.Source = "corpus-archive"
		b.Request = 0
		b.FetchSession = 0
		b.Archive = &BlockArtifact{
			Path:   "/declared/corpus/block.cbor",
			Type:   b.BlockType,
			Hash:   hex.EncodeToString(b.Header.Hash),
			SHA256: b.SHA256,
		}
		(*rows)[0].Data, _ = json.Marshal(b)
	})
	require.NoError(t, ReadCompletedBodies(directory, func(_ Record, e BodyEvidence) error {
		require.Equal(t, "corpus-archive", e.Body.Source)
		require.Equal(t, original[0], e.CBOR)
		require.NotNil(t, e.Body.Archive)
		seen++
		return nil
	}))
	require.Equal(t, 1, seen)
	// Reordered byte extents do not inherit a valid journal's durability receipt.
	directory, _ = bodyRecordingFixture(
		t,
		2,
		func(rows *[]Record, _ *[]byte) { slices.Reverse((*rows)[:2]) },
	)
	require.Error(t, ReadCompletedBodies(directory, nil))
}
