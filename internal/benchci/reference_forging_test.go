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
	"time"

	"github.com/stretchr/testify/require"
)

func referenceForgeRows(t *testing.T, terminal string) []ReferenceObservation {
	t.Helper()
	parent, hash := strings.Repeat("a", 64), strings.Repeat("b", 64)
	names := []string{
		"StartLeadershipCheck",
		"BlockContext",
		"LedgerState",
		"LedgerView",
		"NodeIsLeader",
		"ForgeTickedLedgerState",
		"ForgingMempoolSnapshot",
		"ForgedBlock",
		terminal,
	}
	rows := make([]ReferenceObservation, 0, len(names))
	for i, name := range names {
		fields := map[string]any{"slot": uint64(12)}
		switch name {
		case "BlockContext":
			fields = map[string]any{"current slot": 12, "tipBlockNo": 8, "tip": parent + "@10"}
		case "ForgeTickedLedgerState", "ForgingMempoolSnapshot":
			fields["prev"] = parent + "@10"
		case "ForgedBlock":
			fields["block"] = hash
			fields["blockNo"] = 8
			fields["blockPrev"] = parent
		case "AdoptedBlock", "AdoptionThreadDied":
			fields["blockHash"] = hash
			fields["blockSize"] = 1234
		case "ForgedInvalidBlock":
			fields["reason"] = map[string]any{"kind": "LedgerError"}
		}
		raw, err := json.Marshal(fields)
		require.NoError(t, err)
		row, err := DecodeReferenceObservation(
			"reference",
			1,
			uint64(i+1),
			referenceFixture(t, "Forge.Loop."+name, string(raw)),
		)
		require.NoError(t, err)
		require.NotNil(t, row)
		row.UTC = time.Date(2026, 1, 1, 0, 0, 12, i*100, time.UTC)
		rows = append(rows, *row)
	}
	return rows
}

func TestReferenceForgePreservesCandidateAndActualPhaseBoundaries(t *testing.T) {
	t.Parallel()
	result, err := ReduceReferenceForge(referenceForgeRows(t, "AdoptedBlock"))
	require.NoError(t, err)
	require.Len(t, result.Attempts, 1)
	attempt := result.Attempts[0]
	require.Equal(t, uint64(12), attempt.Slot)
	require.Equal(t, uint64(1), attempt.Ordinal)
	require.Equal(t, "self_adopted", attempt.Outcome)
	require.True(t, attempt.Complete)
	require.Equal(t, uint64(8), attempt.Candidate.Number)
	require.Equal(t, strings.Repeat("a", 64), attempt.Candidate.Parent.Hash)
	require.Equal(t, strings.Repeat("b", 64), attempt.Candidate.Hash)
	require.NotNil(t, attempt.Candidate.Adopted)
	expected := []string{
		"block_context_acquisition",
		"ledger_state_acquisition",
		"ledger_view_acquisition",
		"leadership_check",
		"ledger_advance",
		"ticked_ledger_to_mempool_snapshot_trace",
		"mempool_snapshot_trace_to_signed",
		"leadership_to_signed",
		"self_adoption",
	}
	for i, name := range expected {
		require.Equal(t, name, attempt.Edges[i].Name)
	}
	require.Equal(t, uint64(5), attempt.Edges[7].From.Sequence)
	require.Equal(t, uint64(8), attempt.Edges[7].To.Sequence)
	require.Equal(t, 300*time.Nanosecond, attempt.Edges[7].To.UTC.Sub(attempt.Edges[7].From.UTC))
}

func TestReferenceForgeKeepsLosingAndInvalidCandidates(t *testing.T) {
	t.Parallel()
	for terminal, outcome := range map[string]string{"DidntAdoptBlock": "not_adopted", "ForgedInvalidBlock": "invalid_candidate", "AdoptionThreadDied": "adoption_thread_died"} {
		t.Run(terminal, func(t *testing.T) {
			t.Parallel()
			result, err := ReduceReferenceForge(referenceForgeRows(t, terminal))
			require.NoError(t, err)
			attempt := result.Attempts[0]
			require.True(t, attempt.Complete)
			require.Equal(t, outcome, attempt.Outcome)
			require.NotNil(t, attempt.Candidate)
			require.Nil(t, attempt.Candidate.Adopted)
		})
	}
}

func TestReferenceForgeRetainsEveryEarlyRefusal(t *testing.T) {
	t.Parallel()
	for _, example := range []struct {
		terminal string
		prefix   int
		data     string
	}{
		{"SlotIsImmutable", 1, `{"slot":12,"tip":"genesis (origin)","tipBlockNo":0}`},
		{"BlockFromFuture", 1, `{"current slot":12,"tip":13}`},
		{"NoLedgerState", 2, `{"slot":12}`},
		{"NoLedgerView", 3, `{"slot":12}`},
		{"ForgeStateUpdateError", 4, `{"slot":12,"reason":{"kind":"UpdateError"}}`},
		{"NodeCannotForge", 4, `{"slot":12,"reason":{"kind":"CannotForge"}}`},
		{"NodeNotLeader", 4, `{"slot":12}`},
	} {
		t.Run(example.terminal, func(t *testing.T) {
			t.Parallel()
			rows := referenceForgeRows(t, "AdoptedBlock")[:example.prefix]
			terminal, err := DecodeReferenceObservation(
				"reference",
				1,
				uint64(len(rows)+1),
				referenceFixture(t, "Forge.Loop."+example.terminal, example.data),
			)
			require.NoError(t, err)
			rows = append(rows, *terminal)
			result, err := ReduceReferenceForge(rows)
			require.NoError(t, err)
			require.True(t, result.Attempts[0].Complete)
			require.Nil(t, result.Attempts[0].Candidate)
			require.NotEmpty(t, result.Attempts[0].Outcome)
		})
	}
}

func TestReferenceForgeSeparatesRepeatedSlotsAndMissingTails(t *testing.T) {
	t.Parallel()
	rows := referenceForgeRows(t, "AdoptedBlock")[:5]
	next := referenceForgeRows(t, "DidntAdoptBlock")
	for i := range next {
		next[i].Sequence += 5
	}
	rows = append(rows, next...)
	result, err := ReduceReferenceForge(rows)
	require.NoError(t, err)
	require.Len(t, result.Attempts, 2)
	require.Equal(t, "incomplete", result.Attempts[0].Outcome)
	require.False(t, result.Attempts[0].Complete)
	require.NotEmpty(t, result.Attempts[0].Unavailable)
	require.Equal(t, uint64(2), result.Attempts[1].Ordinal)
	require.Equal(t, result.Attempts[0].Slot, result.Attempts[1].Slot)
	rows = referenceForgeRows(t, "AdoptedBlock")[:8]
	result, err = ReduceReferenceForge(rows)
	require.NoError(t, err)
	require.NotNil(t, result.Attempts[0].Candidate)
	require.False(t, result.Attempts[0].Complete)
	require.Nil(t, result.Attempts[0].Candidate.Adopted)
}

func TestReferenceForgeRejectsCrossAttemptAndIdentityJoins(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"foreign thread", "foreign process", "foreign generation", "wrong slot", "duplicate phase", "wrong candidate", "wrong parent", "wrong ledger point", "wrong number", "missing start", "reversed source"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := referenceForgeRows(t, "AdoptedBlock")
			switch name {
			case "foreign thread":
				rows[5].Thread = "different"
			case "foreign process":
				rows[5].Source = "other"
			case "foreign generation":
				rows[5].Generation = 2
			case "wrong slot":
				rows[5].Fields["slot"] = json.RawMessage(`13`)
			case "duplicate phase":
				rows[5].Namespace = "Forge.Loop.NodeIsLeader"
			case "wrong candidate":
				rows[8].Fields["blockHash"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `"`)
			case "wrong parent":
				rows[7].Fields["blockPrev"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `"`)
			case "wrong ledger point":
				rows[5].Fields["prev"] = json.RawMessage(`"` + strings.Repeat("c", 64) + `@10"`)
			case "wrong number":
				rows[7].Fields["blockNo"] = json.RawMessage(`9`)
			case "missing start":
				rows = rows[1:]
			case "reversed source":
				rows[6].Sequence = 1
			}
			_, err := ReduceReferenceForge(rows)
			require.Error(t, err)
		})
	}
}
