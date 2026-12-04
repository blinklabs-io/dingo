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
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func referenceAdmissionRow(
	t *testing.T,
	sequence uint64,
	suffix string,
	fields map[string]any,
	hashes ...string,
) ReferenceObservation {
	t.Helper()
	fields["peer"] = map[string]any{"connectionId": "127.0.0.1:5102 127.0.0.1:30001"}
	if suffix == "Processed" {
		fields["kind"] = "TraceTxSubmissionProcessed"
	}
	if suffix == "Collected" || suffix == "AddedToMempool" || suffix == "RejectedFromMempool" {
		ids := make([]string, 0, len(hashes))
		for _, hash := range hashes {
			ids = append(ids, renderedReferenceID(6, hash))
		}
		fields["txIds"] = "[" + strings.Join(ids, ",") + "]"
		fields["count"] = len(hashes)
	}
	data, err := json.Marshal(fields)
	require.NoError(t, err)
	row, err := DecodeReferenceObservation(
		"reference",
		1,
		sequence,
		referenceFixture(t, "TxSubmission.TxInbound."+suffix, string(data)),
	)
	require.NoError(t, err)
	require.NotNil(t, row)
	return *row
}

func referenceBufferedAdmissionRows(t *testing.T) []ReferenceObservation {
	t.Helper()
	a, b, c, d := strings.Repeat(
		"a",
		64,
	), strings.Repeat(
		"b",
		64,
	), strings.Repeat(
		"c",
		64,
	), strings.Repeat(
		"d",
		64,
	)
	return []ReferenceObservation{
		referenceAdmissionRow(t, 1, "Collected", map[string]any{}, a, b, c),
		referenceAdmissionRow(t, 2, "Processed", map[string]any{"accepted": 0, "rejected": 3}),
		referenceAdmissionRow(t, 3, "Collected", map[string]any{}, d),
		referenceAdmissionRow(t, 4, "AddedToMempool", map[string]any{"dt": 0.25}, a, b),
		referenceAdmissionRow(t, 5, "RejectedFromMempool", map[string]any{"dt": 0.25}, c, d),
		referenceAdmissionRow(t, 6, "Processed", map[string]any{"accepted": 2, "rejected": -1}),
		referenceAdmissionRow(t, 7, "Terminated", map[string]any{}),
	}
}

func TestReferenceAdmissionUsesSubmittedVerdictsAcrossBufferedBatches(t *testing.T) {
	t.Parallel()
	result, err := ReduceReferenceAdmissionsV1(referenceBufferedAdmissionRows(t))
	require.NoError(t, err)
	require.Len(t, result.Sessions, 1)
	require.Len(t, result.Sessions[0].Batches, 2)
	require.NotNil(t, result.Sessions[0].Terminated)
	require.Equal(
		t,
		ReferenceAdmissionTotals{
			Received:       4,
			Submitted:      4,
			Accepted:       2,
			Rejected:       2,
			Complete:       true,
			RejectionRatio: new(0.5),
		},
		result.Totals,
	)
	first, second := result.Sessions[0].Batches[0], result.Sessions[0].Batches[1]
	require.True(t, first.Complete)
	require.Nil(t, first.ServiceSeconds)
	require.Equal(t, 0.25, *second.ServiceSeconds)
	require.Equal(t, strings.Repeat("d", 64), second.Received[0].Hash)
	require.Equal(t, strings.Repeat("a", 64), second.Accepted[0].Hash)
	require.Equal(t, strings.Repeat("c", 64), second.NotAccepted[0].Hash)
	require.Equal(t, json.RawMessage(`-1`), second.Processed.Fields["rejected"])
}

func TestReferenceAdmissionKeepsDuplicatesAndZeroPopulation(t *testing.T) {
	t.Parallel()
	a := strings.Repeat("a", 64)
	rows := []ReferenceObservation{
		referenceAdmissionRow(t, 1, "Collected", map[string]any{}, a, a),
		referenceAdmissionRow(t, 2, "AddedToMempool", map[string]any{"dt": 0}, a),
		referenceAdmissionRow(t, 3, "RejectedFromMempool", map[string]any{"dt": 0}, a),
		referenceAdmissionRow(t, 4, "Processed", map[string]any{"accepted": 1, "rejected": 1}),
	}
	result, err := ReduceReferenceAdmissionsV1(rows)
	require.NoError(t, err)
	require.Equal(t, uint64(2), result.Totals.Submitted)
	require.Len(t, result.Sessions[0].Batches[0].Received, 2)
	result, err = ReduceReferenceAdmissionsV1([]ReferenceObservation{
		referenceAdmissionRow(t, 1, "Collected", map[string]any{}),
		referenceAdmissionRow(t, 2, "Processed", map[string]any{"accepted": 0, "rejected": 0}),
	})
	require.NoError(t, err)
	require.True(t, result.Totals.Complete)
	require.Zero(t, result.Totals.Submitted)
	require.Nil(t, result.Totals.RejectionRatio)
}

func TestReferenceAdmissionRejectsWrongCausalEdges(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"order", "accepted duration", "missing collection", "foreign thread", "foreign generation", "foreign peer", "unknown body", "wrong residual", "count membership", "V2 request", "post termination", "duplicate verdict", "missing detailed IDs"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := referenceBufferedAdmissionRows(t)
			switch name {
			case "order":
				rows[4].Sequence = 4
			case "accepted duration":
				rows[4].Fields["dt"] = json.RawMessage(`0.5`)
			case "missing collection":
				rows = rows[1:]
			case "foreign thread":
				rows[3].Thread = "other"
			case "foreign generation":
				rows[3].Generation = 2
			case "foreign peer":
				rows[3].Fields["peer"] = json.RawMessage(
					`{"connectionId":"127.0.0.1:5102 127.0.0.1:30002"}`,
				)
			case "unknown body":
				(*rows[3].WireTxIDs)[0].Hash = strings.Repeat("e", 64)
			case "wrong residual":
				rows[5].Fields["rejected"] = json.RawMessage(`0`)
			case "count membership":
				rows[3].Fields["count"] = json.RawMessage(`3`)
			case "V2 request":
				rows[3].Namespace = "TxSubmission.TxInbound.RequestTxs"
			case "post termination":
				rows = append(rows, referenceAdmissionRow(t, 8, "Collected", map[string]any{}))
			case "duplicate verdict":
				rows[4].Namespace = "TxSubmission.TxInbound.AddedToMempool"
			case "missing detailed IDs":
				rows[3].WireTxIDs = nil
			default:
				t.Fatal(fmt.Errorf("unhandled case %s", name))
			}
			_, err := ReduceReferenceAdmissionsV1(rows)
			require.Error(t, err)
		})
	}
}

func TestReferenceAdmissionDoesNotRepairMissingPairs(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"processed", "verdict", "terminated without processed"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := referenceBufferedAdmissionRows(t)
			switch name {
			case "processed":
				rows = rows[:5]
			case "verdict":
				rows = append(rows[:3], rows[4:]...)
			case "terminated without processed":
				rows = append(rows[:5], rows[6])
			}
			result, err := ReduceReferenceAdmissionsV1(rows)
			require.NoError(t, err)
			require.False(t, result.Totals.Complete)
			require.Nil(t, result.Totals.RejectionRatio)
			require.False(t, result.Sessions[0].Batches[1].Complete)
			require.NotEmpty(t, result.Sessions[0].Batches[1].Unavailable)
		})
	}
}

func TestReferenceAdmissionDoesNotJoinReusedPeerAddress(t *testing.T) {
	t.Parallel()
	rows := referenceBufferedAdmissionRows(t)
	other := referenceAdmissionRow(t, 8, "Collected", map[string]any{})
	other.Thread = "new-protocol-thread"
	rows = append(rows, other)
	result, err := ReduceReferenceAdmissionsV1(rows)
	require.NoError(t, err)
	require.Len(t, result.Sessions, 2)
	require.False(t, result.Totals.Complete)
	require.Len(t, result.Sessions[1].Batches, 1)
	require.Nil(t, result.Sessions[1].Batches[0].Processed)
}
