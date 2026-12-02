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

	"github.com/stretchr/testify/require"
)

func renderedReferenceID(era int, hash string) string {
	return "HardForkGenTxId {getHardForkGenTxId = " + strings.Repeat(
		"S (",
		era,
	) + `Z (WrapGenTxId {unwrapGenTxId = txid: TxId {unTxId = SafeHash "` + hash + `"}})` + strings.Repeat(
		")",
		era,
	) + "}"
}

func TestReferenceWireMembershipPreservesFullEraTaggedMultiset(t *testing.T) {
	t.Parallel()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	raw, err := json.Marshal(
		"[" + renderedReferenceID(
			6,
			a,
		) + "," + renderedReferenceID(
			7,
			b,
		) + "," + renderedReferenceID(
			6,
			a,
		) + "]",
	)
	require.NoError(t, err)
	got, err := ParseReferenceWireTxIDs(raw)
	require.NoError(t, err)
	require.Equal(
		t,
		[]ReferenceWireTxID{{Era: 6, Hash: a}, {Era: 7, Hash: b}, {Era: 6, Hash: a}},
		got,
	)
	got, err = ParseReferenceWireTxIDs(json.RawMessage(`"[]"`))
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Empty(t, got)
}

func TestReferenceWireMembershipRejectsIncompleteOrUnrelatedHashText(t *testing.T) {
	t.Parallel()
	good := "[" + renderedReferenceID(6, strings.Repeat("a", 64)) + "]"
	for name, text := range map[string]string{
		"prefix":                  strings.Replace(good, strings.Repeat("a", 64), strings.Repeat("a", 8), 1),
		"unrelated":               `[SafeHash "` + strings.Repeat("a", 64) + `"]`,
		"uppercase":               strings.Replace(good, strings.Repeat("a", 64), strings.Repeat("A", 64), 1),
		"hash whitespace":         strings.Replace(good, strings.Repeat("a", 64), strings.Repeat("a", 64)+" ", 1),
		"truncated":               good[:len(good)-1],
		"unclosed alternative":    strings.Replace(good, "S (", "S ", 1),
		"extra alternative close": strings.Replace(good, "}]", "})]", 1),
		"tail":                    good + " extra",
		"trailing comma":          good[:len(good)-1] + ",]",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, err := json.Marshal(text)
			require.NoError(t, err)
			_, err = ParseReferenceWireTxIDs(raw)
			require.Error(t, err)
		})
	}
	for _, raw := range []json.RawMessage{json.RawMessage(`null`), json.RawMessage(`[]`), json.RawMessage(`17`)} {
		_, err := ParseReferenceWireTxIDs(raw)
		require.Error(t, err)
	}
}

func TestReferenceNativeCounterDefectsRemainExplicit(t *testing.T) {
	t.Parallel()
	peer := `{"connectionId":"127.0.0.1:5102 127.0.0.1:30001"}`
	raw := referenceFixture(
		t,
		"TxSubmission.TxInbound.Processed",
		`{"kind":"TraceTxSubmissionProcessed","accepted":2,"rejected":-1,"peer":`+peer+`}`,
	)
	got, err := DecodeReferenceObservation("reference", 1, 1, raw)
	require.NoError(t, err)
	require.Equal(t, json.RawMessage(`-1`), got.Fields["rejected"])
	require.Equal(t, json.RawMessage(`2`), got.Fields["accepted"])
	require.Len(t, got.Deviations, 1)
	require.Equal(t, "rejected", got.Deviations[0].Field)
	ids, err := json.Marshal("[" + renderedReferenceID(6, strings.Repeat("a", 64)) + "]")
	require.NoError(t, err)
	raw = referenceFixture(
		t,
		"TxSubmission.TxInbound.Collected",
		`{"count":2,"txIds":`+string(ids)+`,"peer":`+peer+`}`,
	)
	got, err = DecodeReferenceObservation("reference", 1, 2, raw)
	require.NoError(t, err)
	require.NotNil(t, got.WireTxIDs)
	require.Len(t, *got.WireTxIDs, 1)
	require.Equal(t, json.RawMessage(`2`), got.Fields["count"])
	require.Len(t, got.Deviations, 1)
	require.Equal(t, "count", got.Deviations[0].Field)
	for _, namespace := range []string{"TxSubmission.TxInbound.AddedToMempool", "TxSubmission.TxInbound.RejectedFromMempool"} {
		got, err = DecodeReferenceObservation(
			"reference",
			1,
			3,
			referenceFixture(
				t,
				namespace,
				`{"count":1,"dt":0.004,"txIds":`+string(ids)+`,"peer":`+peer+`}`,
			),
		)
		require.NoError(t, err)
		require.Len(t, *got.WireTxIDs, 1)
		require.Empty(t, got.Deviations)
	}
}
