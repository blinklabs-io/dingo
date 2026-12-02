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

func referenceFixture(t *testing.T, namespace, payload string) []byte {
	t.Helper()
	raw, err := json.Marshal(
		map[string]any{
			"at":     "2026-01-01T00:00:00.123456789Z",
			"ns":     namespace,
			"thread": "17",
			"host":   "untrusted-label",
			"data":   json.RawMessage(payload),
		},
	)
	require.NoError(t, err)
	return raw
}

func TestReferenceObservableAssignmentsKeepActualPayloads(t *testing.T) {
	t.Parallel()
	hash := strings.Repeat("a", 64)
	peer := `{"connectionId":"127.0.0.1:3001 [::1]:3002"}`
	cases := []struct{ namespace, payload string }{
		{
			"Resources",
			`{"CentiCpu":7912,"Threads":9,"RSS":9599819776,"Live":5630880536,"GcsMajor":11}`,
		},
		{"Forge.Loop.StartLeadershipCheck", `{"slot":109}`},
		{"Forge.Loop.BlockContext", `{"slot":109,"blockNo":0,"prev":"genesis"}`},
		{"Forge.Loop.LedgerState", `{"slot":109}`},
		{"Forge.Loop.LedgerView", `{"slot":109}`},
		{"Forge.Loop.NodeIsLeader", `{"slot":109}`},
		{"Forge.Loop.NodeNotLeader", `{"slot":109}`},
		{"Forge.Loop.ForgeTickedLedgerState", `{"slot":109,"prev":"` + hash + `@100"}`},
		{
			"Forge.Loop.ForgingMempoolSnapshot",
			`{"slot":109,"prev":"` + hash + `@100","mempoolHash":"` + hash + `","mempoolSlot":100}`,
		},
		{
			"Forge.Loop.ForgedBlock",
			`{"slot":109,"block":"` + hash + `","blockNo":7,"blockPrev":"genesis"}`,
		},
		{"Forge.Loop.AdoptedBlock", `{"slot":109,"blockHash":"` + hash + `","blockSize":2994}`},
		{
			"ChainSync.Client.DownloadedHeader",
			`{"slot":109,"block":"` + hash + `","blockNo":7,"peer":` + peer + `}`,
		},
		{
			"BlockFetch.Client.SendFetchRequest",
			`{"head":"` + hash + `","length":3,"peer":` + peer + `}`,
		},
		{
			"BlockFetch.Client.CompletedBlockFetch",
			`{"block":"` + hash + `","delay":0.009063794,"size":829,"peer":` + peer + `}`,
		},
		{
			"ChainSync.ServerHeader.Update",
			`{"addBlock":"` + hash + `@109","blockingRead":true,"risingEdge":true,"peer":` + peer + `}`,
		},
		{"BlockFetch.Server.SendBlock", `{"block":"` + hash + `","peer":` + peer + `}`},
		{"ChainDB.AddBlockEvent.AddedToCurrentChain", `{"newtip":"` + hash + `@109"}`},
		{
			"ChainDB.AddBlockEvent.SwitchedToAFork",
			`{"newtip":"` + hash + `@109","reason":{"reason":"VRFTiebreak"}}`,
		},
		{
			"ChainDB.LedgerEvent.Snapshot.TookSnapshot",
			`{"enclosedTime":{"edge":11.82772269},"tip":"` + hash + `@109"}`,
		},
		{
			"LedgerMetrics",
			`{"slot":109,"utxoSize":5000053,"chainDensity":0.75,"delegMapSize":1000000}`,
		},
		{"TxSubmission.TxInbound.Collected", `{"count":3,"peer":` + peer + `}`},
		{"TxSubmission.TxInbound.Processed", `{"accepted":2,"rejected":1,"peer":` + peer + `}`},
		{
			"Mempool.AddedTx",
			`{"mempoolSize":{"numTxs":1,"bytes":210},"tx":{"txid":"` + hash + `"}}`,
		},
		{
			"Mempool.RemoveTxs",
			`{"mempoolSize":{"numTxs":0,"bytes":0},"txs":[{"tx":{"txid":"` + hash + `"}}]}`,
		},
		{"Mempool.RejectedTx", `{"mempoolSize":{"numTxs":1,"bytes":210}}`},
	}
	require.Len(t, cases, 25)
	seen := make(map[string]bool)
	for i, tc := range cases {
		t.Run(tc.namespace, func(t *testing.T) {
			raw := referenceFixture(t, tc.namespace, tc.payload)
			result, err := DecodeReferenceObservation("attested-node", 2, uint64(i+1), raw)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, "attested-node", result.Source)
			require.EqualValues(t, 2, result.Generation)
			require.EqualValues(t, i+1, result.Sequence)
			require.Equal(t, tc.namespace, result.Namespace)
			require.Equal(t, "17", result.Thread)
			require.Equal(t, time.Date(2026, 1, 1, 0, 0, 0, 123456789, time.UTC), result.UTC)
			var expected map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(tc.payload), &expected))
			require.Equal(t, expected, result.Fields)
			seen[result.Namespace] = true
			serialized, err := json.Marshal(result)
			require.NoError(t, err)
			var roundtrip ReferenceObservation
			require.NoError(t, json.Unmarshal(serialized, &roundtrip))
			require.Equal(t, result, &roundtrip)
		})
	}
	require.Len(t, seen, 25)
}

func TestReferenceAbsenceAndCounterDomainsRemainExplicit(t *testing.T) {
	t.Parallel()
	result, err := DecodeReferenceObservation(
		"node",
		1,
		1,
		referenceFixture(t, "Resources", `{"CentiCpu":0,"Threads":1,"RSS":1}`),
	)
	require.NoError(t, err)
	_, exists := result.Fields["Live"]
	require.False(t, exists)
	result, err = DecodeReferenceObservation(
		"node",
		1,
		2,
		referenceFixture(t, "Forge.Loop.StartLeadershipCheck", `{"slot":18446744073709551615}`),
	)
	require.NoError(t, err)
	require.Equal(t, json.RawMessage(`18446744073709551615`), result.Fields["slot"])
	result, err = DecodeReferenceObservation(
		"node",
		1,
		3,
		referenceFixture(
			t,
			"TxSubmission.TxInbound.Processed",
			`{"accepted":0,"peer":{"connectionId":"[::1]:1 [::1]:2"}}`,
		),
	)
	require.NoError(t, err)
	_, exists = result.Fields["rejected"]
	require.False(t, exists)
	result, err = DecodeReferenceObservation(
		"node",
		1,
		4,
		referenceFixture(t, "Mempool.RejectedTx", `{}`),
	)
	require.NoError(t, err)
	require.Empty(t, result.Fields)
	result, err = DecodeReferenceObservation(
		"node",
		1,
		5,
		referenceFixture(t, "Other.Diagnostic", `{}`),
	)
	require.NoError(t, err)
	require.Nil(t, result)
	result, err = DecodeReferenceObservation(
		"node",
		1,
		6,
		referenceFixture(
			t,
			"ChainDB.LedgerEvent.Snapshot.TookSnapshot",
			`{"enclosedTime":{"edge":"Starting"}}`,
		),
	)
	require.NoError(t, err)
	require.NotNil(t, result)
}

func TestReferenceRejectsInvalidRequiredIdentitiesAndValues(t *testing.T) {
	t.Parallel()
	cases := []struct{ namespace, payload string }{
		{"Resources", `{"Threads":1,"RSS":1}`},
		{"Resources", `{"CentiCpu":null,"Threads":1,"RSS":1}`},
		{"Resources", `{"CentiCpu":0,"Threads":1,"RSS":1,"Live":null}`},
		{"Forge.Loop.StartLeadershipCheck", `{"slot":-1}`},
		{"Forge.Loop.StartLeadershipCheck", `{"slot":18446744073709551616}`},
		{"Forge.Loop.StartLeadershipCheck", `{"slot":1.5}`},
		{"Forge.Loop.ForgedBlock", `{"slot":1,"block":"abcd","blockNo":0,"blockPrev":"genesis"}`},
		{"BlockFetch.Client.SendFetchRequest", `{"head":"genesis","length":0}`},
		{
			"BlockFetch.Client.CompletedBlockFetch",
			`{"block":"` + strings.Repeat("a", 64) + `","delay":-1}`,
		},
		{"ChainSync.ServerHeader.Update", `{"blockingRead":true}`},
		{
			"ChainSync.ServerHeader.Update",
			`{"blockingRead":true,"addBlock":"genesis","rollBackTo":"genesis"}`,
		},
		{
			"ChainSync.ServerHeader.Update",
			`{"blockingRead":true,"addBlock":"genesis","risingEdge":false}`,
		},
		{"TxSubmission.TxInbound.Collected", `{"count":0}`},
		{"TxSubmission.TxInbound.Collected", `{"count":0,"peer":{"connectionId":"peer"}}`},
		{
			"TxSubmission.TxInbound.Processed",
			`{"accepted":3,"rejected":-1,"peer":{"connectionId":"127.0.0.1:1 127.0.0.1:2"}}`,
		},
		{"Mempool.AddedTx", `{"mempoolSize":{"numTxs":1}}`},
		{"Mempool.AddedTx", `{"mempoolSize":{"numTxs":1,"bytes":-1}}`},
		{
			"Mempool.RemoveTxs",
			`{"mempoolSize":{"numTxs":0,"bytes":0},"txs":[{"tx":{"txid":"short"}}]}`,
		},
		{"ChainDB.LedgerEvent.Snapshot.TookSnapshot", `{"enclosedTime":{"edge":"Finished"}}`},
		{"ChainDB.LedgerEvent.Snapshot.TookSnapshot", `{"enclosedTime":{"edge":-1}}`},
		{"LedgerMetrics", `{"slot":1,"utxoSize":1,"chainDensity":-1}`},
	}
	for _, tc := range cases {
		result, err := DecodeReferenceObservation(
			"node",
			1,
			1,
			referenceFixture(t, tc.namespace, tc.payload),
		)
		require.Error(t, err, tc.namespace)
		require.Nil(t, result)
	}
	valid := referenceFixture(t, "Forge.Loop.StartLeadershipCheck", `{"slot":0}`)
	for _, id := range []struct {
		source               string
		generation, sequence uint64
	}{{"", 1, 1}, {"node", 0, 1}, {"node", 1, 0}} {
		result, err := DecodeReferenceObservation(id.source, id.generation, id.sequence, valid)
		require.Error(t, err)
		require.Nil(t, result)
	}
	for _, key := range []string{"at", "thread", "data"} {
		var envelope map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(valid, &envelope))
		delete(envelope, key)
		changed, err := json.Marshal(envelope)
		require.NoError(t, err)
		result, err := DecodeReferenceObservation("node", 1, 1, changed)
		require.Error(t, err)
		require.Nil(t, result)
	}
}

func TestReferencePointPreservesOriginAndFullZeroSlotPoint(t *testing.T) {
	t.Parallel()
	origin, err := ParseReferencePoint("genesis")
	require.NoError(t, err)
	require.True(t, origin.Genesis)
	hash := strings.Repeat("a", 64)
	point, err := ParseReferencePoint(hash + "@0")
	require.NoError(t, err)
	require.False(t, point.Genesis)
	require.Equal(t, hash, point.Hash)
	require.Zero(t, point.Slot)
	for _, text := range []string{"", hash, "abcd@1", hash + "@-1", hash + "@01", hash + "@18446744073709551616", strings.ToUpper(hash) + "@1"} {
		_, err := ParseReferencePoint(text)
		require.Error(t, err, text)
	}
}

func TestReferenceServerRollbackOriginKeepsItsNativeSpelling(t *testing.T) {
	t.Parallel()
	raw := referenceFixture(
		t,
		"ChainSync.ServerHeader.Update",
		`{"rollBackTo":"genesis (origin)","blockingRead":false,"risingEdge":true}`,
	)
	result, err := DecodeReferenceObservation("node", 1, 1, raw)
	require.NoError(t, err)
	require.Equal(t, json.RawMessage(`"genesis (origin)"`), result.Fields["rollBackTo"])
	raw = referenceFixture(
		t,
		"ChainDB.AddBlockEvent.AddedToCurrentChain",
		`{"newtip":"genesis (origin)"}`,
	)
	result, err = DecodeReferenceObservation("node", 1, 2, raw)
	require.Error(t, err)
	require.Nil(t, result)
	for _, point := range []string{"origin", "genesis (Origin)", "genesis (origin) extra", "abcd@0"} {
		payload, _ := json.Marshal(
			map[string]any{"rollBackTo": point, "blockingRead": false, "risingEdge": true},
		)
		result, err = DecodeReferenceObservation(
			"node",
			1,
			3,
			referenceFixture(t, "ChainSync.ServerHeader.Update", string(payload)),
		)
		require.Error(t, err)
		require.Nil(t, result)
	}
}

func TestReferenceForgeGenesisParentIsFieldSpecific(t *testing.T) {
	t.Parallel()
	hash := strings.Repeat("a", 64)
	raw := referenceFixture(
		t,
		"Forge.Loop.ForgedBlock",
		`{"slot":0,"block":"`+hash+`","blockNo":0,"blockPrev":"GenesisHash"}`,
	)
	result, err := DecodeReferenceObservation("node", 1, 1, raw)
	require.NoError(t, err)
	require.Equal(t, json.RawMessage(`"GenesisHash"`), result.Fields["blockPrev"])
	parent, err := ParseReferenceForgeParent("GenesisHash")
	require.NoError(t, err)
	require.True(t, parent.Genesis)
	require.Empty(t, parent.Hash)
	parent, err = ParseReferenceForgeParent(hash)
	require.NoError(t, err)
	require.False(t, parent.Genesis)
	require.Equal(t, hash, parent.Hash)
	point, err := ParseReferenceTracePoint("genesis (origin)")
	require.NoError(t, err)
	require.True(t, point.Genesis)
	raw = referenceFixture(t, "BlockFetch.Server.SendBlock", `{"block":"GenesisHash"}`)
	result, err = DecodeReferenceObservation("node", 1, 2, raw)
	require.Error(t, err)
	require.Nil(t, result)
	_, err = ParseReferenceForgeParent("")
	require.Error(t, err)
}

func TestReferenceTransactionIdentityRequiresFullEvidence(t *testing.T) {
	t.Parallel()
	// These minimal CBOR structures isolate ID framing, not ledger validity.
	// The hashes are independent Blake2b-256 vectors over a0 and the Byron
	// canonical body 839fff9fffa0, respectively.
	cases := []struct {
		native, encoded, id, source string
		size                        uint64
	}{
		{
			"d36a2619",
			"84a0a0f5f6",
			"d36a2619a672494604e11bb447cbcf5231e9f2ba25c2169177edc941bd50ad6c",
			"transaction_body_cbor",
			5,
		},
		{
			"5253d025",
			"82838080a080",
			"5253d025ac7dbc9b5436d2264778ba5b86b93267b4c16c1dc4d351f97bf40401",
			"byron_canonical_body",
			6,
		},
		{
			"5253d025",
			"82839fff9fffa080",
			"5253d025ac7dbc9b5436d2264778ba5b86b93267b4c16c1dc4d351f97bf40401",
			"byron_canonical_body",
			8,
		},
	}
	for _, tc := range cases {
		raw := json.RawMessage(`{"txid":"` + tc.native + `","tx":"` + tc.encoded + `"}`)
		ref, err := ParseReferenceTransactionRef(raw)
		require.NoError(t, err)
		require.Equal(t, tc.native, ref.NativeID)
		require.NotNil(t, ref.FullID)
		require.Equal(t, tc.id, *ref.FullID)
		require.NotNil(t, ref.CBORBytes)
		require.Equal(t, tc.size, *ref.CBORBytes)
		require.Equal(t, tc.source, ref.IdentitySource)
	}
	ref, err := ParseReferenceTransactionRef(json.RawMessage(`{"txid":"d36a2619"}`))
	require.NoError(t, err)
	require.Nil(t, ref.FullID)
	require.Nil(t, ref.CBORBytes)
	require.NotEmpty(t, ref.Unavailable)
	ref, err = ParseReferenceTransactionRef(
		json.RawMessage(`{"txid":"` + strings.Repeat("a", 64) + `"}`),
	)
	require.NoError(t, err)
	require.NotNil(t, ref.FullID)
	require.Nil(t, ref.CBORBytes)
	require.Equal(t, "reported_full", ref.IdentitySource)
	for _, raw := range []string{`{"txid":"aaaaaaaa","tx":"84a0a0f5f6"}`, `{"txid":"d36a2619","tx":"84a0a0f5f600"}`, `{"txid":"d36a2619","tx":null}`, `{"txid":"d36a2619","tx":"00"}`, `{"txid":"abc"}`} {
		_, err := ParseReferenceTransactionRef(json.RawMessage(raw))
		require.Error(t, err)
	}
	raw := referenceFixture(
		t,
		"Mempool.AddedTx",
		`{"mempoolSize":{"numTxs":1,"bytes":5},"tx":{"txid":"d36a2619","tx":"84a0a0f5f6"}}`,
	)
	observation, err := DecodeReferenceObservation("node", 1, 1, raw)
	require.NoError(t, err)
	require.Len(t, observation.Transactions, 1)
	require.Equal(t, cases[0].id, *observation.Transactions[0].FullID)
}

func TestReferenceNativeForgeContextRetainsActualFieldMeaning(t *testing.T) {
	t.Parallel()
	hash := strings.Repeat("a", 64)
	for _, payload := range []string{
		`{"current slot":1,"tipBlockNo":1,"tip":"` + hash + `@0"}`,
		`{"slot":1,"blockNo":1,"prev":"` + hash + `@0"}`,
	} {
		observation, err := DecodeReferenceObservation(
			"reference",
			1,
			1,
			referenceFixture(t, "Forge.Loop.BlockContext", payload),
		)
		require.NoError(t, err)
		require.NotNil(t, observation.ForgeContext)
		require.Equal(t, uint64(1), observation.ForgeContext.Slot)
		require.Equal(t, uint64(1), observation.ForgeContext.BlockNumber)
		require.Equal(t, &ReferencePoint{Hash: hash, Slot: 0}, observation.ForgeContext.Previous)
		var expected map[string]json.RawMessage
		require.NoError(t, json.Unmarshal([]byte(payload), &expected))
		require.Equal(t, expected, observation.Fields)
	}
	observation, err := DecodeReferenceObservation(
		"reference",
		1,
		2,
		referenceFixture(
			t,
			"Forge.Loop.BlockContext",
			`{"current slot":0,"tipBlockNo":0,"tip":"genesis (origin)"}`,
		),
	)
	require.NoError(t, err)
	require.Equal(t, "native_trace_block_context", observation.ForgeContext.Format)
	require.Zero(t, observation.ForgeContext.BlockNumber)
	require.Equal(t, &ReferencePoint{Genesis: true}, observation.ForgeContext.Previous)
	for _, payload := range []string{
		`{"current slot":1,"tipBlockNo":1}`, `{"tipBlockNo":1,"tip":"genesis (origin)"}`,
		`{"current slot":1,"tip":"genesis (origin)"}`, `{"current slot":1,"tipBlockNo":1,"tip":"genesis (origin)","slot":1}`,
		`{"current slot":1,"tipBlockNo":1,"tip":"genesis (origin)","blockNo":1}`,
		`{"current slot":1,"tipBlockNo":1,"tip":"genesis (origin)","prev":"genesis"}`,
	} {
		_, err := DecodeReferenceObservation(
			"reference",
			1,
			3,
			referenceFixture(t, "Forge.Loop.BlockContext", payload),
		)
		require.Error(t, err)
	}
}

func TestReferenceNativeForgeOriginsRemainFieldSpecific(t *testing.T) {
	t.Parallel()
	for _, namespace := range []string{"Forge.Loop.ForgeTickedLedgerState", "Forge.Loop.ForgingMempoolSnapshot"} {
		payload := `{"slot":0,"prev":"genesis (origin)"}`
		if namespace == "Forge.Loop.ForgingMempoolSnapshot" {
			payload = `{"slot":0,"prev":"genesis (origin)","mempoolHash":"GenesisHash","mempoolSlot":0}`
		}
		_, err := DecodeReferenceObservation(
			"reference",
			1,
			1,
			referenceFixture(t, namespace, payload),
		)
		require.NoError(t, err)
	}
	_, err := ParseReferencePoint("genesis (origin)")
	require.Error(t, err)
	_, err = DecodeReferenceObservation(
		"reference",
		1,
		1,
		referenceFixture(
			t,
			"BlockFetch.Client.SendFetchRequest",
			`{"head":"GenesisHash","length":1}`,
		),
	)
	require.Error(t, err)
}
