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

package blockfrost

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	compatAddress  = "addr_test1wql5z3vh409n6694ga6yh3fcpwhgnnj6n6rdnrsu72q776gkxjpdv"
	compatInlineDt = "d87980"
)

// blazeScriptRef is the hex Blaze sends for a reference script: the CBOR of
// [language, script], not the Ogmios language-keyed object.
func blazeScriptRef(t *testing.T) string {
	t.Helper()
	encoded, err := cbor.Encode([]any{
		lcommon.ScriptRefTypePlutusV2,
		mustDecodeHex(t, suppliedScript),
	})
	require.NoError(t, err)
	return hex.EncodeToString(encoded)
}

// blazeEntry renders one additionalUtxoset entry the way Blaze's
// Blockfrost.evaluateTransaction serializes it: bigints as strings, the
// address object and the multi-asset Map as {}, snake_case datum_hash.
func blazeEntry(txOut string, index string) string {
	return `[{"txId":"` + suppliedTxID + `","index":` + index + `},` +
		txOut + `]`
}

type stubLiveUtxos struct {
	utxos map[string][]byte
	err   error
}

func (s *stubLiveUtxos) UtxoByRef(
	txID []byte,
	index uint32,
) (*models.Utxo, error) {
	if s.err != nil {
		return nil, s.err
	}
	key := fmt.Sprintf("%x#%d", txID, index)
	cborBytes, ok := s.utxos[key]
	if !ok {
		return nil, database.ErrUtxoNotFound
	}
	return &models.Utxo{TxId: txID, OutputIdx: index, Cbor: cborBytes}, nil
}

type capturingEvaluator struct {
	additional []lcommon.Utxo
	err        error
}

func (c *capturingEvaluator) EvaluateTxWithUtxosContext(
	_ context.Context,
	_ lcommon.Transaction,
	additional []lcommon.Utxo,
) (
	uint64,
	lcommon.ExUnits,
	map[lcommon.RedeemerKey]lcommon.ExUnits,
	error,
) {
	c.additional = additional
	return 0, lcommon.ExUnits{}, nil, c.err
}

func ledgerOutputCbor(t *testing.T, txOut string) []byte {
	t.Helper()
	utxo, err := parseAdditionalUtxo(
		json.RawMessage(blazeEntry(txOut, "0")),
	)
	require.NoError(t, err)
	require.NotNil(t, utxo.Output)
	return utxo.Output.Cbor()
}

func TestParseAdditionalUtxoIndexForms(t *testing.T) {
	t.Parallel()

	const outJSON = `{"address":"` + compatAddress + `","value":{"coins":1}}`
	for index, want := range map[string]uint32{
		`0`:            0,
		`"0"`:          0,
		`7`:            7,
		`"7"`:          7,
		`4294967295`:   4294967295,
		`"4294967295"`: 4294967295,
	} {
		t.Run(index, func(t *testing.T) {
			t.Parallel()
			utxo, err := parseAdditionalUtxo(
				json.RawMessage(blazeEntry(outJSON, index)),
			)
			require.NoError(t, err)
			assert.Equal(t, want, utxo.Id.Index())
		})
	}
	for _, index := range []string{
		`-1`, `"-1"`, `1.5`, `"1.5"`, `4294967296`, `"4294967296"`,
		`""`, `"abc"`, `null`, `true`, `1e2`,
	} {
		t.Run("reject "+index, func(t *testing.T) {
			t.Parallel()
			_, err := parseAdditionalUtxo(
				json.RawMessage(blazeEntry(outJSON, index)),
			)
			require.Error(t, err)
		})
	}
}

func TestParseAdditionalUtxoQuotedAmounts(t *testing.T) {
	t.Parallel()

	utxo, err := parseAdditionalUtxo(json.RawMessage(blazeEntry(
		`{"address":"`+compatAddress+`","value":{"coins":"5000000",`+
			`"assets":{"`+suppliedPolicy+`.01":"9"}}}`,
		`"1"`,
	)))
	require.NoError(t, err)
	assert.Equal(t, uint64(5000000), utxo.Output.Amount().Uint64())
	policy := lcommon.NewBlake2b224(mustDecodeHex(t, suppliedPolicy))
	assert.Equal(
		t,
		int64(9),
		utxo.Output.Assets().Asset(policy, []byte{1}).Int64(),
	)
}

func TestParseAdditionalUtxoBlazeOutputForms(t *testing.T) {
	t.Parallel()

	script := blazeScriptRef(t)
	utxo, err := parseAdditionalUtxo(json.RawMessage(blazeEntry(
		`{"address":"`+compatAddress+`","value":{"coins":"2000000","assets":{}},`+
			`"datum_hash":"`+suppliedDatum+`","script":"`+script+`"}`,
		`"0"`,
	)))
	require.NoError(t, err)
	hash := utxo.Output.DatumHash()
	require.NotNil(t, hash)
	assert.Equal(t, suppliedDatum, hash.String())
	scriptRef := utxo.Output.ScriptRef()
	require.NotNil(t, scriptRef)
	assert.Equal(t, suppliedScriptHashV2(t), scriptRef.Hash().String())

	utxo, err = parseAdditionalUtxo(json.RawMessage(blazeEntry(
		`{"address":"`+compatAddress+`","value":{"coins":"2000000"},`+
			`"datum":"`+compatInlineDt+`"}`,
		`"1"`,
	)))
	require.NoError(t, err)
	require.NotNil(t, utxo.Output.Datum())
	assert.Equal(
		t,
		mustDecodeHex(t, compatInlineDt),
		utxo.Output.Datum().Cbor(),
	)
}

func suppliedScriptHashV2(t *testing.T) string {
	t.Helper()
	utxo, err := parseAdditionalUtxo(json.RawMessage(blazeEntry(
		`{"address":"`+compatAddress+`","value":{"coins":1},`+
			`"script":{"plutus:v2":"`+suppliedScript+`"}}`,
		`0`,
	)))
	require.NoError(t, err)
	return utxo.Output.ScriptRef().Hash().String()
}

// Blaze serializes its Address object as {}, so the entry names an input
// without describing its output.
func TestParseAdditionalUtxoBlazeAddressObjectIsReferenceOnly(t *testing.T) {
	t.Parallel()

	utxo, err := parseAdditionalUtxo(json.RawMessage(blazeEntry(
		`{"address":{},"value":{"coins":"5000000","assets":{}}}`,
		`"3"`,
	)))
	require.NoError(t, err)
	assert.Nil(t, utxo.Output)
	assert.Equal(t, uint32(3), utxo.Id.Index())
}

// Blaze names the top-level key additionalUtxoset.
func TestHandleTransactionEvaluateUtxosBlazeKeyAndStrings(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	body := `{"cbor":"` + hex.EncodeToString(rawEvaluateTxCbor) + `",` +
		`"additionalUtxoset":[` +
		blazeEntry(
			`{"address":"`+compatAddress+`","value":{"coins":"3000000"}}`,
			`"2"`,
		) + `]}`
	w := postEvaluate(
		t, node, "/api/v0/utils/txs/evaluate/utxos", "application/json", body,
	)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Len(t, node.transactionEvaluateUtxos, 1)
	assert.Equal(t, uint32(2), node.transactionEvaluateUtxos[0].Id.Index())
}

func newCompatAdapter(
	live map[string][]byte,
) (*NodeAdapter, *capturingEvaluator) {
	evaluator := &capturingEvaluator{}
	return &NodeAdapter{
		evaluator: evaluator,
		liveUtxos: &stubLiveUtxos{utxos: live},
	}, evaluator
}

func liveKey(index uint32) string {
	return fmt.Sprintf("%s#%d", suppliedTxID, index)
}

func evaluateSupplied(
	t *testing.T,
	adapter *NodeAdapter,
	entries ...string,
) error {
	t.Helper()
	raw := make([]json.RawMessage, 0, len(entries))
	for _, e := range entries {
		raw = append(raw, json.RawMessage(e))
	}
	additional, err := parseAdditionalUtxoSet(raw)
	require.NoError(t, err)
	txCbor, err := hex.DecodeString(noRedeemerTxHex)
	require.NoError(t, err)
	_, err = adapter.TransactionEvaluate(t.Context(), txCbor, additional)
	return err
}

func TestTransactionEvaluateDropsSuppliedUtxosIdenticalToLedger(t *testing.T) {
	t.Parallel()

	full := `{"address":"` + compatAddress + `","value":{"coins":4000000,` +
		`"assets":{"` + suppliedPolicy + `.01":5}},"datumHash":"` +
		suppliedDatum + `","script":{"plutus:v2":"` + suppliedScript + `"}}`
	adapter, evaluator := newCompatAdapter(map[string][]byte{
		liveKey(0): ledgerOutputCbor(t, full),
	})
	err := evaluateSupplied(t, adapter, blazeEntry(full, `0`))
	require.NoError(t, err)
	assert.Empty(t, evaluator.additional)
}

// Blaze's gift-card round trip spends an output that holds the token the
// previous transaction minted, and Blaze sends that output with assets {} and
// no address.
func TestTransactionEvaluateAcceptsBlazeLossyEntryForLedgerUtxo(t *testing.T) {
	t.Parallel()

	onChain := `{"address":"` + compatAddress + `","value":{"coins":4000000,` +
		`"assets":{"` + suppliedPolicy + `.01":1}},"datum":"` +
		compatInlineDt + `"}`
	adapter, evaluator := newCompatAdapter(map[string][]byte{
		liveKey(0): ledgerOutputCbor(t, onChain),
		liveKey(1): ledgerOutputCbor(t, onChain),
	})
	err := evaluateSupplied(
		t, adapter,
		blazeEntry(`{"address":{},"value":{"coins":"4000000","assets":{}},`+
			`"datum":"`+compatInlineDt+`"}`, `"0"`),
		blazeEntry(`{"address":"`+compatAddress+`","value":{"coins":"4000000",`+
			`"assets":{}},"datum":"`+compatInlineDt+`"}`, `"1"`),
	)
	require.NoError(t, err)
	assert.Empty(t, evaluator.additional)
}

// compatInlineDtHash is the hash of compatInlineDt, the datum hash an output
// would carry in place of that inline datum.
func compatInlineDtHash(t *testing.T) string {
	t.Helper()
	datum, err := hex.DecodeString(compatInlineDt)
	require.NoError(t, err)
	return lcommon.Blake2b256Hash(datum).String()
}

func TestTransactionEvaluateKeepsConflictingSuppliedUtxos(t *testing.T) {
	t.Parallel()

	onChain := `{"address":"` + compatAddress + `","value":{"coins":4000000,` +
		`"assets":{"` + suppliedPolicy + `.01":1}},"datumHash":"` +
		suppliedDatum + `"}`
	other := "ee155ace9c40292074cb6aff8c9ccdd273c81648ff1149ef36bcea6ebb8a3e26"
	withScript := `{"address":"` + compatAddress + `","value":{"coins":4000000,` +
		`"assets":{"` + suppliedPolicy + `.01":1}},"datumHash":"` +
		suppliedDatum + `","script":{"plutus:v2":"%s"}}`
	adapterScript := fmt.Sprintf(withScript, suppliedScript)
	inlineDatum := `{"address":"` + compatAddress + `","value":{"coins":` +
		`4000000,"assets":{"` + suppliedPolicy + `.01":1}},"datum":"%s"}`
	liveInline := fmt.Sprintf(inlineDatum, compatInlineDt)
	for name, supplied := range map[string]string{
		"inline datum bytes": fmt.Sprintf(inlineDatum, "d87a80"),
		"inline datum as hash": `{"address":"` + compatAddress + `","value":` +
			`{"coins":4000000,"assets":{"` + suppliedPolicy + `.01":1}},` +
			`"datumHash":"` + compatInlineDtHash(t) + `"}`,
		"different script": fmt.Sprintf(withScript, "480101002324992602"),
		"coins": `{"address":"` + compatAddress + `","value":{"coins":4000001,` +
			`"assets":{"` + suppliedPolicy + `.01":1}},"datumHash":"` +
			suppliedDatum + `"}`,
		"assets": `{"address":"` + compatAddress + `","value":{"coins":4000000,` +
			`"assets":{"` + suppliedPolicy + `.01":2}},"datumHash":"` +
			suppliedDatum + `"}`,
		"datum hash": `{"address":"` + compatAddress + `","value":{"coins":` +
			`4000000,"assets":{"` + suppliedPolicy + `.01":1}},"datumHash":"` +
			other + `"}`,
		"datum missing": `{"address":"` + compatAddress + `","value":{"coins":` +
			`4000000,"assets":{"` + suppliedPolicy + `.01":1}}}`,
		"script": `{"address":"` + compatAddress + `","value":{"coins":` +
			`4000000,"assets":{"` + suppliedPolicy + `.01":1}},"datumHash":"` +
			suppliedDatum + `","script":{"plutus:v2":"` + suppliedScript + `"}}`,
		"address": `{"address":"addr_test1vqqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgpqyqszqgasfzjt",` +
			`"value":{"coins":4000000,"assets":{"` + suppliedPolicy +
			`.01":1}},"datumHash":"` + suppliedDatum + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			live := onChain
			switch name {
			case "different script":
				live = adapterScript
			case "inline datum bytes", "inline datum as hash":
				live = liveInline
			}
			adapter, evaluator := newCompatAdapter(map[string][]byte{
				liveKey(0): ledgerOutputCbor(t, live),
			})
			require.NoError(
				t, evaluateSupplied(t, adapter, blazeEntry(supplied, `0`)),
			)
			require.Len(
				t, evaluator.additional, 1,
				"a conflicting entry must reach the ledger, which refuses it",
			)
		})
	}
}

func TestTransactionEvaluateKeepsSuppliedUtxosTheLedgerLacks(t *testing.T) {
	t.Parallel()

	adapter, evaluator := newCompatAdapter(nil)
	require.NoError(t, evaluateSupplied(
		t, adapter,
		blazeEntry(`{"address":"`+compatAddress+`","value":{"coins":1}}`, `0`),
	))
	require.Len(t, evaluator.additional, 1)
}

func TestTransactionEvaluateRejectsReferenceOnlyEntryOffChain(t *testing.T) {
	t.Parallel()

	adapter, evaluator := newCompatAdapter(nil)
	err := evaluateSupplied(
		t, adapter,
		blazeEntry(`{"address":{},"value":{"coins":"1","assets":{}}}`, `"0"`),
	)
	require.ErrorIs(t, err, ErrAdditionalUtxoUnresolved)
	assert.Nil(t, evaluator.additional)
}

func TestTransactionEvaluateLiveUtxoReadFailureIsLedgerUnavailable(
	t *testing.T,
) {
	t.Parallel()

	adapter, _ := newCompatAdapter(nil)
	adapter.liveUtxos = &stubLiveUtxos{err: errors.New("disk")}
	err := evaluateSupplied(
		t, adapter,
		blazeEntry(`{"address":"`+compatAddress+`","value":{"coins":1}}`, `0`),
	)
	require.ErrorIs(t, err, ErrLedgerUnavailable)
}

func TestHandleTransactionEvaluateUtxosUnresolvedEntryIs400(t *testing.T) {
	t.Parallel()

	adapter, _ := newCompatAdapter(nil)
	body := `{"cbor":"` + noRedeemerTxHex + `","additionalUtxoset":[` +
		blazeEntry(`{"address":{},"value":{"coins":"1","assets":{}}}`, `"0"`) +
		`]}`
	b := newTestBlockfrost(adapter)
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v0/utils/txs/evaluate/utxos",
		strings.NewReader(body),
	)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	b.handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
}
