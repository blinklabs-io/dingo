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

package ogmios

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/mempool"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testTxHex is a signed Conway transaction with one input
// (0c07...37f8#1), one collateral input (3af6...206b#0) and a spend:0
// redeemer.
const testTxHex = "84a700818258200c07395aed88bdddc6de0518d1462dd0ec7e52e1" +
	"e3a53599f7cdb24dc80237f8010181a20058390073a817bb425cbe179af824529d96ce" +
	"b93c41c3ab507380095d1be4ebd64c93ef0094f5c179e5380109ebeef022245944e391" +
	"4f5bcca3a793011a02dc6c00021a001e84800b5820192d0c0c2c2320e843e080b5f91a" +
	"9ca35155bc50f3ef3bfdbc72c1711b86367e0d818258203af629a5cd75f76d0cc21172" +
	"e1193b85f199ca78e837c3965d77d7d6bc90206b0010a20058390073a817bb425cbe17" +
	"9af824529d96ceb93c41c3ab507380095d1be4ebd64c93ef0094f5c179e5380109ebee" +
	"f022245944e3914f5bcca3a793011a006acfc0111a002dc6c0a40081825820" +
	"25fcacade3fffc096b53bdaf4c7d012bded303c9edbee686d24b372dae60aa1b58409d" +
	"a928a064ff9f795110bdcb8ab05d2a7a023dd15ebc42044f102ce366c0c9077024c795" +
	"1c2d63584b7d2eea7bf1da4a7453bde4c99dd083889c1e2e2e3db804048119077a0581" +
	"840000187b820a0a06814746010000222601f4f6"

const (
	testInputTxID      = "0c07395aed88bdddc6de0518d1462dd0ec7e52e1e3a53599f7cdb24dc80237f8"
	testCollateralTxID = "3af629a5cd75f76d0cc21172e1193b85f199ca78e837c3965d77d7d6bc90206b"
	testAddress        = "addr_test1qz66ue36465w2qq40005h2hadad6pnjht8mu6sgplsfj74qdjnshguewlx4ww0eet26y2pal4xpav5prcydf28cvxtjqx46x7f"
)

type stubMempool struct {
	err     error
	calls   int
	ctx     context.Context
	txType  uint
	txBytes []byte
	pending map[string]lcommon.TransactionOutput
}

func (m *stubMempool) AddTransaction(
	ctx context.Context,
	txType uint,
	txBytes []byte,
) error {
	m.calls++
	m.ctx, m.txType, m.txBytes = ctx, txType, txBytes
	return m.err
}

func (m *stubMempool) PendingOutput(
	txId lcommon.Blake2b256,
	index uint32,
) (lcommon.TransactionOutput, bool) {
	out, ok := m.pending[fmt.Sprintf("%s#%d", txId, index)]
	return out, ok
}

type evaluation struct {
	units map[lcommon.RedeemerKey]lcommon.ExUnits
	err   error
}

type stubLedger struct {
	era         uint
	evaluations []evaluation
	supplied    [][]lcommon.Utxo
	outputs     map[string]lcommon.TransactionOutput
}

func (l *stubLedger) EvaluateTxWithUtxosContext(
	_ context.Context,
	_ lcommon.Transaction,
	additional []lcommon.Utxo,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	l.supplied = append(l.supplied, additional)
	next := l.evaluations[0]
	if len(l.evaluations) > 1 {
		l.evaluations = l.evaluations[1:]
	}
	return 0, lcommon.ExUnits{}, next.units, next.err
}

func (l *stubLedger) CurrentEra() (uint, error) {
	return l.era, nil
}

func (l *stubLedger) Output(
	_ context.Context,
	input lcommon.TransactionInput,
) (lcommon.TransactionOutput, error) {
	out, ok := l.outputs[input.String()]
	if !ok {
		return nil, database.ErrUtxoNotFound
	}
	return out, nil
}

type response struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	} `json:"error"`
}

func call(
	t *testing.T,
	txs *txSubmission,
	method string,
	params any,
) response {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
		"id":      1,
	})
	require.NoError(t, err)
	wire, _ := newSessionFactory(txs, nil, nil, nil, nil)().dispatch(t.Context(), body)
	var ret response
	require.NoError(t, json.Unmarshal(wire, &ret))
	return ret
}

func txParams(txHex string) map[string]any {
	return map[string]any{"transaction": map[string]any{"cbor": txHex}}
}

func testInput(t *testing.T, txID string, index int) lcommon.TransactionInput {
	t.Helper()
	input, err := shelley.NewShelleyTransactionInput(txID, index)
	require.NoError(t, err)
	return input
}

func testOutput(t *testing.T, lovelace int) lcommon.TransactionOutput {
	t.Helper()
	utxo, err := parseAdditionalUtxoEntry(json.RawMessage(fmt.Sprintf(
		`{"transaction":{"id":%q},"index":0,"address":%q,`+
			`"value":{"ada":{"lovelace":%d}}}`,
		testInputTxID, testAddress, lovelace,
	)))
	require.NoError(t, err)
	return utxo.Output
}

func TestSubmitTransactionReturnsTransactionID(t *testing.T) {
	t.Parallel()
	pool := &stubMempool{}
	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(testTxHex))

	require.Nil(t, got.Error)
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	tx, err := gledger.NewConwayTransactionFromCbor(txCbor)
	require.NoError(t, err)
	assert.JSONEq(t,
		fmt.Sprintf(`{"transaction":{"id":%q}}`, tx.Hash().String()),
		string(got.Result))
	assert.Equal(t, uint(gledger.TxTypeConway), pool.txType)
	assert.Equal(t, txCbor, pool.txBytes)
}

func TestSubmitTransactionAcceptsTag24WrappedCbor(t *testing.T) {
	t.Parallel()
	pool := &stubMempool{}
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	require.Less(t, len(txCbor), 1<<16)
	// #6.24 followed by a byte string header with a two-byte length.
	wrapped := append([]byte{
		0xd8, 0x18, 0x59, byte(len(txCbor) >> 8), byte(len(txCbor)),
	}, txCbor...)

	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(hex.EncodeToString(wrapped)))

	require.Nil(t, got.Error)
	assert.Equal(t, txCbor, pool.txBytes)
}

// The expected messages are official Ogmios v7.0.0's replies to the same
// params. Ogmios decodes params before routing, so a rejection is an Invalid
// Request naming no method.
func TestTransactionParamsRejectedAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	cases := []struct{ params, message string }{
		{"", `field \"params\" not found`},
		{`null`, "Error in $.params: parsing KeyMap failed, expected " +
			"Object, but encountered Null"},
		{`[1]`, "Error in $.params: parsing KeyMap failed, expected " +
			"Object, but encountered Array"},
		{`"x"`, "Error in $.params: parsing KeyMap failed, expected " +
			"Object, but encountered String"},
		{`{}`, `field \"transaction\" not found`},
		{`{"transaction":null}`, `field \"transaction\" not found`},
		{`{"transaction":"abc"}`, "parsing CBOR failed, expected Object, " +
			"but encountered String"},
		{`{"transaction":{}}`, `field \"cbor\" not found`},
		{`{"transaction":{"cbor":7}}`, "parsing Transaction failed, " +
			"expected String, but encountered Number"},
		{`{"transaction":{"cbor":null}}`, "parsing Transaction failed, " +
			"expected String, but encountered Null"},
		{`{"transaction":{"cbor":"zz"}}`,
			"failed to decode base16-encoded payload"},
		{`{"transaction":{"cbor":"abc"}}`,
			"failed to decode base16-encoded payload"},
	}
	for _, method := range []string{"submitTransaction", "evaluateTransaction"} {
		for _, c := range cases {
			pool := &stubMempool{}
			got := dispatchRaw(t, &txSubmission{mempool: pool}, method, c.params)
			require.JSONEq(t,
				`{"jsonrpc":"2.0","error":{"code":-32600,"message":`+
					`"Invalid request: `+c.message+`."},"id":1}`,
				got, "%s %s", method, c.params)
			assert.Zero(t, pool.calls)
		}
	}
}

func TestEvaluateTransactionRejectsANonArrayAdditionalUtxoAsOgmiosDoes(
	t *testing.T,
) {
	t.Parallel()
	got := dispatchRaw(t, &txSubmission{}, "evaluateTransaction",
		`{"transaction":{"cbor":"00"},"additionalUtxo":"x"}`)
	require.JSONEq(t,
		`{"jsonrpc":"2.0","error":{"code":-32600,"message":"Invalid `+
			`request: parsing [] failed, expected Array, but encountered `+
			`String."},"id":1}`,
		got)
}

// Ogmios keeps its own messages for a malformed additionalUtxo entry; Dingo's
// differ, but the reply has Ogmios's shape.
func TestEvaluateTransactionRejectsAMalformedAdditionalUtxoEntryAsAnInvalidRequest(
	t *testing.T,
) {
	t.Parallel()
	got := dispatchRaw(t, &txSubmission{}, "evaluateTransaction",
		`{"transaction":{"cbor":"00"},"additionalUtxo":[{}]}`)
	var reply map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(got), &reply))
	require.NotContains(t, reply, "method")
	require.Contains(t, string(reply["error"]), `"code":-32600`)
	require.Contains(t, string(reply["error"]), "Invalid request: ")
}

// Ogmios reads empty CBOR as a transaction and fails to decode it in every
// era, rather than as a malformed payload.
func TestSubmitTransactionDecodesEmptyCBORAsOgmiosDoes(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"submitTransaction", "evaluateTransaction"} {
		pool := &stubMempool{}
		got := call(t, &txSubmission{mempool: pool}, method, txParams(""))
		require.NotNil(t, got.Error, method)
		assert.Equal(t, -32602, got.Error.Code, method)
		assert.Contains(t, got.Error.Message,
			"It looks like the given transaction wasn't well-formed", method)
		var perEra map[string]string
		require.NoError(t, json.Unmarshal(got.Error.Data, &perEra), method)
		assert.ElementsMatch(t,
			[]string{"conway", "babbage", "alonzo", "dijkstra"},
			keys(perEra), method)
		assert.Zero(t, pool.calls, method)
	}
}

// dispatchRaw sends params verbatim, or no params field when params is empty,
// and returns the wire reply.
func dispatchRaw(t *testing.T, txs *txSubmission, method, params string) string {
	t.Helper()
	body := `{"jsonrpc":"2.0","method":"` + method + `","id":1`
	if params != "" {
		body += `,"params":` + params
	}
	wire, _ := newSessionFactory(txs, nil, nil, nil, nil)().
		dispatch(t.Context(), []byte(body+"}"))
	return string(wire)
}

func TestSubmitTransactionReportsDeserialisationFailurePerEra(t *testing.T) {
	t.Parallel()
	pool := &stubMempool{}
	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams("8400"))

	require.NotNil(t, got.Error)
	assert.Equal(t, -32602, got.Error.Code)
	var perEra map[string]string
	require.NoError(t, json.Unmarshal(got.Error.Data, &perEra))
	assert.ElementsMatch(t,
		[]string{"conway", "babbage", "alonzo", "dijkstra"},
		keys(perEra))
	assert.Zero(t, pool.calls)
}

func keys[V any](m map[string]V) []string {
	ret := make([]string, 0, len(m))
	for k := range m {
		ret = append(ret, k)
	}
	return ret
}

func TestSubmitTransactionEncodesLedgerRejection(t *testing.T) {
	t.Parallel()
	low := testInput(t, testInputTxID, 1)
	high := testInput(t, testCollateralTxID, 0)
	missingWitness := func(hash byte) error {
		return lcommon.MissingScriptWitnessesError{
			ScriptHash: lcommon.NewBlake2b224(
				[]byte{
					hash, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14,
					15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28,
				},
			),
		}
	}
	tests := []struct {
		name string
		err  error
		code int
		data string
	}{
		{
			name: "unknown inputs sorted as a ledger set",
			err: fmt.Errorf("validate: %w", shelley.BadInputsUtxoError{
				Inputs: []lcommon.TransactionInput{high, low},
			}),
			code: 3117,
			data: fmt.Sprintf(`{"unknownOutputReferences":[`+
				`{"transaction":{"id":%q},"index":1},`+
				`{"transaction":{"id":%q},"index":0}]}`,
				testInputTxID, testCollateralTxID),
		},
		{
			name: "inputs the ledger could not resolve",
			err: fmt.Errorf("TX failed validation: %w", errors.Join(
				lcommon.ReferenceInputResolutionError{
					Input: high, Err: ledger.ErrUtxoAlreadyConsumed,
				},
				lcommon.InputResolutionError{
					Input: low, Err: database.ErrUtxoNotFound,
				},
				lcommon.InputResolutionError{
					Input: low, Err: database.ErrUtxoNotFound,
				},
			)),
			code: 3117,
			data: fmt.Sprintf(`{"unknownOutputReferences":[`+
				`{"transaction":{"id":%q},"index":1},`+
				`{"transaction":{"id":%q},"index":0}]}`,
				testInputTxID, testCollateralTxID),
		},
		{
			name: "lowest priority failure wins",
			err: errors.Join(
				shelley.FeeTooSmallUtxoError{
					Provided: big.NewInt(1), Min: big.NewInt(2),
				},
				shelley.BadInputsUtxoError{
					Inputs: []lcommon.TransactionInput{low},
				},
			),
			code: 3117,
			data: fmt.Sprintf(`{"unknownOutputReferences":[`+
				`{"transaction":{"id":%q},"index":1}]}`, testInputTxID),
		},
		{
			name: "failures of one rule merge",
			err:  errors.Join(missingWitness(1), missingWitness(9)),
			code: 3102,
			data: `{"missingScripts":[` +
				`"0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c",` +
				`"0902030405060708090a0b0c0d0e0f101112131415161718191a1b1c"]}`,
		},
		{
			name: "unrecognised rule keeps its text",
			err:  fmt.Errorf("validate: %w", errors.New("rule failed")),
			code: 3997,
			data: `{"error":"rule failed"}`,
		},
		{
			name: "full mempool",
			err:  &mempool.MempoolFullError{},
			code: 3997,
			data: fmt.Sprintf(`{"error":%q}`,
				(&mempool.MempoolFullError{}).Error()),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := call(t, &txSubmission{mempool: &stubMempool{err: test.err}},
				"submitTransaction", txParams(testTxHex))
			require.NotNil(t, got.Error)
			assert.Equal(t, test.code, got.Error.Code)
			assert.Equal(t, submitFailureMessages[test.code],
				got.Error.Message)
			assert.JSONEq(t, test.data, string(got.Error.Data))
		})
	}
}

// From Dijkstra the MEMPOOL rule reports a transaction whose inputs are all
// spent as its own failure, which Ogmios answers with 3173 and no data. Before
// Dijkstra the ledger reports it as a mempool failure string, answered 3997.
// The ledger's era decides, not the transaction's: a Dijkstra ledger accepts a
// transaction that decodes as Conway.
func TestSubmitTransactionReportsAllInputsSpentPerEra(t *testing.T) {
	t.Parallel()
	spent := fmt.Errorf("validate: %w", &eras.AllInputsSpentError{})
	submit := func(t *testing.T, era uint) (int, string, json.RawMessage) {
		t.Helper()
		got := call(t, &txSubmission{
			mempool: &stubMempool{err: spent},
			ledger:  &stubLedger{era: era},
		}, "submitTransaction", txParams(testTxHex))
		require.NotNil(t, got.Error)
		return got.Error.Code, got.Error.Message, got.Error.Data
	}
	t.Run("dijkstra", func(t *testing.T) {
		t.Parallel()
		code, message, data := submit(t, dijkstra.EraIdDijkstra)
		assert.Equal(t, 3173, code)
		assert.Equal(t, "All inputs of the transaction are already spent. "+
			"This usually means that the transaction has already been "+
			"included in the ledger, so there's no need to submit it again.",
			message)
		assert.Empty(t, data)
	})
	t.Run("conway", func(t *testing.T) {
		t.Parallel()
		code, _, data := submit(t, conway.EraIdConway)
		assert.Equal(t, 3997, code)
		assert.JSONEq(t, fmt.Sprintf(`{"error":%q}`, eras.AllInputsSpentMessage),
			string(data))
	})
}

func TestSubmitTransactionReportsEraMismatch(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("translate transaction: %w", &gledger.EraMismatch{
		OtherEra:  gledger.EraInfo{Index: 7, Name: "Dijkstra"},
		LedgerEra: gledger.EraInfo{Index: 6, Name: "Conway"},
	})
	got := call(t, &txSubmission{mempool: &stubMempool{err: err}},
		"submitTransaction", txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, eraMismatchCode, got.Error.Code)
	assert.JSONEq(t, `{"ledgerEra":"conway","queryEra":"dijkstra"}`,
		string(got.Error.Data))
}

func TestSubmitTransactionNoVerdictIsInternalError(t *testing.T) {
	t.Parallel()
	for _, err := range []error{
		mempool.ErrMempoolStopped,
		fmt.Errorf("admit: %w", mempool.ErrPendingStateMoved),
		fmt.Errorf("resolve: %w", database.ErrUtxoCborUnavailable),
		context.Canceled,
		fmt.Errorf("validate: %w", conway.CommitteeStateUnavailableError{}),
	} {
		got := call(t, &txSubmission{mempool: &stubMempool{err: err}},
			"submitTransaction", txParams(testTxHex))
		require.NotNil(t, got.Error, err)
		assert.Equal(t, -32603, got.Error.Code, err)
	}
}

func TestEvaluateTransactionOrdersBudgetsByPurposeThenIndex(t *testing.T) {
	t.Parallel()
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{
			{units: map[lcommon.RedeemerKey]lcommon.ExUnits{
				{Tag: lcommon.RedeemerTagMint, Index: 0}: {
					Memory: 3,
					Steps:  4,
				},
				{Tag: lcommon.RedeemerTagSpend, Index: 1}: {
					Memory: 5,
					Steps:  6,
				},
				{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
					Memory: 1,
					Steps:  2,
				},
				{Tag: lcommon.RedeemerTagCert, Index: 0}: {
					Memory: 7,
					Steps:  8,
				},
			}},
		},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		txParams(testTxHex))

	require.Nil(t, got.Error)
	assert.JSONEq(t, `[
		{"validator":{"purpose":"spend","index":0},"budget":{"memory":1,"cpu":2}},
		{"validator":{"purpose":"spend","index":1},"budget":{"memory":5,"cpu":6}},
		{"validator":{"purpose":"mint","index":0},"budget":{"memory":3,"cpu":4}},
		{"validator":{"purpose":"publish","index":0},"budget":{"memory":7,"cpu":8}}
	]`, string(got.Result))
}

func TestEvaluateTransactionReportsScriptFailures(t *testing.T) {
	t.Parallel()
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{{err: fmt.Errorf("evaluate: %w",
			&eras.RedeemerEvaluationError{Failures: []eras.RedeemerFailure{
				{
					Key: lcommon.RedeemerKey{Tag: lcommon.RedeemerTagMint},
					Err: eras.ErrRedeemerScriptMissing,
				},
				{
					Key: lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend},
					Err: errors.New("script returned false"),
				},
			}})}},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, codeScriptExecutionFailure, got.Error.Code)
	assert.JSONEq(t, fmt.Sprintf(`[
		{"validator":{"purpose":"spend","index":0},"error":{"code":3012,
		 "message":%q,
		 "data":{"validationError":"script returned false","traces":[]}}},
		{"validator":{"purpose":"mint","index":0},"error":{"code":3011,
		 "message":%q,
		 "data":{"missingScripts":[{"purpose":"mint","index":0}]}}}
	]`, messageValidationFailure, messageMissingScript),
		string(got.Error.Data))
}

func TestEvaluateTransactionBeforeConwayIsNodeTipTooOld(t *testing.T) {
	t.Parallel()
	ledgerStub := &stubLedger{era: uint(gledger.TxTypeBabbage)}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, codeNodeTipTooOld, got.Error.Code)
	assert.JSONEq(t,
		`{"currentNodeEra":"babbage","minimumRequiredEra":"alonzo"}`,
		string(got.Error.Data))
	assert.Empty(t, ledgerStub.supplied)
}

func additionalUtxoParams(lovelace int) map[string]any {
	params := txParams(testTxHex)
	params["additionalUtxo"] = []any{map[string]any{
		"transaction": map[string]any{"id": testInputTxID},
		"index":       1,
		"address":     testAddress,
		"value": map[string]any{
			"ada": map[string]any{"lovelace": lovelace},
		},
	}}
	return params
}

func TestEvaluateTransactionAcceptsAdditionalUtxoEqualToLedger(t *testing.T) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{
			{err: &ledger.AdditionalUtxoOverlapError{
				Inputs: []lcommon.TransactionInput{input},
			}},
			{units: map[lcommon.RedeemerKey]lcommon.ExUnits{}},
		},
		outputs: map[string]lcommon.TransactionOutput{
			input.String(): testOutput(t, 42),
		},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		additionalUtxoParams(42))

	require.Nil(t, got.Error)
	assert.JSONEq(t, `[]`, string(got.Result))
	require.Len(t, ledgerStub.supplied, 2)
	assert.Len(t, ledgerStub.supplied[0], 1)
	assert.Empty(t, ledgerStub.supplied[1])
}

func TestEvaluateTransactionRefusesAdditionalUtxoDifferingFromLedger(
	t *testing.T,
) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{{err: &ledger.AdditionalUtxoOverlapError{
			Inputs: []lcommon.TransactionInput{input},
		}}},
		outputs: map[string]lcommon.TransactionOutput{
			input.String(): testOutput(t, 41),
		},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		additionalUtxoParams(42))

	require.NotNil(t, got.Error)
	assert.Equal(t, codeOverlappingAdditionalUtxo, got.Error.Code)
	assert.JSONEq(t, fmt.Sprintf(`{"overlappingOutputReferences":[`+
		`{"transaction":{"id":%q},"index":1}]}`, testInputTxID),
		string(got.Error.Data))
	assert.Len(t, ledgerStub.supplied, 1)
}

func TestEvaluateTransactionResolvesInputsFromMempool(t *testing.T) {
	t.Parallel()
	collateral := testInput(t, testCollateralTxID, 0)
	pool := &stubMempool{pending: map[string]lcommon.TransactionOutput{
		collateral.String(): testOutput(t, 5_000_000),
	}}
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{
			{units: map[lcommon.RedeemerKey]lcommon.ExUnits{}},
		},
	}
	got := call(t, &txSubmission{mempool: pool, ledger: ledgerStub},
		"evaluateTransaction", additionalUtxoParams(42))

	require.Nil(t, got.Error)
	require.Len(t, ledgerStub.supplied, 1)
	var refs []string
	for _, utxo := range ledgerStub.supplied[0] {
		refs = append(refs, utxo.Id.String())
	}
	assert.Equal(t, []string{
		testInput(t, testInputTxID, 1).String(),
		collateral.String(),
	}, refs)
	assert.Zero(t, pool.calls)
}

// cardano-ledger's evaluator finds a redeemer's script among the scripts the
// transaction needs, which hold only spent inputs it resolves to a script
// address. A spending redeemer on any other input is extraneous, whether its
// input is the one evaluation reported missing or not.
func TestEvaluateTransactionReportsSpendOnUnknownInputAsExtraneous(t *testing.T) {
	t.Parallel()
	spent := testInput(t, testInputTxID, 1)
	collateral := testInput(t, testCollateralTxID, 0)
	for name, reported := range map[string]lcommon.TransactionInput{
		"own input reported":   spent,
		"other input reported": collateral,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ledgerStub := &stubLedger{
				era: uint(gledger.TxTypeConway),
				evaluations: []evaluation{{err: fmt.Errorf("evaluate: %w",
					lcommon.InputResolutionError{
						Input: reported, Err: database.ErrUtxoNotFound,
					})}},
			}
			got := call(t, &txSubmission{ledger: ledgerStub},
				"evaluateTransaction", txParams(testTxHex))

			require.NotNil(t, got.Error)
			assert.Equal(t, codeScriptExecutionFailure, got.Error.Code)
			assert.JSONEq(t, fmt.Sprintf(`[{"validator":{"purpose":"spend","index":0},
				"error":{"code":3110,"message":%q,"data":{"extraneousRedeemers":[
				{"purpose":"spend","index":0}]}}}]`,
				submitFailureMessages[3110]),
				string(got.Error.Data))
		})
	}
}

// A spending redeemer whose input resolves to a script address has its
// script, so another missing input fails it while building its context.
func TestEvaluateTransactionReportsContextFailureForResolvedScriptInput(
	t *testing.T,
) {
	t.Parallel()
	spent := testInput(t, testInputTxID, 1)
	collateral := testInput(t, testCollateralTxID, 0)
	scriptAddr := addressString(t, append([]byte{0x70}, bytes.Repeat([]byte{0x42}, 28)...))
	locked, err := parseAdditionalUtxoEntry(json.RawMessage(fmt.Sprintf(
		`{"transaction":{"id":%q},"index":1,"address":%q,`+
			`"value":{"ada":{"lovelace":5000000}}}`,
		testInputTxID, scriptAddr)))
	require.NoError(t, err)
	ledgerStub := &stubLedger{
		era:     uint(gledger.TxTypeConway),
		outputs: map[string]lcommon.TransactionOutput{spent.String(): locked.Output},
		evaluations: []evaluation{{err: fmt.Errorf("evaluate: %w",
			lcommon.InputResolutionError{
				Input: collateral, Err: database.ErrUtxoNotFound,
			})}},
	}
	got := call(t, &txSubmission{ledger: ledgerStub},
		"evaluateTransaction", txParams(testTxHex))

	require.NotNil(t, got.Error)
	var items []struct {
		Error struct {
			Code int `json:"code"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(got.Error.Data, &items))
	require.Len(t, items, 1)
	assert.Equal(t, unableToCreateScriptContextCode, items[0].Error.Code)
}

func TestParseAdditionalUtxoBuildsOutput(t *testing.T) {
	t.Parallel()
	policy := "3542acb3a64d80c29302260d62c3b87a742ad14abf855ebc6733081e"
	utxos, err := parseAdditionalUtxo(json.RawMessage(fmt.Sprintf(`[{
		"transaction":{"id":%q},"index":7,"address":%q,
		"value":{"ada":{"lovelace":18446744073709551615},
		         %q:{"":42,"706174617465":12345678901234567890}},
		"datum":"d87980",
		"script":{"language":"native","json":{"clause":"some","atLeast":1,
		  "from":[{"clause":"after","slot":10},{"clause":"before","slot":20}]}}
	}]`, testInputTxID, testAddress, policy)))
	require.NoError(t, err)
	require.Len(t, utxos, 1)

	assert.Equal(t, testInput(t, testInputTxID, 7).String(),
		utxos[0].Id.String())
	encoded, err := encodeTransactionOutput(utxos[0].Output)
	require.NoError(t, err)
	wire, err := json.Marshal(encoded)
	require.NoError(t, err)
	assert.JSONEq(t, fmt.Sprintf(`{"address":%q,
		"value":{"ada":{"lovelace":18446744073709551615},
		         %q:{"":42,"706174617465":12345678901234567890}},
		"datum":"d87980",
		"script":{"language":"native","cbor":"8303018282040a820514",
		  "json":{"clause":"some","atLeast":1,
		  "from":[{"clause":"after","slot":10},{"clause":"before","slot":20}]}}
	}`, testAddress, policy), string(wire))
}

func testHash28(first byte) lcommon.Blake2b224 {
	raw := make([]byte, lcommon.Blake2b224Size)
	raw[0] = first
	return lcommon.NewBlake2b224(raw)
}

func testRewardAccount(t *testing.T, first byte) lcommon.Address {
	t.Helper()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeNoneKey, lcommon.AddressNetworkTestnet, nil,
		testHash28(first).Bytes(),
	)
	require.NoError(t, err)
	return addr
}

func TestSubmitTransactionEncodesCertificateAndGovernanceRejections(
	t *testing.T,
) {
	t.Parallel()
	keyCred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: testHash28(1),
	}
	scriptCred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeScriptHash,
		Credential: testHash28(2),
	}
	account := testRewardAccount(t, 3)
	other := testRewardAccount(t, 4)
	action := lcommon.GovActionId{GovActionIdx: 2}
	action.TransactionId[0] = 0xab
	pool := testHash28(5)
	tests := []struct {
		name string
		err  error
		code int
		data string
	}{
		{
			name: "credential kind is reported",
			err: conway.StakeCredentialAlreadyRegisteredError{
				Credential: scriptCred,
			},
			code: 3145,
			data: fmt.Sprintf(`{"knownCredential":%q,"from":"script"}`,
				scriptCred.Credential),
		},
		{
			name: "registered DRep",
			err:  conway.DRepAlreadyRegisteredError{Credential: keyCred},
			code: 3152,
			data: fmt.Sprintf(`{"knownDelegateRepresentative":`+
				`{"type":"registered","id":%q,"from":"verificationKey"}}`,
				keyCred.Credential),
		},
		{
			name: "withdrawal amounts merge by account",
			err: errors.Join(
				shelley.IncorrectWithdrawalAmountError{
					RewardAddress: account, Balance: 7,
				},
				shelley.IncorrectWithdrawalAmountError{
					RewardAddress: other, Balance: 9,
				},
			),
			code: 3141,
			data: fmt.Sprintf(`{"incompleteWithdrawals":{`+
				`%q:{"ada":{"lovelace":7}},%q:{"ada":{"lovelace":9}}}}`,
				account, other),
		},
		{
			name: "DRep deposit reports both amounts",
			err: conway.CertificateDepositIncorrectError{
				CertificateType: lcommon.CertificateTypeRegistrationDrep,
				Supplied:        1, Expected: 2,
			},
			code: 3151,
			data: `{"providedDeposit":{"ada":{"lovelace":1}},` +
				`"expectedDeposit":{"ada":{"lovelace":2}}}`,
		},
		{
			name: "stake deposit is a protocol parameters failure",
			err: conway.CertificateDepositIncorrectError{
				CertificateType: lcommon.CertificateTypeRegistration,
				Supplied:        1, Expected: 2,
			},
			code: 3139,
			data: `null`,
		},
		{
			name: "stake pool vote outside its remit",
			err: conway.StakePoolVotingRestrictionError{
				VoterId: pool, ActionId: action,
			},
			code: 3137,
			data: fmt.Sprintf(`{"unauthorizedVotes":[{`+
				`"proposal":{"transaction":{"id":%q},"index":2},`+
				`"voter":{"role":"stakePoolOperator","id":%q}}]}`,
				hex.EncodeToString(action.TransactionId[:]),
				lcommon.PoolId(pool)),
		},
		{
			name: "return account names its credential",
			err: conway.ProposalReturnAccountDoesNotExistError{
				Address: account,
			},
			code: 3146,
			data: fmt.Sprintf(
				`{"unknownCredential":%q,"from":"verificationKey"}`,
				testHash28(3),
			),
		},
		{
			name: "committee voter absent from the transaction keeps its text",
			err: conway.CCVotingRestrictionError{
				VoterId: testHash28(6), ActionId: action, Restriction: "x",
			},
			code: 3997,
			data: fmt.Sprintf(`{"error":%q}`, conway.CCVotingRestrictionError{
				VoterId: testHash28(6), ActionId: action, Restriction: "x",
			}.Error()),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := call(t, &txSubmission{mempool: &stubMempool{err: test.err}},
				"submitTransaction", txParams(testTxHex))
			require.NotNil(t, got.Error)
			assert.Equal(t, test.code, got.Error.Code)
			assert.Equal(t, submitFailureMessages[test.code],
				got.Error.Message)
			if test.data == "null" {
				assert.Empty(t, got.Error.Data)
				return
			}
			assert.JSONEq(t, test.data, string(got.Error.Data))
		})
	}
}

func TestSubmitTransactionResolvesSpentOutputs(t *testing.T) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	collateral := testInput(t, testCollateralTxID, 0)
	withDatumHash, err := parseAdditionalUtxoEntry(json.RawMessage(fmt.Sprintf(
		`{"transaction":{"id":%q},"index":1,"address":%q,`+
			`"value":{"ada":{"lovelace":5}},"datumHash":%q}`,
		testInputTxID, testAddress, testCollateralTxID,
	)))
	require.NoError(t, err)
	policy := "3542acb3a64d80c29302260d62c3b87a742ad14abf855ebc6733081e"
	withAsset, err := parseAdditionalUtxoEntry(json.RawMessage(fmt.Sprintf(
		`{"transaction":{"id":%q},"index":0,"address":%q,`+
			`"value":{"ada":{"lovelace":8000000},%q:{"":3}}}`,
		testCollateralTxID, testAddress, policy,
	)))
	require.NoError(t, err)
	tests := []struct {
		name    string
		err     error
		outputs map[string]lcommon.TransactionOutput
		code    int
		data    string
	}{
		{
			name: "missing datum names the output's datum hash",
			err: lcommon.MissingDatumForSpendingScriptError{
				ScriptHash: testHash28(1), Input: input,
			},
			outputs: map[string]lcommon.TransactionOutput{
				input.String(): withDatumHash.Output,
			},
			code: 3111,
			data: fmt.Sprintf(`{"missingDatums":[%q]}`, testCollateralTxID),
		},
		{
			name: "output without a datum is unspendable",
			err: lcommon.MissingDatumForSpendingScriptError{
				ScriptHash: testHash28(1), Input: input,
			},
			outputs: map[string]lcommon.TransactionOutput{
				input.String(): testOutput(t, 5),
			},
			code: 3114,
			data: fmt.Sprintf(`{"orphanScriptInputs":[`+
				`{"transaction":{"id":%q},"index":1}]}`, testInputTxID),
		},
		{
			// The test transaction returns 7,000,000 lovelace of its
			// collateral and no assets.
			name: "non-ADA collateral reports the collateral balance",
			err:  alonzo.CollateralContainsNonAdaError{Provided: 1000000},
			outputs: map[string]lcommon.TransactionOutput{
				collateral.String(): withAsset.Output,
			},
			code: 3133,
			data: fmt.Sprintf(`{"unsuitableCollateralValue":`+
				`{"ada":{"lovelace":1000000},%q:{"":3}}}`, policy),
		},
		{
			name: "missing spend redeemer names its input",
			err: lcommon.MissingRedeemerForScriptError{
				RedeemerKey: lcommon.RedeemerKey{
					Tag: lcommon.RedeemerTagSpend, Index: 0,
				},
			},
			code: 3109,
			data: fmt.Sprintf(`{"missingRedeemers":[{"purpose":"spend",`+
				`"outputReference":{"transaction":{"id":%q},"index":1}}]}`,
				testInputTxID),
		},
		{
			name: "unresolvable input keeps the ledger's text",
			err: lcommon.MissingDatumForSpendingScriptError{
				ScriptHash: testHash28(1), Input: input,
			},
			code: 3997,
			data: fmt.Sprintf(`{"error":%q}`,
				lcommon.MissingDatumForSpendingScriptError{
					ScriptHash: testHash28(1), Input: input,
				}.Error()),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := call(t, &txSubmission{
				mempool: &stubMempool{err: test.err},
				ledger:  &stubLedger{outputs: test.outputs},
			}, "submitTransaction", txParams(testTxHex))
			require.NotNil(t, got.Error)
			assert.Equal(t, test.code, got.Error.Code)
			assert.JSONEq(t, test.data, string(got.Error.Data))
		})
	}
}

func TestSubmitTransactionListsEveryInvalidSignature(t *testing.T) {
	t.Parallel()
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	// The witness signature (a 64-byte string) follows its 32-byte key;
	// flipping its last byte leaves the body, and so the transaction id,
	// unchanged.
	vkey := "25fcacade3fffc096b53bdaf4c7d012bded303c9edbee686d24b372dae60aa1b"
	keyAt := strings.Index(testTxHex, "5820"+vkey+"5840")
	require.GreaterOrEqual(t, keyAt, 0)
	sigEnd := (keyAt+len("5820"+vkey+"5840"))/2 + 64 - 1
	txCbor[sigEnd] ^= 0xff
	rejection := lcommon.NewValidationError(
		lcommon.ValidationErrorTypeTransaction, "invalid vkey signature",
		nil, errors.New("signature verification failed"),
	)

	got := call(t, &txSubmission{mempool: &stubMempool{err: rejection}},
		"submitTransaction", txParams(hex.EncodeToString(txCbor)))

	require.NotNil(t, got.Error)
	assert.Equal(t, 3100, got.Error.Code)
	assert.JSONEq(t, fmt.Sprintf(`{"invalidSignatories":[%q]}`, vkey),
		string(got.Error.Data))
}

// blockingMempool holds admission until the request is cancelled, as a
// validation slot wait or a slow ledger read does.
type blockingMempool struct {
	stubMempool
	entered chan context.Context
}

func (m *blockingMempool) AddTransaction(
	ctx context.Context,
	_ uint,
	_ []byte,
) error {
	m.entered <- ctx
	<-ctx.Done()
	return ctx.Err()
}

type blockingLedger struct {
	stubLedger
	entered chan context.Context
}

func (l *blockingLedger) EvaluateTxWithUtxosContext(
	ctx context.Context,
	_ lcommon.Transaction,
	_ []lcommon.Utxo,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	l.entered <- ctx
	<-ctx.Done()
	return 0, lcommon.ExUnits{}, nil, ctx.Err()
}

// TestCancelledRequestStopsAdmissionAndEvaluation pins that both methods run
// their node work under the request's context, so the cancellation a
// disconnect or shutdown delivers reaches the mempool and the evaluator, and
// that the interrupted call answers an internal error rather than a verdict.
func TestCancelledRequestStopsAdmissionAndEvaluation(t *testing.T) {
	t.Parallel()
	pool := &blockingMempool{entered: make(chan context.Context, 1)}
	ledgerStub := &blockingLedger{
		stubLedger: stubLedger{era: uint(gledger.TxTypeConway)},
		entered:    make(chan context.Context, 1),
	}
	txs := &txSubmission{mempool: pool, ledger: ledgerStub}
	for _, test := range []struct {
		method  string
		entered chan context.Context
	}{
		{"submitTransaction", pool.entered},
		{"evaluateTransaction", ledgerStub.entered},
	} {
		body, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0", "method": test.method,
			"params": txParams(testTxHex), "id": 1,
		})
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan []byte, 1)
		go func() {
			wire, _ := newSessionFactory(txs, nil, nil, nil, nil)().dispatch(ctx, body)
			done <- wire
		}()
		var nodeCtx context.Context
		select {
		case nodeCtx = <-test.entered:
		case <-time.After(testutil.AsyncWait):
			t.Fatalf("%s never reached the node", test.method)
		}
		cancel()
		select {
		case <-nodeCtx.Done():
		case <-time.After(testutil.AsyncWait):
			t.Fatalf("%s node work outlived the request", test.method)
		}
		var wire []byte
		select {
		case wire = <-done:
		case <-time.After(testutil.AsyncWait):
			t.Fatalf("%s did not return after cancellation", test.method)
		}
		var got response
		require.NoError(t, json.Unmarshal(wire, &got))
		require.NotNil(t, got.Error, test.method)
		assert.Equal(t, -32603, got.Error.Code, test.method)
		assert.Nil(t, got.Result, test.method)
	}
}

func TestSubmitTransactionRejectsDataAfterTag24Wrapper(t *testing.T) {
	t.Parallel()
	pool := &stubMempool{}
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	wrapped := append([]byte{
		0xd8, 0x18, 0x59, byte(len(txCbor) >> 8), byte(len(txCbor)),
	}, txCbor...)
	wrapped = append(wrapped, 0x00)

	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(hex.EncodeToString(wrapped)))

	require.NotNil(t, got.Error)
	assert.Equal(t, -32602, got.Error.Code)
	assert.Zero(t, pool.calls)
}

func TestSubmitTransactionEncodesPointerInCollateralReturn(t *testing.T) {
	t.Parallel()
	tx, _, _, err := decodeTransaction(mustHex(t, testTxHex))
	require.NoError(t, err)
	output, err := encodeTransactionOutput(tx.CollateralReturn())
	require.NoError(t, err)
	want, err := json.Marshal(map[string]any{"output": output})
	require.NoError(t, err)

	got := call(t, &txSubmission{mempool: &stubMempool{
		err: fmt.Errorf("validate: %w", &lcommon.PtrPresentInCollateralReturn{}),
	}}, "submitTransaction", txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, 3169, got.Error.Code)
	assert.JSONEq(t, string(want), string(got.Error.Data))
}

func TestInvalidPreviousProposalsNamesOnlyAnUnambiguousPurpose(t *testing.T) {
	t.Parallel()
	proposal := func(action lcommon.GovAction) conway.ConwayProposalProcedure {
		return conway.ConwayProposalProcedure{
			PPGovAction: conway.ConwayGovAction{Action: action},
		}
	}
	root := lcommon.GovActionId{GovActionIdx: 3}
	oneChain := &conway.ConwayTransaction{Body: conway.ConwayTransactionBody{
		TxProposalProcedures: []conway.ConwayProposalProcedure{
			proposal(&lcommon.NoConfidenceGovAction{}),
		},
	}}
	twoChains := &conway.ConwayTransaction{Body: conway.ConwayTransactionBody{
		TxProposalProcedures: []conway.ConwayProposalProcedure{
			proposal(&lcommon.NoConfidenceGovAction{}),
			proposal(&lcommon.NewConstitutionGovAction{}),
		},
	}}

	items := invalidPreviousProposals(oneChain, root)
	require.Len(t, items, 1)
	assert.Equal(t, "constitutionalCommittee",
		items[0].(map[string]any)["type"])
	assert.Nil(t, invalidPreviousProposals(twoChains, root))
}

func TestSubmitTransactionLedgerViewStorageFaultIsInternalError(t *testing.T) {
	t.Parallel()
	err := fmt.Errorf("TX failed validation: %w: %w",
		ledger.ErrLedgerViewStorageFault, errors.New("decode output"))
	got := call(t, &txSubmission{mempool: &stubMempool{err: err}},
		"submitTransaction", txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, -32603, got.Error.Code)
}

func TestEvaluateTransactionOverlapLookupFailureIsInternalError(t *testing.T) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{{err: &ledger.AdditionalUtxoOverlapError{
			Inputs: []lcommon.TransactionInput{input},
		}}},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		additionalUtxoParams(42))

	require.NotNil(t, got.Error)
	assert.Equal(t, -32603, got.Error.Code)
}

func TestEvaluateTransactionUsesLastDuplicateAdditionalUtxo(t *testing.T) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{
			{err: &ledger.AdditionalUtxoOverlapError{
				Inputs: []lcommon.TransactionInput{input},
			}},
			{units: map[lcommon.RedeemerKey]lcommon.ExUnits{}},
		},
		outputs: map[string]lcommon.TransactionOutput{
			input.String(): testOutput(t, 42),
		},
	}
	params := additionalUtxoParams(42)
	entries := params["additionalUtxo"].([]any)
	second := maps.Clone(entries[0].(map[string]any))
	second["value"] = map[string]any{"ada": map[string]any{"lovelace": 41}}
	params["additionalUtxo"] = append(entries, second)

	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		params)

	require.NotNil(t, got.Error)
	assert.Equal(t, codeOverlappingAdditionalUtxo, got.Error.Code)
	require.Len(t, ledgerStub.supplied, 1)
	assert.Len(t, ledgerStub.supplied[0], 1)
}

func TestParseAdditionalUtxoRejectsQuotedNumbers(t *testing.T) {
	t.Parallel()
	policy := "3542acb3a64d80c29302260d62c3b87a742ad14abf855ebc6733081e"
	for name, entry := range map[string]string{
		"index": fmt.Sprintf(`{"transaction":{"id":%q},"index":"7",`+
			`"address":%q,"value":{"ada":{"lovelace":1}}}`,
			testInputTxID, testAddress),
		"lovelace": fmt.Sprintf(`{"transaction":{"id":%q},"index":7,`+
			`"address":%q,"value":{"ada":{"lovelace":"1"}}}`,
			testInputTxID, testAddress),
		"asset quantity": fmt.Sprintf(`{"transaction":{"id":%q},"index":7,`+
			`"address":%q,"value":{"ada":{"lovelace":1},%q:{"":"2"}}}`,
			testInputTxID, testAddress, policy),
	} {
		_, err := parseAdditionalUtxo(json.RawMessage("[" + entry + "]"))
		assert.Error(t, err, name)
	}
}

func TestEvaluateTransactionReportsUnsupportedEra(t *testing.T) {
	t.Parallel()
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{{err: fmt.Errorf("evaluate: %w",
			&gledger.EraMismatch{
				OtherEra:  gledger.EraInfo{Index: 7, Name: "Dijkstra"},
				LedgerEra: gledger.EraInfo{Index: 6, Name: "Conway"},
			})}},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.Equal(t, codeUnsupportedEra, got.Error.Code)
	assert.JSONEq(t, `{"unsupportedEra":"dijkstra"}`, string(got.Error.Data))
}

// A key-locked input needs no script, so cardano-ledger reports its spending
// redeemer as extraneous.
func TestEvaluateTransactionReportsRedeemerOnKeyLockedInput(t *testing.T) {
	t.Parallel()
	input := testInput(t, testInputTxID, 1)
	ledgerStub := &stubLedger{
		era: uint(gledger.TxTypeConway),
		evaluations: []evaluation{{err: &eras.RedeemerEvaluationError{
			Failures: []eras.RedeemerFailure{{
				Key: lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend},
				Err: eras.RedeemerInputNotScriptLockedError{Input: input},
			}},
		}}},
	}
	got := call(t, &txSubmission{ledger: ledgerStub}, "evaluateTransaction",
		txParams(testTxHex))

	require.NotNil(t, got.Error)
	assert.JSONEq(t, fmt.Sprintf(`[{"validator":{"purpose":"spend","index":0},
		"error":{"code":3110,"message":%q,"data":{"extraneousRedeemers":[
		{"purpose":"spend","index":0}]}}}]`,
		submitFailureMessages[3110]),
		string(got.Error.Data))
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	ret, err := hex.DecodeString(s)
	require.NoError(t, err)
	return ret
}

// sizeCheckingMempool applies a MaxTxSize to submitted bytes as the node's
// mempool does, recording the bytes it measured.
type sizeCheckingMempool struct {
	stubMempool
	maxSize uint
	checked [][]byte
}

func (m *sizeCheckingMempool) CheckSubmittedTxSize(txBytes []byte) error {
	m.checked = append(m.checked, txBytes)
	if uint(len(txBytes)) <= m.maxSize {
		return nil
	}
	return fmt.Errorf("validate transaction: %w", shelley.MaxTxSizeUtxoError{
		TxSize:    uint(len(txBytes)),
		MaxTxSize: m.maxSize,
	})
}

func TestSubmitTransactionRefusesAnOversizedTransactionBeforeDecoding(
	t *testing.T,
) {
	t.Parallel()
	// Bytes no era decoder accepts: a decode would answer -32602, so the
	// size refusal shows the size was checked first.
	oversized := hex.EncodeToString(bytes.Repeat([]byte{0xff}, 200))
	pool := &sizeCheckingMempool{maxSize: 100}
	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(oversized))

	require.NotNil(t, got.Error)
	assert.Equal(t, 3119, got.Error.Code)
	assert.JSONEq(t,
		`{"measuredTransactionSize":{"bytes":200},"maximumTransactionSize":{"bytes":100}}`,
		string(got.Error.Data))
	assert.Zero(t, pool.calls, "an oversized transaction reached the mempool")
}

func TestSubmitTransactionMeasuresTheTransactionInsideTag24(t *testing.T) {
	t.Parallel()
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	wrapped := append([]byte{
		0xd8, 0x18, 0x59, byte(len(txCbor) >> 8), byte(len(txCbor)),
	}, txCbor...)
	// The limit admits the transaction but not its wrapper, which the
	// ledger never sees.
	pool := &sizeCheckingMempool{maxSize: uint(len(txCbor))}
	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(hex.EncodeToString(wrapped)))

	require.Nil(t, got.Error)
	assert.Equal(t, [][]byte{txCbor}, pool.checked)
	assert.Equal(t, 1, pool.calls)
	assert.Equal(t, txCbor, pool.txBytes)
}

func TestSubmitTransactionOpensOnlyOneTag24Wrapper(t *testing.T) {
	t.Parallel()
	txCbor, err := hex.DecodeString(testTxHex)
	require.NoError(t, err)
	wrap := func(inner []byte) []byte {
		return append([]byte{
			0xd8, 0x18, 0x59, byte(len(inner) >> 8), byte(len(inner)),
		}, inner...)
	}
	pool := &sizeCheckingMempool{maxSize: 1 << 16}
	got := call(t, &txSubmission{mempool: pool}, "submitTransaction",
		txParams(hex.EncodeToString(wrap(wrap(txCbor)))))

	require.NotNil(t, got.Error)
	assert.Equal(t, -32602, got.Error.Code)
	assert.Zero(t, pool.calls)
}
