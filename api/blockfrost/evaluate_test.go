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
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rawEvaluateTxCbor stands in for a serialized transaction. Like every real
// one it starts with a CBOR array header, which is what keeps a raw body
// distinguishable from its base16/base64 encodings.
var rawEvaluateTxCbor = []byte{0x84, 0xa0, 0x00, 0xff}

func evaluateTestNode() *mockNode {
	return &mockNode{
		transactionEvaluation: TransactionEvaluationResponse{
			"spend:0": {Memory: 1700, Steps: 476468},
			"mint:0":  {Memory: 42, Steps: 99},
		},
	}
}

func postEvaluate(
	t *testing.T,
	node *mockNode,
	target string,
	contentType string,
	body string,
) *httptest.ResponseRecorder {
	t.Helper()
	b := newTestBlockfrost(node)
	req := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	w := httptest.NewRecorder()
	b.handler().ServeHTTP(w, req)
	return w
}

// requireEvaluationEnvelope decodes the Ogmios-format response Blockfrost
// clients read execution units from.
func requireEvaluationEnvelope(
	t *testing.T,
	w *httptest.ResponseRecorder,
) evaluationEnvelope {
	t.Helper()
	var got evaluationEnvelope
	require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
	return got
}

// evaluationEnvelope is the success form of TransactionEvaluationEnvelope as
// a client decodes it.
type evaluationEnvelope struct {
	Type        string                      `json:"type"`
	ServiceName string                      `json:"servicename"`
	MethodName  string                      `json:"methodname"`
	Result      TransactionEvaluationResult `json:"result"`
	Reflection  ogmiosReflection            `json:"reflection"`
}

// TestHandleTransactionEvaluateReturnsOgmiosEnvelope pins the response shape
// off-chain SDKs parse: they read result.EvaluationResult, not a bare map.
func TestHandleTransactionEvaluateReturnsOgmiosEnvelope(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusOK, w.Code)
	got := requireEvaluationEnvelope(t, w)
	assert.Equal(t, "jsonwsp/response", got.Type)
	assert.Equal(t, "ogmios", got.ServiceName)
	assert.Equal(t, "EvaluateTx", got.MethodName)
	assert.Equal(t, TransactionEvaluationResponse{
		"spend:0": {Memory: 1700, Steps: 476468},
		"mint:0":  {Memory: 42, Steps: 99},
	}, got.Result.EvaluationResult)
	// Blockfrost clients match the response to their request by it.
	assert.NotEmpty(t, got.Reflection.ID)
}

// TestHandleTransactionEvaluateAcceptsEncodedPayloads covers the encodings
// Blockfrost documents for this endpoint (base16 and base64) alongside the raw
// CBOR bytes Dingo accepted first. Each must reach the ledger as the same
// transaction.
func TestHandleTransactionEvaluateAcceptsEncodedPayloads(t *testing.T) {
	t.Parallel()

	for name, body := range map[string]string{
		"base16": hex.EncodeToString(rawEvaluateTxCbor),
		"base16 upper": strings.ToUpper(
			hex.EncodeToString(rawEvaluateTxCbor),
		),
		"base64":   base64.StdEncoding.EncodeToString(rawEvaluateTxCbor),
		"raw cbor": string(rawEvaluateTxCbor),
	} {
		t.Run(name, func(t *testing.T) {
			node := evaluateTestNode()
			w := postEvaluate(
				t,
				node,
				"/api/v0/utils/txs/evaluate",
				"application/cbor",
				body,
			)

			assert.Equal(t, http.StatusOK, w.Code)
			assert.Equal(t, rawEvaluateTxCbor, node.transactionEvaluateCbor)
		})
	}
}

// An undecodable transaction is the client fault Ogmios returns, relayed by
// Blockfrost with status 200, on both endpoints.
func TestHandleTransactionEvaluateInvalidTransactionIsClientFault(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct{ target, contentType, body string }{
		{
			"/api/v0/utils/txs/evaluate",
			"application/cbor",
			hex.EncodeToString(rawEvaluateTxCbor),
		},
		{
			"/api/v0/utils/txs/evaluate/utxos",
			"application/json",
			`{"cbor":"` + hex.EncodeToString(rawEvaluateTxCbor) + `"}`,
		},
	} {
		node := &mockNode{transactionEvaluationErr: fmt.Errorf(
			"%w: unknown transaction type",
			ErrInvalidTransaction,
		)}
		w := postEvaluate(t, node, tc.target, tc.contentType, tc.body)

		assert.Equal(t, http.StatusOK, w.Code, tc.target)
		var got ogmiosFault
		require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
		assert.Equal(t, "jsonwsp/fault", got.Type, tc.target)
		assert.Equal(t, "client", got.Fault.Code, tc.target)
		assert.True(t, strings.HasPrefix(
			got.Fault.String,
			"Invalid request: Deserialisation failure while decoding "+
				"serialised transaction. CBOR failed with error: ",
		), got.Fault.String)
		assert.NotEmpty(t, got.Reflection.ID, tc.target)
	}
}

// TestHandleTransactionEvaluateUndecodablePayloadIsClientFault covers a body
// that is text but neither base16 nor base64, here an odd-length hex string.
// Ogmios refuses it before reading any CBOR, with its own fault message.
func TestHandleTransactionEvaluateUndecodablePayloadIsClientFault(
	t *testing.T,
) {
	t.Parallel()

	for _, tc := range []struct{ target, contentType, body string }{
		{
			"/api/v0/utils/txs/evaluate",
			"application/cbor",
			hex.EncodeToString(rawEvaluateTxCbor)[1:],
		},
		{
			"/api/v0/utils/txs/evaluate/utxos",
			"application/json",
			`{"cbor":"` + hex.EncodeToString(rawEvaluateTxCbor)[1:] + `"}`,
		},
		{
			// Base64 wrapped across lines is neither raw CBOR nor an
			// encoding Ogmios decodes.
			"/api/v0/utils/txs/evaluate",
			"application/cbor",
			"hKAA\n/w==",
		},
	} {
		node := evaluateTestNode()
		w := postEvaluate(t, node, tc.target, tc.contentType, tc.body)

		assert.Equal(t, http.StatusOK, w.Code, tc.target)
		var got ogmiosFault
		require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
		assert.Equal(t, "jsonwsp/fault", got.Type, tc.target)
		assert.Equal(t, "client", got.Fault.Code, tc.target)
		assert.Equal(
			t,
			"Invalid request: failed to decode payload from base64 or base16.",
			got.Fault.String,
			tc.target,
		)
		assert.NotEmpty(t, got.Reflection.ID, tc.target)
		assert.Nil(t, node.transactionEvaluateCbor, tc.target)
	}
}

func TestHandleTransactionEvaluateIncompatibleEra(t *testing.T) {
	t.Parallel()

	node := &mockNode{
		transactionEvaluationErr: &IncompatibleEraError{Era: "Mary"},
	}
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusOK, w.Code)
	var got map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
	assert.Equal(t, "jsonwsp/response", got["type"])
	assert.Equal(
		t,
		map[string]any{
			"EvaluationFailure": map[string]any{"IncompatibleEra": "Mary"},
		},
		got["result"],
	)
}

// An additionalUtxoSet entry the ledger also holds is reported as Ogmios
// reports it, naming the overlapping inputs.
func TestHandleTransactionEvaluateAdditionalUtxoOverlap(t *testing.T) {
	t.Parallel()

	input, err := mockledger.NewSimpleTransactionInput(
		mustDecodeHex(t, suppliedTxID),
		2,
	)
	require.NoError(t, err)
	node := &mockNode{
		transactionEvaluationErr: fmt.Errorf(
			"%w: %w",
			ErrTransactionEvaluation,
			&ledger.AdditionalUtxoOverlapError{
				Inputs: []lcommon.TransactionInput{input},
			},
		),
	}
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusOK, w.Code)
	var got map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
	assert.Equal(
		t,
		map[string]any{
			"EvaluationFailure": map[string]any{
				"AdditionalUtxoOverlap": []any{
					map[string]any{"txId": suppliedTxID, "index": float64(2)},
				},
			},
		},
		got["result"],
	)
}

func TestHandleTransactionEvaluateRequiresCBOR(t *testing.T) {
	t.Parallel()

	w := postEvaluate(
		t,
		&mockNode{},
		"/api/v0/utils/txs/evaluate",
		"application/json",
		"{}",
	)

	assert.Equal(t, http.StatusUnsupportedMediaType, w.Code)
}

func TestHandleTransactionEvaluateRejectsEmptyBody(t *testing.T) {
	t.Parallel()

	w := postEvaluate(
		t,
		&mockNode{},
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		"",
	)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

// TestHandleTransactionEvaluateRejectsOtherOgmiosVersion keeps the endpoint
// from answering a caller that asked for a response format it does not serve.
func TestHandleTransactionEvaluateRejectsOtherOgmiosVersion(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate?version=6",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Nil(t, node.transactionEvaluateCbor)
}

func TestHandleTransactionEvaluateAcceptsDefaultOgmiosVersion(t *testing.T) {
	t.Parallel()

	w := postEvaluate(
		t,
		evaluateTestNode(),
		"/api/v0/utils/txs/evaluate?version=5",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusOK, w.Code)
}

// TestHandleTransactionEvaluateUtxos covers the JSON form of the endpoint,
// which is the one MeshJS's Blockfrost provider calls.
func TestHandleTransactionEvaluateUtxos(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	body, err := json.Marshal(map[string]any{
		"cbor":              hex.EncodeToString(rawEvaluateTxCbor),
		"additionalUtxoSet": []any{},
	})
	require.NoError(t, err)
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate/utxos",
		"application/json",
		string(body),
	)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, rawEvaluateTxCbor, node.transactionEvaluateCbor)
	got := requireEvaluationEnvelope(t, w)
	assert.Equal(t, TransactionEvaluationResponse{
		"spend:0": {Memory: 1700, Steps: 476468},
		"mint:0":  {Memory: 42, Steps: 99},
	}, got.Result.EvaluationResult)
}

// TestHandleTransactionEvaluateUtxosRejectsMalformedAdditionalUtxoSet refuses
// an entry that names no UTxO rather than evaluating without it.
func TestHandleTransactionEvaluateUtxosRejectsMalformedAdditionalUtxoSet(
	t *testing.T,
) {
	t.Parallel()

	node := evaluateTestNode()
	body, err := json.Marshal(map[string]any{
		"cbor": hex.EncodeToString(rawEvaluateTxCbor),
		"additionalUtxoSet": []any{
			[]any{
				map[string]any{"txId": "00", "index": 0},
				map[string]any{
					"address": "addr_test1",
					"value":   map[string]any{"coins": 1000000},
				},
			},
		},
	})
	require.NoError(t, err)
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate/utxos",
		"application/json",
		string(body),
	)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Nil(t, node.transactionEvaluateCbor)
	var got ErrorResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
	assert.Contains(t, got.Message, "invalid additionalUtxoSet entry 0")
}

func TestHandleTransactionEvaluateUtxosRequiresJSON(t *testing.T) {
	t.Parallel()

	w := postEvaluate(
		t,
		&mockNode{},
		"/api/v0/utils/txs/evaluate/utxos",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusUnsupportedMediaType, w.Code)
}

func TestHandleTransactionEvaluateUtxosRejectsInvalidBody(t *testing.T) {
	t.Parallel()

	w := postEvaluate(
		t,
		&mockNode{},
		"/api/v0/utils/txs/evaluate/utxos",
		"application/json",
		"not json",
	)

	assert.Equal(t, http.StatusBadRequest, w.Code)
}

func TestHandleTransactionEvaluateUtxosRejectsEmptyCbor(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate/utxos",
		"application/json",
		`{"cbor":""}`,
	)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Nil(t, node.transactionEvaluateCbor)
}

func TestDecodeTransactionPayload(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		payload []byte
		want    []byte
		wantErr bool
	}{
		"base16": {
			payload: []byte(hex.EncodeToString(rawEvaluateTxCbor)),
			want:    rawEvaluateTxCbor,
		},
		"base16 surrounded by whitespace": {
			payload: []byte(
				"\n" + hex.EncodeToString(rawEvaluateTxCbor) + "\n",
			),
			want: rawEvaluateTxCbor,
		},
		"base64": {
			payload: []byte(
				base64.StdEncoding.EncodeToString(rawEvaluateTxCbor),
			),
			want: rawEvaluateTxCbor,
		},
		"raw cbor": {
			payload: rawEvaluateTxCbor,
			want:    rawEvaluateTxCbor,
		},
		"empty": {
			payload: []byte("   "),
			wantErr: true,
		},
		// Ogmios decodes base16 or padded standard base64 and nothing else,
		// so an odd-length hex string is not read as unpadded base64.
		"odd-length base16": {
			payload: []byte(hex.EncodeToString(rawEvaluateTxCbor)[1:]),
			wantErr: true,
		},
		"unpadded base64": {
			payload: []byte(
				base64.RawStdEncoding.EncodeToString(rawEvaluateTxCbor),
			),
			wantErr: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := decodeTransactionPayload(tc.payload)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestHandleTransactionSubmitRejectedIsNotReportedAsMalformed covers a
// transaction the mempool declines. Both that and a genuinely undecodable body
// used to be wrapped in ErrInvalidTransaction, so a well-formed transaction
// rejected for, say, a script data hash mismatch came back as
// "Invalid transaction CBOR." with nothing logged. That sends the caller to
// inspect their serialization instead of the rejection, which is the one thing
// the response could have told them.
func TestHandleTransactionSubmitRejectedIsNotReportedAsMalformed(t *testing.T) {
	t.Parallel()

	b := newTestBlockfrost(&mockNode{
		transactionSubmitErr: fmt.Errorf(
			"%w: validate transaction: script data hash mismatch",
			ErrTransactionRejected,
		),
	})
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v0/tx/submit",
		strings.NewReader("\x84\x00"),
	)
	req.Header.Set("Content-Type", "application/cbor")
	w := httptest.NewRecorder()
	b.handleTransactionSubmit(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var resp ErrorResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.Equal(t, "Bad Request", resp.Error)
	assert.NotEqual(
		t,
		"Invalid transaction CBOR.",
		resp.Message,
		"a rejected transaction is not malformed CBOR",
	)
	assert.Equal(
		t,
		"Transaction rejected: validate transaction: script data hash mismatch",
		resp.Message,
		"the rejection reason is what the caller needs",
	)
}

// TestHandleTransactionSubmitStillReportsMalformedCbor pins the other side of
// that split: a body that genuinely cannot be decoded keeps its message.
func TestHandleTransactionSubmitStillReportsMalformedCbor(t *testing.T) {
	t.Parallel()

	b := newTestBlockfrost(&mockNode{
		transactionSubmitErr: fmt.Errorf(
			"%w: determine transaction type",
			ErrInvalidTransaction,
		),
	})
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v0/tx/submit",
		strings.NewReader("\x84\x00"),
	)
	req.Header.Set("Content-Type", "application/cbor")
	w := httptest.NewRecorder()
	b.handleTransactionSubmit(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var resp ErrorResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.Equal(t, "Invalid transaction CBOR.", resp.Message)
}

// TestHandleTransactionEvaluateFailureIsNotReportedAsMalformed is the same
// split on the evaluation endpoints: a transaction that decoded but could not
// be evaluated is not malformed CBOR.
func TestHandleTransactionEvaluateFailureIsNotReportedAsMalformed(
	t *testing.T,
) {
	t.Parallel()

	node := evaluateTestNode()
	node.transactionEvaluationErr = fmt.Errorf(
		"%w: resolve inputs",
		ErrTransactionEvaluation,
	)
	b := newTestBlockfrost(node)
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v0/utils/txs/evaluate",
		strings.NewReader("\x84\x00"),
	)
	req.Header.Set("Content-Type", "application/cbor")
	w := httptest.NewRecorder()
	b.handleTransactionEvaluate(w, req)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	var resp ErrorResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.Equal(t, "Transaction could not be evaluated.", resp.Message)
}

func TestHandleTransactionEvaluatePropagatesCancellation(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequest(
		http.MethodPost,
		"/api/v0/utils/txs/evaluate",
		strings.NewReader(hex.EncodeToString(rawEvaluateTxCbor)),
	).WithContext(ctx)
	req.Header.Set("Content-Type", "application/cbor")
	w := httptest.NewRecorder()

	newTestBlockfrost(node).handleTransactionEvaluate(w, req)

	require.ErrorIs(t, node.transactionEvaluationCtx.Err(), context.Canceled)
}

// stubEvaluator stands in for the ledger at the evaluation boundary, so a
// single EvaluateTx result can be classified in isolation.
type stubEvaluator struct {
	exUnits map[lcommon.RedeemerKey]lcommon.ExUnits
	err     error
	calls   int
}

func (s *stubEvaluator) EvaluateTxWithUtxosContext(
	_ context.Context,
	tx lcommon.Transaction,
	_ []lcommon.Utxo,
) (
	uint64,
	lcommon.ExUnits,
	map[lcommon.RedeemerKey]lcommon.ExUnits,
	error,
) {
	s.calls++
	return 0, lcommon.ExUnits{}, s.exUnits, s.err
}

// TestTransactionEvaluateStorageFailureIsNotAnEvaluationFailure pins that a
// node that cannot read its own UTxO set does not report the caller's
// transaction as unevaluable. Labelled ErrTransactionEvaluation it answers
// 400, which tells the caller to change a transaction that was never
// evaluated and hides the outage from anything deciding whether to retry.
func TestTransactionEvaluateStorageFailureIsNotAnEvaluationFailure(
	t *testing.T,
) {
	t.Parallel()

	for name, cause := range map[string]error{
		"blob store unavailable": dbtypes.ErrBlobStoreUnavailable,
		"utxo cbor unavailable":  database.ErrUtxoCborUnavailable,
	} {
		t.Run(name, func(t *testing.T) {
			evaluator := &stubEvaluator{
				err: fmt.Errorf(
					"TX abcd failed evaluation: %w",
					cause,
				),
			}
			adapter := &NodeAdapter{evaluator: evaluator}

			result, err := adapter.TransactionEvaluate(
				t.Context(),
				submitTestTxCbor(t),
				nil,
			)

			require.Error(t, err)
			assert.Nil(t, result)
			assert.Equal(t, 1, evaluator.calls)
			assert.ErrorIs(t, err, ErrLedgerUnavailable)
			assert.NotErrorIs(
				t,
				err,
				ErrTransactionEvaluation,
				"the transaction was never evaluated",
			)
			assert.ErrorIs(t, err, cause, "the cause is preserved")
		})
	}
}

// TestTransactionEvaluateScriptFailureStaysAnEvaluationFailure is the control
// for that split. Without it, mapping every EvaluateTx error to
// ErrLedgerUnavailable would satisfy the test above.
func TestTransactionEvaluateScriptFailureStaysAnEvaluationFailure(
	t *testing.T,
) {
	t.Parallel()

	evalErr := errors.New(
		"TX abcd failed evaluation: the machine terminated part way " +
			"through evaluation due to overspending the budget",
	)
	evaluator := &stubEvaluator{err: evalErr}
	adapter := &NodeAdapter{evaluator: evaluator}

	_, err := adapter.TransactionEvaluate(
		t.Context(),
		submitTestTxCbor(t),
		nil,
	)

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrTransactionEvaluation)
	assert.NotErrorIs(t, err, ErrLedgerUnavailable)
	assert.ErrorIs(t, err, evalErr)
}

// noRedeemerTxHex is a signed Preprod transaction with a key witness and no
// redeemers, whose only input was spent long ago.
const noRedeemerTxHex = "84a30081825820389bc06c9b8eda712cadc1270a514ab09509" +
	"67b111762607d997ae028710842100018182581d6046d780de12fec8eeca251b2fa4aab9" +
	"e6fef7f1ef99852634bf5f53681a10191482021a000296fda100818258205262608aaba5" +
	"3fba74f6d4e49e6b2556a1d2f6f74942d6f58034001a4dd4c9e058401708716e93b0a17e" +
	"d269c3170d43e42a1953bd2498626505538da6bc317a77db1f1486f261776cb69d2d089b" +
	"43a0267b1a66506d835f09122a37eb67a42f290ef5f6"

func inputResolutionFailure(t *testing.T) error {
	t.Helper()
	input, err := mockledger.NewSimpleTransactionInput(
		mustDecodeHex(t, suppliedTxID),
		0,
	)
	require.NoError(t, err)
	return fmt.Errorf(
		"TX abcd failed evaluation: %w",
		lcommon.InputResolutionError{
			Input: input,
			Err:   database.ErrUtxoNotFound,
		},
	)
}

// TestTransactionEvaluateWithoutRedeemersIgnoresUnknownInputs pins Ogmios'
// answer for a transaction with nothing to evaluate: an empty result, even
// when its inputs are unknown, since only a redeemer's script reads them.
func TestTransactionEvaluateWithoutRedeemersIgnoresUnknownInputs(
	t *testing.T,
) {
	t.Parallel()

	evaluator := &stubEvaluator{err: inputResolutionFailure(t)}
	adapter := &NodeAdapter{evaluator: evaluator}

	result, err := adapter.TransactionEvaluate(
		t.Context(),
		mustDecodeHex(t, noRedeemerTxHex),
		nil,
	)

	require.NoError(t, err)
	assert.Equal(t, TransactionEvaluationResponse{}, result)
}

// TestTransactionEvaluateWithRedeemersReportsUnknownInputs is the control:
// a redeemer's input that cannot be resolved still fails the evaluation.
func TestTransactionEvaluateWithRedeemersReportsUnknownInputs(t *testing.T) {
	t.Parallel()

	evaluator := &stubEvaluator{err: inputResolutionFailure(t)}
	adapter := &NodeAdapter{evaluator: evaluator}

	_, err := adapter.TransactionEvaluate(
		t.Context(),
		submitTestTxCbor(t),
		nil,
	)

	require.ErrorIs(t, err, ErrTransactionEvaluation)
}

// TestTransactionEvaluateWithoutRedeemersKeepsStorageFailures keeps the
// empty answer from hiding a node that cannot read its own UTxO set.
func TestTransactionEvaluateWithoutRedeemersKeepsStorageFailures(
	t *testing.T,
) {
	t.Parallel()

	evaluator := &stubEvaluator{err: fmt.Errorf(
		"TX abcd failed evaluation: %w",
		database.ErrUtxoCborUnavailable,
	)}
	adapter := &NodeAdapter{evaluator: evaluator}

	_, err := adapter.TransactionEvaluate(
		t.Context(),
		mustDecodeHex(t, noRedeemerTxHex),
		nil,
	)

	require.ErrorIs(t, err, ErrLedgerUnavailable)
}

// TestTransactionEvaluateReturnsExecutionUnits pins that the classification
// does not swallow the success path, and that the evaluator seam is the one
// the execution units come from.
func TestTransactionEvaluateReturnsExecutionUnits(t *testing.T) {
	t.Parallel()

	evaluator := &stubEvaluator{
		exUnits: map[lcommon.RedeemerKey]lcommon.ExUnits{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
				Memory: 1700,
				Steps:  476468,
			},
		},
	}
	adapter := &NodeAdapter{evaluator: evaluator}

	result, err := adapter.TransactionEvaluate(
		t.Context(),
		submitTestTxCbor(t),
		nil,
	)

	require.NoError(t, err)
	assert.Equal(t, 1, evaluator.calls)
	assert.Equal(t, TransactionEvaluationResponse{
		"spend:0": {Memory: 1700, Steps: 476468},
	}, result)
}

// TestTransactionEvaluateWithoutEvaluatorIsUnavailable covers the adapter
// built without a ledger, the evaluation counterpart of the nil submitter.
func TestTransactionEvaluateWithoutEvaluatorIsUnavailable(t *testing.T) {
	t.Parallel()

	adapter := &NodeAdapter{}

	_, err := adapter.TransactionEvaluate(
		t.Context(),
		submitTestTxCbor(t),
		nil,
	)

	require.ErrorIs(t, err, ErrLedgerUnavailable)
}

// TestNewNodeAdapterWiresEvaluator pins that the production constructor fills
// the seam, so the branch above is not reachable from a real node.
func TestNewNodeAdapterWiresEvaluator(t *testing.T) {
	t.Parallel()

	adapter, _, _ := newDBBackedAdapter(t)

	assert.NotNil(t, adapter.evaluator)
}

// TestHandleTransactionEvaluateStorageFailureReturns503 carries the
// classification through the HTTP layer.
func TestHandleTransactionEvaluateStorageFailureReturns503(t *testing.T) {
	t.Parallel()

	node := evaluateTestNode()
	node.transactionEvaluationErr = fmt.Errorf(
		"%w: %w",
		ErrLedgerUnavailable,
		dbtypes.ErrBlobStoreUnavailable,
	)
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	var resp ErrorResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&resp))
	assert.Equal(t, "Service Unavailable", resp.Error)
	assert.Equal(t, "ledger state unavailable", resp.Message)
}

func TestTransactionEvaluateOverloadIsReportedAsOverload(t *testing.T) {
	t.Parallel()

	adapter := &NodeAdapter{
		evaluator: &stubEvaluator{err: ledger.ErrEvaluationBusy},
	}

	_, err := adapter.TransactionEvaluate(
		t.Context(),
		submitTestTxCbor(t),
		nil,
	)

	require.ErrorIs(t, err, ErrEvaluationOverloaded)
	assert.NotErrorIs(t, err, ErrTransactionEvaluation)
}

func TestHandleTransactionEvaluateOverloadReturns503(t *testing.T) {
	t.Parallel()

	node := &mockNode{transactionEvaluationErr: ErrEvaluationOverloaded}
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
}

// TestTransactionEvaluateWithoutRedeemersReportsUnreadableInputs keeps the
// empty answer to inputs that are missing: a resolution failure whose cause
// is not a missing or spent UTxO may be a storage fault and is reported.
func TestTransactionEvaluateWithoutRedeemersReportsUnreadableInputs(
	t *testing.T,
) {
	t.Parallel()

	input, err := mockledger.NewSimpleTransactionInput(
		mustDecodeHex(t, suppliedTxID),
		0,
	)
	require.NoError(t, err)
	evaluator := &stubEvaluator{err: fmt.Errorf(
		"TX abcd failed evaluation: %w",
		lcommon.InputResolutionError{
			Input: input,
			Err:   errors.New("disk I/O error"),
		},
	)}
	adapter := &NodeAdapter{evaluator: evaluator}

	_, err = adapter.TransactionEvaluate(
		t.Context(),
		mustDecodeHex(t, noRedeemerTxHex),
		nil,
	)

	require.ErrorIs(t, err, ErrTransactionEvaluation)
}

// subTransactionRedeemers wraps a transaction without redeemers of its own
// with a sub-transaction witness set that has them, as a Dijkstra
// transaction carries them.
type subTransactionRedeemers struct {
	lcommon.Transaction
	sub lcommon.TransactionWitnessSet
}

func (s subTransactionRedeemers) SubTransactionWitnessSets() []lcommon.TransactionWitnessSet {
	return []lcommon.TransactionWitnessSet{s.sub}
}

func TestHasRedeemersReadsSubTransactionWitnessSets(t *testing.T) {
	t.Parallel()

	decode := func(raw []byte) lcommon.Transaction {
		txType, err := gledger.DetermineTransactionType(raw)
		require.NoError(t, err)
		tx, err := gledger.NewTransactionFromCbor(txType, raw)
		require.NoError(t, err)
		return tx
	}
	outer := decode(mustDecodeHex(t, noRedeemerTxHex))
	withRedeemers := decode(submitTestTxCbor(t))
	require.False(t, hasRedeemers(outer))
	require.True(t, hasRedeemers(withRedeemers))

	require.True(t, hasRedeemers(subTransactionRedeemers{
		Transaction: outer,
		sub:         withRedeemers.Witnesses(),
	}))
}

// A transaction whose scripts fail is reported as Ogmios v5 reports it, which
// Blockfrost relays with a 200: an EvaluationFailure naming each failed
// redeemer by purpose and index. Clients tell a refusing validator from any
// other evaluation problem by this result alone.
func TestHandleTransactionEvaluateScriptFailures(t *testing.T) {
	t.Parallel()

	node := &mockNode{
		transactionEvaluationErr: fmt.Errorf(
			"%w: %w",
			ErrTransactionEvaluation,
			&eras.RedeemerEvaluationError{
				Failures: []eras.RedeemerFailure{
					{
						Key: lcommon.RedeemerKey{
							Tag:   lcommon.RedeemerTagMint,
							Index: 1,
						},
						Err: eras.ErrRedeemerScriptMissing,
					},
					{
						Key: lcommon.RedeemerKey{
							Tag:   lcommon.RedeemerTagSpend,
							Index: 0,
						},
						Err: errors.New("validator crashed / exited prematurely"),
					},
				},
			},
		),
	}
	w := postEvaluate(
		t,
		node,
		"/api/v0/utils/txs/evaluate",
		"application/cbor",
		hex.EncodeToString(rawEvaluateTxCbor),
	)

	assert.Equal(t, http.StatusOK, w.Code)
	var got map[string]any
	require.NoError(t, json.NewDecoder(w.Body).Decode(&got))
	assert.Equal(t, "jsonwsp/response", got["type"])
	assert.Equal(
		t,
		map[string]any{
			"EvaluationFailure": map[string]any{
				"ScriptFailures": map[string]any{
					"spend:0": []any{
						map[string]any{
							"validatorFailed": map[string]any{
								"error":  "validator crashed / exited prematurely",
								"traces": []any{},
							},
						},
					},
					"mint:1": []any{
						map[string]any{
							"missingRequiredScripts": map[string]any{
								"missing":  []any{"mint:1"},
								"resolved": map[string]any{},
							},
						},
					},
				},
			},
		},
		got["result"],
	)
}

// The other per-redeemer failures keep their Ogmios v5 names, and a script
// context that cannot be built replaces the per-redeemer report, as Ogmios
// gives it no redeemer to name.
func TestScriptFailuresNameEachFailureKind(t *testing.T) {
	t.Parallel()

	input, err := mockledger.NewSimpleTransactionInput(
		mustDecodeHex(t, suppliedTxID),
		3,
	)
	require.NoError(t, err)
	spend := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 2}
	cert := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagCert, Index: 0}
	encode := func(e *eras.RedeemerEvaluationError) map[string]any {
		raw, err := json.Marshal(scriptFailures(e))
		require.NoError(t, err)
		var out map[string]any
		require.NoError(t, json.Unmarshal(raw, &out))
		return out
	}

	assert.Equal(
		t,
		map[string]any{
			"ScriptFailures": map[string]any{
				"spend:2": []any{map[string]any{
					"nonScriptInputReferencedByRedeemer": map[string]any{
						"txId":  suppliedTxID,
						"index": float64(3),
					},
				}},
				"cert:0": []any{map[string]any{
					"extraRedeemers": []any{"cert:0"},
				}},
			},
		},
		encode(&eras.RedeemerEvaluationError{
			Failures: []eras.RedeemerFailure{
				{
					Key: spend,
					Err: eras.RedeemerInputNotScriptLockedError{Input: input},
				},
				{
					Key: cert,
					Err: script.UnmatchedRedeemerError{RedeemerKey: cert},
				},
			},
		}),
	)

	assert.Equal(
		t,
		map[string]any{
			"CannotCreateEvaluationContext": map[string]any{
				"reason": "failed to construct script context: bad interval",
			},
		},
		encode(&eras.RedeemerEvaluationError{
			Failures: []eras.RedeemerFailure{
				{Key: cert, Err: script.UnmatchedRedeemerError{RedeemerKey: cert}},
				{
					Key: spend,
					Err: lcommon.ScriptContextConstructionError{
						Err: errors.New("bad interval"),
					},
				},
			},
		}),
	)
}
