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
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/google/uuid"
)

const (
	// ogmiosEvaluateVersion is the Ogmios major version whose response
	// format these endpoints serve. Blockfrost defaults its `version` query
	// parameter to the same value.
	ogmiosEvaluateVersion = "5"
)

// errEmptyTransactionPayload reports an evaluation request that carried no
// transaction.
var errEmptyTransactionPayload = errors.New("empty transaction payload")

// errUndecodableTransactionPayload reports a text payload that is neither
// base16 nor base64.
var errUndecodableTransactionPayload = errors.New(
	"transaction payload is neither base16 nor base64",
)

// transactionEvaluateUtxosRequest is the JSON body of
// POST /api/v0/utils/txs/evaluate/utxos.
type transactionEvaluateUtxosRequest struct {
	Cbor              string            `json:"cbor"`
	AdditionalUtxoSet []json.RawMessage `json:"additionalUtxoSet"`
}

// TransactionEvaluationEnvelope is the response body both evaluation
// endpoints return: the Ogmios v5 EvaluateTx response that Blockfrost passes
// through verbatim. Off-chain SDKs read the execution units from
// result.EvaluationResult, so the envelope is part of the wire contract
// rather than decoration.
type TransactionEvaluationEnvelope struct {
	Type        string           `json:"type"`
	Version     string           `json:"version"`
	ServiceName string           `json:"servicename"`
	MethodName  string           `json:"methodname"`
	Result      any              `json:"result"`
	Reflection  ogmiosReflection `json:"reflection"`
}

// TransactionEvaluationResult holds the execution units of a successful
// evaluation under the key Ogmios uses for them.
type TransactionEvaluationResult struct {
	EvaluationResult TransactionEvaluationResponse `json:"EvaluationResult"`
}

// transactionEvaluationFailure is the result of an evaluation Ogmios refuses,
// keyed by the kind of failure.
type transactionEvaluationFailure struct {
	EvaluationFailure map[string]any `json:"EvaluationFailure"`
}

// ogmiosReflection is the reflection object attached to each response,
// holding a new identifier per response.
type ogmiosReflection struct {
	ID string `json:"id"`
}

// ogmiosFault is the Ogmios v5 response to a request it cannot process.
// Blockfrost relays it with status 200, as Ogmios answers it.
type ogmiosFault struct {
	Type        string           `json:"type"`
	Version     string           `json:"version"`
	ServiceName string           `json:"servicename"`
	Fault       ogmiosFaultBody  `json:"fault"`
	Reflection  ogmiosReflection `json:"reflection"`
}

type ogmiosFaultBody struct {
	Code   string `json:"code"`
	String string `json:"string"`
}

func newOgmiosReflection() ogmiosReflection {
	return ogmiosReflection{ID: uuid.NewString()}
}

// newTransactionEvaluationEnvelope wraps an evaluation result in the Ogmios
// v5 response envelope.
func newTransactionEvaluationEnvelope(
	result any,
) TransactionEvaluationEnvelope {
	return TransactionEvaluationEnvelope{
		Type:        "jsonwsp/response",
		Version:     "1.0",
		ServiceName: "ogmios",
		MethodName:  "EvaluateTx",
		Result:      result,
		Reflection:  newOgmiosReflection(),
	}
}

// newPayloadDecodeFault is the client fault Ogmios returns for a payload it
// cannot decode from base16 or base64.
func newPayloadDecodeFault() ogmiosFault {
	return ogmiosFault{
		Type:        "jsonwsp/fault",
		Version:     "1.0",
		ServiceName: "ogmios",
		Fault: ogmiosFaultBody{
			Code: "client",
			String: "Invalid request: failed to decode payload from " +
				"base64 or base16.",
		},
		Reflection: newOgmiosReflection(),
	}
}

// newTransactionDecodeFault is the client fault Ogmios returns for a
// transaction that does not deserialise.
func newTransactionDecodeFault(err error) ogmiosFault {
	return ogmiosFault{
		Type:        "jsonwsp/fault",
		Version:     "1.0",
		ServiceName: "ogmios",
		Fault: ogmiosFaultBody{
			Code: "client",
			String: "Invalid request: Deserialisation failure while " +
				"decoding serialised transaction. CBOR failed with error: " +
				err.Error() + ".",
		},
		Reflection: newOgmiosReflection(),
	}
}

// decodeTransactionPayload decodes the transaction an evaluation request
// carries. Blockfrost documents both evaluation endpoints as taking the
// transaction CBOR encoded in base16 or base64, and that is what off-chain
// SDKs send. Raw CBOR bytes are also accepted, because Dingo's first release
// of POST /api/v0/utils/txs/evaluate took only that form.
//
// A transaction always begins with a CBOR array header (0x80-0x9f), which is
// outside printable ASCII, so a raw body can never be mistaken for one of the
// text encodings.
//
// Text is decoded as Ogmios decodes it: base16, then padded standard base64,
// and otherwise refused. Accepting unpadded or URL-safe base64 as well would
// read an odd-length hex string as base64, so a truncated transaction would
// be reported as undecodable CBOR instead of as the encoding error it is.
func decodeTransactionPayload(payload []byte) ([]byte, error) {
	trimmed := strings.TrimSpace(string(payload))
	if trimmed == "" {
		return nil, errEmptyTransactionPayload
	}
	if !isPrintableASCII(trimmed) {
		// Only a raw transaction opens with an array header; text with a
		// control character in it, such as wrapped base64, is neither form.
		if payload[0] >= 0x80 && payload[0] <= 0x9f {
			return payload, nil
		}
		return nil, errUndecodableTransactionPayload
	}
	if decoded, err := hex.DecodeString(trimmed); err == nil {
		return decoded, nil
	}
	if decoded, err := base64.StdEncoding.DecodeString(trimmed); err == nil {
		return decoded, nil
	}
	return nil, errUndecodableTransactionPayload
}

// isPrintableASCII reports whether every byte of s is printable ASCII, which
// every base16 and base64 encoding of a transaction is.
func isPrintableASCII(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

// handleTransactionEvaluate handles POST /api/v0/utils/txs/evaluate and
// returns the execution units each redeemer in the transaction consumes.
func (b *Blockfrost) handleTransactionEvaluate(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !requireContentType(w, r, "application/cbor") {
		return
	}
	if !requireOgmiosVersion(w, r) {
		return
	}
	payload, ok := b.readEvaluationBody(w, r)
	if !ok {
		return
	}
	b.evaluateTransaction(
		ledger.WithEvaluationSource(r.Context(), r.RemoteAddr),
		w,
		payload,
		nil,
	)
}

// handleTransactionEvaluateUtxos handles
// POST /api/v0/utils/txs/evaluate/utxos, the JSON form of the evaluation
// endpoint that off-chain SDKs use when they carry an additional UTxO set.
//
// It accepts the shapes Blockfrost clients send rather than only Ogmios's:
// integers as JSON numbers or decimal strings, the additionalUtxoSet key in
// any letter case, and a supplied UTxO the ledger also holds when it agrees
// with the ledger's output. The Ogmios API refuses any such overlap.
func (b *Blockfrost) handleTransactionEvaluateUtxos(
	w http.ResponseWriter,
	r *http.Request,
) {
	if !requireContentType(w, r, "application/json") {
		return
	}
	if !requireOgmiosVersion(w, r) {
		return
	}
	body, ok := b.readEvaluationBody(w, r)
	if !ok {
		return
	}
	var req transactionEvaluateUtxosRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"Invalid request body.",
		)
		return
	}
	additional, err := parseAdditionalUtxoSet(req.AdditionalUtxoSet)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Bad Request", err.Error())
		return
	}
	b.evaluateTransaction(
		ledger.WithEvaluationSource(r.Context(), r.RemoteAddr),
		w,
		[]byte(req.Cbor),
		additional,
	)
}

// evaluateTransaction decodes a transaction payload, evaluates it, and writes
// the Ogmios-format response shared by both evaluation endpoints.
func (b *Blockfrost) evaluateTransaction(
	ctx context.Context,
	w http.ResponseWriter,
	payload []byte,
	additional []lcommon.Utxo,
) {
	txCbor, err := decodeTransactionPayload(payload)
	if errors.Is(err, errUndecodableTransactionPayload) {
		writeJSON(w, http.StatusOK, newPayloadDecodeFault())
		return
	}
	if err != nil {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"transaction body is empty",
		)
		return
	}
	result, err := b.node.TransactionEvaluate(ctx, txCbor, additional)
	if err != nil {
		// Evaluation reads the UTxO set, so a storage fault returns on the
		// same path as a transaction that cannot be evaluated. Answering it
		// 400 would tell the caller to fix a transaction the node never
		// managed to look at, and would hide an outage from anyone
		// retrying.
		if errors.Is(err, ErrLedgerUnavailable) {
			b.logger.Error(
				"transaction evaluation failed on ledger storage",
				"error", err,
			)
			writeError(
				w,
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"ledger state unavailable",
			)
			return
		}
		if errors.Is(err, ErrEvaluationOverloaded) {
			writeError(
				w,
				http.StatusServiceUnavailable,
				"Service Unavailable",
				"transaction evaluation is busy, try again later",
			)
			return
		}
		if errors.Is(err, ErrAdditionalUtxoUnresolved) {
			writeError(w, http.StatusBadRequest, "Bad Request", err.Error())
			return
		}
		if errors.Is(err, ErrInvalidTransaction) {
			writeJSON(w, http.StatusOK, newTransactionDecodeFault(err))
			return
		}
		if eraErr, ok := errors.AsType[*IncompatibleEraError](err); ok {
			writeJSON(
				w,
				http.StatusOK,
				newTransactionEvaluationEnvelope(transactionEvaluationFailure{
					EvaluationFailure: map[string]any{
						"IncompatibleEra": eraErr.Era,
					},
				}),
			)
			return
		}
		if overlapErr, ok := errors.AsType[*ledger.AdditionalUtxoOverlapError](
			err,
		); ok {
			inputs := make([]ogmiosTxIn, 0, len(overlapErr.Inputs))
			for _, input := range overlapErr.Inputs {
				index := txInIndex(input.Index())
				inputs = append(inputs, ogmiosTxIn{
					TxID:  input.Id().String(),
					Index: &index,
				})
			}
			writeJSON(
				w,
				http.StatusOK,
				newTransactionEvaluationEnvelope(transactionEvaluationFailure{
					EvaluationFailure: map[string]any{
						"AdditionalUtxoOverlap": inputs,
					},
				}),
			)
			return
		}
		if failed, ok := errors.AsType[*eras.RedeemerEvaluationError](
			err,
		); ok {
			writeJSON(
				w,
				http.StatusOK,
				newTransactionEvaluationEnvelope(transactionEvaluationFailure{
					EvaluationFailure: scriptFailures(failed),
				}),
			)
			return
		}
		// A transaction that decoded but could not be evaluated is a
		// different failure, and reporting it as malformed CBOR sends
		// callers looking in the wrong place. Log the cause: it is the
		// only record of why evaluation failed, and the response body
		// deliberately does not leak ledger internals. Debug is the level
		// handleEpochParams uses for expected client-facing answers; a
		// failing script is one of those, and at Error level a caller
		// iterating on a transaction fills the log with alerts.
		if errors.Is(err, ErrTransactionEvaluation) {
			b.logger.Debug(
				"failed to evaluate transaction",
				"error", err,
			)
			writeError(
				w,
				http.StatusBadRequest,
				"Bad Request",
				"Transaction could not be evaluated.",
			)
			return
		}
		b.logger.Error("failed to evaluate transaction", "error", err)
		writeError(
			w,
			http.StatusInternalServerError,
			"Internal Server Error",
			"failed to evaluate transaction",
		)
		return
	}
	writeJSON(
		w,
		http.StatusOK,
		newTransactionEvaluationEnvelope(
			TransactionEvaluationResult{EvaluationResult: result},
		),
	)
}

// requireContentType enforces the media type an endpoint accepts, writing the
// error response itself when the request carries anything else.
func requireContentType(
	w http.ResponseWriter,
	r *http.Request,
	want string,
) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != want {
		writeError(
			w,
			http.StatusUnsupportedMediaType,
			"Unsupported Media Type",
			"Content-Type must be "+want+".",
		)
		return false
	}
	return true
}

// requireOgmiosVersion enforces the `version` query parameter Blockfrost
// accepts on the evaluation endpoints. Only the default response format is
// served, so any other version is refused rather than answered in a format
// the caller did not ask for.
func requireOgmiosVersion(w http.ResponseWriter, r *http.Request) bool {
	version := r.URL.Query().Get("version")
	if version == "" || version == ogmiosEvaluateVersion {
		return true
	}
	writeError(
		w,
		http.StatusBadRequest,
		"Bad Request",
		"Only Ogmios version "+ogmiosEvaluateVersion+" responses are supported.",
	)
	return false
}

// readEvaluationBody reads the evaluation request body up to
// MaxRequestBodyBytes when set, writing the error response itself when the body cannot
// be used.
func (b *Blockfrost) readEvaluationBody(
	w http.ResponseWriter,
	r *http.Request,
) ([]byte, bool) {
	body, err := b.readRequestBody(w, r)
	if err != nil {
		writeBodyReadError(w, err)
		return nil, false
	}
	if len(body) == 0 {
		writeError(
			w,
			http.StatusBadRequest,
			"Bad Request",
			"transaction body is empty",
		)
		return nil, false
	}
	return body, true
}

// scriptFailures encodes the redeemers that failed evaluation as the Ogmios v5
// EvaluationFailure Blockfrost relays: ScriptFailures keyed by each failed
// redeemer's pointer, or CannotCreateEvaluationContext when the script
// context itself could not be built, which no single redeemer owns.
func scriptFailures(e *eras.RedeemerEvaluationError) map[string]any {
	failures := make(map[string]any, len(e.Failures))
	for _, f := range e.Failures {
		if _, ok := errors.AsType[lcommon.ScriptContextConstructionError](
			f.Err,
		); ok {
			return map[string]any{
				"CannotCreateEvaluationContext": map[string]any{
					"reason": f.Err.Error(),
				},
			}
		}
		pointer := redeemerPurpose(f.Key.Tag) + ":" +
			strconv.FormatUint(uint64(f.Key.Index), 10)
		failures[pointer] = []any{scriptFailure(pointer, f.Err)}
	}
	return map[string]any{"ScriptFailures": failures}
}

func scriptFailure(pointer string, err error) map[string]any {
	if errors.Is(err, eras.ErrRedeemerScriptMissing) {
		return map[string]any{
			"missingRequiredScripts": map[string]any{
				"missing":  []string{pointer},
				"resolved": map[string]any{},
			},
		}
	}
	if e, ok := errors.AsType[eras.RedeemerInputNotScriptLockedError](
		err,
	); ok {
		index := txInIndex(e.Input.Index())
		return map[string]any{
			"nonScriptInputReferencedByRedeemer": ogmiosTxIn{
				TxID:  e.Input.Id().String(),
				Index: &index,
			},
		}
	}
	if _, ok := errors.AsType[script.UnmatchedRedeemerError](err); ok {
		return map[string]any{"extraRedeemers": []string{pointer}}
	}
	// Dingo's evaluator keeps no execution traces, so the list is empty
	// rather than absent, as Ogmios always carries it.
	return map[string]any{
		"validatorFailed": map[string]any{
			"error":  err.Error(),
			"traces": []string{},
		},
	}
}
