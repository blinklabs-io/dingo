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
	"slices"
	"strings"

	"github.com/blinklabs-io/dingo/database"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/mempool"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
)

// Mempool is the node mempool behind the transaction submission methods.
type Mempool interface {
	// AddTransaction validates a transaction against the ledger and admits
	// it to the pool.
	AddTransaction(ctx context.Context, txType uint, txBytes []byte) error
	// PendingOutput returns an output created by a transaction in the pool.
	PendingOutput(
		txId lcommon.Blake2b256,
		index uint32,
	) (lcommon.TransactionOutput, bool)
}

// Ledger is the ledger view behind transaction evaluation.
type Ledger interface {
	// EvaluateTxWithUtxosContext evaluates a transaction's scripts,
	// resolving inputs from additional before the ledger's UTxO set.
	EvaluateTxWithUtxosContext(
		ctx context.Context,
		tx lcommon.Transaction,
		additional []lcommon.Utxo,
	) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error)
	// CurrentEra returns the era ID of the ledger tip.
	CurrentEra() (uint, error)
	// Output returns the live output at input, or an error wrapping
	// database.ErrUtxoNotFound when the ledger has none.
	Output(
		ctx context.Context,
		input lcommon.TransactionInput,
	) (lcommon.TransactionOutput, error)
}

// txSubmission serves the Ogmios transaction submission methods. It holds no
// per-connection state, so every session shares one.
type txSubmission struct {
	mempool Mempool
	ledger  Ledger
}

func (t *txSubmission) register(
	methods map[string]rpcMethod,
	protocols map[string]string,
) {
	methods["submitTransaction"] = t.submitTransaction
	methods["evaluateTransaction"] = t.evaluateTransaction
	protocols["submitTransaction"] = txSubmissionProtocol
	protocols["evaluateTransaction"] = txSubmissionProtocol
}

const txSubmissionProtocol = "txSubmission"

type transactionParams struct {
	AdditionalUtxo json.RawMessage
}

// asRPCError returns the JSON-RPC error err carries, or reports err as an
// internal error.
func asRPCError(err error) *rpcError {
	if fault, ok := errors.AsType[*rpcError](err); ok {
		return fault
	}
	return internalError(err)
}

func internalError(err error) *rpcError {
	return &rpcError{Code: -32603, Message: "Internal error: " + err.Error()}
}

// decodeTransactionParams reads a submit or evaluate request's params, and
// rejects them with the messages Ogmios's Aeson decoders give. Empty CBOR is
// well-formed base16, so it is left for the transaction decoder to refuse.
func decodeTransactionParams(
	raw json.RawMessage,
) (transactionParams, []byte, *rpcError) {
	var ret transactionParams
	params, fault := paramsObject(raw)
	if fault != nil {
		return ret, nil, fault
	}
	value, ok := params["transaction"]
	if !ok || string(value) == "null" {
		return ret, nil, paramsRejected(`field "transaction" not found`)
	}
	var transaction map[string]json.RawMessage
	if json.Unmarshal(value, &transaction) != nil || transaction == nil {
		return ret, nil, paramsRejected(
			"parsing CBOR failed, expected Object, but encountered " +
				jsonKind(value),
		)
	}
	value, ok = transaction["cbor"]
	if !ok {
		return ret, nil, paramsRejected(`field "cbor" not found`)
	}
	var text string
	if string(value) == "null" || json.Unmarshal(value, &text) != nil {
		return ret, nil, paramsRejected(
			"parsing Transaction failed, expected String, but encountered " +
				jsonKind(value),
		)
	}
	txCbor, err := hex.DecodeString(text)
	if err != nil {
		return ret, nil, paramsRejected(
			"failed to decode base16-encoded payload",
		)
	}
	ret.AdditionalUtxo = params["additionalUtxo"]
	return ret, txCbor, nil
}

// tag24 opens a CBOR-in-CBOR wrapper, which Ogmios accepts around a
// transaction.
var tag24 = []byte{0xd8, 0x18}

// eraDecodeOrder is the order Ogmios tries eras in when decoding a
// transaction: the era a transaction is most likely written for first, so one
// that uses no newer feature keeps working across a hard fork.
var eraDecodeOrder = []struct {
	txType uint
	name   string
}{
	{gledger.TxTypeConway, "conway"},
	{gledger.TxTypeBabbage, "babbage"},
	{gledger.TxTypeAlonzo, "alonzo"},
	{gledger.TxTypeDijkstra, "dijkstra"},
}

// unwrapTransaction returns the transaction inside a CBOR-in-CBOR wrapper, or
// txCbor itself when it has none. Opening the wrapper reads one byte string
// and decodes nothing of the transaction.
func unwrapTransaction(txCbor []byte) []byte {
	if !bytes.HasPrefix(txCbor, tag24) {
		return txCbor
	}
	var inner cbor.WrappedCbor
	// A wrapper followed by more data is left whole, so decoding it fails on
	// the trailing bytes as unwrapped CBOR does.
	if n, err := cbor.Decode(txCbor, &inner); err == nil && n == len(txCbor) {
		return inner.Bytes()
	}
	return txCbor
}

// decodeTransaction decodes a submitted transaction in the first era that
// accepts it, returning the bytes the transaction was decoded from.
// A transaction that only Dijkstra can represent skips the earlier eras,
// whose decoders do not refuse every Dijkstra body field.
func decodeTransaction(
	txCbor []byte,
) (lcommon.Transaction, uint, []byte, error) {
	txCbor = unwrapTransaction(txCbor)
	detected, detectErr := safedecode.TransactionType(txCbor)
	failures := make(map[string]string, len(eraDecodeOrder))
	for _, era := range eraDecodeOrder {
		if detectErr == nil && detected == gledger.TxTypeDijkstra &&
			era.txType != gledger.TxTypeDijkstra {
			failures[era.name] = "transaction uses Dijkstra-only fields"
			continue
		}
		tx, err := safedecode.Transaction(era.txType, txCbor)
		if err == nil {
			return tx, era.txType, txCbor, nil
		}
		failures[era.name] = err.Error()
	}
	return nil, 0, nil, &rpcError{
		Code: -32602,
		Message: "Invalid transaction; It looks like the given transaction " +
			"wasn't well-formed. Note that I try to decode the transaction " +
			"in multiple possible eras and it was malformed in ALL eras. " +
			"Yet, I can't pinpoint the exact issue for I do not know in " +
			"which era / format you intended the transaction to be. The " +
			"'data' field, therefore, contains errors for each era.",
		Data: failures,
	}
}

func (t *txSubmission) submitTransaction(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	_, txCbor, fault := decodeTransactionParams(raw)
	if fault != nil {
		return nil, fault
	}
	// The ledger's size limit is checked on the raw bytes before any era
	// decoder runs: a request may carry far more than MaxTxSize, and decoding
	// it in up to four eras would cost far more than refusing it. The wrapper
	// is opened only to measure; decodeTransaction opens it again itself, so
	// a wrapper is still removed exactly once.
	err := mempool.CheckSubmittedTxSize(t.mempool, unwrapTransaction(txCbor))
	if err != nil {
		return nil, submitError(err, submitContext{resolve: t.resolver(ctx)})
	}
	tx, txType, txCbor, err := decodeTransaction(txCbor)
	if err != nil {
		return nil, asRPCError(err)
	}
	if t.mempool == nil {
		return nil, internalError(errors.New("mempool unavailable"))
	}
	err = t.mempool.AddTransaction(
		mempool.WithAPISubmission(ctx), txType, txCbor,
	)
	if err != nil {
		return nil, submitError(err, submitContext{
			tx:      tx,
			era:     t.ledgerEra(),
			resolve: t.resolver(ctx),
		})
	}
	return map[string]any{
		"transaction": map[string]any{"id": tx.Hash().String()},
	}, nil
}

// submitError classifies an admission failure. Only a ledger verdict on the
// transaction is a SubmitTransactionFailure; a node that reached no verdict
// answers an internal error, so the client retries rather than changing a
// transaction nothing was wrong with.
func submitError(err error, sc submitContext) *rpcError {
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, mempool.ErrMempoolStopped) ||
		errors.Is(err, mempool.ErrNilValidator) ||
		errors.Is(err, mempool.ErrPendingStateMoved) ||
		isLedgerStorageFailure(err) ||
		reachedNoVerdict(err) {
		return internalError(err)
	}
	if mismatch, ok := errors.AsType[*gledger.EraMismatch](err); ok {
		return eraMismatch(mismatch)
	}
	// Dingo refuses a submission to a full pool rather than holding it until
	// space frees, so the refusal is reported as the mempool's own answer.
	if _, ok := errors.AsType[*mempool.MempoolFullError](err); ok {
		return &rpcError{
			Code:    unexpectedMempoolErrorCode,
			Message: submitFailureMessages[unexpectedMempoolErrorCode],
			Data:    map[string]any{"error": err.Error()},
		}
	}
	return submitTransactionFailure(err, sc)
}

// ledgerEra is the ledger tip's era, or zero when the ledger cannot say.
func (t *txSubmission) ledgerEra() uint {
	if t.ledger == nil {
		return 0
	}
	era, err := t.ledger.CurrentEra()
	if err != nil {
		return 0
	}
	return era
}

// resolver looks an input up in the ledger and then among the outputs of
// pending transactions, which is where a rejected transaction's inputs can
// come from.
func (t *txSubmission) resolver(
	ctx context.Context,
) func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool) {
	return func(input lcommon.TransactionInput) (lcommon.TransactionOutput, bool) {
		if t.ledger != nil {
			if output, err := t.ledger.Output(ctx, input); err == nil {
				return output, true
			}
		}
		if t.mempool != nil {
			return t.mempool.PendingOutput(input.Id(), input.Index())
		}
		return nil, false
	}
}

// isLedgerStorageFailure reports a fault in the node's own storage, which
// validation and evaluation return on the same path as a verdict on the
// transaction.
// eraMismatch reports a transaction from an era the ledger cannot apply, as
// Ogmios reports cardano-node's ApplyTxErrWrongEra.
func eraMismatch(e *gledger.EraMismatch) *rpcError {
	return &rpcError{
		Code: eraMismatchCode,
		Message: "Failed to submit the transaction in the current era. " +
			"This may happen when trying to submit a transaction near an " +
			"era boundary (i.e. at the moment of a hard-fork). Retrying " +
			"should help.",
		Data: map[string]any{
			"ledgerEra": strings.ToLower(e.LedgerEra.Name),
			"queryEra":  strings.ToLower(e.OtherEra.Name),
		},
	}
}

const eraMismatchCode = 3005

// errLedgerLookup marks a failed read of an output the ledger reported.
var errLedgerLookup = errors.New("ledger output lookup failed")

func isLedgerStorageFailure(err error) bool {
	return errors.Is(err, ledger.ErrLedgerViewStorageFault) ||
		errors.Is(err, errLedgerLookup) ||
		errors.Is(err, dbtypes.ErrBlobStoreUnavailable) ||
		errors.Is(err, database.ErrUtxoCborUnavailable) ||
		errors.Is(err, mempool.ErrInputResolution)
}

func (t *txSubmission) evaluateTransaction(
	ctx context.Context,
	raw json.RawMessage,
) (any, *rpcError) {
	params, txCbor, fault := decodeTransactionParams(raw)
	if fault != nil {
		return nil, fault
	}
	additional, err := parseAdditionalUtxo(params.AdditionalUtxo)
	if err != nil {
		return nil, paramsRejected(err.Error())
	}
	tx, _, _, err := decodeTransaction(txCbor)
	if err != nil {
		return nil, asRPCError(err)
	}
	if t.ledger == nil {
		return nil, internalError(errors.New("ledger unavailable"))
	}
	era, err := t.ledger.CurrentEra()
	if err != nil {
		return nil, internalError(err)
	}
	if era < gledger.TxTypeConway {
		return nil, nodeTipTooOld(eraName(era))
	}
	supplied := t.withPendingOutputs(tx, additional)
	units, err := t.evaluate(ctx, tx, supplied)
	if err != nil {
		if fault := evaluationError(
			tx, err, t.suppliedResolver(ctx, supplied),
		); fault != nil {
			return nil, fault
		}
		// Only scripts read resolved inputs, so a transaction without
		// redeemers evaluates to an empty budget list whether or not its
		// inputs exist.
		units = nil
	}
	result, fault := evaluationResult(units)
	if fault != nil {
		return nil, fault
	}
	return result, nil
}

// evaluate runs evaluation, dropping supplied entries that the ledger also
// holds unchanged. Ogmios refuses an overlap only when the two outputs
// differ, while Dingo's ledger refuses any overlap.
func (t *txSubmission) evaluate(
	ctx context.Context,
	tx lcommon.Transaction,
	supplied []lcommon.Utxo,
) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	_, _, units, err := t.ledger.EvaluateTxWithUtxosContext(ctx, tx, supplied)
	overlap, ok := errors.AsType[*ledger.AdditionalUtxoOverlapError](err)
	if !ok {
		return units, err
	}
	same := make(map[string]struct{}, len(overlap.Inputs))
	for _, input := range overlap.Inputs {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		stored, lookupErr := t.ledger.Output(ctx, input)
		if lookupErr != nil {
			// The ledger has just reported this output, so failing to read
			// it is a fault rather than a verdict on the request.
			return nil, fmt.Errorf("%w: %w", errLedgerLookup, lookupErr)
		}
		idx := slices.IndexFunc(supplied, func(u lcommon.Utxo) bool {
			return u.Id.String() == input.String()
		})
		if idx < 0 || !sameOutput(supplied[idx].Output, stored) {
			return nil, err
		}
		same[input.String()] = struct{}{}
	}
	remaining := slices.DeleteFunc(
		slices.Clone(supplied),
		func(u lcommon.Utxo) bool {
			_, drop := same[u.Id.String()]
			return drop
		},
	)
	_, _, units, err = t.ledger.EvaluateTxWithUtxosContext(
		ctx, tx, remaining,
	)
	return units, err
}

// withPendingOutputs adds the outputs of pool transactions that tx spends,
// collateralises or references, so a transaction chained on an unconfirmed
// one evaluates as Ogmios evaluates it. A client-supplied entry for the
// same reference takes precedence.
func (t *txSubmission) withPendingOutputs(
	tx lcommon.Transaction,
	additional []lcommon.Utxo,
) []lcommon.Utxo {
	if t.mempool == nil {
		return additional
	}
	seen := make(map[string]struct{}, len(additional))
	for _, utxo := range additional {
		seen[utxo.Id.String()] = struct{}{}
	}
	ret := additional
	for _, inputs := range [][]lcommon.TransactionInput{
		tx.Inputs(), tx.Collateral(), tx.ReferenceInputs(),
	} {
		for _, input := range inputs {
			key := input.String()
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			output, ok := t.mempool.PendingOutput(input.Id(), input.Index())
			if !ok {
				continue
			}
			ret = append(ret, lcommon.Utxo{Id: input, Output: output})
		}
	}
	return ret
}

// suppliedResolver looks an input up among the outputs supplied for
// evaluation and then where resolver looks.
func (t *txSubmission) suppliedResolver(
	ctx context.Context,
	supplied []lcommon.Utxo,
) func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool) {
	fallback := t.resolver(ctx)
	return func(input lcommon.TransactionInput) (lcommon.TransactionOutput, bool) {
		for _, utxo := range supplied {
			if utxo.Id.String() == input.String() {
				return utxo.Output, true
			}
		}
		return fallback(input)
	}
}

// evaluationError encodes a failed evaluation as Ogmios does. It returns nil
// for unresolved inputs in a transaction that has no redeemers. resolve looks
// up the outputs evaluation could see.
func evaluationError(
	tx lcommon.Transaction,
	err error,
	resolve func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool),
) *rpcError {
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ledger.ErrEvaluationBusy) ||
		isLedgerStorageFailure(err) {
		return internalError(err)
	}
	if overlap, ok := errors.AsType[*ledger.AdditionalUtxoOverlapError](
		err,
	); ok {
		return overlappingAdditionalUtxo(overlap.Inputs)
	}
	if failed, ok := errors.AsType[*eras.RedeemerEvaluationError](err); ok {
		return scriptExecutionFailure(failed)
	}
	if mismatch, ok := errors.AsType[*gledger.EraMismatch](err); ok {
		return unsupportedEra(mismatch.OtherEra.Name)
	}
	if missing := unresolvedInputs(err); len(missing) > 0 {
		return unknownInputsFailure(tx, missing, resolve)
	}
	return cannotCreateEvaluationContext(err.Error())
}

// unresolvedInputs returns the inputs evaluation found absent or spent.
func unresolvedInputs(err error) []lcommon.TransactionInput {
	if !errors.Is(err, database.ErrUtxoNotFound) &&
		!errors.Is(err, ledger.ErrUtxoAlreadyConsumed) {
		return nil
	}
	var ret []lcommon.TransactionInput
	walkErrorTree(err, func(node error) bool {
		if e, ok := asValue[lcommon.InputResolutionError](node); ok {
			ret = append(ret, e.Input)
		}
		if e, ok := asValue[lcommon.ReferenceInputResolutionError](node); ok {
			ret = append(ret, e.Input)
		}
		return true
	})
	return ret
}

// unresolvedInput returns the input of a resolution error whose cause is an
// absent or spent output. Any other cause is not a verdict on the input.
func unresolvedInput(err error) (lcommon.TransactionInput, bool) {
	var input lcommon.TransactionInput
	var cause error
	if e, ok := asValue[lcommon.InputResolutionError](err); ok {
		input, cause = e.Input, e.Err
	} else if e, ok := asValue[lcommon.ReferenceInputResolutionError](err); ok {
		input, cause = e.Input, e.Err
	} else {
		return nil, false
	}
	if input == nil || (!errors.Is(cause, database.ErrUtxoNotFound) &&
		!errors.Is(cause, ledger.ErrUtxoAlreadyConsumed)) {
		return nil, false
	}
	return input, true
}

// unknownInputsFailure reports inputs evaluation could not resolve the way
// cardano-ledger's evaluator does. It finds a redeemer's script among the
// scripts the transaction needs, which hold only spent inputs it resolves to
// a script address, so a spending redeemer on any other input is extraneous;
// every other redeemer has its script and fails to build its context. The
// evaluator never reports an unknown input itself. A transaction without
// redeemers has nothing to evaluate and succeeds.
func unknownInputsFailure(
	tx lcommon.Transaction,
	missing []lcommon.TransactionInput,
	resolve func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool),
) *rpcError {
	var keys []lcommon.RedeemerKey
	if witnesses := tx.Witnesses(); witnesses != nil &&
		witnesses.Redeemers() != nil {
		for key := range witnesses.Redeemers().Iter() {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.SortFunc(keys, compareRedeemerKeys)
	inputs := sortedInputs(tx.Inputs())
	reason := "Unknown transaction input (missing from UTxO set): " +
		missing[0].String()
	items := make([]any, 0, len(keys))
	for _, key := range keys {
		failure := cannotCreateEvaluationContext(reason)
		if key.Tag == lcommon.RedeemerTagSpend &&
			(uint64(key.Index) >= uint64(len(inputs)) ||
				!scriptLocked(inputs[key.Index], resolve)) {
			failure = extraneousRedeemer(key)
		}
		items = append(items, map[string]any{
			"validator": redeemerPointer(key),
			"error":     failure,
		})
	}
	return &rpcError{
		Code:    codeScriptExecutionFailure,
		Message: messageScriptExecutionFailure,
		Data:    items,
	}
}

// scriptLocked reports whether input resolves to an output at a script
// address.
func scriptLocked(
	input lcommon.TransactionInput,
	resolve func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool),
) bool {
	output, ok := resolve(input)
	if !ok || output == nil {
		return false
	}
	_, ok = output.Address().PayloadPayload().(lcommon.AddressPayloadScriptHash)
	return ok
}

func eraName(era uint) string {
	switch era {
	case gledger.TxTypeByron:
		return "byron"
	case gledger.TxTypeShelley:
		return "shelley"
	case gledger.TxTypeAllegra:
		return "allegra"
	case gledger.TxTypeMary:
		return "mary"
	case gledger.TxTypeAlonzo:
		return "alonzo"
	case gledger.TxTypeBabbage:
		return "babbage"
	case gledger.TxTypeConway:
		return "conway"
	}
	return "dijkstra"
}
