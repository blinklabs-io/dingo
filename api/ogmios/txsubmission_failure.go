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
	"cmp"
	"encoding/hex"
	"maps"
	"math/big"
	"reflect"
	"slices"

	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/allegra"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
)

// unexpectedMempoolErrorCode carries a rejection with no structured Ogmios
// encoding as text. It is the code an Ogmios process in front of Dingo's
// node-to-client protocol answers for the same rejection, since Dingo
// reports those as a mempool failure message.
const unexpectedMempoolErrorCode = 3997

// allInputsAreSpentCode answers the Dijkstra MEMPOOL rule's rejection of a
// transaction none of whose spending inputs is in the UTxO. Before Dijkstra
// the ledger reports that rejection as a mempool failure string, which Ogmios
// answers with unexpectedMempoolErrorCode.
const allInputsAreSpentCode = 3173

// unableToCreateScriptContextCode is shared with evaluation: Ogmios reports a
// script context it cannot build with the same code on both paths.
const unableToCreateScriptContextCode = 3004

// submitContext is what encoding a rejection may read besides the error:
// several ledger failures name an entity whose Ogmios encoding needs the
// transaction or a spent output.
type submitContext struct {
	tx lcommon.Transaction
	// era is the ledger's era when it judged the transaction, or zero when
	// unknown. A transaction decoding as an earlier era is still judged by
	// the ledger's rules, and Ogmios encodes the failure for that era.
	era uint
	// resolve returns the output an input refers to, or false when neither
	// the ledger nor the mempool holds it.
	resolve func(lcommon.TransactionInput) (lcommon.TransactionOutput, bool)
}

func (c submitContext) output(
	input lcommon.TransactionInput,
) (lcommon.TransactionOutput, bool) {
	if c.resolve == nil {
		return nil, false
	}
	return c.resolve(input)
}

// submitFailure is one ledger rule failure in its Ogmios encoding. Ogmios
// reports a single failure per rejection: the one with the lowest priority.
type submitFailure struct {
	code     int
	priority int
	data     map[string]any
	// merge names the data field holding a list or an object, so that
	// several failures of one rule combine into the single report
	// cardano-ledger makes for them.
	merge string
	// inputs holds the output references of a failure whose merged list is
	// a ledger set of inputs, which is reported sorted.
	inputs []lcommon.TransactionInput
}

// submitTransactionFailure encodes a ledger rejection of a submitted
// transaction as the SubmitTransactionFailure Ogmios returns for it.
func submitTransactionFailure(err error, sc submitContext) *rpcError {
	failures := collectSubmitFailures(err, sc)
	if len(failures) == 0 {
		failures = []submitFailure{unexpectedMempoolError(err)}
	}
	slices.SortStableFunc(failures, func(a, b submitFailure) int {
		return cmp.Compare(a.priority, b.priority)
	})
	chosen := failures[0]
	if chosen.merge != "" {
		chosen.data[chosen.merge] = mergedField(failures, chosen)
	}
	ret := &rpcError{
		Code:    chosen.code,
		Message: submitFailureMessages[chosen.code],
	}
	if chosen.data != nil {
		ret.Data = chosen.data
	}
	return ret
}

func mergedField(failures []submitFailure, chosen submitFailure) any {
	switch chosen.data[chosen.merge].(type) {
	case map[string]any:
		merged := map[string]any{}
		for _, f := range failures {
			if f.code == chosen.code {
				maps.Copy(merged, f.data[chosen.merge].(map[string]any))
			}
		}
		return merged
	default:
		if chosen.inputs != nil {
			var inputs []lcommon.TransactionInput
			for _, f := range failures {
				if f.code == chosen.code {
					inputs = append(inputs, f.inputs...)
				}
			}
			return outputReferenceItems(sortedInputs(inputs))
		}
		// The ledger reports each of these lists as a set, but Dingo may
		// reject one item from more than one rule.
		merged := []any{}
		for _, f := range failures {
			if f.code != chosen.code {
				continue
			}
			for _, item := range f.data[chosen.merge].([]any) {
				if !slices.ContainsFunc(merged, func(seen any) bool {
					return reflect.DeepEqual(seen, item)
				}) {
					merged = append(merged, item)
				}
			}
		}
		return merged
	}
}

// unknownOutputReferences reports inputs absent from the UTxO set.
func unknownOutputReferences(inputs []lcommon.TransactionInput) submitFailure {
	failure := listFailure(
		3117, 4, "unknownOutputReferences",
		outputReferenceItems(sortedInputs(inputs)),
	)
	failure.inputs = inputs
	return failure
}

// collectSubmitFailures walks err's tree and encodes each recognised rule
// failure. A recognised node is not descended into, because Dingo's era
// errors wrap the gouroboros error for the same failure. Unrecognised leaves
// become UnexpectedMempoolError, which is how Ogmios reports a rejection it
// has no structured encoding for.
func collectSubmitFailures(err error, sc submitContext) []submitFailure {
	var ret []submitFailure
	walkErrorTree(err, func(node error) bool {
		if failure, ok := encodeSubmitFailure(node, sc); ok {
			ret = append(ret, failure)
			return false
		}
		if wrapsNothing(node) {
			ret = append(ret, unexpectedMempoolError(node))
			return false
		}
		return true
	})
	return ret
}

// walkErrorTree visits err and, depth first, every error it wraps, through
// both single and joined wrapping. visit returns false to skip the errors a
// node wraps. A ledger rejection joins one error per failed rule, so the
// whole tree is walked rather than only the first match errors.As finds.
func walkErrorTree(err error, visit func(error) bool) {
	if err == nil || !visit(err) {
		return
	}
	switch wrapped := any(err).(type) {
	case interface{ Unwrap() []error }:
		for _, child := range wrapped.Unwrap() {
			walkErrorTree(child, visit)
		}
	case interface{ Unwrap() error }:
		walkErrorTree(wrapped.Unwrap(), visit)
	}
}

func wrapsNothing(err error) bool {
	switch wrapped := any(err).(type) {
	case interface{ Unwrap() []error }:
		return len(wrapped.Unwrap()) == 0
	case interface{ Unwrap() error }:
		return wrapped.Unwrap() == nil
	}
	return true
}

// asValue matches err itself, not its chain, against an error type gouroboros
// returns either by value or by pointer.
func asValue[T any](err error) (T, bool) {
	if e, ok := any(err).(T); ok {
		return e, true
	}
	if e, ok := any(err).(*T); ok && e != nil {
		return *e, true
	}
	var zero T
	return zero, false
}

func is[T any](err error) bool {
	_, ok := asValue[T](err)
	return ok
}

// reachedNoVerdict reports a rejection caused by ledger state the node could
// not read rather than by the transaction. Ogmios never answers these, since
// cardano-node always has its state; they are internal errors here.
func reachedNoVerdict(err error) bool {
	found := false
	walkErrorTree(err, func(node error) bool {
		if is[lcommon.GenesisDelegationStateUnavailableError](node) ||
			is[lcommon.StabilityWindowStateUnavailableError](node) ||
			is[lcommon.InstantaneousRewardsTotalsStateUnavailableError](node) ||
			is[lcommon.GenesisDelegationRegistryStateUnavailableError](node) ||
			is[lcommon.EpochStateUnavailableError](node) ||
			is[lcommon.PendingPoolParametersStateUnavailableError](node) ||
			is[lcommon.FuturePoolParametersStateUnavailableError](node) ||
			is[lcommon.ClassicProtocolParameterUpdateWindowStateUnavailableError](
				node,
			) ||
			is[lcommon.ProtocolParameterUpdateProtocolVersionUnavailableError](
				node,
			) ||
			is[lcommon.TreasuryValueProviderUnavailableError](node) ||
			is[lcommon.TreasuryValueQueryError](node) ||
			is[shelley.PendingInstantaneousRewardsUnavailableError](node) ||
			is[conway.DRepDelegationStateUnavailableError](node) ||
			is[conway.CertificateDepositStateUnavailableError](node) ||
			is[conway.CertificateDepositStateInconsistentError](node) ||
			is[conway.DRepDepositStateInconsistentError](node) ||
			is[conway.CommitteeStateUnavailableError](node) ||
			is[conway.CommitteeTermLimitUnavailableError](node) ||
			is[conway.CommitteeExpiryEpochUnavailableError](node) ||
			is[conway.CommitteeMemberLookupError](node) ||
			is[conway.GovernanceStateUnavailableError](node) ||
			is[conway.ConstitutionLookupError](node) {
			found = true
			return false
		}
		return true
	})
	return found
}

func unexpectedMempoolError(err error) submitFailure {
	return submitFailure{
		code:     unexpectedMempoolErrorCode,
		priority: 1,
		data:     map[string]any{"error": err.Error()},
	}
}

func listFailure(code, priority int, field string, items []any) submitFailure {
	return submitFailure{
		code:     code,
		priority: priority,
		data:     map[string]any{field: items},
		merge:    field,
	}
}

func mapFailure(
	code, priority int,
	field string,
	entries map[string]any,
) submitFailure {
	return submitFailure{
		code:     code,
		priority: priority,
		data:     map[string]any{field: entries},
		merge:    field,
	}
}

func failure(code, priority int, data map[string]any) submitFailure {
	return submitFailure{code: code, priority: priority, data: data}
}

// encodeSubmitFailure encodes a single rule failure, reporting false for an
// error with no Ogmios encoding or one whose encoding needs something the
// error and transaction do not hold. Codes and priorities follow Ogmios
// v7.0.0 (server/src/Ogmios/Data/Ledger/PredicateFailure.hs and its per-era
// modules).
func encodeSubmitFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	for _, encode := range []func(error, submitContext) (submitFailure, bool){
		encodeMempoolFailure,
		encodeWitnessFailure,
		encodeUtxoFailure,
		encodeCollateralFailure,
		encodeCertificateFailure,
		encodeGovernanceFailure,
	} {
		if f, ok := encode(err, sc); ok {
			return f, true
		}
	}
	return submitFailure{}, false
}

// encodeMempoolFailure encodes the MEMPOOL rule failures Ogmios reports with
// their own code.
func encodeMempoolFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	if !is[eras.AllInputsSpentError](err) || sc.era < dijkstra.EraIdDijkstra {
		return submitFailure{}, false
	}
	return failure(allInputsAreSpentCode, 1, nil), true
}

//nolint:gocyclo // One flat case per ledger rule reads best as a table.
func encodeWitnessFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	if e, ok := asValue[lcommon.ValidationError](err); ok &&
		e.Message == "invalid vkey signature" {
		keys := invalidSignatories(sc.tx)
		if len(keys) == 0 {
			return submitFailure{}, false
		}
		return listFailure(3100, 9, "invalidSignatories", keys), true
	}
	if e, ok := asValue[eras.MissingVKeyWitnessesError](err); ok {
		return listFailure(
			3101, 9, "missingSignatories", hashItems(e.KeyHashes...),
		), true
	}
	if e, ok := asValue[lcommon.MissingRequiredVKeyWitnessForSignerError](
		err,
	); ok {
		return listFailure(
			3101, 9, "missingSignatories", hashItems(e.Signer),
		), true
	}
	if e, ok := asValue[lcommon.MissingScriptWitnessesError](err); ok {
		return listFailure(
			3102, 10, "missingScripts", hashItems(e.ScriptHash),
		), true
	}
	if e, ok := asValue[shelley.NativeScriptFailedError](err); ok {
		return listFailure(
			3103, 12, "failingNativeScripts", hashItems(e.ScriptHash),
		), true
	}
	if e, ok := asValue[allegra.NativeScriptFailedError](err); ok {
		return listFailure(
			3103, 12, "failingNativeScripts", hashItems(e.ScriptHash),
		), true
	}
	if e, ok := asValue[lcommon.ExtraneousScriptWitnessesError](err); ok {
		return listFailure(
			3104, 13, "extraneousScripts", hashItems(e.ScriptHash),
		), true
	}
	if e, ok := asValue[lcommon.MissingTransactionAuxiliaryDataHashError](
		err,
	); ok {
		return failure(3105, 7, map[string]any{
			"metadata": map[string]any{"hash": e.Hash.String()},
		}), true
	}
	if e, ok := asValue[lcommon.MissingTransactionMetadataError](err); ok {
		return failure(3106, 7, map[string]any{
			"metadata": map[string]any{"hash": e.Hash.String()},
		}), true
	}
	if e, ok := asValue[lcommon.ConflictingMetadataHashError](err); ok {
		return failure(3107, 8, map[string]any{
			"provided": map[string]any{"hash": e.Supplied.String()},
			"computed": map[string]any{"hash": e.Expected.String()},
		}), true
	}
	if invalidMetadata(err, sc.tx) {
		return failure(3108, 6, nil), true
	}
	if e, ok := asValue[lcommon.MissingRedeemerForScriptError](err); ok {
		purpose, encoded := scriptPurposeItem(sc.tx, e)
		if !encoded {
			return submitFailure{}, false
		}
		return listFailure(
			3109, 10, "missingRedeemers", []any{purpose},
		), true
	}
	if e, ok := asValue[lcommon.ExtraRedeemerError](err); ok {
		return listFailure(3110, 13, "extraneousRedeemers", []any{
			redeemerPointer(e.RedeemerKey),
		}), true
	}
	if e, ok := asValue[lcommon.ExtraneousRedeemerError](err); ok {
		return listFailure(3110, 13, "extraneousRedeemers", []any{
			redeemerPointer(e.RedeemerKey),
		}), true
	}
	if e, ok := asValue[lcommon.MissingDatumForSpendingScriptError](err); ok {
		return missingDatum(e.Input, sc)
	}
	if e, ok := asValue[lcommon.NotAllowedSupplementalDatumsError](err); ok {
		return listFailure(
			3112, 13, "extraneousDatums", hashItems(e.DatumHashes...),
		), true
	}
	if e, ok := asValue[lcommon.ScriptDataHashMismatchError](err); ok {
		return failure(3113, 5, map[string]any{
			"providedScriptIntegrity": e.Declared.String(),
			"computedScriptIntegrity": e.Computed.String(),
		}), true
	}
	if e, ok := asValue[lcommon.ExtraneousScriptDataHashError](err); ok {
		return failure(3113, 5, map[string]any{
			"providedScriptIntegrity": e.Provided.String(),
			"computedScriptIntegrity": nil,
		}), true
	}
	if e, ok := asValue[lcommon.MissingCostModelError](err); ok {
		language, known := plutusLanguage(e.Version)
		if !known {
			return submitFailure{}, false
		}
		return listFailure(
			3115, 9, "missingCostModels", []any{language},
		), true
	}
	if e, ok := asValue[lcommon.MalformedScriptWitnessesError](err); ok {
		return listFailure(
			3116, 9, "malformedScripts", hashItems(e.ScriptHashes...),
		), true
	}
	if e, ok := asValue[lcommon.MalformedReferenceScriptsError](err); ok {
		return listFailure(
			3116, 9, "malformedScripts", hashItems(e.ScriptHashes...),
		), true
	}
	if e, ok := asValue[lcommon.ScriptContextConstructionError](err); ok {
		return scriptContextFailure(e.Err), true
	}
	if e, ok := asValue[conway.ScriptContextConstructionError](err); ok {
		return scriptContextFailure(e.Err), true
	}
	return submitFailure{}, false
}

func scriptContextFailure(err error) submitFailure {
	reason := "script context construction failed"
	if err != nil {
		reason = err.Error()
	}
	return failure(unableToCreateScriptContextCode, 11, map[string]any{
		"reason": reason,
	})
}

//nolint:gocyclo // One flat case per ledger rule reads best as a table.
func encodeUtxoFailure(err error, sc submitContext) (submitFailure, bool) {
	if e, ok := asValue[shelley.BadInputsUtxoError](err); ok {
		return unknownOutputReferences(e.Inputs), true
	}
	if _, ok := asValue[lcommon.PtrPresentInCollateralReturn](err); ok {
		if sc.tx == nil || sc.tx.CollateralReturn() == nil {
			return submitFailure{}, false
		}
		output, encodeErr := encodeTransactionOutput(sc.tx.CollateralReturn())
		if encodeErr != nil {
			return submitFailure{}, false
		}
		return failure(3169, 2, map[string]any{"output": output}), true
	}
	// Dingo's ledger stops at an input it cannot resolve, before the rule
	// that reports BadInputsUTxO, so the input arrives in a resolution error.
	if input, ok := unresolvedInput(err); ok {
		return unknownOutputReferences(
			[]lcommon.TransactionInput{input},
		), true
	}
	if e, ok := asValue[eras.OutsideValidityIntervalError](err); ok {
		interval := map[string]any{}
		if e.InvalidBefore != nil {
			interval["invalidBefore"] = *e.InvalidBefore
		}
		if e.InvalidHereafter != nil {
			interval["invalidAfter"] = *e.InvalidHereafter
		}
		return outsideValidityInterval(interval, e.Slot), true
	}
	if e, ok := asValue[shelley.ExpiredUtxoError](err); ok {
		return outsideValidityInterval(validityInterval(sc.tx), e.Slot), true
	}
	if e, ok := asValue[allegra.OutsideValidityIntervalUtxoError](err); ok {
		return outsideValidityInterval(validityInterval(sc.tx), e.Slot), true
	}
	if e, ok := asValue[allegra.OutsideValidityIntervalUpperBoundUtxoError](
		err,
	); ok {
		return outsideValidityInterval(validityInterval(sc.tx), e.Slot), true
	}
	if e, ok := asValue[shelley.MaxTxSizeUtxoError](err); ok {
		return failure(3119, 18, map[string]any{
			"measuredTransactionSize": bytesSize(uint64(e.TxSize)),
			"maximumTransactionSize":  bytesSize(uint64(e.MaxTxSize)),
		}), true
	}
	if e, ok := asValue[mary.OutputTooBigUtxoError](err); ok {
		items, encoded := outputItems(e.Outputs)
		if !encoded {
			return submitFailure{}, false
		}
		return listFailure(3120, 2, "excessivelyLargeOutputs", items), true
	}
	if is[shelley.InputSetEmptyUtxoError](err) {
		return failure(3121, 2, nil), true
	}
	if e, ok := asValue[shelley.FeeTooSmallUtxoError](err); ok {
		if e.Min == nil || e.Provided == nil {
			return submitFailure{}, false
		}
		return failure(3122, 19, map[string]any{
			"minimumRequiredFee": lovelace(e.Min),
			"providedFee":        lovelace(e.Provided),
		}), true
	}
	if e, ok := asValue[eras.ValueNotConservedError](err); ok {
		return failure(3123, 20, map[string]any{
			"valueConsumed": encodeValue(e.Consumed.Coin, e.Consumed.Assets),
			"valueProduced": encodeValue(e.Produced.Coin, e.Produced.Assets),
		}), true
	}
	if e, ok := asValue[shelley.ValueNotConservedUtxoError](err); ok {
		return failure(3123, 20, map[string]any{
			"valueConsumed": lovelace(e.Consumed),
			"valueProduced": lovelace(e.Produced),
		}), true
	}
	if e, ok := asValue[shelley.WrongNetworkError](err); ok {
		return networkMismatch(e.NetId, "address", addressItems(e.Addrs)), true
	}
	if e, ok := asValue[shelley.WrongNetworkWithdrawalError](err); ok {
		return networkMismatch(
			e.NetId, "rewardAccount", addressItems(e.Addrs),
		), true
	}
	if e, ok := asValue[conway.WrongNetworkProposalAddressError](err); ok {
		return networkMismatch(
			e.NetId, "rewardAccount", addressItems(e.Addrs),
		), true
	}
	if e, ok := asValue[shelley.WrongNetworkPoolError](err); ok {
		return networkMismatch(
			e.Expected, "stakePoolCertificate",
			[]any{poolID(e.PoolKeyHash)},
		), true
	}
	if e, ok := asValue[lcommon.WrongTransactionNetworkIdError](err); ok {
		return networkMismatch(e.LedgerNetworkId, "transaction", nil), true
	}
	if e, ok := asValue[eras.OutputTooSmallError](err); ok {
		items := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			output, encodeErr := encodeTransactionOutput(entry.Output)
			if encodeErr != nil {
				return submitFailure{}, false
			}
			items = append(items, map[string]any{
				"output":               output,
				"minimumRequiredValue": lovelaceUint(entry.MinCoin),
			})
		}
		return listFailure(
			3125, 17, "insufficientlyFundedOutputs", items,
		), true
	}
	if e, ok := asValue[shelley.OutputTooSmallUtxoError](err); ok {
		items := make([]any, 0, len(e.Outputs))
		for _, entry := range e.Outputs {
			output, encodeErr := encodeTransactionOutput(entry)
			if encodeErr != nil {
				return submitFailure{}, false
			}
			items = append(items, map[string]any{"output": output})
		}
		return listFailure(
			3125, 17, "insufficientlyFundedOutputs", items,
		), true
	}
	if e, ok := asValue[shelley.OutputBootAddrAttrsTooBigError](err); ok {
		items, encoded := outputItems(e.Outputs)
		if !encoded {
			return submitFailure{}, false
		}
		return listFailure(3126, 2, "bootstrapOutputs", items), true
	}
	if e, ok := asValue[lcommon.OutsideForecastError](err); ok {
		return failure(3130, 2, map[string]any{
			"unforeseeableSlot": e.Slot,
		}), true
	}
	if e, ok := asValue[alonzo.ExUnitsTooBigUtxoError](err); ok {
		return failure(3134, 18, map[string]any{
			"providedExecutionUnits": executionUnits(e.TotalExUnits),
			"maximumExecutionUnits":  executionUnits(e.MaxTxExUnits),
		}), true
	}
	if is[eras.RedeemerEvaluationError](err) ||
		is[lcommon.PlutusScriptFailedError](err) ||
		is[lcommon.PlutusScriptResultNotUnitError](err) {
		return failure(3136, 20, map[string]any{
			"declaredSpending": "inputs",
			"mismatchReason":   "The transaction failed unexpectedly.",
		}), true
	}
	if is[lcommon.InvalidIsValidFlagError](err) ||
		is[lcommon.UnexpectedPlutusScriptSuccessError](err) {
		return failure(3136, 20, map[string]any{
			"declaredSpending": "collaterals",
			"mismatchReason":   "The transaction passed unexpectedly.",
		}), true
	}
	if e, ok := asValue[babbage.NonDisjointRefInputsError](err); ok {
		return listFailure(
			3164, 0, "conflictingReferences",
			outputReferenceItems(sortedInputs(e.Inputs)),
		), true
	}
	if e, ok := asValue[lcommon.RefScriptSizePerTxTooLargeError](err); ok {
		return failure(3166, 3, map[string]any{
			"measuredReferenceScriptsSize": bytesSize(e.TxSize),
			"maximumReferenceScriptsSize":  bytesSize(e.MaxSize),
		}), true
	}
	return submitFailure{}, false
}

func encodeCollateralFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	if e, ok := asValue[alonzo.InsufficientCollateralError](err); ok {
		return failure(3128, 17, map[string]any{
			"providedCollateral":        lovelaceUint(e.Provided),
			"minimumRequiredCollateral": lovelaceUint(e.Required),
		}), true
	}
	if e, ok := asValue[alonzo.TooManyCollateralInputsError](err); ok {
		return tooManyCollateralInputs(e.Max, e.Provided), true
	}
	if e, ok := asValue[babbage.TooManyCollateralInputsError](err); ok {
		return tooManyCollateralInputs(e.Max, e.Provided), true
	}
	if is[alonzo.NoCollateralInputsError](err) {
		return failure(3132, 14, nil), true
	}
	if is[alonzo.CollateralContainsNonAdaError](err) {
		value, ok := collateralBalance(sc)
		if !ok {
			return submitFailure{}, false
		}
		return failure(3133, 14, map[string]any{
			"unsuitableCollateralValue": value,
		}), true
	}
	if e, ok := asValue[babbage.IncorrectTotalCollateralFieldError](err); ok {
		return failure(3135, 16, map[string]any{
			"declaredTotalCollateral": lovelaceUint(e.TotalCollateral),
			"computedTotalCollateral": lovelaceUint(e.Provided),
		}), true
	}
	return submitFailure{}, false
}

//nolint:gocyclo // One flat case per ledger rule reads best as a table.
func encodeCertificateFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	if e, ok := asValue[shelley.DelegateToUnregisteredPoolError](err); ok {
		return unknownStakePool(e.PoolKeyHash), true
	}
	if e, ok := asValue[shelley.StakePoolNotRegisteredOnKeyError](err); ok {
		return unknownStakePool(e.PoolKeyHash), true
	}
	if e, ok := asValue[shelley.StakePoolRetirementWrongEpochError](err); ok {
		return failure(3142, 3, map[string]any{
			"currentEpoch":      e.CurrentEpoch,
			"declaredEpoch":     e.Supplied,
			"firstInvalidEpoch": e.LimitEpoch,
		}), true
	}
	if e, ok := asValue[shelley.StakePoolCostTooLowError](err); ok {
		return failure(3143, 3, map[string]any{
			"minimumStakePoolCost":  lovelaceUint(e.Min),
			"declaredStakePoolCost": lovelaceUint(e.Supplied),
		}), true
	}
	if e, ok := asValue[shelley.PoolMetadataHashTooBigError](err); ok {
		// Ogmios reports the size's absolute value.
		size := uint64(e.Supplied) //nolint:gosec // sign handled below
		if e.Supplied < 0 {
			size = uint64(-e.Supplied) //nolint:gosec // negated, so positive
		}
		return failure(3144, 2, map[string]any{
			"infringingStakePool": map[string]any{
				"id": poolID(e.PoolKeyHash),
			},
			"computedMetadataHashSize": bytesSize(size),
		}), true
	}
	if e, ok := asValue[shelley.StakeKeyAlreadyRegisteredError](err); ok {
		return credentialAlreadyRegistered(e.Credential), true
	}
	if e, ok := asValue[conway.StakeCredentialAlreadyRegisteredError](err); ok {
		return credentialAlreadyRegistered(e.Credential), true
	}
	if e, ok := asValue[shelley.StakeKeyNotRegisteredError](err); ok {
		return unknownCredential(e.Credential), true
	}
	if e, ok := asValue[shelley.DelegateUnregisteredStakeCredentialError](
		err,
	); ok {
		return unknownCredential(e.Credential), true
	}
	if e, ok := asValue[conway.StakeCredentialNotRegisteredError](err); ok {
		return unknownCredential(e.Credential), true
	}
	if e, ok := asValue[conway.DelegateVoteToUnregisteredDRepError](err); ok {
		return unknownCredential(e.DRepCredential), true
	}
	if e, ok := asValue[shelley.StakeKeyNonZeroAccountBalanceError](err); ok {
		return nonEmptyRewardAccount(e.Balance), true
	}
	if e, ok := asValue[conway.StakeCredentialNonZeroRewardBalanceError](
		err,
	); ok {
		return nonEmptyRewardAccount(e.Balance), true
	}
	if is[shelley.GenesisKeyNotInMappingError](err) ||
		is[shelley.DuplicateGenesisDelegateError](err) ||
		is[shelley.DuplicateGenesisVRFError](err) {
		return failure(3148, 1, nil), true
	}
	if is[shelley.MIRNegativesNotCurrentlyAllowedError](err) ||
		is[shelley.MIRTransferNotCurrentlyAllowedError](err) ||
		is[shelley.MIRProducesNegativeUpdateError](err) ||
		is[shelley.MIRCertificateTooLateinEpochError](err) ||
		is[shelley.InsufficientForInstantaneousRewardsError](err) ||
		is[shelley.InsufficientForTransferError](err) ||
		is[lcommon.MIRInsufficientGenesisSigsError](err) {
		return failure(3149, 1, nil), true
	}
	if e, ok := asValue[shelley.IncorrectWithdrawalAmountError](err); ok {
		return mapFailure(3141, 15, "incompleteWithdrawals", map[string]any{
			e.RewardAddress.String(): lovelaceUint(e.Balance),
		}), true
	}
	if e, ok := asValue[shelley.WithdrawalFromUnregisteredRewardAccountError](
		err,
	); ok {
		amount, found := withdrawalAmount(sc.tx, e.RewardAddress)
		if !found {
			return submitFailure{}, false
		}
		return mapFailure(3141, 15, "incompleteWithdrawals", map[string]any{
			e.RewardAddress.String(): lovelace(amount),
		}), true
	}
	if e, ok := asValue[conway.WithdrawalNotDelegatedToDRepError](err); ok {
		cred, found := stakeCredential(e.RewardAddress)
		if !found {
			return submitFailure{}, false
		}
		return listFailure(
			3150, 15, "marginalizedCredentials",
			[]any{cred.Credential.String()},
		), true
	}
	if e, ok := asValue[shelley.InvalidCertificateDepositError](err); ok {
		if e.Amount < 0 {
			return submitFailure{}, false
		}
		return failure(3151, 16, map[string]any{
			"providedDeposit": lovelaceUint(uint64(e.Amount)),
		}), true
	}
	if e, ok := asValue[conway.CertificateDepositIncorrectError](err); ok {
		return certificateDepositMismatch(
			e.CertificateType, e.Supplied, e.Expected,
		), true
	}
	if e, ok := asValue[conway.CertificateRefundIncorrectError](err); ok {
		return certificateDepositMismatch(
			e.CertificateType, e.Supplied, e.Expected,
		), true
	}
	if e, ok := asValue[conway.DRepAlreadyRegisteredError](err); ok {
		return failure(3152, 2, map[string]any{
			"knownDelegateRepresentative": encodeRegisteredDRep(e.Credential),
		}), true
	}
	if e, ok := asValue[conway.DRepNotRegisteredError](err); ok {
		return failure(3153, 2, map[string]any{
			"unknownDelegateRepresentative": encodeRegisteredDRep(
				e.Credential,
			),
		}), true
	}
	if e, ok := asValue[conway.NotCommitteeMemberError](err); ok {
		return unknownCommitteeMember(e.ColdCredential), true
	}
	if e, ok := asValue[conway.ResignedCommitteeMemberHotKeyError](err); ok {
		return unknownCommitteeMember(e.ColdCredential), true
	}
	if e, ok := asValue[conway.ResignedCommitteeMemberError](err); ok {
		return unknownCommitteeMember(e.ColdCredential), true
	}
	if e, ok := asValue[eras.CommitteeMemberAlreadyResignedError](err); ok {
		return unknownCommitteeMember(e.ColdCredential), true
	}
	if e, ok := asValue[shelley.VrfKeyHashAlreadyRegisteredError](err); ok {
		return vrfKeyAlreadyRegistered(e.PoolKeyHash, e.VrfKeyHash), true
	}
	return submitFailure{}, false
}

//nolint:gocyclo // One flat case per ledger rule reads best as a table.
func encodeGovernanceFailure(
	err error,
	sc submitContext,
) (submitFailure, bool) {
	if e, ok := asValue[conway.CCVotingRestrictionError](err); ok {
		voter, found := txVoter(sc.tx, e.VoterId,
			lcommon.VoterTypeConstitutionalCommitteeHotKeyHash,
			lcommon.VoterTypeConstitutionalCommitteeHotScriptHash)
		if !found {
			return submitFailure{}, false
		}
		return unauthorizedVote(voter, e.ActionId)
	}
	if e, ok := asValue[conway.StakePoolVotingRestrictionError](err); ok {
		return unauthorizedVote(lcommon.Voter{
			Type: lcommon.VoterTypeStakingPoolKeyHash,
			Hash: e.VoterId,
		}, e.ActionId)
	}
	if e, ok := asValue[conway.BootstrapVotingRestrictionError](err); ok {
		voter, found := txVoter(sc.tx, e.VoterId,
			lcommon.VoterTypeDRepKeyHash, lcommon.VoterTypeDRepScriptHash)
		if !found {
			return submitFailure{}, false
		}
		return unauthorizedVote(voter, e.ActionId)
	}
	if is[conway.UnelectedCommitteeVoterError](err) {
		// Ogmios drops the voters of this ledger failure and reports an
		// empty list.
		return listFailure(3137, 2, "unauthorizedVotes", []any{}), true
	}
	if e, ok := asValue[conway.UnknownGovActionIdError](err); ok {
		items := make([]any, 0, len(e.ActionIds))
		for _, id := range e.ActionIds {
			items = append(items, encodeGovActionID(id))
		}
		return listFailure(3138, 4, "unknownProposals", items), true
	}
	if is[conway.ProtocolParameterUpdateEmptyError](err) ||
		is[conway.ProtocolParameterUpdateFieldZeroError](err) ||
		is[conway.ConwayProtocolParameterUpdateError](err) ||
		is[conway.MalformedGovActionError](err) ||
		is[conway.MalformedConstitutionError](err) ||
		is[eras.ParameterChangeProtocolVersionError](err) ||
		is[lcommon.ProtocolParameterUpdateCostModelError](err) ||
		is[lcommon.ProtocolParameterUpdateVersionError](err) ||
		is[lcommon.ProtocolParameterUpdateDelegateError](err) ||
		is[lcommon.ProtocolParameterUpdateWitnessError](err) ||
		is[lcommon.ProtocolParameterUpdateEpochError](err) ||
		is[lcommon.ProtocolParameterUpdateDomainError](err) {
		return failure(3139, 1, nil), true
	}
	if e, ok := asValue[conway.ProposalDepositIncorrectError](err); ok {
		return failure(3155, 16, map[string]any{
			"providedDeposit": lovelaceUint(e.Supplied),
			"expectedDeposit": lovelaceUint(e.Expected),
		}), true
	}
	if e, ok := asValue[conway.ConflictingCommitteeUpdateError](err); ok {
		items := make([]any, 0, len(e.Credentials))
		for _, cred := range e.Credentials {
			items = append(items, encodeCommitteeMember(cred))
		}
		return listFailure(3156, 13, "conflictingMembers", items), true
	}
	if e, ok := asValue[conway.CommitteeMemberAlreadyExpiredError](err); ok {
		if e.Credential == nil {
			return submitFailure{}, false
		}
		return listFailure(3157, 6, "alreadyRetiredMembers", []any{
			encodeCommitteeMember(*e.Credential),
		}), true
	}
	if e, ok := asValue[lcommon.CurrentTreasuryValueMismatchError](err); ok {
		if e.Supplied == nil {
			return submitFailure{}, false
		}
		return failure(3158, 16, map[string]any{
			"providedWithdrawal": lovelace(e.Supplied),
			"computedWithdrawal": lovelaceUint(e.Expected),
		}), true
	}
	if e, ok := asValue[conway.InvalidGovActionAncestorError](err); ok {
		items := invalidPreviousProposals(sc.tx, e.ActionId)
		if len(items) == 0 {
			return submitFailure{}, false
		}
		return listFailure(
			3159, 8, "invalidOrMissingPreviousProposals", items,
		), true
	}
	if e, ok := asValue[conway.VotingOnExpiredGovActionError](err); ok {
		voter, encoded := encodeVoter(e.Voter)
		if !encoded {
			return submitFailure{}, false
		}
		return listFailure(3160, 2, "invalidVotes", []any{map[string]any{
			"proposal": encodeGovActionID(e.ActionId),
			"voter":    voter,
		}}), true
	}
	if e, ok := asValue[conway.BadHardForkProtocolVersionError](err); ok {
		return failure(3162, 1, map[string]any{
			"proposedVersion": protocolVersion(e.Supplied),
			"currentVersion":  protocolVersion(e.Expected),
		}), true
	}
	if e, ok := asValue[conway.InvalidGuardrailsScriptHashError](err); ok {
		return failure(3163, 8, map[string]any{
			"providedHash": optionalHash(e.Actual),
			"expectedHash": optionalHash(e.Expected),
		}), true
	}
	if is[conway.BootstrapDisallowedGovActionError](err) {
		return failure(3165, 1, nil), true
	}
	if e, ok := asValue[conway.UnknownVoterError](err); ok {
		voter, encoded := encodeVoter(e.Voter)
		if !encoded {
			return submitFailure{}, false
		}
		return listFailure(3167, 2, "unknownVoters", []any{voter}), true
	}
	if is[conway.EmptyTreasuryWithdrawalsError](err) ||
		is[conway.ZeroTreasuryWithdrawalAmountError](err) {
		return failure(3168, 3, nil), true
	}
	if e, ok := asValue[conway.ProposalReturnAccountDoesNotExistError](
		err,
	); ok {
		return unknownAccount(e.Address)
	}
	if e, ok := asValue[conway.TreasuryWithdrawalReturnAccountsDoNotExistError](
		err,
	); ok && len(e.Addresses) > 0 {
		// Ogmios reports the first account the ledger names.
		return unknownAccount(e.Addresses[0])
	}
	return submitFailure{}, false
}

func outsideValidityInterval(
	interval map[string]any,
	slot uint64,
) submitFailure {
	return failure(3118, 2, map[string]any{
		"validityInterval": interval,
		"currentSlot":      slot,
	})
}

// validityInterval reads a transaction's bounds. Zero is how gouroboros
// reports an absent bound.
func validityInterval(tx lcommon.Transaction) map[string]any {
	ret := map[string]any{}
	if tx == nil {
		return ret
	}
	if start := tx.ValidityIntervalStart(); start != 0 {
		ret["invalidBefore"] = start
	}
	if ttl := tx.TTL(); ttl != 0 {
		ret["invalidAfter"] = ttl
	}
	return ret
}

func networkMismatch(netID uint, kind string, entities []any) submitFailure {
	data := map[string]any{
		"expectedNetwork":   networkName(netID),
		"discriminatedType": kind,
	}
	if entities != nil {
		data["invalidEntities"] = entities
	}
	return failure(3124, 2, data)
}

func unknownStakePool(pool lcommon.PoolKeyHash) submitFailure {
	return failure(3140, 4, map[string]any{"unknownStakePool": poolID(pool)})
}

func credentialAlreadyRegistered(cred lcommon.Credential) submitFailure {
	return failure(3145, 2, encodeCredentialField("knownCredential", cred))
}

func unknownCredential(cred lcommon.Credential) submitFailure {
	return failure(3146, 2, encodeCredentialField("unknownCredential", cred))
}

func unknownAccount(addr lcommon.Address) (submitFailure, bool) {
	cred, ok := stakeCredential(addr)
	if !ok {
		return submitFailure{}, false
	}
	return unknownCredential(cred), true
}

func nonEmptyRewardAccount(balance uint64) submitFailure {
	return failure(3147, 15, map[string]any{
		"nonEmptyRewardAccountBalance": lovelaceUint(balance),
	})
}

func unknownCommitteeMember(cred lcommon.Credential) submitFailure {
	return failure(3154, 2, map[string]any{
		"unknownConstitutionalCommitteeMember": encodeCommitteeMember(cred),
	})
}

func vrfKeyAlreadyRegistered(
	pool lcommon.PoolKeyHash,
	vrf lcommon.VrfKeyHash,
) submitFailure {
	return failure(3170, 2, map[string]any{
		"poolId":                  poolID(pool),
		"alreadyRegisteredVrfKey": vrf.String(),
	})
}

// certificateDepositMismatch follows how Ogmios encodes the ledger's two
// deposit checks: a DRep certificate's mismatch reports both amounts, while
// a stake credential's DepositIncorrectDELEG and RefundIncorrectDELEG are
// reported as InvalidProtocolParametersUpdate.
func certificateDepositMismatch(
	certType lcommon.CertificateType,
	supplied, expected uint64,
) submitFailure {
	if certType == lcommon.CertificateTypeRegistrationDrep ||
		certType == lcommon.CertificateTypeDeregistrationDrep {
		return failure(3151, 16, map[string]any{
			"providedDeposit": lovelaceUint(supplied),
			"expectedDeposit": lovelaceUint(expected),
		})
	}
	return failure(3139, 1, nil)
}

func unauthorizedVote(
	voter lcommon.Voter,
	action lcommon.GovActionId,
) (submitFailure, bool) {
	encoded, ok := encodeVoter(voter)
	if !ok {
		return submitFailure{}, false
	}
	return listFailure(3137, 2, "unauthorizedVotes", []any{map[string]any{
		"proposal": encodeGovActionID(action),
		"voter":    encoded,
	}}), true
}

func protocolVersion(
	version lcommon.ProtocolParametersProtocolVersion,
) map[string]any {
	return map[string]any{"major": version.Major, "minor": version.Minor}
}

func optionalHash(hash []byte) any {
	if len(hash) == 0 {
		return nil
	}
	return hex.EncodeToString(hash)
}

func withdrawalAmount(
	tx lcommon.Transaction,
	account lcommon.Address,
) (*big.Int, bool) {
	if tx == nil {
		return nil, false
	}
	want, err := account.Bytes()
	if err != nil {
		return nil, false
	}
	for addr, amount := range tx.Withdrawals() {
		if addr == nil || amount == nil {
			continue
		}
		have, err := addr.Bytes()
		if err == nil && bytes.Equal(have, want) {
			return amount, true
		}
	}
	return nil, false
}

// missingDatum reports a spent script output whose datum the transaction
// does not supply. cardano-ledger names the datum hash the output carries,
// and reports an output that carries no datum at all as unspendable.
func missingDatum(
	input lcommon.TransactionInput,
	sc submitContext,
) (submitFailure, bool) {
	output, ok := sc.output(input)
	if !ok {
		return submitFailure{}, false
	}
	if hash := output.DatumHash(); hash != nil {
		return listFailure(
			3111, 10, "missingDatums", []any{hash.String()},
		), true
	}
	if output.Datum() == nil {
		return listFailure(3114, 4, "orphanScriptInputs", []any{
			encodeOutputReference(input),
		}), true
	}
	return submitFailure{}, false
}

// scriptPurposeItem renders the purpose a missing redeemer would have
// served, as Ogmios's ScriptPurpose. Certificate and proposal purposes would
// need Ogmios's full certificate and proposal encodings, which Dingo does not
// have, so they report false.
func scriptPurposeItem(
	tx lcommon.Transaction,
	e lcommon.MissingRedeemerForScriptError,
) (map[string]any, bool) {
	if tx == nil {
		return nil, false
	}
	switch e.RedeemerKey.Tag {
	case lcommon.RedeemerTagSpend:
		inputs := sortedInputs(tx.Inputs())
		if int(e.RedeemerKey.Index) >= len(inputs) {
			return nil, false
		}
		return map[string]any{
			"purpose": "spend",
			"outputReference": encodeOutputReference(
				inputs[e.RedeemerKey.Index],
			),
		}, true
	case lcommon.RedeemerTagMint:
		return map[string]any{
			"purpose": "mint",
			"policy":  e.ScriptHash.String(),
		}, true
	case lcommon.RedeemerTagReward:
		for addr := range tx.Withdrawals() {
			if addr == nil {
				continue
			}
			cred, ok := stakeCredential(*addr)
			if ok && cred.CredType == lcommon.CredentialTypeScriptHash &&
				cred.Credential == lcommon.CredentialHash(e.ScriptHash) {
				return map[string]any{
					"purpose":       "withdraw",
					"rewardAccount": addr.String(),
				}, true
			}
		}
	case lcommon.RedeemerTagVoting:
		voter, ok := txVoter(tx, e.ScriptHash,
			lcommon.VoterTypeConstitutionalCommitteeHotScriptHash,
			lcommon.VoterTypeDRepScriptHash)
		if !ok {
			return nil, false
		}
		issuer, ok := encodeVoter(voter)
		if !ok {
			return nil, false
		}
		return map[string]any{"purpose": "vote", "issuer": issuer}, true
	case lcommon.RedeemerTagCert, lcommon.RedeemerTagProposing:
		return nil, false
	case lcommon.RedeemerTagGuarding:
		return map[string]any{
			"purpose": "guard",
			"script":  e.ScriptHash.String(),
		}, true
	}
	return nil, false
}

// invalidSignatories checks each key witness of tx against its body and
// returns the verification keys whose signature does not verify. Dingo's
// rejection stops at the first bad signature without naming the key, while
// cardano-ledger lists every one.
func invalidSignatories(tx lcommon.Transaction) []any {
	if tx == nil || tx.Witnesses() == nil {
		return nil
	}
	hash := tx.Hash()
	if wire, ok := tx.(interface{ WireId() lcommon.Blake2b256 }); ok {
		hash = wire.WireId()
	}
	var ret []any
	for _, witness := range tx.Witnesses().Vkey() {
		if lcommon.VerifyVKeySignature(
			witness.Vkey, witness.Signature, hash[:],
		) != nil {
			ret = append(ret, hex.EncodeToString(witness.Vkey))
		}
	}
	return ret
}

// invalidMetadata reports whether err is the failure gouroboros returns for
// a metadatum over the 64-byte limit or otherwise malformed. The check
// returns a plain error, so it is identified by running the same check on
// the transaction's metadata and comparing the result.
func invalidMetadata(err error, tx lcommon.Transaction) bool {
	if tx == nil || tx.Metadata() == nil {
		return false
	}
	check := shelley.ValidateMetadataContent(tx.Metadata())
	return check != nil && err.Error() == check.Error()
}

// collateralBalance is the value a transaction's collateral puts up: its
// collateral inputs less its collateral return, as cardano-ledger reports
// for collateral holding assets other than ADA.
func collateralBalance(sc submitContext) (map[string]any, bool) {
	if sc.tx == nil {
		return nil, false
	}
	coin := new(big.Int)
	assets := map[lcommon.Blake2b224]map[cbor.ByteString]*big.Int{}
	add := func(output lcommon.TransactionOutput, sign int) {
		coin.Add(
			coin,
			new(big.Int).Mul(output.Amount(), big.NewInt(int64(sign))),
		)
		multi := output.Assets()
		if multi == nil {
			return
		}
		for _, policy := range multi.Policies() {
			if assets[policy] == nil {
				assets[policy] = map[cbor.ByteString]*big.Int{}
			}
			for _, name := range multi.Assets(policy) {
				key := cbor.NewByteString(name)
				total := assets[policy][key]
				if total == nil {
					total = new(big.Int)
				}
				delta := new(big.Int).Mul(
					multi.Asset(policy, name), big.NewInt(int64(sign)),
				)
				assets[policy][key] = total.Add(total, delta)
			}
		}
	}
	for _, input := range sc.tx.Collateral() {
		output, ok := sc.output(input)
		if !ok {
			return nil, false
		}
		add(output, 1)
	}
	if ret := sc.tx.CollateralReturn(); ret != nil {
		add(ret, -1)
	}
	value := lovelace(coin)
	for policy, names := range assets {
		tokens := map[string]any{}
		for name, quantity := range names {
			if quantity.Sign() != 0 {
				tokens[hex.EncodeToString(name.Bytes())] = jsonInteger{quantity}
			}
		}
		if len(tokens) > 0 {
			value[policy.String()] = tokens
		}
	}
	return value, true
}

func outputReferenceItems(inputs []lcommon.TransactionInput) []any {
	ret := make([]any, 0, len(inputs))
	for _, input := range encodeOutputReferences(inputs) {
		ret = append(ret, input)
	}
	return ret
}

func hashItems[T interface{ String() string }](hashes ...T) []any {
	ret := make([]any, 0, len(hashes))
	for _, hash := range hashes {
		ret = append(ret, hash.String())
	}
	return ret
}

func bytesSize(size uint64) map[string]any {
	return map[string]any{"bytes": size}
}

func networkName(id uint) string {
	if id == lcommon.AddressNetworkMainnet {
		return "mainnet"
	}
	return "testnet"
}

func addressItems(addrs []lcommon.Address) []any {
	ret := make([]any, 0, len(addrs))
	for _, addr := range addrs {
		ret = append(ret, addr.String())
	}
	return ret
}

func outputItems(outputs []lcommon.TransactionOutput) ([]any, bool) {
	encoded, err := encodeTransactionOutputs(outputs)
	if err != nil {
		return nil, false
	}
	ret := make([]any, 0, len(encoded))
	for _, output := range encoded {
		ret = append(ret, output)
	}
	return ret, true
}

func tooManyCollateralInputs(limit, provided uint) submitFailure {
	return failure(3131, 14, map[string]any{
		"maximumCollateralInputs": limit,
		"countedCollateralInputs": provided,
	})
}

func executionUnits(units lcommon.ExUnits) map[string]any {
	return map[string]any{
		"memory": jsonInteger{big.NewInt(units.Memory)},
		"cpu":    jsonInteger{big.NewInt(units.Steps)},
	}
}

// plutusLanguage names a cost model's Plutus language as Ogmios does.
// gouroboros numbers cost models from zero for Plutus V1.
func plutusLanguage(version uint) (string, bool) {
	switch version {
	case 0:
		return "plutus:v1", true
	case 1:
		return "plutus:v2", true
	case 2:
		return "plutus:v3", true
	case 3:
		return "plutus:v4", true
	}
	return "", false
}

// sortedInputs orders references as cardano-ledger's Set TxIn does: by
// transaction id, then index.
func sortedInputs(
	inputs []lcommon.TransactionInput,
) []lcommon.TransactionInput {
	ret := slices.Clone(inputs)
	compare := func(a, b lcommon.TransactionInput) int {
		return cmp.Or(
			bytes.Compare(a.Id().Bytes(), b.Id().Bytes()),
			cmp.Compare(a.Index(), b.Index()),
		)
	}
	slices.SortFunc(ret, compare)
	return slices.CompactFunc(ret, func(a, b lcommon.TransactionInput) bool {
		return compare(a, b) == 0
	})
}
