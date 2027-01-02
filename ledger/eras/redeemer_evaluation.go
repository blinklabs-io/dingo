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

package eras

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/plutigo/data"
)

// ErrRedeemerScriptMissing is a RedeemerFailure's error when no available
// Plutus script matches the script hash the redeemer's purpose names.
var ErrRedeemerScriptMissing = errors.New("could not find needed script")

// RedeemerInputNotScriptLockedError is a spending RedeemerFailure's error
// when the input the redeemer points to is not locked by a script, so no
// script can validate it.
type RedeemerInputNotScriptLockedError struct {
	// Input is the input the redeemer points to.
	Input lcommon.TransactionInput
}

// Error names the input.
func (e RedeemerInputNotScriptLockedError) Error() string {
	return fmt.Sprintf(
		"redeemer points to input %s, which is not locked by a script",
		e.Input,
	)
}

// keyLockedSpendError reports a spending purpose whose input is not locked
// by a script. Its ScriptHash is then the payment key hash, which no script
// matches; cardano-ledger needs no script for such an input, so the redeemer
// is not a missing script but one pointing at nothing the transaction needs.
func keyLockedSpendError(purpose script.ScriptPurpose) error {
	spend, ok := purpose.(script.ScriptPurposeSpending)
	if !ok || spend.Input.Output == nil {
		return nil
	}
	if _, ok := spend.Input.Output.Address().PayloadPayload().(lcommon.AddressPayloadScriptHash); ok {
		return nil
	}
	return RedeemerInputNotScriptLockedError{Input: spend.Input.Id}
}

// RedeemerFailure is a redeemer whose script could not be run or did not
// succeed during transaction evaluation.
type RedeemerFailure struct {
	// Key names the failed redeemer by tag and index.
	Key lcommon.RedeemerKey
	// Err is why the redeemer failed.
	Err error
}

// Error names the redeemer and the failure.
func (f RedeemerFailure) Error() string {
	return fmt.Sprintf(
		"%s redeemer %d: %v",
		redeemerTagName(f.Key.Tag),
		f.Key.Index,
		f.Err,
	)
}

// Unwrap returns the redeemer's failure.
func (f RedeemerFailure) Unwrap() error {
	return f.Err
}

// RedeemerEvaluationError is returned by an EvaluateTxFunc when one or more
// redeemers fail. Every redeemer is evaluated even after one fails, so the
// error lists each failure and carries the execution units of the redeemers
// that succeeded and the transaction's minimum fee.
type RedeemerEvaluationError struct {
	// Failures lists the failed redeemers, ordered by tag then index.
	Failures []RedeemerFailure
	// Evaluated holds the execution units of every redeemer that succeeded.
	Evaluated map[lcommon.RedeemerKey]lcommon.ExUnits
	// Fee is the minimum fee of the transaction with each succeeded
	// redeemer's evaluated units written into it and each failed redeemer
	// keeping the units it was submitted with, as cardano-node prices a
	// transaction whose redeemers do not all succeed.
	Fee uint64
	// ExUnits is the sum of the succeeded redeemers' execution units.
	ExUnits lcommon.ExUnits
}

// Error joins the failures' messages.
func (e *RedeemerEvaluationError) Error() string {
	msgs := make([]string, len(e.Failures))
	for i, f := range e.Failures {
		msgs[i] = f.Error()
	}
	return strings.Join(msgs, "; ")
}

// Unwrap returns the failures, so errors.Is and errors.As reach each
// redeemer's own error.
func (e *RedeemerEvaluationError) Unwrap() []error {
	ret := make([]error, len(e.Failures))
	for i, f := range e.Failures {
		ret[i] = f
	}
	return ret
}

// redeemerFailures collects per-redeemer failures while an evaluator keeps
// running the remaining redeemers.
type redeemerFailures struct {
	list []RedeemerFailure
}

func (f *redeemerFailures) add(
	tag lcommon.RedeemerTag,
	index uint32,
	err error,
) {
	f.list = append(f.list, RedeemerFailure{
		Key: lcommon.RedeemerKey{Tag: tag, Index: index},
		Err: err,
	})
}

// addExecuted records a redeemer whose script ran and failed, and returns
// total plus the units the script consumed before failing. Charging them keeps
// the budget left for later redeemers the same as if the script had succeeded.
func (f *redeemerFailures) addExecuted(
	total lcommon.ExUnits,
	used lcommon.ExUnits,
	tag lcommon.RedeemerTag,
	index uint32,
	err error,
) (lcommon.ExUnits, error) {
	f.add(tag, index, err)
	return SafeAddExUnits(total, used)
}

// result returns a *RedeemerEvaluationError when any redeemer failed, and nil
// otherwise. The error carries a copy of the succeeded redeemers' units, their
// sum, and the fee minFee prices for tx's redeemers as pricedExUnits counts
// them.
func (f *redeemerFailures) result(
	tx lcommon.Transaction,
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
	minFee func(lcommon.ExUnits) uint64,
) error {
	if len(f.list) == 0 {
		return nil
	}
	failures := slices.Clone(f.list)
	slices.SortStableFunc(failures, func(a, b RedeemerFailure) int {
		return cmp.Or(
			cmp.Compare(a.Key.Tag, b.Key.Tag),
			cmp.Compare(a.Key.Index, b.Key.Index),
		)
	})
	var total lcommon.ExUnits
	for _, units := range evaluated {
		var err error
		total, err = SafeAddExUnits(total, units)
		if err != nil {
			return fmt.Errorf("aggregate execution units: %w", err)
		}
	}
	priced, err := pricedExUnits(tx, evaluated)
	if err != nil {
		return fmt.Errorf("aggregate execution units: %w", err)
	}
	return &RedeemerEvaluationError{
		Failures:  failures,
		Evaluated: maps.Clone(evaluated),
		Fee:       minFee(priced),
		ExUnits:   total,
	}
}

// pricedExUnits sums the execution units of every redeemer in tx's witness
// set, taking a redeemer's evaluated units where it has them and its
// submitted units otherwise. The ledger prices the units the redeemers carry,
// and a failed redeemer has no evaluated units to replace its submitted ones,
// so cardano-node charges those.
func pricedExUnits(
	tx lcommon.Transaction,
	evaluated map[lcommon.RedeemerKey]lcommon.ExUnits,
) (lcommon.ExUnits, error) {
	var total lcommon.ExUnits
	witnesses := tx.Witnesses()
	if witnesses == nil {
		return total, nil
	}
	redeemers := witnesses.Redeemers()
	if redeemers == nil {
		return total, nil
	}
	for key, value := range redeemers.Iter() {
		units, ok := evaluated[key]
		if !ok {
			units = value.ExUnits
		}
		var err error
		total, err = SafeAddExUnits(total, units)
		if err != nil {
			return lcommon.ExUnits{}, err
		}
	}
	return total, nil
}

func redeemerTagName(tag lcommon.RedeemerTag) string {
	switch tag {
	case lcommon.RedeemerTagSpend:
		return "spend"
	case lcommon.RedeemerTagMint:
		return "mint"
	case lcommon.RedeemerTagCert:
		return "cert"
	case lcommon.RedeemerTagReward:
		return "reward"
	case lcommon.RedeemerTagVoting:
		return "vote"
	case lcommon.RedeemerTagProposing:
		return "propose"
	case lcommon.RedeemerTagGuarding:
		return "guard"
	}
	return fmt.Sprintf("tag %d", tag)
}

// evaluationRedeemer is a witness redeemer and the script purpose it points
// to, or a nil purpose when it points to nothing.
type evaluationRedeemer struct {
	redeemer script.Redeemer
	purpose  script.ScriptPurpose
}

// evaluationRedeemers lists the transaction's redeemers in (tag, index)
// order, the order the shared execution budget is charged in. Each purpose is
// resolved on its own, so a redeemer that points to nothing is reported
// against that redeemer while the others still evaluate.
func evaluationRedeemers(
	tx lcommon.Transaction,
	resolvedInputs map[string]lcommon.Utxo,
	protocolMajor uint,
) []evaluationRedeemer {
	witnesses := tx.Witnesses()
	if witnesses == nil {
		return nil
	}
	redeemers := witnesses.Redeemers()
	if redeemers == nil {
		return nil
	}
	witnessDatums := make(map[lcommon.Blake2b256]*lcommon.Datum)
	plutusData := witnesses.PlutusData()
	for i := range plutusData {
		witnessDatums[plutusData[i].Hash()] = &plutusData[i]
	}
	var assetMint lcommon.MultiAsset[lcommon.MultiAssetTypeMint]
	if mint := tx.AssetMint(); mint != nil {
		assetMint = *mint
	}
	inputs := script.SortInputs(tx.Inputs())
	var ret []evaluationRedeemer
	for key, value := range redeemers.Iter() {
		purpose, _ := buildConwayScriptPurpose(
			key,
			resolvedInputs,
			inputs,
			assetMint,
			tx.Certificates(),
			tx.Withdrawals(),
			tx.VotingProcedures(),
			tx.ProposalProcedures(),
			witnessDatums,
			protocolMajor,
		)
		ret = append(ret, evaluationRedeemer{
			redeemer: script.Redeemer{
				Tag:     key.Tag,
				Index:   key.Index,
				Data:    data.NormalizeShared(value.Data.Data),
				ExUnits: value.ExUnits,
			},
			purpose: purpose,
		})
	}
	slices.SortFunc(ret, func(a, b evaluationRedeemer) int {
		return cmp.Or(
			cmp.Compare(a.redeemer.Tag, b.redeemer.Tag),
			cmp.Compare(a.redeemer.Index, b.redeemer.Index),
		)
	})
	return ret
}

// redeemerScript returns the script a redeemer's purpose runs, or nil when
// scripts holds none for hash or holds a native script. A native script runs
// without a redeemer, and cardano-node looks for the redeemer's script among
// Plutus scripts alone, so it reports a redeemer whose purpose a native script
// governs as missing its script rather than failing the whole evaluation.
func redeemerScript(
	scripts map[lcommon.ScriptHash]lcommon.Script,
	hash lcommon.ScriptHash,
) lcommon.Script {
	switch s := scripts[hash].(type) {
	case lcommon.NativeScript, *lcommon.NativeScript:
		return nil
	default:
		return s
	}
}

// addUnmatched records a redeemer that points to no script purpose.
func (f *redeemerFailures) addUnmatched(r script.Redeemer) {
	f.add(r.Tag, r.Index, script.UnmatchedRedeemerError{
		RedeemerKey: lcommon.RedeemerKey{Tag: r.Tag, Index: r.Index},
	})
}

// addContextError records err against r and returns true when err is a
// script context construction failure. cardano-node reports one as that
// redeemer's translation error and charges it no execution units.
func (f *redeemerFailures) addContextError(
	r script.Redeemer,
	err error,
) bool {
	if _, ok := errors.AsType[lcommon.ScriptContextConstructionError](
		err,
	); !ok {
		return false
	}
	f.add(r.Tag, r.Index, err)
	return true
}
