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

package mempool

import (
	"fmt"
	"math"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/utxoref"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
)

// txMeasures is what a transaction counts against the mempool's capacity
// besides its bytes. Neither part changes once the transaction is admitted:
// redeemer budgets are part of the transaction, and an output it spends or
// references never changes, so admission measures it once.
type txMeasures struct {
	exUnitsMemory         uint64
	exUnitsSteps          uint64
	referenceScriptsBytes uint64
}

// measuredBodies returns the transaction bodies whose inputs and reference
// inputs carry reference scripts the transaction is charged for: its own
// and, from Dijkstra on, those of its sub-transactions, as the ledger's
// minimum-fee rule charges them.
func measuredBodies(tx gledger.Transaction) []lcommon.TransactionBody {
	return append(
		[]lcommon.TransactionBody{tx},
		lcommon.SubTransactionBodiesFromTransaction(tx)...,
	)
}

// measuresReferenceScripts reports whether the reference mempool measures a
// transaction of txType in reference-script bytes: it does from Conway on.
func measuresReferenceScripts(txType uint) bool {
	return txType >= conway.EraIdConway
}

// admissionLookupInputs lists every input admission reads an output for:
// the consumed inputs the address index needs and, for an era measured in
// reference-script bytes, the inputs and reference inputs of each measured
// body.
func admissionLookupInputs(
	tx gledger.Transaction,
	txType uint,
) []lcommon.TransactionInput {
	inputs := tx.Consumed()
	if !measuresReferenceScripts(txType) {
		return inputs
	}
	for _, body := range measuredBodies(tx) {
		inputs = append(inputs, body.Inputs()...)
		inputs = append(inputs, body.ReferenceInputs()...)
	}
	return inputs
}

// admissionUtxoState resolves outputs from what admission read: pool
// outputs, then confirmed outputs. An output a pool transaction consumed, or
// one in neither set, resolves without a script, so it adds nothing to a
// measure, as an output absent from the reference mempool's UTxO adds nothing
// to txNonDistinctRefScriptsSize.
type admissionUtxoState struct {
	consumed map[utxoref.Key]struct{}
	created  map[utxoref.Key]lcommon.Utxo
	resolved map[utxoref.Key]lcommon.TransactionOutput
}

func (s admissionUtxoState) UtxoById(
	input lcommon.TransactionInput,
) (lcommon.Utxo, error) {
	key := utxoref.ForInput(input)
	if _, ok := s.consumed[key]; ok {
		return lcommon.Utxo{Id: input}, nil
	}
	if utxo, ok := s.created[key]; ok {
		return utxo, nil
	}
	return lcommon.Utxo{Id: input, Output: s.resolved[key]}, nil
}

// measureAdmission resolves the confirmed outputs admission reads for tx and
// measures tx against them, the pool outputs in created and the pool's spent
// set in consumed.
func measureAdmission(
	tx gledger.Transaction,
	txType uint,
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
	resolve func([]models.UtxoId) ([]models.Utxo, error),
) (map[utxoref.Key]lcommon.TransactionOutput, txMeasures, error) {
	resolved, err := resolveConfirmedOutputs(
		admissionLookupInputs(tx, txType),
		created,
		resolve,
	)
	if err != nil {
		return nil, txMeasures{}, err
	}
	measures, err := measureTransaction(tx, txType, consumed, created, resolved)
	if err != nil {
		return nil, txMeasures{}, err
	}
	return resolved, measures, nil
}

// measureTransaction returns tx's measures, as the reference mempool's
// txMeasure takes them: the execution units its redeemers declare, and the
// size of the reference scripts at its inputs and reference inputs
// (txNonDistinctRefScriptsSize), resolved against the outputs admission
// read for the validation verdict.
func measureTransaction(
	tx gledger.Transaction,
	txType uint,
	consumed map[utxoref.Key]struct{},
	created map[utxoref.Key]lcommon.Utxo,
	resolved map[utxoref.Key]lcommon.TransactionOutput,
) (txMeasures, error) {
	var ret txMeasures
	witnessSets := append(
		[]lcommon.TransactionWitnessSet{tx.Witnesses()},
		lcommon.SubTransactionWitnessSetsFromTransaction(tx)...,
	)
	for _, wits := range witnessSets {
		if wits == nil {
			continue
		}
		redeemers := wits.Redeemers()
		if redeemers == nil {
			continue
		}
		for _, val := range redeemers.Iter() {
			ret.exUnitsMemory = saturatingAdd(
				ret.exUnitsMemory, nonNegative(val.ExUnits.Memory),
			)
			ret.exUnitsSteps = saturatingAdd(
				ret.exUnitsSteps, nonNegative(val.ExUnits.Steps),
			)
		}
	}
	if !measuresReferenceScripts(txType) {
		return ret, nil
	}
	state := admissionUtxoState{
		consumed: consumed,
		created:  created,
		resolved: resolved,
	}
	for _, body := range measuredBodies(tx) {
		size, err := lcommon.ConsumedReferenceScriptSize(body, state)
		if err != nil {
			return txMeasures{}, fmt.Errorf(
				"measure reference scripts: %w",
				err,
			)
		}
		ret.referenceScriptsBytes = saturatingAdd(
			ret.referenceScriptsBytes, size,
		)
	}
	return ret, nil
}

func nonNegative(v int64) uint64 {
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func saturatingAdd(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}
