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
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/cek"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

// Phase-2 validation must stop a script when it exhausts the redeemer's
// declared budget. Running it to the protocol transaction limit and comparing
// afterwards lets a transaction declared invalid force transaction-limit work
// per script while only its declared units are charged to the block budget
// and the fee. The machine's budget error, not a post-hoc comparison, is the
// evidence that the declared budget was the machine limit.
//
// Not t.Parallel: this test swaps the package-level validation rule sets.
func TestPlutusPhase2LimitsExecutionToDeclaredBudget(t *testing.T) {
	origAlonzo := alonzoUtxoValidationRules
	origBabbage := babbageUtxoValidationRules
	origAll := conwayUtxoValidationRules
	origPhase1 := conwayPhase1UtxoValidationRules
	t.Cleanup(func() {
		alonzoUtxoValidationRules = origAlonzo
		babbageUtxoValidationRules = origBabbage
		conwayUtxoValidationRules = origAll
		conwayPhase1UtxoValidationRules = origPhase1
	})
	alonzoUtxoValidationRules = nil
	babbageUtxoValidationRules = nil
	conwayUtxoValidationRules = nil
	conwayPhase1UtxoValidationRules = nil

	maxTx := lcommon.ExUnits{Steps: 10_000_000, Memory: 10_000_000}
	// Full cost of the validity-outcome script under
	// syntheticFullCostModel, trailing step batch included.
	exactCost := lcommon.ExUnits{Steps: 800, Memory: 800}
	tests := []struct {
		name     string
		version  lang.LanguageVersion
		validate func(lcommon.Transaction) error
	}{
		{
			"alonzo Plutus V1",
			lang.LanguageVersionV1,
			func(tx lcommon.Transaction) error {
				return ValidateTxAlonzo(tx, 0, newMockLedgerState(),
					&alonzo.AlonzoProtocolParameters{
						ProtocolMajor: 5,
						MaxTxExUnits:  maxTx,
						CostModels: map[uint][]int64{
							0: syntheticFullCostModel(
								t,
								lang.LanguageVersionV1,
							),
						},
					})
			},
		},
		{
			"babbage Plutus V1",
			lang.LanguageVersionV1,
			func(tx lcommon.Transaction) error {
				return ValidateTxBabbage(tx, 0, newMockLedgerState(),
					&babbage.BabbageProtocolParameters{
						ProtocolMajor: 7,
						MaxTxExUnits:  maxTx,
						CostModels: map[uint][]int64{
							0: syntheticFullCostModel(
								t,
								lang.LanguageVersionV1,
							),
						},
					})
			},
		},
		{
			"babbage Plutus V2",
			lang.LanguageVersionV2,
			func(tx lcommon.Transaction) error {
				return ValidateTxBabbage(tx, 0, newMockLedgerState(),
					&babbage.BabbageProtocolParameters{
						ProtocolMajor: 7,
						MaxTxExUnits:  maxTx,
						CostModels: map[uint][]int64{
							1: syntheticFullCostModel(
								t,
								lang.LanguageVersionV2,
							),
						},
					})
			},
		},
		{
			"conway Plutus V1",
			lang.LanguageVersionV1,
			func(tx lcommon.Transaction) error {
				return ValidateTxConway(tx, 0, newMockLedgerState(),
					&conway.ConwayProtocolParameters{
						ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
							Major: 9,
						},
						MaxTxExUnits: maxTx,
						CostModels: map[uint][]int64{
							0: syntheticFullCostModel(
								t,
								lang.LanguageVersionV1,
							),
						},
					})
			},
		},
		{
			"conway Plutus V2",
			lang.LanguageVersionV2,
			func(tx lcommon.Transaction) error {
				return ValidateTxConway(tx, 0, newMockLedgerState(),
					&conway.ConwayProtocolParameters{
						ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
							Major: 9,
						},
						MaxTxExUnits: maxTx,
						CostModels: map[uint][]int64{
							1: syntheticFullCostModel(
								t,
								lang.LanguageVersionV2,
							),
						},
					})
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tx := newConwayValidityOutcomeTx(
				t, true, test.version, false, lcommon.ExUnits{},
			)
			err := test.validate(tx)
			var scriptErr conway.PlutusScriptFailedError
			require.ErrorAs(t, err, &scriptErr)
			var budgetErr *cek.BudgetError
			require.ErrorAs(
				t,
				scriptErr.Err,
				&budgetErr,
				"script ran past its declared budget: %v",
				scriptErr.Err,
			)
			require.Equal(t, cek.ErrCodeBudgetExhausted, budgetErr.Code)

			// The declared budget is the machine limit, not a margin: the
			// script's exact cost passes, and one unit less in either
			// dimension fails on the trailing step batch.
			exactTx := newConwayValidityOutcomeTx(
				t, true, test.version, false, exactCost,
			)
			require.NoError(t, test.validate(exactTx))
			for _, short := range []lcommon.ExUnits{
				{Steps: exactCost.Steps - 1, Memory: exactCost.Memory},
				{Steps: exactCost.Steps, Memory: exactCost.Memory - 1},
			} {
				shortTx := newConwayValidityOutcomeTx(
					t, true, test.version, false, short,
				)
				err := test.validate(shortTx)
				require.ErrorAs(t, err, &scriptErr, "declared %+v", short)
				require.ErrorAs(t, scriptErr.Err, &budgetErr)
			}
		})
	}
}
