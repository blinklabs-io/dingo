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
	"errors"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

// donationTx is a mock transaction carrying a treasury donation.
type donationTx struct {
	*mockConwayFeeTx
	donation *big.Int
}

func (m *donationTx) Donation() *big.Int {
	return m.donation
}

func plutusContextTestParams(t *testing.T) *conway.ConwayProtocolParameters {
	t.Helper()
	return &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{Major: 10},
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
			1: defaultMachineCostModel(t, lang.LanguageVersionV2),
			2: defaultMachineCostModel(t, lang.LanguageVersionV3),
		},
		MaxTxExUnits: lcommon.ExUnits{Memory: 10_000_000, Steps: 1_000_000_000},
	}
}

func passingSpendScripts(t *testing.T) (v1, v2, v3 lcommon.Script) {
	t.Helper()
	return lcommon.PlutusV1Script(
			evalSpendScript(t, lang.LanguageVersionV1, 2, false),
		),
		lcommon.PlutusV2Script(
			evalSpendScript(t, lang.LanguageVersionV1, 2, false),
		),
		lcommon.PlutusV3Script(
			evalSpendScript(t, lang.LanguageVersion{1, 1, 0}, 1, false),
		)
}

// requireSpendTranslationError checks that exactly the spend redeemers in
// failed failed, each with a script context translation error matching want,
// and that every other spend redeemer evaluated.
func requireSpendTranslationError(
	t *testing.T,
	err error,
	want any,
	scriptCount int,
	failed ...uint32,
) {
	t.Helper()
	evalErr, ok := errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Len(t, evalErr.Failures, len(failed), "%v", err)
	for i, index := range failed {
		f := evalErr.Failures[i]
		require.Equal(
			t,
			lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: index},
			f.Key,
		)
		require.ErrorAs(t, f.Err, new(conway.ScriptContextConstructionError))
		require.ErrorAs(t, f.Err, want)
		require.NotContains(t, evalErr.Evaluated, f.Key)
	}
	require.Len(t, evalErr.Evaluated, scriptCount-len(failed))
}

// cardano-node cannot translate the script context of a PlutusV1 redeemer
// when the transaction carries an inline datum anywhere, and of a PlutusV1 or
// PlutusV2 redeemer when it donates to the treasury. Each such redeemer fails
// on its own with no execution units, while a PlutusV3 redeemer of the same
// transaction still evaluates.
func TestEvaluateTxConwayRejectsUntranslatablePlutusV1V2Context(
	t *testing.T,
) {
	t.Parallel()
	pp := plutusContextTestParams(t)
	v1, v2, v3 := passingSpendScripts(t)
	inlineDatumOutput := newBabbageInlineDatumOutput(t, newTestKeyAddress(t))
	extraInput := newTestInput(0x09, 0)

	t.Run("another input has an inline datum", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1, v3})
		tx.inputs = append(tx.inputs, extraInput)
		ls.addUtxo(extraInput, inlineDatumOutput)
		_, _, _, err := EvaluateTxConway(tx, ls, pp)
		requireSpendTranslationError(
			t,
			err,
			new(lcommon.InlineDatumsNotSupportedError),
			2,
			0,
		)
	})
	t.Run("reference input has an inline datum", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1, v3})
		tx.referenceInputs = []lcommon.TransactionInput{extraInput}
		ls.addUtxo(extraInput, inlineDatumOutput)
		_, _, _, err := EvaluateTxConway(tx, ls, pp)
		requireSpendTranslationError(
			t,
			err,
			new(lcommon.InlineDatumsNotSupportedError),
			2,
			0,
		)
	})
	t.Run("output has an inline datum", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1, v3})
		tx.outputs = []lcommon.TransactionOutput{inlineDatumOutput}
		_, _, _, err := EvaluateTxConway(tx, ls, pp)
		requireSpendTranslationError(
			t,
			err,
			new(lcommon.InlineDatumsNotSupportedError),
			2,
			0,
		)
	})
	t.Run("PlutusV2 inline datum is translatable", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v2})
		tx.outputs = []lcommon.TransactionOutput{inlineDatumOutput}
		_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 1)
	})
	t.Run("treasury donation", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1, v2, v3})
		_, _, _, err := EvaluateTxConway(
			&donationTx{mockConwayFeeTx: tx, donation: big.NewInt(1_000_000)},
			ls,
			pp,
		)
		requireSpendTranslationError(
			t,
			err,
			new(conway.TreasuryDonationWithPlutusV1V2Error),
			3,
			0,
			1,
		)
	})
}

// The transactions cardano-node evaluates successfully stay successful.
func TestEvaluateTxConwayTranslatablePlutusContexts(t *testing.T) {
	t.Parallel()
	pp := plutusContextTestParams(t)
	v1, v2, v3 := passingSpendScripts(t)
	refInput := newTestInput(0x09, 0)

	t.Run("plain PlutusV1 spend", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1})
		_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 1)
	})
	t.Run("PlutusV1 spend with a reference input", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1})
		tx.referenceInputs = []lcommon.TransactionInput{refInput}
		ls.addUtxo(refInput, newTestOutput(1_000_000))
		_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 1)
	})
	t.Run("PlutusV1 spend with a reference script", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1})
		tx.referenceInputs = []lcommon.TransactionInput{refInput}
		ls.addUtxo(refInput, testScriptOutput{
			testOutput: newTestOutput(1_000_000),
			scriptRef:  v3,
		})
		_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 1)
	})
	for name, mintScript := range map[string]lcommon.Script{
		"PlutusV1 mint": v1,
		"PlutusV2 mint": v2,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			tx, input := newContextMintTx(t, mintScript, true, nil, nil, nil)
			ls := newMockLedgerState()
			ls.addUtxo(input, newTestOutput(10_000_000))
			_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
			require.NoError(t, err)
			require.Len(t, perRedeemer, 1)
		})
	}
	t.Run("PlutusV3 spend with a treasury donation", func(t *testing.T) {
		t.Parallel()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v3})
		_, _, perRedeemer, err := EvaluateTxConway(
			&donationTx{mockConwayFeeTx: tx, donation: big.NewInt(1_000_000)},
			ls,
			pp,
		)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 1)
	})
}

// In Babbage a PlutusV1 script context also cannot carry a reference input.
func TestEvaluateTxBabbageRejectsUntranslatablePlutusV1Context(t *testing.T) {
	t.Parallel()
	pp := &babbage.BabbageProtocolParameters{
		ProtocolMajor: 7,
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10_000_000,
			Steps:  1_000_000_000,
		},
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
			1: defaultMachineCostModel(t, lang.LanguageVersionV2),
		},
	}
	v1, v2, _ := passingSpendScripts(t)
	refInput := newTestInput(0x09, 0)
	newTx := func(t *testing.T) (*mockConwayFeeTx, *mockLedgerState) {
		t.Helper()
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{v1, v2})
		tx.txType = babbage.TxTypeBabbage
		return tx, ls
	}

	t.Run("output has an inline datum", func(t *testing.T) {
		t.Parallel()
		tx, ls := newTx(t)
		tx.outputs = []lcommon.TransactionOutput{
			newBabbageInlineDatumOutput(t, newTestKeyAddress(t)),
		}
		_, _, _, err := EvaluateTxBabbage(tx, ls, pp)
		requireSpendTranslationError(
			t,
			err,
			new(lcommon.InlineDatumsNotSupportedError),
			2,
			0,
		)
	})
	t.Run("reference input", func(t *testing.T) {
		t.Parallel()
		tx, ls := newTx(t)
		tx.referenceInputs = []lcommon.TransactionInput{refInput}
		ls.addUtxo(refInput, newTestOutput(1_000_000))
		_, _, _, err := EvaluateTxBabbage(tx, ls, pp)
		requireSpendTranslationError(
			t,
			err,
			new(babbage.PlutusV1ReferenceInputsNotSupportedError),
			2,
			0,
		)
	})
	t.Run("plain spends", func(t *testing.T) {
		t.Parallel()
		tx, ls := newTx(t)
		_, _, perRedeemer, err := EvaluateTxBabbage(tx, ls, pp)
		require.NoError(t, err)
		require.Len(t, perRedeemer, 2)
	})
}
