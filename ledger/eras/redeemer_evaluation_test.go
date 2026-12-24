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

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/common/script"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/require"
)

// evalSpendScript encodes a validator taking params arguments that returns
// unit, or fails when fail is set.
//
// params must be the number of arguments the evaluator applies. The fixture
// outputs carry no datum, so a PlutusV1/V2 spend receives the redeemer and the
// context (two) and a PlutusV3 spend the context alone (one). A PlutusV1/V2
// script left partially applied returns a lambda, which counts as success, so
// a wrong count would hide the failing case.
func evalSpendScript(
	t *testing.T,
	version lang.LanguageVersion,
	params int,
	fail bool,
) []byte {
	t.Helper()
	var term syn.Term[syn.DeBruijn] = &syn.Constant{Con: &syn.Unit{}}
	if fail {
		term = &syn.Error{}
	}
	return encodeSpendScript(t, version, params, term)
}

// evalExhaustScript encodes a validator taking params arguments that loops
// until it has consumed its whole budget.
func evalExhaustScript(
	t *testing.T,
	version lang.LanguageVersion,
	params int,
) []byte {
	t.Helper()
	selfApply := &syn.Lambda[syn.DeBruijn]{
		Body: &syn.Apply[syn.DeBruijn]{
			Function: &syn.Var[syn.DeBruijn]{Name: 1},
			Argument: &syn.Var[syn.DeBruijn]{Name: 1},
		},
	}
	return encodeSpendScript(
		t,
		version,
		params,
		&syn.Apply[syn.DeBruijn]{Function: selfApply, Argument: selfApply},
	)
}

func encodeSpendScript(
	t *testing.T,
	version lang.LanguageVersion,
	params int,
	term syn.Term[syn.DeBruijn],
) []byte {
	t.Helper()
	for range params {
		term = &syn.Lambda[syn.DeBruijn]{Body: term}
	}
	flat, err := syn.Encode(&syn.Program[syn.DeBruijn]{
		Version: version,
		Term:    term,
	})
	require.NoError(t, err)
	scriptBytes, err := cbor.Encode(flat)
	require.NoError(t, err)
	return scriptBytes
}

// newSpendOutcomeTx builds a transaction spending one script input per entry
// of scripts, spend redeemer i guarding input i.
func newSpendOutcomeTx(
	t *testing.T,
	scripts []lcommon.Script,
) (*mockConwayFeeTx, *mockLedgerState) {
	t.Helper()
	witnesses := &mockWitnessSet{}
	redeemers := &mockRedeemers{}
	ls := newMockLedgerState()
	ls.networkId = uint(lcommon.AddressNetworkTestnet)
	inputs := make([]lcommon.TransactionInput, len(scripts))
	for i, s := range scripts {
		switch s := s.(type) {
		case lcommon.PlutusV1Script:
			witnesses.plutusV1Scripts = append(witnesses.plutusV1Scripts, s)
		case lcommon.PlutusV2Script:
			witnesses.plutusV2Scripts = append(witnesses.plutusV2Scripts, s)
		case lcommon.PlutusV3Script:
			witnesses.plutusV3Scripts = append(witnesses.plutusV3Scripts, s)
		default:
			t.Fatalf("unsupported script %T", s)
		}
		redeemers.entries = append(redeemers.entries, struct {
			key lcommon.RedeemerKey
			val lcommon.RedeemerValue
		}{
			key: lcommon.RedeemerKey{
				Tag:   lcommon.RedeemerTagSpend,
				Index: uint32(i), // nolint:gosec
			},
			val: lcommon.RedeemerValue{
				Data: lcommon.Datum{Data: data.NewConstr(0)},
			},
		})
		// Inputs are ordered by transaction ID, so input i is spend i.
		inputs[i] = newTestInput(byte(i+1), 0)
		ls.addUtxo(inputs[i], testAddressOutput{
			testOutput: newTestOutput(10_000_000),
			addr:       newTestScriptAddress(t, s),
		})
	}
	witnesses.redeemers = redeemers
	return &mockConwayFeeTx{
		mockFeeTx: mockFeeTx{
			txType:    txTypeAlonzo,
			fee:       big.NewInt(0),
			witnesses: witnesses,
		},
		inputs: inputs,
	}, ls
}

type spendOutcomeEvaluator func(
	t *testing.T,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) (map[lcommon.RedeemerKey]lcommon.ExUnits, error)

// requireRedeemerFailuresReported evaluates a passing spend 0 with a failing
// spend 1, and a lone failing spend 0. Each failure names its own redeemer,
// and a failure does not stop or hide the redeemers that succeeded. A spend 0
// that exhausts the transaction budget before failing leaves none for a
// passing spend 1: a failed script's consumption counts against the budget
// the later redeemers share.
func requireRedeemerFailuresReported(
	t *testing.T,
	pass, fail, exhaust lcommon.Script,
	eval spendOutcomeEvaluator,
) {
	t.Helper()
	spend := func(i uint32) lcommon.RedeemerKey {
		return lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: i}
	}

	tx, ls := newSpendOutcomeTx(t, []lcommon.Script{pass, fail})
	perRedeemer, err := eval(t, tx, ls)
	require.Error(t, err)
	evalErr, ok := errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Len(t, evalErr.Failures, 1)
	require.Equal(t, spend(1), evalErr.Failures[0].Key)
	require.ErrorContains(t, err, "spend redeemer 1: ")
	require.Len(t, evalErr.Evaluated, 1)
	require.Contains(t, evalErr.Evaluated, spend(0))
	require.NotZero(t, evalErr.Evaluated[spend(0)].Steps)
	require.Nil(t, perRedeemer)

	tx, ls = newSpendOutcomeTx(t, []lcommon.Script{fail})
	_, err = eval(t, tx, ls)
	evalErr, ok = errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Len(t, evalErr.Failures, 1)
	require.Equal(t, spend(0), evalErr.Failures[0].Key)
	require.Empty(t, evalErr.Evaluated)

	tx, ls = newSpendOutcomeTx(t, []lcommon.Script{pass})
	perRedeemer, err = eval(t, tx, ls)
	require.NoError(t, err)
	require.Contains(t, perRedeemer, spend(0))
	require.NotZero(t, perRedeemer[spend(0)].Steps)

	tx, ls = newSpendOutcomeTx(t, []lcommon.Script{exhaust, pass})
	_, err = eval(t, tx, ls)
	evalErr, ok = errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Len(t, evalErr.Failures, 2, "%v", err)
	require.Equal(t, spend(0), evalErr.Failures[0].Key)
	require.Equal(t, spend(1), evalErr.Failures[1].Key)
	require.Empty(t, evalErr.Evaluated)
}

func TestRedeemerFailureNamesTag(t *testing.T) {
	t.Parallel()
	for tag, want := range map[lcommon.RedeemerTag]string{
		lcommon.RedeemerTagSpend:     "spend redeemer 3: boom",
		lcommon.RedeemerTagMint:      "mint redeemer 3: boom",
		lcommon.RedeemerTagCert:      "cert redeemer 3: boom",
		lcommon.RedeemerTagReward:    "reward redeemer 3: boom",
		lcommon.RedeemerTagVoting:    "vote redeemer 3: boom",
		lcommon.RedeemerTagProposing: "propose redeemer 3: boom",
		lcommon.RedeemerTagGuarding:  "guard redeemer 3: boom",
		lcommon.RedeemerTag(99):      "tag 99 redeemer 3: boom",
	} {
		f := RedeemerFailure{
			Key: lcommon.RedeemerKey{Tag: tag, Index: 3},
			Err: errors.New("boom"),
		}
		require.Equal(t, want, f.Error())
	}
}

func TestEvaluateTxConwayReportsEachFailedRedeemer(t *testing.T) {
	t.Parallel()
	v3 := lang.LanguageVersion{1, 1, 0}
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: lcommon.ProtocolVersionVanRossem,
		},
		CostModels: map[uint][]int64{
			2: defaultMachineCostModel(t, lang.LanguageVersionV3),
		},
		MaxTxExUnits: lcommon.ExUnits{Memory: 10_000_000, Steps: 1_000_000_000},
	}
	requireRedeemerFailuresReported(
		t,
		lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, false)),
		lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, true)),
		lcommon.PlutusV3Script(evalExhaustScript(t, v3, 1)),
		func(
			t *testing.T,
			tx lcommon.Transaction,
			ls lcommon.LedgerState,
		) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
			_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
			return perRedeemer, err
		},
	)
}

func TestEvaluateTxBabbageReportsEachFailedRedeemer(t *testing.T) {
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
	eval := func(
		t *testing.T,
		tx lcommon.Transaction,
		ls lcommon.LedgerState,
	) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
		_, _, perRedeemer, err := EvaluateTxBabbage(tx, ls, pp)
		return perRedeemer, err
	}
	t.Run("v1", func(t *testing.T) {
		t.Parallel()
		requireRedeemerFailuresReported(
			t,
			lcommon.PlutusV1Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
			lcommon.PlutusV1Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, true),
			),
			lcommon.PlutusV1Script(
				evalExhaustScript(t, lang.LanguageVersionV1, 2),
			),
			eval,
		)
	})
	t.Run("v2", func(t *testing.T) {
		t.Parallel()
		requireRedeemerFailuresReported(
			t,
			lcommon.PlutusV2Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
			lcommon.PlutusV2Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, true),
			),
			lcommon.PlutusV2Script(
				evalExhaustScript(t, lang.LanguageVersionV1, 2),
			),
			eval,
		)
	})
}

func TestEvaluateTxAlonzoReportsEachFailedRedeemer(t *testing.T) {
	t.Parallel()
	pp := &alonzo.AlonzoProtocolParameters{
		ProtocolMajor: 6,
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10_000_000,
			Steps:  1_000_000_000,
		},
		CostModels: map[uint][]int64{
			0: defaultMachineCostModel(t, lang.LanguageVersionV1),
		},
	}
	requireRedeemerFailuresReported(
		t,
		lcommon.PlutusV1Script(
			evalSpendScript(t, lang.LanguageVersionV1, 2, false),
		),
		lcommon.PlutusV1Script(
			evalSpendScript(t, lang.LanguageVersionV1, 2, true),
		),
		lcommon.PlutusV1Script(
			evalExhaustScript(t, lang.LanguageVersionV1, 2),
		),
		func(
			t *testing.T,
			tx lcommon.Transaction,
			ls lcommon.LedgerState,
		) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
			_, _, perRedeemer, err := EvaluateTxAlonzo(tx, ls, pp)
			return perRedeemer, err
		},
	)
}

// addDanglingSpendRedeemer adds a spend redeemer at index, which must not
// name an input of tx.
func addDanglingSpendRedeemer(tx *mockConwayFeeTx, index uint32) {
	witnesses := tx.witnesses.(*mockWitnessSet)
	redeemers := witnesses.redeemers.(*mockRedeemers)
	redeemers.entries = append(redeemers.entries, struct {
		key lcommon.RedeemerKey
		val lcommon.RedeemerValue
	}{
		key: lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: index},
	})
}

// requireDanglingRedeemerReported evaluates a spend 0 beside a spend 5 that
// names no input. Like cardano-node, spend 5 fails on its own and spend 0,
// whose script context lists every redeemer and so cannot be built, fails
// with a translation error, instead of one error naming no redeemer.
func requireDanglingRedeemerReported(
	t *testing.T,
	pass lcommon.Script,
	eval spendOutcomeEvaluator,
) {
	t.Helper()
	tx, ls := newSpendOutcomeTx(t, []lcommon.Script{pass})
	addDanglingSpendRedeemer(tx, 5)
	_, err := eval(t, tx, ls)
	evalErr, ok := errors.AsType[*RedeemerEvaluationError](err)
	require.True(t, ok, "want *RedeemerEvaluationError, got %T: %v", err, err)
	require.Len(t, evalErr.Failures, 2, "%v", err)
	spend0, spend5 := evalErr.Failures[0], evalErr.Failures[1]
	require.Equal(
		t,
		lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 0},
		spend0.Key,
	)
	require.ErrorAs(t, spend0.Err, new(conway.ScriptContextConstructionError))
	require.Equal(
		t,
		lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 5},
		spend5.Key,
	)
	require.ErrorAs(t, spend5.Err, new(script.UnmatchedRedeemerError))
	require.Empty(t, evalErr.Evaluated)
}

func TestEvaluateTxConwayReportsDanglingRedeemerPerRedeemer(t *testing.T) {
	t.Parallel()
	v3 := lang.LanguageVersion{1, 1, 0}
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: lcommon.ProtocolVersionVanRossem,
		},
		CostModels: map[uint][]int64{
			2: defaultMachineCostModel(t, lang.LanguageVersionV3),
		},
		MaxTxExUnits: lcommon.ExUnits{Memory: 10_000_000, Steps: 1_000_000_000},
	}
	requireDanglingRedeemerReported(
		t,
		lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, false)),
		func(
			t *testing.T,
			tx lcommon.Transaction,
			ls lcommon.LedgerState,
		) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
			_, _, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
			return perRedeemer, err
		},
	)
}

func TestEvaluateTxBabbageReportsDanglingRedeemerPerRedeemer(t *testing.T) {
	t.Parallel()
	pp := &babbage.BabbageProtocolParameters{
		ProtocolMajor: 7,
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10_000_000,
			Steps:  1_000_000_000,
		},
		CostModels: map[uint][]int64{
			1: defaultMachineCostModel(t, lang.LanguageVersionV2),
		},
	}
	requireDanglingRedeemerReported(
		t,
		lcommon.PlutusV2Script(
			evalSpendScript(t, lang.LanguageVersionV1, 2, false),
		),
		func(
			t *testing.T,
			tx lcommon.Transaction,
			ls lcommon.LedgerState,
		) (map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
			_, _, perRedeemer, err := EvaluateTxBabbage(tx, ls, pp)
			return perRedeemer, err
		},
	)
}

// setSubmittedExUnits sets the execution units every redeemer of tx carries.
func setSubmittedExUnits(tx *mockConwayFeeTx, units lcommon.ExUnits) {
	redeemers := tx.witnesses.(*mockWitnessSet).redeemers.(*mockRedeemers)
	for i := range redeemers.entries {
		redeemers.entries[i].val.ExUnits = units
	}
}

// failedEvaluationExpectedFee is feeTestExpectedMin for a mock transaction,
// which carries no CBOR: it is sized as the evaluator sizes it, and only the
// execution part comes from the independent oracle.
func failedEvaluationExpectedFee(
	t *testing.T,
	tx lcommon.Transaction,
	budgets ...lcommon.ExUnits,
) uint64 {
	t.Helper()
	exec := feeTestExpectedMin(t, tx, budgets...) - feeTestExpectedMin(t, tx)
	return TxSizeForFee(tx)*feeTestMinFeeA + feeTestMinFeeB + exec
}

type failedEvaluationEvaluator func(
	t *testing.T,
	tx lcommon.Transaction,
	ls lcommon.LedgerState,
) error

// requireFailedEvaluationFee evaluates a passing spend 0 beside a failing
// spend 1 and, when dangling is set, a passing spend 0 beside a spend 5 that
// names no input. Like cardano-node, the fee is the minimum fee of the
// transaction with each succeeded redeemer carrying its evaluated units and
// each failed redeemer its submitted units, and the total sums the succeeded
// redeemers alone.
func requireFailedEvaluationFee(
	t *testing.T,
	pass, fail lcommon.Script,
	dangling bool,
	eval failedEvaluationEvaluator,
) {
	t.Helper()
	submitted := lcommon.ExUnits{Memory: 7_001, Steps: 3_000_001}
	spend0 := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 0}

	tx, ls := newSpendOutcomeTx(t, []lcommon.Script{pass, fail})
	setSubmittedExUnits(tx, submitted)
	evalErr, ok := errors.AsType[*RedeemerEvaluationError](eval(t, tx, ls))
	require.True(t, ok, "want *RedeemerEvaluationError")
	require.Len(t, evalErr.Failures, 1)
	evaluated := evalErr.Evaluated[spend0]
	require.NotZero(t, evaluated.Steps)
	require.NotEqual(t, submitted, evaluated)
	require.Equal(t, evaluated, evalErr.ExUnits)
	require.Equal(
		t,
		failedEvaluationExpectedFee(t, tx, evaluated, submitted),
		evalErr.Fee,
	)

	if !dangling {
		return
	}
	tx, ls = newSpendOutcomeTx(t, []lcommon.Script{pass})
	addDanglingSpendRedeemer(tx, 5)
	setSubmittedExUnits(tx, submitted)
	evalErr, ok = errors.AsType[*RedeemerEvaluationError](eval(t, tx, ls))
	require.True(t, ok, "want *RedeemerEvaluationError")
	require.Len(t, evalErr.Failures, 2)
	require.Empty(t, evalErr.Evaluated)
	require.Zero(t, evalErr.ExUnits)
	require.NotZero(t, evalErr.Fee)
	require.Equal(
		t,
		failedEvaluationExpectedFee(t, tx, submitted, submitted),
		evalErr.Fee,
	)
}

func TestEvaluateTxReportsFeeWhenRedeemersFail(t *testing.T) {
	t.Parallel()
	maxTxExUnits := lcommon.ExUnits{Memory: 10_000_000, Steps: 1_000_000_000}

	t.Run("conway", func(t *testing.T) {
		t.Parallel()
		v3 := lang.LanguageVersion{1, 1, 0}
		pp := &conway.ConwayProtocolParameters{
			ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
				Major: lcommon.ProtocolVersionVanRossem,
			},
			MinFeeA:        feeTestMinFeeA,
			MinFeeB:        feeTestMinFeeB,
			ExecutionCosts: feeTestPrices(),
			CostModels: map[uint][]int64{
				2: defaultMachineCostModel(t, lang.LanguageVersionV3),
			},
			MaxTxExUnits: maxTxExUnits,
		}
		requireFailedEvaluationFee(
			t,
			lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, false)),
			lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, true)),
			true,
			func(
				t *testing.T,
				tx lcommon.Transaction,
				ls lcommon.LedgerState,
			) error {
				fee, total, perRedeemer, err := EvaluateTxConway(tx, ls, pp)
				require.Zero(t, fee)
				require.Zero(t, total)
				require.Nil(t, perRedeemer)
				return err
			},
		)
	})
	t.Run("babbage", func(t *testing.T) {
		t.Parallel()
		pp := &babbage.BabbageProtocolParameters{
			ProtocolMajor:  7,
			MinFeeA:        feeTestMinFeeA,
			MinFeeB:        feeTestMinFeeB,
			ExecutionCosts: feeTestPrices(),
			CostModels: map[uint][]int64{
				1: defaultMachineCostModel(t, lang.LanguageVersionV2),
			},
			MaxTxExUnits: maxTxExUnits,
		}
		requireFailedEvaluationFee(
			t,
			lcommon.PlutusV2Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
			lcommon.PlutusV2Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, true),
			),
			true,
			func(
				t *testing.T,
				tx lcommon.Transaction,
				ls lcommon.LedgerState,
			) error {
				_, _, _, err := EvaluateTxBabbage(tx, ls, pp)
				return err
			},
		)
	})
	t.Run("alonzo", func(t *testing.T) {
		t.Parallel()
		pp := &alonzo.AlonzoProtocolParameters{
			ProtocolMajor:  6,
			MinFeeA:        feeTestMinFeeA,
			MinFeeB:        feeTestMinFeeB,
			ExecutionCosts: feeTestPrices(),
			CostModels: map[uint][]int64{
				0: defaultMachineCostModel(t, lang.LanguageVersionV1),
			},
			MaxTxExUnits: maxTxExUnits,
		}
		requireFailedEvaluationFee(
			t,
			lcommon.PlutusV1Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
			lcommon.PlutusV1Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, true),
			),
			false,
			func(
				t *testing.T,
				tx lcommon.Transaction,
				ls lcommon.LedgerState,
			) error {
				_, _, _, err := EvaluateTxAlonzo(tx, ls, pp)
				return err
			},
		)
	})
}

func TestKeyLockedSpendErrorNamesOnlyKeyLockedInputs(t *testing.T) {
	t.Parallel()
	hash := make([]byte, lcommon.AddressHashSize)
	spend := func(addrType uint8) script.ScriptPurpose {
		addr, err := lcommon.NewAddressFromParts(addrType, 0, hash, nil)
		require.NoError(t, err)
		input := shelleyInput(t)
		return script.ScriptPurposeSpending{Input: lcommon.Utxo{
			Id:     input,
			Output: &babbage.BabbageTransactionOutput{OutputAddress: addr},
		}}
	}

	err := keyLockedSpendError(spend(lcommon.AddressTypeKeyNone))
	var notScript RedeemerInputNotScriptLockedError
	require.ErrorAs(t, err, &notScript)
	require.Equal(t, shelleyInput(t).String(), notScript.Input.String())
	require.NoError(t, keyLockedSpendError(spend(lcommon.AddressTypeScriptNone)))
	require.NoError(t, keyLockedSpendError(script.ScriptPurposeMinting{}))
}

func shelleyInput(t *testing.T) lcommon.TransactionInput {
	t.Helper()
	input, err := shelley.NewShelleyTransactionInput(
		"0c07395aed88bdddc6de0518d1462dd0ec7e52e1e3a53599f7cdb24dc80237f8", 1,
	)
	require.NoError(t, err)
	return input
}
