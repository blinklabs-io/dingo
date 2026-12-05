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
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

// allOfNothingNativeScript is the native script `all []`, which any
// transaction satisfies.
func allOfNothingNativeScript(t *testing.T) lcommon.NativeScript {
	t.Helper()
	var native lcommon.NativeScript
	require.NoError(t, native.UnmarshalCBOR([]byte{0x82, 0x01, 0x80}))
	return native
}

// addNativeScriptRedeemer gives tx a redeemer with tag whose purpose a native
// script governs, beside the passing spend 0 newSpendOutcomeTx built, and
// returns that redeemer's key.
func addNativeScriptRedeemer(
	t *testing.T,
	tx *mockConwayFeeTx,
	ls *mockLedgerState,
	tag lcommon.RedeemerTag,
) lcommon.RedeemerKey {
	t.Helper()
	native := allOfNothingNativeScript(t)
	witnesses := tx.witnesses.(*mockWitnessSet)
	witnesses.nativeScripts = append(witnesses.nativeScripts, native)
	key := lcommon.RedeemerKey{Tag: tag}
	switch tag {
	case lcommon.RedeemerTagSpend:
		// Ordered after the script input, so it is spend 1.
		input := newTestInput(0x10, 0)
		tx.inputs = append(tx.inputs, input)
		ls.addUtxo(input, testAddressOutput{
			testOutput: newTestOutput(10_000_000),
			addr:       newTestScriptAddress(t, native),
		})
		key.Index = 1
	case lcommon.RedeemerTagMint:
		mint := lcommon.NewMultiAsset[lcommon.MultiAssetTypeMint](
			map[lcommon.Blake2b224]map[cbor.ByteString]*big.Int{
				lcommon.Blake2b224(native.Hash()): {
					cbor.NewByteString([]byte("asset")): big.NewInt(1),
				},
			},
		)
		tx.assetMint = &mint
	case lcommon.RedeemerTagReward:
		addr := newTestScriptStakeAddress(t, native)
		tx.withdrawals = map[*lcommon.Address]*big.Int{&addr: big.NewInt(0)}
	default:
		t.Fatalf("unsupported tag %d", tag)
	}
	redeemers := witnesses.redeemers.(*mockRedeemers)
	redeemers.entries = append(redeemers.entries, struct {
		key lcommon.RedeemerKey
		val lcommon.RedeemerValue
	}{
		key: key,
		val: lcommon.RedeemerValue{
			Data: lcommon.Datum{Data: data.NewConstr(0)},
		},
	})
	return key
}

// requireNativeScriptRedeemerReported evaluates a passing spend 0 beside a
// MINT, REWARD and SPEND redeemer whose purpose a native script governs. Like
// cardano-node, which finds no Plutus script for that purpose, the native
// redeemer fails on its own, spend 0 is still evaluated, and the fee prices
// the failed redeemer at its submitted units.
func requireNativeScriptRedeemerReported(
	t *testing.T,
	pass lcommon.Script,
	eval failedEvaluationEvaluator,
) {
	t.Helper()
	submitted := lcommon.ExUnits{Memory: 7_001, Steps: 3_000_001}
	spend0 := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 0}
	for _, tag := range []lcommon.RedeemerTag{
		lcommon.RedeemerTagMint,
		lcommon.RedeemerTagReward,
		lcommon.RedeemerTagSpend,
	} {
		tx, ls := newSpendOutcomeTx(t, []lcommon.Script{pass})
		native := addNativeScriptRedeemer(t, tx, ls, tag)
		setSubmittedExUnits(tx, submitted)
		err := eval(t, tx, ls)
		evalErr, ok := errors.AsType[*RedeemerEvaluationError](err)
		require.True(t, ok, "tag %d: want *RedeemerEvaluationError, got %T: %v",
			tag, err, err)
		require.Len(t, evalErr.Failures, 1, "%v", err)
		require.Equal(t, native, evalErr.Failures[0].Key)
		require.ErrorContains(
			t, evalErr.Failures[0], "could not find needed script",
		)
		evaluated, ok := evalErr.Evaluated[spend0]
		require.True(t, ok, "tag %d: spend 0 must still be evaluated", tag)
		require.NotZero(t, evaluated.Steps)
		require.Equal(t, evaluated, evalErr.ExUnits)
		require.Equal(
			t,
			failedEvaluationExpectedFee(t, tx, evaluated, submitted),
			evalErr.Fee,
		)
	}
}

func TestEvaluateTxReportsNativeScriptRedeemerPerRedeemer(t *testing.T) {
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
		requireNativeScriptRedeemerReported(
			t,
			lcommon.PlutusV3Script(evalSpendScript(t, v3, 1, false)),
			func(
				t *testing.T,
				tx lcommon.Transaction,
				ls lcommon.LedgerState,
			) error {
				_, _, _, err := EvaluateTxConway(tx, ls, pp)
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
		requireNativeScriptRedeemerReported(
			t,
			lcommon.PlutusV2Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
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
		requireNativeScriptRedeemerReported(
			t,
			lcommon.PlutusV1Script(
				evalSpendScript(t, lang.LanguageVersionV1, 2, false),
			),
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
