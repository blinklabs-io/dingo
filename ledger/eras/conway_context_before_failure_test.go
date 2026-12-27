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
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/mary"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/blinklabs-io/plutigo/data"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/blinklabs-io/plutigo/syn"
	"github.com/stretchr/testify/require"
)

// failingPlutusScript is a spending validator of the given language that
// always raises an error.
func failingPlutusScript(
	t *testing.T,
	version lang.LanguageVersion,
) lcommon.Script {
	t.Helper()
	parameterCount := 3
	if version == lang.LanguageVersionV3 {
		parameterCount = 1
	}
	var term syn.Term[syn.DeBruijn] = &syn.Error{}
	for range parameterCount {
		term = &syn.Lambda[syn.DeBruijn]{Body: term}
	}
	flat, err := syn.Encode(&syn.Program[syn.DeBruijn]{
		Version: conwayExecutableUPLCVersion(t, version),
		Term:    term,
	})
	require.NoError(t, err)
	wrapped, err := cbor.Encode(flat)
	require.NoError(t, err)
	if version == lang.LanguageVersionV3 {
		return lcommon.PlutusV3Script(wrapped)
	}
	return lcommon.PlutusV2Script(wrapped)
}

// syntheticV2LedgerState reports the PlutusV2 cost model as still the
// synthetic default.
type syntheticV2LedgerState struct {
	lcommon.LedgerState
}

func (syntheticV2LedgerState) SyntheticV2CostModelInEffect() bool {
	return true
}

// witnessScripts places each script in the witness set of its language.
func witnessScripts(
	scripts ...lcommon.Script,
) conway.ConwayTransactionWitnessSet {
	var v2 []lcommon.PlutusV2Script
	var v3 []lcommon.PlutusV3Script
	for _, s := range scripts {
		switch s := s.(type) {
		case lcommon.PlutusV2Script:
			v2 = append(v2, s)
		case lcommon.PlutusV3Script:
			v3 = append(v3, s)
		}
	}
	return conway.ConwayTransactionWitnessSet{
		WsPlutusV2Scripts: cbor.NewSetType(v2, true),
		WsPlutusV3Scripts: cbor.NewSetType(v3, true),
	}
}

// spendThenMintTx spends a script-locked input and mints with a script
// policy; the spend redeemer is collected before the mint redeemer. When
// overlap is set the spent input is also a reference input, which a V3
// context rejects from protocol major 11.
func spendThenMintTx(
	t *testing.T,
	spend lcommon.Script,
	policy lcommon.Script,
	overlap bool,
) (*conway.ConwayTransaction, lcommon.LedgerState) {
	t.Helper()
	input := shelley.MustNewShelleyTransactionInput(
		"0100000000000000000000000000000000000000000000000000000000000000",
		0,
	)
	spendHash := spend.Hash()
	addr, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeScriptNone,
		lcommon.AddressNetworkTestnet,
		spendHash[:],
		nil,
	)
	require.NoError(t, err)
	// [1, #6.24(h'00')]: inline datum holding the integer 0.
	var datumOption babbage.BabbageTransactionOutputDatumOption
	_, err = cbor.Decode(
		[]byte{0x82, 0x01, 0xd8, 0x18, 0x41, 0x00},
		&datumOption,
	)
	require.NoError(t, err)
	utxo := lcommon.Utxo{
		Id: input,
		Output: &babbage.BabbageTransactionOutput{
			OutputAddress: addr,
			OutputAmount:  mary.MaryTransactionOutputValue{Amount: 1_000_000},
			DatumOption:   &datumOption,
		},
	}
	ls := mockledger.NewLedgerStateBuilder().
		WithUtxos([]lcommon.Utxo{utxo}).
		Build()
	mint := lcommon.NewMultiAsset[*big.Int](
		map[lcommon.Blake2b224]map[cbor.ByteString]*big.Int{
			lcommon.Blake2b224(policy.Hash()): {
				cbor.NewByteString([]byte("m")): big.NewInt(1),
			},
		},
	)
	refInputs := []shelley.ShelleyTransactionInput{}
	if overlap {
		refInputs = append(refInputs, input)
	}
	redeemerValue := lcommon.RedeemerValue{
		Data: lcommon.Datum{Data: data.NewInteger(big.NewInt(0))},
		ExUnits: lcommon.ExUnits{
			Memory: 5_000_000,
			Steps:  50_000_000,
		},
	}
	witnesses := witnessScripts(spend, policy)
	witnesses.WsRedeemers = conway.ConwayRedeemers{
		Redeemers: map[lcommon.RedeemerKey]lcommon.RedeemerValue{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: redeemerValue,
			{Tag: lcommon.RedeemerTagMint, Index: 0}:  redeemerValue,
		},
	}
	return &conway.ConwayTransaction{
		TxIsValid: false,
		Body: conway.ConwayTransactionBody{
			TxInputs: conway.NewConwayTransactionInputSet(
				[]shelley.ShelleyTransactionInput{input},
			),
			TxReferenceInputs: cbor.NewSetType(refInputs, false),
			TxMint:            &mint,
		},
		WitnessSet: witnesses,
	}, ls
}

// TestConwayPlutusContextErrorOutranksEarlierScriptFailure checks that every
// script context is built before an earlier script failure is accepted for an
// invalid-flag transaction, as the reference ledger translates all contexts
// before running any script.
func TestConwayPlutusContextErrorOutranksEarlierScriptFailure(t *testing.T) {
	t.Parallel()
	pp := &conway.ConwayProtocolParameters{
		ProtocolVersion: lcommon.ProtocolParametersProtocolVersion{
			Major: lcommon.ProtocolVersionVanRossem,
		},
		CostModels: map[uint][]int64{
			1: defaultMachineCostModel(t, lang.LanguageVersionV2),
			2: defaultMachineCostModel(t, lang.LanguageVersionV3),
		},
		MaxTxExUnits: lcommon.ExUnits{
			Memory: 10_000_000,
			Steps:  100_000_000,
		},
	}
	v2Policy, _ := newConwayOverlapMintScript(t, lang.LanguageVersionV2)
	v3Policy, _ := newConwayOverlapMintScript(t, lang.LanguageVersionV3)

	t.Run("later V3 context error is not masked", func(t *testing.T) {
		t.Parallel()
		tx, ls := spendThenMintTx(
			t, failingPlutusScript(t, lang.LanguageVersionV2), v3Policy, true,
		)
		err := validateConwayPlutusFixture(tx, ls, pp)
		var ctxErr conway.ScriptContextConstructionError
		require.ErrorAs(t, err, &ctxErr)
	})

	t.Run("later V2 synthetic cost model is not masked", func(t *testing.T) {
		t.Parallel()
		tx, ls := spendThenMintTx(
			t, failingPlutusScript(t, lang.LanguageVersionV3), v2Policy, false,
		)
		err := validateConwayPlutusFixture(
			tx, syntheticV2LedgerState{LedgerState: ls}, pp,
		)
		require.ErrorIs(t, err, ErrNoCostModelForPlutusV2)
	})

	t.Run(
		"script failure is accepted when every context builds",
		func(t *testing.T) {
			t.Parallel()
			tx, ls := spendThenMintTx(
				t,
				failingPlutusScript(t, lang.LanguageVersionV2),
				v3Policy,
				false,
			)
			require.NoError(t, validateConwayPlutusFixture(tx, ls, pp))
		},
	)
}
