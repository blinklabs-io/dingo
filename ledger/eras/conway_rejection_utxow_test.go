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
	"maps"
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The node reports the collateral inputs' value, or the return's own value
// when only the return holds tokens (validateCollateralContainsNonADA).
func TestConwayRuleFailureDetail_CollateralContainsNonAda(t *testing.T) {
	t.Parallel()
	policy := rejectionTestHash28(0x33)
	owner := rejectionTestHash28(0x44)
	tokens := func(n int64) map[lcommon.Blake2b224]map[string]int64 {
		return map[lcommon.Blake2b224]map[string]int64{policy: {"tok": n}}
	}
	withTokens := rejectionTestInput(0x01)
	adaOnly := rejectionTestInput(0x02)
	// Each parallel case needs its own state: UtxoById counts lookups.
	newLedgerState := func() *mockLedgerState {
		ls := newMockLedgerState()
		ls.addUtxo(withTokens, rejectionTestOutput(t, owner, 10_000_000, tokens(5)))
		ls.addUtxo(adaOnly, rejectionTestOutput(t, owner, 4_000_000, nil))
		return ls
	}
	tx := func(collateral any, ret []byte) lcommon.Transaction {
		body := map[uint]any{
			0:  rejectionTestInputSet(rejectionTestInput(0x09)),
			1:  []any{},
			2:  uint64(200_000),
			13: collateral,
		}
		if ret != nil {
			body[16] = cbor.RawMessage(ret)
		}
		return rejectionTestTx(t, body)
	}
	tests := map[string]struct {
		tx     lcommon.Transaction
		coin   int64
		tokens int64
	}{
		"inputs and return": {
			tx: tx(
				rejectionTestInputSet(withTokens),
				rejectionTestOutputCbor(t, owner, 3_000_000, tokens(2)),
			),
			coin:   10_000_000,
			tokens: 5,
		},
		"return holds more tokens than inputs": {
			tx: tx(
				rejectionTestInputSet(withTokens),
				rejectionTestOutputCbor(t, owner, 3_000_000, tokens(7)),
			),
			coin:   10_000_000,
			tokens: 5,
		},
		"inputs without return": {
			tx:     tx(rejectionTestInputSet(withTokens), nil),
			coin:   10_000_000,
			tokens: 5,
		},
		"tokens only in return": {
			tx: tx(
				rejectionTestInputSet(adaOnly),
				rejectionTestOutputCbor(t, owner, 1_000_000, tokens(4)),
			),
			coin:   1_000_000,
			tokens: 4,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cause := alonzo.CollateralContainsNonAdaError{}
			detail := conwayRuleFailureDetail(
				cause, tc.tx, 0, newLedgerState(), &conway.ConwayProtocolParameters{},
			)
			var collateral *CollateralValueError
			require.ErrorAs(t, detail, &collateral)
			require.ErrorIs(t, detail, cause)
			assert.Equal(t, big.NewInt(tc.coin), collateral.Value.Coin)
			require.NotNil(t, collateral.Value.Assets)
			assert.Equal(t, big.NewInt(tc.tokens),
				collateral.Value.Assets.Asset(policy, []byte("tok")))
		})
	}
}

// A missing redeemer names the purpose it was needed for by its item, here
// the reward account the script withdrawal at redeemer index 0 draws from.
func TestValidateConwayRequiredRedeemersNamesPurposeItem(t *testing.T) {
	t.Parallel()
	plutusScript := lcommon.PlutusV2Script([]byte{0x01, 0x02})
	scriptHash := plutusScript.Hash()
	keyHash := make([]byte, lcommon.AddressHashSize)
	keyHash[0] = 0xaa
	scriptReward := newConwayRewardAddress(
		t, lcommon.AddressTypeNoneScript, scriptHash.Bytes(),
	)
	keyReward := newConwayRewardAddress(
		t, lcommon.AddressTypeNoneKey, keyHash,
	)
	scriptRewardRaw, err := scriptReward.Bytes()
	require.NoError(t, err)
	tx := &mockConwayFeeTx{
		mockFeeTx: mockFeeTx{
			txType: txTypeAlonzo,
			witnesses: &mockWitnessSet{
				plutusV2Scripts: []lcommon.PlutusV2Script{plutusScript},
			},
		},
		withdrawals: map[*lcommon.Address]*big.Int{
			keyReward:    big.NewInt(1),
			scriptReward: big.NewInt(1),
		},
	}
	err = validateConwayPlutusFixture(
		tx, newMockLedgerState(), &conway.ConwayProtocolParameters{},
	)
	var missing *MissingRedeemerError
	require.ErrorAs(t, err, &missing)
	require.Len(t, missing.Purposes, 1)
	assert.Equal(t, lcommon.RedeemerTagReward, missing.Purposes[0].Tag)
	assert.Equal(t, scriptRewardRaw, missing.Purposes[0].Item)
	var rule conway.MissingRedeemerForScriptError
	require.ErrorAs(t, err, &rule)
	assert.Equal(t, scriptHash, rule.ScriptHash)
}

// Witness datums named by an output are accepted supplemental datums; one
// named by a spent script output is not supplemental at all.
func TestConwayRuleFailureDetail_SupplementalDatums(t *testing.T) {
	t.Parallel()
	datumCbor := func(n uint64) []byte {
		raw, err := cbor.Encode(n)
		require.NoError(t, err)
		return raw
	}
	hashOf := func(raw []byte) lcommon.Blake2b256 {
		return lcommon.Blake2b256Hash(raw)
	}
	spentDatum, outputDatum, strayDatum := datumCbor(1), datumCbor(2), datumCbor(3)
	scriptHash := rejectionTestHash28(0x55)
	scriptAddr := append([]byte{0x70}, scriptHash[:]...)
	spent := rejectionTestInput(0x01)
	spentHash := hashOf(spentDatum)
	spentOutput, err := cbor.Encode([]any{scriptAddr, uint64(5_000_000), spentHash[:]})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(spentOutput)
	require.NoError(t, err)
	ls := newMockLedgerState()
	ls.addUtxo(spent, out)
	outputHash := hashOf(outputDatum)
	producedOutput, err := cbor.Encode([]any{scriptAddr, uint64(2_000_000), outputHash[:]})
	require.NoError(t, err)
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{cbor.RawMessage(producedOutput)},
			2: uint64(200_000),
		},
		map[uint]any{4: []any{
			cbor.RawMessage(spentDatum),
			cbor.RawMessage(outputDatum),
			cbor.RawMessage(strayDatum),
		}},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	cause := lcommon.NotAllowedSupplementalDatumsError{
		DatumHashes: []lcommon.Blake2b256{hashOf(strayDatum)},
	}
	detail := conwayRuleFailureDetail(cause, tx, 0, ls, &conway.ConwayProtocolParameters{})
	var supplemental *SupplementalDatumsError
	require.ErrorAs(t, detail, &supplemental)
	require.ErrorAs(t, detail, new(lcommon.NotAllowedSupplementalDatumsError))
	assert.Equal(t, []lcommon.Blake2b256{outputHash}, supplemental.Acceptable)
}

// getInputDataHashesTxBody (Alonzo/UTxO.hs) counts a spent output's datum
// hash only when the spending script resolves to a Plutus script, so a
// native-script output's datum named by a new output is still supplemental.
func TestConwayRuleFailureDetail_SupplementalDatumsSpentByScriptKind(t *testing.T) {
	t.Parallel()
	datumCbor := func(n uint64) []byte {
		raw, err := cbor.Encode(n)
		require.NoError(t, err)
		return raw
	}
	shared, stray := datumCbor(1), datumCbor(2)
	sharedHash := lcommon.Blake2b256Hash(shared)
	strayHash := lcommon.Blake2b256Hash(stray)
	plutusScript := lcommon.PlutusV2Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	nativeScriptCbor, err := cbor.Encode([]any{1, []any{}})
	require.NoError(t, err)
	var nativeScript lcommon.NativeScript
	_, err = cbor.Decode(nativeScriptCbor, &nativeScript)
	require.NoError(t, err)
	tests := map[string]struct {
		script     lcommon.ScriptHash
		witnesses  map[uint]any
		acceptable []lcommon.Blake2b256
	}{
		"native script": {
			script:     nativeScript.Hash(),
			witnesses:  map[uint]any{1: []any{cbor.RawMessage(nativeScriptCbor)}},
			acceptable: []lcommon.Blake2b256{sharedHash},
		},
		"plutus script": {
			script:     plutusScript.Hash(),
			witnesses:  map[uint]any{6: []any{[]byte(plutusScript)}},
			acceptable: []lcommon.Blake2b256{},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			scriptAddr := append([]byte{0x70}, tc.script[:]...)
			witnesses := map[uint]any{
				4: []any{cbor.RawMessage(shared), cbor.RawMessage(stray)},
			}
			maps.Copy(witnesses, tc.witnesses)
			produced, err := cbor.Encode(
				[]any{scriptAddr, uint64(2_000_000), sharedHash[:]},
			)
			require.NoError(t, err)
			raw, err := cbor.Encode([]any{
				map[uint]any{
					0: rejectionTestInputSet(rejectionTestInput(0x01)),
					1: []any{cbor.RawMessage(produced)},
					2: uint64(200_000),
				},
				witnesses,
				true,
				nil,
			})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			spentOutput, err := cbor.Encode(
				[]any{scriptAddr, uint64(5_000_000), sharedHash[:]},
			)
			require.NoError(t, err)
			out, err := babbage.NewBabbageTransactionOutputFromCbor(spentOutput)
			require.NoError(t, err)
			ls := newMockLedgerState()
			ls.addUtxo(rejectionTestInput(0x01), out)
			cause := lcommon.NotAllowedSupplementalDatumsError{
				DatumHashes: []lcommon.Blake2b256{strayHash},
			}
			detail := conwayRuleFailureDetail(
				cause, tx, 0, ls, &conway.ConwayProtocolParameters{},
			)
			var supplemental *SupplementalDatumsError
			require.ErrorAs(t, detail, &supplemental)
			assert.Equal(t, tc.acceptable, supplemental.Acceptable)
		})
	}
}

// The upstream required-redeemer rule runs in phase one and names no
// purpose item; the detail adds the spent input it was needed for.
func TestConwayRuleFailureDetail_MissingRedeemer(t *testing.T) {
	t.Parallel()
	plutusScript := lcommon.PlutusV2Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	scriptHash := plutusScript.Hash()
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestScriptOutput(t, scriptHash))
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{},
			2: uint64(200_000),
		},
		map[uint]any{6: []any{[]byte(plutusScript)}},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	pp := &conway.ConwayProtocolParameters{}
	cause := conway.UtxoValidateRequiredRedeemers(tx, 0, ls, pp)
	require.ErrorAs(t, cause, new(conway.MissingRedeemerForScriptError))

	detail := conwayRuleFailureDetail(cause, tx, 0, ls, pp)
	var missing *MissingRedeemerError
	require.ErrorAs(t, detail, &missing)
	require.ErrorIs(t, detail, cause)
	require.Len(t, missing.Purposes, 1)
	assert.Equal(t, lcommon.RedeemerTagSpend, missing.Purposes[0].Tag)
	assert.Equal(t, []any{spent.Id().Bytes(), spent.Index()}, missing.Purposes[0].Item)

	require.ErrorAs(t, ValidateTxConway(tx, 0, ls, pp), &missing)
	require.Len(t, missing.Purposes, 1)
	assert.Equal(t, []any{spent.Id().Bytes(), spent.Index()}, missing.Purposes[0].Item)
}

func rejectionTestScriptOutput(
	t *testing.T,
	scriptHash lcommon.ScriptHash,
) *babbage.BabbageTransactionOutput {
	t.Helper()
	raw, err := cbor.Encode([]any{
		append([]byte{0x70}, scriptHash[:]...),
		uint64(5_000_000),
	})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	return out
}

// A Plutus mint with no redeemer fails twice in the ledger: UTXOW reports
// MissingRedeemers once (hasExactSetOfRedeemers in Alonzo/Rules/Utxow.hs),
// and UTXOS, collecting the script inputs, reports NoRedeemer for the same
// purpose (scriptsWithContextFromLedgerTxInfoWithResult in
// Alonzo/Plutus/Evaluate.hs). Two gouroboros rules find the missing redeemer.
func TestValidateTxConwayReportsMissingRedeemerOnceAndNoRedeemer(t *testing.T) {
	t.Parallel()
	plutusScript := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	policy := plutusScript.Hash()
	owner := rejectionTestHash28(0x44)
	spent := rejectionTestInput(0x01)
	ls := newMockLedgerState()
	ls.addUtxo(spent, rejectionTestOutput(t, owner, 10_000_000, nil))
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{},
			2: uint64(200_000),
			9: map[cbor.ByteString]map[cbor.ByteString]int64{
				cbor.NewByteString(policy[:]): {
					cbor.NewByteString([]byte("tok")): 1,
				},
			},
		},
		// The witness datum is supplemental and not allowed.
		map[uint]any{
			4: []any{uint64(7)},
			7: []any{[]byte(plutusScript)},
		},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	err = ValidateTxConway(tx, 0, ls, &conway.ConwayProtocolParameters{})
	require.Error(t, err)
	var (
		missing         []*MissingRedeemerError
		collect         *CollectErrorsError
		missingIdx      = -1
		collectIdx      = -1
		supplementalIdx = -1
	)
	for idx, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
		if _, ok := errors.AsType[lcommon.NotAllowedSupplementalDatumsError](joined); ok {
			supplementalIdx = idx
		}
		if m, ok := errors.AsType[*MissingRedeemerError](joined); ok {
			missing = append(missing, m)
			missingIdx = idx
		}
		if c, ok := errors.AsType[*CollectErrorsError](joined); ok {
			require.Nil(t, collect, "CollectErrors reported twice: %v", err)
			collect = c
			collectIdx = idx
		}
	}
	require.Len(t, missing, 1, "missing redeemers: %v", err)
	require.Len(t, missing[0].Purposes, 1)
	assert.Equal(t, lcommon.RedeemerTagMint, missing[0].Purposes[0].Tag)
	assert.Equal(t, policy.Bytes(), missing[0].Purposes[0].Item)
	require.NotNil(t, collect, "no CollectErrors failure: %v", err)
	require.Len(t, collect.Errs, 1)
	noRedeemer, ok := collect.Errs[0].(*NoRedeemerError)
	require.True(t, ok, "collect error %T is not NoRedeemer", collect.Errs[0])
	assert.Equal(t, lcommon.RedeemerTagMint, noRedeemer.Tag)
	assert.Equal(t, missing[0].Purposes[0].Item, noRedeemer.Item)
	// UTXOW reports its own checks in reverse, after the UTXO subtree.
	assert.Less(t, collectIdx, missingIdx, "UTXOS reports before UTXOW")
	// hasExactSetOfRedeemers runs after missingRequiredDatums.
	require.NotEqual(t, -1, supplementalIdx, "no supplemental datums: %v", err)
	assert.Less(t, missingIdx, supplementalIdx, "failures: %v", err)
}

// collectPlutusScriptsWithContext (Alonzo/Plutus/Evaluate.hs) reports one
// CollectErrors list: from the first script, in spending, withdrawal,
// certificate, minting order, that has no redeemer or fails translation, it
// keeps each later script with no redeemer, last found first. A script that
// fails translation after an earlier failure is not translated.
func TestValidateTxConwayMergesCollectErrors(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x03})
	inlineDatum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	inlineOutput := func(script lcommon.ScriptHash) lcommon.TransactionOutput {
		raw, err := cbor.Encode(map[uint]any{
			0: append([]byte{0x70}, script[:]...),
			1: uint64(5_000_000),
			2: []any{1, cbor.Tag{Number: 24, Content: inlineDatum}},
		})
		require.NoError(t, err)
		out, err := babbage.NewBabbageTransactionOutputFromCbor(raw)
		require.NoError(t, err)
		return out
	}
	spent := rejectionTestInput(0x01)
	tests := map[string]struct {
		spendScript lcommon.Script
		mintScript  lcommon.Script
		redeemer    []any
		want        []lcommon.RedeemerTag
		translation bool
	}{
		// The V1 spend fails translation first; the mint has no redeemer.
		"translation first": {
			spendScript: v1Script,
			mintScript:  v3Script,
			redeemer:    []any{0, 0, uint64(0), []any{uint64(1), uint64(1)}},
			want:        []lcommon.RedeemerTag{lcommon.RedeemerTagMint},
			translation: true,
		},
		// The V3 spend has no redeemer, so the V1 mint is not translated.
		"no redeemer first": {
			spendScript: v3Script,
			mintScript:  v1Script,
			redeemer:    []any{1, 0, uint64(0), []any{uint64(1), uint64(1)}},
			want:        []lcommon.RedeemerTag{lcommon.RedeemerTagSpend},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			policy := tc.mintScript.Hash()
			ls := newMockLedgerState()
			ls.addUtxo(spent, inlineOutput(tc.spendScript.Hash()))
			witnesses := map[uint]any{5: []any{tc.redeemer}}
			for _, script := range []lcommon.Script{tc.spendScript, tc.mintScript} {
				switch s := script.(type) {
				case lcommon.PlutusV1Script:
					witnesses[3] = []any{[]byte(s)}
				case lcommon.PlutusV3Script:
					witnesses[7] = []any{[]byte(s)}
				}
			}
			raw, err := cbor.Encode([]any{
				map[uint]any{
					0: rejectionTestInputSet(spent),
					1: []any{},
					2: uint64(200_000),
					9: map[cbor.ByteString]map[cbor.ByteString]int64{
						cbor.NewByteString(policy[:]): {
							cbor.NewByteString([]byte("tok")): 1,
						},
					},
				},
				witnesses,
				true,
				nil,
			})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			// Every language has a cost model, so no NoCostModel comes first.
			pp := &conway.ConwayProtocolParameters{
				CostModels: map[uint][]int64{0: {1}, 2: {1}},
			}
			pp.ProtocolVersion.Major = 10
			err = ValidateTxConway(tx, 0, ls, pp)
			require.Error(t, err)
			var collect []*CollectErrorsError
			for _, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
				if c, ok := errors.AsType[*CollectErrorsError](joined); ok {
					collect = append(collect, c)
				}
				_, translation := errors.AsType[*TranslationError](joined)
				assert.False(t, translation, "translation outside CollectErrors: %v", joined)
			}
			require.Len(t, collect, 1, "CollectErrors failures: %v", err)
			var tags []lcommon.RedeemerTag
			translation := false
			for idx, e := range collect[0].Errs {
				switch e := e.(type) {
				case *NoRedeemerError:
					tags = append(tags, e.Tag)
				case *TranslationError:
					assert.Equal(t, len(collect[0].Errs)-1, idx, "BadTranslation is listed last")
					translation = true
				default:
					t.Fatalf("unexpected collect error %T", e)
				}
			}
			assert.Equal(t, tc.want, tags)
			assert.Equal(t, tc.translation, translation)
		})
	}
}

// A Plutus V1 or V2 script output with neither a datum nor a datum hash
// cannot be spent: UTXOW reports the input as UnspendableUTxONoDatumHash
// (missingRequiredDatums in Alonzo/Rules/Utxow.hs). A V3 script needs no
// datum.
func TestValidateTxConwayReportsUnspendableNoDatumHash(t *testing.T) {
	t.Parallel()
	datum, err := cbor.Encode(uint64(1))
	require.NoError(t, err)
	tests := map[string]struct {
		script    lcommon.Script
		witnesses map[uint]any
		want      bool
	}{
		"plutus v1": {
			script: lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x01}),
			want:   true,
		},
		"plutus v2": {
			script: lcommon.PlutusV2Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x02}),
			want:   true,
		},
		"plutus v3": {
			script: lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x03}),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var witnessKey uint
			var scriptBytes []byte
			switch s := tc.script.(type) {
			case lcommon.PlutusV1Script:
				witnessKey, scriptBytes = 3, s
			case lcommon.PlutusV2Script:
				witnessKey, scriptBytes = 6, s
			case lcommon.PlutusV3Script:
				witnessKey, scriptBytes = 7, s
			}
			spent := rejectionTestInput(0x01)
			ls := newMockLedgerState()
			ls.addUtxo(spent, rejectionTestScriptOutput(t, tc.script.Hash()))
			raw, err := cbor.Encode([]any{
				map[uint]any{
					0: rejectionTestInputSet(spent),
					1: []any{},
					2: uint64(200_000),
				},
				map[uint]any{
					witnessKey: []any{scriptBytes},
					4:          []any{cbor.RawMessage(datum)},
				},
				true,
				nil,
			})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			err = ValidateTxConway(tx, 0, ls, &conway.ConwayProtocolParameters{})
			require.Error(t, err)
			var unspendable *UnspendableNoDatumHashError
			if !tc.want {
				assert.False(t, errors.As(err, &unspendable), "%v", err)
				return
			}
			require.ErrorAs(t, err, &unspendable)
			require.Len(t, unspendable.Inputs, 1)
			assert.Equal(t, spent.String(), unspendable.Inputs[0].String())
		})
	}
}

// missingRequiredDatums reports UnspendableUTxONoDatumHash for every input
// with no datum hash whatever else fails beside it, so the inputs come from
// the transaction: the gouroboros rule reports the first input of each datum
// failure kind, and here it finds one of each.
func TestValidateTxConwayReportsUnspendableBesideMissingWitnessDatum(
	t *testing.T,
) {
	t.Parallel()
	script := lcommon.PlutusV2Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x02})
	scriptHash := script.Hash()
	datumHash := lcommon.Blake2b256Hash([]byte{0x01})
	hashedRaw, err := cbor.Encode([]any{
		append([]byte{0x70}, scriptHash[:]...),
		uint64(5_000_000),
		datumHash[:],
	})
	require.NoError(t, err)
	hashed, err := babbage.NewBabbageTransactionOutputFromCbor(hashedRaw)
	require.NoError(t, err)
	withHash, noHash := rejectionTestInput(0x01), rejectionTestInput(0x02)
	ls := newMockLedgerState()
	ls.addUtxo(withHash, hashed)
	ls.addUtxo(noHash, rejectionTestScriptOutput(t, scriptHash))
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: rejectionTestInputSet(withHash, noHash),
			1: []any{},
			2: uint64(200_000),
		},
		map[uint]any{6: []any{[]byte(script)}},
		true,
		nil,
	})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	cause := lcommon.ValidateRequiredSpendingDatums(tx, ls)
	joined, ok := cause.(interface{ Unwrap() []error })
	require.True(t, ok, "%v", cause)
	var reported []string
	for _, failure := range joined.Unwrap() {
		missing, ok := failure.(lcommon.MissingDatumForSpendingScriptError)
		require.True(t, ok, "%v", failure)
		reported = append(reported, missing.Input.String())
	}
	require.ElementsMatch(
		t,
		[]string{noHash.String(), withHash.String()},
		reported,
	)

	err = ValidateTxConway(tx, 0, ls, &conway.ConwayProtocolParameters{})
	var unspendable *UnspendableNoDatumHashError
	require.ErrorAs(t, err, &unspendable)
	require.NotNil(t, unspendable)
	require.Len(t, unspendable.Inputs, 1)
	assert.Equal(t, noHash.String(), unspendable.Inputs[0].String())
}

// UTXOS collects the Plutus script inputs after every UTXO check, so the
// CollectErrors failure follows OutputTooSmall even when gouroboros finds its
// BadTranslation, the donation hidden from a PlutusV1 script, in the
// value-conservation rule.
func TestValidateTxConwayCollectErrorsAfterUtxoFailures(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x03})
	policy := v3Script.Hash()
	v1Hash := v1Script.Hash()
	datum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	spentRaw, err := cbor.Encode(map[uint]any{
		0: append([]byte{0x70}, v1Hash[:]...),
		1: uint64(5_000_000),
		2: []any{1, cbor.Tag{Number: 24, Content: datum}},
	})
	require.NoError(t, err)
	spentOut, err := babbage.NewBabbageTransactionOutputFromCbor(spentRaw)
	require.NoError(t, err)
	spent := rejectionTestInput(0x01)
	owner := rejectionTestHash28(0x44)
	tests := map[string]struct {
		mint    bool
		collect bool
	}{
		// The V3 mint has no redeemer: one CollectErrors list holds the
		// BadTranslation and the NoRedeemer.
		"merged with a missing redeemer": {mint: true, collect: true},
		"alone":                          {},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls := newMockLedgerState()
			ls.addUtxo(spent, spentOut)
			witnesses := map[uint]any{
				3: []any{[]byte(v1Script)},
				5: []any{[]any{0, 0, uint64(0), []any{uint64(1), uint64(1)}}},
			}
			body := map[uint]any{
				0: rejectionTestInputSet(spent),
				// Below the minimum coin, and balanced with the fee and
				// the donation.
				1:  []any{cbor.RawMessage(rejectionTestOutputCbor(t, owner, 1, nil))},
				2:  uint64(200_000),
				22: uint64(4_799_999),
			}
			if tc.mint {
				witnesses[7] = []any{[]byte(v3Script)}
				body[9] = map[cbor.ByteString]map[cbor.ByteString]int64{
					cbor.NewByteString(policy[:]): {
						cbor.NewByteString([]byte("tok")): 1,
					},
				}
				body[1] = []any{cbor.RawMessage(rejectionTestOutputCbor(
					t, owner, 1,
					map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 1}},
				))}
			}
			raw, err := cbor.Encode([]any{body, witnesses, true, nil})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			// Every language has a cost model, so no NoCostModel comes first.
			pp := &conway.ConwayProtocolParameters{
				AdaPerUtxoByte: 4_310,
				CostModels:     map[uint][]int64{0: {1}, 2: {1}},
			}
			pp.ProtocolVersion.Major = 10
			err = ValidateTxConway(tx, 0, ls, pp)
			require.Error(t, err)
			smallIdx, translationIdx := -1, -1
			for idx, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
				if _, ok := errors.AsType[*OutputTooSmallError](joined); ok {
					smallIdx = idx
				}
				var translation error
				if c, ok := errors.AsType[*CollectErrorsError](joined); ok {
					require.True(t, tc.collect, "unexpected CollectErrors: %v", err)
					require.NotEmpty(t, c.Errs)
					translation = c.Errs[len(c.Errs)-1]
				} else if e, ok := errors.AsType[*TranslationError](joined); ok {
					translation = e
				}
				if translation == nil {
					continue
				}
				_, ok := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](translation)
				require.True(t, ok, "not the donation translation: %v", translation)
				translationIdx = idx
			}
			require.NotEqual(t, -1, smallIdx, "no OutputTooSmall: %v", err)
			require.NotEqual(t, -1, translationIdx, "no donation translation: %v", err)
			assert.Less(t, smallIdx, translationIdx, "failures: %v", err)
		})
	}
}
