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
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/alonzo"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A PlutusV1 spend of an output holding an inline datum: the node reports a
// BadTranslation for the redeemer, naming the spent input as the source.
// A treasury donation instead hides the transaction from the script.
func TestConwayRuleFailureDetail_Translation(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	scriptHash := v1Script.Hash()
	scriptAddr := append([]byte{0x70}, scriptHash[:]...)
	spent := rejectionTestInput(0x01)
	inlineDatum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	spentOutput, err := cbor.Encode(map[uint]any{
		0: scriptAddr,
		1: uint64(5_000_000),
		2: []any{1, cbor.Tag{Number: 24, Content: inlineDatum}},
	})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(spentOutput)
	require.NoError(t, err)
	ls := newMockLedgerState()
	ls.addUtxo(spent, out)
	tx := func(donation uint64) lcommon.Transaction {
		body := map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{},
			2: uint64(200_000),
		}
		if donation > 0 {
			body[22] = donation
		}
		raw, err := cbor.Encode([]any{
			body,
			map[uint]any{
				3: []any{[]byte(v1Script)},
				5: []any{[]any{0, 0, uint64(0), []any{uint64(1), uint64(1)}}},
			},
			true,
			nil,
		})
		require.NoError(t, err)
		decoded, err := conway.NewConwayTransactionFromCbor(raw)
		require.NoError(t, err)
		return decoded
	}
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 10

	cause := lcommon.InlineDatumsNotSupportedError{PlutusVersion: "PlutusV1"}
	detail := conwayRuleFailureDetail(cause, tx(0), 0, ls, pp)
	var translation *TranslationError
	require.ErrorAs(t, detail, &translation)
	require.ErrorIs(t, detail, cause)
	assert.Equal(t, 1, translation.Redeemers)
	require.NotNil(t, translation.InlineDatumInput)
	assert.Equal(t, spent.String(), translation.InlineDatumInput.String())
	assert.Nil(t, translation.InlineDatumOutput)

	donation := conway.TreasuryDonationWithPlutusV1V2Error{
		Donation:      7,
		PlutusVersion: "PlutusV1",
	}
	detail = conwayRuleFailureDetail(donation, tx(7), 0, ls, pp)
	require.ErrorAs(t, detail, &translation)
	require.ErrorIs(t, detail, donation)
	assert.Equal(t, 1, translation.Redeemers)
	assert.Nil(t, translation.InlineDatumInput)
}

// The node's PlutusV1 and PlutusV2 contexts reject voting procedures,
// proposal procedures, a treasury donation and a current treasury value, in
// that order, before translating any input. A failure behind an earlier one
// is not what the node reports, so it keeps no translation detail.
func TestConwayRuleFailureDetail_TranslationYieldsToEarlierGuard(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	scriptHash := v1Script.Hash()
	scriptAddr := append([]byte{0x70}, scriptHash[:]...)
	spent := rejectionTestInput(0x01)
	inlineDatum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	spentOutput, err := cbor.Encode(map[uint]any{
		0: scriptAddr,
		1: uint64(5_000_000),
		2: []any{1, cbor.Tag{Number: 24, Content: inlineDatum}},
	})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(spentOutput)
	require.NoError(t, err)
	// Each parallel case needs its own state: UtxoById counts lookups.
	newLedgerState := func() *mockLedgerState {
		ls := newMockLedgerState()
		ls.addUtxo(spent, out)
		return ls
	}
	tx := func(extra map[uint]any) lcommon.Transaction {
		body := map[uint]any{
			0: rejectionTestInputSet(spent),
			1: []any{},
			2: uint64(200_000),
		}
		maps.Copy(body, extra)
		raw, err := cbor.Encode([]any{
			body,
			map[uint]any{
				3: []any{[]byte(v1Script)},
				5: []any{[]any{0, 0, uint64(0), []any{uint64(1), uint64(1)}}},
			},
			true,
			nil,
		})
		require.NoError(t, err)
		decoded, err := conway.NewConwayTransactionFromCbor(raw)
		require.NoError(t, err)
		return decoded
	}
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 10
	proposal := cbor.RawMessage(proposalTestProcedure(
		t, proposalTestAccount(0xe0, 0x01), []any{6},
	))
	// A committee hot key voting yes on one action, built by hand because a
	// CBOR map keyed by arrays has no Go map form.
	voter, err := cbor.Encode([]any{0, rejectionTestHash28(0x66).Bytes()})
	require.NoError(t, err)
	actionId, err := cbor.Encode([]any{make([]byte, 32), uint64(0)})
	require.NoError(t, err)
	vote, err := cbor.Encode([]any{1, nil})
	require.NoError(t, err)
	votes := cbor.RawMessage(slices.Concat(
		[]byte{0xa1}, voter, []byte{0xa1}, actionId, vote,
	))
	donation := conway.TreasuryDonationWithPlutusV1V2Error{
		Donation:      7,
		PlutusVersion: "PlutusV1",
	}
	inline := lcommon.InlineDatumsNotSupportedError{PlutusVersion: "PlutusV1"}
	tests := map[string]struct {
		cause error
		extra map[uint]any
	}{
		"donation behind voting procedures": {
			donation,
			map[uint]any{19: votes, 22: uint64(7)},
		},
		"inline datum behind voting procedures": {
			inline,
			map[uint]any{19: votes},
		},
		"donation behind proposal procedures": {
			donation,
			map[uint]any{
				20: cbor.NewSetType([]cbor.RawMessage{proposal}, true),
				22: uint64(7),
			},
		},
		"inline datum behind proposal procedures": {
			inline,
			map[uint]any{20: cbor.NewSetType([]cbor.RawMessage{proposal}, true)},
		},
		"inline datum behind donation": {
			inline,
			map[uint]any{22: uint64(7)},
		},
		"inline datum behind current treasury value": {
			inline,
			map[uint]any{21: uint64(0)},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			detail := conwayRuleFailureDetail(
				tc.cause, tx(tc.extra), 0, newLedgerState(), pp,
			)
			var translation *TranslationError
			assert.NotErrorAs(t, detail, &translation)
			assert.ErrorIs(t, detail, tc.cause)
		})
	}
}

// transTxOutV1 (Babbage/TxInfo.hs) rejects a reference script, then an
// inline datum, then a Byron address, translating spent inputs before
// created outputs. An earlier failure is not the inline datum the node
// reports, so it keeps no translation detail.
func TestConwayRuleFailureDetail_TranslationStopsAtEarlierOutput(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	scriptHash := v1Script.Hash()
	scriptAddr := append([]byte{0x70}, scriptHash[:]...)
	inlineDatum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	refScript, err := cbor.Encode([]any{1, []byte(v1Script)})
	require.NoError(t, err)
	output := func(addr []byte, datum, ref bool) *babbage.BabbageTransactionOutput {
		fields := map[uint]any{0: addr, 1: uint64(5_000_000)}
		if datum {
			fields[2] = []any{1, cbor.Tag{Number: 24, Content: inlineDatum}}
		}
		if ref {
			fields[3] = cbor.Tag{Number: 24, Content: refScript}
		}
		raw, err := cbor.Encode(fields)
		require.NoError(t, err)
		out, err := babbage.NewBabbageTransactionOutputFromCbor(raw)
		require.NoError(t, err)
		return out
	}
	byronAddr, err := lcommon.NewByronAddressFromParts(
		lcommon.ByronAddressTypePubkey,
		bytes.Repeat([]byte{0x55}, lcommon.AddressHashSize),
		lcommon.ByronAddressAttributes{},
	)
	require.NoError(t, err)
	keyAddr := append([]byte{0x60}, rejectionTestHash28(0x44).Bytes()...)
	// earlier sorts before spent, so the node translates it first.
	earlier := rejectionTestInput(0x00)
	spent := rejectionTestInput(0x01)
	tests := map[string]struct {
		earlier lcommon.TransactionOutput
		spent   lcommon.TransactionOutput
	}{
		"byron input before the inline datum": {
			earlier: byron.ByronTransactionOutput{
				OutputAddress: byronAddr,
				OutputAmount:  2_000_000,
			},
			spent: output(scriptAddr, true, false),
		},
		"reference script before the inline datum": {
			earlier: output(keyAddr, false, true),
			spent:   output(scriptAddr, true, false),
		},
		"reference script beside the inline datum": {
			earlier: output(keyAddr, false, false),
			spent:   output(scriptAddr, true, true),
		},
	}
	pp := &conway.ConwayProtocolParameters{}
	pp.ProtocolVersion.Major = 10
	cause := lcommon.InlineDatumsNotSupportedError{PlutusVersion: "PlutusV1"}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls := newMockLedgerState()
			ls.addUtxo(earlier, tc.earlier)
			ls.addUtxo(spent, tc.spent)
			raw, err := cbor.Encode([]any{
				map[uint]any{
					0: rejectionTestInputSet(earlier, spent),
					1: []any{},
					2: uint64(200_000),
				},
				map[uint]any{
					3: []any{[]byte(v1Script)},
					5: []any{[]any{0, 1, uint64(0), []any{uint64(1), uint64(1)}}},
				},
				true,
				nil,
			})
			require.NoError(t, err)
			tx, err := conway.NewConwayTransactionFromCbor(raw)
			require.NoError(t, err)
			detail := conwayRuleFailureDetail(cause, tx, 0, ls, pp)
			var translation *TranslationError
			assert.NotErrorAs(t, detail, &translation)
			assert.ErrorIs(t, detail, cause)
		})
	}
}

// collectErrorLists describes each CollectErrors list among a ValidateTxConway
// failure's rule failures, a NoCostModel or BadTranslation reported alone
// counting as a list of one, and every other failure but those
// collectErrorsFixtureFailure skips.
func collectErrorLists(t *testing.T, err error) (lists [][]string, others []string) {
	t.Helper()
	require.Error(t, err)
	describe := func(e error) string {
		switch e := e.(type) {
		case *NoRedeemerError:
			return fmt.Sprintf("NoRedeemer %d", e.Tag)
		case *NoCostModelError:
			return fmt.Sprintf("NoCostModel %d", e.Language)
		case *TranslationError:
			if _, ok := errors.AsType[conway.TreasuryDonationWithPlutusV1V2Error](e); ok {
				return "BadTranslation donation"
			}
			return "BadTranslation inline datum"
		}
		t.Fatalf("unexpected collect error %T", e)
		return ""
	}
	for _, joined := range err.(interface{ Unwrap() []error }).Unwrap() {
		if c, ok := errors.AsType[*CollectErrorsError](joined); ok {
			var list []string
			for _, e := range c.Errs {
				list = append(list, describe(e))
			}
			lists = append(lists, list)
			continue
		}
		if e, ok := errors.AsType[*NoCostModelError](joined); ok {
			lists = append(lists, []string{describe(e)})
			continue
		}
		if e, ok := errors.AsType[*TranslationError](joined); ok {
			lists = append(lists, []string{describe(e)})
			continue
		}
		if m, ok := errors.AsType[*MissingRedeemerError](joined); ok {
			for _, purpose := range m.Purposes {
				others = append(others, fmt.Sprintf("MissingRedeemer %d", purpose.Tag))
			}
			continue
		}
		if !collectErrorsFixtureFailure(joined) {
			others = append(others, joined.Error())
		}
	}
	return lists, others
}

// collectErrorsFixtureFailure reports whether err is one the collect-errors
// fixtures cause by design: their scripts are not valid flat programs, and
// they carry no collateral or script data hash.
func collectErrorsFixtureFailure(err error) bool {
	if _, ok := errors.AsType[alonzo.NoCollateralInputsError](err); ok {
		return true
	}
	if _, ok := errors.AsType[lcommon.MissingScriptDataHashError](err); ok {
		return true
	}
	_, ok := errors.AsType[lcommon.MalformedScriptWitnessesError](err)
	return ok
}

// collectErrorsTestTx builds a Conway transaction spending spent, locked by
// spendScript, and minting one token under mintScript when it is not nil,
// with the given redeemers and treasury donation. Its one output balances
// the spent input and the mint against the fee and the donation.
func collectErrorsTestTx(
	t *testing.T,
	spent shelley.ShelleyTransactionInput,
	spendScript, mintScript lcommon.Script,
	redeemers []any,
	donation uint64,
) lcommon.Transaction {
	t.Helper()
	const fee = 200_000
	body := map[uint]any{
		0: rejectionTestInputSet(spent),
		2: uint64(fee),
	}
	if donation > 0 {
		body[22] = donation
	}
	var minted map[lcommon.Blake2b224]map[string]int64
	witnesses := map[uint]any{}
	if len(redeemers) > 0 {
		witnesses[5] = redeemers
	}
	seen := map[lcommon.ScriptHash]bool{}
	for _, script := range []lcommon.Script{spendScript, mintScript} {
		if script == nil || seen[script.Hash()] {
			continue
		}
		seen[script.Hash()] = true
		switch s := script.(type) {
		case lcommon.PlutusV1Script:
			witnesses[3] = append(witnessList(witnesses[3]), []byte(s))
		case lcommon.PlutusV3Script:
			witnesses[7] = append(witnessList(witnesses[7]), []byte(s))
		}
	}
	if mintScript != nil {
		policy := mintScript.Hash()
		body[9] = map[cbor.ByteString]map[cbor.ByteString]int64{
			cbor.NewByteString(policy[:]): {cbor.NewByteString([]byte("tok")): 1},
		}
		minted = map[lcommon.Blake2b224]map[string]int64{policy: {"tok": 1}}
	}
	body[1] = []any{cbor.RawMessage(rejectionTestOutputCbor(
		t, rejectionTestHash28(0x44), collectErrorsTestSpent-fee-donation, minted,
	))}
	raw, err := cbor.Encode([]any{body, witnesses, true, nil})
	require.NoError(t, err)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	return tx
}

func witnessList(v any) []any {
	if list, ok := v.([]any); ok {
		return list
	}
	return nil
}

// collectErrorsTestSpent is the coin held by collectErrorsTestLedger's output.
const collectErrorsTestSpent = 5_000_000

// collectErrorsTestPparams has cost models for the given languages and
// limits that no test transaction reaches.
func collectErrorsTestPparams(costModels map[uint][]int64) *conway.ConwayProtocolParameters {
	pp := &conway.ConwayProtocolParameters{
		CostModels:   costModels,
		MaxTxSize:    16_384,
		MaxValueSize: 5_000,
		MaxTxExUnits: lcommon.ExUnits{Memory: 1_000_000, Steps: 1_000_000},
	}
	pp.ProtocolVersion.Major = 10
	return pp
}

// collectErrorsTestLedger holds spent, an output locked by script with an
// inline datum.
func collectErrorsTestLedger(
	t *testing.T,
	spent shelley.ShelleyTransactionInput,
	script lcommon.Script,
) *mockLedgerState {
	t.Helper()
	inlineDatum, err := cbor.Encode(uint64(42))
	require.NoError(t, err)
	hash := script.Hash()
	raw, err := cbor.Encode(map[uint]any{
		0: append([]byte{0x70}, hash[:]...),
		1: uint64(collectErrorsTestSpent),
		2: []any{1, cbor.Tag{Number: 24, Content: inlineDatum}},
	})
	require.NoError(t, err)
	out, err := babbage.NewBabbageTransactionOutputFromCbor(raw)
	require.NoError(t, err)
	ls := newMockLedgerState()
	ls.addUtxo(spent, out)
	return ls
}

// collectPlutusScriptsWithContext (Alonzo/Plutus/Evaluate.hs) looks up a
// script's cost model when it reaches a script with a redeemer before any
// failure, and reports NoCostModel for its language inside the one
// CollectErrors list, ahead of building its context. A script with no
// redeemer, or behind an earlier failure, is never looked up.
func TestValidateTxConwayReportsNoCostModelInCollectErrors(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x03})
	spendRedeemer := []any{0, 0, uint64(0), []any{uint64(1), uint64(1)}}
	mintRedeemer := []any{1, 0, uint64(0), []any{uint64(1), uint64(1)}}
	model := []int64{1}
	spent := rejectionTestInput(0x01)
	tests := map[string]struct {
		spendScript lcommon.Script
		mintScript  lcommon.Script
		redeemers   []any
		costModels  map[uint][]int64
		want        [][]string
		others      []string
	}{
		"alone": {
			spendScript: v3Script,
			redeemers:   []any{spendRedeemer},
			want:        [][]string{{"NoCostModel 2"}},
		},
		"before a missing redeemer": {
			spendScript: v3Script,
			mintScript:  v3Script,
			redeemers:   []any{spendRedeemer},
			want:        [][]string{{"NoRedeemer 1", "NoCostModel 2"}},
			others:      []string{"MissingRedeemer 1"},
		},
		"behind a missing redeemer": {
			spendScript: v3Script,
			mintScript:  v3Script,
			redeemers:   []any{mintRedeemer},
			want:        [][]string{{"NoRedeemer 0"}},
			others:      []string{"MissingRedeemer 0"},
		},
		// gouroboros also reports a Plutus witness in a transaction with
		// no redeemers as extraneous.
		"script without a redeemer": {
			spendScript: v3Script,
			want:        [][]string{{"NoRedeemer 0"}},
			others: []string{
				"MissingRedeemer 0",
				"conway utxo validation rule 17: extraneous Plutus script witnesses",
			},
		},
		// The spend comes first, whichever language gouroboros reports.
		"first script's language": {
			spendScript: v3Script,
			mintScript:  v1Script,
			redeemers:   []any{spendRedeemer, mintRedeemer},
			want:        [][]string{{"NoCostModel 2"}},
		},
		// The cost model is looked up before the PlutusV1 context that
		// cannot hold the inline datum is built.
		"before a translation": {
			spendScript: v1Script,
			redeemers:   []any{spendRedeemer},
			want:        [][]string{{"NoCostModel 0"}},
		},
		"at the first script that has none": {
			spendScript: v3Script,
			mintScript:  v1Script,
			redeemers:   []any{spendRedeemer, mintRedeemer},
			costModels:  map[uint][]int64{2: model},
			want:        [][]string{{"NoCostModel 0"}},
		},
		"translation with every cost model": {
			spendScript: v1Script,
			redeemers:   []any{spendRedeemer},
			costModels:  map[uint][]int64{0: model},
			want:        [][]string{{"BadTranslation inline datum"}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls := collectErrorsTestLedger(t, spent, tc.spendScript)
			tx := collectErrorsTestTx(
				t, spent, tc.spendScript, tc.mintScript, tc.redeemers, 0,
			)
			lists, others := collectErrorLists(
				t, ValidateTxConway(tx, 0, ls, collectErrorsTestPparams(tc.costModels)),
			)
			assert.Equal(t, tc.want, lists)
			assert.Equal(t, tc.others, others)
		})
	}
}

// guardConwayFeaturesForPlutusV1V2 (Conway/TxInfo.hs) rejects a treasury
// donation before a PlutusV1 context translates any input, so the node
// reports the donation's BadTranslation and never the inline datum behind it.
func TestValidateTxConwayReportsInlineDatumBehindDonationOnce(t *testing.T) {
	t.Parallel()
	v1Script := lcommon.PlutusV1Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x00})
	v3Script := lcommon.PlutusV3Script([]byte{0x4e, 0x4d, 0x01, 0x00, 0x03})
	spendRedeemer := []any{0, 0, uint64(0), []any{uint64(1), uint64(1)}}
	spent := rejectionTestInput(0x01)
	tests := map[string]struct {
		mintScript lcommon.Script
		want       [][]string
		others     []string
	}{
		"alone": {
			want: [][]string{{"BadTranslation donation"}},
		},
		"with a missing redeemer": {
			mintScript: v3Script,
			want:       [][]string{{"NoRedeemer 1", "BadTranslation donation"}},
			others:     []string{"MissingRedeemer 1"},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ls := collectErrorsTestLedger(t, spent, v1Script)
			tx := collectErrorsTestTx(
				t, spent, v1Script, tc.mintScript, []any{spendRedeemer}, 7,
			)
			pp := collectErrorsTestPparams(map[uint][]int64{0: {1}, 2: {1}})
			lists, others := collectErrorLists(t, ValidateTxConway(tx, 0, ls, pp))
			assert.Equal(t, tc.want, lists)
			assert.Equal(t, tc.others, others)
		})
	}
}

// For one script, apply (Alonzo/Plutus/Evaluate.hs) looks up the cost model
// before it builds the context, so NoCostModel wins over a BadTranslation for
// the same script whichever rule gouroboros found each in.
func TestCollectErrorsFailureCostModelBeforeTranslation(t *testing.T) {
	t.Parallel()
	spend := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend}
	noCostModel := &NoCostModelError{
		Err:   lcommon.MissingCostModelError{Version: 0},
		first: spend,
	}
	translation := &TranslationError{
		Err:   conway.TreasuryDonationWithPlutusV1V2Error{PlutusVersion: "PlutusV1"},
		first: spend,
	}
	got := collectErrorsFailure([]rankedRuleFailure{
		{rank: collectErrorsRank(), err: translation},
		{rank: collectErrorsRank(), err: noCostModel},
	}, nil)
	require.Len(t, got, 1)
	assert.Same(t, noCostModel, got[0].err)
}
