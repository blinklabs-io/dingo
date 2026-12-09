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
	"maps"
	"slices"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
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
