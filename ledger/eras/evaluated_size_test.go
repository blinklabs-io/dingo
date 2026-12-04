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
	"math/big"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	gdijkstra "github.com/blinklabs-io/gouroboros/ledger/dijkstra"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	"github.com/blinklabs-io/plutigo/lang"
	"github.com/stretchr/testify/require"
)

func evaluatedFeeTestPrices() lcommon.ExUnitPrice {
	return lcommon.ExUnitPrice{
		MemPrice:  &cbor.Rat{Rat: big.NewRat(577, 10_000)},
		StepPrice: &cbor.Rat{Rat: big.NewRat(721, 10_000_000)},
	}
}

func encodeExUnits(t *testing.T, units lcommon.ExUnits) []byte {
	t.Helper()
	encoded, err := cbor.Encode([]int64{units.Memory, units.Steps})
	require.NoError(t, err)
	return encoded
}

// withRedeemerUnits rewrites the only occurrence of the from units encoding
// in raw, so the rest of the transaction keeps its exact bytes.
func withRedeemerUnits(
	t *testing.T,
	raw []byte,
	from, to lcommon.ExUnits,
) []byte {
	t.Helper()
	old := encodeExUnits(t, from)
	require.Equal(t, 1, bytes.Count(raw, old))
	return bytes.Replace(raw, old, encodeExUnits(t, to), 1)
}

// The reported fee is the minimum fee of the transaction carrying the
// evaluated units, whatever placeholder units the submitted one carries.
func TestEvaluateTxConwayFeeIgnoresPlaceholderUnits(t *testing.T) {
	t.Parallel()
	raw := readErasFixture(t, preprodSerialiseDataTxFile)
	tx, err := conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	var declared lcommon.ExUnits
	for _, value := range tx.Witnesses().Redeemers().Iter() {
		declared = value.ExUnits
	}

	var inputTxBytes [][]byte
	_, err = cbor.Decode(
		readErasFixture(t, preprodSerialiseDataInputsFile),
		&inputTxBytes,
	)
	require.NoError(t, err)
	ls := preprodLedgerState{mockLedgerState: newMockLedgerState()}
	ls.networkId = uint(lcommon.AddressNetworkTestnet)
	for _, inputRaw := range inputTxBytes {
		inputTx, err := conway.NewConwayTransactionFromCbor(inputRaw)
		require.NoError(t, err)
		for idx, output := range inputTx.Outputs() {
			input := shelley.MustNewShelleyTransactionInput(
				inputTx.Hash().String(),
				idx,
			)
			ls.addUtxo(&input, output)
		}
	}

	refScriptOnly := preprodFixtureProtocolParams(t)
	refScriptOnly.MinFeeRefScriptCostPerByte = &cbor.Rat{
		Rat: big.NewRat(15, 1),
	}
	pp := *refScriptOnly
	pp.MinFeeA = 44
	pp.MinFeeB = 155381
	pp.ExecutionCosts = evaluatedFeeTestPrices()

	_, evaluated, _, err := EvaluateTxConway(tx, ls, &pp)
	require.NoError(t, err)
	require.NotEqual(t, declared, evaluated)

	evaluatedRaw := withRedeemerUnits(t, raw, declared, evaluated)
	evaluatedTx, err := conway.NewConwayTransactionFromCbor(evaluatedRaw)
	require.NoError(t, err)
	refScriptFee, _, _, err := EvaluateTxConway(evaluatedTx, ls, refScriptOnly)
	require.NoError(t, err)
	want := CalculateMinFee(
		TxSizeForFee(evaluatedTx),
		evaluated,
		pp.MinFeeA,
		pp.MinFeeB,
		pp.ExecutionCosts.MemPrice.ToBigRat(),
		pp.ExecutionCosts.StepPrice.ToBigRat(),
	) + refScriptFee

	for _, tc := range []struct {
		name  string
		units lcommon.ExUnits
	}{
		{"smaller", lcommon.ExUnits{Memory: 1, Steps: 1}},
		{"zero", lcommon.ExUnits{}},
		{"equal", evaluated},
		{"larger", lcommon.ExUnits{Memory: 1 << 40, Steps: 1 << 40}},
		{"declared", declared},
	} {
		// Sequential: the subtests share a mock ledger state that is not
		// safe for concurrent use.
		t.Run(tc.name, func(t *testing.T) {
			placeholder, err := conway.NewConwayTransactionFromCbor(
				withRedeemerUnits(t, raw, declared, tc.units),
			)
			require.NoError(t, err)
			fee, units, _, err := EvaluateTxConway(placeholder, ls, &pp)
			require.NoError(t, err)
			require.Equal(t, evaluated, units)
			require.Equal(t, want, fee)
		})
	}
}

func TestEvaluateTxDijkstraFeeIgnoresPlaceholderUnits(t *testing.T) {
	t.Parallel()
	plain := plutusProgramBytes(t, v4PlainProgram)
	for _, tc := range []struct {
		name  string
		level v4TestLevel
	}{
		{"top-level", v4TopLevelMint},
		{"sub-transaction", v4ChildLevel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			params := dijkstraEvaluateTestParams(t)
			params.MinFeeA = 44
			params.MinFeeB = 155381
			params.ExecutionCosts = evaluatedFeeTestPrices()
			ls := newMockLedgerState()
			script := plutusScriptForVersion(lang.LanguageVersionV4, plain)
			build := func(units lcommon.ExUnits) *gdijkstra.DijkstraTransaction {
				raw, err := cbor.Encode(
					newDijkstraPlutusLevelTx(t, tc.level, script, units),
				)
				require.NoError(t, err)
				tx, err := gdijkstra.NewDijkstraTransactionFromCbor(raw)
				require.NoError(t, err)
				return tx
			}

			_, evaluated, _, err := EvaluateTxDijkstra(
				build(lcommon.ExUnits{}), ls, params,
			)
			require.NoError(t, err)
			evaluatedTx := build(evaluated)
			want, err := dijkstraEvaluationFee(
				evaluatedTx,
				TxSizeForFee(evaluatedTx),
				ls,
				params,
				evaluated,
			)
			require.NoError(t, err)

			for _, units := range []lcommon.ExUnits{
				{Memory: 1, Steps: 1},
				evaluated,
				{Memory: 1 << 40, Steps: 1 << 40},
			} {
				fee, total, _, err := EvaluateTxDijkstra(
					build(units), ls, params,
				)
				require.NoError(t, err)
				require.Equal(t, evaluated, total)
				require.Equal(t, want, fee, "placeholder %+v", units)
			}
		})
	}
}

func TestRedeemerUnitsSizeDelta(t *testing.T) {
	t.Parallel()
	key := lcommon.RedeemerKey{Tag: lcommon.RedeemerTagSpend, Index: 1}
	evaluated := map[lcommon.RedeemerKey]lcommon.ExUnits{
		// 2-byte and 5-byte shortest encodings.
		key: {Memory: 200, Steps: 70_000},
	}
	datum := []byte{0xd8, 0x79, 0x80} // Constr 0 []
	for _, tc := range []struct {
		name    string
		witness []byte
		want    int64
	}{
		{
			// {5: [[0, 1, d, [1, 1]]]}: 1-byte units grow by 1 and 4.
			name: "legacy array",
			witness: bytes.Join([][]byte{
				{0xa1, 0x05, 0x81, 0x84, 0x00, 0x01}, datum, {0x82, 0x01, 0x01},
			}, nil),
			want: 5,
		},
		{
			// {5: {[0, 1]: [d, [uint64 0, uint64 0]]}}: 9-byte units shrink.
			name: "map",
			witness: bytes.Join([][]byte{
				{0xa1, 0x05, 0xa1, 0x82, 0x00, 0x01, 0x82}, datum,
				{0x82, 0x1b, 0, 0, 0, 0, 0, 0, 0, 0},
				{0x1b, 0, 0, 0, 0, 0, 0, 0, 0},
			}, nil),
			want: -11,
		},
		{
			// Indefinite witness set, redeemer list and entry; a vkey
			// witness field precedes the redeemers. 1-byte units grow by 1
			// and 4, so only a walk through the indefinite items sees them.
			name: "indefinite",
			witness: bytes.Join([][]byte{
				{0xbf, 0x00, 0x80, 0x05, 0x9f, 0x9f, 0x00, 0x01}, datum,
				{0x82, 0x01, 0x01, 0xff, 0xff, 0xff},
			}, nil),
			want: 5,
		},
		{
			// A redeemer that was not evaluated keeps its units.
			name: "not evaluated",
			witness: bytes.Join([][]byte{
				{0xa1, 0x05, 0xa1, 0x82, 0x01, 0x00, 0x82}, datum,
				{0x82, 0x01, 0x01},
			}, nil),
			want: 0,
		},
		{
			name:    "no redeemers",
			witness: []byte{0xa1, 0x00, 0x80},
			want:    0,
		},
		{
			name:    "truncated",
			witness: []byte{0xa1, 0x05, 0x81, 0x84, 0x00},
			want:    0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(
				t,
				tc.want,
				redeemerUnitsSizeDelta(tc.witness, evaluated),
			)
		})
	}
}
