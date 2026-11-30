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

package utxorpc

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	pdata "github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
)

type evalTxLedgerStub struct {
	UtxorpcLedgerState

	redeemers map[lcommon.RedeemerKey]lcommon.ExUnits
}

func (s *evalTxLedgerStub) EvaluateTxContext(
	context.Context,
	lcommon.Transaction,
) (uint64, lcommon.ExUnits, map[lcommon.RedeemerKey]lcommon.ExUnits, error) {
	return 1, lcommon.ExUnits{Memory: 3, Steps: 3}, s.redeemers, nil
}

// The UTxO RPC v1alpha RedeemerPurpose enum has no value for a Dijkstra
// guarding redeemer; emitting Tag+1 for it would put an undefined enum value
// on the wire.
func TestEvalTxOmitsRedeemerPurposesOutsideSchema(t *testing.T) {
	t.Parallel()
	_, txCbor, _ := firstTxInFixtureBlocks(t, 40)
	stub := &evalTxLedgerStub{
		redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {
				Memory: 1,
				Steps:  1,
			},
			{Tag: lcommon.RedeemerTagGuarding, Index: 0}: {
				Memory: 2,
				Steps:  2,
			},
		},
	}
	srv := &submitServiceServer{utxorpc: NewUtxorpc(UtxorpcConfig{
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		LedgerState:   stub,
		QueryDatabase: stubQueryDB(stub),
	})}

	out, err := srv.EvalTx(
		context.Background(),
		connect.NewRequest(&submit.EvalTxRequest{
			Tx: &submit.AnyChainTx{
				Type: &submit.AnyChainTx_Raw{Raw: txCbor},
			},
		}),
	)

	require.NoError(t, err)
	report := out.Msg.GetReport().GetCardano()
	require.Empty(t, report.GetErrors())
	require.Len(t, report.GetRedeemers(), 1)
	r := report.GetRedeemers()[0]
	require.Equal(
		t,
		cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
		r.GetPurpose(),
	)
	require.Equal(t, uint64(1), r.GetExUnits().GetSteps())
}

// buildThreeSpendRedeemerTx returns a Conway transaction with three spend
// redeemers whose witness map lists them out of index order, and the CBOR of
// each redeemer's data by index.
func buildThreeSpendRedeemerTx(t *testing.T) ([]byte, [][]byte) {
	t.Helper()
	inputs := make([]any, 0, 3)
	for i := range 3 {
		txHash := make([]byte, 32)
		txHash[0] = byte(0x40 + i)
		inputs = append(inputs, []any{txHash, uint64(0)})
	}
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{Number: 258, Content: inputs},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1000000),
		}},
		2: uint64(200000),
	})
	require.NoError(t, err)

	dataCbor := make([][]byte, 3)
	for i := range dataCbor {
		dataCbor[i], err = pdata.Encode(
			pdata.NewByteString([]byte{byte(0x10 + i), 0x01}),
		)
		require.NoError(t, err)
	}
	redeemerMapCbor := []byte{0xa3}
	for _, idx := range []uint64{2, 0, 1} {
		keyCbor, err := cbor.Encode([]uint64{0, idx})
		require.NoError(t, err)
		valCbor, err := cbor.Encode([]any{
			cbor.RawMessage(dataCbor[idx]),
			[]any{uint64(1_000), uint64(50_000)},
		})
		require.NoError(t, err)
		redeemerMapCbor = append(redeemerMapCbor, keyCbor...)
		redeemerMapCbor = append(redeemerMapCbor, valCbor...)
	}

	txCbor := []byte{0x84}
	txCbor = append(txCbor, bodyCbor...)
	txCbor = append(txCbor, 0xa1, 0x05)
	txCbor = append(txCbor, redeemerMapCbor...)
	txCbor = append(txCbor, 0xf5, 0xf6)
	return txCbor, dataCbor
}

// cardano-node lists EvalTx redeemers in (purpose, index) order on every
// call and carries each redeemer's data CBOR as original_cbor.
func TestEvalTxRedeemersOrderedWithOriginalCbor(t *testing.T) {
	t.Parallel()
	txCbor, dataCbor := buildThreeSpendRedeemerTx(t)
	stub := &evalTxLedgerStub{
		redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{
			{Tag: lcommon.RedeemerTagMint, Index: 0}:  {Memory: 4, Steps: 4},
			{Tag: lcommon.RedeemerTagSpend, Index: 2}: {Memory: 3, Steps: 3},
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {Memory: 1, Steps: 1},
			{Tag: lcommon.RedeemerTagSpend, Index: 1}: {Memory: 2, Steps: 2},
		},
	}
	srv := &submitServiceServer{utxorpc: NewUtxorpc(UtxorpcConfig{
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		LedgerState:   stub,
		QueryDatabase: stubQueryDB(stub),
	})}

	// Go randomizes map iteration, so a single call can pass by chance.
	for range 32 {
		out, err := srv.EvalTx(
			context.Background(),
			connect.NewRequest(&submit.EvalTxRequest{
				Tx: &submit.AnyChainTx{
					Type: &submit.AnyChainTx_Raw{Raw: txCbor},
				},
			}),
		)
		require.NoError(t, err)
		redeemers := out.Msg.GetReport().GetCardano().GetRedeemers()
		require.Len(t, redeemers, 4)
		for i, r := range redeemers[:3] {
			require.Equal(
				t,
				cardano.RedeemerPurpose_REDEEMER_PURPOSE_SPEND,
				r.GetPurpose(),
			)
			require.Equal(t, uint32(i), r.GetIndex()) // #nosec G115
			require.Equal(t, uint64(i+1), r.GetExUnits().GetSteps())
			require.Equal(t, dataCbor[i], r.GetOriginalCbor())
		}
		require.Equal(
			t,
			cardano.RedeemerPurpose_REDEEMER_PURPOSE_MINT,
			redeemers[3].GetPurpose(),
		)
		// The transaction carries no mint redeemer, so there is no data.
		require.Empty(t, redeemers[3].GetOriginalCbor())
	}
}
