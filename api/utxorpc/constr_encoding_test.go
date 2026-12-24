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
	"bytes"
	"context"
	"io"
	"log/slog"
	"testing"

	"connectrpc.com/connect"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	pdata "github.com/blinklabs-io/plutigo/data"
	"github.com/stretchr/testify/require"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/cardano"
	"github.com/utxorpc/go-codegen/utxorpc/v1alpha/submit"
	betacardano "github.com/utxorpc/go-codegen/utxorpc/v1beta/cardano"
	betasubmit "github.com/utxorpc/go-codegen/utxorpc/v1beta/submit"
	"google.golang.org/protobuf/proto"
)

// constrTagDatum is Constr 5 holding constructors 0, 6, 7, 127, 128 and 130,
// which between them cover every branch of the CBOR tag form.
func constrTagDatum() pdata.PlutusData {
	fields := make([]pdata.PlutusData, 0, 6)
	for _, idx := range []uint64{0, 6, 7, 127, 128, 130} {
		fields = append(fields, pdata.NewConstr(idx))
	}
	return pdata.NewConstr(5, fields...)
}

// requireConstrTagForm checks the UTxO RPC Constr tags of constrTagDatum.
func requireConstrTagForm(t *testing.T, got *cardano.PlutusData) {
	t.Helper()
	outer := got.GetConstr()
	require.NotNil(t, outer)
	require.Equal(t, uint32(126), outer.GetTag())
	require.Zero(t, outer.GetAnyConstructor())
	want := []struct {
		tag            uint32
		anyConstructor uint64
	}{
		{121, 0},
		{127, 0},
		{1280, 0},
		{1400, 0},
		{102, 128},
		{102, 130},
	}
	require.Len(t, outer.GetFields(), len(want))
	for i, w := range want {
		c := outer.GetFields()[i].GetConstr()
		require.NotNil(t, c, "field %d", i)
		require.Equal(t, w.tag, c.GetTag(), "field %d", i)
		require.Equal(
			t,
			w.anyConstructor,
			c.GetAnyConstructor(),
			"field %d",
			i,
		)
	}
}

// ReadData must encode a datum the way ReadUtxos and the other methods do,
// which use gouroboros' converter.
func TestReadDataConstrMatchesReadUtxosEncoding(t *testing.T) {
	t.Parallel()
	datum := constrTagDatum()
	raw, err := pdata.Encode(datum)
	require.NoError(t, err)
	want, err := lcommon.PlutusDataToUtxorpc(datum)
	require.NoError(t, err)
	key := bytes.Repeat([]byte{0x01}, 32)
	stub := &batchDatumStub{
		datums: func(context.Context, [][]byte) ([]*models.Datum, error) {
			return []*models.Datum{{Hash: key, RawDatum: raw}}, nil
		},
	}

	out, err := readDataWith(context.Background(), stub, [][]byte{key})

	require.NoError(t, err)
	require.Len(t, out.GetValues(), 1)
	got := out.GetValues()[0].GetCardano()
	requireConstrTagForm(t, got)
	require.True(t, proto.Equal(want, got), "got %v, want %v", got, want)
}

// buildSpendRedeemerTx returns a Conway transaction with one spend redeemer
// carrying the given data.
func buildSpendRedeemerTx(t *testing.T, data pdata.PlutusData) []byte {
	t.Helper()
	txHash := make([]byte, 32)
	bodyCbor, err := cbor.Encode(map[uint]any{
		0: cbor.Tag{
			Number:  258,
			Content: []any{[]any{txHash, uint64(0)}},
		},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1000000),
		}},
		2: uint64(200000),
	})
	require.NoError(t, err)
	dataCbor, err := pdata.Encode(data)
	require.NoError(t, err)
	valCbor, err := cbor.Encode([]any{
		cbor.RawMessage(dataCbor),
		[]any{uint64(1_000), uint64(50_000)},
	})
	require.NoError(t, err)
	txCbor := []byte{0x84}
	txCbor = append(txCbor, bodyCbor...)
	// Witness set {5: {[0, 0]: [data, ex_units]}}.
	txCbor = append(txCbor, 0xa1, 0x05, 0xa1, 0x82, 0x00, 0x00)
	txCbor = append(txCbor, valCbor...)
	txCbor = append(txCbor, 0xf5, 0xf6)
	return txCbor
}

// The EvalTx redeemer payload must use the same Constr encoding as ReadUtxos,
// in both schema versions.
func TestEvalTxRedeemerConstrMatchesReadUtxosEncoding(t *testing.T) {
	t.Parallel()
	datum := constrTagDatum()
	want, err := lcommon.PlutusDataToUtxorpc(datum)
	require.NoError(t, err)
	txCbor := buildSpendRedeemerTx(t, datum)
	stub := &evalTxLedgerStub{
		redeemers: map[lcommon.RedeemerKey]lcommon.ExUnits{
			{Tag: lcommon.RedeemerTagSpend, Index: 0}: {Memory: 1, Steps: 1},
		},
	}
	for _, version := range []wireVersion{wireV1Alpha, wireV1Beta} {
		srv := &submitServiceServer{
			utxorpc: NewUtxorpc(UtxorpcConfig{
				Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
				LedgerState:   stub,
				QueryDatabase: stubQueryDB(stub),
			}),
			version: version,
		}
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
		require.Len(t, redeemers, 1)
		got := redeemers[0].GetPayload()
		requireConstrTagForm(t, got)
		require.True(
			t,
			proto.Equal(want, got),
			"got %v, want %v",
			got,
			want,
		)
		if version != wireV1Beta {
			continue
		}
		converted, err := alphaToBetaMessage(out.Msg)
		require.NoError(t, err)
		resp, ok := converted.(*betasubmit.EvalTxResponse)
		require.True(t, ok, "converted to %T", converted)
		betaRedeemers := resp.GetReport().GetCardano().GetRedeemers()
		require.Len(t, betaRedeemers, 1)
		betaConstr := betaRedeemers[0].GetPayload().GetConstr()
		require.NotNil(t, betaConstr)
		require.Equal(t, uint32(126), betaConstr.GetTag())
		var betaWant betacardano.PlutusData
		wire, err := proto.Marshal(want)
		require.NoError(t, err)
		require.NoError(t, proto.Unmarshal(wire, &betaWant))
		require.True(
			t,
			proto.Equal(&betaWant, betaRedeemers[0].GetPayload()),
		)
	}
}
