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
	"os"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/stretchr/testify/require"
)

func readConwayTxFixture(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(
		"../../ledger/eras/testdata/preprod-conway-tx-133016611.cbor",
	)
	require.NoError(t, err)
	require.Equal(t, byte(0x84), raw[0], "fixture is a definite 4-element array")
	return raw
}

// EvalTx and SubmitTx decode with safedecode, so a transaction whose outer
// array is written with indefinite length must decode to the same
// transaction as its definite-length form.
func TestSafedecodeAcceptsIndefiniteLengthTransaction(t *testing.T) {
	t.Parallel()
	raw := readConwayTxFixture(t)
	indefinite := append(append([]byte{0x9f}, raw[1:]...), 0xff)

	wantType, err := safedecode.TransactionType(raw)
	require.NoError(t, err)
	gotType, err := safedecode.TransactionType(indefinite)
	require.NoError(t, err)
	require.Equal(t, wantType, gotType)

	want, err := safedecode.Transaction(wantType, raw)
	require.NoError(t, err)
	got, err := safedecode.Transaction(gotType, indefinite)
	require.NoError(t, err)
	require.Equal(t, want.Hash(), got.Hash())
	require.Equal(t, indefinite, got.Cbor())
}

// An output that carries neither a datum hash nor an inline datum converts
// with no Datum message, as cardano-node returns it.
func TestConvertMempoolTxOmitsAbsentDatum(t *testing.T) {
	t.Parallel()
	raw := readConwayTxFixture(t)
	txType, err := safedecode.TransactionType(raw)
	require.NoError(t, err)
	tx, err := safedecode.Transaction(txType, raw)
	require.NoError(t, err)

	for _, version := range []wireVersion{wireV1Alpha, wireV1Beta} {
		converted, err := convertMempoolTx(version, tx)
		require.NoError(t, err)
		require.Len(t, converted.GetOutputs(), len(tx.Outputs()))
		withoutDatum := 0
		for i, out := range tx.Outputs() {
			if out.DatumHash() != nil || out.Datum() != nil {
				continue
			}
			withoutDatum++
			require.Nil(
				t,
				converted.GetOutputs()[i].GetDatum(),
				"output %d has no datum",
				i,
			)
		}
		require.NotZero(t, withoutDatum, "fixture has an output without a datum")
	}
}
