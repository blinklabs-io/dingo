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
	"encoding/hex"
	"math"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// encodeConwayTx builds a Conway transaction spending one input with no
// outputs. A nil auxRaw writes null auxiliary data; auxHash, when set, is
// declared in body key 7 and signer, when set, in body key 14 (required
// signers). The witness set holds one vkey witness for a key other than
// signer, so the required-signer rule reaches the per-signer check.
func encodeConwayTx(
	t *testing.T,
	auxRaw []byte,
	auxHash *lcommon.Blake2b256,
	signer *lcommon.Blake2b224,
) []byte {
	t.Helper()
	body := map[uint]any{
		0: cbor.NewSetType(
			[]any{[]any{bytes.Repeat([]byte{0x11}, 32), uint64(0)}},
			true,
		),
		1: []any{},
		2: uint64(0),
	}
	if auxHash != nil {
		body[7] = auxHash.Bytes()
	}
	if signer != nil {
		body[14] = cbor.NewSetType([]any{signer.Bytes()}, true)
	}
	witnesses := map[uint]any{
		0: []any{[]any{
			bytes.Repeat([]byte{0x22}, 32),
			bytes.Repeat([]byte{0x33}, 64),
		}},
	}
	var aux any
	if auxRaw != nil {
		aux = cbor.RawMessage(auxRaw)
	}
	raw, err := cbor.Encode([]any{body, witnesses, true, aux})
	require.NoError(t, err)
	return raw
}

// A metadata integer outside int64 converts to the int64 bound on its side,
// as cardano-node reports it, not to its low 64 bits (2^64-1 would read as
// -1 and -2^64 as 0).
func TestConvertTxClampsMetadataIntegersToInt64(t *testing.T) {
	t.Parallel()
	// {1: 2^64-1, 2: -2^64, 3: 2^63, 4: -2^63-1}
	auxRaw := []byte{0xa4,
		0x01, 0x1b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0x02, 0x3b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
		0x03, 0x1b, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
		0x04, 0x3b, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}
	auxHash := lcommon.Blake2b256Hash(auxRaw)
	raw := encodeConwayTx(t, auxRaw, &auxHash, nil)
	txType, err := safedecode.TransactionType(raw)
	require.NoError(t, err)
	tx, err := safedecode.Transaction(txType, raw)
	require.NoError(t, err)

	want := map[uint64]int64{
		1: math.MaxInt64,
		2: math.MinInt64,
		3: math.MaxInt64,
		4: math.MinInt64,
	}
	for _, version := range []wireVersion{wireV1Alpha, wireV1Beta} {
		converted, err := convertMempoolTx(version, tx)
		require.NoError(t, err)
		metadata := converted.GetAuxiliary().GetMetadata()
		require.Len(t, metadata, len(want))
		for _, md := range metadata {
			expected, ok := want[md.GetLabel()]
			require.True(t, ok, "label %d", md.GetLabel())
			require.Equal(
				t,
				expected,
				md.GetValue().GetInt(),
				"version %v label %d",
				version,
				md.GetLabel(),
			)
		}
	}
}

// Ledger validation errors that SubmitTx returns name a hash in hex once.
// Formatting the hash's hex string with %x again would print each hex digit
// as two more.
func TestValidateTxConwayErrorPrintsHashesOnce(t *testing.T) {
	t.Parallel()
	signer := lcommon.NewBlake2b224(bytes.Repeat([]byte{0xab}, 28))
	auxHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0xcd}, 32))
	raw := encodeConwayTx(t, nil, &auxHash, &signer)
	txType, err := safedecode.TransactionType(raw)
	require.NoError(t, err)
	tx, err := safedecode.Transaction(txType, raw)
	require.NoError(t, err)

	pp := mockledger.NewMockConwayProtocolParams()
	err = eras.ValidateTxConway(
		tx,
		0,
		mockledger.NewMockLedgerStateWithUtxos(nil),
		&pp,
	)
	require.Error(t, err)
	msg := err.Error()

	var missingSigner lcommon.MissingRequiredVKeyWitnessForSignerError
	require.ErrorAs(t, err, &missingSigner)
	var missingMetadata lcommon.MissingTransactionMetadataError
	require.ErrorAs(t, err, &missingMetadata)

	for _, hash := range []string{signer.String(), auxHash.String()} {
		require.Contains(t, msg, hash)
		require.NotContains(
			t,
			msg,
			hex.EncodeToString([]byte(hash)),
			"hash printed as hex of its hex string",
		)
	}
	require.True(
		t,
		strings.Contains(
			msg,
			"missing required vkey witness for required signer "+signer.String(),
		),
		msg,
	)
}
