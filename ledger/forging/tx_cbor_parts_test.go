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

package forging

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/stretchr/testify/require"
)

func splitTxCbor(txCbor []byte) (cbor.RawMessage, cbor.RawMessage, error) {
	parts, _, err := splitTxCborParts(txCbor)
	if err != nil {
		return nil, nil, err
	}
	return cbor.RawMessage(parts[0]), cbor.RawMessage(parts[1]), nil
}

func dijkstraBlockTransactionCbor(txCbor []byte) (cbor.RawMessage, error) {
	parts, count, err := decodeTxCBORParts(txCbor)
	if err != nil {
		return nil, fmt.Errorf("decode Dijkstra tx as array: %w", err)
	}
	return dijkstraBlockTransactionParts(parts, count)
}

func TestSplitTxCborViewsDoNotOverwriteAdjacentParts(t *testing.T) {
	t.Parallel()
	input := []byte{0x83, 0x41, 0x11, 0x41, 0x22, 0xf6}
	body, witnesses, err := splitTxCbor(input)
	require.NoError(t, err)
	require.Equal(t, []byte{0x41, 0x11}, []byte(body))
	require.Equal(t, []byte{0x41, 0x22}, []byte(witnesses))
	require.Equal(t, len(body), cap(body))
	appended := append(body, 0x33)
	require.Equal(t, []byte{0x41, 0x11, 0x33}, []byte(appended))
	require.Equal(t, []byte{0x41, 0x22}, []byte(witnesses))
}

func TestSplitTxCborPreservesShortAndIndefiniteArrays(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		input []byte
	}{
		{"two parts", []byte{0x82, 0xa0, 0xa0}},
		{"indefinite", []byte{0x9f, 0xa0, 0xa0, 0xf6, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			body, witnesses, err := splitTxCbor(tc.input)
			require.NoError(t, err)
			require.Equal(t, []byte{0xa0}, []byte(body))
			require.Equal(t, []byte{0xa0}, []byte(witnesses))
		})
	}
}

func TestSplitTxCborRejectsMoreThanFourParts(t *testing.T) {
	t.Parallel()
	_, _, err := splitTxCbor([]byte{0x85, 0xa0, 0xa0, 0xf5, 0xf6, 0xf6})
	require.ErrorContains(t, err, "expected 2-4 element tx array, got 5")
}

func TestSplitTxCborRejectsTruncatedFourPartArray(t *testing.T) {
	t.Parallel()
	_, _, err := splitTxCbor([]byte{0x84, 0xa0, 0xa0, 0xf5})
	require.ErrorContains(t, err, "decode tx as array")
}

func TestDijkstraBlockTransactionCborPreservesComponents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input, want string
	}{
		{"three parts", "83a0a0f6", "84a0a0f6f5"},
		{"mempool order", "84a0a0f5f6", "84a0a0f6f5"},
		{"indefinite input", "9fa0a0f5f6ff", "84a0a0f6f5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, err := hex.DecodeString(tc.input)
			require.NoError(t, err)
			want, err := hex.DecodeString(tc.want)
			require.NoError(t, err)
			got, err := dijkstraBlockTransactionCbor(input)
			require.NoError(t, err)
			require.Equal(t, want, []byte(got))
		})
	}
}

func TestDijkstraBlockTransactionCborRejectsInvalidValidity(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, input, wantError string
	}{
		{"false", "84a0a0f4f6", "is_valid=false"},
		{"null", "84a0a0f6f6", "is_valid=false"},
		{"integer", "84a0a000f6", "decode Dijkstra is_valid"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			input, err := hex.DecodeString(test.input)
			require.NoError(t, err)
			_, err = dijkstraBlockTransactionCbor(input)
			require.ErrorContains(t, err, test.wantError)
		})
	}
}

func TestDijkstraBlockTransactionPartsCanonicalTrueAllocations(t *testing.T) {
	parts := [4]txCBORView{
		{0xa0}, {0xa0}, {0xf5}, {0xf6},
	}
	allocs := testing.AllocsPerRun(100, func() {
		out, err := dijkstraBlockTransactionParts(parts, 4)
		if err != nil || len(out) != 5 {
			t.Fatal("canonical true transaction was not assembled")
		}
	})
	require.Equal(t, float64(1), allocs)
}
