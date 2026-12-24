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

package utxoset

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

func TestStakeProjectionOutputs(t *testing.T) {
	t.Parallel()
	assets := map[cbor.ByteString]map[cbor.ByteString]uint64{
		cbor.NewByteString(make([]byte, 28)): {
			cbor.NewByteString([]byte("asset")): 5,
		},
	}
	for kind := range byte(8) {
		addr := append([]byte{kind<<4 | 1}, bytes.Repeat([]byte{45}, 28)...)
		switch kind {
		case 0, 1, 2, 3:
			addr = append(addr, bytes.Repeat([]byte{23}, 28)...)
		case 4, 5:
			addr = append(addr, 0x81, 2, 3, 4)
		}
		raw, err := cbor.Encode(
			[]any{addr, []any{9_000_000, assets}, make([]byte, 32)},
		)
		require.NoError(t, err)
		projected, err := projectOutput(raw)
		require.NoError(t, err)
		require.Less(t, len(projected), len(raw))
		k, n, ok := ledger.UtxoStakeOf(raw)
		require.Equal(t, kind < 6, ok)
		key, coin, has := ledger.UtxoStakeOf(projected)
		require.Equal(t, ok, has)
		require.Equal(t, k, key)
		require.Equal(t, n, coin)
		o, err := gledger.NewTransactionOutputFromCbor(projected)
		require.NoError(t, err)
		require.Equal(t, uint64(9_000_000), o.Amount().Uint64())
		again, err := projectOutput(projected)
		require.NoError(t, err)
		require.Equal(t, projected, again)
	}
	_, err := projectOutput([]byte{0xff})
	require.Error(t, err)
}
