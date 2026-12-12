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

package ledger

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// The only output carrying A is spent by the transaction that creates B.
// A response containing both datums describes a live set that never existed.
func TestInlineDatumsUseOneLiveSnapshot(t *testing.T) {
	t.Parallel()
	ls, _ := newDiskTestLedger(t)
	addr, err := queryViewTestAddress(t).Bytes()
	require.NoError(t, err)
	output := func(value byte) UtxoOutput {
		raw, err := cbor.Encode(map[uint]any{
			0: addr, 1: uint64(2_000_000),
			2: []any{
				babbage.DatumOptionTypeData,
				cbor.WrappedCbor([]byte{value}),
			},
		})
		require.NoError(t, err)
		return UtxoOutput{
			Ref:  models.UtxoId{Hash: bytes.Repeat([]byte{value}, 32)},
			Cbor: raw,
		}
	}
	a, b := output(1), output(2)
	set := newCommitDuringReadSet(committedUtxoSet{
		string(a.Ref.Hash) + "\x00": a.Cbor,
	})
	ls.config.UtxoSet = set
	*set.onRead = func() {
		require.NoError(t, set.ApplyUtxoChanges(nil, []UtxoEvent{{
			Removed: []models.UtxoId{a.Ref},
			Added:   []UtxoOutput{b},
		}}))
	}
	set.armed.Store(true)
	hashes := [][]byte{
		lcommon.Blake2b256Hash([]byte{1}).Bytes(),
		lcommon.Blake2b256Hash([]byte{2}).Bytes(),
	}
	got, err := ls.InlineDatums(t.Context(), hashes)
	require.NoError(t, err)
	require.False(t, set.armed.Load())
	require.Len(t, got, 2)
	require.NotNil(t, got[0])
	require.Equal(t, []byte{1}, got[0].RawDatum)
	require.Nil(t, got[1], "the second lookup saw a later live set")

	got, err = ls.InlineDatums(t.Context(), hashes)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Nil(t, got[0])
	require.NotNil(t, got[1])
	require.Equal(t, []byte{2}, got[1].RawDatum)
}
