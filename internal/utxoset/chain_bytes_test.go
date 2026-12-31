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

package utxoset_test

import (
	"bytes"
	"errors"
	"testing"

	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/utxoset"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestRestoreChainBytesReturnsPartialCountOnError(t *testing.T) {
	t.Parallel()

	set, err := utxoset.Open(utxoset.Config{Dir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = set.Close() })
	require.NoError(t, set.StartEmptyForTest())

	addr1 := append([]byte{0x60}, bytes.Repeat([]byte{0xA1}, 28)...)
	addr2 := append([]byte{0x60}, bytes.Repeat([]byte{0xA2}, 28)...)
	out1Chain, err := cbor.Encode([]any{addr1, uint64(2_000_000)})
	require.NoError(t, err)
	out2Chain, err := cbor.Encode([]any{addr2, uint64(3_000_000)})
	require.NoError(t, err)

	// Re-encoded post-Alonzo map form differing from the block's legacy array
	// form so ReplaceCbor sees both outputs as needing replacement.
	reencoded := func(addr []byte, coin uint64) []byte {
		a, encErr := cbor.Encode(addr)
		require.NoError(t, encErr)
		c, encErr := cbor.Encode(coin)
		require.NoError(t, encErr)
		b, encErr := cbor.Encode(map[uint64]cbor.RawMessage{0: a, 1: c})
		require.NoError(t, encErr)
		return b
	}
	out1Reencoded := reencoded(addr1, 2_000_000)
	out2Reencoded := reencoded(addr2, 3_000_000)

	txBody, err := cbor.Encode(map[uint]any{
		0: []any{[]any{bytes.Repeat([]byte{0x01}, 32), uint64(0)}},
		1: []any{cbor.RawMessage(out1Chain), cbor.RawMessage(out2Chain)},
		2: uint64(170_000),
		3: uint64(1_000_000),
	})
	require.NoError(t, err)
	txID := lcommon.Blake2b256Hash(txBody)

	headerCbor, err := cbor.Encode(shelley.ShelleyBlockHeader{
		Body: shelley.ShelleyBlockHeaderBody{ProtoMajorVersion: 1},
	})
	require.NoError(t, err)
	blockCbor, err := cbor.Encode([]any{
		cbor.RawMessage(headerCbor),
		[]any{cbor.RawMessage(txBody)},
		[]any{map[uint]any{}},
		map[uint]any{},
	})
	require.NoError(t, err)

	const slot = uint64(42)
	blockHash := bytes.Repeat([]byte{0x2a}, 32)
	_, err = models.DecodeBlockCbor(
		shelley.BlockTypeShelley,
		blockCbor,
		lcommon.VerifyConfig{SkipBodyHashValidation: true},
	)
	require.NoError(t, err)

	tip := ocommon.NewPoint(slot, blockHash)
	require.NoError(t, set.ApplyUtxoChanges(&tip, []ledger.UtxoEvent{{
		Added: []ledger.UtxoOutput{
			{
				Ref:  models.UtxoId{Hash: txID[:], Idx: 0},
				Cbor: out1Reencoded,
			},
			{
				Ref:  models.UtxoId{Hash: txID[:], Idx: 1},
				Cbor: out2Reencoded,
			},
		},
	}}))

	errInjected := errors.New("injected ReplaceCbor failure on second txn")
	set.SetReplaceCborFaultForTest(1, func(txnIndex int) error {
		if txnIndex == 1 {
			return errInjected
		}
		return nil
	})

	n, err := set.RestoreChainBytes(
		shelley.BlockTypeShelley, slot, blockHash, blockCbor,
	)
	require.ErrorIs(t, err, errInjected)
	require.Equal(t, 1, n, "partial replacement count must be preserved on error")

	got0, ok0, err := set.Get(txID[:], 0)
	require.NoError(t, err)
	require.True(t, ok0)
	got1, ok1, err := set.Get(txID[:], 1)
	require.NoError(t, err)
	require.True(t, ok1)

	replaced := 0
	unchanged := 0
	if bytes.Equal(got0, out1Chain) {
		replaced++
	} else {
		require.Equal(t, out1Reencoded, got0)
		unchanged++
	}
	if bytes.Equal(got1, out2Chain) {
		replaced++
	} else {
		require.Equal(t, out2Reencoded, got1)
		unchanged++
	}
	require.Equal(t, 1, replaced, "exactly one output should be committed")
	require.Equal(t, 1, unchanged, "remaining output should be untouched")
}
