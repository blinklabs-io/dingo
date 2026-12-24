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

package utxoref_test

import (
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// panicOnceBase panics on the first DRep lookup and answers every later one.
type panicOnceBase struct {
	*countingBase
	done bool
}

func (b *panicOnceBase) DRepRegistration(lcommon.Credential) (*lcommon.DRepRegistration, error) {
	if !b.done {
		b.done = true
		panic("read panicked")
	}
	return nil, nil
}

// TestStateOverlayViewRefoldsAfterPanic recovers a panic raised part way
// through a fold and expects the next View to apply the transaction once.
func TestStateOverlayViewRefoldsAfterPanic(t *testing.T) {
	t.Parallel()

	raw, err := cbor.Encode([]any{map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{[]any{make([]byte, 32), uint64(0)}}},
		1: []any{[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1)}}, 2: uint64(1),
		4: cbor.Tag{Number: 258, Content: []any{[]any{uint64(18), []any{uint64(0), make([]byte, 28)}, nil}}},
		5: map[cbor.ByteString]uint64{cbor.NewByteString(append([]byte{0xe1}, foldStakeKey...)): 40},
	}, map[uint]any{}, true, nil})
	require.NoError(t, err)
	o := utxoref.NewStateOverlay()
	o.ApplyEncoded(uint(conway.EraIdConway), raw)
	base := &panicOnceBase{countingBase: newCountingBase()} // balance 100
	require.Panics(t, func() { _, _ = o.View(base, nil, 0) })
	st, err := o.View(base, nil, 0)
	require.NoError(t, err)
	var c lcommon.Credential
	copy(c.Credential[:], foldStakeKey)
	bal, err := st.RewardAccountBalance(c)
	require.NoError(t, err)
	require.Equal(t, uint64(60), *bal)
}
