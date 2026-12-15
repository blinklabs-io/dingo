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
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/stretchr/testify/require"
)

// stateEffectTxCbor is a transaction spending input#index and carrying one
// state-changing field: withdrawals (body key 5) or certificates (body key 4).
func stateEffectTxCbor(
	t *testing.T,
	input []byte,
	index uint64,
	field uint,
	value any,
) []byte {
	t.Helper()
	raw, err := cbor.Encode([]any{
		map[uint]any{
			0: cbor.Tag{
				Number:  258,
				Content: []any{[]any{input, index}},
			},
			1: []any{
				[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1000000)},
			},
			2:     uint64(200000),
			field: value,
		},
		map[uint]any{},
		true,
		nil,
	})
	require.NoError(t, err)
	_, err = conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	return raw
}

// A certified closure whose transactions change ledger state beyond the UTxO
// set is not honoured by prepared selection: the overlays carry no account
// effects, so a candidate spending a closure output and repeating the
// closure's withdrawal or certificate would be admitted and certified by a
// receipt, although the state the endorser block extends refuses it.
func TestCheckAndForgeLeiosEBRefusesReceiptUnderStateChangingClosure(
	t *testing.T,
) {
	t.Parallel()
	stakeKey := bytes.Repeat([]byte{0xa1}, lcommon.AddressHashSize)
	withdrawal := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x18, 0x64)...,
	))
	registration := []any{[]any{uint(7), []any{uint(0), stakeKey}, uint64(2000000)}}
	cases := map[string]struct {
		field uint
		value any
	}{
		"withdrawal":  {field: 5, value: withdrawal},
		"certificate": {field: 4, value: registration},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			closureInput := make([]byte, 32)
			closureInput[0] = 0x11
			closureCbor := stateEffectTxCbor(
				t, closureInput, 0, tc.field, tc.value,
			)
			closureTx, err := conway.NewConwayTransactionFromCbor(closureCbor)
			require.NoError(t, err)
			require.True(t, utxoref.ChangesState(closureTx))
			candidateCbor := stateEffectTxCbor(
				t, closureTx.Hash().Bytes(), 0, tc.field, tc.value,
			)
			candidateTx, err := conway.NewConwayTransactionFromCbor(candidateCbor)
			require.NoError(t, err)
			fixture := leiosClosureRebaseFixture{
				closureRaw: [][]byte{blockTxFromMempool(t, closureCbor)},
				mempool: []MempoolTransaction{{
					Hash: candidateTx.Hash().String(),
					Cbor: candidateCbor,
					Type: conway.TxTypeConway,
				}},
				validator: &leiosOverlayValidator{
					base: map[utxoref.Key]struct{}{
						utxoref.ForInput(closureTx.Inputs()[0]): {},
					},
				},
			}
			provider := &leiosClosureProvider{
				leiosOverlayValidator: fixture.validator,
			}
			forger := newLeiosClosureProviderForger(
				fixture, provider, &forgerTestLeiosCaster{},
			)
			closure, err := newLeiosCertifiedClosure(fixture.closureRaw)
			require.NoError(t, err)
			var receipt LeiosValidationReceipt
			_, err = forger.checkAndForgeLeiosEB(
				t.Context(),
				10,
				leiosSelectionBasis{
					closure:    closure,
					receipt:    &receipt,
					parentHash: []byte{0x01},
					slot:       10,
				},
			)
			require.NoError(t, err)
			require.Zero(t, provider.sessions,
				"prepared selection ran under a state-changing closure")
			require.Nil(t, receipt,
				"a receipt was minted under a state-changing closure")
		})
	}
}
