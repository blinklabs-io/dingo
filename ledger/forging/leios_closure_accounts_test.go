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
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// accountTxCbor is a Conway transaction spending a distinct input, with
// optional reward withdrawals and certificates (nil omits the field).
func accountTxCbor(
	t *testing.T,
	inputSeed byte,
	withdrawals cbor.RawMessage,
	certs []any,
) []byte {
	t.Helper()
	input := make([]byte, 32)
	input[0] = inputSeed
	body := map[uint]any{
		0: cbor.Tag{
			Number:  258,
			Content: []any{[]any{input, uint64(0)}},
		},
		1: []any{
			[]any{append([]byte{0x61}, make([]byte, 28)...), uint64(1000000)},
		},
		2: uint64(200000),
	}
	if withdrawals != nil {
		body[5] = withdrawals
	}
	if certs != nil {
		body[4] = certs
	}
	raw, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)
	_, err = conway.NewConwayTransactionFromCbor(raw)
	require.NoError(t, err)
	return raw
}

// accountsOverlayValidator validates withdrawals with the reference rule
// against the state a transaction's predecessors leave, folding the
// selection's account overlay over a base ledger state exactly as the ledger
// session does.
type accountsOverlayValidator struct {
	base lcommon.LedgerState
}

func (v *accountsOverlayValidator) ValidateTx(tx lcommon.Transaction) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *accountsOverlayValidator) ValidateTxWithOverlay(
	tx lcommon.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	accounts *utxoref.StateOverlay,
) error {
	view, err := accounts.View(v.base, nil, 1)
	if err != nil {
		return err
	}
	return shelley.UtxoValidateWithdrawals(
		tx, 0, view, &shelley.ShelleyProtocolParameters{},
	)
}

// An endorser block announced by a certifying ranking block extends the state
// after the certified closure, including the closure's account effects. A
// candidate withdrawing from an account the closure drained or deregistered is
// valid on the parent state alone and is rejected by every peer.
func TestSelectValidLeiosTransactionsAppliesClosureAccountEffects(
	t *testing.T,
) {
	t.Parallel()
	stakeKey := bytes.Repeat([]byte{0xa1}, lcommon.AddressHashSize)
	cred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(stakeKey),
	}
	base := mockledger.NewLedgerStateBuilder().
		WithRewardAccountCredentialBalance(cred, 100).
		Build()
	withdraw100 := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x18, 0x64)...,
	))
	deregister := []any{[]any{
		uint64(lcommon.CertificateTypeDeregistration),
		[]any{uint64(0), stakeKey},
		uint64(0),
	}}

	for name, closureCbor := range map[string][]byte{
		"closure withdraws the balance": accountTxCbor(
			t, 0x11, withdraw100, nil,
		),
		"closure deregisters the account": accountTxCbor(
			t, 0x12, nil, deregister,
		),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			candidateCbor := accountTxCbor(t, 0x21, withdraw100, nil)
			candidateTx, err := conway.NewConwayTransactionFromCbor(
				candidateCbor,
			)
			require.NoError(t, err)
			candidate := MempoolTransaction{
				Hash: candidateTx.Hash().String(),
				Cbor: candidateCbor,
				Type: conway.TxTypeConway,
			}
			validator := &accountsOverlayValidator{base: base}

			// Control: on the parent state alone the withdrawal is valid.
			selected, _, err := selectValidLeiosTransactions(
				context.Background(),
				[]MempoolTransaction{candidate},
				validator,
				leiosSelectionLimits{},
				leiosSelectionBasis{},
			)
			require.NoError(t, err)
			require.Equal(t, []MempoolTransaction{candidate}, selected)

			closure, err := newLeiosCertifiedClosure(
				[][]byte{blockTxFromMempool(t, closureCbor)},
			)
			require.NoError(t, err)
			selected, _, err = selectValidLeiosTransactions(
				context.Background(),
				[]MempoolTransaction{candidate},
				validator,
				leiosSelectionLimits{},
				leiosSelectionBasis{closure: closure},
			)
			require.NoError(t, err)
			require.Empty(t, selected)
		})
	}
}
