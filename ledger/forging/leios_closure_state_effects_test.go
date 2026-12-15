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

// withdrawalOverlayValidator checks a candidate's reward withdrawal against a
// base ledger state folded with the selection's account overlay, as a ledger
// session does.
type withdrawalOverlayValidator struct {
	base lcommon.LedgerState
}

func (v *withdrawalOverlayValidator) ValidateTx(tx lcommon.Transaction) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *withdrawalOverlayValidator) ValidateTxWithOverlay(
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

// A transaction repeating the withdrawal of a certified closure transaction,
// on an input of its own, is refused by the state the endorser block extends:
// the closure already drained the balance. Selection must refuse it too, or it
// selects and announces a transaction every peer rejects.
func TestSelectValidLeiosTransactionsRefusesRepeatedClosureWithdrawal(
	t *testing.T,
) {
	t.Parallel()
	stakeKey := bytes.Repeat([]byte{0xa1}, lcommon.AddressHashSize)
	cred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(stakeKey),
	}
	withdraw10 := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x0a)...,
	))
	input := func(seed byte) []byte {
		return bytes.Repeat([]byte{seed}, 32)
	}
	closureCbor := stateEffectTxCbor(t, input(0x11), 0, 5, withdraw10)
	candidateCbor := stateEffectTxCbor(t, input(0x21), 0, 5, withdraw10)
	candidateTx, err := conway.NewConwayTransactionFromCbor(candidateCbor)
	require.NoError(t, err)
	candidate := MempoolTransaction{
		Hash: candidateTx.Hash().String(),
		Cbor: candidateCbor,
		Type: conway.TxTypeConway,
	}
	validator := &withdrawalOverlayValidator{
		base: mockledger.NewLedgerStateBuilder().
			WithRewardAccountCredentialBalance(cred, 10).
			Build(),
	}

	selected, _, err := selectValidLeiosTransactions(
		t.Context(),
		[]MempoolTransaction{candidate},
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{},
	)
	require.NoError(t, err)
	require.Equal(t, []MempoolTransaction{candidate}, selected,
		"control: the parent state holds the balance")

	closure, err := newLeiosCertifiedClosure(
		[][]byte{blockTxFromMempool(t, closureCbor)},
	)
	require.NoError(t, err)
	selected, _, err = selectValidLeiosTransactions(
		t.Context(),
		[]MempoolTransaction{candidate},
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure},
	)
	require.NoError(t, err)
	require.Empty(t, selected,
		"the closure's withdrawal is not applied to the selection overlays")
}

// sessionClosureRecorder is a selection session provider that records the
// closure transactions the forger hands it.
type sessionClosureRecorder struct {
	withdrawalOverlayValidator
	closure []lcommon.Transaction
}

var _ LeiosSelectionSessionProvider = (*sessionClosureRecorder)(nil)

func (v *sessionClosureRecorder) WithLeiosSelectionSession(
	ctx context.Context,
	_ []byte,
	closure []lcommon.Transaction,
	fn func(
		TxValidationFunc,
		TxRefScriptSizeFunc,
		func() bool,
		LeiosClosureOverlays,
	) error,
) error {
	v.closure = closure
	return fn(
		v.ValidateTxWithOverlay,
		nil,
		func() bool { return ctx.Err() == nil },
		NewLeiosClosureOverlays(nil),
	)
}

// The forger hands the session the certified closure's transactions, so the
// ledger decides which of them the state already holds.
func TestSelectValidLeiosTransactionsHandsClosureToSession(t *testing.T) {
	t.Parallel()
	closureCbor := makeMinimalTxCbor(t, 0x11, 0)
	closureTx, err := conway.NewConwayTransactionFromCbor(closureCbor)
	require.NoError(t, err)
	closure, err := newLeiosCertifiedClosure(
		[][]byte{blockTxFromMempool(t, closureCbor)},
	)
	require.NoError(t, err)
	validator := &sessionClosureRecorder{
		withdrawalOverlayValidator: withdrawalOverlayValidator{
			base: mockledger.NewLedgerStateBuilder().Build(),
		},
	}

	_, _, err = selectValidLeiosTransactions(
		t.Context(),
		[]MempoolTransaction{{Hash: "00", Cbor: []byte{0x80}}},
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure},
	)
	require.NoError(t, err)
	require.Len(t, validator.closure, 1)
	require.Equal(t, closureTx.Hash(), validator.closure[0].Hash())
}
