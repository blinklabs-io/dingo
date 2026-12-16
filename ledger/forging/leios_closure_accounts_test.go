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
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/prometheus/client_golang/prometheus"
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
	withdraw100 := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x18, 0x64)...,
	))
	withdraw0 := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x00)...,
	))
	deregister := []any{[]any{
		uint64(lcommon.CertificateTypeDeregistration),
		[]any{uint64(0), stakeKey},
		uint64(0),
	}}

	// A credential can only deregister with no reward balance, so the
	// deregistration closure runs on an empty account and the candidate
	// withdraws nothing from it.
	for name, tc := range map[string]struct {
		balance     uint64
		closureCbor []byte
		candidate   cbor.RawMessage
	}{
		"closure withdraws the balance": {
			balance:     100,
			closureCbor: accountTxCbor(t, 0x11, withdraw100, nil),
			candidate:   withdraw100,
		},
		"closure deregisters the account": {
			balance:     0,
			closureCbor: accountTxCbor(t, 0x12, nil, deregister),
			candidate:   withdraw0,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := mockledger.NewLedgerStateBuilder().
				WithRewardAccountCredentialBalance(cred, tc.balance).
				Build()
			closureCbor := tc.closureCbor
			candidateCbor := accountTxCbor(t, 0x21, tc.candidate, nil)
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

// A certified closure that lists a transaction twice applies it once, as the
// ledger records a repeated endorser transaction's effects once. Applying it
// twice would drain an account the closure withdraws from only once.
func TestLeiosCertifiedClosureOverlaysApplyRepeatedTransactionOnce(
	t *testing.T,
) {
	t.Parallel()
	stakeKey := bytes.Repeat([]byte{0xa1}, lcommon.AddressHashSize)
	cred := lcommon.Credential{
		CredType:   lcommon.CredentialTypeAddrKeyHash,
		Credential: lcommon.NewBlake2b224(stakeKey),
	}
	base := mockledger.NewLedgerStateBuilder().
		WithRewardAccountCredentialBalance(cred, 200).
		Build()
	withdraw100 := cbor.RawMessage(append(
		[]byte{0xa1, 0x58, 0x1d, 0xe0}, append(stakeKey, 0x18, 0x64)...,
	))
	closureTx, err := conway.NewConwayTransactionFromCbor(
		accountTxCbor(t, 0x11, withdraw100, nil),
	)
	require.NoError(t, err)
	candidateCbor := accountTxCbor(t, 0x21, withdraw100, nil)
	candidateTx, err := conway.NewConwayTransactionFromCbor(candidateCbor)
	require.NoError(t, err)

	consumed, created, accounts := LeiosCertifiedClosureOverlays(
		[]lcommon.Transaction{closureTx, closureTx},
	)
	require.Len(t, consumed, 1)
	require.Len(t, created, 1)
	require.NoError(t, (&accountsOverlayValidator{base: base}).
		ValidateTxWithOverlay(candidateTx, consumed, created, accounts),
		"the repeated closure transaction drained the account twice")
}

// The state the new endorser block extends holds the outputs the closure
// creates, which the parent state does not, so a candidate spending one is
// selectable.
func TestSelectValidLeiosTransactionsSeesClosureCreatedOutputs(t *testing.T) {
	t.Parallel()
	closureCbor := makeMinimalTxCbor(t, 0x11, 0)
	closureTx, err := conway.NewConwayTransactionFromCbor(closureCbor)
	require.NoError(t, err)
	candidateCbor := makeMinimalTxCborWithInput(
		t, closureTx.Hash().Bytes(), 0,
	)
	candidateTx, err := conway.NewConwayTransactionFromCbor(candidateCbor)
	require.NoError(t, err)
	candidate := MempoolTransaction{
		Hash: candidateTx.Hash().String(),
		Cbor: candidateCbor,
		Type: conway.TxTypeConway,
	}
	validator := &leiosOverlayValidator{
		base: map[utxoref.Key]struct{}{
			utxoref.ForInput(closureTx.Inputs()[0]): {},
		},
	}

	selected, _, err := selectValidLeiosTransactions(
		context.Background(),
		[]MempoolTransaction{candidate},
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{},
	)
	require.NoError(t, err)
	require.Empty(t, selected, "the parent state lacks the closure's output")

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
	require.Equal(t, []MempoolTransaction{candidate}, selected)
}

// The forger validates its announcement on the parent state, so it hands the
// validator the closure its ranking block certifies; a ranking block that
// certifies nothing hands it none.
func TestForgerAnnouncementValidatorReceivesCertifiedClosure(t *testing.T) {
	t.Parallel()
	closureTxCbor := makeMinimalTxCbor(t, 0x11, 0)
	otherTxCbor := makeMinimalTxCbor(t, 0x22, 0)
	for _, certifies := range []bool{true, false} {
		name := "certifying"
		if !certifies {
			name = "not certifying"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			block := newForgerTestBlock(10, 2)
			ebHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x33}, 32))
			rbHash := lcommon.NewBlake2b256(bytes.Repeat([]byte{0x44}, 32))
			leiosCerts := &forgerTestLeiosCerts{
				closureTxs: [][]byte{
					blockTxFromMempool(t, closureTxCbor),
				},
				closureTxsOK: true,
			}
			parent := &forgerTestLeiosParentAnnouncement{}
			if certifies {
				leiosCerts.eligible = []LeiosCertifiedEndorserBlock{{
					SlotNo:            9,
					EndorserBlockHash: ebHash,
					Certificate: &lcommon.LeiosEbCertificate{
						SlotNo:            9,
						EndorserBlockHash: ebHash,
						Signers:           []byte{0x80},
						AggregatedSignature: make(
							[]byte, lcommon.LeiosBlsSignatureSize,
						),
					},
					AnnouncingRbHash: rbHash,
				}}
				parent.rbHash, parent.hash, parent.ok = rbHash, ebHash, true
			}
			var got [][]byte
			validated := false
			forger, err := NewBlockForger(ForgerConfig{
				Mode: ModeProduction,
				Logger: slog.New(
					slog.NewJSONHandler(io.Discard, nil),
				),
				Credentials:      setupTestCredentials(t),
				LeaderChecker:    forgerTestLeader{},
				BlockBuilder:     &forgerTestBuilder{block: block, cbor: block.cbor},
				BlockBroadcaster: &forgerTestBroadcaster{},
				SlotClock: forgerTestSlotClock{
					currentSlot:       10,
					chainTipSlot:      9,
					slotsPerKESPeriod: 100,
				},
				LeiosCertificateProvider:        leiosCerts,
				LeiosCertificationTimingChecker: forgerTestCertTiming{},
				LeiosParentAnnouncementProvider: parent,
				EraParams: &mockPParamsProvider{
					pparams: &conway.ConwayProtocolParameters{},
				},
				LeiosProduceChecker: &forgerTestLeiosChecker{allowed: true},
				LeiosEBBroadcaster:  &forgerTestLeiosCaster{},
				LeiosTxValidator:    &mockTxValidator{},
				LeiosAnnouncementValidator: func(
					ctx context.Context,
					_ lcommon.BlockHeader,
				) error {
					got = LeiosCertifiedClosureFromContext(ctx)
					validated = true
					return nil
				},
				LeiosMempool: forgerTestMempoolProvider{
					txs: []MempoolTransaction{{
						Hash: forgerTestTxID(t, otherTxCbor),
						Cbor: otherTxCbor,
						Type: conway.TxTypeConway,
					}},
				},
				PromRegistry: prometheus.NewRegistry(),
			})
			require.NoError(t, err)
			require.NoError(
				t, forger.checkAndForgeProduction(context.Background()),
			)
			require.True(t, validated)
			if certifies {
				require.Equal(
					t,
					[][]byte{blockTxFromMempool(t, closureTxCbor)},
					got,
				)
			} else {
				require.Empty(t, got)
			}
		})
	}
}

// closureRecordingValidator is a selection session provider that records the
// closure the forger hands it and seeds no overlay from it, as a ledger that
// already holds every closure transaction would.
type closureRecordingValidator struct {
	accountsOverlayValidator
	closure []lcommon.Transaction
}

var _ LeiosSelectionSessionProvider = (*closureRecordingValidator)(nil)

func (v *closureRecordingValidator) WithLeiosSelectionSession(
	ctx context.Context,
	_ []byte,
	closure []lcommon.Transaction,
	fn func(
		TxValidationFunc,
		TxRefScriptSizeFunc,
		func() bool,
		LeiosSelectionOverlays,
	) error,
) error {
	v.closure = closure
	consumed, created, accounts := LeiosCertifiedClosureOverlays(nil)
	return fn(
		v.ValidateTxWithOverlay,
		nil,
		func() bool { return ctx.Err() == nil },
		LeiosSelectionOverlays{
			Consumed: consumed,
			Created:  created,
			Accounts: accounts,
		},
	)
}

// The forger hands the session the certified closure's transactions, so the
// ledger decides which of them the state already holds.
func TestSelectValidLeiosTransactionsHandsClosureToSession(t *testing.T) {
	t.Parallel()
	closureCbor := accountTxCbor(t, 0x11, nil, nil)
	closureTx, err := conway.NewConwayTransactionFromCbor(closureCbor)
	require.NoError(t, err)
	closure, err := newLeiosCertifiedClosure(
		[][]byte{blockTxFromMempool(t, closureCbor)},
	)
	require.NoError(t, err)
	candidateCbor := accountTxCbor(t, 0x21, nil, nil)
	candidateTx, err := conway.NewConwayTransactionFromCbor(candidateCbor)
	require.NoError(t, err)
	validator := &closureRecordingValidator{
		accountsOverlayValidator: accountsOverlayValidator{
			base: mockledger.NewLedgerStateBuilder().Build(),
		},
	}

	selected, _, err := selectValidLeiosTransactions(
		context.Background(),
		[]MempoolTransaction{{
			Hash: candidateTx.Hash().String(),
			Cbor: candidateCbor,
			Type: conway.TxTypeConway,
		}},
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{closure: closure},
	)
	require.NoError(t, err)
	require.Len(t, selected, 1)
	require.Len(t, validator.closure, 1)
	require.Equal(t, closureTx.Hash(), validator.closure[0].Hash())
}
