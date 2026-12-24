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
	"github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

// withdrawalTxCbor encodes a Conway transaction spending a distinct input and
// withdrawing amount from the reward account of stakeKey.
func withdrawalTxCbor(
	t *testing.T,
	seed byte,
	stakeKey []byte,
	amount uint64,
) []byte {
	t.Helper()
	body := map[uint]any{
		0: cbor.Tag{
			Number: 258,
			Content: []any{
				[]any{bytes.Repeat([]byte{seed}, 32), uint64(0)},
			},
		},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1_000_000),
		}},
		2: uint64(200_000),
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(append([]byte{0xe1}, stakeKey...)): amount,
		},
	}
	txCbor, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)
	_, err = conway.NewConwayTransactionFromCbor(txCbor)
	require.NoError(t, err)
	return txCbor
}

// balanceValidator runs the Shelley reward-withdrawal rule against a stored
// balance, seen through whatever the pending-state overlay has applied.
type balanceValidator struct {
	balance uint64
}

func (v *balanceValidator) ValidateTx(tx ledger.Transaction) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *balanceValidator) ValidateTxWithOverlay(
	tx ledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	pending *utxoref.StateOverlay,
) error {
	var stakeKey lcommon.Blake2b224
	copy(stakeKey[:], bytes.Repeat([]byte{0xa1}, 28))
	base := mockledger.NewLedgerStateBuilder().
		WithRewardAccountBalance(stakeKey, v.balance).
		Build()
	state, err := pending.View(base, nil, 0)
	if err != nil {
		return err
	}
	return shelley.UtxoValidateWithdrawals(tx, 0, state, nil)
}

func twoWithdrawalsOfOneBalance(
	t *testing.T,
) ([]MempoolTransaction, *balanceValidator) {
	t.Helper()
	stakeKey := bytes.Repeat([]byte{0xa1}, 28)
	txs := make([]MempoolTransaction, 0, 2)
	for _, seed := range []byte{0x61, 0x62} {
		txCbor := withdrawalTxCbor(t, seed, stakeKey, 100)
		tx, err := conway.NewConwayTransactionFromCbor(txCbor)
		require.NoError(t, err)
		txs = append(txs, MempoolTransaction{
			Hash: tx.Hash().String(),
			Cbor: txCbor,
			Type: conway.TxTypeConway,
		})
	}
	return txs, &balanceValidator{balance: 100}
}

func TestBuildBlockAccountsForSelectedWithdrawals(t *testing.T) {
	t.Parallel()
	txs, validator := twoWithdrawalsOfOneBalance(t)
	builder := newSelectionTestBuilder(
		t,
		&mockMempool{transactions: txs},
		selectionTestChainTip(),
		validator,
	)

	block, _, err := builder.BuildBlock(t.Context(), 1001, 0)
	require.NoError(t, err)
	require.Len(
		t,
		block.Transactions(),
		1,
		"the second withdrawal of the same balance must not be selected",
	)
	require.Equal(t, txs[0].Hash, block.Transactions()[0].Hash().String())
}

// panicOnceDRepBase panics on the first DRep lookup, which the overlay makes
// part way through applying a DRep update, and answers every later one.
type panicOnceDRepBase struct {
	lcommon.LedgerState

	// panicked is set by the lookup that panicked.
	panicked bool
}

func (b *panicOnceDRepBase) DRepRegistration(
	lcommon.Credential,
) (*lcommon.DRepRegistration, error) {
	if !b.panicked {
		b.panicked = true
		panic("read panicked")
	}

	return nil, nil
}

// balanceRecorder accepts every transaction and records the reward balance
// each one is validated against.
type balanceRecorder struct {
	base     lcommon.LedgerState
	stakeKey lcommon.Blake2b224
	balances []uint64
}

func (v *balanceRecorder) ValidateTx(tx ledger.Transaction) error {
	return v.ValidateTxWithOverlay(tx, nil, nil, nil)
}

func (v *balanceRecorder) ValidateTxWithOverlay(
	_ ledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	pending *utxoref.StateOverlay,
) error {
	state, err := pending.View(v.base, nil, 0)
	if err != nil {
		return err
	}

	balance, err := state.RewardAccountBalance(
		lcommon.Credential{Credential: v.stakeKey},
	)
	if err != nil {
		return err
	}

	v.balances = append(v.balances, *balance)

	return nil
}

// TestBuildBlockRefoldsPendingStateAfterPanic panics while the second
// candidate's validation folds the first one, and expects every later
// candidate to see the first withdrawal applied once.
func TestBuildBlockRefoldsPendingStateAfterPanic(t *testing.T) {
	t.Parallel()
	stakeKey := bytes.Repeat([]byte{0xa1}, 28)
	plain := func(seed byte) map[uint]any {
		return map[uint]any{
			0: cbor.Tag{
				Number: 258,
				Content: []any{
					[]any{bytes.Repeat([]byte{seed}, 32), uint64(0)},
				},
			},
			1: []any{[]any{
				append([]byte{0x61}, make([]byte, 28)...),
				uint64(1_000_000),
			}},
			2: uint64(200_000),
		}
	}
	// The first withdraws 40 and updates a DRep, so that its fold reads the
	// base after the withdrawal is already applied.
	first := plain(0x61)
	first[4] = cbor.Tag{
		Number: 258,
		Content: []any{[]any{
			uint64(18), []any{uint64(0), make([]byte, 28)}, nil,
		}},
	}
	first[5] = map[cbor.ByteString]uint64{
		cbor.NewByteString(append([]byte{0xe1}, stakeKey...)): 40,
	}

	var txs []MempoolTransaction
	for _, body := range []map[uint]any{
		first, plain(0x62), plain(0x63), plain(0x64),
	} {
		txCbor, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
		require.NoError(t, err)
		tx, err := conway.NewConwayTransactionFromCbor(txCbor)
		require.NoError(t, err)
		txs = append(txs, MempoolTransaction{
			Hash: tx.Hash().String(),
			Cbor: txCbor,
			Type: conway.TxTypeConway,
		})
	}

	validator := &balanceRecorder{}
	copy(validator.stakeKey[:], stakeKey)
	validator.base = &panicOnceDRepBase{
		LedgerState: mockledger.NewLedgerStateBuilder().
			WithRewardAccountBalance(validator.stakeKey, 100).
			Build(),
	}
	builder := newSelectionTestBuilder(
		t,
		&mockMempool{transactions: txs},
		selectionTestChainTip(),
		validator,
	)

	block, _, err := builder.BuildBlock(t.Context(), 1001, 0)
	require.NoError(t, err)
	require.Len(t, block.Transactions(), 3)
	require.Equal(t, []uint64{100, 60, 60}, validator.balances)
}

func TestSelectValidLeiosTransactionsAccountsForSelectedWithdrawals(
	t *testing.T,
) {
	t.Parallel()
	txs, validator := twoWithdrawalsOfOneBalance(t)

	selected, _, err := selectValidLeiosTransactions(
		t.Context(),
		txs,
		validator,
		leiosSelectionLimits{},
		leiosSelectionBasis{},
	)
	require.NoError(t, err)
	require.Equal(t, txs[:1], selected)
}
