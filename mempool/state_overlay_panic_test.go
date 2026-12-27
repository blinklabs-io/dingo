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

package mempool

import (
	"bytes"
	"context"
	"testing"

	"github.com/blinklabs-io/dingo/utxoref"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

var pendingStakeKey = bytes.Repeat([]byte{0xa1}, 28)

// drepPanicState is a ledger whose first DRep lookup panics.
type drepPanicState struct {
	lcommon.LedgerState

	// panicked is set by the lookup that panics; later lookups answer.
	panicked bool
}

func (s *drepPanicState) DRepRegistration(
	lcommon.Credential,
) (*lcommon.DRepRegistration, error) {
	if !s.panicked {
		s.panicked = true
		panic("DRep lookup panics")
	}

	return nil, nil
}

// foldPanicValidator accepts every transaction and records the reward balance
// that the pending transactions leave.
type foldPanicValidator struct {
	*mockValidator

	// base is the ledger state under the pending transactions.
	base lcommon.LedgerState

	// balance is what the last completed validation read.
	balance uint64
}

func (v *foldPanicValidator) ValidateTxWithOverlay(
	_ gledger.Transaction,
	_ map[utxoref.Key]struct{},
	_ map[utxoref.Key]lcommon.Utxo,
	accounts *utxoref.StateOverlay,
) error {
	view, err := accounts.View(v.base, nil, 0)
	if err != nil {
		return err
	}

	var cred lcommon.Credential
	copy(cred.Credential[:], pendingStakeKey)
	balance, err := view.RewardAccountBalance(cred)
	if err != nil {
		return err
	}

	v.balance = *balance

	return nil
}

// foldPanicTxCbor encodes a Conway transaction that spends input seed,
// withdraws amount and carries certs.
func foldPanicTxCbor(
	t *testing.T,
	seed byte,
	amount uint64,
	certs ...any,
) []byte {
	t.Helper()

	body := map[uint]any{
		0: cbor.Tag{Number: 258, Content: []any{
			[]any{bytes.Repeat([]byte{seed}, 32), uint64(0)},
		}},
		1: []any{[]any{
			append([]byte{0x61}, make([]byte, 28)...),
			uint64(1_000_000),
		}},
		2: uint64(200_000),
		5: map[cbor.ByteString]uint64{
			cbor.NewByteString(
				append([]byte{0xe1}, pendingStakeKey...),
			): amount,
		},
	}
	if len(certs) > 0 {
		body[4] = cbor.Tag{Number: 258, Content: certs}
	}

	txCbor, err := cbor.Encode([]any{body, map[uint]any{}, true, nil})
	require.NoError(t, err)

	return txCbor
}

// A panic while the pending transactions are folded must reject only the
// submission that hit it, and the next one must see each pending withdrawal
// once.
func TestMempool_PendingFoldPanicAppliesWithdrawalOnce(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	era := uint(conway.EraIdConway)
	var stake lcommon.Blake2b224
	copy(stake[:], pendingStakeKey)
	v := &foldPanicValidator{
		mockValidator: newMockValidator(),
		base: &drepPanicState{
			LedgerState: mockledger.NewLedgerStateBuilder().
				WithRewardAccountBalance(stake, 100).
				Build(),
		},
	}
	m := newTestMempoolWithValidator(t, v)
	defer func() { require.NoError(t, m.Stop(ctx)) }()

	drepUpdate := []any{uint64(18), []any{uint64(0), make([]byte, 28)}, nil}
	require.NoError(
		t,
		m.AddTransaction(ctx, era, foldPanicTxCbor(t, 0x01, 40, drepUpdate)),
	)

	err := m.AddTransaction(ctx, era, foldPanicTxCbor(t, 0x02, 0))
	require.ErrorIs(t, err, ErrValidationPanic)

	require.NoError(
		t,
		m.AddTransaction(ctx, era, foldPanicTxCbor(t, 0x03, 0)),
	)
	require.Equal(t, uint64(60), v.balance)
	require.Len(t, m.Transactions(), 2)
}
