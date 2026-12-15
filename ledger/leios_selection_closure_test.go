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
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// A closure transaction the ledger already holds is not applied again, as
// endorser block application skips it: the parent state already carries its
// effects. Selection seeds its account overlay from the closure transactions
// the ledger lacks, so a candidate repeating the withdrawal of a balance a
// held transaction left is valid, and one repeating an unheld transaction's
// withdrawal is not.
func TestLeiosSelectionSessionAppliesOnlyClosureTransactionsNotHeld(
	t *testing.T,
) {
	t.Parallel()
	withdraw10 := pathTx{top: pathLevel{
		fields: map[uint]any{
			5: map[cbor.ByteString]uint64{
				pathKeyAccount(pathSignerKey): 10,
			},
		},
		withdrawn: 10,
	}}
	for _, tc := range []struct {
		held    bool
		balance uint64
		valid   bool
	}{
		// The closure's withdrawal drains the balance.
		{held: false, balance: 10, valid: false},
		// The ledger holds the withdrawal already; the balance is what it left.
		{held: true, balance: 10, valid: true},
		// The closure lists the transaction twice and applies it once.
		{held: false, balance: 20, valid: true},
	} {
		held := tc.held
		t.Run(fmt.Sprintf("held=%t,balance=%d", held, tc.balance), func(t *testing.T) {
			t.Parallel()
			f := newLeiosCertApplyFixtureWithTransactions(
				t,
				[]pathAccount{{key: pathSignerKey, reward: tc.balance}},
				pathSignerKey,
				[]pathTx{withdraw10, withdraw10},
			)
			closureTx, candidate := f.txs[0], f.txs[1]
			require.NotEqual(t, closureTx.Hash(), candidate.Hash())
			f.ebTxs = f.ebTxs[:1]
			parent := f.announce()
			f.applyParentTip(parent)
			if held {
				w := f.backfillWriter()
				guard, err := w.TxIndexBackfillGuard()
				require.NoError(t, err)
				require.NoError(t, w.MergeTxIndexBackfill(
					[]TxIndexEntry{{
						Hash:      closureTx.Hash().Bytes(),
						BlockHash: parent.Hash().Bytes(),
						Slot:      parent.SlotNumber(),
						Type:      uint8(parent.Era().Id),
						Valid:     true,
					}},
					TxIndexBackfillProgress{Cursor: 1},
					guard.RollbackSeq,
				))
			}

			var verdict error
			require.NoError(t, f.ls.WithLeiosSelectionSession(
				t.Context(),
				nil,
				[]lcommon.Transaction{closureTx, closureTx},
				func(
					validate forging.TxValidationFunc,
					_ forging.TxRefScriptSizeFunc,
					_ func() bool,
					overlays forging.LeiosClosureOverlays,
				) error {
					verdict = validate(
						candidate,
						overlays.Consumed,
						overlays.Created,
						overlays.Accounts,
					)
					return nil
				},
			))
			if tc.valid {
				require.NoError(t, verdict,
					"a closure transaction was applied that the state extended holds or repeats")
			} else {
				require.Error(t, verdict,
					"the closure's withdrawal was not applied")
			}
		})
	}
}
