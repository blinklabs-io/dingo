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
	"context"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// closureLocalValidationCase is a certified closure and the endorser-block
// transaction announced after it. Both are fixture transactions valid only in
// the order given: the candidate is the last transaction.
type closureLocalValidationCase struct {
	accounts []pathAccount
	txs      []pathTx
	// plainValid is the verdict on the parent state without the closure.
	plainValid bool
	// closureValid is the verdict on the state the closure leaves, which is
	// the state a peer validates the endorser block against.
	closureValid bool
}

func pathWithdrawal(withdrawn uint64) pathTx {
	return pathTx{top: pathLevel{
		fields: map[uint]any{
			5: map[cbor.ByteString]uint64{
				pathKeyAccount(pathSignerKey): withdrawn,
			},
		},
		withdrawn: withdrawn,
	}}
}

// leiosClosureSelectionVerdict validates tx in a real selection session on the
// parent state, seeded with the overlays the session builds from the closure.
// It does not run the forger's selection pass.
func leiosClosureSelectionVerdict(
	t *testing.T,
	f *leiosCertApplyFixture,
	parent []byte,
	closure []lcommon.Transaction,
	candidate lcommon.Transaction,
) bool {
	t.Helper()
	valid := false
	err := f.ls.WithLeiosSelectionSession(
		context.Background(),
		parent,
		closure,
		func(
			validate forging.TxValidationFunc,
			_ forging.TxRefScriptSizeFunc,
			_ func() bool,
			overlays forging.LeiosSelectionOverlays,
		) error {
			valid = validate(
				candidate,
				overlays.Consumed,
				overlays.Created,
				overlays.Accounts,
			) == nil
			return nil
		},
	)
	require.NoError(t, err)
	return valid
}

// A forger validates its own announcement on the announcing block's parent
// state. Selection extends that state with the certified closure, as a peer's
// state holds it, so local validation must too: the two verdicts agree with
// each other and with the state a peer validates against.
func TestLeiosLocalAnnouncementValidationAppliesCertifiedClosure(
	t *testing.T,
) {
	t.Parallel()
	closureOutputSpend := pathTx{top: pathLevel{fields: map[uint]any{
		0: []any{[]any{
			bytes.Repeat([]byte{0x10}, lcommon.Blake2b256Size),
			uint64(0),
		}},
	}}}
	cases := map[string]closureLocalValidationCase{
		"closure creates a UTxO the candidate spends": {
			txs: []pathTx{
				{},
				leiosBasisSpend(leiosBasisFirstTxHash(t)),
			},
			plainValid:   false,
			closureValid: true,
		},
		"closure spends the candidate's input": {
			txs:          []pathTx{{}, closureOutputSpend},
			plainValid:   true,
			closureValid: false,
		},
		"closure registers the withdrawn account": {
			txs: []pathTx{
				{top: pathLevel{fields: map[uint]any{
					4: []any{pathRegistration(pathSignerKey)},
				}}},
				pathWithdrawal(0),
			},
			plainValid:   false,
			closureValid: true,
		},
		"closure deregisters the withdrawn account": {
			accounts: []pathAccount{{key: pathSignerKey}},
			txs: []pathTx{
				{top: pathLevel{fields: map[uint]any{
					4: []any{[]any{
						uint(8),
						[]any{uint(0), pathStakeKey(pathSignerKey)},
						uint64(0),
					}},
				}}},
				pathWithdrawal(0),
			},
			plainValid:   true,
			closureValid: false,
		},
		"closure withdraws the reward balance": {
			accounts: []pathAccount{{key: pathSignerKey, reward: 5}},
			txs: []pathTx{
				pathWithdrawal(5),
				pathWithdrawal(5),
			},
			plainValid:   true,
			closureValid: false,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newLeiosCertApplyFixtureWithTransactions(
				t, tc.accounts, pathSignerKey, tc.txs,
			)
			closureCount := len(tc.txs) - 1
			candidate := f.txs[closureCount]
			announced := [][]byte{f.ebTxs[closureCount]}
			closureRaw := make([][]byte, closureCount)
			closureTxs := make([]lcommon.Transaction, closureCount)
			for i := range closureCount {
				closureRaw[i] = f.ebTxs[i]
				closureTxs[i] = f.txs[i]
			}
			f.ebTxs = f.ebTxs[:closureCount]

			parent := f.announce()
			leiosBasisSetTip(f.ls, parent)
			certifier, _, _ := leiosBasisCertifier(f, parent)
			header := certifier.Header()
			basis := LeiosValidationParentHash(header)
			localVerdict := func(ctx context.Context) bool {
				err := f.ls.ValidateLeiosEndorserBlockTransactions(
					ctx, header, basis, announced,
				)
				if err != nil {
					require.ErrorIs(
						t, err, ErrInvalidLeiosEndorserBlockTransactions,
					)
				}
				return err == nil
			}

			require.Equal(t, tc.plainValid,
				leiosClosureSelectionVerdict(t, f, basis, nil, candidate),
				"selection without the closure")
			require.Equal(t, tc.plainValid,
				localVerdict(t.Context()),
				"local validation without the closure")

			require.Equal(t, tc.closureValid,
				leiosClosureSelectionVerdict(t, f, basis, closureTxs, candidate),
				"selection on the closure-applied state")
			require.Equal(t, tc.closureValid,
				localVerdict(forging.WithLeiosCertifiedClosure(
					t.Context(), closureRaw,
				)),
				"local validation on the closure-applied state")
		})
	}
}

// The closure is the forger's own: it is applied only on the parent basis of
// a header that certifies, never on the announcing block's own state, which a
// peer validates and which already holds it.
func TestLeiosCertifiedClosureRefusedOffParentBasis(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey, []pathTx{{}, {}},
	)
	announced := [][]byte{f.ebTxs[1]}
	closureRaw := [][]byte{f.ebTxs[0]}
	f.ebTxs = f.ebTxs[:1]
	parent := f.announce()
	leiosBasisSetTip(f.ls, parent)
	certifier, _, _ := leiosBasisCertifier(f, parent)
	header := certifier.Header()
	ctx := forging.WithLeiosCertifiedClosure(t.Context(), closureRaw)

	err := f.ls.ValidateLeiosEndorserBlockTransactions(
		ctx, header, LeiosEndorserBlockBasisHash(header), announced,
	)
	require.ErrorContains(t, err, "other than the parent")

	uncertified, _ := f.block(
		2, leiosCertApplyCertifyingSlot, parent.Hash().Bytes(), false, false,
	)
	err = f.ls.ValidateLeiosEndorserBlockTransactions(
		ctx,
		uncertified.Header(),
		LeiosValidationParentHash(uncertified.Header()),
		announced,
	)
	require.ErrorContains(t, err, "does not certify")
}

// The transactions an endorser block records are the first occurrence of each
// hash the ledger does not already hold.
func TestEndorserTransactionIndexesToApply(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey, []pathTx{{}, pathWithdrawal(0), pathWithdrawal(1)},
	)
	stored := f.txs[1].Hash().Bytes()
	keep, err := endorserTransactionIndexesToApply(
		[]lcommon.Transaction{f.txs[0], f.txs[1], f.txs[0], f.txs[2]},
		func(hash []byte) (bool, error) {
			return bytes.Equal(hash, stored), nil
		},
	)
	require.NoError(t, err)
	require.Equal(t, []int{0, 3}, keep)
}

// A closure transaction the ledger already holds is not applied again: the
// parent state already carries its effects. Selection and local validation
// must agree with the peers that skip it, so a candidate repeating the
// withdrawal of the balance it left is valid on all three.
func TestLeiosSelectionSkipsClosureTransactionTheLedgerHolds(t *testing.T) {
	t.Parallel()
	for _, held := range []bool{false, true} {
		t.Run(fmt.Sprintf("held=%t", held), func(t *testing.T) {
			t.Parallel()
			f := newLeiosCertApplyFixtureWithTransactions(
				t,
				[]pathAccount{{key: pathSignerKey, reward: 10}},
				pathSignerKey,
				[]pathTx{pathWithdrawal(10), pathWithdrawal(10)},
			)
			closureTx, candidate := f.txs[0], f.txs[1]
			require.NotEqual(t, closureTx.Hash(), candidate.Hash())
			announced := [][]byte{f.ebTxs[1]}
			closureRaw := [][]byte{f.ebTxs[0]}
			f.ebTxs = f.ebTxs[:1]

			parent := f.announce()
			leiosBasisSetTip(f.ls, parent)
			if held {
				f.applyParentTip(parent)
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
			certifier, _, _ := leiosBasisCertifier(f, parent)
			header := certifier.Header()
			basis := LeiosValidationParentHash(header)

			// A held closure transaction leaves the balance the candidate
			// withdraws; an unheld one withdraws it first.
			want := held
			require.Equal(t, want,
				leiosClosureSelectionVerdict(
					t, f, basis, []lcommon.Transaction{closureTx}, candidate,
				),
				"selection on the closure-applied state")
			err := f.ls.ValidateLeiosEndorserBlockTransactions(
				forging.WithLeiosCertifiedClosure(t.Context(), closureRaw),
				header, basis, announced,
			)
			require.Equal(t, want, err == nil,
				"local validation on the closure-applied state: %v", err)
		})
	}
}
