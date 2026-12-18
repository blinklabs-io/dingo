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
	"testing"

	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

// preparedClosureVerdict validates candidate in a real prepared selection
// session that certifies closure, offered the empty overlays the forger hands
// it. The ledger alone decides what the closure contributes.
func preparedClosureVerdict(
	t *testing.T,
	f *leiosCertApplyFixture,
	parent []byte,
	slot uint64,
	closure [][]byte,
	candidate []byte,
) bool {
	t.Helper()
	valid, _, _ := preparedClosureOverlays(
		t, f, parent, slot, closure, candidate,
	)
	return valid
}

// preparedClosureOverlays is preparedClosureVerdict that also returns the
// overlays after the first validation.
func preparedClosureOverlays(
	t *testing.T,
	f *leiosCertApplyFixture,
	parent []byte,
	slot uint64,
	closure [][]byte,
	candidate []byte,
) (
	bool,
	map[utxoref.Key]struct{},
	map[utxoref.Key]lcommon.Utxo,
) {
	t.Helper()
	valid := false
	consumed := make(map[utxoref.Key]struct{})
	created := make(map[utxoref.Key]lcommon.Utxo)
	_, err := f.ls.WithPreparedLeiosSelection(
		forging.WithLeiosCertifiedClosure(context.Background(), closure),
		parent,
		slot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			_ func([]byte) error,
			_ func() bool,
		) error {
			_, verr := validate(candidate, consumed, created)
			valid = verr == nil
			return nil
		},
	)
	require.NoError(t, err)
	return valid, consumed, created
}

// Prepared selection mints a receipt a peer's validation must also accept, so
// it has to see the state the announcing block leaves: the closure's UTxO and
// account effects, and none of a closure transaction the ledger already holds.
// Its verdict must equal selection's and full local validation's.
func TestPreparedLeiosSelectionAgreesWithValidationOnClosure(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		accounts []pathAccount
		txs      []pathTx
		// held marks the closure transaction as already in the ledger.
		held  bool
		valid bool
	}{
		"closure creates a UTxO the candidate spends": {
			txs: []pathTx{
				{},
				leiosBasisSpend(leiosBasisFirstTxHash(t)),
			},
			valid: true,
		},
		"closure spends the candidate's input": {
			txs: []pathTx{{}, {top: pathLevel{fields: map[uint]any{
				0: []any{[]any{
					bytes.Repeat([]byte{0x10}, lcommon.Blake2b256Size),
					uint64(0),
				}},
			}}}},
			valid: false,
		},
		"closure withdraws the reward balance": {
			accounts: []pathAccount{{key: pathSignerKey, reward: 5}},
			txs:      []pathTx{pathWithdrawal(5), pathWithdrawal(5)},
			valid:    false,
		},
		"held closure transaction left the reward balance": {
			accounts: []pathAccount{{key: pathSignerKey, reward: 10}},
			txs:      []pathTx{pathWithdrawal(10), pathWithdrawal(10)},
			held:     true,
			valid:    true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newLeiosCertApplyFixtureWithTransactions(
				t, tc.accounts, pathSignerKey, tc.txs,
			)
			closureTx, candidate := f.txs[0], f.txs[1]
			announced := [][]byte{f.ebTxs[1]}
			closureRaw := [][]byte{f.ebTxs[0]}
			f.ebTxs = f.ebTxs[:1]

			parent := f.announce()
			leiosBasisSetTip(f.ls, parent)
			if tc.held {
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

			require.Equal(t, tc.valid,
				leiosClosureSelectionVerdict(
					t, f, basis, []lcommon.Transaction{closureTx}, candidate,
				),
				"selection session")
			err := f.ls.ValidateLeiosEndorserBlockTransactions(
				forging.WithLeiosCertifiedClosure(t.Context(), closureRaw),
				header, basis, announced,
			)
			require.Equal(t, tc.valid, err == nil,
				"local validation: %v", err)
			require.Equal(t, tc.valid,
				preparedClosureVerdict(
					t, f, basis, header.SlotNumber(), closureRaw, announced[0],
				),
				"prepared selection")
		})
	}
}

// The reference-script measure of a selected transaction resolves its inputs
// through the caller's overlays, so the ledger must seed them with the
// closure's effects: the outputs it creates and the inputs it spends.
func TestPreparedLeiosSelectionSeedsClosureOverlays(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey,
		[]pathTx{{}, leiosBasisSpend(leiosBasisFirstTxHash(t))},
	)
	closureTx := f.txs[0]
	candidate := f.ebTxs[1]
	closureRaw := [][]byte{f.ebTxs[0]}
	f.ebTxs = f.ebTxs[:1]
	parent := f.announce()
	leiosBasisSetTip(f.ls, parent)
	certifier, _, _ := leiosBasisCertifier(f, parent)
	header := certifier.Header()

	valid, consumed, created := preparedClosureOverlays(
		t, f, LeiosValidationParentHash(header), header.SlotNumber(),
		closureRaw, candidate,
	)
	require.True(t, valid)
	require.NotEmpty(t, closureTx.Produced())
	for _, output := range closureTx.Produced() {
		require.Contains(t, created, utxoref.ForUtxo(output))
	}
	require.NotEmpty(t, closureTx.Consumed())
	for _, input := range closureTx.Consumed() {
		require.Contains(t, consumed, utxoref.ForInput(input))
	}
}

// The overlays the caller passes receive the closure's effects, so nil maps
// under a closure with effects are a caller fault reported as an error, not a
// panic while seeding.
func TestPreparedLeiosSelectionRejectsNilOverlaysUnderClosure(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey,
		[]pathTx{{}, leiosBasisSpend(leiosBasisFirstTxHash(t))},
	)
	candidate := f.ebTxs[1]
	closureRaw := [][]byte{f.ebTxs[0]}
	f.ebTxs = f.ebTxs[:1]
	parent := f.announce()
	leiosBasisSetTip(f.ls, parent)
	certifier, _, _ := leiosBasisCertifier(f, parent)
	header := certifier.Header()

	_, err := f.ls.WithPreparedLeiosSelection(
		forging.WithLeiosCertifiedClosure(t.Context(), closureRaw),
		LeiosValidationParentHash(header),
		header.SlotNumber(),
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			_ func([]byte) error,
			_ func() bool,
		) error {
			_, verr := validate(candidate, nil, nil)
			return verr
		},
	)
	require.ErrorContains(t, err, "overlays must be non-nil")
}
