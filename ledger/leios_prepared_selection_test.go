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
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/blinklabs-io/gouroboros/cbor"
	"github.com/blinklabs-io/gouroboros/ledger/babbage"
	"github.com/blinklabs-io/gouroboros/ledger/dijkstra"

	"github.com/blinklabs-io/dingo/internal/safedecode"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/dingo/ledger/forging"
	"github.com/blinklabs-io/dingo/utxoref"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/stretchr/testify/require"
)

func prepareFixtureEndorserBlock(
	t *testing.T,
	f *leiosCertApplyFixture,
	slot uint64,
) forging.LeiosValidationReceipt {
	t.Helper()
	return prepareFixtureEndorserBlockWith(t.Context(), t, f, slot)
}

func prepareFixtureEndorserBlockWith(
	ctx context.Context,
	t *testing.T,
	f *leiosCertApplyFixture,
	slot uint64,
) forging.LeiosValidationReceipt {
	t.Helper()
	receipt, err := f.ls.WithPreparedLeiosSelection(
		ctx,
		f.originHash,
		slot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			admit func([]byte) error,
			current func() bool,
		) error {
			consumed := make(map[utxoref.Key]struct{})
			created := make(map[utxoref.Key]lcommon.Utxo)
			for _, raw := range f.ebTxs {
				tx, err := validate(raw, consumed, created)
				if err != nil {
					return err
				}
				if err := admit(raw); err != nil {
					return err
				}
				for _, input := range tx.Consumed() {
					consumed[utxoref.ForInput(input)] = struct{}{}
				}
				for _, output := range tx.Produced() {
					created[utxoref.ForUtxo(output)] = output
				}
			}
			require.True(t, current())
			return nil
		},
	)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	return receipt
}

func TestPreparedLeiosSelectionMatchesFullValidation(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	originalEra := eras.DijkstraEraDesc
	era := originalEra
	var slots []uint64
	era.ValidateTxFunc = func(tx lcommon.Transaction, slot uint64, state lcommon.LedgerState, pp lcommon.ProtocolParameters) error {
		slots = append(slots, slot)
		return originalEra.ValidateTxFunc(tx, slot, state, pp)
	}
	f.ls.currentEra = era
	f.ls.activeEras = []eras.EraDesc{era}
	f.ls.publishSnapshotsLocked()
	receipt := prepareFixtureEndorserBlock(t, f, leiosCertApplyAnnouncingSlot)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	txs := make([][]byte, len(f.ebTxs))
	for i, raw := range f.ebTxs {
		txs[i] = raw
	}
	require.True(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
	require.NoError(
		t,
		f.ls.ValidateLeiosEndorserBlockTransactions(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
	require.Len(t, slots, 2)
	require.Equal(
		t,
		[]uint64{leiosCertApplyAnnouncingSlot, leiosCertApplyAnnouncingSlot},
		slots,
	)
	f.requireEndorserEffects(false)
}

func TestPreparedLeiosReceiptMatchesRankingAndEndorserPartition(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	ranking := [][]byte{{0x81, 0x01}}
	endorser := [][]byte{bytes.Clone(f.ebTxs[0])}
	selected := [][]byte{
		bytes.Clone(ranking[0]),
		bytes.Clone(endorser[0]),
	}
	snapshot := f.ls.txValidationSnapshot()
	receipt := &leiosSelectionReceipt{
		ls:           f.ls,
		generation:   snapshot.generation,
		parent:       bytes.Clone(f.originHash),
		slot:         leiosCertApplyAnnouncingSlot,
		blockNumber:  1,
		transactions: leiosSelectionDigest(selected),
	}
	ctx := forging.WithLeiosRankingBlockTransactions(
		t.Context(),
		ranking,
	)
	require.True(t, receipt.MatchesLeiosAnnouncement(
		ctx,
		block.Header(),
		f.originHash,
		endorser,
	))
	require.False(t, receipt.MatchesLeiosAnnouncement(
		t.Context(),
		block.Header(),
		f.originHash,
		endorser,
	))
	changedRanking := bytes.Clone(ranking[0])
	changedRanking[len(changedRanking)-1] ^= 1
	require.False(t, receipt.MatchesLeiosAnnouncement(
		forging.WithLeiosRankingBlockTransactions(
			t.Context(),
			[][]byte{changedRanking},
		),
		block.Header(),
		f.originHash,
		endorser,
	))
}

func TestLeiosValidationAppliesRankingPrefixBeforeEndorserBlock(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t,
		nil,
		pathSignerKey,
		[]pathTx{{}, leiosBasisSpend(leiosBasisFirstTxHash(t))},
	)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	endorser := [][]byte{f.ebTxs[1]}
	require.ErrorIs(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		t.Context(),
		block.Header(),
		f.originHash,
		endorser,
	), ErrInvalidLeiosEndorserBlockTransactions)
	require.NoError(t, f.ls.ValidateLeiosEndorserBlockTransactions(
		forging.WithLeiosRankingBlockTransactions(
			t.Context(),
			[][]byte{f.ebTxs[0]},
		),
		block.Header(),
		f.originHash,
		endorser,
	))
}

// A receipt minted under a certified closure validates a header certifying
// that closure and nothing else; every other context leaves the caller on
// full validation (ReusePreparedLeiosSelection reports false).
func TestPreparedLeiosReceiptBindsCertifiedClosure(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixtureWithTransactions(
		t, nil, pathSignerKey, []pathTx{{}, {}, {}},
	)
	closure := [][]byte{bytes.Clone(f.ebTxs[0])}
	otherClosure := [][]byte{bytes.Clone(f.ebTxs[1])}
	f.ebTxs = f.ebTxs[2:]
	receipt := prepareFixtureEndorserBlockWith(
		forging.WithLeiosCertifiedClosure(t.Context(), closure),
		t,
		f,
		leiosCertApplyAnnouncingSlot,
	)
	freeReceipt := prepareFixtureEndorserBlock(
		t, f, leiosCertApplyAnnouncingSlot,
	)
	txs := make([][]byte, len(f.ebTxs))
	for i, raw := range f.ebTxs {
		txs[i] = bytes.Clone(raw)
	}
	certifying, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, true, true,
	)
	plain, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, false, true,
	)
	reuse := func(
		ctx context.Context,
		receipt forging.LeiosValidationReceipt,

		header lcommon.BlockHeader,
		basis []byte,
	) bool {
		return ReusePreparedLeiosSelection(
			forging.WithLeiosValidationReceipt(ctx, receipt),
			header,
			basis,
			txs,
		)
	}
	withDigest := func(c [][]byte) context.Context {
		return forging.WithLeiosCertifiedClosure(t.Context(), c)
	}
	require.True(
		t,
		reuse(withDigest(closure), receipt, certifying.Header(), f.originHash),
	)
	// Same closure, but the validation context changed.
	wrongParent, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, bytes.Repeat([]byte{0x51}, 32), true, true,
	)
	wrongSlot, _ := f.block(
		1, leiosCertApplyAnnouncingSlot+1, f.originHash, true, true,
	)
	wrongNumber, _ := f.block(
		2, leiosCertApplyAnnouncingSlot, f.originHash, true, true,
	)
	for name, header := range map[string]lcommon.BlockHeader{
		"parent": wrongParent.Header(),
		"slot":   wrongSlot.Header(),
		"number": wrongNumber.Header(),
	} {
		require.False(
			t,
			reuse(withDigest(closure), receipt, header, f.originHash),
			name,
		)
	}
	require.False(
		t,
		reuse(withDigest(otherClosure), receipt, certifying.Header(), f.originHash),
		"a different closure",
	)
	require.False(
		t,
		reuse(t.Context(), receipt, certifying.Header(), f.originHash),
		"a certifying header naming no closure",
	)
	require.False(
		t,
		reuse(withDigest(closure), receipt, plain.Header(), f.originHash),
		"a closure receipt cannot validate a header certifying nothing",
	)
	require.False(
		t,
		reuse(t.Context(), receipt, plain.Header(), f.originHash),
		"a closure receipt cannot validate a header certifying nothing",
	)
	require.False(
		t,
		reuse(withDigest(closure), freeReceipt, certifying.Header(), f.originHash),
		"a closure-free receipt cannot validate a certifying header",
	)
	require.True(
		t,
		reuse(t.Context(), freeReceipt, plain.Header(), f.originHash),
	)
	// The fallback accepts the same transactions at the same context.
	require.NoError(
		t,
		f.ls.ValidateLeiosEndorserBlockTransactions(
			t.Context(), certifying.Header(), f.originHash, txs,
		),
	)
	f.ls.publishSnapshotsLocked()
	require.False(
		t,
		reuse(withDigest(closure), receipt, certifying.Header(), f.originHash),
		"a new publication",
	)
}

func TestPreparedLeiosReceiptRejectsChangedContext(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	receipt := prepareFixtureEndorserBlock(t, f, leiosCertApplyAnnouncingSlot)
	txs := make([][]byte, len(f.ebTxs))
	for i, raw := range f.ebTxs {
		txs[i] = bytes.Clone(raw)
	}
	for _, tc := range []struct {
		name         string
		number, slot uint64
		parent       []byte
		certified    bool
	}{
		{"slot", 1, leiosCertApplyAnnouncingSlot + 1, f.originHash, false},
		{"block number", 2, leiosCertApplyAnnouncingSlot, f.originHash, false},
		{"parent", 1, leiosCertApplyAnnouncingSlot, bytes.Repeat([]byte{0x51}, 32), false},
		{"certified header without a closure", 1, leiosCertApplyAnnouncingSlot, f.originHash, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block, _ := f.block(
				tc.number,
				tc.slot,
				tc.parent,
				tc.certified,
				true,
			)
			require.False(
				t,
				receipt.MatchesLeiosAnnouncement(
					t.Context(),
					block.Header(),
					f.originHash,
					txs,
				),
			)
		})
	}
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	require.True(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			bytes.Repeat([]byte{0x52}, 32),
			txs,
		),
	)
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			nil,
		),
	)
	txs[0][len(txs[0])-1] ^= 1
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
}

func TestPreparedLeiosReceiptRejectsNewPublicationAndCancellation(
	t *testing.T,
) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	receipt := prepareFixtureEndorserBlock(t, f, leiosCertApplyAnnouncingSlot)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	txs := [][]byte{f.ebTxs[0]}
	prepared := receipt.(forging.LeiosPreparationReceipt)
	require.True(
		t,
		prepared.StillValidForParent(
			t.Context(),
			f.originHash,
			leiosCertApplyAnnouncingSlot,
		),
	)
	require.False(
		t,
		prepared.StillValidForParent(
			t.Context(),
			[]byte{1},
			leiosCertApplyAnnouncingSlot,
		),
	)
	require.False(
		t,
		prepared.StillValidForParent(
			t.Context(),
			f.originHash,
			leiosCertApplyAnnouncingSlot+1,
		),
	)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.False(
		t,
		prepared.StillValidForParent(
			ctx,
			f.originHash,
			leiosCertApplyAnnouncingSlot,
		),
	)
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			ctx,
			block.Header(),
			f.originHash,
			txs,
		),
	)
	f.ls.publishSnapshotsLocked()
	require.False(
		t,
		prepared.StillValidForParent(
			t.Context(),
			f.originHash,
			leiosCertApplyAnnouncingSlot,
		),
	)
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
		"same hash in a new publication is not the same validation context",
	)
}

func TestPreparedLeiosSelectionRejectsInvalidWitness(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	f.corruptEndorserWitness()
	receipt, err := f.ls.WithPreparedLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			_ func([]byte) error,
			_ func() bool,
		) error {
			_, err := validate(
				f.ebTxs[0],
				map[utxoref.Key]struct{}{},
				map[utxoref.Key]lcommon.Utxo{},
			)
			return err
		},
	)
	require.Error(t, err)
	require.Nil(t, receipt)
}

func TestPreparedLeiosSelectionPreservesOrderedAccountEffects(t *testing.T) {
	t.Parallel()
	account := pathKeyAccount(0x42)
	f := newLeiosCertApplyFixtureWithTransactions(
		t,
		[]pathAccount{{key: 0x42, reward: 5}},
		0x42,
		[]pathTx{
			{
				top: pathLevel{
					fields: pathDeposits(
						map[cbor.ByteString]uint64{account: 20},
					),
					funds: 20,
				},
			},
			{top: pathLevel{fields: pathExact(account, 25, 26)}},
		},
	)
	receipt := prepareFixtureEndorserBlock(t, f, leiosCertApplyAnnouncingSlot)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	txs := make([][]byte, len(f.ebTxs))
	for i, raw := range f.ebTxs {
		txs[i] = raw
	}
	require.True(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
	require.NoError(
		t,
		f.ls.ValidateLeiosEndorserBlockTransactions(
			t.Context(),
			block.Header(),
			f.originHash,
			txs,
		),
	)
	require.False(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			[][]byte{txs[1], txs[0]},
		),
	)
	f.requireEndorserEffects(false)
}

func TestPreparedLeiosSelectionCannotAdmitUnvalidatedBytes(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	for _, validated := range []bool{false, true} {
		receipt, err := f.ls.WithPreparedLeiosSelection(
			t.Context(),
			f.originHash,
			leiosCertApplyAnnouncingSlot,
			func(
				validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
				_ forging.TxRefScriptSizeFunc,
				admit func([]byte) error,
				_ func() bool,
			) error {
				raw := bytes.Clone(f.ebTxs[0])
				if validated {
					_, err := validate(
						raw,
						map[utxoref.Key]struct{}{},
						map[utxoref.Key]lcommon.Utxo{},
					)
					if err != nil {
						return err
					}
					raw[len(raw)-1] ^= 1
				}
				require.ErrorContains(t, admit(raw), "does not match")
				return nil
			},
		)
		require.ErrorContains(t, err, "does not match")
		require.Nil(t, receipt)
	}
}

func TestPreparedLeiosSelectionDoesNotCertifyIgnoredStorageFault(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	f.ls.currentPParams = nil
	f.ls.publishSnapshotsLocked()
	receipt, err := f.ls.WithPreparedLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			_ func([]byte) error,
			_ func() bool,
		) error {
			_, err := validate(
				f.ebTxs[0],
				map[utxoref.Key]struct{}{},
				map[utxoref.Key]lcommon.Utxo{},
			)
			require.Error(t, err)
			return nil
		},
	)
	require.Error(t, err)
	require.Nil(t, receipt)
}

func BenchmarkLeiosSelectionReceipt(b *testing.B) {
	for _, count := range []int{3089, 8854} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			ls := &LedgerState{}
			ls.publishSnapshotsLocked()
			consensus, _ := ls.loadStateSnapshots()
			parent := bytes.Repeat([]byte{0x71}, 32)
			txs := make([][]byte, count)
			for i := range txs {
				txs[i] = bytes.Repeat([]byte{byte(i % 256)}, 600)
			}
			receipt := &leiosSelectionReceipt{ls: ls, generation: consensus.generation, parent: parent, slot: 10, blockNumber: 1, transactions: leiosSelectionDigest(txs)}
			header := &dijkstra.DijkstraBlockHeader{BabbageBlockHeader: babbage.BabbageBlockHeader{Body: babbage.BabbageBlockHeaderBody{Slot: 10, BlockNumber: 1, PrevHash: lcommon.NewBlake2b256(parent)}}, LeiosHeaderExtension: []cbor.RawMessage{{0xf4}, {0xf6}}}
			require.True(b, receipt.MatchesLeiosAnnouncement(context.Background(), header, parent, txs))
			b.ReportAllocs()
			b.SetBytes(int64(count * 600))
			b.ResetTimer()
			for b.Loop() {
				if !receipt.MatchesLeiosAnnouncement(context.Background(), header, parent, txs) {
					b.Fatal("receipt mismatch")
				}
			}
		})
	}
}

func BenchmarkPrepareLeiosSelectionTransaction(b *testing.B) {
	encoded, err := os.ReadFile("eras/testdata/musashi-dijkstra-62236-tx.hex")
	if err != nil {
		b.Fatal(err)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(encoded)))
	if err != nil {
		b.Fatal(err)
	}
	ls := &LedgerState{}
	const candidates = 8854
	b.ReportAllocs()
	b.SetBytes(int64(len(raw) * candidates))
	for b.Loop() {
		for range candidates {
			token, err := ls.prepareLeiosSelectionTransaction(raw)
			if err != nil {
				b.Fatal(err)
			}
			if !bytes.Equal(token.BlockTransactionCbor(), raw) {
				b.Fatal("prepared transaction bytes changed")
			}
		}
	}
}

func TestParallelLeiosSelectionAdmitsOnlyTheValidatedToken(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	valid := bytes.Clone(f.ebTxs[0])
	f.corruptEndorserWitness()
	receipt, err := f.ls.WithParallelLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			prepare func([]byte) (forging.PreparedLeiosTransaction, error),
			validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			admit func(forging.PreparedLeiosTransaction) error,
			_ func() bool,
		) error {
			original, err := prepare(valid)
			if err != nil {
				return err
			}
			other, err := prepare(f.ebTxs[0])
			if err != nil {
				return err
			}
			_, err = validate(
				original,
				map[utxoref.Key]struct{}{},
				map[utxoref.Key]lcommon.Utxo{},
			)
			if err != nil {
				return err
			}
			require.ErrorContains(t, admit(other), "does not match")
			return nil
		},
	)
	require.ErrorContains(t, err, "does not match")
	require.Nil(t, receipt)
	f.requireEndorserEffects(false)
}

func TestParallelLeiosPreparationOwnsWireBytes(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	raw := bytes.Clone(f.ebTxs[0])
	token, err := f.ls.prepareLeiosSelectionTransaction(raw)
	require.NoError(t, err)
	original := bytes.Clone(token.BlockTransactionCbor())
	raw[len(raw)-1] ^= 1
	require.Equal(t, original, token.BlockTransactionCbor())
}

func TestParallelLeiosSelectionDoesNotApplyAnUnadmittedCandidate(t *testing.T) {
	t.Parallel()
	account := pathKeyAccount(0x42)
	f := newLeiosCertApplyFixtureWithTransactions(
		t,
		[]pathAccount{{key: 0x42, reward: 5}},
		0x42,
		[]pathTx{
			{
				top: pathLevel{
					fields: pathDeposits(
						map[cbor.ByteString]uint64{account: 20},
					),
					funds: 20,
				},
			},
			{top: pathLevel{fields: pathExact(account, 5, 26)}},
		},
	)
	receipt, err := f.ls.WithParallelLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			prepare func([]byte) (forging.PreparedLeiosTransaction, error),
			validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			admit func(forging.PreparedLeiosTransaction) error,
			_ func() bool,
		) error {
			consumed := map[utxoref.Key]struct{}{}
			created := map[utxoref.Key]lcommon.Utxo{}
			first, err := prepare(f.ebTxs[0])
			if err != nil {
				return err
			}
			if _, err := validate(first, consumed, created); err != nil {
				return err
			}
			second, err := prepare(f.ebTxs[1])
			if err != nil {
				return err
			}
			if _, err := validate(second, consumed, created); err != nil {
				return err
			}
			return admit(second)
		},
	)
	require.NoError(t, err)
	block, _ := f.block(
		1,
		leiosCertApplyAnnouncingSlot,
		f.originHash,
		false,
		true,
	)
	require.True(
		t,
		receipt.MatchesLeiosAnnouncement(
			t.Context(),
			block.Header(),
			f.originHash,
			[][]byte{f.ebTxs[1]},
		),
	)
	require.NoError(
		t,
		f.ls.ValidateLeiosEndorserBlockTransactions(
			t.Context(),
			block.Header(),
			f.originHash,
			[][]byte{f.ebTxs[1]},
		),
	)
	f.requireEndorserEffects(false)
}

func TestParallelLeiosSelectionValidatesThePreparedObject(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	era := eras.DijkstraEraDesc
	original := era.ValidateTxFunc
	var validated lcommon.Transaction
	era.ValidateTxFunc = func(tx lcommon.Transaction, slot uint64, state lcommon.LedgerState, pp lcommon.ProtocolParameters) error {
		validated = tx
		return original(tx, slot, state, pp)
	}
	f.ls.currentEra = era
	f.ls.activeEras = []eras.EraDesc{era}
	f.ls.publishSnapshotsLocked()
	receipt, err := f.ls.WithParallelLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			prepare func([]byte) (forging.PreparedLeiosTransaction, error),
			validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			admit func(forging.PreparedLeiosTransaction) error,
			_ func() bool,
		) error {
			token, err := prepare(f.ebTxs[0])
			if err != nil {
				return err
			}
			prepared := token.Transaction()
			selected, err := validate(
				token,
				map[utxoref.Key]struct{}{},
				map[utxoref.Key]lcommon.Utxo{},
			)
			if err != nil {
				return err
			}
			require.Same(t, prepared, validated)
			require.Same(t, prepared, selected)
			return admit(token)
		},
	)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	f.requireEndorserEffects(false)
}

func TestParallelLeiosSelectionYieldsWriterToLedgerTransition(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	entered := make(chan struct{})
	finished := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(
		func() { cancel(); testutil.RequireReceive(t, finished, 5*time.Second, "selection cleanup") },
	)
	era := eras.DijkstraEraDesc
	era.ValidateTxFunc = func(_ lcommon.Transaction, _ uint64, state lcommon.LedgerState, _ lcommon.ProtocolParameters) error {
		evaluation := state.(interface{ EvaluationContext() context.Context }).EvaluationContext()
		close(entered)
		<-evaluation.Done()
		return evaluation.Err()
	}
	f.ls.currentEra = era
	f.ls.activeEras = []eras.EraDesc{era}
	f.ls.publishSnapshotsLocked()
	type result struct {
		receipt forging.LeiosValidationReceipt
		err     error
	}
	done := make(chan result, 1)
	go func() {
		defer close(finished)
		receipt, err := f.ls.WithParallelLeiosSelection(
			ctx,
			f.originHash,
			leiosCertApplyAnnouncingSlot,
			func(
				prepare func([]byte) (forging.PreparedLeiosTransaction, error),
				validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
				_ forging.TxRefScriptSizeFunc,
				_ func(forging.PreparedLeiosTransaction) error,
				_ func() bool,
			) error {
				token, err := prepare(f.ebTxs[0])
				if err != nil {
					return err
				}
				_, err = validate(
					token,
					map[utxoref.Key]struct{}{},
					map[utxoref.Key]lcommon.Utxo{},
				)
				return err
			},
		)
		done <- result{receipt: receipt, err: err}
	}()
	testutil.RequireReceive(t, entered, 5*time.Second, "validation owns writer")
	finish := f.ls.beginTxValidationTransition()
	defer finish()
	outcome := testutil.RequireReceive(
		t,
		done,
		5*time.Second,
		"transition preempts validation",
	)
	require.ErrorIs(t, outcome.err, forging.ErrTxValidationParentMismatch)
	require.ErrorIs(t, outcome.err, ErrLeiosValidationParentSuperseded)
	require.Nil(t, outcome.receipt)
	f.ls.leiosSelectionMu.Lock()
	registrations := len(f.ls.leiosSelections)
	f.ls.leiosSelectionMu.Unlock()
	require.Zero(t, registrations)
	f.requireEndorserEffects(false)
}

func TestParallelLeiosPreparationPreservesIndefiniteWireBytes(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	raw := append([]byte{0x9f}, f.ebTxs[0][1:]...)
	raw = append(raw, 0xff)
	token, err := f.ls.prepareLeiosSelectionTransaction(raw)
	require.NoError(t, err)
	require.Equal(t, raw, token.BlockTransactionCbor())
}

func TestPreparedLeiosSelectionDoesNotQueueBehindLedgerTransition(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	db := &validationSessionDB{LedgerDB: f.ls.ledgerDB()}
	f.ls.ldb = db
	finish := f.ls.beginTxValidationTransition()
	defer finish()
	called := false
	receipt, err := f.ls.WithPreparedLeiosSelection(t.Context(), f.originHash, leiosCertApplyAnnouncingSlot, func(
		_ func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
		_ forging.TxRefScriptSizeFunc,
		_ func([]byte) error,
		_ func() bool,
	) error {
		called = true
		return nil
	})
	require.ErrorIs(t, err, forging.ErrTxValidationParentMismatch)
	require.Nil(t, receipt)
	require.Zero(t, db.opens, "speculation must not queue for the writer during a ledger transition")
	require.False(t, called)
}

func TestParallelLeiosSelectionRejectsAnotherProvidersToken(t *testing.T) {
	t.Parallel()
	f := newLeiosCertApplyFixture(t)
	owner := &LedgerState{}
	token, err := owner.prepareLeiosSelectionTransaction(f.ebTxs[0])
	require.NoError(t, err)
	receipt, err := f.ls.WithParallelLeiosSelection(
		t.Context(),
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			_ func([]byte) (forging.PreparedLeiosTransaction, error),
			validate func(forging.PreparedLeiosTransaction, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			_ func(forging.PreparedLeiosTransaction) error,
			_ func() bool,
		) error {
			_, err := validate(
				token,
				map[utxoref.Key]struct{}{},
				map[utxoref.Key]lcommon.Utxo{},
			)
			return err
		},
	)
	require.ErrorContains(t, err, "invalid prepared Leios transaction token")
	require.Nil(t, receipt)
	f.requireEndorserEffects(false)
}

// Under a certified closure the receipt never accepts an endorser block the
// full validation path rejects. The closure's transaction spends the first
// funded input; a mempool transaction spending the same input is valid on the
// parent state, so only the closure the ledger applies keeps it out of the
// selection, and a header carrying it falls back to full validation.
func TestPreparedLeiosReceiptUnderClosureNeverExceedsFullValidation(
	t *testing.T,
) {
	t.Parallel()
	closureInput := []any{
		bytes.Repeat([]byte{0x10}, lcommon.Blake2b256Size),
		uint64(0),
	}
	conflictFields := pathDeposits(map[cbor.ByteString]uint64{
		pathKeyAccount(0x42): leiosCertApplyDeposit,
	})
	conflictFields[0] = []any{closureInput}
	f := newLeiosCertApplyFixtureWithTransactions(
		t,
		[]pathAccount{{key: 0x42, reward: leiosCertApplyInitialReward}},
		0x42,
		[]pathTx{
			{},
			{top: pathLevel{
				fields: conflictFields,
				funds:  leiosCertApplyDeposit,
			}},
			{},
		},
	)
	require.Len(t, f.ebTxs, 3)
	closureRaw, conflictRaw, independentRaw := bytes.Clone(f.ebTxs[0]),
		bytes.Clone(f.ebTxs[1]), bytes.Clone(f.ebTxs[2])
	closureTx, err := safedecode.DijkstraBlockTransaction(closureRaw)
	require.NoError(t, err)
	conflictTx, err := safedecode.DijkstraBlockTransaction(conflictRaw)
	require.NoError(t, err)
	require.Equal(t, closureTx.Inputs()[0], conflictTx.Inputs()[0])
	require.NotEqual(t, closureTx.Hash(), conflictTx.Hash())

	withClosure := forging.WithLeiosCertifiedClosure(
		t.Context(), [][]byte{closureRaw},
	)
	var rejected []int
	receipt, err := f.ls.WithPreparedLeiosSelection(
		withClosure,
		f.originHash,
		leiosCertApplyAnnouncingSlot,
		func(
			validate func([]byte, map[utxoref.Key]struct{}, map[utxoref.Key]lcommon.Utxo) (lcommon.Transaction, error),
			_ forging.TxRefScriptSizeFunc,
			admit func([]byte) error,
			current func() bool,
		) error {
			// The forger offers empty overlays and never the closure's own
			// transaction: the ledger applies the closure itself.
			consumed := make(map[utxoref.Key]struct{})
			created := make(map[utxoref.Key]lcommon.Utxo)
			for i, raw := range [][]byte{conflictRaw, independentRaw} {
				tx, err := validate(raw, consumed, created)
				if err != nil {
					rejected = append(rejected, i)
					continue
				}
				if err := admit(raw); err != nil {
					return err
				}
				for _, input := range tx.Consumed() {
					consumed[utxoref.ForInput(input)] = struct{}{}
				}
				for _, output := range tx.Produced() {
					created[utxoref.ForUtxo(output)] = output
				}
			}
			require.True(t, current())
			return nil
		},
	)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.Equal(t, []int{0}, rejected, "the closure conflict is refused")

	certifying, _ := f.block(
		1, leiosCertApplyAnnouncingSlot, f.originHash, true, true,
	)
	header := certifying.Header()
	reuse := func(txs ...[]byte) bool {
		return ReusePreparedLeiosSelection(
			forging.WithLeiosValidationReceipt(withClosure, receipt),
			header,
			f.originHash,
			txs,
		)
	}
	full := func(txs ...[]byte) error {
		return f.ls.ValidateLeiosEndorserBlockTransactions(
			withClosure, header, f.originHash, txs,
		)
	}
	for name, txs := range map[string][][]byte{
		"selected":               {independentRaw},
		"conflict":               {conflictRaw},
		"selected then conflict": {independentRaw, conflictRaw},
		"conflict then selected": {conflictRaw, independentRaw},
		"closure transaction":    {closureRaw},
		"closure and conflict":   {closureRaw, conflictRaw},
	} {
		if reuse(txs...) {
			require.NoError(t, full(txs...), name)
		}
	}
	require.True(t, reuse(independentRaw))
	for _, txs := range [][][]byte{
		{conflictRaw},
		{independentRaw, conflictRaw},
		{conflictRaw, independentRaw},
		{closureRaw},
	} {
		require.False(t, reuse(txs...))
	}
	// Full validation on the closure-applied state rejects the conflict alone
	// and two transactions spending one input.
	require.ErrorIs(
		t,
		full(conflictRaw),
		ErrInvalidLeiosEndorserBlockTransactions,
	)
	require.ErrorIs(
		t,
		full(closureRaw, conflictRaw),
		ErrInvalidLeiosEndorserBlockTransactions,
	)
	require.NoError(t, full(independentRaw))
}
