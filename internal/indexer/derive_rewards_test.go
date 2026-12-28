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

package indexer

import (
	"bytes"
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/ledger/eras"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/require"
)

func newRewardDeriver(t *testing.T) (*Deriver, *database.Database) {
	t.Helper()
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	db, err := dbtest.NewIndexerDatabase(t, consensus, dbtest.IndexerOptions{})
	require.NoError(t, err)
	d, err := NewDeriver(db, DeriveConfig{})
	require.NoError(t, err)
	return d, db
}

// creditedRound registers a credited round with one output per key.
func creditedRound(
	t *testing.T,
	d *Deriver,
	db *database.Database,
	epoch uint64,
	amount uint64,
	keys ...[]byte,
) {
	t.Helper()
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			var outputs []*models.RewardAccountOutput
			for _, key := range keys {
				outputs = append(outputs, &models.RewardAccountOutput{
					StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{8}, 28),
					RewardType: "member", Epoch: epoch,
					Amount: types.Uint64(amount), Spendable: true,
					BoundarySlot: 1_000 * epoch,
				})
			}
			if err := d.ldb.SaveRewardAccountOutputs(outputs, txn); err != nil {
				return err
			}
			return d.ldb.AddAppliedRewardCreditRound(models.RewardCreditRound{
				SnapshotEpoch: epoch, BoundarySlot: 1_000 * epoch,
			}, txn)
		},
	))
}

func rewardBalance(
	t *testing.T,
	d *Deriver,
	db *database.Database,
	key []byte,
) (stored, pending uint64) {
	t.Helper()
	txn := db.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	account, err := db.GetAccountByCredential(t.Context(), 0, key, false, txn)
	require.NoError(t, err)
	outputs, err := d.ldb.GetPendingRewardAccountOutputsForCredential(0, key, txn)
	require.NoError(t, err)
	for _, o := range outputs {
		pending += uint64(o.Amount)
	}
	return uint64(account.Reward), pending
}

// A credential a transaction withdraws from has its unfolded credits written
// to its account before the debit. Every other credential keeps them
// pending, and its balance, with them, is unchanged.
func TestDeriverFoldsOnlyTheCreditsOfWithdrawingCredentials(t *testing.T) {
	t.Parallel()
	d, db := newRewardDeriver(t)
	withdrawing := bytes.Repeat([]byte{0x51}, 28)
	other := bytes.Repeat([]byte{0x52}, 28)
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, key := range [][]byte{withdrawing, other} {
				if err := db.CreateAccount(t.Context(), txn, &models.Account{
					StakingKey: key, Active: true,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	))
	creditedRound(t, d, db, 5, 300, withdrawing, other)
	creditedRound(t, d, db, 6, 40, withdrawing, other)

	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x53}, 28), withdrawing,
	)
	require.NoError(t, err)
	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(bytes.Repeat([]byte{0x54}, 32)).WithIndex(0).Build()
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(address.String()).WithLovelace(1_000_000).Build()
	require.NoError(t, err)
	builder := mockledger.NewTransactionBuilder()
	builder.WithInputs(input)
	builder.WithOutputs(output)
	builder.WithWithdrawals(map[*lcommon.Address]uint64{&address: 340})
	tx, err := builder.Build()
	require.NoError(t, err)
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return d.FoldWithdrawalCredits(t.Context(), txn, tx)
		},
	))

	stored, pending := rewardBalance(t, d, db, withdrawing)
	require.Equal(t, uint64(340), stored)
	require.Zero(t, pending)
	stored, pending = rewardBalance(t, d, db, other)
	require.Zero(t, stored)
	require.Equal(t, uint64(340), pending)
}

// Compaction folds every credit of the rounds older than the newest two in one
// call, and never changes a balance. A writer batch can span most of an
// epoch, so a call that folded one round at a time fell behind the rounds the
// epochs credit.
func TestDeriverCompactsOldRewardRounds(t *testing.T) {
	t.Parallel()
	d, db := newRewardDeriver(t)
	key := bytes.Repeat([]byte{0x61}, 28)
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return db.CreateAccount(t.Context(), txn, &models.Account{
				StakingKey: key, Active: true,
			})
		},
	))
	for epoch := uint64(1); epoch <= 4; epoch++ {
		creditedRound(t, d, db, epoch, 10*epoch, key)
	}
	// The first call folds rounds 1 and 2; the second has nothing older than
	// the newest two left to fold.
	for call, want := range [][2]uint64{{30, 70}, {30, 70}} {
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return d.compactRewardCredits(t.Context(), txn)
			},
		))
		stored, pending := rewardBalance(t, d, db, key)
		require.Equal(t, want, [2]uint64{stored, pending}, "after call %d", call+1)
		require.Equal(t, uint64(100), stored+pending)
	}
	stored, pending := rewardBalance(t, d, db, key)
	require.Equal(t, uint64(30), stored, "rounds 1 and 2 are folded")
	require.Equal(t, uint64(70), pending, "the newest two rounds stay unfolded")
}

// The first fold of credits that name their round sets the journal watermark
// above the rounds the store holds. Rounds credited later fold without
// journal rows, and a rollback reverts their credits from the folded outputs.
func TestDeriverFoldsRoundsAfterTheWatermarkWithoutJournalRows(t *testing.T) {
	t.Parallel()
	d, db := newRewardDeriver(t)
	key := bytes.Repeat([]byte{0x62}, 28)
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return db.CreateAccount(t.Context(), txn, &models.Account{
				StakingKey: key, Active: true,
			})
		},
	))
	compact := func() {
		t.Helper()
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return d.compactRewardCredits(t.Context(), txn)
			},
		))
	}
	for epoch := uint64(1); epoch <= 3; epoch++ {
		creditedRound(t, d, db, epoch, 10*epoch, key)
	}
	compact() // folds round 1 and sets the watermark at epoch 4
	for epoch := uint64(4); epoch <= 6; epoch++ {
		creditedRound(t, d, db, epoch, 10*epoch, key)
	}
	compact() // folds rounds 2 and 3 through the journal, round 4 without it

	var slots []uint64
	txn := db.Transaction(t.Context(), false)
	require.NoError(t, d.adapter.EachRewardJournalRow(
		txn, func(row ledgerdb.RewardJournalRow) error {
			if !row.Withdrawal {
				slots = append(slots, row.Slot)
			}
			return nil
		},
	))
	txn.Release()
	require.ElementsMatch(t, []uint64{1_000, 2_000, 3_000}, slots,
		"only the rounds below the watermark are journaled")
	stored, pending := rewardBalance(t, d, db, key)
	require.Equal(t, [2]uint64{100, 110}, [2]uint64{stored, pending})

	// Round 4's credit has no journal row, and a rollback to before its
	// boundary still takes it back.
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return db.DeleteAccountRewardsAfterSlot(t.Context(), 3_999, txn)
		},
	))
	stored, _ = rewardBalance(t, d, db, key)
	require.Equal(t, uint64(60), stored)
}

// A batch whose blocks first pass the reward update window of their epoch
// computes the round the boundary applies as it indexes them, so the window is
// judged by the batch's own newest block rather than the previous batch's tip.
func TestWriterPrecomputesRewardsOnceABatchPassesTheWindow(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	store := newTestStore(t)
	require.NoError(t, store.Database().SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 86400, nil,
	))
	deriver, err := NewDeriver(store.Database(), DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	// One block ends the epoch's start window before the next batch begins;
	// the next is well past it and before the boundary.
	chain := newFakeChain(0, "a")
	first := mkBlock(0, nil, "a")
	first.Slot = 10
	second := mkBlock(1, first.Hash, "a")
	second.Slot = 70_000
	chain.canonical = []models.Block{first, second}
	chain.stored[string(first.Hash)] = first
	chain.stored[string(second.Hash)] = second

	w := NewWriter(store, chain, &syncRowIndexer{}, nil, 1).WithDeriver(deriver)
	require.NoError(t, w.CatchUp(t.Context()))
	require.True(t, deriver.precompute.valid,
		"no reward round was resolved for the epoch")
	require.Equal(t, uint64(0), deriver.precompute.epoch)
}

// A round larger than one claim is folded whole in one call: compaction keeps
// claiming until the round is empty, and leaves the newest two rounds alone.
func TestDeriverCompactsARoundLargerThanOneClaim(t *testing.T) {
	t.Parallel()
	d, db := newRewardDeriver(t)
	keys := make([][]byte, rewardCreditFoldChunk+1)
	for i := range keys {
		key := make([]byte, 28)
		key[0], key[1], key[2] = 0x71, byte(i>>8), byte(i)
		keys[i] = key
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, key := range keys {
				if err := db.CreateAccount(t.Context(), txn, &models.Account{
					StakingKey: key, Active: true,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	))
	creditedRound(t, d, db, 1, 10, keys...)
	for epoch := uint64(2); epoch <= 4; epoch++ {
		creditedRound(t, d, db, epoch, 10, keys[0])
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return d.compactRewardCredits(t.Context(), txn)
		},
	))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	due, err := d.ldb.HasUnfoldedRewardCreditsThroughEpoch(2, txn)
	require.NoError(t, err)
	require.False(t, due, "rounds 1 and 2 must be folded whole")
	recent, err := d.ldb.HasUnfoldedRewardCreditsThroughEpoch(4, txn)
	require.NoError(t, err)
	require.True(t, recent, "the newest two rounds stay unfolded")
	stored, pending := rewardBalance(t, d, db, keys[0])
	require.Equal(t, [2]uint64{20, 20}, [2]uint64{stored, pending})
	stored, pending = rewardBalance(t, d, db, keys[len(keys)-1])
	require.Equal(t, [2]uint64{10, 0}, [2]uint64{stored, pending})
}

// A batch that crosses the boundary first finishes the round's chunks, each
// in a transaction committed before the batch's own. The rollover
// transaction otherwise wrote every chunk the earlier batches left, and a
// SQLite WAL cannot be checkpointed past an open transaction.
func TestWriterCommitsPrecomputeChunksBeforeTheBoundaryBatch(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	store := newTestStore(t)
	require.NoError(t, store.Database().SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 86400, nil,
	))
	deriver, err := NewDeriver(store.Database(), DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	chain := newFakeChain(0, "a")
	prev := []byte(nil)
	for i, slot := range []uint64{10, 70_000, 86_410} {
		b := mkBlock(uint64(i), prev, "a")
		b.Slot = slot
		chain.canonical = append(chain.canonical, b)
		chain.stored[string(b.Hash)] = b
		prev = b.Hash
	}
	// The crossing batch fails, so only rows committed ahead of it remain.
	idx := &syncRowIndexer{failOnNumber: map[uint64]bool{2: true}}
	w := NewWriter(store, chain, idx, nil, 1).WithDeriver(deriver)
	var chunks int
	w.precomputeStep = func(_ context.Context, txn *database.Txn) (bool, error) {
		idx.mu.Lock()
		indexed := len(idx.indexed)
		idx.mu.Unlock()
		require.Equal(t, 2, indexed,
			"chunks run only ahead of the batch that crosses the boundary")
		chunks++
		key := "test_chunk_" + strconv.Itoa(chunks)
		if err := txn.DB().SetSyncState(key, "1", txn); err != nil {
			return false, err
		}
		return chunks < 3, nil
	}
	require.Error(t, w.CatchUp(t.Context()))
	require.Equal(t, 3, chunks)
	for i := 1; i <= 3; i++ {
		v, err := store.Database().GetSyncState(
			"test_chunk_"+strconv.Itoa(i), nil,
		)
		require.NoError(t, err)
		require.Equal(t, "1", v, "chunk %d was not committed", i)
	}
}

// A batch that passes the reward update window and then crosses the boundary
// judges the window by its own last block before the boundary, not by the
// previous batch's tip: the chunks run ahead of it only once the window is
// passed, so a stale tip leaves the whole round to the rollover transaction.
func TestWriterJudgesThePrecomputeWindowByTheBatchBeforeTheBoundary(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	store := newTestStore(t)
	require.NoError(t, store.Database().SetEpoch(
		0, 0, nil, nil, nil, nil, eras.ConwayEraDesc.Id, 1, 86400, nil,
	))
	deriver, err := NewDeriver(store.Database(), DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	chain := newFakeChain(0, "a")
	prev := []byte(nil)
	for i, slot := range []uint64{10, 70_000, 86_410} {
		b := mkBlock(uint64(i), prev, "a")
		b.Slot = slot
		chain.canonical = append(chain.canonical, b)
		chain.stored[string(b.Hash)] = b
		prev = b.Hash
	}
	// One batch holds every block, so the window is passed inside the batch
	// that crosses the boundary.
	w := NewWriter(store, chain, &syncRowIndexer{}, nil, 3).WithDeriver(deriver)
	var tips []uint64
	w.precomputeStep = func(_ context.Context, txn *database.Txn) (bool, error) {
		tip, err := deriver.ldb.GetTip(txn)
		if err != nil {
			return false, err
		}
		tips = append(tips, tip.Point.Slot)
		return false, nil
	}
	// The fake block that opens epoch 1 cannot be derived, so the crossing
	// batch fails after the chunks ran ahead of it.
	require.Error(t, w.CatchUp(t.Context()))
	require.Equal(t, []uint64{70_000}, tips,
		"the window was not judged by the last block before the boundary")
}

// countingLedger counts the pending-existence probes the real ledger DB
// answers.
type countingLedger struct {
	ledgerdb.LedgerDB
	probes atomic.Int32
}

func (c *countingLedger) HasPendingRewardCreditRounds(
	txn ledgerdb.Txn,
) (bool, error) {
	c.probes.Add(1)
	return c.LedgerDB.HasPendingRewardCreditRounds(txn)
}

func newCountingDeriver(t *testing.T) (*Deriver, *database.Database, *countingLedger) {
	t.Helper()
	d, db := newRewardDeriver(t)
	counter := &countingLedger{LedgerDB: d.ldb}
	d.ldb = counter
	return d, db, counter
}

func createRewardAccounts(
	t *testing.T, db *database.Database, keys ...[]byte,
) {
	t.Helper()
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, key := range keys {
				if err := db.CreateAccount(t.Context(), txn, &models.Account{
					StakingKey: key, Active: true,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	))
}

func withdrawalTx(
	t *testing.T, seed byte, key []byte, amount uint64,
) lcommon.Transaction {
	t.Helper()
	address, err := lcommon.NewAddressFromParts(
		lcommon.AddressTypeKeyKey, lcommon.AddressNetworkTestnet,
		bytes.Repeat([]byte{0x53}, 28), key,
	)
	require.NoError(t, err)
	input, err := mockledger.NewTransactionInputBuilder().
		WithTxId(bytes.Repeat([]byte{seed}, 32)).WithIndex(0).Build()
	require.NoError(t, err)
	output, err := mockledger.NewTransactionOutputBuilder().
		WithAddress(address.String()).WithLovelace(1_000_000).Build()
	require.NoError(t, err)
	builder := mockledger.NewTransactionBuilder()
	builder.WithInputs(input)
	builder.WithOutputs(output)
	builder.WithWithdrawals(map[*lcommon.Address]uint64{&address: amount})
	tx, err := builder.Build()
	require.NoError(t, err)
	return tx
}

// One write transaction probes for pending credits once while the answer is
// true, whatever the number of withdrawing transactions, and the folded
// balances match what a probe per transaction produces. A credential with
// nothing pending, and a pending set that empties mid-batch, change neither.
func TestDeriverProbesPendingCreditsOncePerWriteTransaction(t *testing.T) {
	t.Parallel()
	d, db, counter := newCountingDeriver(t)
	a := bytes.Repeat([]byte{0x61}, 28)
	b := bytes.Repeat([]byte{0x62}, 28)
	none := bytes.Repeat([]byte{0x63}, 28)
	createRewardAccounts(t, db, a, b, none)
	creditedRound(t, d, db, 5, 300, a, b)
	creditedRound(t, d, db, 6, 40, a, b)

	txs := []lcommon.Transaction{
		withdrawalTx(t, 0x71, a, 340),
		withdrawalTx(t, 0x72, none, 0),
		withdrawalTx(t, 0x73, a, 0),
		// b is the last credential with pending credits: the pending set
		// is empty after this one, and later transactions still skip it.
		withdrawalTx(t, 0x74, b, 340),
		withdrawalTx(t, 0x75, a, 0),
		withdrawalTx(t, 0x76, none, 0),
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, tx := range txs {
				if err := d.FoldWithdrawalCredits(
					t.Context(), txn, tx,
				); err != nil {
					return err
				}
			}
			return nil
		},
	))
	require.Equal(t, int32(1), counter.probes.Load(),
		"pending-credit probes in one write transaction")
	for _, key := range [][]byte{a, b} {
		stored, pending := rewardBalance(t, d, db, key)
		require.Equal(t, uint64(340), stored)
		require.Zero(t, pending)
	}
	stored, pending := rewardBalance(t, d, db, none)
	require.Zero(t, stored)
	require.Zero(t, pending)
}

// The remembered answer ends with its transaction: a new transaction probes
// again, a rolled-back one leaves nothing behind, and a first answer of false
// is never remembered, so a round credited afterwards is folded.
func TestDeriverPendingCreditsAnswerDoesNotOutliveTransaction(t *testing.T) {
	t.Parallel()
	d, db, counter := newCountingDeriver(t)
	a := bytes.Repeat([]byte{0x64}, 28)
	createRewardAccounts(t, db, a)
	fold := func(seed byte, fail bool) {
		t.Helper()
		err := db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				if err := d.FoldWithdrawalCredits(
					t.Context(), txn, withdrawalTx(t, seed, a, 0),
				); err != nil {
					return err
				}
				if fail {
					return context.Canceled
				}
				return nil
			},
		)
		if fail {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.NoError(t, err)
		}
	}

	// Nothing credited: false, probed again by every withdrawal.
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			for _, seed := range []byte{0x81, 0x82} {
				if err := d.FoldWithdrawalCredits(
					t.Context(), txn, withdrawalTx(t, seed, a, 0),
				); err != nil {
					return err
				}
			}
			return nil
		},
	))
	require.Equal(t, int32(2), counter.probes.Load())

	// A round credited inside a transaction that last answered false is
	// folded by the next withdrawal in that same transaction.
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			if err := d.FoldWithdrawalCredits(
				t.Context(), txn, withdrawalTx(t, 0x83, a, 0),
			); err != nil {
				return err
			}
			if err := d.ldb.SaveRewardAccountOutputs(
				[]*models.RewardAccountOutput{{
					StakingKey: a, PoolKeyHash: bytes.Repeat([]byte{8}, 28),
					RewardType: "member", Epoch: 5, Amount: 70,
					Spendable: true, BoundarySlot: 5_000,
				}}, txn,
			); err != nil {
				return err
			}
			if err := d.ldb.AddAppliedRewardCreditRound(
				models.RewardCreditRound{
					SnapshotEpoch: 5, BoundarySlot: 5_000,
				}, txn,
			); err != nil {
				return err
			}
			return d.FoldWithdrawalCredits(
				t.Context(), txn, withdrawalTx(t, 0x84, a, 70),
			)
		},
	))
	stored, pending := rewardBalance(t, d, db, a)
	require.Equal(t, uint64(70), stored)
	require.Zero(t, pending)

	// A true answer is probed afresh by each new transaction, including one
	// that follows a rolled-back transaction.
	creditedRound(t, d, db, 6, 40, a)
	before := counter.probes.Load()
	requireCleared := func(msg string) {
		d.pendingMu.Lock()
		defer d.pendingMu.Unlock()
		require.Nil(t, d.pendingTxn, msg)
	}
	fold(0x85, true)
	requireCleared("a rolled-back transaction's answer is cleared")
	fold(0x86, false)
	requireCleared("a committed transaction's answer is cleared")
	fold(0x87, false)
	require.Equal(t, before+3, counter.probes.Load(),
		"one probe per write transaction")
}
