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

package node

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	"github.com/blinklabs-io/dingo/ledger"
	"github.com/stretchr/testify/require"
)

// creditedRound is the reward round of snapshot epoch 1, applied at slot
// 345600; the fixture chain reaches it before the points the tests stop at.
const (
	creditedRoundEpoch = 1
	creditedRoundSlot  = 345600
	// creditAccounts is more than the 1000 credits one claim reads.
	creditAccounts = 1_037
	creditAmount   = 3
)

func creditKey(i int) []byte {
	key := make([]byte, 28)
	binary.BigEndian.PutUint32(key, uint32(i)+1)
	return key
}

// stageSpendableRound gives the round of snapshot epoch 1 spendable, unfolded
// reward outputs for n new accounts, as a round the ledger registered and has
// not folded. The fixture chain's own outputs are all unspendable.
func stageSpendableRound(
	ctx context.Context,
	idx *database.Database,
	txn *database.Txn,
	n int,
) error {
	outputs := make([]*models.RewardAccountOutput, 0, n)
	for i := range n {
		key := creditKey(i)
		if err := idx.CreateAccount(ctx, txn, &models.Account{
			StakingKey: key, Active: true,
		}); err != nil {
			return err
		}
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{8}, 28),
			RewardType: "member", Epoch: creditedRoundEpoch,
			Amount: creditAmount, Spendable: true,
			BoundarySlot: creditedRoundSlot,
		})
	}
	return dbadapter.New(idx).SaveRewardAccountOutputs(outputs, txn)
}

// stageOnIndex stages a spendable round inside the first batch's transaction,
// after the writer began it and before any block of it is indexed, so only the
// boundary the batch crosses can credit it.
type stageOnIndex struct {
	*Backfill
	idx  *database.Database
	done bool
}

func (s *stageOnIndex) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	if !s.done {
		s.done = true
		if err := stageSpendableRound(ctx, s.idx, txn, creditAccounts); err != nil {
			return err
		}
	}
	return s.Backfill.IndexBlocks(ctx, txn, batch, blocks)
}

// rewardsOf totals the accounts' reward balances: the stored balance with the
// credits of the rounds that are not folded, which is what a reader sees.
func rewardsOf(
	t *testing.T,
	idx *database.Database,
	n int,
) (total uint64, credited int) {
	t.Helper()
	txn := idx.Transaction(context.Background(), false)
	defer txn.Release()
	for i := range n {
		account, err := idx.GetAccountByCredential(
			context.Background(), 0, creditKey(i), true, txn,
		)
		require.NoError(t, err)
		pending, err := ledger.PendingRewardCreditIn(idx, txn, 0, creditKey(i))
		require.NoError(t, err)
		balance := uint64(account.Reward) + pending
		total += balance
		if balance == uint64(creditAmount) {
			credited++
		}
	}
	return total, credited
}

func unfoldedSpendable(t *testing.T, raw *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, raw.QueryRow(
		`SELECT COUNT(*) FROM reward_account_output
		 WHERE spendable = TRUE AND guarded = FALSE AND folded = FALSE`,
	).Scan(&n))
	return n
}

// A boundary registers the rounds pending when it is crossed without writing
// their credits to the accounts: every credit, past the first claim's chunk, is
// in its account's balance as an unfolded credit. A rollback past the round
// removes the credits again.
func TestDerivedBoundaryCreditsAndRollbackRevertsThem(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)

	// Stop inside the epoch before the boundary at slot 432000.
	before := pointAt(t, src, tip.Point.Slot, 8, 10)
	store, bf, d := deriveParts(t, idx)
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: before}, bf, bf, d, 700,
	).CatchUp(ctx))
	require.Less(t, before.Slot, uint64(432000))

	// One batch holds every remaining block, so the credit that reaches the
	// staged round is the boundary's and not a later batch's.
	staging := &stageOnIndex{Backfill: bf, idx: idx}
	w := deriveWriterOver(store, src, staging, bf, d, 100_000)
	require.NoError(t, w.CatchUp(ctx))
	require.True(t, staging.done)
	total, credited := rewardsOf(t, idx, creditAccounts)
	require.Equal(t, creditAccounts, credited,
		"every staged credit, past the first claim's chunk, reaches its account")
	require.Equal(t, uint64(creditAccounts*creditAmount), total)
	require.Equal(t, creditAccounts, unfoldedSpendable(t, raw),
		"the boundary leaves the credits to whoever reads or withdraws them")

	// Roll back past the round's boundary: its credits leave the accounts.
	rolledTo := pointAt(t, src, tip.Point.Slot, 3, 10)
	require.Less(t, rolledTo.Slot, uint64(creditedRoundSlot))
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: rolledTo}, bf, bf, d, 700,
	).CatchUp(ctx))
	total, credited = rewardsOf(t, idx, creditAccounts)
	require.Zero(t, total, "a rollback must remove the credits it passed")
	require.Zero(t, credited)
}

// A database whose boundary an earlier build derived holds a round no one
// folded. Its credits are in the balances readers see with no boundary
// needed, and stay unfolded until a withdrawal or compaction writes them.
func TestWriterKeepsRoundsAnEarlierBuildLeftPendingInBalances(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	src := indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)

	first := pointAt(t, src, tip.Point.Slot, 8, 10)
	second := pointAt(t, src, tip.Point.Slot, 9, 10)
	require.Greater(t, second.Slot, first.Slot)
	require.Less(t, second.Slot, uint64(432000), "no boundary is crossed")
	store, bf, d := deriveParts(t, idx)
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: first}, bf, bf, d, 700,
	).CatchUp(ctx))

	require.NoError(t, idx.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			return stageSpendableRound(ctx, idx, txn, 3)
		},
	))
	require.Equal(t, 3, unfoldedSpendable(t, raw))
	_, credited := rewardsOf(t, idx, 3)
	require.Equal(t, 3, credited, "the round's credits count before any fold")

	// A writer built from the database alone, as after a restart.
	store, bf, d = deriveParts(t, idx)
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: second}, bf, bf, d, 700,
	).CatchUp(ctx))
	_, credited = rewardsOf(t, idx, 3)
	require.Equal(t, 3, credited)
	require.Equal(t, 3, unfoldedSpendable(t, raw))
}

// The block_nonce rows the tip once came from exist only while the indexer
// computes nonces. Without them every reward round is still derived.
func TestDerivedRewardsDoNotNeedBlockNonces(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	store, bf, d := deriveParts(t, idx)
	bf.DisableNonceComputation()
	// One batch holds every block: the stored tip is that of no batch yet,
	// so only the blocks indexed in the batch can be the tip at a boundary.
	w := deriveWriterOver(
		store, indexer.NewDatabaseSource(consensus), bf, bf, d, 100_000,
	)
	require.NoError(t, w.CatchUp(ctx))

	var nonces int
	require.NoError(t, raw.QueryRow(`SELECT COUNT(*) FROM block_nonce`).Scan(&nonces))
	require.Zero(t, nonces, "the run must have computed no nonces")
	got := factDump(t, idx, raw)
	want := readGolden(t)
	for _, table := range []string{
		"reward_credit_round", "reward_account_output", "reward_pool_output",
		"reward_ada_pots", "account_reward_delta",
	} {
		require.Equal(t, want[table], got[table], table)
	}
}
