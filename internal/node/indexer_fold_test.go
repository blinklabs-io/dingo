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
	"context"
	"fmt"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/indexer"
	"github.com/stretchr/testify/require"
)

// preparedWithdrawal prepares batches within budget bytes of decoded blocks
// and adds cred to the withdrawals the batch reports for the block numbered
// at. No block of the fixture chain withdraws from cred, so its credits are
// folded only if the writer folds the credentials the batch prepared.
type preparedWithdrawal struct {
	*Backfill
	idx    *database.Database
	budget int
	cred   models.StakeCredentialRef
	at     uint64
	runs   int
	// reward is cred's stored balance when the run holding block at was
	// indexed, or -1 when no run held it.
	reward int64
}

type preparedWithdrawalBatch struct {
	*blockDecoder
	p *preparedWithdrawal
}

func (p *preparedWithdrawal) Prepare(
	ctx context.Context,
	blocks []models.Block,
) indexer.PreparedBlocks {
	return &preparedWithdrawalBatch{
		blockDecoder: p.decodeBlocks(ctx, blocks, p.budget), p: p,
	}
}

func (b *preparedWithdrawalBatch) WithdrawalsAhead(
	ctx context.Context,
	limit int,
) (int, []models.StakeCredentialRef, error) {
	n, creds, err := b.blockDecoder.WithdrawalsAhead(ctx, limit)
	if err != nil {
		return n, creds, err
	}
	for _, blk := range b.blocks[b.next : b.next+n] {
		if blk.Number == b.p.at {
			creds = append(creds, b.p.cred)
		}
	}
	return n, creds, nil
}

func (p *preparedWithdrawal) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch indexer.PreparedBlocks,
	blocks []models.Block,
) error {
	p.runs++
	for _, blk := range blocks {
		if blk.Number != p.at {
			continue
		}
		account, err := p.idx.GetAccountByCredential(
			ctx, p.cred.Tag, p.cred.Key, true, txn,
		)
		if err != nil {
			return err
		}
		p.reward = int64(account.Reward)
	}
	inner, ok := batch.(*preparedWithdrawalBatch)
	if !ok {
		return fmt.Errorf("batch of type %T", batch)
	}
	return p.Backfill.IndexBlocks(ctx, txn, inner.blockDecoder, blocks)
}

// foldFixture indexes the chain to one point, stages a spendable round of
// three unfolded credits, and returns the blocks up to a later point of the
// same epoch, so a writer indexing them crosses no boundary.
func foldFixture(t *testing.T) (
	idx *database.Database,
	store *indexerdb.Store,
	bf *Backfill,
	d *indexer.Deriver,
	src indexer.ChainSource,
	limit models.Block,
	blocks []models.Block,
	unfolded func() int,
) {
	t.Helper()
	ctx := context.Background()
	consensus := chainStoreTemplate.openEquivalence(t)
	idx, raw := newEquivalenceIndexer(t, consensus)
	src = indexer.NewDatabaseSource(consensus)
	tip, err := consensus.GetTip(nil)
	require.NoError(t, err)
	first := pointAt(t, src, tip.Point.Slot, 8, 10)
	limit = pointAt(t, src, tip.Point.Slot, 9, 10)
	require.Less(t, limit.Slot, uint64(432000), "no boundary is crossed")
	store, bf, d = deriveParts(t, idx)
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: first}, bf, bf, d, 700,
	).CatchUp(ctx))
	require.NoError(t, idx.Transaction(ctx, true).Do(
		func(txn *database.Txn) error {
			return stageSpendableRound(ctx, idx, txn, 3)
		},
	))
	blocks, err = src.BlocksAfter(ctx, indexerdb.Tip{
		Slot: first.Slot, BlockNumber: first.Number, Hash: first.Hash,
	}, limit.Slot, 100_000)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(blocks), 4)
	return idx, store, bf, d, src, limit, blocks,
		func() int { return unfoldedSpendable(t, raw) }
}

// The writer folds the credits of the credentials the prepared batch names
// for a run, before the run is indexed; it does not decode the blocks again
// to find them.
func TestWriterFoldsTheWithdrawalsTheBatchPrepared(t *testing.T) {
	t.Parallel()
	idx, store, bf, d, src, limit, blocks, unfolded := foldFixture(t)
	probe := &preparedWithdrawal{
		Backfill: bf, idx: idx, budget: defaultDecodeBytes,
		cred:   models.NewStakeCredentialRef(0, creditKey(1)),
		at:     blocks[len(blocks)/2].Number,
		reward: -1,
	}
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: limit},
		probe, bf, d, 100_000,
	).CatchUp(context.Background()))
	require.Equal(t, int64(creditAmount), probe.reward,
		"the prepared withdrawal's credits must be on the account "+
			"before its block is indexed")
	require.Equal(t, 2, unfolded(), "only the withdrawn credits are folded")
	_, credited := rewardsOf(t, idx, 3)
	require.Equal(t, 3, credited, "folding changes no balance a reader sees")
}

// A run ends where the decode budget holds the next block back until the
// writer takes one, so an epoch's blocks larger than the budget are indexed
// in several runs without deadlock, and each run's withdrawals are folded
// before that run, not only the first's.
func TestWriterFoldsEachRunOfABatchOverTheDecodeBudget(t *testing.T) {
	t.Parallel()
	idx, store, bf, d, src, limit, blocks, unfolded := foldFixture(t)
	probe := &preparedWithdrawal{
		// No two blocks fit, so every run is one block.
		Backfill: bf, idx: idx, budget: 1,
		cred:   models.NewStakeCredentialRef(0, creditKey(2)),
		at:     blocks[len(blocks)-2].Number,
		reward: -1,
	}
	require.NoError(t, deriveWriterOver(
		store, &truncatedSource{ChainSource: src, limit: limit},
		probe, bf, d, 100_000,
	).CatchUp(context.Background()))
	require.Equal(t, int64(creditAmount), probe.reward,
		"a later run's withdrawal credits must be on the account "+
			"before its block is indexed")
	require.Equal(t, len(blocks), probe.runs,
		"each block over the budget is a run of its own")
	require.Equal(t, 2, unfolded(), "only the withdrawn credits are folded")
	_, credited := rewardsOf(t, idx, 3)
	require.Equal(t, 3, credited, "folding changes no balance a reader sees")
}
