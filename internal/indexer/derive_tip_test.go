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
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/ledger/eras"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// The writer stores the tip once per batch, after every block of the batch is
// indexed. A boundary crossed inside the batch must still see the blocks
// indexed before it as the tip, as the ledger's rollover does, or the reward
// update of the epoch it closes is judged against a tip from an earlier batch.
// The newest indexed block is known to the writer whether or not the indexer
// computed block nonces.
func TestDeriverRewardUpdateSeesBlocksIndexedInTheBatch(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	indexerDB, err := dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	deriver, err := NewDeriver(indexerDB, DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	// Preview's epoch is 86400 slots; the reward update starts after 4k/f
	// slots. The previous batch ended before that, this batch indexed blocks
	// after it.
	const lateSlot = 70000
	require.NoError(t, indexerDB.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return indexerDB.SetTip(ochainsync.Tip{
				Point:       ocommon.Point{Slot: 10, Hash: []byte{1}},
				BlockNumber: 1,
			}, txn)
		},
	))
	generated, err := testfixtures.GenerateConwayChainAt(2, lateSlot, 2)
	require.NoError(t, err)
	// No block_nonce row exists: the tip must not depend on nonce rows,
	// which the indexer writes only while it computes nonces.
	last := generated[len(generated)-1]
	deriver.Indexed(models.Block{
		Slot: last.SlotNumber(), Hash: last.Hash().Bytes(),
		Number: last.BlockNumber(),
	})

	txn := indexerDB.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	apply, err := deriver.engine.ShouldApplyStakeRewardUpdate(txn, models.Epoch{
		EpochId:       0,
		StartSlot:     0,
		LengthInSlots: 86400,
		EraId:         eras.ConwayEraDesc.Id,
	})
	require.NoError(t, err)
	require.True(t, apply, "reward update skipped for an epoch with blocks past its start window")
}

// A round the epoch engine registers as pending is not on any account until
// it is folded; the IndexerDB has no later reader that folds it, and a
// withdrawal is checked against the stored balance.
func TestDeriverCreditsPendingRewardRoundsToAccounts(t *testing.T) {
	t.Parallel()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	indexerDB, err := dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	deriver, err := NewDeriver(indexerDB, DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)

	key := bytes.Repeat([]byte{7}, 28)
	round := models.RewardCreditRound{SnapshotEpoch: 9, BoundarySlot: 1036800}
	ldb := deriver.ldb
	err = indexerDB.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			if err := indexerDB.CreateAccount(t.Context(), txn, &models.Account{
				StakingKey: key, Active: true,
			}); err != nil {
				return err
			}
			if err := ldb.AddAppliedRewardCreditRound(round, txn); err != nil {
				return err
			}
			if err := ldb.SaveRewardAccountOutputs(
				[]*models.RewardAccountOutput{{
					StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{8}, 28),
					RewardType: "member", Epoch: 9,
					Amount: 360, Spendable: true, BoundarySlot: 1036800,
				}}, txn,
			); err != nil {
				return err
			}
			return deriver.creditRewardRounds(t.Context(), txn)
		},
	)
	require.NoError(t, err)

	txn := indexerDB.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	account, err := indexerDB.GetAccountByCredential(
		t.Context(), 0, key, false, txn,
	)
	require.NoError(t, err)
	require.Equal(t, types.Uint64(360), account.Reward)
}
