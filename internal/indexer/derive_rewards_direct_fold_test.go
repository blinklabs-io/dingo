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
	"slices"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/stretchr/testify/require"
)

func unfoldedRewardEpochs(t *testing.T, d *Deriver, db *database.Database) []uint64 {
	t.Helper()
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	seen := map[uint64]struct{}{}
	var epochs []uint64
	require.NoError(t, d.ldb.IterateUnfoldedRewardAccountOutputs(txn,
		func(o *models.RewardAccountOutput) error {
			if _, ok := seen[o.Epoch]; !ok {
				seen[o.Epoch] = struct{}{}
				epochs = append(epochs, o.Epoch)
			}
			return nil
		},
	))
	slices.Sort(epochs)
	return epochs
}

// A round the boundary credits straight to the accounts records no round, so
// the folding of recorded rounds never reaches its outputs, and every read
// that collects the epochs holding unfolded credits visits them for the rest
// of the chain. Compaction folds them without changing a balance, and leaves
// the round precomputed for the next boundary alone.
func TestDeriverCompactionFoldsRoundsCreditedDirectly(t *testing.T) {
	t.Parallel()
	d, db := newRewardDeriver(t)
	key := bytes.Repeat([]byte{0x81}, 28)
	saveOutputs := func(epoch, amount uint64) {
		require.NoError(t, db.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return d.ldb.SaveRewardAccountOutputs(
					[]*models.RewardAccountOutput{{
						StakingKey: key, PoolKeyHash: bytes.Repeat([]byte{8}, 28),
						RewardType: "member", Epoch: epoch,
						Amount: types.Uint64(amount), Spendable: true,
						BoundarySlot: 1_000 * epoch,
					}}, txn,
				)
			},
		))
	}
	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return db.CreateAccount(t.Context(), txn, &models.Account{
				StakingKey: key, Active: true, Reward: 10,
			})
		},
	))
	saveOutputs(1, 10)
	creditedRound(t, d, db, 2, 20, key)
	creditedRound(t, d, db, 3, 30, key)
	saveOutputs(4, 40)
	require.Equal(t, []uint64{1, 2, 3, 4}, unfoldedRewardEpochs(t, d, db))

	require.NoError(t, db.Transaction(t.Context(), true).Do(
		func(txn *database.Txn) error {
			return d.compactRewardCredits(t.Context(), txn)
		},
	))
	require.Equal(t, []uint64{2, 3, 4}, unfoldedRewardEpochs(t, d, db))
	txn := db.Transaction(t.Context(), false)
	defer txn.Release()
	kept, err := d.ldb.GetRewardAccountOutputs(1, txn)
	require.NoError(t, err)
	require.Len(t, kept, 1, "folding keeps the direct round's output")
	stored, pending := rewardBalance(t, d, db, key)
	require.Equal(t, [2]uint64{10, 50}, [2]uint64{stored, pending})
}
