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

package epochengine

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// listedRecheckHost names the credentials the rollbacks since the round
// began undid.
type listedRecheckHost struct {
	batchRecheckHost
	listed []models.StakeCredentialRef
}

func (h listedRecheckHost) RewardRolledBackCredentials(
	ledgerdb.Txn,
	uint64,
) ([]models.StakeCredentialRef, bool, error) {
	return h.listed, true, nil
}

// When the host lists the credentials a rollback undid, the recheck covers
// those and does not read the round's outputs page by page. A listed
// credential whose registration was restored becomes spendable, one whose
// registration was undone becomes unspendable, and a listed credential whose
// registration did not change keeps its output as it was.
func TestRecheckAfterARollbackReadsOnlyTheListedCredentials(t *testing.T) {
	t.Parallel()
	const (
		epoch  = uint64(7)
		total  = 50
		amount = uint64(3)
	)
	keyOf := func(i int) []byte {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key, uint64(i))
		return key
	}
	poolKey := make([]byte, 28)
	poolKey[0] = 0x01
	// 3 was unregistered when the round read it and a rollback restored it;
	// 17 was registered and a rollback undid the registration; 30 is listed
	// but still registered; 40 is unlisted and stale, which only a full
	// pass would find.
	restored, undone, unchanged, unlistedStale := 3, 17, 30, 40
	spendableAtRound := map[int]bool{undone: true, unchanged: true}
	registered := map[int]bool{restored: true, unchanged: true}

	db, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	idx, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	base := dbadapter.New(idx)
	ldb := &batchRecheckDB{LedgerDB: base}
	eng := New(
		Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
		listedRecheckHost{
			batchRecheckHost: batchRecheckHost{ldb: ldb},
			listed: []models.StakeCredentialRef{
				models.NewStakeCredentialRef(0, keyOf(restored)),
				models.NewStakeCredentialRef(0, keyOf(undone)),
				models.NewStakeCredentialRef(0, keyOf(unchanged)),
			},
		},
	)

	var effective, unspendable uint64
	outputs := make([]*models.RewardAccountOutput, 0, total)
	for i := range total {
		spendable := spendableAtRound[i]
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:   keyOf(i),
			PoolKeyHash:  poolKey,
			RewardType:   "member",
			Epoch:        epoch,
			Amount:       types.Uint64(amount),
			CapturedSlot: 10,
			BoundarySlot: 20,
			Spendable:    spendable,
		})
		if spendable {
			effective += amount
		} else {
			unspendable += amount
		}
		if registered[i] || i == unlistedStale {
			require.NoError(t, idx.Metadata().ImportAccount(
				&models.Account{StakingKey: keyOf(i), Active: true}, nil,
			))
		}
	}
	pool := &models.RewardPoolOutput{
		PoolKeyHash: poolKey,
		Epoch:       epoch,
		Unspendable: types.Uint64(unspendable),
	}
	round := &StakeRewardPrecomputeRound{
		Epochs: StakeRewardEpochs{Snapshot: epoch},
		Pots:   &models.RewardAdaPots{CapturedSlot: 10},
	}

	txn := ldb.Begin(context.Background(), true)
	require.NoError(t, ldb.Run(txn, func(txn ledgerdb.Txn) error {
		if err := ldb.SaveRewardAccountOutputs(outputs, txn); err != nil {
			return err
		}
		if err := ldb.SaveRewardPoolOutputs(
			[]*models.RewardPoolOutput{pool}, txn,
		); err != nil {
			return err
		}
		var err error
		effective, unspendable, err = eng.recheckRoundEligibility(
			context.Background(), txn, round, 0, 20,
			[]*models.RewardPoolOutput{pool}, effective, unspendable,
		)
		return err
	}))

	require.Zero(
		t, ldb.pageReads.Load(),
		"the recheck paged through the round's outputs although the "+
			"rollbacks' credentials were listed",
	)
	require.Zero(t, ldb.wholeEpochReads.Load())
	// 3 and 30 are spendable, 17 no longer is, and 40 was not listed.
	require.Equal(t, 2*amount, effective)
	require.Equal(t, uint64(total-2)*amount, unspendable)
	got, err := base.GetRewardAccountOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, got, total)
	for _, o := range got {
		i := int(binary.BigEndian.Uint64(o.StakingKey))
		want := i == restored || i == unchanged
		require.Equal(t, want, o.Spendable, "credential %d", i)
	}
	pools, err := base.GetRewardPoolOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, unspendable, uint64(pools[0].Unspendable))
}
