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
	"sync/atomic"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// batchRecheckHost serves the recheck's reads from a LedgerDB and reports a
// rollback counter that differs from the cursor's.
type batchRecheckHost struct {
	Host
	ldb ledgerdb.LedgerDB
}

func (h batchRecheckHost) LedgerDB() ledgerdb.LedgerDB { return h.ldb }

func (h batchRecheckHost) RewardRollbackSeq(ledgerdb.Txn) (uint64, error) {
	return 1, nil
}

func (batchRecheckHost) RewardRollbackStaged(ledgerdb.Txn) bool {
	return false
}

// RewardRolledBackCredentials lists nothing: the host cannot name the
// credentials a rollback undid, so the recheck covers every output.
func (batchRecheckHost) RewardRolledBackCredentials(
	ledgerdb.Txn,
	uint64,
) ([]models.StakeCredentialRef, bool, error) {
	return nil, false, nil
}

// batchRecheckDB records how much of the round's outputs and of the account
// table each read returns.
type batchRecheckDB struct {
	ledgerdb.LedgerDB
	wholeEpochReads atomic.Int64
	pageReads       atomic.Int64
	largestPage     atomic.Int64
	largestAccounts atomic.Int64
	// pageExtra lengthens every output page past the limit asked for.
	pageExtra int
}

func (d *batchRecheckDB) GetRewardAccountOutputs(
	epoch uint64,
	txn ledgerdb.Txn,
) ([]*models.RewardAccountOutput, error) {
	d.wholeEpochReads.Add(1)
	return d.LedgerDB.GetRewardAccountOutputs(epoch, txn)
}

func (d *batchRecheckDB) GetRewardAccountOutputsAfter(
	epoch uint64,
	after *models.RewardAccountOutput,
	limit int,
	txn ledgerdb.Txn,
) ([]*models.RewardAccountOutput, error) {
	rows, err := d.LedgerDB.GetRewardAccountOutputsAfter(
		epoch, after, limit+d.pageExtra, txn,
	)
	d.pageReads.Add(1)
	if n := int64(len(rows)); n > d.largestPage.Load() {
		d.largestPage.Store(n)
	}
	return rows, err
}

func (d *batchRecheckDB) GetAccountsByCredential(
	ctx context.Context,
	refs []models.StakeCredentialRef,
	includeInactive bool,
	txn ledgerdb.Txn,
) (map[string]*models.Account, error) {
	if n := int64(len(refs)); n > d.largestAccounts.Load() {
		d.largestAccounts.Store(n)
	}
	return d.LedgerDB.GetAccountsByCredential(ctx, refs, includeInactive, txn)
}

// After a rollback the recheck covers every credential with an output, and
// reads the outputs and the accounts a batch at a time, never the round's
// whole set of either. The results are the same as a read of all of them:
// each credential whose registration a rollback restored, wherever it falls
// among the batches, is made spendable, and no other output changes.
func TestRecheckAfterARollbackReadsInBatches(t *testing.T) {
	t.Parallel()
	requireRecheckInBatches(t, 0)
}

// A page of outputs can be longer than a batch, as the live set's is when
// the transaction staged outputs past its stored ones. The recheck still
// reads the accounts a batch at a time.
func TestRecheckAfterARollbackSplitsALongPage(t *testing.T) {
	t.Parallel()
	requireRecheckInBatches(t, rewardRecheckBatch+5)
}

func requireRecheckInBatches(t *testing.T, pageExtra int) {
	t.Helper()
	const epoch = uint64(7)
	total := 2*rewardRecheckBatch + 37
	restored := map[int]bool{
		0: true, rewardRecheckBatch - 1: true, rewardRecheckBatch: true,
		rewardRecheckBatch + 1: true, 2*rewardRecheckBatch - 1: true,
		2 * rewardRecheckBatch: true, total - 1: true,
	}
	keyOf := func(i int) []byte {
		key := make([]byte, 28)
		binary.BigEndian.PutUint64(key, uint64(i))
		return key
	}
	poolKey := make([]byte, 28)
	poolKey[0] = 0x01

	db, err := dbtest.NewDatabase(t, &database.Config{})
	require.NoError(t, err)
	t.Cleanup(func() { dbtest.CloseDatabase(db) }) //nolint:errcheck
	idx, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	base := dbadapter.New(idx)
	ldb := &batchRecheckDB{LedgerDB: base, pageExtra: pageExtra}
	eng := New(
		Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
		batchRecheckHost{ldb: ldb},
	)

	// Every output was read as not spendable by its chunk; a rollback has
	// restored the registration of the credentials in restored.
	outputs := make([]*models.RewardAccountOutput, 0, total)
	for i := range total {
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:   keyOf(i),
			PoolKeyHash:  poolKey,
			RewardType:   "member",
			Epoch:        epoch,
			Amount:       types.Uint64(3),
			CapturedSlot: 10,
			BoundarySlot: 20,
		})
		if restored[i] {
			require.NoError(t, idx.Metadata().ImportAccount(
				&models.Account{StakingKey: keyOf(i), Active: true}, nil,
			))
		}
	}
	pool := &models.RewardPoolOutput{
		PoolKeyHash: poolKey,
		Epoch:       epoch,
		Unspendable: types.Uint64(3 * uint64(total)),
	}
	round := &StakeRewardPrecomputeRound{
		Epochs: StakeRewardEpochs{Snapshot: epoch},
		Pots:   &models.RewardAdaPots{CapturedSlot: 10},
	}

	var effective, unspendable uint64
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
			[]*models.RewardPoolOutput{pool}, 0, 3*uint64(total),
		)
		return err
	}))

	require.Zero(
		t, ldb.wholeEpochReads.Load(),
		"the recheck read every output of the round at once",
	)
	require.LessOrEqual(
		t, ldb.largestPage.Load(), int64(rewardRecheckBatch+pageExtra),
		"an output read returned more than one batch",
	)
	require.GreaterOrEqual(
		t, ldb.pageReads.Load(), int64(3),
		"the outputs were not read in batches",
	)
	require.LessOrEqual(
		t, ldb.largestAccounts.Load(), int64(rewardRecheckBatch),
		"an account read covered more than one batch",
	)
	require.Equal(t, 3*uint64(len(restored)), effective)
	require.Equal(t, 3*uint64(total-len(restored)), unspendable)

	got, err := base.GetRewardAccountOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, got, total)
	spendable := 0
	for _, o := range got {
		i := int(binary.BigEndian.Uint64(o.StakingKey))
		require.Equal(t, restored[i], o.Spendable, "credential %d", i)
		if o.Spendable {
			spendable++
		}
	}
	require.Len(t, restored, spendable)
	pools, err := base.GetRewardPoolOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, unspendable, uint64(pools[0].Unspendable))
}
