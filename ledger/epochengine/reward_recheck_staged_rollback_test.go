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

// stagedRecheckHost reports the counter the round recorded and whether the
// transaction sees a staged rollback. Like the live host, it cannot list the
// accounts a staged rollback restores.
type stagedRecheckHost struct {
	batchRecheckHost
	staged bool
}

func (h stagedRecheckHost) RewardRollbackStaged(ledgerdb.Txn) bool {
	return h.staged
}

type stagedRecheckResult struct {
	effective, unspendable uint64
	pageReads              int64
	spendable              map[int]bool
}

// runStagedRecheck rechecks a round whose cursor recorded the counter the
// host still reports. One credential was unregistered when the round read it
// and is registered in the transaction's view, as a staged rollback that
// undid its deregistration leaves it, with no registration event between
// the round's capture and the boundary.
func runStagedRecheck(t *testing.T, staged bool) stagedRecheckResult {
	t.Helper()
	const (
		epoch    = uint64(7)
		total    = 50
		amount   = uint64(3)
		restored = 3
	)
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
	ldb := &batchRecheckDB{LedgerDB: base}
	host := stagedRecheckHost{
		batchRecheckHost: batchRecheckHost{ldb: ldb},
		staged:           staged,
	}
	cursorSeq, err := host.RewardRollbackSeq(nil)
	require.NoError(t, err)
	eng := New(
		Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
		host,
	)

	var unspendable uint64
	outputs := make([]*models.RewardAccountOutput, 0, total)
	for i := range total {
		outputs = append(outputs, &models.RewardAccountOutput{
			StakingKey:   keyOf(i),
			PoolKeyHash:  poolKey,
			RewardType:   "member",
			Epoch:        epoch,
			Amount:       types.Uint64(amount),
			CapturedSlot: 10,
			BoundarySlot: 20,
		})
		unspendable += amount
	}
	require.NoError(t, idx.Metadata().ImportAccount(
		&models.Account{StakingKey: keyOf(restored), Active: true}, nil,
	))
	pool := &models.RewardPoolOutput{
		PoolKeyHash: poolKey,
		Epoch:       epoch,
		Unspendable: types.Uint64(unspendable),
	}
	round := &StakeRewardPrecomputeRound{
		Epochs: StakeRewardEpochs{Snapshot: epoch},
		Pots:   &models.RewardAdaPots{CapturedSlot: 10},
	}

	var res stagedRecheckResult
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
		res.effective, res.unspendable, err = eng.recheckRoundEligibility(
			context.Background(), txn, round, cursorSeq, 20,
			[]*models.RewardPoolOutput{pool}, 0, unspendable,
		)
		return err
	}))
	res.pageReads = ldb.pageReads.Load()

	got, err := base.GetRewardAccountOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, got, total)
	res.spendable = make(map[int]bool, total)
	for _, o := range got {
		res.spendable[int(binary.BigEndian.Uint64(o.StakingKey))] = o.Spendable
	}
	pools, err := base.GetRewardPoolOutputs(epoch, nil)
	require.NoError(t, err)
	require.Len(t, pools, 1)
	require.Equal(t, res.unspendable, uint64(pools[0].Unspendable))
	return res
}

// A rollback the boundary's transaction sees staged has not moved the
// counter, so the counter matches the one the round recorded. The rollback
// may still have restored a registration that no registration event names,
// and the host cannot list the accounts it restores, so the recheck covers
// every credential with an output and the restored one becomes spendable.
func TestRecheckUnderAStagedRollbackCoversEveryOutput(t *testing.T) {
	t.Parallel()
	const amount, total, restored = uint64(3), 50, 3
	res := runStagedRecheck(t, true)
	require.Positive(t, res.pageReads,
		"the recheck skipped the round's outputs under a staged rollback")
	require.Equal(t, amount, res.effective)
	require.Equal(t, uint64(total-1)*amount, res.unspendable)
	for i, spendable := range res.spendable {
		require.Equal(t, i == restored, spendable, "credential %d", i)
	}
}

// With the counter unchanged and no staged rollback, no rollback can have
// restored a registration, and the recheck reads only the credentials of the
// registration events, not the round's outputs.
func TestRecheckWithoutARollbackSkipsTheOutputs(t *testing.T) {
	t.Parallel()
	const amount, total = uint64(3), 50
	res := runStagedRecheck(t, false)
	require.Zero(t, res.pageReads)
	require.Zero(t, res.effective)
	require.Equal(t, uint64(total)*amount, res.unspendable)
	for i, spendable := range res.spendable {
		require.False(t, spendable, "credential %d", i)
	}
}
