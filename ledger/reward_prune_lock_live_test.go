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
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/ledgerdb/dbadapter"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// On the live set, the reward rows below the window go while a header read
// holds the apply lock for reading: the prune does not wait for the
// exclusive apply lock to delete them. The rows of the window stay.
func TestRewardStatePruneOnLiveSetDeletesRowsUnderAReadLock(t *testing.T) {
	t.Parallel()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	ls := seedLedgerOf(t, db)
	set := ls.config.UtxoSet
	_, ok := set.(RewardRowPruner)
	require.True(t, ok, "the live set prunes its reward rows itself")
	stakes, ok := set.(RewardInputsReader)
	require.True(t, ok)
	derived, ok := set.(RewardDerivedReader)
	require.True(t, ok)
	ldb := stagingLedgerDB{LedgerDB: dbadapter.New(db), ls: ls}

	const below, newest, perEpoch = 4, 5, 300
	pool := bytes.Repeat([]byte{0x11}, 28)
	for epoch := uint64(1); epoch <= newest; epoch++ {
		slot := 100 * epoch
		var rows []*models.RewardStakeInput
		for i := range perEpoch {
			cred := bytes.Repeat([]byte{0x22}, 28)
			cred[0], cred[1] = byte(i>>8), byte(i)
			rows = append(rows, &models.RewardStakeInput{
				Epoch: epoch, PoolKeyHash: pool, StakingKey: cred,
				Stake: types.Uint64(1_000 + i), Registered: true,
				CapturedSlot: slot, BoundarySlot: slot,
			})
		}
		require.NoError(t, ldb.SaveRewardStakeInputs(rows, nil))
		require.NoError(t, ldb.SaveRewardPoolOutputs([]*models.RewardPoolOutput{{
			Epoch: epoch, PoolKeyHash: pool,
			ApparentPerformance: &types.Rat{Rat: big.NewRat(1, 1)},
			TotalReward:         10, CapturedSlot: slot, BoundarySlot: slot,
		}}, nil))
	}
	counts := func(epoch uint64) (int, int) {
		s, err := stakes.RewardStakeRows(epoch, nil, nil, nil)
		require.NoError(t, err)
		p, err := derived.RewardPoolOutputRows(epoch, nil)
		require.NoError(t, err)
		return len(s), len(p)
	}
	for epoch := uint64(1); epoch <= newest; epoch++ {
		s, p := counts(epoch)
		require.Equal(t, perEpoch, s, "stake rows of epoch %d", epoch)
		require.Equal(t, 1, p, "pool outputs of epoch %d", epoch)
	}

	ls.utxoSetApplyMu.RLock()
	var unlock sync.Once
	readUnlock := func() { unlock.Do(ls.utxoSetApplyMu.RUnlock) }
	defer readUnlock()
	done := make(chan error, 1)
	go func() {
		done <- ldb.DeleteRewardStateBeforeEpoch(context.Background(), below, nil)
	}()
	require.Eventually(t, func() bool {
		for epoch := uint64(1); epoch < below; epoch++ {
			if s, p := counts(epoch); s != 0 || p != 0 {
				return false
			}
		}
		return true
	}, 30*time.Second, 10*time.Millisecond,
		"the rows below the window did not go while a read held the apply lock")
	readUnlock()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("the prune did not finish after the read released the lock")
	}
	for epoch := uint64(below); epoch <= newest; epoch++ {
		s, p := counts(epoch)
		require.Equal(t, perEpoch, s, "stake rows of window epoch %d", epoch)
		require.Equal(t, 1, p, "pool outputs of window epoch %d", epoch)
	}
}
