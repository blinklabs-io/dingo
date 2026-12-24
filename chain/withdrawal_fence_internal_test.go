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

package chain

import (
	"bytes"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/blob"
	"github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/testutil"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func newWithdrawalFenceTestChain(t *testing.T) (*database.Database, *Chain, []gledger.Block) {
	t.Helper()
	db := newBarrierTestDB(t)
	manager, err := NewManager(t.Context(), db, nil)
	require.NoError(t, err)
	manager.securityParam = 100
	c := manager.PrimaryChain()
	blocks, err := fixtures.GenerateBabbageChainAt(1, 2, 6)
	require.NoError(t, err)
	for _, block := range blocks[:3] {
		require.NoError(t, c.AddBlock(t.Context(), block, nil))
	}
	return db, c, blocks
}

func withdrawalTestPoint(block gledger.Block) ocommon.Point {
	return ocommon.NewPoint(block.SlotNumber(), block.Hash().Bytes())
}

func TestWithdrawalFencesEvidenceAcrossTransition(t *testing.T) {
	t.Parallel()
	var c Chain
	c.mutex.Lock()
	defer c.mutex.Unlock()

	prior := c.WithdrawalGeneration()
	finish := c.beginWithdrawalLocked()
	during := c.WithdrawalGeneration()
	require.Greater(t, during, prior, "starting a withdrawal must invalidate prior evidence")
	finish()
	require.Greater(t, c.WithdrawalGeneration(), during,
		"finishing a withdrawal must invalidate evidence sampled during it")
}

func TestInMemoryWithdrawalsAdvanceEvidenceGeneration(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"clear headers", "queued rollback", "batch restore", "caller rollback"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, c, blocks := newWithdrawalFenceTestChain(t)
			require.NoError(t, c.AddBlockHeader(t.Context(), blocks[3].Header()))
			var withdraw func()
			wantAdvances := uint64(2)
			switch name {
			case "clear headers":
				withdraw = c.ClearHeaders
			case "queued rollback":
				require.NoError(t, c.AddBlockHeader(t.Context(), blocks[4].Header()))
				withdraw = func() {
					require.NoError(t, c.Rollback(t.Context(), withdrawalTestPoint(blocks[3])))
				}
				// Rollback also invalidates evidence for refused mutations.
				wantAdvances++
			case "batch restore":
				withdraw = func() {
					err := c.AddBlocks(t.Context(), []gledger.Block{blocks[3], blocks[5]})
					require.ErrorAs(t, err, new(BlockNotFitChainTipError),
						"the noncontiguous batch must restore its prior state")
				}
				// The batch restores both the block tip and the header queue.
				wantAdvances = 4
			case "caller rollback":
				txn := db.BlockBlobTxn()
				t.Cleanup(func() { _ = txn.Rollback() })
				require.NoError(t, c.AddBlock(t.Context(), blocks[3], txn))
				withdraw = func() { require.NoError(t, txn.Rollback()) }
			}
			before := c.WithdrawalGeneration()
			withdraw()
			require.Equal(t, before+wantAdvances, c.WithdrawalGeneration())
			require.Equal(t, withdrawalTestPoint(blocks[2]), c.Tip().Point)
			require.Equal(t, name != "clear headers", c.HoldsQueuedHeader(withdrawalTestPoint(blocks[3])))
			require.False(t, c.HoldsQueuedHeader(withdrawalTestPoint(blocks[4])))
			_, err := db.BlockByIndex(4, nil)
			require.ErrorIs(t, err, models.ErrBlockNotFound)
		})
	}
}

type withdrawalBlobStore struct {
	blob.BlobStore
	beforeRetire func()
}

func (s withdrawalBlobStore) Set(txn types.Txn, key, value []byte) error {
	if bytes.HasPrefix(key, []byte(types.RolledBackBlockKeyPrefix)) {
		s.beforeRetire()
	}
	return s.BlobStore.Set(txn, key, value)
}

func TestPersistentRollbackFencesEvidenceBeforeRetiringBlock(t *testing.T) {
	t.Parallel()
	db, c, blocks := newWithdrawalFenceTestChain(t)
	target := withdrawalTestPoint(blocks[1])
	retired := withdrawalTestPoint(blocks[2])
	before := c.WithdrawalGeneration()
	started := make(chan uint64, 1)
	resume := make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	db.SetBlobStore(withdrawalBlobStore{
		BlobStore: db.Blob(),
		beforeRetire: func() {
			started <- c.WithdrawalGeneration()
			<-resume
		},
	})
	done := make(chan error, 1)
	finished := make(chan struct{})
	t.Cleanup(func() {
		release()
		testutil.RequireReceive(t, finished, testutil.AsyncWait, "rollback cleanup")
	})
	go func() {
		defer close(finished)
		done <- c.Rollback(t.Context(), target)
	}()

	during := testutil.RequireReceive(t, started, testutil.AsyncWait, "block retirement")
	require.Equal(t, before+1, during, "prior evidence must be invalid before retirement")
	if c.mutex.TryRLock() {
		c.mutex.RUnlock()
		t.Fatal("block retirement must hold the chain lock")
	}
	active, err := db.BlockByIndex(3, nil)
	require.NoError(t, err)
	require.Equal(t, retired.Hash, active.Hash)

	release()
	require.NoError(t, testutil.RequireReceive(t, done, testutil.AsyncWait, "rollback completion"))
	require.Equal(t, before+3, c.WithdrawalGeneration(),
		"the completion and rollback fences must invalidate evidence sampled during retirement")
	require.Equal(t, target, c.Tip().Point)
	_, err = db.BlockByIndex(3, nil)
	require.ErrorIs(t, err, models.ErrBlockNotFound)
	body, found, err := db.RolledBackBlock(retired.Slot, retired.Hash)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, blocks[2].Cbor(), body)
}
