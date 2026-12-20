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

package chain_test

import (
	"testing"
	"testing/synctest"

	"github.com/blinklabs-io/dingo/chain"
	"github.com/stretchr/testify/require"
)

// A block-fetch stamp reads BlockWithdrawalGeneration before it consults the
// chain's queued headers, so a rollback that trims queued headers must
// advance it, or a stamp taken before the trim still reads as current.
func TestChainQueuedHeaderRollbackInvalidatesBlockStamp(t *testing.T) {
	t.Parallel()
	db := newTestDB(t)
	cm, err := chain.NewManager(t.Context(), db, nil)
	require.NoError(t, err)
	mustSetLedger(t, cm, 100)
	c := cm.PrimaryChain()
	for _, block := range testBlocks[:3] {
		require.NoError(t, c.AddBlock(t.Context(), block, nil))
	}
	require.NoError(t, c.AddBlockHeader(t.Context(), testBlocks[3]))
	require.NoError(t, c.AddBlockHeader(t.Context(), testBlocks[4]))

	stamp := c.BlockWithdrawalGeneration()
	require.NoError(t, c.Rollback(t.Context(), blockPoint(testBlocks[3])))
	require.Equal(t, 1, c.HeaderCount(), "the rollback must trim the queue")

	require.Greater(t, c.BlockWithdrawalGeneration(), stamp,
		"a stamp taken before the trim must no longer be current")
}

// The other trim path: a caller-supplied transaction is still open, so the
// rollback cannot take the immediate path and waits for the transaction
// first. Once it has waited it drops the headers after the matched one, keeps
// the matched header queued, and must advance the stamp all the same.
func TestChainQueuedHeaderRollbackKeepingMatchedHeaderInvalidatesBlockStamp(
	t *testing.T,
) {
	t.Parallel()

	// Badger's goroutines must belong to the bubble that waits on them, so
	// the database is built inside it.
	synctest.Test(t, func(t *testing.T) {
		db := newTestDB(t)
		cm, err := chain.NewManager(t.Context(), db, nil)
		require.NoError(t, err)
		mustSetLedger(t, cm, 100)
		c := cm.PrimaryChain()
		for _, block := range testBlocks[:3] {
			require.NoError(t, c.AddBlock(t.Context(), block, nil))
		}
		for _, block := range testBlocks[3:6] {
			require.NoError(t, c.AddBlockHeader(t.Context(), block))
		}

		// The add consumes the first queued header, leaving [4 5]. Its hold
		// lasts until txn concludes.
		txn := db.BlobTxn(true)
		defer txn.Release()
		require.NoError(t, c.AddBlock(t.Context(), testBlocks[3], txn))
		require.Equal(t, 2, c.HeaderCount())

		stamp := c.BlockWithdrawalGeneration()
		done := make(chan error, 1)
		go func() {
			done <- c.Rollback(t.Context(), blockPoint(testBlocks[4]))
		}()

		// Once every goroutine is blocked, the rollback is waiting on txn.
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("rollback finished before the transaction did: %v", err)
		default:
		}

		require.NoError(t, txn.Commit())
		require.NoError(t, <-done)
		require.Equal(t, 1, c.HeaderCount(), "the rollback must trim the queue")

		require.Greater(t, c.BlockWithdrawalGeneration(), stamp,
			"a stamp taken before the trim must no longer be current")
	})
}
