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
	"context"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database/ledgerdb"
	"github.com/blinklabs-io/dingo/database/models"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// postCommitReadObserver records, for every block-index read, whether
// transactionEventMutex was held.
type postCommitReadObserver struct {
	ledgerdb.LedgerDB
	mu        sync.Mutex
	mutexHeld []bool
	probe     func() bool
}

func (db *postCommitReadObserver) BlockByIndex(
	index uint64,
	txn ledgerdb.Txn,
) (models.Block, error) {
	held := db.probe()
	db.mu.Lock()
	db.mutexHeld = append(db.mutexHeld, held)
	db.mu.Unlock()
	return db.LedgerDB.BlockByIndex(index, txn)
}

// TestChunkTipPublishedUnderTransactionEventMutex drives a committed chunk
// through processBlocksFromSource. The chunk's post-commit tip density read
// happens before it advances and publishes currentTip, so a rollback that
// holds transactionEventMutex at that moment sees a durable tip that the
// in-memory tip has not reached. Every such read must therefore run with the
// mutex held.
func TestChunkTipPublishedUnderTransactionEventMutex(t *testing.T) {
	t.Parallel()
	ls, _, block := newByronShelleyBoundaryLedger(t)
	observer := &postCommitReadObserver{LedgerDB: ls.ledgerDB()}
	observer.probe = func() bool {
		if ls.transactionEventMutex.TryLock() {
			ls.transactionEventMutex.Unlock()
			return false
		}
		return true
	}
	ls.ldb = observer

	results := make(chan readChainResult, 1)
	results <- readChainResult{blocks: []gledger.Block{block}}
	close(results)
	require.NoError(
		t,
		ls.processBlocksFromSource(t.Context(), results, blockSourceOptions{}),
	)
	require.Equal(t, block.SlotNumber(), ls.Tip().Point.Slot)

	observer.mu.Lock()
	defer observer.mu.Unlock()
	require.NotEmpty(t, observer.mutexHeld,
		"the chunk must read the block index to compute the tip density")
	for _, held := range observer.mutexHeld {
		require.True(t, held,
			"the post-commit tip density read ran after "+
				"transactionEventMutex was released, leaving a window in "+
				"which a rollback sees the committed block unpublished")
	}
}

// truncateObserver records whether transactionEventMutex was held when the
// ledger truncation ran.
type truncateObserver struct {
	ledgerdb.LedgerDB
	mu        sync.Mutex
	mutexHeld []bool
	probe     func() bool
}

func (db *truncateObserver) TruncateAfterSlot(
	ctx context.Context,
	point ocommon.Point,
	mithrilLedgerSlot uint64,
	txn ledgerdb.Txn,
) (ochainsync.Tip, []byte, error) {
	held := db.probe()
	db.mu.Lock()
	db.mutexHeld = append(db.mutexHeld, held)
	db.mu.Unlock()
	return db.LedgerDB.TruncateAfterSlot(ctx, point, mithrilLedgerSlot, txn)
}

// TestPeerRollbackTruncatesLedgerUnderTransactionEventMutex requires the
// peer-triggered rollback to hold transactionEventMutex while the ledger
// truncation transaction runs, as the reconciliation and chain-iterator
// rollbacks do. Without it a block-apply chunk can run between the chain
// truncation and the ledger truncation.
func TestPeerRollbackTruncatesLedgerUnderTransactionEventMutex(t *testing.T) {
	t.Parallel()
	fixture := newChainsyncRollbackFixture(t)
	ls := fixture.ls
	observer := &truncateObserver{LedgerDB: ls.ledgerDB()}
	observer.probe = func() bool {
		if ls.transactionEventMutex.TryLock() {
			ls.transactionEventMutex.Unlock()
			return false
		}
		return true
	}
	ls.ldb = observer

	require.NoError(t, ls.rollbackChainAndStateDeferred(
		t.Context(), fixture.ancestorTip.Point, nil,
	))
	require.Equal(t, fixture.ancestorTip, ls.Tip())

	observer.mu.Lock()
	defer observer.mu.Unlock()
	require.NotEmpty(t, observer.mutexHeld,
		"the peer rollback must truncate the ledger")
	for _, held := range observer.mutexHeld {
		require.True(t, held,
			"the peer rollback truncated the ledger without holding "+
				"transactionEventMutex")
	}
}
