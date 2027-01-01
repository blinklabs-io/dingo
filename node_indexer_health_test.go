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

package dingo

import (
	"bytes"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/stretchr/testify/require"
)

// Readiness of an API node follows whether its IndexerDB can serve current
// data: behind the ledger or off its chain is not ready, and catching up
// restores it. A block producer and a core node are unaffected.
func TestIndexerReadyFollowsTheIndexedView(t *testing.T) {
	t.Parallel()
	n, points := newLiveLifecycleTestNodeWithStorageMode(
		t, 3, nil, disabledLiveLifecycleTestWorkerPoolCfg, StorageModeCore,
	)
	idx, err := dbtest.NewIndexerDatabase(t, n.db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	// One block of lag is allowed, so the boundary and one past it differ.
	store, err := indexerdb.NewStore(idx, idx, 1)
	require.NoError(t, err)
	n.config.hasIndexerDB = true
	n.indexerDB, n.indexerStore = idx, store

	ledgerTip := n.ledgerState.Tip()
	require.Len(t, points, 3)
	indexAt := func(slot, number uint64, hash []byte) {
		t.Helper()
		require.NoError(t, idx.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error {
				return store.SetTip(indexerdb.Tip{
					Slot: slot, BlockNumber: number, Hash: hash,
				}, txn)
			},
		))
	}
	atTip := func() {
		t.Helper()
		indexAt(
			ledgerTip.Point.Slot, ledgerTip.BlockNumber, ledgerTip.Point.Hash,
		)
	}

	require.Error(t, n.IndexerReady(), "nothing is indexed")

	indexAt(points[1].Slot, ledgerTip.BlockNumber-1, points[1].Hash)
	require.NoError(t, n.IndexerReady(), "lag at the bound is ready")

	indexAt(points[0].Slot, ledgerTip.BlockNumber-2, points[0].Hash)
	require.Error(t, n.IndexerReady(), "lag one past the bound is not ready")

	atTip()
	require.NoError(t, n.IndexerReady(), "catching up restores readiness")

	indexAt(
		ledgerTip.Point.Slot, ledgerTip.BlockNumber,
		bytes.Repeat([]byte{0xab}, 32),
	)
	require.Error(t, n.IndexerReady(), "the indexed block left the chain")

	n.config.blockProducer = true
	require.NoError(t, n.IndexerReady(), "a block producer is not gated")
	n.config.blockProducer = false

	n.config.hasIndexerDB = false
	require.NoError(t, n.IndexerReady(), "a core node is not gated")
}

// tipSequence serves the IndexerDB tip from a fixed sequence of encoded
// values, one per read, so a test can move the tip between two reads.
type tipSequence struct {
	indexerdb.StateStore

	mu   sync.Mutex
	tips []string
}

func (s *tipSequence) GetSyncState(
	key string,
	txn *database.Txn,
) (string, error) {
	if key != indexerdb.TipSyncKey {
		return s.StateStore.GetSyncState(key, txn)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.tips[0]
	if len(s.tips) > 1 {
		s.tips = s.tips[1:]
	}
	return v, nil
}

// The lag bound and the canonical-chain check must judge the same tip: a
// rollback to a canonical ancestor beyond the bound, landing between two
// reads, must not make an off-chain tip at the ledger height look ready.
func TestIndexedViewCurrentJudgesOneTip(t *testing.T) {
	t.Parallel()
	n, points := newLiveLifecycleTestNodeWithStorageMode(
		t, 3, nil, disabledLiveLifecycleTestWorkerPoolCfg, StorageModeCore,
	)
	idx, err := dbtest.NewIndexerDatabase(t, n.db, dbtest.IndexerOptions{})
	require.NoError(t, err)
	writer, err := indexerdb.NewStore(idx, idx, 0)
	require.NoError(t, err)
	ledgerTip := n.ledgerState.Tip()
	require.Len(t, points, 3)
	encoded := func(tip indexerdb.Tip) string {
		t.Helper()
		require.NoError(t, idx.Transaction(t.Context(), true).Do(
			func(txn *database.Txn) error { return writer.SetTip(tip, txn) },
		))
		v, err := idx.GetSyncState(indexerdb.TipSyncKey, nil)
		require.NoError(t, err)
		return v
	}
	offChain := encoded(indexerdb.Tip{
		Slot:        ledgerTip.Point.Slot,
		BlockNumber: ledgerTip.BlockNumber,
		Hash:        bytes.Repeat([]byte{0xab}, 32),
	})
	ancestor := encoded(indexerdb.Tip{
		Slot:        points[0].Slot,
		BlockNumber: ledgerTip.BlockNumber - 2,
		Hash:        points[0].Hash,
	})
	store, err := indexerdb.NewStore(idx, &tipSequence{
		StateStore: idx, tips: []string{offChain, ancestor},
	}, 0)
	require.NoError(t, err)
	require.Error(t, indexedViewCurrent(store, n.db, ledgerTip))
}
