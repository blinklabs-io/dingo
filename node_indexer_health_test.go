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
	store, err := indexerdb.NewStore(idx, idx, 0)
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

	indexAt(points[0].Slot, ledgerTip.BlockNumber-2, points[0].Hash)
	require.Error(t, n.IndexerReady(), "the IndexerDB trails the ledger")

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
