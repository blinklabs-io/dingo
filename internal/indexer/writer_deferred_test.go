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
	"context"
	"sync"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/database/plugin/metadata/deferred"
	"github.com/stretchr/testify/require"
)

// indexProbe records, for each batch, how many manifest indexes were missing
// when the batch's rows were written.
type indexProbe struct {
	*syncRowIndexer
	store *indexerdb.Store

	mu sync.Mutex
	// missing maps a batch's first block number to the missing count.
	missing map[uint64]int
}

func newIndexProbe(store *indexerdb.Store) *indexProbe {
	return &indexProbe{
		syncRowIndexer: &syncRowIndexer{},
		store:          store,
		missing:        map[uint64]int{},
	}
}

func (p *indexProbe) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	blocks []models.Block,
) error {
	names, err := missingIndexes(p.store)
	if err != nil {
		return err
	}
	p.mu.Lock()
	p.missing[blocks[0].Number] = len(names)
	p.mu.Unlock()
	return p.syncRowIndexer.IndexBlocks(ctx, txn, blocks)
}

func missingIndexes(store *indexerdb.Store) ([]string, error) {
	return store.Database().Metadata().(metadata.MissingDeferredIndexLister).
		MissingDeferredIndexes()
}

func indexesPending(t *testing.T, store *indexerdb.Store) bool {
	t.Helper()
	pending, err := store.Database().Metadata().(metadata.DeferredIndexManager).
		HasDeferredIndexesPending()
	require.NoError(t, err)
	return pending
}

func requireManifestComplete(t *testing.T, store *indexerdb.Store) {
	t.Helper()
	names, err := missingIndexes(store)
	require.NoError(t, err)
	require.Empty(t, names, "manifest indexes missing")
	require.False(t, indexesPending(t, store), "recovery marker still set")
}

// A catch-up that starts far behind runs its batches with the deferred
// indexes dropped, and runs the batches that start within the rebuild lag
// with the manifest complete again.
func TestFarBehindCatchUpRunsWithoutDeferredIndexes(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	chain := newFakeChain(30, "a")
	probe := newIndexProbe(store)
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))
	requireMatchesChain(t, store, chain)

	for _, first := range []uint64{0, 5, 10, 15, 20} {
		require.Equal(
			t, len(deferred.Manifest), probe.missing[first],
			"batch at block %d runs with the manifest dropped", first,
		)
	}
	require.Zero(
		t, probe.missing[25], "batch within the rebuild lag runs indexed",
	)
	requireManifestComplete(t, store)
}

// A pass that starts within the drop lag never drops the indexes.
func TestNearTipCatchUpKeepsDeferredIndexes(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	chain := newFakeChain(30, "a")
	probe := newIndexProbe(store)
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))

	chain.extend(30, 8, "a")
	clear(probe.missing)
	require.NoError(t, w.CatchUp(t.Context()))
	requireMatchesChain(t, store, chain)
	require.Equal(t, map[uint64]int{30: 0, 35: 0}, probe.missing)
	requireManifestComplete(t, store)
}

// A writer restarted mid-replay, inside the band between the two lags, keeps
// replaying with the indexes dropped and still rebuilds them at the end.
func TestRestartMidReplayResumesAndRebuilds(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	chain := newFakeChain(30, "a")
	first := newIndexProbe(store)
	first.failOnNumber = map[uint64]bool{22: true}
	w := NewWriter(store, chain, first, nil, 5).WithDeferredIndexes(12, 6)
	require.Error(t, w.CatchUp(t.Context()))
	require.True(t, indexesPending(t, store))
	tip, err := store.Tip(nil)
	require.NoError(t, err)
	require.Equal(t, uint64(19), tip.BlockNumber)

	// Lag is 10 here: below the drop lag, above the rebuild lag.
	second := newIndexProbe(store)
	w2 := NewWriter(store, chain, second, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w2.CatchUp(t.Context()))
	requireMatchesChain(t, store, chain)
	require.Equal(
		t, len(deferred.Manifest), second.missing[20],
		"the restarted writer continues the open cycle",
	)
	require.Zero(t, second.missing[25])
	requireManifestComplete(t, store)
}

// A restart after the replay caught up but before the rebuild finished
// rebuilds on the first pass, with nothing left to index.
func TestRestartBeforeRebuildFinishesRebuilds(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	chain := newFakeChain(10, "a")
	probe := newIndexProbe(store)
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))
	require.NoError(
		t,
		store.Database().Metadata().(metadata.DeferredIndexManager).
			DropDeferredIndexes(),
	)
	require.True(t, indexesPending(t, store))

	restarted := NewWriter(store, chain, newIndexProbe(store), nil, 5).
		WithDeferredIndexes(12, 6)
	require.NoError(t, restarted.CatchUp(t.Context()))
	requireManifestComplete(t, store)
}

// A rebuild lag at or above the drop lag would drop again at the step after
// the rebuild; it is lowered below the drop lag, so the tail runs indexed.
func TestRebuildLagAtOrAboveDropLagDoesNotReopenTheCycle(t *testing.T) {
	t.Parallel()
	store := newTestStore(t)
	chain := newFakeChain(30, "a")
	probe := newIndexProbe(store)
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(6, 20)
	require.NoError(t, w.CatchUp(t.Context()))
	require.Equal(t, len(deferred.Manifest), probe.missing[0])
	rebuilt := false
	for first := uint64(0); first < 30; first += 5 {
		if probe.missing[first] == 0 {
			rebuilt = true
		} else {
			require.False(
				t, rebuilt, "batch at block %d dropped the indexes again", first,
			)
		}
	}
	require.True(t, rebuilt)
	requireManifestComplete(t, store)
}
