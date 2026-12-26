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
	"database/sql"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/database/plugin/metadata"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/stretchr/testify/require"
)

var hashIndexNames = []string{
	"idx_transaction_hash", "idx_block_identity_hash",
}

// hashIndexes returns the CREATE statement of every hash index present.
func hashIndexes(raw *sql.DB) (map[string]string, error) {
	ret := map[string]string{}
	for _, name := range hashIndexNames {
		var ddl string
		err := raw.QueryRow(
			"SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?",
			name,
		).Scan(&ddl)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, err
		}
		ret[name] = ddl
	}
	return ret, nil
}

// hashProbe records how many hash indexes existed when each batch was written.
type hashProbe struct {
	*syncRowIndexer
	raw     *sql.DB
	present map[uint64]int
}

func (p *hashProbe) IndexBlocks(
	ctx context.Context,
	txn *database.Txn,
	batch PreparedBlocks,
	blocks []models.Block,
) error {
	// The writer's transaction holds the one SQLite writer, so the read pool
	// sees the last committed schema.
	found, err := hashIndexes(p.raw)
	if err != nil {
		return err
	}
	p.present[blocks[0].Number] = len(found)
	return p.syncRowIndexer.IndexBlocks(ctx, txn, batch, blocks)
}

func newHashProbe(t *testing.T) (*indexerdb.Store, *hashProbe) {
	t.Helper()
	db, err := dbtest.NewDatabase(
		t,
		&database.Config{Role: database.RoleIndexer, DataDir: t.TempDir()},
	)
	require.NoError(t, err)
	store, err := indexerdb.NewStore(db, db, 10)
	require.NoError(t, err)
	raw, err := dbtest.RawSQLiteMetadata(t, db)
	require.NoError(t, err)
	return store, &hashProbe{
		syncRowIndexer: &syncRowIndexer{}, raw: raw,
		present: map[uint64]int{},
	}
}

func requireUniqueHashIndexes(t *testing.T, raw *sql.DB) {
	t.Helper()
	found, err := hashIndexes(raw)
	require.NoError(t, err)
	require.Len(t, found, len(hashIndexNames))
	for name, ddl := range found {
		require.True(
			t, strings.HasPrefix(ddl, "CREATE UNIQUE INDEX"),
			"%s: %s", name, ddl,
		)
	}
}

// A catch-up that starts far behind writes its rows without the transaction
// and block hash indexes, and rebuilds both as unique indexes once it is
// within the rebuild lag.
func TestFarBehindCatchUpRunsWithoutHashIndexes(t *testing.T) {
	t.Parallel()
	store, probe := newHashProbe(t)
	requireUniqueHashIndexes(t, probe.raw)
	chain := newFakeChain(30, "a")
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))

	for _, first := range []uint64{0, 5, 10, 15, 20} {
		require.Zero(
			t, probe.present[first],
			"batch at block %d maintains a hash index", first,
		)
	}
	require.Equal(t, len(hashIndexNames), probe.present[25])
	requireUniqueHashIndexes(t, probe.raw)
}

// A replay that reaches Dijkstra blocks reads transactions by hash to
// deduplicate endorser closures, so the indexes stay resident.
func TestDijkstraCatchUpKeepsHashIndexes(t *testing.T) {
	t.Parallel()
	store, probe := newHashProbe(t)
	chain := newFakeChain(30, "a")
	for i := range chain.canonical {
		chain.canonical[i].Type = gledger.BlockTypeDijkstra
		chain.stored[string(chain.canonical[i].Hash)] = chain.canonical[i]
	}
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))
	require.NotEmpty(t, probe.present)
	for first, present := range probe.present {
		require.Equal(t, len(hashIndexNames), present, "batch at %d", first)
	}
}

// A batch that reaches Dijkstra blocks with the hash indexes already dropped
// rebuilds them before it writes.
func TestDijkstraBatchRebuildsDroppedHashIndexes(t *testing.T) {
	t.Parallel()
	store, probe := newHashProbe(t)
	deferrer, ok := store.Database().Metadata().(metadata.HashIndexDeferrer)
	require.True(t, ok)
	require.NoError(t, deferrer.DropHashIndexesContext(t.Context()))
	found, err := hashIndexes(probe.raw)
	require.NoError(t, err)
	require.Empty(t, found)
	chain := newFakeChain(30, "a")
	for i := range chain.canonical {
		chain.canonical[i].Type = gledger.BlockTypeDijkstra
		chain.stored[string(chain.canonical[i].Hash)] = chain.canonical[i]
	}
	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))
	require.NotEmpty(t, probe.present)
	for first, present := range probe.present {
		require.Equal(t, len(hashIndexNames), present, "batch at %d", first)
	}
	requireUniqueHashIndexes(t, probe.raw)
	require.False(t, deferrer.HashIndexesDeferred())
}

// A resumed cycle under a Dijkstra ledger tip rebuilds the dropped hash
// indexes before its first batch, as a cycle opened under that tip would not
// have dropped them.
func TestResumedCycleUnderDijkstraTipRebuildsHashIndexes(t *testing.T) {
	t.Parallel()
	store, probe := newHashProbe(t)
	meta := store.Database().Metadata()
	mgr, ok := meta.(metadata.ContextDeferredIndexDropper)
	require.True(t, ok)
	require.NoError(t, mgr.DropDeferredIndexesContext(t.Context()))
	deferrer, ok := meta.(metadata.HashIndexDeferrer)
	require.True(t, ok)
	require.NoError(t, deferrer.DropHashIndexesContext(t.Context()))
	chain := newFakeChain(30, "a")
	last := len(chain.canonical) - 1
	chain.canonical[last].Type = gledger.BlockTypeDijkstra
	chain.stored[string(chain.canonical[last].Hash)] = chain.canonical[last]

	w := NewWriter(store, chain, probe, nil, 5).WithDeferredIndexes(12, 6)
	require.NoError(t, w.CatchUp(t.Context()))
	require.Equal(
		t, len(hashIndexNames), probe.present[0],
		"the first batch of the resumed cycle has the hash indexes",
	)
	requireUniqueHashIndexes(t, probe.raw)
	require.False(t, deferrer.HashIndexesDeferred())
}
