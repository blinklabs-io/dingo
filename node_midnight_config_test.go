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
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	dbtest "github.com/blinklabs-io/dingo/internal/test/dbtest"
	"github.com/blinklabs-io/dingo/plugin"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestMidnightIndexerEnablement(t *testing.T) {
	for _, mode := range []StorageMode{StorageModeAPI, StorageModeCore} {
		for _, enabled := range []bool{false, true} {
			cfg := MidnightConfig{Enabled: enabled}
			want := enabled && mode.IsAPI()
			features := []plugin.StorageFeature(nil)
			if mode.IsAPI() {
				features = []plugin.StorageFeature{
					plugin.StorageFeatureMidnight,
				}
			}
			require.Equal(t, want, midnightIndexerActive(features, cfg))
			if !want {
				n := &Node{config: Config{
					storageMode: mode, midnight: cfg,
					storageFeatures: features,
				}}
				require.NotPanics(t, func() {
					require.NoError(t, n.reinitializeMidnightIndexer())
				}, "inactive indexers must return before accessing ledger or storage")
			}
		}
	}
	// A separately enabled server must not enable indexing.
	require.False(t, midnightIndexerActive([]plugin.StorageFeature{
		plugin.StorageFeatureMidnight,
	}, MidnightConfig{
		ServerEnabled: true, Port: 50051,
	}))
}

func TestMidnightIndexerConfigChecksCommittedLineage(t *testing.T) {
	t.Parallel()
	db := newMidnightConfigDatabase(t, 0)
	n := &Node{db: db, ctx: t.Context()}
	resolve := n.midnightIndexerConfig().ResolveCommittedBlock
	first := models.Block{
		ID: 1, Slot: 10, Number: 1,
		Hash: bytes.Repeat([]byte{1}, 32), Cbor: []byte{0x80},
	}
	second := models.Block{
		ID: 2, Slot: 20, Number: 2, PrevHash: first.Hash,
		Hash: bytes.Repeat([]byte{2}, 32), Cbor: []byte{0x80},
	}
	check := func(block models.Block, want bool) {
		t.Helper()
		block.Cbor = nil
		got, err := resolve(block)
		require.NoError(t, err)
		require.Equal(t, want, got != nil)
		if got != nil {
			require.Equal(t, block.Hash, got.Hash)
			require.Equal(t, []byte{0x80}, got.Cbor)
		}
	}
	require.NoError(t, db.BlockCreate(first, nil))
	require.NoError(t, db.BlockCreate(second, nil))
	check(first, false)

	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point:       ocommon.NewPoint(second.Slot, second.Hash),
		BlockNumber: second.Number,
	}, nil))
	check(first, true)
	check(second, true)

	// A point on an abandoned lineage can retain the same slot and index.
	abandoned := first
	abandoned.Hash = bytes.Repeat([]byte{3}, 32)
	check(abandoned, false)

	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point:       ocommon.NewPoint(first.Slot, first.Hash),
		BlockNumber: first.Number,
	}, nil))
	check(first, true)
	check(second, false)
}

func newMidnightConfigDatabase(t *testing.T, slot uint64) *database.Database {
	t.Helper()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point: ocommon.NewPoint(slot, make([]byte, 32)),
	}, nil))
	return db
}

func TestMidnightIndexerConfigUsesCurrentPersistedTip(t *testing.T) {
	n := &Node{db: newMidnightConfigDatabase(t, 123)}
	cfg := n.midnightIndexerConfig()
	require.NotNil(t, cfg.LedgerTipSlot)
	slot, err := cfg.LedgerTipSlot()
	require.NoError(t, err)
	require.Equal(t, uint64(123), slot)
	// The closure must follow a replaced database rather than pinning the old one.
	n.db = newMidnightConfigDatabase(t, 456)
	slot, err = cfg.LedgerTipSlot()
	require.NoError(t, err)
	require.Equal(t, uint64(456), slot)
}

func TestMidnightIndexerFatalCallbackPreservesCause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	n := &Node{
		db:  newMidnightConfigDatabase(t, 123),
		ctx: ctx, cancel: cancel,
		config: Config{logger: slog.New(slog.NewTextHandler(io.Discard, nil))},
	}
	callback := n.midnightIndexerConfig().FatalErrorFunc
	want := errors.New("midnight component failure")
	callback(want)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, n.waitForShutdown(), want)
	require.ErrorIs(t, n.resolveRunError(context.Canceled), want)
	callback(errors.New("later midnight failure"))
	require.ErrorIs(t, n.waitForShutdown(), want)
}

// TestMidnightIndexerConfigFollowsReplacedStorage shows that a configuration
// built after a live restore or truncate swaps in the reopened database,
// rather than keeping the closed one the previous indexer was built on.
func TestMidnightIndexerConfigFollowsReplacedStorage(t *testing.T) {
	t.Parallel()

	reopen := func(slot uint64) (*database.Database, *database.Database) {
		db := newMidnightConfigDatabase(t, slot)
		idx, err := dbtest.NewIndexerDatabase(t, db, dbtest.IndexerOptions{})
		require.NoError(t, err)
		return db, idx
	}
	n := &Node{}
	n.db, n.indexerDB = reopen(1)
	before := n.midnightIndexerConfig()
	require.Same(t, n.indexerDB.Metadata(), before.Metadata)

	n.db, n.indexerDB = reopen(2)
	after := n.midnightIndexerConfig()
	require.Same(t, n.indexerDB.Metadata(), after.Metadata)
	require.NotSame(t, before.Metadata, after.Metadata)
}

// A rollback removes a block's body before the durable tip moves. A block the
// tip still names but whose body is gone must defer, not fail the indexer.
func TestMidnightResolveCommittedBlockDefersMissingTipBody(t *testing.T) {
	t.Parallel()
	db := newMidnightConfigDatabase(t, 0)
	n := &Node{db: db, ctx: t.Context()}
	resolve := n.midnightIndexerConfig().ResolveCommittedBlock
	block := models.Block{
		ID: 1, Slot: 10, Number: 1,
		Hash: bytes.Repeat([]byte{1}, 32), Cbor: []byte{0x80},
	}
	require.NoError(t, db.BlockCreate(block, nil))
	require.NoError(t, db.SetTip(ochainsync.Tip{
		Point:       ocommon.NewPoint(block.Slot, block.Hash),
		BlockNumber: block.Number,
	}, nil))
	txn := db.BlobTxn(true)
	t.Cleanup(txn.Release)
	require.NoError(t, database.BlockDeleteTxn(txn, block))
	require.NoError(t, txn.Commit())

	block.Cbor = nil
	got, err := resolve(block)
	require.NoError(t, err)
	require.Nil(t, got)
}
