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
	"testing"

	"github.com/blinklabs-io/dingo/database"
	dbtypes "github.com/blinklabs-io/dingo/database/types"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestRetainedBlockBeforeSlotOnForkMatchesBlockBeforeSlot pins the fallback
// for a chain that is not persistent: a fork resolves its blocks as
// BlockBeforeSlot does.
func TestRetainedBlockBeforeSlotOnForkMatchesBlockBeforeSlot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
	cm, err := NewManager(ctx, db, nil)
	require.NoError(t, err)
	primary := cm.PrimaryChain()
	blocks, err := testfixtures.GenerateConwayChain(3)
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, primary.AddBlock(ctx, block, nil))
	}
	fork, err := cm.NewChainFromIntersect(ctx, []ocommon.Point{
		ocommon.NewPoint(blocks[2].SlotNumber(), blocks[2].Hash().Bytes()),
	})
	require.NoError(t, err)
	require.False(t, fork.persistent)

	slot := blocks[2].SlotNumber() + 1
	want, err := fork.BlockBeforeSlot(ctx, slot)
	require.NoError(t, err)
	got, err := fork.RetainedBlockBeforeSlot(ctx, slot)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, blocks[2].Hash().Bytes(), got.Hash)
}

// TestRetainedBlockBeforeSlotOnForkReadsExpiredSharedPrefix: a fork resolves
// blocks at or below its common index from the database, so a shared-prefix
// block whose body history expiry removed is returned from its metadata.
func TestRetainedBlockBeforeSlotOnForkReadsExpiredSharedPrefix(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := dbtest.NewDatabase(t, &database.Config{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dbtest.CloseDatabase(db)) })
	cm, err := NewManager(ctx, db, nil)
	require.NoError(t, err)
	primary := cm.PrimaryChain()
	blocks, err := testfixtures.GenerateConwayChain(3)
	require.NoError(t, err)
	for _, block := range blocks {
		require.NoError(t, primary.AddBlock(ctx, block, nil))
	}
	fork, err := cm.NewChainFromIntersect(ctx, []ocommon.Point{
		ocommon.NewPoint(blocks[2].SlotNumber(), blocks[2].Hash().Bytes()),
	})
	require.NoError(t, err)
	require.False(t, fork.persistent)
	for _, block := range blocks {
		_, _, err := db.PruneBlock(
			ctx, block.SlotNumber(), block.Hash().Bytes(),
		)
		require.NoError(t, err)
	}

	slot := blocks[2].SlotNumber() + 1
	_, err = fork.BlockBeforeSlot(ctx, slot)
	require.ErrorIs(t, err, dbtypes.ErrHistoryExpired)
	got, err := fork.RetainedBlockBeforeSlot(ctx, slot)
	require.NoError(t, err)
	require.Equal(t, blocks[2].Hash().Bytes(), got.Hash)
	require.Equal(t, blocks[2].PrevHash().Bytes(), got.PrevHash)
	require.Empty(t, got.Cbor)
}
