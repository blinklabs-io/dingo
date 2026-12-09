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

package node

import (
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/indexerdb"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// byronRepairChain stores, in the ledger's database beside db, an epoch
// boundary block and main blocks across two Byron epochs and one block in a
// Shelley epoch, and returns them in chain order.
func byronRepairChain(t *testing.T, db *database.Database) []models.Block {
	t.Helper()
	const epochLength = byron.ByronSlotsPerEpoch
	for _, epoch := range []struct {
		id   uint64
		era  uint
		slot uint64
	}{
		{0, eras.ByronEraDesc.Id, 0},
		{1, eras.ByronEraDesc.Id, epochLength},
		{2, eras.ShelleyEraDesc.Id, 2 * epochLength},
	} {
		require.NoError(t, db.SetEpoch(
			epoch.slot, epoch.id, nil, nil, nil, nil,
			epoch.era, 20000, epochLength, nil,
		))
	}
	ebb, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithSlot(0).
		Build()
	require.NoError(t, err)
	blocks := []models.Block{{
		Slot:     ebb.SlotNumber(),
		Hash:     ebb.Hash().Bytes(),
		PrevHash: ebb.PrevHash().Bytes(),
		Number:   ebb.BlockNumber(),
		Cbor:     ebb.Cbor(),
		Type:     uint(ebb.Type()),
	}}
	prev := ebb.Hash()
	for i, slot := range []uint64{
		2, epochLength + 3, epochLength + 5, 2*epochLength + 1,
	} {
		blk, err := mockfixtures.NewBlockBuilder(byron.EraByron).
			WithByronMainBlock().
			WithSlot(slot).
			WithBlockNumber(uint64(i + 1)).
			WithPreviousHash(prev).
			Build()
		require.NoError(t, err)
		prev = blk.Hash()
		blocks = append(blocks, models.Block{
			Slot:     blk.SlotNumber(),
			Hash:     blk.Hash().Bytes(),
			PrevHash: blk.PrevHash().Bytes(),
			Number:   blk.BlockNumber(),
			Cbor:     blk.Cbor(),
			Type:     uint(blk.Type()),
		})
	}
	consensus := consensusOf(t, db)
	for _, blk := range blocks {
		require.NoError(t, consensus.BlockCreate(blk, nil))
	}
	return blocks
}

func repairTip(blk models.Block) indexerdb.Tip {
	return indexerdb.Tip{Hash: blk.Hash, Slot: blk.Slot, BlockNumber: blk.Number}
}

func TestRepairByronBlockNoncesAddsMissingRows(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	blocks := byronRepairChain(t, db)
	// An earlier release left the boundary block's row, written as the
	// ledger seeds it, and none for the Byron main blocks.
	require.NoError(t, db.SetBlockNonce(
		blocks[0].Hash, blocks[0].Slot, nil, true, nil,
	))

	require.NoError(t, repairByronBlockNonces(
		t.Context(), consensusOf(t, db), db, repairTip(blocks[4]), nil,
	))

	rows, err := db.GetBlockNoncesInSlotRange(0, blocks[4].Slot+1, nil)
	require.NoError(t, err)
	// The block in the Shelley epoch is the block indexer's to write.
	require.Len(t, rows, 4)
	for i, row := range rows {
		require.Equal(t, blocks[i].Hash, row.Hash)
		require.Equal(t, blocks[i].Slot, row.Slot)
		require.Empty(t, row.Nonce)
	}
	// The first block of each epoch is a checkpoint.
	require.True(t, rows[0].IsCheckpoint)
	require.False(t, rows[1].IsCheckpoint)
	require.True(t, rows[2].IsCheckpoint)
	require.False(t, rows[3].IsCheckpoint)

	done, err := db.GetSyncState(byronBlockNonceRepairSyncKey, nil)
	require.NoError(t, err)
	require.Equal(t, "1", done)
}

func TestRepairByronBlockNoncesStopsAtTipAndRunsOnce(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	blocks := byronRepairChain(t, db)
	consensus := consensusOf(t, db)

	require.NoError(t, repairByronBlockNonces(
		t.Context(), consensus, db, repairTip(blocks[1]), nil,
	))
	rows, err := db.GetBlockNoncesInSlotRange(0, blocks[4].Slot+1, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)

	// Blocks after the tip the repair saw are the block indexer's to write,
	// so a later start does not repeat the repair.
	require.NoError(t, repairByronBlockNonces(
		t.Context(), consensus, db, repairTip(blocks[4]), nil,
	))
	rows, err = db.GetBlockNoncesInSlotRange(0, blocks[4].Slot+1, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
}

func TestRepairByronBlockNoncesEmptyIndexer(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	byronRepairChain(t, db)

	require.NoError(t, repairByronBlockNonces(
		t.Context(), consensusOf(t, db), db, indexerdb.Tip{}, nil,
	))
	rows, err := db.GetBlockNoncesInSlotRange(0, 1<<40, nil)
	require.NoError(t, err)
	require.Empty(t, rows)
	done, err := db.GetSyncState(byronBlockNonceRepairSyncKey, nil)
	require.NoError(t, err)
	require.Equal(t, "1", done)
}

// A Byron epoch boundary block shares its slot with the first main block of
// its epoch, so a tip at the boundary block must not take in the main block.
func TestRepairByronBlockNoncesStopsAtTipHash(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	require.NoError(t, db.SetEpoch(
		0, 0, nil, nil, nil, nil,
		eras.ByronEraDesc.Id, 20000, byron.ByronSlotsPerEpoch, nil,
	))
	ebb, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithSlot(0).
		Build()
	require.NoError(t, err)
	main, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithByronMainBlock().
		WithSlot(0).
		WithBlockNumber(1).
		WithPreviousHash(ebb.Hash()).
		Build()
	require.NoError(t, err)
	consensus := consensusOf(t, db)
	stored := make([]models.Block, 0, 2)
	for _, blk := range []struct {
		slot, number uint64
		hash, prev   []byte
		cbor         []byte
		kind         uint
	}{
		{ebb.SlotNumber(), ebb.BlockNumber(), ebb.Hash().Bytes(), ebb.PrevHash().Bytes(), ebb.Cbor(), uint(ebb.Type())},
		{main.SlotNumber(), main.BlockNumber(), main.Hash().Bytes(), main.PrevHash().Bytes(), main.Cbor(), uint(main.Type())},
	} {
		b := models.Block{
			Slot: blk.slot, Number: blk.number, Hash: blk.hash,
			PrevHash: blk.prev, Cbor: blk.cbor, Type: blk.kind,
		}
		require.NoError(t, consensus.BlockCreate(b, nil))
		stored = append(stored, b)
	}

	require.NoError(t, repairByronBlockNonces(
		t.Context(), consensus, db, repairTip(stored[0]), nil,
	))
	rows, err := db.GetBlockNoncesInSlotRange(0, 1, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, stored[0].Hash, rows[0].Hash)
}

// Blocks the repair cannot place in an epoch leave it unrecorded, so the next
// start tries again instead of treating the scan as complete.
func TestRepairByronBlockNoncesRetriesWithoutEpochs(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	ebb, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithSlot(0).
		Build()
	require.NoError(t, err)
	blk := models.Block{
		Slot:     ebb.SlotNumber(),
		Number:   ebb.BlockNumber(),
		Hash:     ebb.Hash().Bytes(),
		PrevHash: ebb.PrevHash().Bytes(),
		Cbor:     ebb.Cbor(),
		Type:     uint(ebb.Type()),
	}
	require.NoError(t, consensusOf(t, db).BlockCreate(blk, nil))

	require.Error(t, repairByronBlockNonces(
		t.Context(), consensusOf(t, db), db, repairTip(blk), nil,
	))
	done, err := db.GetSyncState(byronBlockNonceRepairSyncKey, nil)
	require.NoError(t, err)
	require.Empty(t, done)
}

// A tip the ledger's chain does not reach leaves the repair unrecorded: the
// scan passed the tip's slot without meeting the tip.
func TestRepairByronBlockNoncesRetriesWhenTipIsNotReached(t *testing.T) {
	t.Parallel()
	db := newIndexerTestDB(t)
	blocks := byronRepairChain(t, db)
	tip := repairTip(blocks[1])
	tip.Hash = bytes.Repeat([]byte{0x5c}, 32)

	require.Error(t, repairByronBlockNonces(
		t.Context(), consensusOf(t, db), db, tip, nil,
	))
	done, err := db.GetSyncState(byronBlockNonceRepairSyncKey, nil)
	require.NoError(t, err)
	require.Empty(t, done)
}
