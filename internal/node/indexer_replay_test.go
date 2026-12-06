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
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	"github.com/blinklabs-io/gouroboros/ledger/conway"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	mockledger "github.com/blinklabs-io/ouroboros-mock/ledger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// conwayChainBlocks returns count consecutive empty Conway blocks from
// startSlot.
func conwayChainBlocks(
	t *testing.T,
	startSlot uint64,
	count int,
) []models.Block {
	t.Helper()
	chain, err := testfixtures.GenerateConwayChainAt(1, startSlot, count)
	require.NoError(t, err)
	blocks := make([]models.Block, len(chain))
	for i, block := range chain {
		blocks[i] = models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Number:   block.BlockNumber(),
			Cbor:     block.Cbor(),
			Type:     uint(block.Type()),
		}
	}
	return blocks
}

// IndexBlocks keeps the protocol parameters already recorded for an epoch,
// which carry governance-enacted changes derivation cannot reproduce, and
// writes the derived ones only for the epoch before it.
func TestIndexBlocksKeepsStoredProtocolParameters(t *testing.T) {
	t.Parallel()
	testIndexBlocksKeepsStoredProtocolParameters(t, newIndexerTestDB)
}

func testIndexBlocksKeepsStoredProtocolParameters(
	t *testing.T,
	newDB func(*testing.T) *database.Database,
) {
	nodeCfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"),
		"preview",
		cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	decodeConway := eras.ConwayEraDesc.DecodePParamsFunc
	for _, tc := range []struct {
		name        string
		priorEpoch  bool
		priorEraID  uint
		storedEpoch uint64
	}{
		{name: "single stored epoch", storedEpoch: 901},
		{
			name:        "stored epoch is an era's first",
			priorEpoch:  true,
			priorEraID:  eras.BabbageEraDesc.Id,
			storedEpoch: 901,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			if tc.priorEpoch {
				require.NoError(t, db.SetEpoch(
					0, tc.storedEpoch-1, nil, nil, nil, nil,
					tc.priorEraID, 1000, 10, nil,
				))
			}
			require.NoError(t, db.SetEpoch(
				10, tc.storedEpoch, nil, nil, nil, nil,
				eras.ConwayEraDesc.Id, 1000, 10, nil,
			))
			stored := mockledger.NewMockConwayProtocolParams()
			stored.MinFeeA = 12345
			storedCbor, err := cbor.Encode(&stored)
			require.NoError(t, err)
			require.NoError(t, db.SetPParams(
				storedCbor, 10, tc.storedEpoch, eras.ConwayEraDesc.Id, nil,
			))

			bf := NewBackfill(
				db,
				nodeCfg,
				slog.New(slog.NewTextHandler(io.Discard, nil)),
			)
			bf.SetDelegatorInactivityEnabled(false)
			bf.computeNonces = false
			require.NoError(t, indexDecodeTestBlocks(
				t.Context(), db, bf, conwayChainBlocks(t, 10, 3),
			))

			pp, err := db.GetPParams(
				tc.storedEpoch,
				eras.ConwayEraDesc.Id,
				decodeConway,
				nil,
			)
			require.NoError(t, err)
			conwayPP, ok := pp.(*conway.ConwayProtocolParameters)
			require.True(t, ok, "stored epoch parameters are %T", pp)
			assert.Equal(t, uint(12345), conwayPP.MinFeeA,
				"stored epoch parameters were replaced")
			if tc.priorEpoch {
				rows, err := db.Metadata().GetPParams(
					tc.storedEpoch-1,
					tc.priorEraID,
					nil,
				)
				require.NoError(t, err)
				require.Len(t, rows, 1, "derived parameters were not written")
				assert.Equal(t, tc.storedEpoch-1, rows[0].Epoch)
			}
		})
	}
}

// Every indexed block gets a block_nonce row when the node configuration is
// known; the Blockfrost epoch and pool block lists read them.
func TestIndexBlocksWritesBlockNonces(t *testing.T) {
	t.Parallel()
	nodeCfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: strings.Repeat("ab", 32),
	}
	db := newIndexerTestDB(t)
	require.NoError(t, db.SetEpoch(
		0, 0, nil, nil, nil, nil,
		eras.ConwayEraDesc.Id, 1000, 100, nil,
	))
	pparams := mockledger.NewMockConwayProtocolParams()
	pparamsCbor, err := cbor.Encode(&pparams)
	require.NoError(t, err)
	require.NoError(t, db.SetPParams(
		pparamsCbor, 0, 0, eras.ConwayEraDesc.Id, nil,
	))
	bf := NewBackfill(
		db, nodeCfg, slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	bf.SetDelegatorInactivityEnabled(false)
	require.NoError(t, indexDecodeTestBlocks(
		t.Context(), db, bf, conwayChainBlocks(t, 0, 3),
	))

	rows, err := db.Metadata().GetBlockNoncesInSlotRange(0, 100, nil)
	require.NoError(t, err)
	var got []uint64
	for _, row := range rows {
		require.NotEmpty(t, row.Nonce)
		got = append(got, row.Slot)
	}
	require.Equal(t, []uint64{0, 1, 2}, got)
}

// Byron blocks carry no evolving nonce, but they still get a block_nonce row:
// the row is the block's entry in the IndexerDB's block index, which the
// Blockfrost epoch block counts and lists read, Byron epochs included.
func TestIndexBlocksWritesByronBlockRows(t *testing.T) {
	t.Parallel()
	nodeCfg := &cardano.CardanoNodeConfig{
		ShelleyGenesisHash: strings.Repeat("ab", 32),
	}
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
		WithSlot(2).
		WithBlockNumber(1).
		WithPreviousHash(ebb.Hash()).
		Build()
	require.NoError(t, err)
	var blocks []models.Block
	for _, block := range []gledger.Block{ebb, main} {
		blocks = append(blocks, models.Block{
			Slot:     block.SlotNumber(),
			Hash:     block.Hash().Bytes(),
			PrevHash: block.PrevHash().Bytes(),
			Number:   block.BlockNumber(),
			Cbor:     block.Cbor(),
			Type:     uint(block.Type()),
		})
	}
	bf := NewBackfill(
		db, nodeCfg, slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	bf.SetDelegatorInactivityEnabled(false)
	require.NoError(t, indexDecodeTestBlocks(t.Context(), db, bf, blocks))

	rows, err := db.Metadata().GetBlockNoncesInSlotRange(0, 100, nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	for i, row := range rows {
		require.Equal(t, blocks[i].Hash, row.Hash)
		require.Equal(t, blocks[i].Slot, row.Slot)
		require.Empty(t, row.Nonce)
	}
	require.True(t, rows[0].IsCheckpoint)
	require.False(t, rows[1].IsCheckpoint)
}
