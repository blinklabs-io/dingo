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

package blockfrost

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	"github.com/stretchr/testify/require"
)

// previewByronGenesisHash is the hash of Preview's Byron genesis, which
// Blockfrost reports as the previous_block of Preview block 0.
const previewByronGenesisHash = "83de1d7302569ad56cf9139a41e2e11346d4cb4a31c00142557b6ab3fa550761"

// seedChainFromOrigin opens an adapter on the Preview configuration and stores
// count generated blocks at heights 0..count-1. Like Preview's first block,
// the block at height 0 names no predecessor.
func seedChainFromOrigin(
	t *testing.T,
	count int,
) (*NodeAdapter, []gledger.Block) {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preview"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	chain, err := testfixtures.GenerateConwayChainWithTransactions(count)
	require.NoError(t, err)
	for i, block := range chain {
		prevHash := block.PrevHash().Bytes()
		if i == 0 {
			prevHash = nil
		}
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(models.Block{
			Hash:     block.Hash().Bytes(),
			PrevHash: prevHash,
			Slot:     block.SlotNumber(),
			Number:   uint64(i), // #nosec G115 -- small test index
			ID:       uint64(i) + database.BlockInitialIndex,
			Type:     uint(block.Type()),
			Cbor:     block.Cbor(),
		}, nil))
	}
	tip := chain[len(chain)-1]
	length := tip.SlotNumber() + 1
	_, err = raw.Exec(
		`INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id) VALUES (0, 0, ?, 1000, 6)`,
		length,
	)
	require.NoError(t, err)
	set, ok := livesettest.LedgerDBOf(adapter.ledgerState.Database())
	require.True(t, ok, "the fixture's ledger has a LedgerDB set")
	require.NoError(t, set.ApplyLedgerChanges(
		nil, ledger.LedgerChanges{Epochs: []models.Epoch{{
			EpochId:       0,
			StartSlot:     0,
			LengthInSlots: uint(length),
			SlotLength:    1000,
			EraId:         6,
		}}},
	))
	setChainTip(t, adapter, ochainsync.Tip{
		Point: ocommon.NewPoint(tip.SlotNumber(), tip.Hash().Bytes()),
		// #nosec G115 -- small test count
		BlockNumber: uint64(count - 1),
	})
	require.NoError(
		t,
		adapter.ledgerState.PrepareEpochCacheForStartup(t.Context()),
	)
	return adapter, chain
}

func TestFirstBlockPreviousIsByronGenesis(t *testing.T) {
	t.Parallel()
	adapter, chain := seedChainFromOrigin(t, 2)

	first, err := adapter.BlockByHashOrNumber(t.Context(), "0")
	require.NoError(t, err)
	require.Equal(t, previewByronGenesisHash, first.PreviousBlock)

	second, err := adapter.BlockByHashOrNumber(t.Context(), "1")
	require.NoError(t, err)
	require.Equal(t, chain[0].Hash().String(), second.PreviousBlock)
}

// Preview's genesis pseudo-block as Blockfrost lists it before block 0.
func requirePreviewGenesisBlock(
	t *testing.T,
	info BlockInfo,
	firstHash string,
) {
	t.Helper()
	require.True(t, info.IsGenesis)
	require.Equal(t, previewByronGenesisHash, info.Hash)
	require.Equal(t, int64(1666656000), info.Time)
	require.Equal(t, 8, info.TxCount)
	require.Equal(t, "30000000000000000", info.Output)
	require.Equal(t, "0", info.Fees)
	require.Equal(t, "Genesis slot leader", info.SlotLeader)
	require.Empty(t, info.PreviousBlock)
	require.NotNil(t, info.NextBlock)
	require.Equal(t, firstHash, *info.NextBlock)
}

func TestBlockPreviousListsGenesisPseudoBlock(t *testing.T) {
	t.Parallel()
	adapter, chain := seedChainFromOrigin(t, 3)
	first := chain[0].Hash().String()
	ctx := t.Context()

	infos, total, err := adapter.BlockPrevious(
		ctx, "1", PaginationParams{Count: 2, Page: 1},
	)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, infos, 2)
	requirePreviewGenesisBlock(t, infos[0], first)
	require.Equal(t, first, infos[1].Hash)

	infos, _, err = adapter.BlockPrevious(
		ctx,
		chain[1].Hash().String(),
		PaginationParams{Count: 2, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Len(t, infos, 2)
	require.Equal(t, first, infos[0].Hash)
	requirePreviewGenesisBlock(t, infos[1], first)

	infos, total, err = adapter.BlockPrevious(
		ctx, "0", PaginationParams{Count: 2, Page: 1},
	)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, infos, 1)
	requirePreviewGenesisBlock(t, infos[0], first)

	// Two stored blocks precede height 2, so the genesis pseudo-block alone
	// fills the third single-entry page and nothing lies past it.
	infos, total, err = adapter.BlockPrevious(
		ctx, "2", PaginationParams{Count: 1, Page: 3},
	)
	require.NoError(t, err)
	require.Equal(t, 3, total)
	require.Len(t, infos, 1)
	requirePreviewGenesisBlock(t, infos[0], first)
	infos, _, err = adapter.BlockPrevious(
		ctx, "2", PaginationParams{Count: 1, Page: 4},
	)
	require.NoError(t, err)
	require.Empty(t, infos)
}

func TestGenesisBlockResponseNullsChainPosition(t *testing.T) {
	t.Parallel()
	next := "268ae601af8f9214804735910a3301881fbe0eec9936db7d1fb9fc39e93d1e37"
	data, err := json.Marshal(blockResponse(BlockInfo{
		Hash:       previewByronGenesisHash,
		Time:       1666656000,
		TxCount:    8,
		SlotLeader: "Genesis slot leader",
		Output:     "30000000000000000",
		Fees:       "0",
		NextBlock:  &next,
		IsGenesis:  true,
	}))
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	for _, field := range []string{
		"height", "slot", "epoch", "epoch_slot", "previous_block",
		"block_vrf", "op_cert", "op_cert_counter",
	} {
		require.Contains(t, got, field)
		require.Nil(t, got[field], field)
	}
	require.Equal(t, previewByronGenesisHash, got["hash"])
	require.Equal(t, next, got["next_block"])
	require.Equal(t, "30000000000000000", got["output"])
	require.Equal(t, "0", got["fees"])
}

// The hash reported as block 0's previous_block resolves to the genesis
// pseudo-block, and nothing precedes it.
func TestGenesisPseudoBlockByHash(t *testing.T) {
	t.Parallel()
	adapter, chain := seedChainFromOrigin(t, 2)
	first := chain[0].Hash().String()
	ctx := t.Context()

	block0, err := adapter.BlockByHashOrNumber(ctx, "0")
	require.NoError(t, err)
	info, err := adapter.BlockByHashOrNumber(ctx, block0.PreviousBlock)
	require.NoError(t, err)
	requirePreviewGenesisBlock(t, info, first)
	require.Equal(t, uint64(1), info.Confirmations)

	// The API is case sensitive with lower-case hex, so the genesis hash in
	// upper or mixed case names nothing, like any other block hash.
	i := strings.IndexAny(previewByronGenesisHash, "abcdef")
	require.GreaterOrEqual(t, i, 0)
	for _, id := range []string{
		strings.ToUpper(previewByronGenesisHash),
		previewByronGenesisHash[:i] +
			strings.ToUpper(previewByronGenesisHash[i:i+1]) +
			previewByronGenesisHash[i+1:],
	} {
		_, err = adapter.BlockByHashOrNumber(ctx, id)
		require.ErrorIs(t, err, ErrBlockNotFound, id)
		_, _, err = adapter.BlockNext(ctx, id, PaginationParams{Count: 2, Page: 1})
		require.ErrorIs(t, err, ErrBlockNotFound, id)
		_, _, err = adapter.BlockPrevious(ctx, id, PaginationParams{Count: 2, Page: 1})
		require.ErrorIs(t, err, ErrBlockNotFound, id)
	}

	infos, total, err := adapter.BlockPrevious(
		ctx, previewByronGenesisHash, PaginationParams{Count: 2, Page: 1},
	)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, infos)
}
