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
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/livesettest"
	"github.com/blinklabs-io/dingo/ledger"
	gledger "github.com/blinklabs-io/gouroboros/ledger"
	"github.com/blinklabs-io/gouroboros/ledger/byron"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	ochainsync "github.com/blinklabs-io/gouroboros/protocol/chainsync"
	ocommon "github.com/blinklabs-io/gouroboros/protocol/common"
	mockfixtures "github.com/blinklabs-io/ouroboros-mock/fixtures"
	"github.com/stretchr/testify/require"
)

// preprodByronGenesisHash is the hash of Preprod's Byron genesis, which
// Blockfrost reports as the previous_block of Preprod's first block.
const preprodByronGenesisHash = "d4b8de7a11d929a323373cbab6c1a9bdc931beffff11db111cf9d57356ee1937"

// seedByronChain opens an adapter on the Preprod configuration and stores
// Preprod's opening shape: an epoch boundary block at slot 0 that names the
// Byron genesis, followed by a main block at slot 2.
func seedByronChain(t *testing.T) (*NodeAdapter, []gledger.Block) {
	t.Helper()
	nodeConfig, err := cardano.NewCardanoNodeConfigFromEmbedFS(
		cardano.EmbeddedConfigFS,
		cardano.EmbeddedConfigPath("preprod"),
	)
	require.NoError(t, err)
	adapter, raw, _ := newDBBackedAdapter(t, nodeConfig)
	genesisBytes, err := hex.DecodeString(preprodByronGenesisHash)
	require.NoError(t, err)
	genesis, err := lcommon.NewBlake2b256Checked(genesisBytes)
	require.NoError(t, err)
	ebb, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithSlot(0).
		WithPreviousHash(genesis).
		Build()
	require.NoError(t, err)
	main, err := mockfixtures.NewBlockBuilder(byron.EraByron).
		WithByronMainBlock().
		WithSlot(2).
		WithBlockNumber(1).
		WithPreviousHash(ebb.Hash()).
		Build()
	require.NoError(t, err)
	chain := []gledger.Block{ebb, main}
	for i, block := range chain {
		require.NoError(t, adapter.ledgerState.Database().BlockCreate(
			models.Block{
				Hash:     block.Hash().Bytes(),
				PrevHash: block.PrevHash().Bytes(),
				Slot:     block.SlotNumber(),
				Number:   block.BlockNumber(),
				ID:       uint64(i) + database.BlockInitialIndex,
				Type:     uint(block.Type()),
				Cbor:     block.Cbor(),
			}, nil,
		))
	}
	_, err = raw.Exec(
		`INSERT INTO epoch (epoch_id, start_slot, length_in_slots, slot_length, era_id) VALUES (0, 0, 21600, 20000, 0)`,
	)
	require.NoError(t, err)
	set, ok := livesettest.LedgerDBOf(adapter.ledgerState.Database())
	require.True(t, ok, "the fixture's ledger has a LedgerDB set")
	require.NoError(t, set.ApplyLedgerChanges(
		nil, ledger.LedgerChanges{Epochs: []models.Epoch{{
			EpochId:       0,
			StartSlot:     0,
			LengthInSlots: 21600,
			SlotLength:    20000,
			EraId:         0,
		}}},
	))
	setChainTip(t, adapter, ochainsync.Tip{
		Point:       ocommon.NewPoint(main.SlotNumber(), main.Hash().Bytes()),
		BlockNumber: main.BlockNumber(),
	})
	return adapter, chain
}

// db-sync names a Byron block's slot leader after the genesis key that
// issued it: "ByronGenesis-" and the first eight bytes of the Blake2b-256
// hash of the key's 32-byte public key. Preprod's block 1 was issued by the
// genesis key below, and Blockfrost names its leader
// ByronGenesis-7adf1c1d73d04427.
func TestByronSlotLeaderNamesGenesisKey(t *testing.T) {
	t.Parallel()
	key, err := base64.StdEncoding.DecodeString(
		"P7JjeSPHjexNW5MsCaySrURaqV2gCgXttEe0CgfFnVZFGHaS9A4xEUrQ83VTLPjk+HV0Di19DjQ+DhS1M6Mf7A==",
	)
	require.NoError(t, err)
	require.Equal(t, "ByronGenesis-7adf1c1d73d04427", byronSlotLeader(key))
}

func TestByronBlocksAsBlockfrostReportsThem(t *testing.T) {
	t.Parallel()
	adapter, chain := seedByronChain(t)
	ctx := t.Context()

	main, err := adapter.BlockByHashOrNumber(ctx, chain[1].Hash().String())
	require.NoError(t, err)
	// The fixture's header names an all-zero genesis key.
	require.Equal(t, byronSlotLeader(make([]byte, 64)), main.SlotLeader)
	require.Regexp(t, `^ByronGenesis-[0-9a-f]{16}$`, main.SlotLeader)

	// An epoch boundary block has no slot, height or slot leader of its
	// own; Blockfrost reports them as null and a fixed leader name.
	ebb, err := adapter.BlockByHashOrNumber(ctx, chain[0].Hash().String())
	require.NoError(t, err)
	require.Equal(t, "Epoch boundary slot leader", ebb.SlotLeader)
	data, err := json.Marshal(blockResponse(ebb))
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))
	for _, field := range []string{"height", "slot", "epoch_slot"} {
		require.Contains(t, got, field)
		require.Nil(t, got[field], field)
	}
	require.InDelta(t, 0, got["epoch"], 0)
	require.Equal(t, preprodByronGenesisHash, got["previous_block"])
	require.Equal(t, chain[1].Hash().String(), got["next_block"])
}

// The genesis pseudo-block precedes the chain's first block, so the blocks
// after it start with that block.
func TestBlockNextAfterGenesisPseudoBlock(t *testing.T) {
	t.Parallel()
	adapter, chain := seedByronChain(t)
	ctx := t.Context()
	ebb, main := chain[0].Hash().String(), chain[1].Hash().String()
	hashes := func(infos []BlockInfo) []string {
		ret := make([]string, 0, len(infos))
		for _, info := range infos {
			ret = append(ret, info.Hash)
		}
		return ret
	}

	infos, total, err := adapter.BlockNext(
		ctx, preprodByronGenesisHash, PaginationParams{Count: 2, Page: 1},
	)
	require.NoError(t, err)
	require.Equal(t, []string{ebb, main}, hashes(infos))
	require.Equal(t, 2, total)

	infos, _, err = adapter.BlockNext(
		ctx, preprodByronGenesisHash, PaginationParams{Count: 1, Page: 2},
	)
	require.NoError(t, err)
	require.Equal(t, []string{main}, hashes(infos))

	infos, _, err = adapter.BlockNext(
		ctx, preprodByronGenesisHash, PaginationParams{Count: 1, Page: 3},
	)
	require.NoError(t, err)
	require.Empty(t, infos)

	infos, _, err = adapter.BlockNext(
		ctx,
		preprodByronGenesisHash,
		PaginationParams{Count: 2, Page: 1, Order: PaginationOrderDesc},
	)
	require.NoError(t, err)
	require.Equal(t, []string{main, ebb}, hashes(infos))
}
