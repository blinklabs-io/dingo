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
