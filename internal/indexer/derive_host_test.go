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
	"bytes"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/stretchr/testify/require"
)

func newDeriveHostFixture(
	t *testing.T,
) (*database.Database, *database.Database, deriveHost, []models.Block) {
	t.Helper()
	cfg, err := cardano.LoadCardanoNodeConfigWithFallback(
		cardano.EmbeddedConfigPath("preview"), "preview", cardano.EmbeddedConfigFS,
	)
	require.NoError(t, err)
	consensus, err := dbtest.NewDatabase(t, &database.Config{
		DataDir: t.TempDir(), Network: "preview",
	})
	require.NoError(t, err)
	indexerDB, err := dbtest.NewIndexerDatabase(
		t, consensus, dbtest.IndexerOptions{},
	)
	require.NoError(t, err)
	generated, err := testfixtures.GenerateConwayChainAt(1, 1, 3)
	require.NoError(t, err)
	blocks := make([]models.Block, 0, len(generated))
	for _, b := range generated {
		block := models.Block{
			Slot: b.SlotNumber(), Hash: b.Hash().Bytes(),
			PrevHash: b.PrevHash().Bytes(), Number: b.BlockNumber(),
			Cbor: b.Cbor(), Type: uint(b.Type()),
		}
		require.NoError(t, consensus.BlockCreate(block, nil))
		require.NoError(t, indexerDB.SetBlockNonce(
			block.Hash, block.Slot, nil, false, nil,
		))
		blocks = append(blocks, block)
	}
	deriver, err := NewDeriver(indexerDB, DeriveConfig{NodeConfig: cfg})
	require.NoError(t, err)
	return consensus, indexerDB, deriveHost{d: deriver}, blocks
}

func TestComputeCandidateNonceRebuildsMissingStoredNonces(t *testing.T) {
	t.Parallel()
	_, indexerDB, host, blocks := newDeriveHostFixture(t)
	txn := indexerDB.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	previous := bytes.Repeat([]byte{0x42}, 32)
	decoded, err := blocks[0].Decode()
	require.NoError(t, err)
	eraID := uint(decoded.Era().Id)
	length := epochengine.NonceStabilityWindow(
		host.d.cfg.NodeConfig, eraID,
	) + 100
	candidate, evolving, err := host.ComputeCandidateNonce(
		t.Context(), txn, eraID, previous, previous, 0, length,
	)
	require.NoError(t, err)

	want := bytes.Clone(previous)
	for _, block := range blocks {
		want, _, err = epochengine.FoldBlockEtaV(
			host.d.cfg.NodeConfig, host.EraByID, want, block,
		)
		require.NoError(t, err)
	}
	require.Equal(t, want, evolving)
	require.Equal(t, want, candidate)
}

func TestEpochLabNonceFollowsTheIndexedChain(t *testing.T) {
	t.Parallel()
	consensus, indexerDB, host, blocks := newDeriveHostFixture(t)
	fork, err := testfixtures.GenerateConwayChainAt(99, 50, 1)
	require.NoError(t, err)
	forkBlock := models.Block{
		Slot: fork[0].SlotNumber(), Hash: fork[0].Hash().Bytes(),
		PrevHash: fork[0].PrevHash().Bytes(), Number: fork[0].BlockNumber(),
		Cbor: fork[0].Cbor(), Type: uint(fork[0].Type()),
	}
	require.NoError(t, consensus.BlockCreate(forkBlock, nil))

	txn := indexerDB.Transaction(t.Context(), false)
	t.Cleanup(txn.Release)
	raw, err := database.BlockBeforeSlotTxn(txn, forkBlock.Slot+1)
	require.NoError(t, err)
	require.Equal(t, forkBlock.Hash, raw.Hash)
	nonce, err := host.EpochLabNonce(
		t.Context(), txn, 0, forkBlock.Slot+1, nil,
	)
	require.NoError(t, err)
	require.Equal(t, blocks[len(blocks)-1].PrevHash, nonce)
}
