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
	"math/big"
	"testing"

	"github.com/blinklabs-io/dingo/config/cardano"
	"github.com/blinklabs-io/dingo/database"
	"github.com/blinklabs-io/dingo/database/models"
	"github.com/blinklabs-io/dingo/internal/test/dbtest"
	testfixtures "github.com/blinklabs-io/dingo/internal/test/fixtures"
	"github.com/blinklabs-io/dingo/ledger/epochengine"
	"github.com/blinklabs-io/dingo/ledger/eras"
	"github.com/blinklabs-io/gouroboros/cbor"
	lcommon "github.com/blinklabs-io/gouroboros/ledger/common"
	"github.com/blinklabs-io/gouroboros/ledger/shelley"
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

// While 0 < d < 4/5 the round's total is the denominator of every pool's
// apparent performance, so it must leave out overlay-slot blocks as
// cardano-ledger's BlocksMade does.
func TestRewardBlockCountsSkipsOverlaySlots(t *testing.T) {
	t.Parallel()

	const (
		performanceEpoch = uint64(2)
		startSlot        = uint64(100)
	)
	var poolID, otherPoolID lcommon.PoolKeyHash
	poolID[0], otherPoolID[0] = 0x73, 0x74

	for _, tc := range []struct {
		name      string
		d         *big.Rat
		wantPool  uint64
		wantTotal uint64
	}{
		{name: "half the slots are overlay", d: big.NewRat(1, 2), wantPool: 2, wantTotal: 3},
		{name: "fully decentralized", d: new(big.Rat), wantPool: 4, wantTotal: 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, indexerDB, host, _ := newDeriveHostFixture(t)
			pparams, err := cbor.Encode(&shelley.ShelleyProtocolParameters{
				Decentralization: &cbor.Rat{Rat: tc.d},
				ProtocolMajor:    2,
			})
			require.NoError(t, err)
			require.NoError(t, indexerDB.SetEpoch(
				startSlot, performanceEpoch, nil, nil, nil, nil,
				eras.ShelleyEraDesc.Id, 1, 100, nil,
			))
			require.NoError(t, indexerDB.SetPParams(
				pparams, startSlot, performanceEpoch,
				eras.ShelleyEraDesc.Id, nil,
			))
			// Slots 100 and 102 are overlay slots when d = 1/2.
			for _, slot := range []uint64{100, 101, 102, 103} {
				require.NoError(t, indexerDB.UpdatePoolOpCertSequence(
					t.Context(), poolID, slot, slot, nil,
				))
			}
			require.NoError(t, indexerDB.UpdatePoolOpCertSequence(
				t.Context(), otherPoolID, 105, 105, nil,
			))

			counts, total, known, err := host.RewardBlockCounts(
				nil, performanceEpoch, []lcommon.PoolKeyHash{poolID},
			)
			require.NoError(t, err)
			require.True(t, known)
			require.Equal(t, tc.wantPool, counts[string(poolID.Bytes())])
			require.Equal(t, tc.wantTotal, total)
		})
	}
}
